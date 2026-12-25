"""双通道 HTTP 门禁与进程内共享限流冷却：登录通道（Auth）与纯游客通道（Guest）硬隔离且双向联动 429/503 冷却。"""

from __future__ import annotations

import asyncio
from datetime import timezone
from email.utils import parsedate_to_datetime
import inspect
import math
import time
from typing import Any, Callable

from .credentials import CredentialStore
from .protocol import CompanionTransport, DefaultCompanionTransport, HttpResponse, PreparedRequest


class GateError(RuntimeError):
    def __init__(self, code: str, message: str, *, http_status: int | None = None, retry_after: float = 0.0):
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.retry_after = retry_after


MAX_RETRY_AFTER_SEC = 300.0


async def _acquire_lock_or_stop(lock: asyncio.Lock, stop_event: asyncio.Event | None) -> bool:
    """获取异步门禁锁；若提供了 stop_event 且停录先到达或协程被取消，严防锁泄漏并返回 False。"""
    if stop_event is None:
        await lock.acquire()
        return True
    if stop_event.is_set():
        return False
    if not lock.locked():
        await lock.acquire()
        if stop_event.is_set():
            lock.release()
            return False
        return True
    acquire_task = asyncio.create_task(lock.acquire())
    stop_task = asyncio.create_task(stop_event.wait())
    handed_off = False
    released = False

    def _release_if_orphaned(t: asyncio.Task[bool]) -> None:
        nonlocal released
        if not handed_off and not released and not t.cancelled() and t.exception() is None:
            released = True
            lock.release()

    try:
        done, _ = await asyncio.wait({acquire_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if acquire_task in done and not acquire_task.cancelled() and acquire_task.exception() is None:
            if not stop_event.is_set():
                handed_off = True
                return True
        return False
    finally:
        if not stop_task.done():
            stop_task.cancel()
        if not handed_off:
            acquire_task.add_done_callback(_release_if_orphaned)
            if not acquire_task.done():
                acquire_task.cancel()
            try:
                await asyncio.gather(acquire_task, stop_task, return_exceptions=True)
            finally:
                if acquire_task.done():
                    _release_if_orphaned(acquire_task)
        else:
            await asyncio.gather(stop_task, return_exceptions=True)


async def _sleep_or_stop(
    sleep_fn: Callable[[float], object],
    seconds: float,
    stop_event: asyncio.Event | None,
) -> bool:
    """门禁冷却或最小间隔等待；收到 stop_event 立即返回 False。"""
    if stop_event is None:
        await sleep_fn(seconds)
        return True
    if stop_event.is_set():
        return False
    sleep_task = asyncio.create_task(sleep_fn(seconds))
    stop_task = asyncio.create_task(stop_event.wait())
    try:
        done, _ = await asyncio.wait({sleep_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        for t in (sleep_task, stop_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(sleep_task, stop_task, return_exceptions=True)
        return not stop_event.is_set()
    finally:
        for t in (sleep_task, stop_task):
            if not t.done():
                t.cancel()


def has_retry_after(headers: dict[str, str]) -> bool:
    return any(k.lower() == "retry-after" and str(v).strip() != "" for k, v in headers.items())


def parse_retry_after(headers: dict[str, str], *, now: float | None = None, default_sec: float = 30.0) -> float:
    raw = next((v for k, v in headers.items() if k.lower() == "retry-after"), "")
    raw = raw.strip()
    if raw:
        try:
            seconds = float(raw)
            if math.isfinite(seconds) and seconds > 0:
                return min(MAX_RETRY_AFTER_SEC, max(1.0, seconds))
        except ValueError:
            try:
                dt = parsedate_to_datetime(raw)
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                base = time.time() if now is None else now
                delta = dt.timestamp() - base
                if delta > 0:
                    return min(MAX_RETRY_AFTER_SEC, max(1.0, delta))
            except (TypeError, ValueError, OverflowError):
                pass
    return min(MAX_RETRY_AFTER_SEC, max(1.0, default_sec))


class SharedRateLimiter:
    """伴随进程内共享出口 IP 冷却状态：Auth 与 Guest 任一侧遇 429 或带 Retry-After 的 503 时双向联动冷却。"""

    def __init__(self, *, monotonic: Callable[[], float] = time.perf_counter):
        self.monotonic = monotonic
        self._cooldown_until_mono: float = 0.0

    @property
    def cooldown_until(self) -> float:
        return self._cooldown_until_mono

    def is_rate_limited_at(self, now: float | None = None) -> bool:
        cur = self.monotonic() if now is None else now
        return cur < self._cooldown_until_mono

    @property
    def is_rate_limited(self) -> bool:
        return self.is_rate_limited_at()

    def cooldown_remaining(self, now: float | None = None) -> float:
        cur = self.monotonic() if now is None else now
        return max(0.0, self._cooldown_until_mono - cur)

    def trigger(self, retry_after: float, *, now: float | None = None) -> float:
        sec = min(MAX_RETRY_AFTER_SEC, max(1.0, float(retry_after)))
        cur = self.monotonic() if now is None else now
        self._cooldown_until_mono = max(self._cooldown_until_mono, cur + sec)
        return sec


class AccountGate:
    """为单个共享抖音网页凭据串行排队 HTTP 请求，统一控制节拍、429/503 冷却与 401/403 暂停恢复。"""

    def __init__(
        self,
        credential_store: CredentialStore,
        transport: CompanionTransport | None = None,
        *,
        rate_limiter: SharedRateLimiter | None = None,
        min_interval_provider: Callable[[], float] = lambda: 1.5,
        monotonic: Callable[[], float] = time.perf_counter,
        sleep: Callable[[float], object] = asyncio.sleep,
    ):
        self.credential_store = credential_store
        self.transport = transport or DefaultCompanionTransport()
        self.rate_limiter = rate_limiter or SharedRateLimiter(monotonic=monotonic)
        self.min_interval_provider = min_interval_provider
        self.monotonic = monotonic
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._last_request_mono: float | None = None
        self._credential_invalid: bool = False
        self._last_error: str | None = None
        self.changed = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self.credential_ready = asyncio.Event()
        self._sync_initial_credential_state()

    @property
    def credential_version(self) -> int:
        return self.credential_store.version

    def check_version(self, version):
        if version != self.credential_version:
            raise GateError("credential_changed", "采集凭据已切换，重新准备请求")

    def bind_loop(self, loop: asyncio.AbstractEventLoop | None) -> None:
        self._loop = loop

    def _set_ready_event(self, ready: bool) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is not loop:
                loop.call_soon_threadsafe(self.credential_ready.set if ready else self.credential_ready.clear)
                return
        if ready:
            self.credential_ready.set()
        else:
            self.credential_ready.clear()

    def _sync_initial_credential_state(self) -> None:
        status = self.credential_store.public_status()
        if status["state"] == "valid":
            self._credential_invalid = False
            self._set_ready_event(True)
        else:
            self._credential_invalid = status["state"] == "invalid"
            self._last_error = status.get("last_error")
            self._set_ready_event(False)

    @property
    def is_credential_invalid(self) -> bool:
        return self._credential_invalid

    @property
    def is_rate_limited(self) -> bool:
        return self.rate_limiter.is_rate_limited_at(self.monotonic())

    def cooldown_remaining(self) -> float:
        return self.rate_limiter.cooldown_remaining(self.monotonic())

    def mark_credential_invalid(
        self,
        detail: str = "抖音网页凭据已失效（401/403）",
        *,
        persist: bool = True,
        memory_store: bool = False,
        version=None,
    ) -> None:
        with self.credential_store._lock:
            if version is not None:
                self.check_version(version)
            if persist:
                self.credential_store.mark_invalid(detail, expected_version=version, persist=True)
            elif memory_store:
                self.credential_store.mark_invalid(detail, expected_version=version, persist=False)
            self._credential_invalid = True
            self._last_error = detail
            self._set_ready_event(False)
            self._signal_change()

    def _signal_change(self):
        event, self.changed = self.changed, asyncio.Event()
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(event.set)
        else:
            event.set()

    def notify_credential_updated(self) -> None:
        """本机更新/核验有效凭据后调用，先更新就绪态再广播变更，确保被唤醒的降级协程立刻看到有效凭据。"""
        status = self.credential_store.public_status()
        if status["state"] == "valid":
            self._credential_invalid = False
            self._last_error = None
            self._set_ready_event(True)
        else:
            self._credential_invalid = status["state"] == "invalid"
            self._last_error = status.get("last_error")
            self._set_ready_event(False)
        self._signal_change()

    async def wait_until_credential_ready(self, stop: asyncio.Event, *extra_events: asyncio.Event) -> bool:
        """等待有效凭据就绪；若期间收到停止或额外唤醒事件返回 False。"""
        self._loop = asyncio.get_running_loop()
        if self.credential_ready.is_set():
            return True
        ready_task = asyncio.create_task(self.credential_ready.wait())
        stop_task = asyncio.create_task(stop.wait())
        extra_tasks = [asyncio.create_task(ev.wait()) for ev in extra_events]
        all_tasks = {ready_task, stop_task, *extra_tasks}
        try:
            done, pending = await asyncio.wait(all_tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            return ready_task in done and not stop.is_set()
        finally:
            for task in all_tasks:
                if not task.done():
                    task.cancel()

    async def http_get(
        self,
        request: PreparedRequest,
        *,
        timeout: float = 10.0,
        version=None,
        stop_event: asyncio.Event | None = None,
        mark_invalid_on_auth_error: bool = True,
    ) -> HttpResponse:
        """取消在途请求时由上下文释放本房占用，保留已发请求的间隔与全局冷却；timeout 仅计锁后真实网络耗时。"""
        if version is None:
            version = self.credential_version
        self.check_version(version)
        if self._credential_invalid:
            raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

        if not await _acquire_lock_or_stop(self._lock, stop_event):
            raise GateError("stopped", "会话已停止")
        try:
            self.check_version(version)
            if self._credential_invalid:
                raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

            deadline = self.rate_limiter.cooldown_until
            min_interval = max(0.0, float(await asyncio.to_thread(self.min_interval_provider)))
            if self._last_request_mono is not None:
                deadline = max(deadline, self._last_request_mono + min_interval)
            while (remaining := deadline - self.monotonic()) > 0:
                if not await _sleep_or_stop(
                    self._sleep,
                    max(remaining, time.get_clock_info("monotonic").resolution),
                    stop_event,
                ):
                    raise GateError("stopped", "会话已停止")
                deadline = max(deadline, self.rate_limiter.cooldown_until)
            self.check_version(version)

            if self._credential_invalid:
                raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

            self._last_request_mono = self.monotonic()
            try:
                response = await asyncio.wait_for(self.transport.http_get(request, timeout=timeout), timeout=timeout)
            except TimeoutError:
                self.check_version(version)
                raise
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.check_version(version)
                raise GateError("network_error", f"HTTP 请求失败：{type(exc).__name__}") from None

            self.check_version(version)
            if response.status in (401, 403):
                if not mark_invalid_on_auth_error:
                    return response
                self.bind_loop(asyncio.get_running_loop())
                # T139：遇 401/403 立即释放登录通道底层连接池，切断失效账号长连接复用。
                reset_pool = getattr(self.transport, "reset_http_pool", None)
                if callable(reset_pool):
                    try:
                        await reset_pool()
                    except Exception:
                        pass
                status_info = await asyncio.to_thread(self.credential_store.public_status)
                persist = status_info.get("mode") != "external_yaml"
                await asyncio.to_thread(
                    self.mark_credential_invalid,
                    f"抖音接口拒绝访问（HTTP {response.status}），请在本机更新网页采集凭据",
                    persist=persist,
                    memory_store=not persist,
                    version=version,
                )
                if not self._credential_invalid:
                    raise GateError("credential_changed", "采集凭据已切换，重新准备请求")
                raise GateError(
                    "credential_invalid",
                    f"抖音接口拒绝访问（HTTP {response.status}）",
                    http_status=response.status,
                )
            if response.status == 429 or (response.status == 503 and has_retry_after(response.headers)):
                retry_after = self.rate_limiter.trigger(
                    parse_retry_after(response.headers),
                    now=self.monotonic(),
                )
                raise GateError(
                    "rate_limited",
                    f"触发抖音限流（HTTP {response.status}），冷却 {retry_after:.0f} 秒",
                    http_status=response.status,
                    retry_after=retry_after,
                )
            if response.status != 200:
                raise GateError(
                    "http_error",
                    f"接口返回异常状态 HTTP {response.status}",
                    http_status=response.status,
                )
            return response
        finally:
            self._lock.release()


class GuestGate:
    """纯游客伴随 HTTP 与 ttwid 门禁：与登录凭据物理隔离、绝不静默回退登录，与 Auth 双向共享 429/503 冷却。"""

    def __init__(
        self,
        transport: CompanionTransport | None = None,
        *,
        rate_limiter: SharedRateLimiter | None = None,
        ttwid_provider: Callable[[], Any] | None = None,
        min_interval_sec: float = 0.5,
        monotonic: Callable[[], float] = time.perf_counter,
        sleep: Callable[[float], object] = asyncio.sleep,
    ):
        self.transport = transport or DefaultCompanionTransport()
        self.rate_limiter = rate_limiter or SharedRateLimiter(monotonic=monotonic)
        self._ttwid_provider = ttwid_provider
        self.min_interval_sec = max(0.0, float(min_interval_sec))
        self.monotonic = monotonic
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._ttwid_lock = asyncio.Lock()
        self._ttwid: str | None = None
        self._last_request_mono: float | None = None

    @property
    def is_rate_limited(self) -> bool:
        return self.rate_limiter.is_rate_limited_at(self.monotonic())

    def cooldown_remaining(self) -> float:
        return self.rate_limiter.cooldown_remaining(self.monotonic())

    async def _fetch_ttwid_raw(self) -> str:
        if self._ttwid_provider is not None:
            result = self._ttwid_provider()
            if inspect.isawaitable(result):
                value = await result
            else:
                value = result
        else:
            fetcher = getattr(self.transport, "fetch_guest_ttwid", None)
            if not callable(fetcher):
                raise GateError("guest_ttwid_failed", "传输层未提供纯游客 ttwid 获取能力")
            value = await asyncio.to_thread(fetcher)
        text = str(value or "").strip()
        if text.lower().startswith("ttwid="):
            text = text[6:].strip()
        if not text:
            raise GateError("guest_ttwid_failed", "纯游客 ttwid 获取结果为空")
        return text

    async def guest_cookie(self, *, force_refresh: bool = False) -> str:
        """返回纯游客内存 Cookie（仅 ttwid=...），绝不借用或接触登录 Cookie。"""
        async with self._ttwid_lock:
            if not force_refresh and self._ttwid:
                return f"ttwid={self._ttwid}"
            try:
                self._ttwid = await self._fetch_ttwid_raw()
            except GateError:
                raise
            except Exception as exc:
                self._ttwid = None
                raise GateError("guest_ttwid_failed", f"获取纯游客 ttwid 失败：{type(exc).__name__}") from None
            return f"ttwid={self._ttwid}"

    async def http_get(
        self,
        build_request: Callable[[str], PreparedRequest],
        *,
        timeout: float = 10.0,
        stop_event: asyncio.Event | None = None,
    ) -> HttpResponse:
        """在纯游客通道串行节拍与共享冷却下发请求；timeout 仅计锁后真实网络耗时，遇 401/403 仅刷游客 ttwid。"""
        for attempt in range(2):
            if stop_event is not None and stop_event.is_set():
                raise GateError("stopped", "会话已停止")
            cookie = await self.guest_cookie(force_refresh=(attempt > 0))
            request = build_request(cookie)
            if not await _acquire_lock_or_stop(self._lock, stop_event):
                raise GateError("stopped", "会话已停止")
            try:
                deadline = self.rate_limiter.cooldown_until
                if self._last_request_mono is not None:
                    deadline = max(deadline, self._last_request_mono + self.min_interval_sec)
                while (remaining := deadline - self.monotonic()) > 0:
                    if not await _sleep_or_stop(
                        self._sleep,
                        max(remaining, time.get_clock_info("monotonic").resolution),
                        stop_event,
                    ):
                        raise GateError("stopped", "会话已停止")
                    deadline = max(deadline, self.rate_limiter.cooldown_until)

                self._last_request_mono = self.monotonic()
                try:
                    response = await asyncio.wait_for(self.transport.http_get(request, timeout=timeout), timeout=timeout)
                except TimeoutError:
                    raise
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise GateError("network_error", f"游客通道 HTTP 请求失败：{type(exc).__name__}") from None

                if response.status == 429 or (response.status == 503 and has_retry_after(response.headers)):
                    retry_after = self.rate_limiter.trigger(
                        parse_retry_after(response.headers),
                        now=self.monotonic(),
                    )
                    raise GateError(
                        "rate_limited",
                        f"游客通道触发限流（HTTP {response.status}），冷却 {retry_after:.0f} 秒",
                        http_status=response.status,
                        retry_after=retry_after,
                    )
                if response.status in (401, 403) or (response.status == 200 and not response.body):
                    if attempt == 0:
                        continue
                    raise GateError(
                        "http_error",
                        f"游客通道请求未返回有效内容（HTTP {response.status}）",
                        http_status=response.status,
                    )
                if response.status != 200:
                    raise GateError(
                        "http_error",
                        f"游客通道返回异常状态 HTTP {response.status}",
                        http_status=response.status,
                    )
                return response
            finally:
                self._lock.release()
        raise GateError("http_error", "游客通道请求失败")
