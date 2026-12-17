"""单账号 HTTP 串行调度门禁：跨房请求节拍、429 全局冷却与 401/403 凭据失效暂停/自动恢复。"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import math
import time
from typing import Callable

from .credentials import CredentialStore
from .protocol import CompanionTransport, DefaultCompanionTransport, HttpResponse, PreparedRequest


class GateError(RuntimeError):
    def __init__(self, code: str, message: str, *, http_status: int | None = None, retry_after: float = 0.0):
        super().__init__(message)
        self.code = code
        self.http_status = http_status
        self.retry_after = retry_after


MAX_RETRY_AFTER_SEC = 300.0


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


class AccountGate:
    """为单个共享抖音网页凭据串行排队 HTTP 请求，统一控制节拍、429 冷却与 401/403 暂停恢复。"""

    def __init__(
        self,
        credential_store: CredentialStore,
        transport: CompanionTransport | None = None,
        *,
        min_interval_provider: Callable[[], float] = lambda: 1.5,
        monotonic: Callable[[], float] = time.perf_counter,
        sleep: Callable[[float], object] = asyncio.sleep,
    ):
        self.credential_store = credential_store
        self.transport = transport or DefaultCompanionTransport()
        self.min_interval_provider = min_interval_provider
        self.monotonic = monotonic
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._last_request_mono: float | None = None
        self._cooldown_until_mono: float = 0.0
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
        return self.monotonic() < self._cooldown_until_mono

    def cooldown_remaining(self) -> float:
        return max(0.0, self._cooldown_until_mono - self.monotonic())

    def mark_credential_invalid(self, detail: str = "抖音网页凭据已失效（401/403）", *,
                                persist: bool = True, version=None) -> None:
        with self.credential_store._lock:
            if version is not None:
                self.check_version(version)
            if persist:
                self.credential_store.mark_invalid(detail, expected_version=version)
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
        """本机更新/核验有效凭据后调用，清空失效状态并唤醒所有暂停中的在录伴随采集。"""
        self._signal_change()
        status = self.credential_store.public_status()
        if status["state"] == "valid":
            self._credential_invalid = False
            self._last_error = None
            self._set_ready_event(True)
        else:
            self._credential_invalid = status["state"] == "invalid"
            self._last_error = status.get("last_error")
            self._set_ready_event(False)

    async def wait_until_credential_ready(self, stop: asyncio.Event) -> bool:
        """等待有效凭据就绪；若期间收到停止信号返回 False。"""
        self._loop = asyncio.get_running_loop()
        if self.credential_ready.is_set():
            return True
        ready_task = asyncio.create_task(self.credential_ready.wait())
        stop_task = asyncio.create_task(stop.wait())
        try:
            done, pending = await asyncio.wait(
                {ready_task, stop_task}, return_when=asyncio.FIRST_COMPLETED
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            return ready_task in done and not stop.is_set()
        finally:
            for task in (ready_task, stop_task):
                if not task.done():
                    task.cancel()

    async def http_get_stream_enter(self, web_rid: str, *, budget=1.5, timeout=5.0):
        """仅允许固定查房接口。繁忙、凭据失效或响应迟到均立退游客。"""
        from src.mvp.room_resolver import _room_params, ROOM_ENTER_URL
        from .protocol import signed_http
        if self.is_credential_invalid or self.is_rate_limited or not self.credential_ready.is_set():
            return None
        acquired = False
        try:
            async with asyncio.timeout(budget):
                value = await asyncio.to_thread(self.credential_store.peek_active_readonly)
                if not value:
                    return None
                version, cookie = value
                request = await asyncio.to_thread(signed_http, "/webcast/room/web/enter/", _room_params(web_rid), cookie)
                if request.url.partition("?")[0] != ROOM_ENTER_URL:
                    return None
                interval = max(0, float(await asyncio.to_thread(self.min_interval_provider)))
                while True:
                    await self._lock.acquire()
                    acquired = True
                    if self.is_rate_limited or self.is_credential_invalid or version != self.credential_version:
                        return None
                    delay = 0 if self._last_request_mono is None else self._last_request_mono + interval - self.monotonic()
                    if delay <= 0:
                        break
                    self._lock.release()
                    acquired = False
                    await self._sleep(max(delay, time.get_clock_info("monotonic").resolution))
            self._last_request_mono = self.monotonic()
            get = self.transport.stream_enter
            async with asyncio.timeout(timeout):
                response = await get(request, timeout=timeout)
            if version != self.credential_version or self.is_credential_invalid:
                return None
            if response.status == 429:
                self._cooldown_until_mono = max(self._cooldown_until_mono, self.monotonic() + parse_retry_after(response.headers))
            return response.body if response.status == 200 else None
        except Exception:
            return None
        finally:
            if acquired:
                self._lock.release()

    async def http_get(self, request: PreparedRequest, *, timeout: float = 10.0, version=None) -> HttpResponse:
        """取消在途请求时由上下文释放本房占用，保留已发请求的间隔与全局冷却。"""
        if version is None:
            version = self.credential_version
        self.check_version(version)
        if self._credential_invalid:
            raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

        async with self._lock:
            self.check_version(version)
            if self._credential_invalid:
                raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

            deadline = self._cooldown_until_mono
            min_interval = max(0.0, float(await asyncio.to_thread(self.min_interval_provider)))
            if self._last_request_mono is not None:
                deadline = max(deadline, self._last_request_mono + min_interval)
            # Windows 事件循环可能提前一个时钟刻度唤醒。重新核对截止时间，
            # 剩余不足一刻度时也让出事件循环，避免忙等。
            while (remaining := deadline - self.monotonic()) > 0:
                await self._sleep(max(remaining, time.get_clock_info("monotonic").resolution))
            self.check_version(version)

            if self._credential_invalid:
                raise GateError("credential_invalid", self._last_error or "网页采集凭据已失效，等待本机更新")

            self._last_request_mono = self.monotonic()
            try:
                response = await self.transport.http_get(request, timeout=timeout)
            except Exception as exc:
                self.check_version(version)
                raise GateError("network_error", f"HTTP 请求失败：{type(exc).__name__}") from None

            self.check_version(version)
            if response.status in (401, 403):
                self.bind_loop(asyncio.get_running_loop())
                await asyncio.to_thread(self.mark_credential_invalid,
                    f"抖音接口拒绝访问（HTTP {response.status}），请在本机更新网页采集凭据", version=version)
                if not self._credential_invalid:
                    raise GateError("credential_changed", "采集凭据已切换，重新准备请求")
                raise GateError(
                    "credential_invalid",
                    f"抖音接口拒绝访问（HTTP {response.status}）",
                    http_status=response.status,
                )
            if response.status == 429:
                retry_after = parse_retry_after(response.headers)
                self._cooldown_until_mono = max(self._cooldown_until_mono, self.monotonic() + retry_after)
                raise GateError(
                    "rate_limited",
                    f"触发抖音限流（HTTP 429），冷却 {retry_after:.0f} 秒",
                    http_status=429,
                    retry_after=retry_after,
                )
            if response.status != 200:
                raise GateError(
                    "http_error",
                    f"接口返回异常状态 HTTP {response.status}",
                    http_status=response.status,
                )
            return response
