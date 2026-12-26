"""单场拉流循环。由调度器提供权威存活判断、候选刷新及磁盘让位。"""
import asyncio
from contextlib import asynccontextmanager
import inspect
import logging
from pathlib import Path
import time
from urllib.parse import urljoin, urlsplit

import httpx

from src.mvp.room_resolver import LIVE_ORIGIN, USER_AGENT
from . import MIB
from .flv_segmenter import FlvSegmenter, InvalidStream, NoEntry
from .hls_recorder import HlsSegmenter, playlist
from .quality import media_url, ordered, tier_rank, LABELS
from .segments import KEY, SegmentWriter, fault
from .space import can_record, error_code, format_exception_detail, sanitize_error_detail

BACKOFF = (3, 6, 12, 24, 30, 60)
IDLE_SECONDS = 30
UPGRADE_CHECK_INTERVAL_SEC = 5.0
UPGRADE_MIN_STABLE_SEC = 10.0
UPGRADE_FAIL_COOLDOWN_SEC = 120.0
UPGRADE_BACKOFF_FACTORS = (1.0, 5.0, 15.0)
_UNSUPPORTED_STREAM_MARKERS = (
    "不支持的视频包",
    "不支持的音频包",
    "TS 无 AVC 视频",
    "不支持加密、索引或非 TS 播放列表",
)
logger = logging.getLogger(__name__)


def _is_unsupported_stream_error(exc: Exception) -> bool:
    return isinstance(exc, InvalidStream) and any(marker in str(exc) for marker in _UNSUPPORTED_STREAM_MARKERS)


def _candidate_path(item: dict) -> str:
    url = item.get("url")
    if not isinstance(url, str) or not url:
        return ""
    try:
        return urlsplit(url).path or ""
    except ValueError:
        return ""


class DiskStopped(Exception):
    pass


class LiveIdleTimeout(TimeoutError):
    pass


class UpgradeStream(Exception):
    """常规游客查房发现更优清晰度时触发平滑切段升档。"""
    def __init__(self, candidates):
        super().__init__("upgrade_stream")
        self.candidates = candidates


class SessionClosed(Exception):
    """会话已结束、停录或关闭原始流开关，平滑退出拉流循环。"""
    pass


class MediaHTTP:
    """直接用传输层，跳转时也只构造无 Cookie、无登录态的全新请求。"""
    def __init__(self, transport=None):
        # T162：懒加载复用全局共享 SSL 证书上下文，且禁用系统环境变量代理。
        self.transport = transport

    async def _get_transport(self):
        if self.transport is not None:
            return self.transport
        from src.companion.http_context import shared_context
        ctx = await shared_context()
        if self.transport is None:
            self.transport = httpx.AsyncHTTPTransport(retries=0, verify=ctx, trust_env=False)
        return self.transport

    @asynccontextmanager
    async def open(self, url):
        transport = await self._get_transport()
        for _ in range(5):
            if not media_url(url):
                raise InvalidStream("媒体地址无效")
            req = httpx.Request("GET", url, headers={"Referer": LIVE_ORIGIN + "/", "User-Agent": USER_AGENT,
                                "Accept-Encoding": "identity"}, extensions={"timeout": httpx.Timeout(30).as_dict()})
            response = await transport.handle_async_request(req)
            try:
                if response.is_redirect and "location" in response.headers:
                    url = urljoin(url, response.headers["location"])
                    continue
                if response.status_code != 200:
                    raise InvalidStream(f"媒体响应 {response.status_code}")
                yield url, response
                return
            finally:
                await response.aclose()
        raise InvalidStream("媒体跳转过多")

    async def get(self, url, limit):
        async with self.open(url) as (actual, response):
            content = bytearray()
            async for data in response.aiter_raw():
                if len(content) + len(data) > limit:
                    raise InvalidStream("分片超过读取预算")
                content.extend(data)
            size = response.headers.get("content-length")
            if size and (not size.isdecimal() or int(size) != len(content)):
                raise InvalidStream("分片长度不符")
            return actual, content

    async def close(self):
        transport = self.transport
        self.transport = None
        if transport is not None:
            await transport.aclose()


async def _disk_call(func, *args):
    # 取消网络任务不能打断已经交给线程的写入，更不能在写入中途封口。
    task = asyncio.create_task(asyncio.to_thread(func, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class Recorder:
    def __init__(self, store, session, live, refresh, first_media, defer, *, peek=None, http=None,
                 sleep=asyncio.sleep, clock=time.monotonic,
                 upgrade_check_sec=UPGRADE_CHECK_INTERVAL_SEC,
                 upgrade_stable_sec=UPGRADE_MIN_STABLE_SEC,
                 upgrade_cooldown_sec=UPGRADE_FAIL_COOLDOWN_SEC):
        self.store, self.session = store, session
        self.key = session["target_id"], session["session_key"]
        self.live, self.refresh, self.first_media, self.defer = live, refresh, first_media, defer
        self.peek = peek
        self.http, self.sleep, self.clock = http or MediaHTTP(), sleep, clock
        self.upgrade_check_sec = upgrade_check_sec
        self.upgrade_stable_sec = upgrade_stable_sec
        self.upgrade_cooldown_sec = upgrade_cooldown_sec
        self.failures = 0
        self.gap_start = self.clock()
        self.last_media = None
        self.next_space_check = 0
        self.since_check = 0
        self._upgrade_cooldowns = {}
        self._upgrade_fail_counts = {}
        self._blocked_candidates = set()
        self._blocked_paths = set()
        self._last_peek_key = None
        self._next_upgrade_check = 0.0

    def _is_blocked(self, item) -> bool:
        key = (item.get("tier"), item.get("protocol"))
        if key in self._blocked_candidates:
            return True
        path = _candidate_path(item)
        return bool(path and path in self._blocked_paths)

    def _filter_blocked(self, rows):
        return [item for item in rows if not self._is_blocked(item)]

    def _filter_cooldown(self, rows, now):
        return [
            item for item in rows
            if not self._is_blocked(item)
            and self._upgrade_cooldowns.get((item.get("tier"), item.get("protocol")), 0.0) <= now
        ]

    def _mark_candidate_failure(self, item, exc=None):
        if self.last_media is not None:
            return
        key = (item.get("tier"), item.get("protocol"))
        if exc is not None and _is_unsupported_stream_error(exc):
            self._blocked_candidates.add(key)
            path = _candidate_path(item)
            if path:
                self._blocked_paths.add(path)
            self._upgrade_cooldowns.pop(key, None)
            logger.info("原始流本场屏蔽不支持编码/格式候选 tier=%s protocol=%s reason=%s",
                        item.get("tier"), item.get("protocol"), exc)
            return
        count = self._upgrade_fail_counts.get(key, 0) + 1
        self._upgrade_fail_counts[key] = count
        factor = UPGRADE_BACKOFF_FACTORS[min(count - 1, len(UPGRADE_BACKOFF_FACTORS) - 1)]
        delay = self.upgrade_cooldown_sec * factor
        self._upgrade_cooldowns[key] = self.clock() + delay

    def _clear_candidate_cooldown(self, item):
        key = (item.get("tier"), item.get("protocol"))
        self._upgrade_fail_counts.pop(key, None)
        self._upgrade_cooldowns.pop(key, None)

    async def _call_peek(self):
        if self.peek is None:
            return None
        res = self.peek()
        return await res if inspect.isawaitable(res) else res

    async def _eligible_upgrade(self, current_candidate):
        if self.peek is None or self.last_media is None:
            return None
        now = self.clock()
        if now - self.started < self.upgrade_stable_sec or now < self._next_upgrade_check:
            return None
        self._next_upgrade_check = now + self.upgrade_check_sec
        peeked = await self._call_peek()
        if peeked is None:
            raise SessionClosed()
        stamp, rows = peeked
        min_tier = self.session["target_min_tier"]
        max_tier = self.session["target_max_tier"]
        active_cooldowns = tuple(sorted(k for k, until in self._upgrade_cooldowns.items() if until > now))
        blocked_keys = tuple(sorted(self._blocked_candidates))
        peek_key = (stamp, min_tier, max_tier, active_cooldowns, blocked_keys)
        if not stamp or peek_key == self._last_peek_key:
            return None
        self._last_peek_key = peek_key
        current_rank = tier_rank(current_candidate, min_tier, max_tier)
        ranked = ordered(self._filter_cooldown(rows, now), min_tier, max_tier)
        if ranked and tier_rank(ranked[0], min_tier, max_tier) < current_rank:
            return ranked
        return None

    def _record_first_media(self, tier, resolution, gap_sec):
        with self.store.transaction() as db:
            db.execute(f"""UPDATE origin_stream_sessions SET actual_tier=?,actual_label=?,actual_resolution=?,
                estimated_gap_sec=estimated_gap_sec+?,last_error_code=NULL,last_error_detail=NULL,updated_at=?
                WHERE {KEY} AND epoch=?""",
                (tier, LABELS[tier], resolution, gap_sec, time.time(), *self.key, self.session["epoch"]))

    def _record_reconnect(self, reason, detail=None):
        clean_detail = sanitize_error_detail(detail) or None
        with self.store.transaction() as db:
            db.execute(f"""UPDATE origin_stream_sessions SET reconnect_count=reconnect_count+1,
                last_error_code=?,last_error_detail=?,updated_at=? WHERE {KEY} AND epoch=?""",
                (reason, clean_detail, time.time(), *self.key, self.session["epoch"]))

    def _record_disk_stopped(self):
        with self.store.transaction() as db:
            if db.execute(f"""UPDATE origin_stream_sessions SET state='finalizing',disk_stopped=1
                    WHERE {KEY} AND epoch=?""", (*self.key, self.session["epoch"])).rowcount:
                fault(db, self.key, "disk_space_stopped")

    async def check_space(self):
        now = self.clock()
        if self.since_check < 64 * MIB and now < self.next_space_check:
            return
        if not await can_record(self.store, Path(self.session["recording_root"]), self.defer):
            raise DiskStopped()
        self.next_space_check, self.since_check = now + 30, 0

    async def progress(self, candidate, size, media):
        self.since_check += size
        if media:
            now = self.clock()
            if self.last_media is None:
                self._clear_candidate_cooldown(candidate)
                await self.first_media()
                await asyncio.to_thread(
                    self._record_first_media,
                    candidate["tier"],
                    candidate["resolution"],
                    max(0, now - self.gap_start),
                )
            self.failures = 0
            self.last_media = now
        await self.check_space()

    async def _flv(self, candidate, writer):
        parser = FlvSegmenter()

        def report_wait():
            detail = parser.take_wait()
            if detail:
                logger.warning("原始流等待入口 reason=%s 跳过音频=%d 视频=%d 等待=%.3fs", *detail)

        def write(data):
            media = False
            for block in parser.feed(data):
                writer.write(block)
                if parser.wait_since is not None and (block.cut or not media and self.last_media is None):
                    report_wait()
                media |= block.media
                if block.forced:
                    break
            return media

        try:
            async with self.http.open(candidate["url"]) as (_, response):
                async for data in response.aiter_raw(128 * 1024):
                    if not self.live():
                        return
                    before = writer.written
                    media = await _disk_call(write, data)
                    await self.progress(candidate, writer.written - before, media)
                    if parser.closed:
                        raise NoEntry()
                    if better := await self._eligible_upgrade(candidate):
                        raise UpgradeStream(better)
                    self._deadline()
                parser.finish()
        finally:
            report_wait()

    async def _hls(self, candidate, writer):
        # 新连接可能更换 CDN 和时钟，跨连接的空档由重连统计记录。
        parser = HlsSegmenter()
        while self.live():
            self._deadline()
            base, raw = await self.http.get(candidate["url"], MIB)
            listing = raw.decode("utf-8-sig")
            for item in parser.pending(playlist(base, listing)):
                if not self.live():
                    return
                _, data = await self.http.get(item.url, 64 * MIB)
                block = await _disk_call(parser.accept, item, data)
                if block:
                    await _disk_call(writer.write, block)
                    await self.progress(candidate, len(data), block.media)
                    self._deadline()
                    if block.forced:
                        raise NoEntry()
                    if better := await self._eligible_upgrade(candidate):
                        raise UpgradeStream(better)
            if "#EXT-X-ENDLIST" in listing:
                return
            await self.sleep(1)

    def _deadline(self):
        left = (self.last_media if self.last_media is not None else self.started) + IDLE_SECONDS - self.clock()
        if left <= 0:
            raise LiveIdleTimeout()
        self.timeout.reschedule(asyncio.get_running_loop().time() + left)

    async def attempt(self, candidate):
        self.started, self.last_media = self.clock(), None
        writer = SegmentWriter(self.store, self.session, candidate["protocol"])
        try:
            async with asyncio.timeout(IDLE_SECONDS) as self.timeout:
                method = self._flv if candidate["protocol"] == "flv" else self._hls
                await method(candidate, writer)
        finally:
            await _disk_call(writer.close)

    async def run(self):
        pending_candidates = None
        try:
            while self.live():
                await self.check_space()
                reason, reason_detail = "no_stream", None
                upgraded = False
                if pending_candidates is not None:
                    if self.peek is not None and await self._call_peek() is None:
                        return
                    ranked_items = pending_candidates
                    pending_candidates = None
                    upgrading = True
                else:
                    upgrading = False
                    try:
                        candidates = await self.refresh()
                    except (httpx.HTTPError, TimeoutError, OSError, ValueError):
                        candidates = []
                    non_blocked = self._filter_blocked(candidates)
                    eligible = self._filter_cooldown(non_blocked, self.clock())
                    ranked_items = ordered(eligible or non_blocked, self.session["target_min_tier"], self.session["target_max_tier"])
                for item in ranked_items:
                    if not self.live():
                        return
                    try:
                        await self.attempt(item)
                        reason, reason_detail = "eof", None
                    except SessionClosed:
                        return
                    except UpgradeStream as up:
                        pending_candidates = up.candidates
                        upgraded = True
                        break
                    except NoEntry as exc:
                        reason, reason_detail = "forced_cut_no_entry", None
                        self._mark_candidate_failure(item, exc)
                        if upgrading and self.last_media is None:
                            continue
                        break
                    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
                        reason = type(exc).__name__
                        if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                            reason_detail = f"{reason}({exc.response.status_code})"
                        else:
                            reason_detail = format_exception_detail(exc)
                        self._mark_candidate_failure(item, exc)
                    except OSError as exc:
                        reason = type(exc).__name__
                        reason_detail = format_exception_detail(exc)
                        if error_code(exc) == "disk_full":
                            root = Path(self.session["recording_root"])
                            await self.defer(root)
                            self.next_space_check = 0
                            await self.check_space()
                            break
                        self._mark_candidate_failure(item, exc)
                    if self.last_media is not None:
                        break
                if not self.live():
                    return
                if upgraded:
                    if self.last_media is not None:
                        self.gap_start = self.last_media
                        self.last_media = None
                    continue
                if self.last_media is not None:
                    self.gap_start = self.last_media
                    self.last_media = None
                await asyncio.to_thread(self._record_reconnect, reason, reason_detail)
                delay = BACKOFF[min(self.failures, len(BACKOFF) - 1)]
                self.failures += 1
                await self.sleep(delay)
        except DiskStopped:
            await asyncio.to_thread(self._record_disk_stopped)
        finally:
            await self.http.close()
