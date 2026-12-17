"""单场拉流循环。由调度器提供权威存活判断、候选刷新及磁盘让位。"""
import asyncio
from contextlib import asynccontextmanager
import logging
from pathlib import Path
import time
from urllib.parse import urljoin

import httpx

from src.mvp.room_resolver import LIVE_ORIGIN, USER_AGENT
from . import MIB
from .flv_segmenter import FlvSegmenter, InvalidStream, NoEntry
from .hls_recorder import HlsSegmenter, playlist
from .quality import media_url, ordered, LABELS
from .segments import KEY, SegmentWriter, fault
from .space import can_record, error_code

BACKOFF = (3, 6, 12, 24, 30, 60)
IDLE_SECONDS = 30
logger = logging.getLogger(__name__)


class DiskStopped(Exception):
    pass


class LiveIdleTimeout(TimeoutError):
    pass


class MediaHTTP:
    """直接用传输层，跳转时也只构造无 Cookie、无登录态的全新请求。"""
    def __init__(self):
        self.transport = httpx.AsyncHTTPTransport(retries=0)

    @asynccontextmanager
    async def open(self, url):
        for _ in range(5):
            if not media_url(url):
                raise InvalidStream("媒体地址无效")
            req = httpx.Request("GET", url, headers={"Referer": LIVE_ORIGIN + "/", "User-Agent": USER_AGENT,
                                "Accept-Encoding": "identity"}, extensions={"timeout": httpx.Timeout(30).as_dict()})
            response = await self.transport.handle_async_request(req)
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
        await self.transport.aclose()


async def _disk_call(func, *args):
    # 取消网络任务不能打断已经交给线程的写入，更不能在写入中途封口。
    task = asyncio.create_task(asyncio.to_thread(func, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class Recorder:
    def __init__(self, store, session, live, refresh, first_media, defer, *, http=None,
                 sleep=asyncio.sleep, clock=time.monotonic):
        self.store, self.session = store, session
        self.key = session["target_id"], session["session_key"]
        self.live, self.refresh, self.first_media, self.defer = live, refresh, first_media, defer
        self.http, self.sleep, self.clock = http or MediaHTTP(), sleep, clock
        self.failures = 0
        self.gap_start = self.clock()
        self.last_media = None
        self.next_space_check = 0
        self.since_check = 0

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
                await self.first_media()
                tier = candidate["tier"]
                with self.store.transaction() as db:
                    db.execute(f"""UPDATE origin_stream_sessions SET actual_tier=?,actual_label=?,actual_resolution=?,
                        estimated_gap_sec=estimated_gap_sec+?,last_error_code=NULL,updated_at=?
                        WHERE {KEY} AND epoch=?""",
                        (tier, LABELS[tier], candidate["resolution"], max(0, now - self.gap_start),
                         time.time(), *self.key, self.session["epoch"]))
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
                    if block.forced:
                        raise NoEntry()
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
        try:
            while self.live():
                await self.check_space()
                reason = "no_stream"
                try:
                    candidates = await self.refresh(self.failures < len(BACKOFF) or self.failures % 5 == 0)
                except (httpx.HTTPError, TimeoutError, OSError, ValueError):
                    candidates = []
                for item in ordered(candidates, self.session["target_min_tier"], self.session["target_max_tier"]):
                    if not self.live():
                        return
                    try:
                        await self.attempt(item)
                        reason = "eof"
                    except NoEntry:
                        reason = "forced_cut_no_entry"
                        break
                    except (httpx.HTTPError, TimeoutError, ValueError) as exc:
                        reason = type(exc).__name__
                    except OSError as exc:
                        reason = type(exc).__name__
                        if error_code(exc) == "disk_full":
                            root = Path(self.session["recording_root"])
                            await self.defer(root)
                            self.next_space_check = 0
                            await self.check_space()
                            break
                    if self.last_media is not None:
                        break
                if not self.live():
                    return
                if self.last_media is not None:
                    self.gap_start = self.last_media
                    self.last_media = None
                with self.store.transaction() as db:
                    db.execute(f"""UPDATE origin_stream_sessions SET reconnect_count=reconnect_count+1,
                        last_error_code=?,updated_at=? WHERE {KEY} AND epoch=?""",
                        (reason, time.time(), *self.key, self.session["epoch"]))
                delay = BACKOFF[min(self.failures, len(BACKOFF) - 1)]
                self.failures += 1
                await self.sleep(delay)
        except DiskStopped:
            with self.store.transaction() as db:
                if db.execute(f"""UPDATE origin_stream_sessions SET state='finalizing',disk_stopped=1
                        WHERE {KEY} AND epoch=?""", (*self.key, self.session["epoch"])).rowcount:
                    fault(db, self.key, "disk_space_stopped")
        finally:
            await self.http.close()
