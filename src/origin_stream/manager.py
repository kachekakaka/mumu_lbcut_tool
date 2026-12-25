"""异步旁路只消费调度器已接纳的房态。后台每轮按顺序推进一个收尾任务。"""
import asyncio
import json
import logging
from pathlib import Path
import time

from src.orchestrator import recording_archive, baidu_ledger
from .finalization import Finalization, recover
from .recorder import Recorder, _disk_call
from .segments import KEY, fault
from .space import RESUME_FLOOR, available as disk_available, format_exception_detail

log = logging.getLogger(__name__)
ACTIVE = """SELECT o.*,t.nickname,t.created_at,c.min_tier,c.max_tier
    FROM origin_stream_sessions o JOIN targets t ON t.id=o.target_id AND t.session_key=o.session_key
    JOIN origin_stream_settings c ON c.target_id=t.id
    JOIN target_session_identity i ON i.target_id=t.id
    WHERE t.enabled=1 AND c.enabled=1 AND t.trusted_status='live'
    AND o.state IN ('recording','queued') AND i.room_id=o.room_id AND i.anchor_uid=o.anchor_uid
    AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)
    ORDER BY t.priority ASC,t.created_at ASC,t.id ASC"""
DISK_STOPPED_RESUMABLE = """SELECT o.target_id,o.session_key,o.recording_root,o.epoch
    FROM origin_stream_sessions o JOIN targets t ON t.id=o.target_id AND t.session_key=o.session_key
    JOIN origin_stream_settings c ON c.target_id=t.id
    JOIN target_session_identity i ON i.target_id=t.id
    WHERE o.disk_stopped=1 AND o.state IN ('finalizing','finished') AND o.writer_epoch IS NULL
    AND t.enabled=1 AND c.enabled=1 AND t.trusted_status='live'
    AND i.room_id=o.room_id AND i.anchor_uid=o.anchor_uid
    AND (t.auto_record=1 OR t.record_session_key=t.session_key)
    AND (t.suppressed_session IS NULL OR t.suppressed_session<>t.session_key)
    AND COALESCE(t.note,'') NOT LIKE 'needs_fix: %'
    AND COALESCE(o.last_error_code,'')<>'stopped_by_user'
    AND COALESCE(o.permanent_error_code,'')<>'stopped_by_user'
    AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)
    ORDER BY t.priority ASC,t.created_at ASC,t.id ASC"""


def _key(session):
    return session["target_id"], session["session_key"]


def bind_directory(store, session):
    key = _key(session)
    row = store.row(f"SELECT * FROM recording_sessions WHERE {KEY}", key)
    directory = recording_archive.resolve_room_directory(
        store, session["recording_root"], session["anchor_uid"], session["room_id"],
        row["nickname"], row["started_at"], session["session_key"])
    with store.transaction() as db:
        db.execute(f"UPDATE recording_sessions SET recording_directory=? WHERE {KEY}", (str(directory), *key))
        db.execute(f"UPDATE origin_stream_sessions SET directory=? WHERE {KEY}", (str(directory), *key))
    session["directory"] = str(directory)


class OriginStreamManager:
    def __init__(
        self,
        runtime,
        *,
        capacity=4,
        recorder=Recorder,
        poll_interval_sec: float = 1.0,
        finalize_interval_sec: float = 3.0,
        idle_poll_interval_sec: float = 5.0,
    ):
        self.runtime = runtime
        self.capacity, self.recorder = capacity, recorder
        self.poll_interval_sec = poll_interval_sec
        self.finalize_interval_sec = finalize_interval_sec
        self.idle_poll_interval_sec = idle_poll_interval_sec
        self.writers = {}
        self.finalization = None
        self.closing = False
        self._wake = asyncio.Event()
        self._finalize_wake = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._last_sync_idle = False

    def wake(self) -> None:
        def _trigger():
            self._wake.set()
            self._finalize_wake.set()

        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is not loop:
                loop.call_soon_threadsafe(_trigger)
                return
        _trigger()

    @property
    def store(self):
        return self.runtime.store

    def _current(self, session):
        row = self.store.row("""SELECT c.min_tier,c.max_tier FROM origin_stream_sessions o
            JOIN targets t ON t.id=o.target_id AND t.session_key=o.session_key
            JOIN target_session_identity i ON i.target_id=t.id
            JOIN origin_stream_settings c ON c.target_id=t.id AND c.enabled=1
            WHERE t.id=? AND t.session_key=? AND o.epoch=? AND t.enabled=1 AND t.trusted_status='live'
            AND o.state='recording' AND i.anchor_uid=? AND i.room_id=?
            AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)""",
            (*_key(session), session["epoch"], session["anchor_uid"], session["room_id"]))
        if row:
            session.update(target_min_tier=row["min_tier"], target_max_tier=row["max_tier"])
        return bool(row) and not self.closing

    def peek_candidates(self, session):
        """只读内存查房缓存并同步当前清晰度配置与会话有效性，不发额外网络请求。"""
        if not self._current(session):
            return None
        return self.store.origin_cache.get(session)

    async def candidates(self, session):
        cache = self.store.origin_cache
        if not await asyncio.to_thread(self._current, session):
            return []
        stamp, rows = cache.get(session)
        if not stamp or stamp == session.get("last_query") or time.time() - stamp > 60:
            cache.request(session["target_id"])
            for _ in range(15):
                await asyncio.sleep(.2)
                latest, new = cache.get(session)
                if latest > stamp:
                    stamp, rows = latest, new
                    break
        if not await asyncio.to_thread(self._current, session) or not stamp or time.time() - stamp > 60:
            return []
        session["last_query"] = stamp
        return list(rows)

    def _release_writer(self, key, epoch):
        with self.store.transaction() as db:
            db.execute(
                f"UPDATE origin_stream_sessions SET writer_epoch=NULL WHERE {KEY} AND writer_epoch=?",
                (*key, epoch),
            )

    def _claim_writer(self, key, epoch, waiting):
        with self.store.transaction() as db:
            return bool(db.execute(
                f"""UPDATE origin_stream_sessions SET state=?,writer_epoch=?
                    WHERE {KEY} AND epoch=? AND state IN ('recording','queued') AND writer_epoch IS NULL""",
                ("queued" if waiting else "recording", None if waiting else epoch, *key, epoch),
            ).rowcount)

    async def _record(self, session):
        key = _key(session)
        epoch = session["epoch"]

        async def bind():
            if not session["directory"]:
                await _disk_call(bind_directory, self.store, session)

        try:
            while await asyncio.to_thread(self._current, session):
                try:
                    await asyncio.to_thread(Path(session["recording_root"]).mkdir, parents=True, exist_ok=True)
                    task = self.recorder(
                        self.store,
                        session,
                        lambda: not self.closing,
                        lambda: self.candidates(session),
                        bind,
                        self.finalization.defer,
                        peek=lambda: asyncio.to_thread(self.peek_candidates, session),
                    )
                    await task.run()
                    break
                except Exception as exc:
                    log.warning("原始流将重试（%s）", format_exception_detail(exc))
                    await asyncio.sleep(60)
        finally:
            await asyncio.to_thread(self._release_writer, key, epoch)

    def _resume_disk_stopped(self) -> int:
        """同盘可用预算回升至 >= 12 GiB（2 GiB 回差）时，为低盘停拉且仍在播的原始流自动开新 epoch 续拉。"""
        if self.closing or self.store is None:
            return 0
        rows = self.store.rows(DISK_STOPPED_RESUMABLE)
        if not rows:
            return 0
        budget_by_root: dict[str, int | None] = {}
        resumed = 0
        now = time.time()
        for row in rows:
            root_str = row["recording_root"]
            if root_str not in budget_by_root:
                try:
                    budget_by_root[root_str] = disk_available(self.store, Path(root_str))
                except OSError:
                    budget_by_root[root_str] = None
            avail = budget_by_root[root_str]
            if avail is None or avail < RESUME_FLOOR:
                continue
            key = _key(row)
            with self.store.transaction() as db:
                updated = db.execute(
                    f"""UPDATE origin_stream_sessions
                        SET epoch=epoch+1,disk_stopped=0,state='queued',
                            last_error_code=NULL,last_error_detail=NULL,updated_at=?
                        WHERE {KEY} AND epoch=? AND disk_stopped=1
                          AND state IN ('finalizing','finished') AND writer_epoch IS NULL""",
                    (now, *key, row["epoch"]),
                ).rowcount
                if updated:
                    baidu_ledger.opened(db, key, origin=True)
            if updated:
                resumed += 1
                self.store.origin_cache.request(row["target_id"])
                log.info("原始流录像盘空间回升至 %.2f GiB，自动开新代次续拉 target=%s session=%s",
                         avail / (1024 ** 3), row["target_id"], row["session_key"])
        return resumed

    async def sync(self):
        if not self.closing:
            await asyncio.to_thread(self._resume_disk_stopped)
        desired = {_key(row): row for row in await asyncio.to_thread(self.store.rows, ACTIVE)}
        for key, (epoch, task) in list(self.writers.items()):
            if key not in desired or desired[key]["epoch"] != epoch:
                if not task.done() and not task.cancelling():
                    task.cancel()
            if task.done():
                if not task.cancelled() and task.exception():
                    log.warning("原始流写者异常（%s）", format_exception_detail(task.exception()))
                self.writers.pop(key)
                await asyncio.to_thread(self._release_writer, key, epoch)
        for key, row in desired.items():
            if key in self.writers or self.closing:
                continue
            waiting = len(self.writers) >= self.capacity
            if waiting and row["state"] == "queued":
                continue
            if not await asyncio.to_thread(self._claim_writer, key, row["epoch"], waiting):
                continue
            if not waiting:
                self.writers[key] = row["epoch"], asyncio.create_task(self._record(row))
        self._last_sync_idle = not desired and not self.writers

    def _recover(self):
        with self.store.transaction() as db:
            db.execute("UPDATE origin_stream_sessions SET writer_epoch=NULL WHERE writer_epoch IS NOT NULL")
        for row in self.store.rows("""SELECT * FROM origin_stream_sessions WHERE state!='finished'
                OR EXISTS (SELECT 1 FROM origin_stream_volumes v WHERE v.target_id=origin_stream_sessions.target_id
                AND v.session_key=origin_stream_sessions.session_key AND v.state='published' AND v.sources_cleaned=0)"""):
            key = _key(row)
            recover(self.store, key)

    def _bind_pending(self, key):
        session = self.store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key)
        if not session["directory"] and self.store.row(f"""SELECT 1 FROM origin_stream_segments
                WHERE {KEY} AND has_media=1 AND state='ready' LIMIT 1""", key):
            bind_directory(self.store, session)

    def _finish(self, key, epoch):
        with self.store.transaction() as db:
            row = db.execute(f"""SELECT * FROM origin_stream_sessions WHERE {KEY} AND epoch=?
                AND state='finalizing' AND writer_epoch IS NULL""", (*key, epoch)).fetchone()
            if not row or db.execute(f"""SELECT 1 FROM origin_stream_segments WHERE {KEY}
                    AND state IN ('recording','ready') LIMIT 1""", key).fetchone():
                return
            if not db.execute(f"SELECT 1 FROM origin_stream_volumes WHERE {KEY} AND state='published'", key).fetchone():
                fault(db, key, "no_media")
            now = time.time()
            db.execute(f"UPDATE origin_stream_sessions SET state='finished',updated_at=? WHERE {KEY}",
                       (now, *key))
            from src.orchestrator import session_ledger
            session_ledger.invalidate_check(db, key)
            session_ledger.close_session(db, *key, now=now, merge_grace_sec=self.store.merge_grace_sec(),
                                         new_archive=True, bypass_only=self.store.bypass_only)
            delivery = baidu_ledger.delivery(db, key)
            if delivery and not delivery["request_key"] and json.loads(delivery["binding"]).get("include_origin_stream", True):
                baidu_ledger.schedule(db, key, None, new_archive=True)

    def _pending_finalize(self):
        now = time.time()
        return self.store.rows("""WITH pending AS (
            SELECT target_id,session_key FROM origin_stream_sessions WHERE state='finalizing'
            UNION SELECT target_id,session_key FROM origin_stream_segments WHERE state='ready'
            UNION SELECT target_id,session_key FROM origin_stream_volumes
                WHERE (state='published' AND sources_cleaned=0 AND retry_at<=?)
                   OR (state IN ('preparing','deferred_space','retry_io') AND coalesce(retry_at,0)<=?))
            SELECT target_id,session_key,epoch,state,writer_epoch,directory FROM pending
            JOIN origin_stream_sessions USING(target_id,session_key) ORDER BY updated_at""",
            (now, now))

    async def _wait_event_or_stop(self, stop: asyncio.Event, wake_event: asyncio.Event, timeout: float):
        wait_stop = asyncio.create_task(stop.wait())
        wait_wake = asyncio.create_task(wake_event.wait())
        try:
            await asyncio.wait(
                {wait_stop, wait_wake},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for t in (wait_stop, wait_wake):
                if not t.done():
                    t.cancel()
            await asyncio.gather(wait_stop, wait_wake, return_exceptions=True)

    async def _finalize(self, stop):
        while not stop.is_set():
            self._finalize_wake.clear()
            pending = []
            try:
                pending = await asyncio.to_thread(self._pending_finalize)
                for row in pending:
                    if stop.is_set():
                        return
                    key = _key(row)
                    live = row["state"] in ("recording", "queued") or row["writer_epoch"] is not None
                    try:
                        if not row["directory"]:
                            await _disk_call(self._bind_pending, key)
                        await self.finalization.step(key, live)
                        if not live and row["state"] == "finalizing":
                            await asyncio.to_thread(self._finish, key, row["epoch"])
                    except Exception as exc:
                        log.warning("原始流收尾将在下一轮重试（%s）", format_exception_detail(exc))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("原始流收尾巡检将在下一轮重试（%s）", format_exception_detail(exc))
            idle = not pending and not self.writers
            timeout = self.idle_poll_interval_sec if idle else self.finalize_interval_sec
            await self._wait_event_or_stop(stop, self._finalize_wake, timeout)

    async def run(self, stop):
        if self.store is None:
            return
        self._loop = asyncio.get_running_loop()
        store = self.store
        store.add_wake_listener(self.wake)
        self.finalization = Finalization(store)
        while not stop.is_set():
            try:
                await asyncio.to_thread(self._recover)
                break
            except Exception as exc:
                log.warning("原始流启动对账将重试（%s）", format_exception_detail(exc))
                try:
                    await asyncio.wait_for(stop.wait(), 10)
                except TimeoutError:
                    pass
        finish = asyncio.create_task(self._finalize(stop))
        try:
            while not stop.is_set():
                self._wake.clear()
                try:
                    await self.sync()
                except Exception as exc:
                    log.warning("原始流调度将重试（%s）", format_exception_detail(exc))
                timeout = self.idle_poll_interval_sec if self._last_sync_idle else self.poll_interval_sec
                await self._wait_event_or_stop(stop, self._wake, timeout)
        finally:
            store.remove_wake_listener(self.wake)
            self.closing = True
            stop.set()
            self.finalization.shutdown.set()
            tasks = [t for _, t in self.writers.values()]
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await finish
