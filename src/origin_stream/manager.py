"""异步旁路只消费调度器已接纳的房态。后台每轮按顺序推进一个收尾任务。"""
import asyncio
import json
import logging
from pathlib import Path
import time

from src.mvp.room_resolver import _user_id
from src.orchestrator import recording_archive, baidu_ledger
from .finalization import Finalization, recover
from .quality import extract_candidates
from .recorder import Recorder, _disk_call
from .segments import KEY, fault

log = logging.getLogger(__name__)
ACTIVE = """SELECT o.*,t.nickname,t.created_at,c.min_tier,c.max_tier
    FROM origin_stream_sessions o JOIN targets t ON t.id=o.target_id AND t.session_key=o.session_key
    JOIN origin_stream_settings c ON c.target_id=t.id
    JOIN target_session_identity i ON i.target_id=t.id
    WHERE t.enabled=1 AND c.enabled=1 AND t.trusted_status='live'
    AND o.state IN ('recording','queued') AND i.room_id=o.room_id AND i.anchor_uid=o.anchor_uid
    AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)
    ORDER BY t.created_at,t.id"""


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


def _borrowed(raw, session):
    payload = json.loads(raw)
    room = payload["data"]["data"][0]
    if (payload.get("status_code") != 0 or str(room.get("status")) != "2"
            or str(room.get("id_str") or room.get("id")) != session["room_id"]
            or _user_id(room.get("owner") or payload["data"].get("user")) != session["anchor_uid"]):
        return []
    return extract_candidates(room.get("stream_url"))


class OriginStreamManager:
    def __init__(self, runtime, gate, *, capacity=4, recorder=Recorder):
        self.runtime, self.gate = runtime, gate
        self.capacity, self.recorder = capacity, recorder
        self.writers = {}
        self.finalization = None
        self.closing = False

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

    async def candidates(self, session, borrow):
        cache = self.store.origin_cache
        if not self._current(session):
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
        if not self._current(session) or not stamp or time.time() - stamp > 60:
            return []
        session["last_query"] = stamp
        if borrow and self.gate is not None and not any(r["tier"] == session["target_max_tier"] for r in rows):
            raw = await self.gate.http_get_stream_enter(session["web_rid"])
            if not self._current(session):
                return []
            latest, new = cache.get(session)
            if stamp != latest:
                return new
            if raw:
                try:
                    extra = _borrowed(raw, session)
                    seen = {r["url"] for r in extra}
                    return extra + [r for r in rows if r["url"] not in seen]
                except (ValueError, LookupError, TypeError, AttributeError):
                    pass
        return rows

    async def _record(self, session):
        key = _key(session)
        epoch = session["epoch"]

        async def bind():
            if not session["directory"]:
                await _disk_call(bind_directory, self.store, session)

        try:
            while self._current(session):
                try:
                    await asyncio.to_thread(Path(session["recording_root"]).mkdir, parents=True, exist_ok=True)
                    task = self.recorder(self.store, session, lambda: not self.closing,
                                         lambda borrow: self.candidates(session, borrow), bind, self.finalization.defer)
                    await task.run()
                    break
                except Exception as exc:
                    log.warning("原始流将重试（%s）", type(exc).__name__)
                    await asyncio.sleep(60)
        finally:
            with self.store.transaction() as db:
                db.execute(f"""UPDATE origin_stream_sessions SET writer_epoch=NULL WHERE {KEY}
                    AND writer_epoch=?""", (*key, epoch))

    async def sync(self):
        desired = {_key(row): row for row in self.store.rows(ACTIVE)}
        for key, (epoch, task) in list(self.writers.items()):
            if key not in desired or desired[key]["epoch"] != epoch:
                if not task.done() and not task.cancelling():
                    task.cancel()
            if task.done():
                if not task.cancelled() and task.exception():
                    log.warning("原始流写者异常（%s）", type(task.exception()).__name__)
                self.writers.pop(key)
                with self.store.transaction() as db:
                    db.execute(f"UPDATE origin_stream_sessions SET writer_epoch=NULL WHERE {KEY} AND writer_epoch=?",
                               (*key, epoch))
        for key, row in desired.items():
            if key in self.writers or self.closing:
                continue
            waiting = len(self.writers) >= self.capacity
            if waiting and row["state"] == "queued":
                continue
            with self.store.transaction() as db:
                if not db.execute(f"""UPDATE origin_stream_sessions SET state=?,writer_epoch=?
                        WHERE {KEY} AND epoch=? AND state IN ('recording','queued') AND writer_epoch IS NULL""",
                        ("queued" if waiting else "recording", None if waiting else row["epoch"], *key, row["epoch"])).rowcount:
                    continue
            if not waiting:
                self.writers[key] = row["epoch"], asyncio.create_task(self._record(row))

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
            db.execute(f"UPDATE origin_stream_sessions SET state='finished',updated_at=? WHERE {KEY}",
                       (time.time(), *key))
            delivery = baidu_ledger.delivery(db, key)
            if delivery and not delivery["request_key"] and json.loads(delivery["binding"]).get("include_origin_stream", True):
                baidu_ledger.schedule(db, key, None, new_archive=True)

    async def _finalize(self, stop):
        while not stop.is_set():
            pending = self.store.rows("""WITH pending AS (
                SELECT target_id,session_key FROM origin_stream_sessions WHERE state='finalizing'
                UNION SELECT target_id,session_key FROM origin_stream_segments WHERE state='ready'
                UNION SELECT target_id,session_key FROM origin_stream_volumes
                    WHERE state='published' AND sources_cleaned=0 AND retry_at<=?)
                SELECT target_id,session_key,epoch,state,writer_epoch,directory FROM pending
                JOIN origin_stream_sessions USING(target_id,session_key) ORDER BY updated_at""",
                (time.time(),))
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
                        self._finish(key, row["epoch"])
                except Exception as exc:
                    log.warning("原始流收尾将在下一轮重试（%s）", type(exc).__name__)
            try:
                await asyncio.wait_for(stop.wait(), 3)
            except TimeoutError:
                pass

    async def run(self, stop):
        if self.store is None:
            return
        self.finalization = Finalization(self.store)
        while not stop.is_set():
            try:
                await asyncio.to_thread(self._recover)
                break
            except Exception as exc:
                log.warning("原始流启动对账将重试（%s）", type(exc).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), 10)
                except TimeoutError:
                    pass
        finish = asyncio.create_task(self._finalize(stop))
        try:
            while not stop.is_set():
                try:
                    await self.sync()
                except Exception as exc:
                    log.warning("原始流调度将重试（%s）", type(exc).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), 1)
                except TimeoutError:
                    pass
        finally:
            self.closing = True
            stop.set()
            self.finalization.shutdown.set()
            tasks = [t for _, t in self.writers.values()]
            for task in tasks:
                if not task.cancelling():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await finish
