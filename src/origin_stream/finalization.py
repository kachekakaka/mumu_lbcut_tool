"""按录制顺序探测和收尾。调度器每次只派一卷，允许运行中的拉流要求让位。"""
import asyncio
import json
from pathlib import Path
import threading
import time
from uuid import uuid4

from src.orchestrator.upload_platform import BridgeError
from .finalizer_process import run_process, ProcessFailure
from .recorder import _disk_call
from .segments import KEY, PART, folder, recover_segments, verified_raw, _failed
from .space import (
    FINALIZER_ERROR_DELAYS,
    IO_DELAYS,
    TIMEOUT_RETRY_DELAY,
    compose_error_detail,
    error_code,
    format_exception_detail,
    same_disk,
    sanitize_error_detail,
)
from .timeline import buckets, MAX_PARTS
from .volumes import reserve, recover_volume, process_volume, _mark

RETRYABLE_PROBE_CODES = ("io_error", "disk_full", "timeout_killed", "finalizer_error")


def recover(store, key):
    recover_segments(store, key)
    for row in store.rows(f"""SELECT volume_index FROM origin_stream_volumes WHERE {KEY} AND
            (state IN ('preparing','deferred_space','retry_io')
             OR (state='published' AND sources_cleaned=0)
             OR (state='failed' AND work_owner IS NOT NULL))
            ORDER BY volume_index""", key):
        recover_volume(store, (*key, row["volume_index"]))


def _retry_probe(store, key, row, code, detail=""):
    # 此时还不知道相邻源段是否兼容，保留原顺序和独立的探测重试预算。
    attempts = row["probe_attempts"]
    space = code == "disk_full"
    clean = sanitize_error_detail(detail)
    max_attempts = len(FINALIZER_ERROR_DELAYS) if code == "finalizer_error" else len(IO_DELAYS)
    if not space and attempts >= max_attempts:
        _failed(store, (*key, row["run_seq"], row["part_seq"]), "probe_retry_exhausted", cause=code, detail=clean)
        row["state"] = "failed"
        return
    if space:
        delay = 300
    elif code == "timeout_killed":
        delay = TIMEOUT_RETRY_DELAY
    elif code == "finalizer_error":
        delay = FINALIZER_ERROR_DELAYS[attempts]
    else:
        delay = IO_DELAYS[attempts]
    stored_detail = compose_error_detail(code, clean)
    with store.transaction() as db:
        db.execute(f"""UPDATE origin_stream_segments SET probe_retry_at=?,probe_attempts=?,error_detail=?
            WHERE {PART} AND state='ready'""", (time.time() + delay, attempts + int(not space), stored_detail,
                                               *key, row["run_seq"], row["part_seq"]))
    row["state"] = "recording"  # 仅在本次内存分桶中阻止越过待探测段


def _probe(store, key, session, parts, check_cancel, rows):
    entries = []
    for part in parts:
        if part["state"] == "ready" and not part["signature"]:
            if (part["probe_retry_at"] or 0) > time.time():
                part["state"] = "recording"
                break
            try:
                path = verified_raw(session, part)
            except (FileNotFoundError, BridgeError):
                _failed(store, (*key, part["run_seq"], part["part_seq"]), "raw_identity_invalid")
                part["state"] = "failed"
                continue
            except OSError as exc:
                _retry_probe(store, key, part, error_code(exc), format_exception_detail(exc))
                break
            entries.append(dict(path=str(path), identity=json.loads(part["file_identity"])))
            rows.append(part)
    if not entries:
        return
    parent = folder(session["recording_root"], "_录制中", "origin_work", create=True)
    manifest = parent / f"probe-{uuid4().hex}.json"
    with manifest.open("x", encoding="utf-8") as f:
        json.dump(dict(sources=entries, probe=True), f)
    try:
        result = run_process(manifest, check_cancel=check_cancel)
        check_cancel()
    finally:
        manifest.unlink(missing_ok=True)
    for row, value in zip(rows, result["signatures"], strict=True):
        pk = *key, row["run_seq"], row["part_seq"]
        if value.get("error"):
            err_code = value["error"]
            err_detail = value.get("detail", "")
            if err_code in RETRYABLE_PROBE_CODES:
                _retry_probe(store, key, row, err_code, err_detail)
                continue
            _failed(store, pk, err_code, detail=err_detail)
            row["state"] = "failed"
            continue
        row["signature"] = json.dumps(value["signature"])
        with store.transaction() as db:
            db.execute(f"""UPDATE origin_stream_segments SET signature=?,probe_retry_at=NULL,error_detail=NULL WHERE {PART}
                AND state='ready' AND volume_index IS NULL""", (row["signature"], *pk))


def prepare_next(store, key, live, check_cancel):
    session = store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key)
    if not session or not session["directory"]:
        return None
    # 上一段失败也必须构成断点，禁止跨过坏段拼接。已封口的空头不占桶。
    parts = store.rows(f"""SELECT * FROM origin_stream_segments WHERE {KEY}
        AND volume_index IS NULL AND state IN ('recording','ready','failed')
        AND (run_seq, part_seq) >= (SELECT run_seq,part_seq FROM origin_stream_segments WHERE {KEY}
          AND volume_index IS NULL AND state='ready' ORDER BY run_seq,part_seq LIMIT 1)
        ORDER BY run_seq,part_seq LIMIT ?""", (*key, *key, MAX_PARTS + 1))
    if not parts:
        return None
    attempted = []
    try:
        check_cancel()
        _probe(store, key, session, parts, check_cancel, attempted)
        check_cancel()
    except TimeoutError:
        # 进程树回收尚未确认，不把它算成已退出的超时，也不消耗探测预算。
        raise
    except (ProcessFailure, OSError) as exc:
        code = exc.code if isinstance(exc, ProcessFailure) else error_code(exc)
        if code == "shutdown":
            return None  # 源段仍为 ready，重启可直接探测，无需消耗重试次数。
        detail = sanitize_error_detail(exc.detail) if isinstance(exc, ProcessFailure) else format_exception_detail(exc)
        for part in attempted:
            if part["state"] == "ready" and not part["signature"]:
                if code not in RETRYABLE_PROBE_CODES:
                    _failed(store, (*key, part["run_seq"], part["part_seq"]), code, detail=detail)
                    continue
                _retry_probe(store, key, part, code, detail)
        return None
    batch = next(buckets(parts, live), None)
    if not batch:
        return None
    return reserve(store, key, batch)


class Finalization:
    """同工作区单写者。只有这一处可以派发或让位，任务结束即表示句柄已回收。"""
    def __init__(self, store):
        self.store = store
        self.active = None
        self.shutdown = threading.Event()
        self.space_needed = threading.Event()
        self.done = asyncio.Event()
        self.done.set()

    def check_cancel(self):
        # 让位只影响本次派发，关停对整个调度器有效。真实缺空间时仍需保留退避。
        if self.space_needed.is_set():
            raise ProcessFailure("disk_full")
        if self.shutdown.is_set():
            raise ProcessFailure("shutdown")

    async def step(self, key, live):
        if self.active is not None or self.shutdown.is_set():
            return False
        session = await asyncio.to_thread(
            self.store.row, f"SELECT recording_root FROM origin_stream_sessions WHERE {KEY}", key
        )
        if not session:
            return False
        self.active = key, Path(session["recording_root"])
        self.space_needed.clear()
        self.done.clear()
        try:
            return await _disk_call(self._step, key, live)
        finally:
            self.active = None
            self.done.set()

    def _step(self, key, live):
        cleanup = self.store.row(f"""SELECT volume_index FROM origin_stream_volumes WHERE {KEY}
            AND state='published' AND sources_cleaned=0 AND retry_at<=? LIMIT 1""", (*key, time.time()))
        if cleanup:
            recover_volume(self.store, (*key, cleanup["volume_index"]))
        row = self.store.row(f"""SELECT volume_index FROM origin_stream_volumes WHERE {KEY}
            AND state IN ('preparing','deferred_space','retry_io') AND coalesce(retry_at,0)<=?
            ORDER BY volume_index LIMIT 1""", (*key, time.time()))
        pk = (*key, row["volume_index"]) if row else prepare_next(self.store, key, live, self.check_cancel)
        if pk is None:
            return False
        process_volume(self.store, pk, self.check_cancel)
        return True

    def _defer_preparing(self, root):
        # 启动对账后待派发的旧卷仍计入预留，跨原始流与模拟器两表一起退让。
        for row in self.store.rows("""SELECT target_id,session_key,volume_index,recording_root
                FROM origin_stream_volumes WHERE state='preparing' AND work_owner IS NULL"""):
            if same_disk(row["recording_root"], root):
                _mark(self.store, (row["target_id"], row["session_key"], row["volume_index"]), "disk_full")
        now = time.time()
        with self.store.transaction() as db:
            for row in db.execute("""SELECT target_id,session_key,volume_index,recording_root
                    FROM simulator_volumes WHERE state='preparing' AND work_owner IS NULL""").fetchall():
                if same_disk(row["recording_root"], root):
                    db.execute("""UPDATE simulator_volumes
                        SET state='deferred_space',retry_at=?,error_code='disk_full',
                            work_dir_used_bytes=0,updated_at=?
                        WHERE target_id=? AND session_key=? AND volume_index=? AND state='preparing'""",
                        (now + 300, now, row["target_id"], row["session_key"], row["volume_index"]))

    async def defer(self, root):
        if self.active and same_disk(self.active[1], root):
            self.space_needed.set()
            await self.done.wait()
        await asyncio.to_thread(self._defer_preparing, root)
