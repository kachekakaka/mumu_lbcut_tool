"""同盘低频核算：只预留还没有变成实际磁盘占用的部分。"""
import errno
import json
import os
from pathlib import Path
import shutil

from . import GIB, MIB
from .timeline import MediaInvalid, PayloadMismatch

FLOOR = 10 * GIB
IO_DELAYS = (15, 30, 60, 120, 300)
TIMEOUT_MAX_RETRIES = 2
TIMEOUT_RETRY_DELAY = 300


def planned_peak(sizes):
    # 多段改单趟直出后不再落盘中间 part*.mp4，峰值空间与单段一致（1.2x + 256 MiB）。
    return (sum(sizes) * 12 + 9) // 10 + 256 * MIB


def used_bytes(work):
    with os.scandir(work) as entries:
        return sum(e.stat(follow_symlinks=False).st_size for e in entries if e.is_file(follow_symlinks=False))


def same_disk(path, root):
    return Path(path or "").drive.casefold() == root.drive.casefold()


def disk_free(root):
    return shutil.disk_usage(root).free


def _remaining_origin_db(db, root):
    rows = db.execute("""SELECT recording_root,planned_peak_bytes,work_dir_used_bytes
        FROM origin_stream_volumes WHERE state='preparing'""").fetchall()
    return sum(max(0, row["planned_peak_bytes"] - row["work_dir_used_bytes"]) for row in rows
               if same_disk(row["recording_root"], root))


def _remaining_sim_db(db, root):
    rows = db.execute("""SELECT c.source_id,j.recording_root FROM segment_checks c JOIN jobs j ON j.id=c.job_id
        WHERE c.phase IN ('ready','running','retry') AND c.source_id IS NOT NULL""").fetchall()
    return sum(json.loads(row["source_id"])[2] * 2 + 64 * MIB for row in rows
               if same_disk(row["recording_root"], root))


def remaining_origin(store, root):
    with store.read_snapshot() as db:
        return _remaining_origin_db(db, root)


def remaining_sim(store, root):
    with store.read_snapshot() as db:
        return _remaining_sim_db(db, root)


def available_from_free(db, root, free_bytes):
    return free_bytes - _remaining_sim_db(db, root) - _remaining_origin_db(db, root)


def available(store, root):
    return disk_free(root) - remaining_sim(store, root) - remaining_origin(store, root)


async def can_record(store, root, defer):
    if available(store, root) >= FLOOR:
        return True
    await defer(root)
    return available(store, root) >= FLOOR


def error_code(exc):
    if isinstance(exc, PayloadMismatch):
        return "payload_mismatch"
    if isinstance(exc, MediaInvalid) or (type(exc).__module__.startswith("av.")
                                        and type(exc).__name__ == "InvalidDataError"):
        return "media_invalid"
    if isinstance(exc, TimeoutError):
        return "timeout_killed"
    if isinstance(exc, FileExistsError):
        return "foreign_file_conflict"
    if isinstance(exc, FileNotFoundError):
        return "source_missing"
    if isinstance(exc, OSError):
        if exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) in (39, 112):
            return "disk_full"
        return "io_error"
    return "finalizer_error"


def retry(code, attempts, now):
    if code == "disk_full":
        return "deferred_space", attempts, now + 300, code
    if code == "timeout_killed":
        if attempts < TIMEOUT_MAX_RETRIES:
            return "retry_io", attempts + 1, now + TIMEOUT_RETRY_DELAY, code
        return "failed", attempts, None, code
    if code == "io_error":
        if attempts < len(IO_DELAYS):
            return "retry_io", attempts + 1, now + IO_DELAYS[attempts], code
        code = "io_retry_exhausted"
    return "failed", attempts, None, code
