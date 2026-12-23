"""源段的独占写入、停写封口和无卷恢复。只有持久化归属后才可写入。"""
from contextlib import contextmanager
import ctypes
import json
import os
from pathlib import Path
import re
import time

from src.orchestrator.baidu_evidence import checked, identity, local_root, require
from src.orchestrator.upload_platform import BridgeError

from .flv_segmenter import InvalidStream, MissingEntry, scan_flv
from .hls_recorder import scan_ts
from .space import compose_error_detail

SCHEMA = """
CREATE TABLE IF NOT EXISTS origin_stream_settings(
 target_id TEXT PRIMARY KEY REFERENCES targets(id), enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 min_tier INTEGER NOT NULL CHECK(min_tier BETWEEN 1 AND 5),
 max_tier INTEGER NOT NULL CHECK(max_tier BETWEEN 1 AND 5 AND min_tier<=max_tier), updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS origin_stream_sessions(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, stage_id TEXT NOT NULL UNIQUE,
 recording_root TEXT NOT NULL, room_id TEXT NOT NULL, anchor_uid TEXT NOT NULL, web_rid TEXT NOT NULL,
 epoch INTEGER NOT NULL, target_min_tier INTEGER NOT NULL, target_max_tier INTEGER NOT NULL,
 actual_tier INTEGER, actual_label TEXT, actual_resolution TEXT, state TEXT NOT NULL, directory TEXT,
 reconnect_count INTEGER NOT NULL DEFAULT 0, estimated_gap_sec REAL NOT NULL DEFAULT 0,
 hls_missing_segments INTEGER NOT NULL DEFAULT 0, permanent_error_code TEXT, permanent_error_detail TEXT,
 last_error_code TEXT, last_error_detail TEXT, started_at REAL NOT NULL DEFAULT 0, updated_at REAL NOT NULL, writer_epoch INTEGER,
 disk_stopped INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id,session_key)
);
CREATE TABLE IF NOT EXISTS origin_stream_segments(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, run_seq INTEGER NOT NULL, part_seq INTEGER NOT NULL,
 epoch INTEGER NOT NULL, raw_path TEXT NOT NULL UNIQUE, file_owner TEXT, file_identity TEXT,
 size_bytes INTEGER NOT NULL DEFAULT 0, protocol TEXT NOT NULL, codec_change INTEGER NOT NULL DEFAULT 0,
 forced_cut_no_entry INTEGER NOT NULL DEFAULT 0, discontinuity INTEGER NOT NULL DEFAULT 0,
 hls_seq_gap INTEGER NOT NULL DEFAULT 0, has_media INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL,
 volume_index INTEGER, started_at REAL NOT NULL, ended_at REAL, error_detail TEXT, signature TEXT,
 probe_retry_at REAL, probe_attempts INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id,session_key,run_seq,part_seq),
 FOREIGN KEY(target_id,session_key) REFERENCES origin_stream_sessions(target_id,session_key)
);
CREATE INDEX IF NOT EXISTS origin_pending ON origin_stream_segments(state,volume_index,target_id,session_key);
CREATE INDEX IF NOT EXISTS origin_status ON origin_stream_sessions(state,updated_at);
CREATE INDEX IF NOT EXISTS origin_sessions_started ON origin_stream_sessions(started_at DESC,target_id,session_key);
"""
KEY = "target_id=? AND session_key=?"
PART = KEY + " AND run_seq=? AND part_seq=?"


def fault(db, key, code, detail=None):
    db.execute(f"""UPDATE origin_stream_sessions SET permanent_error_code=coalesce(permanent_error_code,?),
        permanent_error_detail=coalesce(permanent_error_detail,?),last_error_code=?,updated_at=? WHERE {KEY}""",
               (code, detail or code, code, time.time(), *key))


def folder(root, *names, create=False):
    root = Path(root)
    local_root(root)
    result = root
    for name in names:
        require(name not in ("", ".", "..") and Path(name).name == name and ":" not in name, "目录名不安全")
        result /= name
        if create:
            result.mkdir(exist_ok=True)
        checked(result, directory=True)
    return result


def stage_path(session, run, part, protocol, create=False):
    stage = session["stage_id"]
    require(re.fullmatch("[0-9a-f]{32}", stage) and protocol in ("flv", "hls"), "暂存信息无效")
    directory = folder(session["recording_root"], "_录制中", "origin", stage, create=create)
    return directory / f"r{run:04d}_p{part:04d}.{'flv' if protocol == 'flv' else 'ts'}"


def verified_raw(session, row):
    path = stage_path(session, row["run_seq"], row["part_seq"], row["protocol"])
    require(path == Path(row["raw_path"]), "源段路径不一致")
    info = identity(checked(path))
    require(row["file_identity"] and info == json.loads(row["file_identity"]), "源段身份不符")
    return path


@contextmanager
def source_guard(path, expected):
    """Windows 共享读，拒绝写入、改名和删除，直到读取和核验全部完成。"""
    if os.name == "nt":
        import msvcrt
        from ctypes import wintypes as w
        api = ctypes.WinDLL("kernel32", use_last_error=True)
        api.CreateFileW.argtypes = [w.LPCWSTR, w.DWORD, w.DWORD, w.LPVOID, w.DWORD, w.DWORD, w.HANDLE]
        api.CreateFileW.restype = w.HANDLE
        handle = api.CreateFileW(str(path), 0x80000000, 1, None, 3, 0x00200000, None)
        if handle == w.HANDLE(-1).value:
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            fd = msvcrt.open_osfhandle(handle, os.O_RDONLY | os.O_BINARY)
        except BaseException:
            api.CloseHandle(w.HANDLE(handle))
            raise
        file = os.fdopen(fd, "rb")
    else:
        file = path.open("rb")
    with file:
        require(identity(os.fstat(file.fileno())) == expected == identity(checked(path)), "源段身份变化")
        yield file
        require(identity(checked(path)) == expected, "源段读取期间发生变化")


def next_run(store, key):
    return store.row(f"SELECT coalesce(max(run_seq),0)+1 AS n FROM origin_stream_segments WHERE {KEY}", key)["n"]


def _failed(store, part, code, *, info=None, cause=None, detail=None):
    with store.transaction() as db:
        if info is not None:
            db.execute(f"""UPDATE origin_stream_segments SET file_identity=?,size_bytes=?,has_media=1
                         WHERE {PART} AND state='recording'""", (json.dumps(info), info[2], *part))
        base = code if not cause else f"{code}:{cause}"
        stored = compose_error_detail(base, detail)
        db.execute(f"""UPDATE origin_stream_segments SET state='failed',error_detail=?,
                      ended_at=coalesce(ended_at,?),probe_retry_at=NULL WHERE {PART}""", (stored, time.time(), *part))
        fault(db, part[:2], "crash_truncated_segment" if code == "truncated_on_crash" else code, stored)


def _seal(store, part, path, owner, has_media, forced=False, expected=None):
    info = identity(checked(path))
    require(info[:2] == owner and (expected is None or info == expected), "录中源段身份不符")
    with store.transaction() as db:
        require(db.execute(f"""UPDATE origin_stream_segments SET state=?,file_identity=?,size_bytes=?,
            has_media=?,forced_cut_no_entry=?,ended_at=? WHERE {PART} AND state='recording' AND file_owner=?""",
            ("ready" if has_media else "skipped_empty", json.dumps(info), info[2], int(has_media),
             int(forced), time.time(), *part, json.dumps(owner))).rowcount, "源段已封口")
        if forced:
            fault(db, part[:2], "forced_cut_no_entry")
    if not has_media and identity(checked(path)) == info:
        path.unlink()


class SegmentWriter:
    """一条拉流连接的写者。调用方保证所有写操作按顺序完成后再 close。"""
    def __init__(self, store, session, protocol, run=None):
        self.store, self.session, self.protocol = store, session, protocol
        self.key = session["target_id"], session["session_key"]
        self.run = run if run is not None else next_run(store, self.key)
        self.part = 0
        self.file = None
        self.has_media = False
        self.written = 0

    def _open(self, block):
        self.part += 1
        self.pk = (*self.key, self.run, self.part)
        self.path = stage_path(self.session, self.run, self.part, self.protocol, create=True)
        with self.store.transaction() as db:
            require(db.execute(f"SELECT 1 FROM origin_stream_sessions WHERE {KEY} AND epoch=?",
                               (*self.key, self.session["epoch"])).fetchone(), "原始流代次已失效")
            db.execute("""INSERT INTO origin_stream_segments(target_id,session_key,run_seq,part_seq,
                epoch,raw_path,protocol,state,started_at,codec_change,discontinuity,hls_seq_gap)
                VALUES(?,?,?,?,?,?,?,'recording',?,?,?,?)""",
                       (*self.pk, self.session["epoch"], str(self.path), self.protocol, time.time(),
                        int(block.cut == "codec_change"), int(block.discontinuity), block.missed))
            if block.missed:
                db.execute(f"""UPDATE origin_stream_sessions SET hls_missing_segments=hls_missing_segments+?
                        WHERE {KEY}""", (block.missed, *self.key))
                fault(db, self.key, "hls_segments_missed")
        try:
            file = self.path.open("xb")
        except OSError:
            _failed(self.store, self.pk, "raw_open_failed")
            raise
        try:
            self.owner = identity(os.fstat(file.fileno()))[:2]
            with self.store.transaction() as db:
                require(db.execute(f"""UPDATE origin_stream_segments SET file_owner=?
                    WHERE {PART} AND file_owner IS NULL AND state='recording'""",
                    (json.dumps(self.owner), *self.pk)).rowcount, "无法确认新源段归属")
        except BaseException:
            file.close()
            _failed(self.store, self.pk, "raw_owner_failed")
            raise
        self.file = file
        self.has_media = False

    def write(self, block):
        if block.cut:
            self.close()
        if not self.file:
            self._open(block)
        try:
            self.file.write(block.data)
        except OSError:
            file, self.file = self.file, None
            try:
                file.close()
            finally:
                _failed(self.store, self.pk, "raw_write_failed")
            raise
        self.written += len(block.data)
        self.has_media |= block.media
        if block.forced:
            self.close(forced=True)

    def close(self, forced=False):
        if self.file:
            file, self.file = self.file, None
            try:
                file.close()
                _seal(self.store, self.pk, self.path, self.owner, self.has_media, forced)
            except (OSError, BridgeError):
                _failed(self.store, self.pk, "raw_close_failed")
                raise


def recover_segments(store, key):
    """仅在旧写者已回收后执行。无事务持锁扫描大文件，不修剪崩溃尾包。"""
    session = store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key)
    rows = store.rows(f"""SELECT * FROM origin_stream_segments WHERE {KEY} AND volume_index IS NULL
        AND state IN ('recording','ready') ORDER BY run_seq,part_seq""", key)
    for row in rows:
        part = *key, row["run_seq"], row["part_seq"]
        try:
            if row["state"] == "ready":
                verified_raw(session, row)
                continue
            path = stage_path(session, row["run_seq"], row["part_seq"], row["protocol"])
            require(path == Path(row["raw_path"]), "源段路径不一致")
            if row["file_owner"] is None:
                try:
                    path.lstat()
                except FileNotFoundError:
                    with store.transaction() as db:
                        db.execute(f"""UPDATE origin_stream_segments SET state='skipped_empty',ended_at=?
                            WHERE {PART}""", (time.time(), *part))
                else:
                    _failed(store, part, "unowned_raw_file")
                continue
            owner = json.loads(row["file_owner"])
            info = identity(checked(path))
            require(info[:2] == owner, "原件归属不符")
            failure = None
            with source_guard(path, info) as source:
                try:
                    media = (scan_flv if row["protocol"] == "flv" else scan_ts)(source)
                except MissingEntry:
                    failure = "missing_entry_on_crash"
                except InvalidStream:
                    failure = "truncated_on_crash"
            if failure:
                _failed(store, part, failure, info=info)
                continue
            _seal(store, part, path, owner, media, expected=info)
        except (OSError, BridgeError, ValueError):
            _failed(store, part, "raw_identity_invalid")
