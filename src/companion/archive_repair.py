"""只供历史核对使用。按房间取件，磁盘操作前后核实同一场次和两条队列。"""
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import stat

from .archive_writer import COMPANION_SUBDIR, META_FILE, MESSAGES_FILE
from .visitor_archive import SOURCES, LATEST, LOCK_DELAYS, lock_conflict
from .visitors import MILESTONES, VISITORS

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE INDEX IF NOT EXISTS companion_saved_due ON companion_refresh(retry_at) WHERE version>0;
CREATE INDEX IF NOT EXISTS companion_history_due ON companion_refresh(retry_at) WHERE version=0;
CREATE INDEX IF NOT EXISTS companion_visitor_due ON companion_visitor_work(retry_at);
CREATE TABLE IF NOT EXISTS companion_repair_faults(
 target_id TEXT NOT NULL, room_id TEXT NOT NULL, session_key TEXT, version INTEGER, token TEXT,
 kind TEXT NOT NULL, reason TEXT NOT NULL, PRIMARY KEY(target_id,room_id));
"""

# 分开走两个部分索引，避免每次巡检先给所有到期行排序。
SAVED = "SELECT target_id,room_id FROM companion_refresh WHERE version>0 AND retry_at<=? ORDER BY retry_at,rowid LIMIT ?"
HISTORY = "SELECT target_id,room_id FROM companion_refresh WHERE version=0 AND retry_at<=? ORDER BY retry_at,rowid LIMIT ?"
VISITOR = "SELECT target_id,room_id FROM companion_visitor_work WHERE retry_at<=? ORDER BY retry_at,rowid LIMIT ?"


def seed(db):
    # T87：开机仅巡检未终态场次或仍有未完成游客补导任务的场次，避免把全部已封口历史场塞回扫盘队列。
    db.execute("""INSERT OR IGNORE INTO companion_refresh(target_id,room_id,version,retry_at)
        SELECT c.target_id,c.room_id,0,COALESCE(v.retry_at,0) FROM companion_sessions c
        LEFT JOIN companion_visitor_work v USING(target_id,room_id)
        WHERE c.directory IS NOT NULL
          AND (c.state NOT IN ('finished','stopped') OR v.token IS NOT NULL)""")
    db.execute("""UPDATE companion_repair_faults AS f SET version=0 WHERE version IS NULL
        AND EXISTS (SELECT 1 FROM companion_refresh r JOIN companion_visitor_work v USING(target_id,room_id)
         WHERE r.target_id=f.target_id AND r.room_id=f.room_id AND r.version=0 AND v.token=f.token)""")


@dataclass(frozen=True)
class Work:
    key: tuple[str, str]
    version: int | None
    token: str | None
    row: dict
    root: Path | None

    @classmethod
    def read(cls, db, key):
        version, token = db.execute("""SELECT
            (SELECT version FROM companion_refresh WHERE target_id=? AND room_id=?),
            (SELECT token FROM companion_visitor_work WHERE target_id=? AND room_id=?)""", key + key).fetchone()
        item = db.execute("""SELECT session_key,anchor_uid,directory,state,updated_at,web_rid,message_count
            FROM companion_sessions WHERE target_id=? AND room_id=?
            ORDER BY updated_at DESC,rowid DESC LIMIT 1""", key).fetchone()
        row = dict(item) if item else {}
        root = None
        if row.get("directory") and row["anchor_uid"]:
            parent = Path(row["directory"]).parent
            candidate = parent.parent.parent
            bind_key = str(candidate), row["anchor_uid"], key[1]
            binding = db.execute("""SELECT directory FROM session_room_bindings
                WHERE recording_root=? AND anchor_uid=? AND room_id=?""", bind_key).fetchone()
            # 同一库格式的正式目录也可能只登记在场次上。已有房间绑定冲突时绝不回退。
            if not binding:
                binding = db.execute("""SELECT recording_directory AS directory FROM recording_sessions
                    WHERE target_id=? AND session_key=? AND recording_root=? AND anchor_uid=? AND room_id=?""",
                    (key[0], row["session_key"], *bind_key)).fetchone()
            if binding and binding["directory"] == str(parent):
                root = candidate
        return cls(key, version, token, row, root)

    def matches(self, db):
        return self == Work.read(db, self.key)

    def describe(self):
        name = "未绑定"
        if self.root:
            name = str(Path(self.row["directory"]).relative_to(self.root) / META_FILE)
        return "目标=%s 房间=%s 场次=%s 位置=%s" % (*self.key, self.row.get("session_key"), name)


class InvalidArchive(ValueError):
    """已确认的固定原因码。禁止把原始异常文本、文件内容写入台账或日志。"""


class ChangedArchive(RuntimeError):
    """核对期间档案发生替换，不能按历史缺失或损坏处理。"""


def _checked(path, *, directory=False):
    info = path.lstat()
    if (stat.S_ISLNK(info.st_mode)
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        raise InvalidArchive("reparse_point")
    if not (stat.S_ISDIR if directory else stat.S_ISREG)(info.st_mode):
        raise InvalidArchive("path_mismatch")
    return info


def _identity(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def unchanged(path, identity):
    return _identity(_checked(path)) == identity and path.resolve(strict=True) == path


def read_meta(work):
    row, root = work.row, work.root
    if not row.get("directory"):
        raise InvalidArchive("visitor_archive_missing")
    directory = Path(row["directory"])
    if (not root or not root.is_absolute() or str(root).startswith("\\\\") or ".." in directory.parts
            or len(directory.relative_to(root).parts) != 3 or directory.name != COMPANION_SUBDIR
            or directory.parent.parent.name.casefold() == "_录制中"):
        raise InvalidArchive("path_mismatch")
    for parent in (*reversed(root.parents), root):
        _checked(parent, directory=True)
    path = directory / META_FILE
    missing = "directory_missing"
    try:
        for parent in (directory.parent.parent, directory.parent, directory):
            _checked(parent, directory=True)
        missing = "meta_missing"
        identity = _identity(_checked(path))
    except FileNotFoundError as exc:
        _checked(root, directory=True)  # 核对中断盘仍是暂时故障
        raise InvalidArchive(missing) from exc
    try:
        with path.open("r", encoding="utf-8") as stream:
            if _identity(os.fstat(stream.fileno())) != identity:
                raise ChangedArchive
            meta = json.load(stream)
    except (ValueError, RecursionError) as exc:
        if not unchanged(path, identity):
            raise ChangedArchive from exc
        raise InvalidArchive("meta_corrupt") from exc
    if not unchanged(path, identity):
        raise ChangedArchive
    if not isinstance(meta, dict) or not meta:
        raise InvalidArchive("meta_corrupt")
    if (meta.get("room_id"), meta.get("anchor_uid"), meta.get("session_key")) != (
            work.key[1], row["anchor_uid"], row["session_key"]):
        raise InvalidArchive("owner_mismatch")
    if work.token is not None and work.token != meta.get("visitor_generation"):
        raise InvalidArchive("visitor_generation_mismatch")
    health = meta.get("rank_health") or {}
    sources = meta.get("visitor_sources") or {}
    if (not isinstance(health, dict) or any(not isinstance(health.get(k, {}), dict)
                                            for k in ("thousand", "audience34"))
            or not isinstance(sources, dict) or any(not isinstance(s, list) or len(s) != 3
                                                    for s in sources.values())):
        raise InvalidArchive("meta_corrupt")
    messages = None
    for name in ((*SOURCES, *LATEST, MILESTONES, VISITORS) if work.token is not None else (MESSAGES_FILE,)):
        try:
            info = _checked(directory / name)
            if name == MESSAGES_FILE:
                messages = _identity(info)
        except FileNotFoundError:
            if name == MESSAGES_FILE and (row["message_count"] or meta.get("message_count")):
                missing = "messages_missing"
            elif name == VISITORS and meta.get("visitors_sealed"):
                missing = "visitors_missing"
            elif name in sources and sources[name][1]:
                missing = "visitor_source_missing"
            else:
                continue  # 正常缺席的空项无需反复检查根盘
            _checked(root, directory=True)
            if not unchanged(path, identity):
                raise ChangedArchive from None
            raise InvalidArchive(missing) from None
    return path, identity, meta, messages


def check_messages(path, expected):
    try:
        actual = _identity(_checked(path))
    except FileNotFoundError:
        actual = None
    if expected != actual:
        raise ChangedArchive


def failure(exc):
    if isinstance(exc, InvalidArchive):
        return "confirmed", str(exc)
    if isinstance(exc, ChangedArchive):
        return "temporary", "archive_changed"
    if lock_conflict(exc) and hasattr(exc, "visitor_stage"):
        return "temporary", "visitor_lock"
    code = next(
        (value for attr in ("winerror", "errno", "sqlite_errorcode")
         if type(value := getattr(exc, attr, None)) is int),
        None,
    )
    reason = type(exc).__name__
    if code is not None:
        reason += f"_{code}"
    return "temporary", reason


def defer(store, work, problem, now):
    kind, reason = problem
    with store.transaction() as db:
        if not work.matches(db):
            return
        previous = db.execute("""SELECT kind,reason FROM companion_repair_faults
            WHERE target_id=? AND room_id=? AND session_key IS ? AND version IS ? AND token IS ?""",
            (*work.key, work.row.get("session_key"), work.version, work.token)).fetchone()
        if reason == "visitor_lock":
            prior = previous["reason"] if previous else None
            index = {"visitor_lock_1": 1, "visitor_lock_2": 2, "visitor_lock_3": 2}.get(prior, 0)
            delay = LOCK_DELAYS[index]
            reason = f"visitor_lock_{index + 1}"
        else:
            delay = 21600 if kind == "confirmed" else (300 if previous and previous["kind"] == kind else 60)
        retry_at = now + delay
        if work.version is not None:
            db.execute("UPDATE companion_refresh SET retry_at=? WHERE target_id=? AND room_id=? AND version=?",
                       (retry_at, *work.key, work.version))
        if work.token is not None:
            db.execute("UPDATE companion_visitor_work SET retry_at=? WHERE target_id=? AND room_id=? AND token=?",
                       (retry_at, *work.key, work.token))
        if previous and tuple(previous) == (kind, reason):
            return
        db.execute("INSERT OR REPLACE INTO companion_repair_faults VALUES(?,?,?,?,?,?,?)",
                   (*work.key, work.row.get("session_key"), work.version, work.token, kind, reason))
    if problem[1] == "visitor_lock":
        logger.warning("游客补导争锁延期 档次=%d 下次=%.3f", index + 1, retry_at)
    else:
        logger.warning("伴随历史核对延期 %s 原因=%s 下次=%.3f", work.describe(), reason, retry_at)
