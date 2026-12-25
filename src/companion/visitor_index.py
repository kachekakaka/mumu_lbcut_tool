"""每主播自然年观众索引库（T95 / T134 / T138 / ADR 0038）：按 <target_id>/visitors_YYYY.sqlite3 独立分库。"""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import re
import sqlite3
import threading
import time
from typing import Any, Iterator

from .archive_writer import META_FILE, PK_EVENTS_FILE
from .parser import _clean_id, _positive
from .pk_parser import is_anonymous_uid
from .pk_projection import extract_external_pk_appearances
from .readonly_pool import SHARED_READONLY_POOL
from .visitors import VISITORS, account, remove_book, valid_name

logger = logging.getLogger(__name__)

BEIJING = timezone(timedelta(hours=8))
VISITOR_INDEX_SUBDIR = "visitor_index"
SCHEMA_VERSION = 2
_YEAR_FILE_RE = re.compile(r"^visitors_(\d{4})\.sqlite3$")
_SAFE_TARGET_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_BATCH_KEYS = 200
_WRITE_LOCK = threading.Lock()

# session_appearance.flags 位掩码：无损压缩三态隐私标记（None/False/True）与冲突布尔标记
_HAS_HIDDEN = 1 << 0
_VAL_HIDDEN = 1 << 1
_HAS_RANK_HIDDEN = 1 << 2
_VAL_RANK_HIDDEN = 1 << 3
_HAS_IS_ANON = 1 << 4
_VAL_IS_ANON = 1 << 5
_FLAG_ID_PLACEHOLDER = 1 << 6
_FLAG_PLACEHOLDER_PRIVACY = 1 << 7
_FLAG_CONFLICT = 1 << 8
_FLAG_WCONFLICT = 1 << 9

_SCHEMA_V2 = """
CREATE TABLE IF NOT EXISTS indexed_session (
    session_id INTEGER PRIMARY KEY,
    room_id TEXT NOT NULL UNIQUE,
    anchor_uid TEXT,
    anchor_nickname TEXT,
    session_started_at REAL NOT NULL,
    visitor_generation TEXT,
    visitor_count INTEGER NOT NULL DEFAULT 0,
    indexed_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS person (
    id INTEGER PRIMARY KEY,
    uid TEXT,
    sec_uid TEXT,
    latest_nickname TEXT,
    nick_lower TEXT,
    latest_display_name TEXT,
    pay_grade_level INTEGER,
    first_seen_at REAL NOT NULL,
    last_seen_at REAL NOT NULL,
    session_count INTEGER NOT NULL DEFAULT 0,
    external_pk_count INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS person_uid ON person(uid) WHERE uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS person_sec_suf ON person(substr(sec_uid, -12)) WHERE sec_uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS person_nick_lower ON person(nick_lower) WHERE nick_lower IS NOT NULL;

CREATE TABLE IF NOT EXISTS person_alias (
    person_id INTEGER NOT NULL REFERENCES person(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    last_seen_at REAL NOT NULL,
    PRIMARY KEY(person_id, name)
);

CREATE TABLE IF NOT EXISTS session_appearance (
    id INTEGER PRIMARY KEY,
    session_id INTEGER NOT NULL REFERENCES indexed_session(session_id) ON DELETE CASCADE,
    person_id INTEGER REFERENCES person(id) ON DELETE SET NULL,
    uid TEXT,
    sec_uid TEXT,
    display_name TEXT,
    nickname TEXT,
    flags INTEGER NOT NULL DEFAULT 0,
    mystery_man INTEGER,
    fans_club_level INTEGER,
    pay_grade_level INTEGER,
    started_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS sa_sess_id ON session_appearance(session_id, id);
CREATE INDEX IF NOT EXISTS sa_sess_person ON session_appearance(session_id, person_id) WHERE person_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_person_started ON session_appearance(person_id, started_at DESC) WHERE person_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_sess_conflict_uid ON session_appearance(session_id, uid) WHERE person_id IS NULL AND uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_sess_conflict_sec ON session_appearance(session_id, substr(sec_uid, -12)) WHERE person_id IS NULL AND sec_uid IS NOT NULL;

CREATE TABLE IF NOT EXISTS pk_external_appearance (
    id INTEGER PRIMARY KEY,
    session_id INTEGER NOT NULL REFERENCES indexed_session(session_id) ON DELETE CASCADE,
    battle_id TEXT NOT NULL,
    peer_anchor_id TEXT NOT NULL,
    peer_anchor_nickname TEXT,
    peer_room_id TEXT,
    mode_label TEXT,
    person_id INTEGER REFERENCES person(id) ON DELETE SET NULL,
    uid TEXT,
    sec_uid TEXT,
    display_name TEXT,
    nickname TEXT,
    pay_grade_level INTEGER,
    score_value INTEGER,
    rank_position INTEGER,
    observed_at REAL NOT NULL,
    started_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS pkea_sess ON pk_external_appearance(session_id);
CREATE INDEX IF NOT EXISTS pkea_person_obs ON pk_external_appearance(person_id, observed_at DESC) WHERE person_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS pkea_peer_anchor ON pk_external_appearance(peer_anchor_id, observed_at DESC);
"""


def _validate_target_id(target_id: str) -> str:
    text = str(target_id or "").strip()
    if not _SAFE_TARGET_RE.fullmatch(text):
        raise ValueError(f"非法 target_id：{target_id!r}")
    return text


def index_dir(data_dir: Path) -> Path:
    return Path(data_dir) / VISITOR_INDEX_SUBDIR


def beijing_year(timestamp: float | None) -> int:
    ts = float(timestamp) if isinstance(timestamp, (int, float)) and timestamp > 0 else time.time()
    return datetime.fromtimestamp(ts, tz=BEIJING).year


def year_db_path(data_dir: Path, year: int, target_id: str) -> Path:
    safe_tid = _validate_target_id(target_id)
    return index_dir(data_dir) / safe_tid / f"visitors_{int(year):04d}.sqlite3"


def available_target_years(
    data_dir: Path,
    *,
    target_id: str | None = None,
    year: int | None = None,
) -> list[tuple[str, int, Path]]:
    """枚举 <data_dir>/visitor_index/<target_id>/visitors_YYYY.sqlite3，自动忽略旧根目录单库文件。"""
    root = index_dir(data_dir)
    if not root.is_dir():
        return []
    found: list[tuple[str, int, Path]] = []
    if target_id is not None:
        try:
            safe_tid = _validate_target_id(target_id)
        except ValueError:
            return []
        target_dirs = [root / safe_tid]
    else:
        try:
            target_dirs = [p for p in root.iterdir() if p.is_dir() and _SAFE_TARGET_RE.fullmatch(p.name)]
        except OSError:
            return []

    for tdir in target_dirs:
        if not tdir.is_dir():
            continue
        tid = tdir.name
        try:
            for child in tdir.iterdir():
                m = _YEAR_FILE_RE.match(child.name)
                if not m or not child.is_file():
                    continue
                y = int(m.group(1))
                if year is not None and y != year:
                    continue
                found.append((tid, y, child))
        except OSError:
            continue
    found.sort(key=lambda item: (-item[1], item[0]))
    return found


def available_years(data_dir: Path, *, target_id: str | None = None) -> list[int]:
    years = {y for _, y, _ in available_target_years(data_dir, target_id=target_id)}
    return sorted(years, reverse=True)


def connect_year(path: Path, *, readonly: bool = False, check_same_thread: bool = True) -> sqlite3.Connection:
    if readonly:
        db = sqlite3.connect(
            path.as_uri() + "?mode=ro",
            uri=True,
            timeout=0.5,
            check_same_thread=check_same_thread,
        )
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA cache_size=-4096")
            db.execute("PRAGMA busy_timeout=1000")
            ver = db.execute("PRAGMA user_version").fetchone()[0]
            if ver != SCHEMA_VERSION:
                raise sqlite3.DatabaseError(f"visitor_index_schema_mismatch: {ver}")
            return db
        except BaseException:
            db.close()
            raise

    path.parent.mkdir(parents=True, exist_ok=True)
    reset_needed = False
    if path.is_file():
        try:
            probe = sqlite3.connect(path, timeout=5.0)
            try:
                ver = probe.execute("PRAGMA user_version").fetchone()[0]
                if ver != SCHEMA_VERSION:
                    if ver != 0:
                        reset_needed = True
                    else:
                        has_tables = probe.execute(
                            "SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1"
                        ).fetchone() is not None
                        if has_tables:
                            reset_needed = True
            finally:
                probe.close()
        except sqlite3.DatabaseError:
            reset_needed = True
    if reset_needed:
        SHARED_READONLY_POOL.evict_path(path)
        remove_book(path)

    db = sqlite3.connect(path, timeout=5.0, check_same_thread=check_same_thread)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA cache_size=-4096")
        db.execute("PRAGMA busy_timeout=5000")
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.executescript(_SCHEMA_V2)
        db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
    except BaseException:
        db.close()
        raise
    return db


def open_year_readonly(path: Path, *, begin_read: bool = True):
    """从共享有界只读连接池借出主播年库只读连接（T149）。"""
    return SHARED_READONLY_POOL.acquire(
        path,
        kind="visitor_index",
        opener=lambda p: connect_year(p, readonly=True, check_same_thread=False),
        begin_read=begin_read,
    )


def _encode_flags(
    *,
    hidden: bool | None,
    rank_hidden: bool | None,
    is_anonymous: bool | None,
    id_placeholder: bool,
    placeholder_privacy: bool,
    conflict: bool,
    wconflict: bool,
) -> int:
    bits = 0
    if hidden is not None:
        bits |= _HAS_HIDDEN | (_VAL_HIDDEN if hidden else 0)
    if rank_hidden is not None:
        bits |= _HAS_RANK_HIDDEN | (_VAL_RANK_HIDDEN if rank_hidden else 0)
    if is_anonymous is not None:
        bits |= _HAS_IS_ANON | (_VAL_IS_ANON if is_anonymous else 0)
    if id_placeholder:
        bits |= _FLAG_ID_PLACEHOLDER
    if placeholder_privacy:
        bits |= _FLAG_PLACEHOLDER_PRIVACY
    if conflict:
        bits |= _FLAG_CONFLICT
    if wconflict:
        bits |= _FLAG_WCONFLICT
    return bits


def _decode_flags(bits: int) -> dict[str, Any]:
    out: dict[str, Any] = {
        "hidden": (bool(bits & _VAL_HIDDEN) if (bits & _HAS_HIDDEN) else None),
    }
    if bits & _HAS_RANK_HIDDEN:
        out["rank_hidden"] = bool(bits & _VAL_RANK_HIDDEN)
    if bits & _HAS_IS_ANON:
        out["is_anonymous"] = bool(bits & _VAL_IS_ANON)
    if bits & _FLAG_ID_PLACEHOLDER:
        out["id_placeholder"] = True
    if bits & _FLAG_PLACEHOLDER_PRIVACY:
        out["placeholder_privacy"] = True
    if bits & _FLAG_CONFLICT:
        out["conflict"] = True
    if bits & _FLAG_WCONFLICT:
        out["wconflict"] = True
    return out


def _appearance_row_to_profile(row: sqlite3.Row) -> dict[str, Any]:
    uid = row["p_uid"] if row["person_id"] is not None else row["uid"]
    sec_uid = row["p_sec_uid"] if row["person_id"] is not None else row["sec_uid"]
    display_name = row["display_name"]
    raw_nick = row["nickname"]
    nickname = display_name if raw_nick == "" else raw_nick
    result: dict[str, Any] = {
        "uid": uid,
        "sec_uid": sec_uid,
        "webcast_uid": None,
        "display_name": display_name,
        "nickname": nickname,
        "mystery_man": row["mystery_man"],
        "fans_club_level": row["fans_club_level"],
        "pay_grade_level": row["pay_grade_level"],
    }
    result.update(_decode_flags(int(row["flags"] or 0)))
    return result


def _stable_user_key(uid: str | None, sec_uid: str | None) -> str | None:
    if uid:
        return f"uid:{uid}"
    if sec_uid:
        return f"sec:{sec_uid}"
    return None


def _appearance_user_key(row: dict[str, Any]) -> str | None:
    if row.get("conflict"):
        return None
    uid = _clean_id(row.get("uid"))
    if uid:
        return f"uid:{uid}"
    sec = _clean_id(row.get("sec_uid"))
    if sec:
        return f"sec:{sec}"
    nick = str(row.get("nickname") or "").strip()
    return f"nick:{nick}" if nick else None


def _int_score(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def _recompute_person(db: sqlite3.Connection, person_id: int) -> None:
    """重算单个人物的最新昵称、真实历史曾用名（不含现用名）、财富等级与分离计数。"""
    room_rows = db.execute(
        """SELECT session_id, nickname, display_name, pay_grade_level, started_at
           FROM session_appearance
           WHERE person_id=?
           ORDER BY started_at ASC, id ASC""",
        (person_id,),
    ).fetchall()
    ext_rows = db.execute(
        """SELECT session_id, battle_id, peer_anchor_id,
                  nickname, display_name, pay_grade_level, observed_at, started_at
           FROM pk_external_appearance
           WHERE person_id=?
           ORDER BY observed_at ASC, id ASC""",
        (person_id,),
    ).fetchall()
    if not room_rows and not ext_rows:
        db.execute("DELETE FROM person WHERE id=?", (person_id,))
        return

    distinct_sessions = {int(r["session_id"]) for r in room_rows}
    distinct_ext = {
        (int(r["session_id"]), r["battle_id"], r["peer_anchor_id"])
        for r in ext_rows
    }
    timeline: list[tuple[float, int, str | None, str | None, int | None]] = []
    for idx, r in enumerate(room_rows):
        disp = r["display_name"]
        nick = disp if r["nickname"] == "" else r["nickname"]
        timeline.append((float(r["started_at"]), idx, nick, disp, r["pay_grade_level"]))
    base_idx = len(room_rows)
    for idx, r in enumerate(ext_rows):
        disp = r["display_name"]
        nick = disp if r["nickname"] == "" else r["nickname"]
        ts = float(r["observed_at"] or r["started_at"])
        timeline.append((ts, base_idx + idx, nick, disp, r["pay_grade_level"]))
    timeline.sort(key=lambda item: (item[0], item[1]))

    first_seen = timeline[0][0]
    last_seen = timeline[-1][0]
    latest_nick: str | None = None
    latest_display: str | None = None
    max_pay: int | None = None
    aliases: dict[str, float] = {}
    for ts, _ord, nick, disp, pay in timeline:
        if nick:
            latest_nick = nick
            prev_ts = aliases.get(nick)
            if prev_ts is None or ts > prev_ts:
                aliases[nick] = ts
        if disp:
            latest_display = disp
        if isinstance(pay, int) and pay > 0:
            max_pay = pay if max_pay is None else max(max_pay, pay)

    stored_display = None if latest_display == latest_nick else latest_display
    nick_lower = latest_nick.lower() if latest_nick else None
    db.execute(
        """UPDATE person
           SET latest_nickname=?, nick_lower=?, latest_display_name=?, pay_grade_level=?,
               first_seen_at=?, last_seen_at=?, session_count=?, external_pk_count=?
           WHERE id=?""",
        (
            latest_nick,
            nick_lower,
            stored_display,
            max_pay,
            first_seen,
            last_seen,
            len(distinct_sessions),
            len(distinct_ext),
            person_id,
        ),
    )
    db.execute("DELETE FROM person_alias WHERE person_id=?", (person_id,))
    former_aliases = [(person_id, name, ts) for name, ts in aliases.items() if name != latest_nick]
    if former_aliases:
        db.executemany(
            "INSERT INTO person_alias(person_id, name, last_seen_at) VALUES(?,?,?)",
            former_aliases,
        )


def _prefetch_existing_persons(
    db: sqlite3.Connection,
    uids: set[str],
    secs: set[str],
) -> tuple[dict[int, dict[str, Any]], dict[str, int], dict[str, int]]:
    """T150：按 _BATCH_KEYS 批量预加载本场涉及的全部既有 person 行到内存映射，替代 O(N) 逐条查询。"""
    person_by_id: dict[int, dict[str, Any]] = {}
    pid_by_uid: dict[str, int] = {}
    pid_by_sec: dict[str, int] = {}

    def _absorb(row: sqlite3.Row) -> None:
        pid = int(row["id"])
        if pid not in person_by_id:
            d = dict(row)
            if d["latest_display_name"] is None:
                d["latest_display_name"] = d["latest_nickname"]
            d["external_pk_count"] = int(d.get("external_pk_count") or 0)
            person_by_id[pid] = d
            if d["uid"]:
                pid_by_uid[d["uid"]] = pid
            if d["sec_uid"]:
                pid_by_sec[d["sec_uid"]] = pid

    uid_list = list(uids)
    for start in range(0, len(uid_list), _BATCH_KEYS):
        chunk = uid_list[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(f"SELECT * FROM person WHERE uid IN ({marks})", chunk):
            _absorb(row)

    sec_suffixes = list({s[-12:] for s in secs})
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"SELECT * FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})",
            chunk,
        ):
            if row["sec_uid"] in secs:
                _absorb(row)

    return person_by_id, pid_by_uid, pid_by_sec


def _apply_mem_person_incremental(
    row: dict[str, Any],
    *,
    person_id: int,
    nickname: str | None,
    display_name: str | None,
    pay_grade: int | None,
    started_at: float,
    increment_session: bool,
    increment_external_pk: bool,
    alias_upserts: dict[tuple[int, str], float],
    alias_deletes: set[tuple[int, str]],
) -> None:
    """在内存中演进单个人物增量状态并收集曾用名变更集，供事务末尾 executemany 批量落盘。"""
    prev_last_seen = float(row["last_seen_at"])
    first_seen = min(float(row["first_seen_at"]), started_at)
    last_seen = max(prev_last_seen, started_at)
    old_nick = row["latest_nickname"]
    latest_nick = old_nick
    latest_display = row["latest_display_name"]

    def _mark_upsert(name: str, ts: float) -> None:
        key = (person_id, name)
        alias_deletes.discard(key)
        prev = alias_upserts.get(key)
        if prev is None or ts > prev:
            alias_upserts[key] = ts

    def _mark_delete(name: str) -> None:
        key = (person_id, name)
        alias_upserts.pop(key, None)
        alias_deletes.add(key)

    if started_at >= prev_last_seen:
        if nickname:
            if old_nick and old_nick != nickname:
                _mark_upsert(old_nick, prev_last_seen)
            if nickname != old_nick:
                _mark_delete(nickname)
            latest_nick = nickname
        if display_name:
            latest_display = display_name
    else:
        if not latest_nick and nickname:
            latest_nick = nickname
            _mark_delete(nickname)
        elif nickname and nickname != latest_nick:
            _mark_upsert(nickname, started_at)
        if not latest_display and display_name:
            latest_display = display_name

    cur_pay = row["pay_grade_level"]
    new_pay = cur_pay
    if pay_grade is not None:
        new_pay = pay_grade if cur_pay is None else max(int(cur_pay), pay_grade)
    row["first_seen_at"] = first_seen
    row["last_seen_at"] = last_seen
    row["latest_nickname"] = latest_nick
    row["latest_display_name"] = latest_display
    row["pay_grade_level"] = new_pay
    if increment_session:
        row["session_count"] = int(row["session_count"]) + 1
    if increment_external_pk:
        row["external_pk_count"] = int(row.get("external_pk_count") or 0) + 1


def ingest_session(
    data_dir: Path,
    *,
    target_id: str,
    room_id: str,
    anchor_uid: str | None,
    anchor_nickname: str | None,
    session_started_at: float | None,
    visitor_generation: str | None,
    visitors_path: Path,
    pk_events_path: Path | None = None,
    now: float | None = None,
) -> int:
    """将单场已封口 visitors.jsonl 与外房 PK 贡献者幂等批量写入该主播对应自然年库（T150 批预取 + executemany），返回本房游客行数。"""
    safe_tid = _validate_target_id(target_id)
    started_at = float(session_started_at) if isinstance(session_started_at, (int, float)) and session_started_at > 0 else time.time()
    year = beijing_year(started_at)
    db_path = year_db_path(data_dir, year, safe_tid)
    indexed_at = time.time() if now is None else float(now)

    parsed_rows: list[dict[str, Any]] = []
    if visitors_path.is_file():
        with visitors_path.open("rb") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                if isinstance(item, dict):
                    parsed_rows.append(item)

    resolved_pk_path = pk_events_path if pk_events_path is not None else (visitors_path.parent / PK_EVENTS_FILE)
    external_pk_rows: list[dict[str, Any]] = []
    if resolved_pk_path.is_file():
        pk_records: list[dict[str, Any]] = []
        with resolved_pk_path.open("rb") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                if isinstance(item, dict):
                    pk_records.append(item)
        if pk_records:
            external_pk_rows = extract_external_pk_appearances(pk_records, host_anchor_id=anchor_uid)

    # 锁外预清洗本场打卡与外房 PK 记录，同时收集批量预取所需的去重 uid/sec_uid 键集合
    clean_room_items: list[tuple[Any, ...]] = []
    clean_ext_items: list[tuple[Any, ...]] = []
    all_uids: set[str] = set()
    all_secs: set[str] = set()

    for item in parsed_rows:
        uid = account(item.get("uid"), True)
        sec_uid = account(item.get("sec_uid"))
        display_raw = item.get("display_name", item.get("nickname"))
        display_name = display_raw.strip() if isinstance(display_raw, str) and display_raw.strip() else None
        raw_nick = item.get("nickname")
        nickname = valid_name({
            "display_name": display_name,
            "nickname": raw_nick,
            "hidden": item.get("hidden"),
            "rank_hidden": item.get("rank_hidden"),
            "mystery_man": item.get("mystery_man"),
            "is_anonymous": item.get("is_anonymous"),
            "id_placeholder": item.get("id_placeholder"),
            "placeholder_privacy": item.get("placeholder_privacy"),
            "uid": item.get("uid"),
            "sec_uid": item.get("sec_uid"),
        }) if isinstance(raw_nick, str) else None
        hidden_raw = item.get("hidden")
        hidden_opt = None if hidden_raw is None else bool(hidden_raw)
        rank_hidden_raw = item.get("rank_hidden")
        rank_hidden_opt = None if rank_hidden_raw is None else bool(rank_hidden_raw)
        is_anon_raw = item.get("is_anonymous")
        is_anon_opt = None if is_anon_raw is None else bool(is_anon_raw)
        mystery_man = item.get("mystery_man") if type(item.get("mystery_man")) is int else None
        fans_level = _positive(item.get("fans_club_level"))
        pay_level = _positive(item.get("pay_grade_level"))
        conflict = bool(item.get("conflict"))
        wconflict = bool(item.get("wconflict"))
        id_placeholder = bool(item.get("id_placeholder"))
        placeholder_privacy = bool(item.get("placeholder_privacy"))
        if not conflict:
            if uid:
                all_uids.add(uid)
            if sec_uid:
                all_secs.add(sec_uid)
        clean_room_items.append((
            uid, sec_uid, display_name, nickname, hidden_opt, rank_hidden_opt, is_anon_opt,
            mystery_man, fans_level, pay_level, conflict, wconflict, id_placeholder, placeholder_privacy,
        ))

    for ext in external_pk_rows:
        if ext.get("is_anonymous"):
            continue
        uid = account(ext.get("uid"), True)
        if is_anonymous_uid(uid):
            uid = None
        sec_uid = account(ext.get("sec_uid"))
        if not uid and not sec_uid:
            continue
        display_raw = ext.get("display_name", ext.get("nickname"))
        display_name = display_raw.strip() if isinstance(display_raw, str) and display_raw.strip() else None
        raw_nick = ext.get("nickname")
        nickname = valid_name({
            "display_name": display_name,
            "nickname": raw_nick,
            "uid": uid,
            "sec_uid": sec_uid,
            "hidden": ext.get("hidden"),
            "mystery_man": ext.get("mystery_man"),
            "is_anonymous": ext.get("is_anonymous"),
        }) if isinstance(raw_nick, str) else None
        pay_level = _positive(ext.get("pay_grade_level"))
        obs_raw = ext.get("observed_at")
        obs_at = float(obs_raw) if isinstance(obs_raw, (int, float)) and obs_raw > 0 else started_at
        if uid:
            all_uids.add(uid)
        if sec_uid:
            all_secs.add(sec_uid)
        clean_ext_items.append((
            uid, sec_uid, display_name, nickname, pay_level, obs_at,
            str(ext.get("battle_id") or ""),
            str(ext.get("peer_anchor_id") or ""),
            ext.get("peer_anchor_nickname"),
            ext.get("peer_room_id"),
            ext.get("mode_label"),
            _int_score(ext.get("score_value")),
            ext.get("rank_position") if type(ext.get("rank_position")) is int else None,
        ))

    with _WRITE_LOCK:
        with closing(connect_year(db_path)) as db:
            with db:
                # 1. 幂等覆写：若该场已入库，先删除旧场次（CASCADE 清除打卡与外房 PK）并登记受影响人物待重算。
                prev_pids: set[int] = set()
                old_sess = db.execute(
                    "SELECT session_id FROM indexed_session WHERE room_id=?",
                    (room_id,),
                ).fetchone()
                if old_sess is not None:
                    old_sid = int(old_sess["session_id"])
                    prev_pids.update(
                        int(r["person_id"])
                        for r in db.execute(
                            "SELECT DISTINCT person_id FROM session_appearance WHERE session_id=? AND person_id IS NOT NULL",
                            (old_sid,),
                        )
                    )
                    prev_pids.update(
                        int(r["person_id"])
                        for r in db.execute(
                            "SELECT DISTINCT person_id FROM pk_external_appearance WHERE session_id=? AND person_id IS NOT NULL",
                            (old_sid,),
                        )
                    )
                    db.execute("DELETE FROM indexed_session WHERE session_id=?", (old_sid,))

                cur_sess = db.execute(
                    """INSERT INTO indexed_session(
                           room_id, anchor_uid, anchor_nickname,
                           session_started_at, visitor_generation, visitor_count, indexed_at
                       ) VALUES(?,?,?,?,?,0,?)""",
                    (room_id, anchor_uid, anchor_nickname, started_at, visitor_generation, indexed_at),
                )
                session_id = int(cur_sess.lastrowid)

                # 2. 批量预取本场涉及的全部既有 person，并在事务内顺序预分配新 person.id
                person_by_id, pid_by_uid, pid_by_sec = _prefetch_existing_persons(db, all_uids, all_secs)
                next_pid = int(db.execute("SELECT COALESCE(MAX(id), 0) FROM person").fetchone()[0]) + 1

                new_persons: set[int] = set()
                dirty_persons: set[int] = set()
                merged_into: dict[int, int] = {}
                recompute_ids: set[int] = set(prev_pids)
                alias_upserts: dict[tuple[int, str], float] = {}
                alias_deletes: set[tuple[int, str]] = set()

                def _final_pid(pid: int | None) -> int | None:
                    if pid is None:
                        return None
                    cur = pid
                    while cur in merged_into:
                        cur = merged_into[cur]
                    return cur

                def _resolve_mem_person(
                    *,
                    uid: str | None,
                    sec_uid: str | None,
                    nickname: str | None,
                    display_name: str | None,
                    pay_grade: int | None,
                    ts: float,
                ) -> tuple[int | None, bool, dict[str, Any] | None]:
                    nonlocal next_pid
                    p_uid_id = pid_by_uid.get(uid) if uid else None
                    p_sec_id = pid_by_sec.get(sec_uid) if sec_uid else None
                    p_uid = person_by_id.get(p_uid_id) if p_uid_id is not None else None
                    p_sec = person_by_id.get(p_sec_id) if p_sec_id is not None else None

                    if p_uid is None and p_sec is None:
                        pid = next_pid
                        next_pid += 1
                        row = {
                            "id": pid,
                            "uid": uid,
                            "sec_uid": sec_uid,
                            "latest_nickname": nickname,
                            "latest_display_name": display_name,
                            "pay_grade_level": pay_grade,
                            "first_seen_at": ts,
                            "last_seen_at": ts,
                            "session_count": 0,
                            "external_pk_count": 0,
                        }
                        person_by_id[pid] = row
                        new_persons.add(pid)
                        if uid:
                            pid_by_uid[uid] = pid
                        if sec_uid:
                            pid_by_sec[sec_uid] = pid
                        return pid, False, row

                    if p_uid is not None and p_sec is not None and p_uid["id"] != p_sec["id"]:
                        if (p_uid["sec_uid"] and p_uid["sec_uid"] != sec_uid) or (p_sec["uid"] and p_sec["uid"] != uid):
                            return None, True, None
                        keep_id = min(int(p_uid["id"]), int(p_sec["id"]))
                        drop_id = max(int(p_uid["id"]), int(p_sec["id"]))
                        drop_is_new = drop_id in new_persons
                        keep_is_new = keep_id in new_persons
                        if not drop_is_new and not keep_is_new:
                            db.execute("UPDATE session_appearance SET person_id=? WHERE person_id=?", (keep_id, drop_id))
                            db.execute("UPDATE pk_external_appearance SET person_id=? WHERE person_id=?", (keep_id, drop_id))
                            db.execute(
                                """INSERT INTO person_alias(person_id, name, last_seen_at)
                                   SELECT ?, name, last_seen_at FROM person_alias WHERE person_id=?
                                   ON CONFLICT(person_id, name) DO UPDATE SET
                                     last_seen_at=MAX(person_alias.last_seen_at, excluded.last_seen_at)""",
                                (keep_id, drop_id),
                            )
                            db.execute("DELETE FROM person WHERE id=?", (drop_id,))
                            db.execute("UPDATE person SET uid=?, sec_uid=? WHERE id=?", (uid, sec_uid, keep_id))
                        elif drop_is_new:
                            new_persons.discard(drop_id)
                            if not keep_is_new:
                                dirty_persons.add(keep_id)
                        keep_row = person_by_id[keep_id]
                        keep_row["uid"] = uid
                        keep_row["sec_uid"] = sec_uid
                        person_by_id.pop(drop_id, None)
                        dirty_persons.discard(drop_id)
                        recompute_ids.discard(drop_id)
                        recompute_ids.add(keep_id)
                        merged_into[drop_id] = keep_id
                        if uid:
                            pid_by_uid[uid] = keep_id
                        if sec_uid:
                            pid_by_sec[sec_uid] = keep_id
                        return keep_id, False, None

                    existing = p_uid or p_sec
                    assert existing is not None
                    if (uid and existing["uid"] and existing["uid"] != uid) or (
                        sec_uid and existing["sec_uid"] and existing["sec_uid"] != sec_uid
                    ):
                        return None, True, None

                    pid = int(existing["id"])
                    new_uid = existing["uid"] or uid
                    new_sec = existing["sec_uid"] or sec_uid
                    if new_uid != existing["uid"] or new_sec != existing["sec_uid"]:
                        existing["uid"] = new_uid
                        existing["sec_uid"] = new_sec
                        if new_uid:
                            pid_by_uid[new_uid] = pid
                        if new_sec:
                            pid_by_sec[new_sec] = pid
                        if pid not in new_persons:
                            dirty_persons.add(pid)
                    return pid, False, existing

                seen_in_session: set[int] = set()
                sa_rows: list[list[Any]] = []
                inserted = 0

                for (
                    uid, sec_uid, display_name, nickname, hidden_opt, rank_hidden_opt, is_anon_opt,
                    mystery_man, fans_level, pay_level, conflict, wconflict, id_placeholder, placeholder_privacy,
                ) in clean_room_items:
                    person_id: int | None = None
                    person_row: dict[str, Any] | None = None
                    if (uid or sec_uid) and not conflict:
                        person_id, cross_conflict, person_row = _resolve_mem_person(
                            uid=uid,
                            sec_uid=sec_uid,
                            nickname=nickname,
                            display_name=display_name,
                            pay_grade=pay_level,
                            ts=started_at,
                        )
                        if cross_conflict:
                            conflict = True
                            person_id = None
                            person_row = None

                    flags = _encode_flags(
                        hidden=hidden_opt,
                        rank_hidden=rank_hidden_opt,
                        is_anonymous=is_anon_opt,
                        id_placeholder=id_placeholder,
                        placeholder_privacy=placeholder_privacy,
                        conflict=conflict,
                        wconflict=wconflict,
                    )
                    stored_nick = "" if (nickname and nickname == display_name) else nickname
                    stored_uid = None if person_id is not None else uid
                    stored_sec = None if person_id is not None else sec_uid
                    sa_rows.append([
                        session_id, person_id, stored_uid, stored_sec,
                        display_name, stored_nick, flags, mystery_man,
                        fans_level, pay_level, started_at,
                    ])
                    inserted += 1

                    if person_id is not None:
                        first_in_room = person_id not in seen_in_session
                        seen_in_session.add(person_id)
                        if person_id not in recompute_ids and person_row is not None:
                            _apply_mem_person_incremental(
                                person_row,
                                person_id=person_id,
                                nickname=nickname,
                                display_name=display_name,
                                pay_grade=pay_level,
                                started_at=started_at,
                                increment_session=first_in_room,
                                increment_external_pk=False,
                                alias_upserts=alias_upserts,
                                alias_deletes=alias_deletes,
                            )
                            if person_id not in new_persons:
                                dirty_persons.add(person_id)

                # 3. 外房 PK 贡献者独立收集待批插行（共用 person 花名册，不混入本房统计）
                seen_ext_in_session: set[tuple[int, str, str]] = set()
                ext_rows: list[list[Any]] = []
                for (
                    uid, sec_uid, display_name, nickname, pay_level, obs_at,
                    bid_str, peer_str, peer_anchor_nickname, peer_room_id, mode_label, score_val, rank_pos,
                ) in clean_ext_items:
                    person_id, cross_conflict, person_row = _resolve_mem_person(
                        uid=uid,
                        sec_uid=sec_uid,
                        nickname=nickname,
                        display_name=display_name,
                        pay_grade=pay_level,
                        ts=obs_at,
                    )
                    if cross_conflict:
                        person_id = None
                        person_row = None
                    stored_nick = "" if (nickname and nickname == display_name) else nickname
                    stored_uid = None if person_id is not None else uid
                    stored_sec = None if person_id is not None else sec_uid
                    ext_rows.append([
                        session_id,
                        bid_str,
                        peer_str,
                        peer_anchor_nickname,
                        peer_room_id,
                        mode_label,
                        person_id,
                        stored_uid,
                        stored_sec,
                        display_name,
                        stored_nick,
                        pay_level,
                        score_val,
                        rank_pos,
                        obs_at,
                        started_at,
                    ])
                    if person_id is not None:
                        ext_key = (person_id, bid_str, peer_str)
                        first_ext = ext_key not in seen_ext_in_session
                        seen_ext_in_session.add(ext_key)
                        if person_id not in recompute_ids and person_row is not None:
                            _apply_mem_person_incremental(
                                person_row,
                                person_id=person_id,
                                nickname=nickname,
                                display_name=display_name,
                                pay_grade=pay_level,
                                started_at=obs_at,
                                increment_session=False,
                                increment_external_pk=first_ext,
                                alias_upserts=alias_upserts,
                                alias_deletes=alias_deletes,
                            )
                            if person_id not in new_persons:
                                dirty_persons.add(person_id)

                # 4. 按外键顺序 executemany 批量落盘（先 person，再 alias / session_appearance / pk_external_appearance）
                if new_persons:
                    new_person_params = []
                    for pid in sorted(new_persons):
                        row = person_by_id[pid]
                        latest_nick = row["latest_nickname"]
                        latest_disp = row["latest_display_name"]
                        stored_disp = None if latest_disp == latest_nick else latest_disp
                        nick_lower = latest_nick.lower() if latest_nick else None
                        new_person_params.append((
                            pid,
                            row["uid"],
                            row["sec_uid"],
                            latest_nick,
                            nick_lower,
                            stored_disp,
                            row["pay_grade_level"],
                            row["first_seen_at"],
                            row["last_seen_at"],
                            row["session_count"],
                            row["external_pk_count"],
                        ))
                    db.executemany(
                        """INSERT INTO person(
                               id, uid, sec_uid, latest_nickname, nick_lower, latest_display_name,
                               pay_grade_level, first_seen_at, last_seen_at, session_count, external_pk_count
                           ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                        new_person_params,
                    )

                if dirty_persons:
                    upd_person_params = []
                    for pid in sorted(dirty_persons):
                        row = person_by_id.get(pid)
                        if row is None:
                            continue
                        latest_nick = row["latest_nickname"]
                        latest_disp = row["latest_display_name"]
                        stored_disp = None if latest_disp == latest_nick else latest_disp
                        nick_lower = latest_nick.lower() if latest_nick else None
                        upd_person_params.append((
                            row["uid"],
                            row["sec_uid"],
                            latest_nick,
                            nick_lower,
                            stored_disp,
                            row["pay_grade_level"],
                            row["first_seen_at"],
                            row["last_seen_at"],
                            row["session_count"],
                            row["external_pk_count"],
                            pid,
                        ))
                    if upd_person_params:
                        db.executemany(
                            """UPDATE person
                               SET uid=?, sec_uid=?, latest_nickname=?, nick_lower=?, latest_display_name=?,
                                   pay_grade_level=?, first_seen_at=?, last_seen_at=?, session_count=?, external_pk_count=?
                               WHERE id=?""",
                            upd_person_params,
                        )

                if alias_deletes:
                    del_params = [
                        (pid, name)
                        for pid, name in alias_deletes
                        if pid not in recompute_ids and pid not in merged_into
                    ]
                    if del_params:
                        db.executemany(
                            "DELETE FROM person_alias WHERE person_id=? AND name=?",
                            del_params,
                        )

                if alias_upserts:
                    ups_params = [
                        (pid, name, ts)
                        for (pid, name), ts in alias_upserts.items()
                        if pid not in recompute_ids and pid not in merged_into
                    ]
                    if ups_params:
                        db.executemany(
                            """INSERT INTO person_alias(person_id, name, last_seen_at)
                               VALUES(?,?,?)
                               ON CONFLICT(person_id, name) DO UPDATE SET
                                 last_seen_at=MAX(person_alias.last_seen_at, excluded.last_seen_at)""",
                            ups_params,
                        )

                if merged_into:
                    for row in sa_rows:
                        if row[1] is not None:
                            row[1] = _final_pid(row[1])
                    for row in ext_rows:
                        if row[6] is not None:
                            row[6] = _final_pid(row[6])

                if sa_rows:
                    db.executemany(
                        """INSERT INTO session_appearance(
                               session_id, person_id, uid, sec_uid,
                               display_name, nickname, flags, mystery_man,
                               fans_club_level, pay_grade_level, started_at
                           ) VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                        sa_rows,
                    )

                if ext_rows:
                    db.executemany(
                        """INSERT INTO pk_external_appearance(
                               session_id, battle_id, peer_anchor_id,
                               peer_anchor_nickname, peer_room_id, mode_label, person_id,
                               uid, sec_uid, display_name, nickname, pay_grade_level,
                               score_value, rank_position, observed_at, started_at
                           ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        ext_rows,
                    )

                for pid in recompute_ids:
                    _recompute_person(db, pid)

                db.execute(
                    "UPDATE indexed_session SET visitor_count=? WHERE session_id=?",
                    (inserted, session_id),
                )
    return inserted


def ensure_session_indexed(
    data_dir: Path,
    *,
    target_id: str,
    room_id: str,
    anchor_uid: str | None,
    anchor_nickname: str | None,
    session_started_at: float | None,
    visitor_generation: str | None,
    visitors_path: Path,
) -> Path | None:
    """确认历史已封口场次已在对应主播自然年库内；若年库缺失或代次过期则从 visitors.jsonl 惰性自愈。"""
    safe_tid = _validate_target_id(target_id)
    started_at = float(session_started_at) if isinstance(session_started_at, (int, float)) and session_started_at > 0 else time.time()
    year = beijing_year(started_at)
    db_path = year_db_path(data_dir, year, safe_tid)
    if db_path.is_file():
        try:
            with open_year_readonly(db_path) as db:
                row = db.execute(
                    "SELECT visitor_generation FROM indexed_session WHERE room_id=?",
                    (room_id,),
                ).fetchone()
                if row is not None and (not visitor_generation or row["visitor_generation"] == visitor_generation):
                    return db_path
        except sqlite3.Error:
            pass
    pk_path = visitors_path.parent / PK_EVENTS_FILE
    if not visitors_path.is_file() and not pk_path.is_file():
        return None
    ingest_session(
        data_dir,
        target_id=safe_tid,
        room_id=room_id,
        anchor_uid=anchor_uid,
        anchor_nickname=anchor_nickname,
        session_started_at=started_at,
        visitor_generation=visitor_generation,
        visitors_path=visitors_path,
        pk_events_path=pk_path,
    )
    return db_path


def _resolve_session_id(db: sqlite3.Connection, room_id: str) -> int | None:
    row = db.execute("SELECT session_id FROM indexed_session WHERE room_id=?", (room_id,)).fetchone()
    return int(row["session_id"]) if row is not None else None


def lookup_session_profiles(
    db: sqlite3.Connection,
    room_id: str,
    users: list[dict[str, Any]],
) -> list[dict[str, Any] | None]:
    """按单场 room_id 从主播自然年库批量查询游客资料（不含 webcast_uid，蒙面行由读层按需懒读 visitors.jsonl）。"""
    if not users:
        return []
    session_id = _resolve_session_id(db, room_id)
    if session_id is None:
        return [None] * len(users)

    parsed: list[tuple[str | None, str | None] | None] = []
    unique_keys: list[tuple[str | None, str | None]] = []
    seen_keys: set[tuple[str | None, str | None]] = set()
    uids: set[str] = set()
    secs: set[str] = set()
    for user in users:
        if not isinstance(user, dict):
            parsed.append(None)
            continue
        key = (account(user.get("uid"), True), account(user.get("sec_uid")))
        parsed.append(key)
        if key not in seen_keys:
            seen_keys.add(key)
            unique_keys.append(key)
            if key[0]:
                uids.add(key[0])
            if key[1]:
                secs.add(key[1])

    pid_by_uid: dict[str, int] = {}
    uid_list = list(uids)
    for start in range(0, len(uid_list), _BATCH_KEYS):
        chunk = uid_list[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(f"SELECT id, uid FROM person WHERE uid IN ({marks})", chunk):
            pid_by_uid[row["uid"]] = int(row["id"])

    pid_by_sec: dict[str, int] = {}
    sec_suffixes = list({s[-12:] for s in secs})
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"SELECT id, sec_uid FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})",
            chunk,
        ):
            sec_val = row["sec_uid"]
            if sec_val in secs:
                pid_by_sec[sec_val] = int(row["id"])

    needed_pids = list(set(pid_by_uid.values()) | set(pid_by_sec.values()))
    sa_by_pid: dict[int, list[sqlite3.Row]] = {}
    for start in range(0, len(needed_pids), _BATCH_KEYS):
        chunk = needed_pids[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT sa.*, p.uid AS p_uid, p.sec_uid AS p_sec_uid
                FROM session_appearance sa
                JOIN person p ON p.id = sa.person_id
                WHERE sa.session_id=? AND sa.person_id IN ({marks})""",
            (session_id, *chunk),
        ):
            sa_by_pid.setdefault(int(row["person_id"]), []).append(row)

    # 极少数跨场冲突未关联行（person_id IS NULL）兜底：无论该 uid/sec_uid 是否已在 person 表，均须查部分索引，防止漏检冲突行。
    conflict_by_uid: dict[str, list[sqlite3.Row]] = {}
    for start in range(0, len(uid_list), _BATCH_KEYS):
        chunk = uid_list[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT sa.*, NULL AS p_uid, NULL AS p_sec_uid
                FROM session_appearance sa
                WHERE sa.session_id=? AND sa.person_id IS NULL AND sa.uid IN ({marks})""",
            (session_id, *chunk),
        ):
            conflict_by_uid.setdefault(row["uid"], []).append(row)

    conflict_by_sec: dict[str, list[sqlite3.Row]] = {}
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT sa.*, NULL AS p_uid, NULL AS p_sec_uid
                FROM session_appearance sa
                WHERE sa.session_id=? AND sa.person_id IS NULL
                  AND sa.sec_uid IS NOT NULL AND substr(sa.sec_uid,-12) IN ({marks})""",
            (session_id, *chunk),
        ):
            if row["sec_uid"] in secs:
                conflict_by_sec.setdefault(row["sec_uid"], []).append(row)

    resolved: dict[tuple[str | None, str | None], dict[str, Any] | None] = {}
    for key in unique_keys:
        uid, sec = key
        if not uid and not sec:
            resolved[key] = None
            continue
        matched: dict[int, sqlite3.Row] = {}
        if uid:
            pid = pid_by_uid.get(uid)
            if pid is not None:
                for row in sa_by_pid.get(pid, ()):
                    matched[int(row["id"])] = row
            for row in conflict_by_uid.get(uid, ()):
                matched[int(row["id"])] = row
        if sec:
            pid = pid_by_sec.get(sec)
            if pid is not None:
                for row in sa_by_pid.get(pid, ()):
                    matched[int(row["id"])] = row
            for row in conflict_by_sec.get(sec, ()):
                matched[int(row["id"])] = row
        rows = list(matched.values())
        if len(rows) != 1:
            resolved[key] = {"conflict": True} if rows else None
            continue
        prof = _appearance_row_to_profile(rows[0])
        if prof.get("conflict") or (uid and prof["uid"] not in (None, uid)) or (sec and prof["sec_uid"] not in (None, sec)):
            resolved[key] = {"conflict": True}
            continue
        resolved[key] = prof

    return [None if key is None else resolved[key] for key in parsed]


def lookup_session_profile(
    db: sqlite3.Connection, room_id: str, user: dict[str, Any]
) -> dict[str, Any] | None:
    res = lookup_session_profiles(db, room_id, [user])
    return res[0] if res else None


def list_session_visitors(
    db: sqlite3.Connection,
    room_id: str,
    *,
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    idx_row = db.execute(
        "SELECT session_id, visitor_count FROM indexed_session WHERE room_id=?",
        (room_id,),
    ).fetchone()
    if idx_row is None:
        return [], 0
    session_id = int(idx_row["session_id"])
    total = int(idx_row["visitor_count"])
    rows = db.execute(
        """SELECT sa.*, p.uid AS p_uid, p.sec_uid AS p_sec_uid
           FROM session_appearance sa
           LEFT JOIN person p ON p.id = sa.person_id
           WHERE sa.session_id=?
           ORDER BY sa.id LIMIT ? OFFSET ?""",
        (session_id, limit, offset),
    ).fetchall()
    items: list[dict[str, Any]] = []
    for row in rows:
        item = _appearance_row_to_profile(row)
        item["user_key"] = _appearance_user_key(item)
        items.append(item)
    return items, total


def list_session_visitors_by_ids(
    db: sqlite3.Connection,
    room_id: str,
    row_ids: list[int],
) -> dict[int, dict[str, Any]]:
    """按紧凑行 ID 集合批量水合当前页游客资料（供 T136 紧凑排序分页使用）。"""
    if not row_ids:
        return {}
    session_id = _resolve_session_id(db, room_id)
    if session_id is None:
        return {}
    out: dict[int, dict[str, Any]] = {}
    for start in range(0, len(row_ids), _BATCH_KEYS):
        chunk = row_ids[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT sa.*, p.uid AS p_uid, p.sec_uid AS p_sec_uid
                FROM session_appearance sa
                LEFT JOIN person p ON p.id = sa.person_id
                WHERE sa.session_id=? AND sa.id IN ({marks})""",
            (session_id, *chunk),
        ):
            item = _appearance_row_to_profile(row)
            item["user_key"] = _appearance_user_key(item)
            out[int(row["id"])] = item
    return out


def iter_session_visitor_sort_rows(
    db: sqlite3.Connection,
    room_id: str,
    *,
    after_id: int = 0,
) -> tuple[Iterator[tuple[int, str | None, str | None, str | None, str | None]], int]:
    """流式返回单场排序所需的最小标识元组 (row_id, uid, sec_uid, display_name, nickname) 与总数，支持按 after_id 增量拉取。"""
    idx_row = db.execute(
        "SELECT session_id, visitor_count FROM indexed_session WHERE room_id=?",
        (room_id,),
    ).fetchone()
    if idx_row is None:
        return iter(()), 0
    session_id = int(idx_row["session_id"])
    total = int(idx_row["visitor_count"])

    def _gen() -> Iterator[tuple[int, str | None, str | None, str | None, str | None]]:
        cur = db.cursor()
        cur.row_factory = None
        if after_id > 0:
            cur.execute(
                """SELECT sa.id, COALESCE(p.uid, sa.uid), COALESCE(p.sec_uid, sa.sec_uid),
                          sa.display_name, sa.nickname
                   FROM session_appearance sa
                   LEFT JOIN person p ON p.id = sa.person_id
                   WHERE sa.session_id=? AND sa.id > ?
                   ORDER BY sa.id""",
                (session_id, after_id),
            )
        else:
            cur.execute(
                """SELECT sa.id, COALESCE(p.uid, sa.uid), COALESCE(p.sec_uid, sa.sec_uid),
                          sa.display_name, sa.nickname
                   FROM session_appearance sa
                   LEFT JOIN person p ON p.id = sa.person_id
                   WHERE sa.session_id=?
                   ORDER BY sa.id""",
                (session_id,),
            )
        while True:
            batch = cur.fetchmany(4096)
            if not batch:
                break
            for r in batch:
                disp = r[3]
                nick = disp if r[4] == "" else r[4]
                yield int(r[0]), r[1], r[2], disp, nick

    return _gen(), total


def _merge_cross_shard_persons(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """将来自不同主播分库／自然年库的同一 uid 或 sec_uid 人物在内存中归并（防跨库冲突误拼）。"""
    groups: list[dict[str, Any] | None] = []
    by_uid: dict[str, int] = {}
    by_sec: dict[str, int] = {}

    for rec in records:
        uid = rec.get("uid")
        sec = rec.get("sec_uid")
        g_uid = by_uid.get(uid) if uid else None
        g_sec = by_sec.get(sec) if sec else None
        target_idx: int | None = None

        if g_uid is not None and g_sec is not None and g_uid != g_sec:
            a, b = groups[g_uid], groups[g_sec]
            assert a is not None and b is not None
            if (a["uid"] and b["uid"] and a["uid"] != b["uid"]) or (a["sec_uid"] and b["sec_uid"] and a["sec_uid"] != b["sec_uid"]):
                target_idx = None
            else:
                keep_idx, drop_idx = min(g_uid, g_sec), max(g_uid, g_sec)
                keep, drop = groups[keep_idx], groups[drop_idx]
                assert keep is not None and drop is not None
                _merge_group_into(keep, drop)
                groups[drop_idx] = None
                if keep["uid"]:
                    by_uid[keep["uid"]] = keep_idx
                if keep["sec_uid"]:
                    by_sec[keep["sec_uid"]] = keep_idx
                target_idx = keep_idx
        elif g_uid is not None or g_sec is not None:
            idx = g_uid if g_uid is not None else g_sec
            assert idx is not None
            grp = groups[idx]
            assert grp is not None
            if (uid and grp["uid"] and grp["uid"] != uid) or (sec and grp["sec_uid"] and grp["sec_uid"] != sec):
                target_idx = None
            else:
                target_idx = idx

        incoming_aliases = dict(rec.get("alias_map") or {})
        if rec.get("latest_nickname"):
            prev_ts = incoming_aliases.get(rec["latest_nickname"])
            if prev_ts is None or float(rec["last_seen_at"]) > prev_ts:
                incoming_aliases[rec["latest_nickname"]] = float(rec["last_seen_at"])

        incoming = {
            "uid": uid,
            "sec_uid": sec,
            "latest_nickname": rec.get("latest_nickname"),
            "latest_display_name": rec.get("latest_display_name"),
            "pay_grade_level": rec.get("pay_grade_level"),
            "first_seen_at": float(rec["first_seen_at"]),
            "last_seen_at": float(rec["last_seen_at"]),
            "session_count": int(rec["session_count"]),
            "external_pk_count": int(rec.get("external_pk_count") or 0),
            "alias_map": incoming_aliases,
            "years": {int(rec["year"])},
            "source_refs": list(rec.get("source_refs") or ()),
        }
        if target_idx is None:
            target_idx = len(groups)
            groups.append(incoming)
        else:
            dest = groups[target_idx]
            assert dest is not None
            _merge_group_into(dest, incoming)

        grp = groups[target_idx]
        assert grp is not None
        if grp["uid"]:
            by_uid[grp["uid"]] = target_idx
        if grp["sec_uid"]:
            by_sec[grp["sec_uid"]] = target_idx

    merged: list[dict[str, Any]] = []
    for grp in groups:
        if grp is None:
            continue
        latest_nick = grp["latest_nickname"]
        alias_names = [
            name for name, _ in sorted(grp["alias_map"].items(), key=lambda kv: (-kv[1], kv[0]))
            if name != latest_nick
        ]
        merged.append({
            "uid": grp["uid"],
            "sec_uid": grp["sec_uid"],
            "user_key": _stable_user_key(grp["uid"], grp["sec_uid"]),
            "latest_nickname": latest_nick,
            "latest_display_name": grp["latest_display_name"] or latest_nick,
            "aliases": alias_names,
            "pay_grade_level": grp["pay_grade_level"],
            "first_seen_at": grp["first_seen_at"],
            "last_seen_at": grp["last_seen_at"],
            "session_count": grp["session_count"],
            "external_pk_count": grp["external_pk_count"],
            "years": sorted(grp["years"], reverse=True),
            "_alias_map": grp["alias_map"],
            "_source_refs": grp["source_refs"],
        })
    return merged


def _merge_group_into(dest: dict[str, Any], incoming: dict[str, Any]) -> None:
    if not dest["uid"] and incoming["uid"]:
        dest["uid"] = incoming["uid"]
    if not dest["sec_uid"] and incoming["sec_uid"]:
        dest["sec_uid"] = incoming["sec_uid"]
    if incoming["last_seen_at"] >= dest["last_seen_at"]:
        if incoming["latest_nickname"]:
            dest["latest_nickname"] = incoming["latest_nickname"]
        if incoming["latest_display_name"]:
            dest["latest_display_name"] = incoming["latest_display_name"]
    else:
        if not dest["latest_nickname"] and incoming["latest_nickname"]:
            dest["latest_nickname"] = incoming["latest_nickname"]
        if not dest["latest_display_name"] and incoming["latest_display_name"]:
            dest["latest_display_name"] = incoming["latest_display_name"]
    dest["first_seen_at"] = min(dest["first_seen_at"], incoming["first_seen_at"])
    dest["last_seen_at"] = max(dest["last_seen_at"], incoming["last_seen_at"])
    dest["session_count"] += incoming["session_count"]
    dest["external_pk_count"] = int(dest.get("external_pk_count") or 0) + int(incoming.get("external_pk_count") or 0)
    if incoming["pay_grade_level"] is not None:
        dest["pay_grade_level"] = (
            incoming["pay_grade_level"]
            if dest["pay_grade_level"] is None
            else max(dest["pay_grade_level"], incoming["pay_grade_level"])
        )
    for name, ts in incoming["alias_map"].items():
        prev = dest["alias_map"].get(name)
        if prev is None or ts > prev:
            dest["alias_map"][name] = ts
    dest["years"].update(incoming["years"])
    if incoming.get("source_refs"):
        dest.setdefault("source_refs", []).extend(incoming["source_refs"])


def _scalar_shard_rows(
    year: int,
    db_path: Path,
    rows: list[sqlite3.Row],
) -> list[dict[str, Any]]:
    """T150：阶段 1 轻量标量转换，完全不查 person_alias。"""
    out: list[dict[str, Any]] = []
    for r in rows:
        pid = int(r["id"])
        latest_nick = r["latest_nickname"]
        latest_disp = r["latest_display_name"] if r["latest_display_name"] is not None else latest_nick
        out.append({
            "pid": pid,
            "uid": r["uid"],
            "sec_uid": r["sec_uid"],
            "latest_nickname": latest_nick,
            "latest_display_name": latest_disp,
            "pay_grade_level": r["pay_grade_level"],
            "first_seen_at": float(r["first_seen_at"]),
            "last_seen_at": float(r["last_seen_at"]),
            "session_count": int(r["session_count"]),
            "external_pk_count": int(r["external_pk_count"] or 0),
            "alias_map": {},
            "year": year,
            "source_refs": [(db_path, pid)],
        })
    return out


def _hydrate_page_aliases(page_items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """T150：阶段 2 仅对当前分页 Top-K 条记录按分库批量查询 person_alias 并清理内部字段。"""
    if not page_items:
        return []
    pids_by_db: dict[Path, set[int]] = {}
    for item in page_items:
        for db_path, pid in item.get("_source_refs") or ():
            pids_by_db.setdefault(db_path, set()).add(pid)

    alias_by_ref: dict[tuple[Path, int], list[tuple[str, float]]] = {}
    for db_path, pid_set in pids_by_db.items():
        pid_list = sorted(pid_set)
        try:
            with open_year_readonly(db_path) as db:
                for start in range(0, len(pid_list), _BATCH_KEYS):
                    chunk = pid_list[start : start + _BATCH_KEYS]
                    marks = ",".join("?" for _ in chunk)
                    for a in db.execute(
                        f"SELECT person_id, name, last_seen_at FROM person_alias WHERE person_id IN ({marks})",
                        chunk,
                    ):
                        alias_by_ref.setdefault((db_path, int(a["person_id"])), []).append(
                            (a["name"], float(a["last_seen_at"]))
                        )
        except sqlite3.Error:
            logger.warning("读取分页观众曾用名失败 db=%s", db_path.name)

    final_items: list[dict[str, Any]] = []
    for item in page_items:
        alias_map = dict(item.pop("_alias_map", {}) or {})
        refs = item.pop("_source_refs", ()) or ()
        for ref in refs:
            for name, ts in alias_by_ref.get(ref, ()):
                prev = alias_map.get(name)
                if prev is None or ts > prev:
                    alias_map[name] = ts
        latest_nick = item["latest_nickname"]
        item["aliases"] = [
            name for name, _ in sorted(alias_map.items(), key=lambda kv: (-kv[1], kv[0]))
            if name != latest_nick
        ]
        final_items.append(item)
    return final_items


def _find_matching_person_ids(db: sqlite3.Connection, needle: str, needle_lower: str) -> set[int]:
    """T138 分流检索：精确 UID/sec_uid 直走唯一/后缀索引（<1ms），模糊昵称走窄覆盖索引 + instr()。"""
    # 1. 显式前缀或标准长 ID：直走精确索引，不触发任何扫描
    if needle.startswith("uid:"):
        val = needle[4:].strip()
        if not val:
            return set()
        return {int(r[0]) for r in db.execute("SELECT id FROM person WHERE uid=?", (val,))}
    if needle.startswith("sec:"):
        val = needle[4:].strip()
        if not val:
            return set()
        return {
            int(r[0])
            for r in db.execute(
                "SELECT id FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=?",
                (val[-12:], val),
            )
        }
    is_ascii = needle.isascii()
    is_digits = is_ascii and needle.isdigit()
    if is_digits and len(needle) >= 10:
        return {int(r[0]) for r in db.execute("SELECT id FROM person WHERE uid=?", (needle,))}
    if is_ascii and len(needle) >= 20 and needle.startswith("MS4w") and " " not in needle:
        return {
            int(r[0])
            for r in db.execute(
                "SELECT id FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=?",
                (needle[-12:], needle),
            )
        }

    # 2. 常规模糊与短键检索：多路窄索引分别定位并取并集，零相关子查询
    matched: set[int] = set()
    if is_digits:
        for r in db.execute("SELECT id FROM person WHERE uid=?", (needle,)):
            matched.add(int(r[0]))
    if is_ascii and len(needle) >= 12 and " " not in needle:
        for r in db.execute(
            "SELECT id FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=?",
            (needle[-12:], needle),
        ):
            matched.add(int(r[0]))

    # 窄覆盖索引扫最新昵称（免读宽行 sec_uid，提速约 5×；经 EXPLAIN QUERY PLAN 验证命中 COVERING INDEX）
    for r in db.execute(
        "SELECT id FROM person INDEXED BY person_nick_lower WHERE nick_lower IS NOT NULL AND instr(nick_lower, ?) > 0",
        (needle_lower,),
    ):
        matched.add(int(r[0]))

    # 极小历史曾用名表（仅存真正改过名的 ~1% 行）
    for r in db.execute(
        "SELECT person_id FROM person_alias WHERE instr(lower(name), ?) > 0",
        (needle_lower,),
    ):
        matched.add(int(r[0]))

    # 4+ 位 ASCII 片段支持按 UID 窄覆盖索引／sec_uid 子串检索
    if is_ascii and len(needle) >= 4:
        if is_digits:
            for r in db.execute(
                "SELECT id FROM person INDEXED BY person_uid WHERE uid IS NOT NULL AND instr(uid, ?) > 0",
                (needle,),
            ):
                matched.add(int(r[0]))
        elif needle.startswith("MS4w"):
            for r in db.execute(
                "SELECT id FROM person WHERE sec_uid IS NOT NULL AND instr(sec_uid, ?) > 0",
                (needle,),
            ):
                matched.add(int(r[0]))
    return matched


def _fetch_persons_by_ids(db: sqlite3.Connection, pids: list[int], *, scope: str) -> list[sqlite3.Row]:
    if not pids:
        return []
    if scope == "room":
        scope_cond = "session_count > 0"
    elif scope == "pk_external":
        scope_cond = "external_pk_count > 0"
    else:
        scope_cond = "(session_count > 0 OR external_pk_count > 0)"
    rows: list[sqlite3.Row] = []
    for start in range(0, len(pids), _BATCH_KEYS):
        chunk = pids[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        rows.extend(
            db.execute(
                f"""SELECT id, uid, sec_uid, latest_nickname, latest_display_name,
                           pay_grade_level, first_seen_at, last_seen_at,
                           session_count, external_pk_count
                    FROM person
                    WHERE id IN ({marks}) AND {scope_cond}""",
                chunk,
            ).fetchall()
        )
    return rows


def search_visitors(
    data_dir: Path,
    *,
    q: str,
    target_id: str | None = None,
    year: int | None = None,
    scope: str = "room",
    limit: int = 30,
    offset: int = 0,
) -> dict[str, Any]:
    """跨场、跨年、单主播或全站跨主播按昵称/曾用名/UID/sec_uid 检索观众（T150 两阶段 Top-K 延迟别名水合）。"""
    if scope not in ("room", "all", "pk_external"):
        raise ValueError("scope 必须为 room、all 或 pk_external")
    needle = q.strip()
    needle_lower = needle.lower()
    exact_needle = needle[4:].strip() if needle.startswith(("uid:", "sec:")) else needle
    all_years = available_years(data_dir, target_id=target_id)
    shards = available_target_years(data_dir, target_id=target_id, year=year)

    per_shard_records: list[dict[str, Any]] = []
    seen_shard_pids: dict[tuple[str, int], set[int]] = {}

    # 阶段 1：借用有界只读连接池初筛各分库轻量标量行（完全不查 person_alias）
    for tid, y, db_path in shards:
        try:
            with open_year_readonly(db_path) as db:
                pids = _find_matching_person_ids(db, needle, needle_lower)
                if not pids:
                    continue
                rows = _fetch_persons_by_ids(db, list(pids), scope=scope)
                scalar_rows = _scalar_shard_rows(y, db_path, rows)
                per_shard_records.extend(scalar_rows)
                seen_set = seen_shard_pids.setdefault((tid, y), set())
                for rec in scalar_rows:
                    seen_set.add(rec["pid"])
        except sqlite3.Error:
            logger.warning("读取主播观众索引年库失败 target_id=%s year=%s", tid, y)

    def _sort_key(p: dict[str, Any]):
        return (
            1 if (p["uid"] == exact_needle or p["sec_uid"] == exact_needle) else 0,
            1 if ((p["latest_nickname"] or "").lower() == needle_lower) else 0,
            p["last_seen_at"],
            p["session_count"] + p["external_pk_count"],
        )

    merged = _merge_cross_shard_persons(per_shard_records)
    merged.sort(key=_sort_key, reverse=True)

    # 跨分库标量补全：命中集正常时全补齐；单字超大命中时按 Top-K 收敛上界仅补全前 top_cap 候选（零 person_alias 查询）
    if len(shards) > 1 and merged:
        top_cap = max(200, (offset + limit) * 4)
        probe_candidates = merged if len(merged) <= top_cap else merged[:top_cap]
        matched_uids = {p["uid"] for p in probe_candidates if p["uid"]}
        matched_secs = {p["sec_uid"] for p in probe_candidates if p["sec_uid"]}
        if matched_uids or matched_secs:
            uid_list = list(matched_uids)
            sec_suffixes = list({s[-12:] for s in matched_secs})
            added_any = False
            for tid, y, db_path in shards:
                already = seen_shard_pids.setdefault((tid, y), set())
                try:
                    with open_year_readonly(db_path) as db:
                        extra_pids: set[int] = set()
                        for start in range(0, len(uid_list), _BATCH_KEYS):
                            chunk = uid_list[start : start + _BATCH_KEYS]
                            marks = ",".join("?" for _ in chunk)
                            for r in db.execute(f"SELECT id FROM person WHERE uid IN ({marks})", chunk):
                                if int(r[0]) not in already:
                                    extra_pids.add(int(r[0]))
                        for start in range(0, len(sec_suffixes), _BATCH_KEYS):
                            chunk = sec_suffixes[start : start + _BATCH_KEYS]
                            marks = ",".join("?" for _ in chunk)
                            for r in db.execute(
                                f"SELECT id, sec_uid FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})",
                                chunk,
                            ):
                                if r[1] in matched_secs and int(r[0]) not in already:
                                    extra_pids.add(int(r[0]))
                        if extra_pids:
                            rows = _fetch_persons_by_ids(db, list(extra_pids), scope=scope)
                            if rows:
                                scalar_rows = _scalar_shard_rows(y, db_path, rows)
                                per_shard_records.extend(scalar_rows)
                                already.update(rec["pid"] for rec in scalar_rows)
                                added_any = True
                except sqlite3.Error:
                    logger.warning("跨分库补全观众索引失败 target_id=%s year=%s", tid, y)
            if added_any:
                merged = _merge_cross_shard_persons(per_shard_records)
                merged.sort(key=_sort_key, reverse=True)

    # 阶段 2：仅对最终分页 [offset : offset + limit] 内的少量人物查询 person_alias 水合曾用名
    total = len(merged)
    page_items = _hydrate_page_aliases(merged[offset : offset + limit])
    return {
        "items": page_items,
        "total": total,
        "limit": limit,
        "offset": offset,
        "scope": scope,
        "available_years": all_years,
    }


def _find_person_rows_by_keys(
    db: sqlite3.Connection,
    known_uids: set[str],
    known_secs: set[str],
) -> list[sqlite3.Row]:
    found: dict[int, sqlite3.Row] = {}
    uid_list = list(known_uids)
    for start in range(0, len(uid_list), _BATCH_KEYS):
        chunk = uid_list[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for r in db.execute(f"SELECT * FROM person WHERE uid IN ({marks})", chunk):
            found[int(r["id"])] = r
    sec_suffixes = list({s[-12:] for s in known_secs})
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for r in db.execute(
            f"SELECT * FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})",
            chunk,
        ):
            if r["sec_uid"] in known_secs:
                found[int(r["id"])] = r
    return list(found.values())


def list_visitor_appearances(
    data_dir: Path,
    *,
    uid: str | None = None,
    sec_uid: str | None = None,
    user_key: str | None = None,
    target_id: str | None = None,
    year: int | None = None,
    scope: str = "all",
    limit: int = 50,
    offset: int = 0,
) -> dict[str, Any]:
    """按有效 uid/sec_uid/user_key 查询某观众跨场出场记录（支持单主播或跨主播合并，按时间倒序）。"""
    if scope not in ("all", "room", "pk_external"):
        raise ValueError("scope 必须为 all、room 或 pk_external")
    clean_uid = account(uid, True)
    clean_sec = account(sec_uid)
    if user_key:
        raw_key = user_key.strip()
        if raw_key.startswith("uid:"):
            clean_uid = clean_uid or account(raw_key[4:], True)
        elif raw_key.startswith("sec:"):
            clean_sec = clean_sec or account(raw_key[4:])
    if not clean_uid and not clean_sec:
        raise ValueError("跨场查询需要有效的 uid 或 sec_uid")

    all_years = available_years(data_dir, target_id=target_id)
    all_shards = available_target_years(data_dir)
    scan_shards = available_target_years(data_dir, target_id=target_id, year=year)

    # 先跨现存分库扩展关联的 uid/sec_uid，确保某库只记 sec_uid、另一库记双键时仍能串全。
    known_uids: set[str] = {clean_uid} if clean_uid else set()
    known_secs: set[str] = {clean_sec} if clean_sec else set()
    for _ in range(2):
        before = (len(known_uids), len(known_secs))
        for _tid, _y, db_path in all_shards:
            try:
                with open_year_readonly(db_path) as db:
                    for r in _find_person_rows_by_keys(db, known_uids, known_secs):
                        if r["uid"]:
                            known_uids.add(r["uid"])
                        if r["sec_uid"]:
                            known_secs.add(r["sec_uid"])
            except sqlite3.Error:
                continue
        if (len(known_uids), len(known_secs)) == before:
            break

    per_shard_profiles: list[dict[str, Any]] = []
    appearances: list[dict[str, Any]] = []
    seen_rooms: set[tuple[str, str]] = set()
    seen_ext: set[tuple[str, str, str, str]] = set()

    for tid, y, db_path in scan_shards:
        try:
            with open_year_readonly(db_path) as db:
                prows = _find_person_rows_by_keys(db, known_uids, known_secs)
                if not prows:
                    continue
                pids = [int(r["id"]) for r in prows]
                marks = ",".join("?" for _ in pids)
                alias_map: dict[str, float] = {}
                for a in db.execute(
                    f"SELECT name, last_seen_at FROM person_alias WHERE person_id IN ({marks})", pids
                ):
                    prev = alias_map.get(a["name"])
                    ts = float(a["last_seen_at"])
                    if prev is None or ts > prev:
                        alias_map[a["name"]] = ts

                room_count_shard = 0
                if scope in ("all", "room"):
                    app_sql = f"""SELECT sa.*, p.uid AS p_uid, p.sec_uid AS p_sec_uid,
                                         s.room_id, s.anchor_uid, s.anchor_nickname, s.session_started_at
                                  FROM session_appearance sa
                                  JOIN indexed_session s ON s.session_id = sa.session_id
                                  LEFT JOIN person p ON p.id = sa.person_id
                                  WHERE sa.person_id IN ({marks})
                                  ORDER BY sa.started_at DESC, sa.id DESC"""
                    for ar in db.execute(app_sql, pids).fetchall():
                        rkey = (tid, ar["room_id"])
                        if rkey in seen_rooms:
                            continue
                        seen_rooms.add(rkey)
                        room_count_shard += 1
                        prof_row = _appearance_row_to_profile(ar)
                        jump_key = _stable_user_key(prof_row["uid"], prof_row["sec_uid"]) or _appearance_user_key(prof_row)
                        appearances.append({
                            "appearance_kind": "room",
                            "target_id": tid,
                            "room_id": ar["room_id"],
                            "anchor_uid": ar["anchor_uid"],
                            "anchor_nickname": ar["anchor_nickname"],
                            "started_at": float(ar["session_started_at"] or ar["started_at"]),
                            "year": y,
                            "display_name": prof_row["display_name"],
                            "nickname": prof_row["nickname"],
                            "fans_club_level": prof_row["fans_club_level"],
                            "pay_grade_level": prof_row["pay_grade_level"],
                            "hidden": prof_row["hidden"],
                            "mystery_man": prof_row["mystery_man"],
                            "user_key": jump_key,
                        })

                ext_count_shard = 0
                if scope in ("all", "pk_external"):
                    ext_sql = f"""SELECT e.*, p.uid AS p_uid, p.sec_uid AS p_sec_uid,
                                         s.room_id AS source_room_id,
                                         s.anchor_uid AS source_anchor_uid,
                                         s.anchor_nickname AS source_anchor_nickname,
                                         s.session_started_at
                                  FROM pk_external_appearance e
                                  JOIN indexed_session s ON s.session_id = e.session_id
                                  LEFT JOIN person p ON p.id = e.person_id
                                  WHERE e.person_id IN ({marks})
                                  ORDER BY e.observed_at DESC, e.id DESC"""
                    for er in db.execute(ext_sql, pids).fetchall():
                        ekey = (tid, er["source_room_id"], er["battle_id"], er["peer_anchor_id"])
                        if ekey in seen_ext:
                            continue
                        seen_ext.add(ekey)
                        ext_count_shard += 1
                        row_uid = er["p_uid"] if er["person_id"] is not None else er["uid"]
                        row_sec = er["p_sec_uid"] if er["person_id"] is not None else er["sec_uid"]
                        disp = er["display_name"]
                        nick = disp if er["nickname"] == "" else er["nickname"]
                        jump_key = _stable_user_key(row_uid, row_sec)
                        obs_ts = float(er["observed_at"] or er["session_started_at"] or er["started_at"])
                        appearances.append({
                            "appearance_kind": "pk_external",
                            "target_id": tid,
                            "room_id": er["source_room_id"],
                            "anchor_uid": er["source_anchor_uid"],
                            "anchor_nickname": er["source_anchor_nickname"],
                            "started_at": obs_ts,
                            "session_started_at": float(er["session_started_at"] or er["started_at"]),
                            "observed_at": obs_ts,
                            "year": y,
                            "display_name": disp,
                            "nickname": nick,
                            "fans_club_level": None,
                            "pay_grade_level": er["pay_grade_level"],
                            "hidden": False,
                            "mystery_man": None,
                            "user_key": jump_key,
                            "battle_id": er["battle_id"],
                            "peer_anchor_id": er["peer_anchor_id"],
                            "peer_anchor_nickname": er["peer_anchor_nickname"],
                            "peer_room_id": er["peer_room_id"],
                            "mode_label": er["mode_label"],
                            "score_value": er["score_value"],
                            "rank_position": er["rank_position"],
                        })

                if room_count_shard > 0 or ext_count_shard > 0:
                    for pr in prows:
                        lnick = pr["latest_nickname"]
                        ldisp = pr["latest_display_name"] if pr["latest_display_name"] is not None else lnick
                        amap = dict(alias_map)
                        if lnick:
                            prev_ts = amap.get(lnick)
                            if prev_ts is None or float(pr["last_seen_at"]) > prev_ts:
                                amap[lnick] = float(pr["last_seen_at"])
                        per_shard_profiles.append({
                            "uid": pr["uid"],
                            "sec_uid": pr["sec_uid"],
                            "latest_nickname": lnick,
                            "latest_display_name": ldisp,
                            "pay_grade_level": pr["pay_grade_level"],
                            "first_seen_at": float(pr["first_seen_at"]),
                            "last_seen_at": float(pr["last_seen_at"]),
                            "session_count": room_count_shard if scope in ("all", "room") else int(pr["session_count"] or 0),
                            "external_pk_count": ext_count_shard if scope in ("all", "pk_external") else int(pr["external_pk_count"] or 0),
                            "alias_map": amap,
                            "year": y,
                        })
        except sqlite3.Error:
            logger.warning("查询观众出场记录失败 target_id=%s year=%s", tid, y)

    appearances.sort(key=lambda it: (it["started_at"], it["room_id"], it.get("battle_id") or ""), reverse=True)
    profile: dict[str, Any] | None = None
    if per_shard_profiles:
        acc: dict[str, Any] = {
            "uid": per_shard_profiles[0]["uid"],
            "sec_uid": per_shard_profiles[0]["sec_uid"],
            "latest_nickname": per_shard_profiles[0]["latest_nickname"],
            "latest_display_name": per_shard_profiles[0]["latest_display_name"],
            "pay_grade_level": per_shard_profiles[0]["pay_grade_level"],
            "first_seen_at": float(per_shard_profiles[0]["first_seen_at"]),
            "last_seen_at": float(per_shard_profiles[0]["last_seen_at"]),
            "session_count": int(per_shard_profiles[0]["session_count"]),
            "external_pk_count": int(per_shard_profiles[0].get("external_pk_count") or 0),
            "alias_map": dict(per_shard_profiles[0]["alias_map"]),
            "years": {int(per_shard_profiles[0]["year"])},
        }
        for rec in per_shard_profiles[1:]:
            inc_uid, inc_sec = rec.get("uid"), rec.get("sec_uid")
            if (inc_uid and acc["uid"] and acc["uid"] != inc_uid) or (inc_sec and acc["sec_uid"] and acc["sec_uid"] != inc_sec):
                continue
            _merge_group_into(acc, {
                "uid": inc_uid,
                "sec_uid": inc_sec,
                "latest_nickname": rec.get("latest_nickname"),
                "latest_display_name": rec.get("latest_display_name"),
                "pay_grade_level": rec.get("pay_grade_level"),
                "first_seen_at": float(rec["first_seen_at"]),
                "last_seen_at": float(rec["last_seen_at"]),
                "session_count": int(rec["session_count"]),
                "external_pk_count": int(rec.get("external_pk_count") or 0),
                "alias_map": dict(rec.get("alias_map") or {}),
                "years": {int(rec["year"])},
            })
        latest_nick = acc["latest_nickname"]
        alias_names = [
            name for name, _ in sorted(acc["alias_map"].items(), key=lambda kv: (-kv[1], kv[0]))
            if name != latest_nick
        ]
        room_matched = sum(1 for a in appearances if a["appearance_kind"] == "room")
        ext_matched = sum(1 for a in appearances if a["appearance_kind"] == "pk_external")
        profile = {
            "uid": acc["uid"],
            "sec_uid": acc["sec_uid"],
            "user_key": _stable_user_key(acc["uid"], acc["sec_uid"]),
            "latest_nickname": latest_nick,
            "latest_display_name": acc["latest_display_name"] or latest_nick,
            "aliases": alias_names,
            "pay_grade_level": acc["pay_grade_level"],
            "first_seen_at": acc["first_seen_at"],
            "last_seen_at": acc["last_seen_at"],
            "session_count": room_matched if scope in ("all", "room") else acc["session_count"],
            "external_pk_count": ext_matched if scope in ("all", "pk_external") else acc["external_pk_count"],
            "years": sorted(acc["years"], reverse=True),
        }
    total = len(appearances)
    return {
        "profile": profile,
        "items": appearances[offset : offset + limit],
        "total": total,
        "limit": limit,
        "offset": offset,
        "scope": scope,
        "available_years": all_years,
    }


def rebuild_index(
    store: Any,
    data_dir: Path,
    *,
    year: int | None = None,
    target_id: str | None = None,
) -> dict[str, Any]:
    """本机灾备按需重建：从库内已登记的已封口 visitors.jsonl 重建指定主播／年份或全部观众索引。"""
    safe_tid = _validate_target_id(target_id) if target_id is not None else None
    with _WRITE_LOCK:
        for _tid, _y, db_path in available_target_years(data_dir, target_id=safe_tid, year=year):
            SHARED_READONLY_POOL.evict_path(db_path)
            remove_book(db_path)
        if safe_tid is not None and year is not None:
            target_db = year_db_path(data_dir, year, safe_tid)
            SHARED_READONLY_POOL.evict_path(target_db)
            remove_book(target_db)

    with store.read_snapshot() as db:
        sql = """SELECT cs.target_id, cs.room_id, cs.anchor_uid, cs.directory, cs.started_at, cs.updated_at,
                        t.nickname AS target_nickname
                 FROM companion_sessions cs
                 LEFT JOIN targets t ON t.id = cs.target_id
                 WHERE cs.directory IS NOT NULL"""
        params: list[Any] = []
        if safe_tid is not None:
            sql += " AND cs.target_id = ?"
            params.append(safe_tid)
        sql += " ORDER BY cs.updated_at DESC, cs.rowid DESC"
        rows = db.execute(sql, params).fetchall()

    seen: set[tuple[str, str]] = set()
    rebuilt_sessions = 0
    rebuilt_visitors = 0
    skipped = 0
    for row in rows:
        key = (row["target_id"], row["room_id"])
        if key in seen:
            continue
        seen.add(key)
        directory = Path(row["directory"])
        meta_path = directory / META_FILE
        visitors_path = directory / VISITORS
        pk_path = directory / PK_EVENTS_FILE
        if not meta_path.is_file() or (not visitors_path.is_file() and not pk_path.is_file()):
            skipped += 1
            continue
        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            skipped += 1
            continue
        if not isinstance(meta, dict) or meta.get("visitors_sealed") is not True:
            skipped += 1
            continue
        started_at = meta.get("started_at")
        if not isinstance(started_at, (int, float)) or started_at <= 0:
            started_at = row["started_at"] or row["updated_at"]
        session_year = beijing_year(started_at)
        if year is not None and session_year != year:
            continue
        count = ingest_session(
            data_dir,
            target_id=row["target_id"],
            room_id=row["room_id"],
            anchor_uid=row["anchor_uid"] or meta.get("anchor_uid"),
            anchor_nickname=row["target_nickname"] or meta.get("nickname"),
            session_started_at=started_at,
            visitor_generation=meta.get("visitor_generation"),
            visitors_path=visitors_path,
            pk_events_path=pk_path,
        )
        rebuilt_sessions += 1
        rebuilt_visitors += count

    return {
        "rebuilt_sessions": rebuilt_sessions,
        "rebuilt_visitors": rebuilt_visitors,
        "skipped": skipped,
        "years": available_years(data_dir, target_id=safe_tid),
    }
