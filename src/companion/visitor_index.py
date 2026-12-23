"""自然年观众索引库（T95）：按场次开始时间（北京时间）分卷存轻量花名册与单场打卡记录。"""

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
from typing import Any

from .archive_writer import META_FILE, PK_EVENTS_FILE
from .parser import _clean_id, _positive
from .pk_parser import is_anonymous_uid
from .pk_projection import extract_external_pk_appearances
from .visitors import VISITORS, account, as_profile, remove_book, valid_name

logger = logging.getLogger(__name__)

BEIJING = timezone(timedelta(hours=8))
VISITOR_INDEX_SUBDIR = "visitor_index"
_YEAR_FILE_RE = re.compile(r"^visitors_(\d{4})\.sqlite3$")
_BATCH_KEYS = 200
_WRITE_LOCK = threading.Lock()

_SCHEMA = """
CREATE TABLE IF NOT EXISTS person (
    id INTEGER PRIMARY KEY,
    uid TEXT,
    sec_uid TEXT,
    latest_nickname TEXT,
    latest_display_name TEXT,
    pay_grade_level INTEGER,
    first_seen_at REAL NOT NULL,
    last_seen_at REAL NOT NULL,
    session_count INTEGER NOT NULL DEFAULT 0,
    external_pk_count INTEGER NOT NULL DEFAULT 0
);
CREATE UNIQUE INDEX IF NOT EXISTS person_uid ON person(uid) WHERE uid IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS person_sec ON person(sec_uid) WHERE sec_uid IS NOT NULL;

CREATE TABLE IF NOT EXISTS person_alias (
    person_id INTEGER NOT NULL REFERENCES person(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    name_lower TEXT NOT NULL,
    last_seen_at REAL NOT NULL,
    PRIMARY KEY(person_id, name)
);
CREATE INDEX IF NOT EXISTS person_alias_lower ON person_alias(name_lower);

CREATE TABLE IF NOT EXISTS indexed_session (
    target_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    anchor_uid TEXT,
    anchor_nickname TEXT,
    session_started_at REAL NOT NULL,
    visitor_generation TEXT,
    visitor_count INTEGER NOT NULL DEFAULT 0,
    indexed_at REAL NOT NULL,
    PRIMARY KEY(target_id, room_id)
);

CREATE TABLE IF NOT EXISTS session_appearance (
    id INTEGER PRIMARY KEY,
    target_id TEXT NOT NULL,
    room_id TEXT NOT NULL,
    person_id INTEGER REFERENCES person(id) ON DELETE SET NULL,
    uid TEXT,
    sec_uid TEXT,
    webcast_uid TEXT,
    display_name TEXT,
    nickname TEXT,
    hidden INTEGER,
    mystery_man INTEGER,
    id_placeholder INTEGER,
    rank_hidden INTEGER,
    is_anonymous INTEGER,
    placeholder_privacy INTEGER,
    fans_club_level INTEGER,
    pay_grade_level INTEGER,
    conflict INTEGER NOT NULL DEFAULT 0,
    wconflict INTEGER NOT NULL DEFAULT 0,
    started_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS sa_room_id ON session_appearance(target_id, room_id, id);
CREATE INDEX IF NOT EXISTS sa_person_started ON session_appearance(person_id, started_at DESC) WHERE person_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_room_uid ON session_appearance(target_id, room_id, uid) WHERE uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_room_sec ON session_appearance(target_id, room_id, substr(sec_uid, -12)) WHERE sec_uid IS NOT NULL;
CREATE INDEX IF NOT EXISTS sa_room_wuid ON session_appearance(target_id, room_id, substr(webcast_uid, -12)) WHERE webcast_uid IS NOT NULL;

CREATE TABLE IF NOT EXISTS pk_external_appearance (
    id INTEGER PRIMARY KEY,
    source_target_id TEXT NOT NULL,
    source_room_id TEXT NOT NULL,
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
CREATE INDEX IF NOT EXISTS pkea_source_room ON pk_external_appearance(source_target_id, source_room_id);
CREATE INDEX IF NOT EXISTS pkea_person_obs ON pk_external_appearance(person_id, observed_at DESC) WHERE person_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS pkea_peer_anchor ON pk_external_appearance(peer_anchor_id, observed_at DESC);
"""


def index_dir(data_dir: Path) -> Path:
    return Path(data_dir) / VISITOR_INDEX_SUBDIR


def beijing_year(timestamp: float | None) -> int:
    ts = float(timestamp) if isinstance(timestamp, (int, float)) and timestamp > 0 else time.time()
    return datetime.fromtimestamp(ts, tz=BEIJING).year


def year_db_path(data_dir: Path, year: int) -> Path:
    return index_dir(data_dir) / f"visitors_{int(year):04d}.sqlite3"


def available_years(data_dir: Path) -> list[int]:
    root = index_dir(data_dir)
    if not root.is_dir():
        return []
    years: list[int] = []
    try:
        for child in root.iterdir():
            m = _YEAR_FILE_RE.match(child.name)
            if m and child.is_file():
                years.append(int(m.group(1)))
    except OSError:
        return []
    years.sort(reverse=True)
    return years


def connect_year(path: Path, *, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.5)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=5.0)
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA cache_size=-2048" if readonly else "PRAGMA cache_size=-4096")
        db.execute("PRAGMA busy_timeout=1000" if readonly else "PRAGMA busy_timeout=5000")
        db.execute("PRAGMA foreign_keys=ON")
        if not readonly:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=NORMAL")
            db.executescript(_SCHEMA)
            existing_cols = {r["name"] for r in db.execute("PRAGMA table_info(session_appearance)")}
            for col in ("rank_hidden", "is_anonymous", "placeholder_privacy"):
                if col not in existing_cols:
                    db.execute(f"ALTER TABLE session_appearance ADD COLUMN {col} INTEGER")
            person_cols = {r["name"] for r in db.execute("PRAGMA table_info(person)")}
            if "external_pk_count" not in person_cols:
                db.execute("ALTER TABLE person ADD COLUMN external_pk_count INTEGER NOT NULL DEFAULT 0")
    except BaseException:
        db.close()
        raise
    return db


def _escape_like(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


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
    wuid = _clean_id(row.get("webcast_uid"))
    if wuid:
        return f"wuid:{wuid}"
    nick = str(row.get("nickname") or "").strip()
    return f"nick:{nick}" if nick else None


def _has_external_pk_schema(db: sqlite3.Connection) -> bool:
    """只读打开历史未升级年库时优雅降级，避免缺表/缺列报错。"""
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pk_external_appearance'"
        ).fetchone()
        is not None
    )


def _int_score(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def _recompute_person(db: sqlite3.Connection, person_id: int) -> None:
    """当人物经历重封口删除、双键合并或含外房 PK 打卡时，从两表精确重算计数、昵称、通用财富等级与曾用名。"""
    room_rows = db.execute(
        """SELECT target_id, room_id, nickname, display_name, pay_grade_level, started_at
           FROM session_appearance
           WHERE person_id=?
           ORDER BY started_at ASC, id ASC""",
        (person_id,),
    ).fetchall()
    ext_rows = db.execute(
        """SELECT source_target_id, source_room_id, battle_id, peer_anchor_id,
                  nickname, display_name, pay_grade_level, observed_at, started_at
           FROM pk_external_appearance
           WHERE person_id=?
           ORDER BY observed_at ASC, id ASC""",
        (person_id,),
    ).fetchall()
    if not room_rows and not ext_rows:
        db.execute("DELETE FROM person WHERE id=?", (person_id,))
        return
    distinct_sessions = {(r["target_id"], r["room_id"]) for r in room_rows}
    distinct_ext = {
        (r["source_target_id"], r["source_room_id"], r["battle_id"], r["peer_anchor_id"])
        for r in ext_rows
    }
    timeline: list[tuple[float, int, str | None, str | None, int | None]] = []
    for idx, r in enumerate(room_rows):
        timeline.append((float(r["started_at"]), idx, r["nickname"], r["display_name"], r["pay_grade_level"]))
    base_idx = len(room_rows)
    for idx, r in enumerate(ext_rows):
        ts = float(r["observed_at"] or r["started_at"])
        timeline.append((ts, base_idx + idx, r["nickname"], r["display_name"], r["pay_grade_level"]))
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
    db.execute(
        """UPDATE person
           SET latest_nickname=?, latest_display_name=?, pay_grade_level=?,
               first_seen_at=?, last_seen_at=?, session_count=?, external_pk_count=?
           WHERE id=?""",
        (
            latest_nick,
            latest_display,
            max_pay,
            first_seen,
            last_seen,
            len(distinct_sessions),
            len(distinct_ext),
            person_id,
        ),
    )
    db.execute("DELETE FROM person_alias WHERE person_id=?", (person_id,))
    if aliases:
        db.executemany(
            "INSERT INTO person_alias(person_id, name, name_lower, last_seen_at) VALUES(?,?,?,?)",
            [(person_id, name, name.lower(), ts) for name, ts in aliases.items()],
        )


def _resolve_or_create_person(
    db: sqlite3.Connection,
    *,
    uid: str | None,
    sec_uid: str | None,
    nickname: str | None,
    display_name: str | None,
    pay_grade: int | None,
    started_at: float,
    recompute_ids: set[int],
) -> tuple[int | None, bool, dict[str, Any] | None]:
    """解析或合并单条打卡对应的人物 ID；返回 (person_id, conflict_detected, person_row)。"""
    p_uid = db.execute("SELECT * FROM person WHERE uid=?", (uid,)).fetchone() if uid else None
    p_sec = db.execute("SELECT * FROM person WHERE sec_uid=?", (sec_uid,)).fetchone() if sec_uid else None

    if p_uid is None and p_sec is None:
        cur = db.execute(
            """INSERT INTO person(uid, sec_uid, latest_nickname, latest_display_name, pay_grade_level,
                                  first_seen_at, last_seen_at, session_count, external_pk_count)
               VALUES(?,?,?,?,?,?,?,0,0)""",
            (uid, sec_uid, nickname, display_name, pay_grade, started_at, started_at),
        )
        pid = int(cur.lastrowid)
        return pid, False, {
            "id": pid,
            "uid": uid,
            "sec_uid": sec_uid,
            "latest_nickname": nickname,
            "latest_display_name": display_name,
            "pay_grade_level": pay_grade,
            "first_seen_at": started_at,
            "last_seen_at": started_at,
            "session_count": 0,
            "external_pk_count": 0,
        }

    if p_uid is not None and p_sec is not None and p_uid["id"] != p_sec["id"]:
        # 检查是否存在跨场双向键冲突
        if (p_uid["sec_uid"] and p_uid["sec_uid"] != sec_uid) or (p_sec["uid"] and p_sec["uid"] != uid):
            return None, True, None
        keep_id = min(int(p_uid["id"]), int(p_sec["id"]))
        drop_id = max(int(p_uid["id"]), int(p_sec["id"]))
        db.execute("UPDATE session_appearance SET person_id=? WHERE person_id=?", (keep_id, drop_id))
        db.execute("UPDATE pk_external_appearance SET person_id=? WHERE person_id=?", (keep_id, drop_id))
        db.execute(
            """INSERT INTO person_alias(person_id, name, name_lower, last_seen_at)
               SELECT ?, name, name_lower, last_seen_at FROM person_alias WHERE person_id=?
               ON CONFLICT(person_id, name) DO UPDATE SET
                 last_seen_at=MAX(person_alias.last_seen_at, excluded.last_seen_at)""",
            (keep_id, drop_id),
        )
        db.execute("DELETE FROM person WHERE id=?", (drop_id,))
        db.execute("UPDATE person SET uid=?, sec_uid=? WHERE id=?", (uid, sec_uid, keep_id))
        recompute_ids.add(keep_id)
        return keep_id, False, None

    existing = p_uid or p_sec
    assert existing is not None
    if (uid and existing["uid"] and existing["uid"] != uid) or (sec_uid and existing["sec_uid"] and existing["sec_uid"] != sec_uid):
        return None, True, None

    pid = int(existing["id"])
    new_uid = existing["uid"] or uid
    new_sec = existing["sec_uid"] or sec_uid
    if new_uid != existing["uid"] or new_sec != existing["sec_uid"]:
        db.execute("UPDATE person SET uid=?, sec_uid=? WHERE id=?", (new_uid, new_sec, pid))
    row_dict = dict(existing)
    row_dict["uid"] = new_uid
    row_dict["sec_uid"] = new_sec
    return pid, False, row_dict


def _update_person_incremental(
    db: sqlite3.Connection,
    person_id: int,
    row: dict[str, Any],
    *,
    nickname: str | None,
    display_name: str | None,
    pay_grade: int | None,
    started_at: float,
    increment_session: bool,
    increment_external_pk: bool = False,
) -> None:
    first_seen = min(float(row["first_seen_at"]), started_at)
    last_seen = max(float(row["last_seen_at"]), started_at)
    latest_nick = row["latest_nickname"]
    latest_display = row["latest_display_name"]
    if started_at >= float(row["last_seen_at"]):
        if nickname:
            latest_nick = nickname
        if display_name:
            latest_display = display_name
    else:
        if not latest_nick and nickname:
            latest_nick = nickname
        if not latest_display and display_name:
            latest_display = display_name
    cur_pay = row["pay_grade_level"]
    new_pay = cur_pay
    if pay_grade is not None:
        new_pay = pay_grade if cur_pay is None else max(int(cur_pay), pay_grade)
    session_count = int(row["session_count"]) + (1 if increment_session else 0)
    external_pk_count = int(row.get("external_pk_count") or 0) + (1 if increment_external_pk else 0)
    db.execute(
        """UPDATE person
           SET latest_nickname=?, latest_display_name=?, pay_grade_level=?,
               first_seen_at=?, last_seen_at=?, session_count=?, external_pk_count=?
           WHERE id=?""",
        (latest_nick, latest_display, new_pay, first_seen, last_seen, session_count, external_pk_count, person_id),
    )
    row["first_seen_at"] = first_seen
    row["last_seen_at"] = last_seen
    row["latest_nickname"] = latest_nick
    row["latest_display_name"] = latest_display
    row["pay_grade_level"] = new_pay
    row["session_count"] = session_count
    row["external_pk_count"] = external_pk_count
    if nickname:
        db.execute(
            """INSERT INTO person_alias(person_id, name, name_lower, last_seen_at)
               VALUES(?,?,?,?)
               ON CONFLICT(person_id, name) DO UPDATE SET
                 last_seen_at=MAX(person_alias.last_seen_at, excluded.last_seen_at)""",
            (person_id, nickname, nickname.lower(), started_at),
        )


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
    """将单场已封口 visitors.jsonl 与外房 PK 贡献者幂等批量写入对应自然年观众索引库，返回本房游客行数。"""
    started_at = float(session_started_at) if isinstance(session_started_at, (int, float)) and session_started_at > 0 else time.time()
    year = beijing_year(started_at)
    db_path = year_db_path(data_dir, year)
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

    with _WRITE_LOCK:
        with closing(connect_year(db_path)) as db:
            with db:
                # 1. 幂等覆写：若该场已入库，先清除旧本房与外房打卡行并登记受影响的人物待重算。
                prev_pids = {
                    int(r["person_id"])
                    for r in db.execute(
                        "SELECT DISTINCT person_id FROM session_appearance WHERE target_id=? AND room_id=? AND person_id IS NOT NULL",
                        (target_id, room_id),
                    )
                }
                prev_pids.update(
                    int(r["person_id"])
                    for r in db.execute(
                        "SELECT DISTINCT person_id FROM pk_external_appearance WHERE source_target_id=? AND source_room_id=? AND person_id IS NOT NULL",
                        (target_id, room_id),
                    )
                )
                if prev_pids or db.execute(
                    "SELECT 1 FROM indexed_session WHERE target_id=? AND room_id=?",
                    (target_id, room_id),
                ).fetchone():
                    db.execute("DELETE FROM session_appearance WHERE target_id=? AND room_id=?", (target_id, room_id))
                    db.execute("DELETE FROM pk_external_appearance WHERE source_target_id=? AND source_room_id=?", (target_id, room_id))
                    db.execute("DELETE FROM indexed_session WHERE target_id=? AND room_id=?", (target_id, room_id))

                recompute_ids: set[int] = set(prev_pids)
                seen_in_session: set[int] = set()
                inserted = 0

                for item in parsed_rows:
                    uid = account(item.get("uid"), True)
                    sec_uid = account(item.get("sec_uid"))
                    webcast_uid = account(item.get("webcast_uid"))
                    display_raw = item.get("display_name", item.get("nickname"))
                    display_name = display_raw.strip() if isinstance(display_raw, str) and display_raw.strip() else None
                    # 仅保留经过真实昵称口径校验的有效昵称（显式神秘人/匿名马甲绝不入别名）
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
                    hidden = None if hidden_raw is None else (1 if hidden_raw else 0)
                    mystery_man = item.get("mystery_man") if type(item.get("mystery_man")) is int else None
                    id_placeholder = 1 if item.get("id_placeholder") else None
                    rank_hidden_raw = item.get("rank_hidden")
                    rank_hidden = None if rank_hidden_raw is None else (1 if rank_hidden_raw else 0)
                    is_anon_raw = item.get("is_anonymous")
                    is_anonymous = None if is_anon_raw is None else (1 if is_anon_raw else 0)
                    placeholder_privacy = 1 if item.get("placeholder_privacy") else None
                    fans_level = _positive(item.get("fans_club_level"))
                    pay_level = _positive(item.get("pay_grade_level"))
                    conflict = 1 if item.get("conflict") else 0
                    wconflict = 1 if item.get("wconflict") else 0

                    person_id: int | None = None
                    person_row: dict[str, Any] | None = None
                    if (uid or sec_uid) and not conflict:
                        person_id, cross_conflict, person_row = _resolve_or_create_person(
                            db,
                            uid=uid,
                            sec_uid=sec_uid,
                            nickname=nickname,
                            display_name=display_name,
                            pay_grade=pay_level,
                            started_at=started_at,
                            recompute_ids=recompute_ids,
                        )
                        if cross_conflict:
                            conflict = 1
                            person_id = None
                            person_row = None

                    db.execute(
                        """INSERT INTO session_appearance(
                               target_id, room_id, person_id, uid, sec_uid, webcast_uid,
                               display_name, nickname, hidden, mystery_man, id_placeholder,
                               rank_hidden, is_anonymous, placeholder_privacy,
                               fans_club_level, pay_grade_level, conflict, wconflict, started_at
                           ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            target_id, room_id, person_id, uid, sec_uid, webcast_uid,
                            display_name, nickname, hidden, mystery_man, id_placeholder,
                            rank_hidden, is_anonymous, placeholder_privacy,
                            fans_level, pay_level, conflict, wconflict, started_at,
                        ),
                    )
                    inserted += 1

                    if person_id is not None:
                        first_in_room = person_id not in seen_in_session
                        seen_in_session.add(person_id)
                        if person_id not in recompute_ids and person_row is not None:
                            _update_person_incremental(
                                db,
                                person_id,
                                person_row,
                                nickname=nickname,
                                display_name=display_name,
                                pay_grade=pay_level,
                                started_at=started_at,
                                increment_session=first_in_room,
                            )

                # 2. 外房 PK 贡献者独立入 pk_external_appearance（与本房 session_appearance 物理分表、共用 person）
                seen_ext_in_session: set[tuple[int, str, str]] = set()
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
                    person_id, cross_conflict, person_row = _resolve_or_create_person(
                        db,
                        uid=uid,
                        sec_uid=sec_uid,
                        nickname=nickname,
                        display_name=display_name,
                        pay_grade=pay_level,
                        started_at=obs_at,
                        recompute_ids=recompute_ids,
                    )
                    if cross_conflict:
                        person_id = None
                        person_row = None
                    bid_str = str(ext.get("battle_id") or "")
                    peer_str = str(ext.get("peer_anchor_id") or "")
                    db.execute(
                        """INSERT INTO pk_external_appearance(
                               source_target_id, source_room_id, battle_id, peer_anchor_id,
                               peer_anchor_nickname, peer_room_id, mode_label, person_id,
                               uid, sec_uid, display_name, nickname, pay_grade_level,
                               score_value, rank_position, observed_at, started_at
                           ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            target_id,
                            room_id,
                            bid_str,
                            peer_str,
                            ext.get("peer_anchor_nickname"),
                            ext.get("peer_room_id"),
                            ext.get("mode_label"),
                            person_id,
                            uid,
                            sec_uid,
                            display_name,
                            nickname,
                            pay_level,
                            _int_score(ext.get("score_value")),
                            ext.get("rank_position") if type(ext.get("rank_position")) is int else None,
                            obs_at,
                            started_at,
                        ),
                    )
                    if person_id is not None:
                        ext_key = (person_id, bid_str, peer_str)
                        first_ext = ext_key not in seen_ext_in_session
                        seen_ext_in_session.add(ext_key)
                        if person_id not in recompute_ids and person_row is not None:
                            _update_person_incremental(
                                db,
                                person_id,
                                person_row,
                                nickname=nickname,
                                display_name=display_name,
                                pay_grade=pay_level,
                                started_at=obs_at,
                                increment_session=False,
                                increment_external_pk=first_ext,
                            )

                for pid in recompute_ids:
                    _recompute_person(db, pid)

                db.execute(
                    """INSERT OR REPLACE INTO indexed_session(
                           target_id, room_id, anchor_uid, anchor_nickname,
                           session_started_at, visitor_generation, visitor_count, indexed_at
                       ) VALUES(?,?,?,?,?,?,?,?)""",
                    (
                        target_id, room_id, anchor_uid, anchor_nickname,
                        started_at, visitor_generation, inserted, indexed_at,
                    ),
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
    """确认历史已封口场次已在对应自然年库内；若年库缺失或代次过期则从 visitors.jsonl 惰性自愈。"""
    started_at = float(session_started_at) if isinstance(session_started_at, (int, float)) and session_started_at > 0 else time.time()
    year = beijing_year(started_at)
    db_path = year_db_path(data_dir, year)
    if db_path.is_file():
        try:
            with closing(connect_year(db_path, readonly=True)) as db:
                row = db.execute(
                    "SELECT visitor_generation FROM indexed_session WHERE target_id=? AND room_id=?",
                    (target_id, room_id),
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
        target_id=target_id,
        room_id=room_id,
        anchor_uid=anchor_uid,
        anchor_nickname=anchor_nickname,
        session_started_at=started_at,
        visitor_generation=visitor_generation,
        visitors_path=visitors_path,
        pk_events_path=pk_path,
    )
    return db_path


def lookup_session_profiles(
    db: sqlite3.Connection,
    target_id: str,
    room_id: str,
    users: list[dict[str, Any]],
) -> list[dict[str, Any] | None]:
    """按单场 (target_id, room_id) 从自然年库批量查询游客资料，与 visitors.profiles_for_batch 完全等价。"""
    if not users:
        return []
    parsed: list[tuple[str | None, str | None, str | None] | None] = []
    unique_keys: list[tuple[str | None, str | None, str | None]] = []
    seen_keys: set[tuple[str | None, str | None, str | None]] = set()
    uids: set[str] = set()
    secs: set[str] = set()
    for user in users:
        if not isinstance(user, dict):
            parsed.append(None)
            continue
        key = (account(user.get("uid"), True), account(user.get("sec_uid")), account(user.get("webcast_uid")))
        parsed.append(key)
        if key not in seen_keys:
            seen_keys.add(key)
            unique_keys.append(key)
            if key[0]:
                uids.add(key[0])
            if key[1]:
                secs.add(key[1])

    by_uid: dict[str, list[sqlite3.Row]] = {}
    uid_list = list(uids)
    for start in range(0, len(uid_list), _BATCH_KEYS):
        chunk = uid_list[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"SELECT * FROM session_appearance WHERE target_id=? AND room_id=? AND uid IN ({marks})",
            (target_id, room_id, *chunk),
        ):
            by_uid.setdefault(row["uid"], []).append(row)

    by_sec: dict[str, list[sqlite3.Row]] = {}
    sec_suffixes = list({s[-12:] for s in secs})
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT * FROM session_appearance
                WHERE target_id=? AND room_id=? AND sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})""",
            (target_id, room_id, *chunk),
        ):
            sec_val = row["sec_uid"]
            if sec_val in secs:
                by_sec.setdefault(sec_val, []).append(row)

    primary_matches: dict[tuple[str | None, str | None, str | None], list[sqlite3.Row]] = {}
    needed_wuids: set[str] = set()
    for key in unique_keys:
        uid, sec, wuid = key
        matched: dict[int, sqlite3.Row] = {}
        if uid:
            for row in by_uid.get(uid, ()):
                matched[row["id"]] = row
        if sec:
            for row in by_sec.get(sec, ()):
                matched[row["id"]] = row
        rows = list(matched.values())
        primary_matches[key] = rows
        if not rows and wuid:
            needed_wuids.add(wuid)

    by_wuid: dict[str, list[sqlite3.Row]] = {}
    wuid_suffixes = list({w[-12:] for w in needed_wuids})
    for start in range(0, len(wuid_suffixes), _BATCH_KEYS):
        chunk = wuid_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT * FROM session_appearance
                WHERE target_id=? AND room_id=? AND webcast_uid IS NOT NULL AND substr(webcast_uid,-12) IN ({marks})""",
            (target_id, room_id, *chunk),
        ):
            w_val = row["webcast_uid"]
            if w_val in needed_wuids:
                by_wuid.setdefault(w_val, []).append(row)

    resolved: dict[tuple[str | None, str | None, str | None], dict[str, Any] | None] = {}
    for key in unique_keys:
        uid, sec, wuid = key
        rows = primary_matches[key]
        if not rows and wuid:
            rows = by_wuid.get(wuid, ())
            if any(r["wconflict"] for r in rows):
                resolved[key] = {"wconflict": True}
                continue
        if len(rows) != 1:
            resolved[key] = {"conflict": True} if rows else None
            continue
        row = rows[0]
        if row["conflict"] or (uid and row["uid"] not in (None, uid)) or (sec and row["sec_uid"] not in (None, sec)):
            resolved[key] = {"conflict": True}
            continue
        resolved[key] = as_profile(row)

    return [None if key is None else resolved[key] for key in parsed]


def lookup_session_profile(
    db: sqlite3.Connection, target_id: str, room_id: str, user: dict[str, Any]
) -> dict[str, Any] | None:
    res = lookup_session_profiles(db, target_id, room_id, [user])
    return res[0] if res else None


def list_session_visitors(
    db: sqlite3.Connection,
    target_id: str,
    room_id: str,
    *,
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    idx_row = db.execute(
        "SELECT visitor_count FROM indexed_session WHERE target_id=? AND room_id=?",
        (target_id, room_id),
    ).fetchone()
    total = (
        int(idx_row["visitor_count"])
        if idx_row is not None
        else int(
            db.execute(
                "SELECT count(*) FROM session_appearance WHERE target_id=? AND room_id=?",
                (target_id, room_id),
            ).fetchone()[0]
        )
    )
    rows = db.execute(
        """SELECT * FROM session_appearance
           WHERE target_id=? AND room_id=?
           ORDER BY id LIMIT ? OFFSET ?""",
        (target_id, room_id, limit, offset),
    ).fetchall()
    items: list[dict[str, Any]] = []
    for row in rows:
        item = as_profile(row)
        item["user_key"] = _appearance_user_key(item)
        items.append(item)
    return items, total


def _merge_cross_year_persons(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把来自不同自然年库、同一 uid 或 sec_uid 的人物在内存中归并（防跨年冲突误拼）。"""
    groups: list[dict[str, Any]] = []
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
            if (a["uid"] and b["uid"] and a["uid"] != b["uid"]) or (a["sec_uid"] and b["sec_uid"] and a["sec_uid"] != b["sec_uid"]):
                target_idx = None
            else:
                # 合并两个跨年分组
                keep_idx, drop_idx = min(g_uid, g_sec), max(g_uid, g_sec)
                keep, drop = groups[keep_idx], groups[drop_idx]
                _merge_group_into(keep, drop)
                groups[drop_idx] = None  # type: ignore[assignment]
                if keep["uid"]:
                    by_uid[keep["uid"]] = keep_idx
                if keep["sec_uid"]:
                    by_sec[keep["sec_uid"]] = keep_idx
                target_idx = keep_idx
        elif g_uid is not None or g_sec is not None:
            idx = g_uid if g_uid is not None else g_sec
            assert idx is not None
            grp = groups[idx]
            if (uid and grp["uid"] and grp["uid"] != uid) or (sec and grp["sec_uid"] and grp["sec_uid"] != sec):
                target_idx = None
            else:
                target_idx = idx

        if target_idx is None:
            grp = {
                "uid": uid,
                "sec_uid": sec,
                "latest_nickname": rec.get("latest_nickname"),
                "latest_display_name": rec.get("latest_display_name"),
                "pay_grade_level": rec.get("pay_grade_level"),
                "first_seen_at": float(rec["first_seen_at"]),
                "last_seen_at": float(rec["last_seen_at"]),
                "session_count": int(rec["session_count"]),
                "external_pk_count": int(rec.get("external_pk_count") or 0),
                "alias_map": dict(rec.get("alias_map") or {}),
                "years": {int(rec["year"])},
            }
            target_idx = len(groups)
            groups.append(grp)
        else:
            _merge_group_into(groups[target_idx], {
                "uid": uid,
                "sec_uid": sec,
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

        grp = groups[target_idx]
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
            "latest_display_name": grp["latest_display_name"],
            "aliases": alias_names,
            "pay_grade_level": grp["pay_grade_level"],
            "first_seen_at": grp["first_seen_at"],
            "last_seen_at": grp["last_seen_at"],
            "session_count": grp["session_count"],
            "external_pk_count": grp["external_pk_count"],
            "years": sorted(grp["years"], reverse=True),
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


def _hydrate_year_rows(
    db: sqlite3.Connection,
    year: int,
    rows: list[sqlite3.Row],
) -> list[dict[str, Any]]:
    if not rows:
        return []
    pids = [int(r["id"]) for r in rows]
    alias_by_pid: dict[int, dict[str, float]] = {}
    for start in range(0, len(pids), _BATCH_KEYS):
        chunk = pids[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for a in db.execute(
            f"SELECT person_id, name, last_seen_at FROM person_alias WHERE person_id IN ({marks})",
            chunk,
        ):
            alias_by_pid.setdefault(int(a["person_id"]), {})[a["name"]] = float(a["last_seen_at"])
    out: list[dict[str, Any]] = []
    for r in rows:
        cols = set(r.keys())
        out.append({
            "pid": int(r["id"]),
            "uid": r["uid"],
            "sec_uid": r["sec_uid"],
            "latest_nickname": r["latest_nickname"],
            "latest_display_name": r["latest_display_name"],
            "pay_grade_level": r["pay_grade_level"],
            "first_seen_at": float(r["first_seen_at"]),
            "last_seen_at": float(r["last_seen_at"]),
            "session_count": int(r["session_count"]),
            "external_pk_count": int(r["external_pk_count"]) if "external_pk_count" in cols and r["external_pk_count"] is not None else 0,
            "alias_map": alias_by_pid.get(int(r["id"]), {}),
            "year": year,
        })
    return out


def _search_year_rows(
    db: sqlite3.Connection,
    *,
    scope: str,
    target_id: str | None,
    has_ext: bool,
    where_clause: str,
    where_params: list[Any],
) -> list[sqlite3.Row]:
    if scope == "pk_external" and not has_ext:
        return []
    ext_col = "p.external_pk_count" if has_ext else "0 AS external_pk_count"
    if not target_id:
        if scope == "room":
            scope_cond = "p.session_count > 0"
        elif scope == "pk_external":
            scope_cond = "p.external_pk_count > 0"
        else:
            scope_cond = "(p.session_count > 0 OR p.external_pk_count > 0)" if has_ext else "p.session_count > 0"
        sql = f"""SELECT p.id, p.uid, p.sec_uid, p.latest_nickname, p.latest_display_name,
                         p.pay_grade_level, p.first_seen_at, p.last_seen_at,
                         p.session_count, {ext_col}
                  FROM person p
                  WHERE {scope_cond} AND ({where_clause})"""
        return db.execute(sql, where_params).fetchall()

    if scope == "room" or not has_ext:
        ext_sub = (
            "(SELECT COUNT(DISTINCT e.source_room_id || ':' || e.battle_id || ':' || e.peer_anchor_id) "
            "FROM pk_external_appearance e WHERE e.person_id = p.id AND e.source_target_id = ?)"
            if has_ext
            else "0"
        )
        sql = f"""SELECT p.id, p.uid, p.sec_uid, p.latest_nickname, p.latest_display_name,
                         p.pay_grade_level,
                         MIN(sa.started_at) AS first_seen_at,
                         MAX(sa.started_at) AS last_seen_at,
                         COUNT(DISTINCT sa.room_id) AS session_count,
                         {ext_sub} AS external_pk_count
                  FROM person p
                  JOIN session_appearance sa ON sa.person_id = p.id AND sa.target_id = ?
                  WHERE ({where_clause})
                  GROUP BY p.id"""
        params = ([target_id] if has_ext else []) + [target_id, *where_params]
        return db.execute(sql, params).fetchall()

    if scope == "pk_external":
        sql = f"""SELECT p.id, p.uid, p.sec_uid, p.latest_nickname, p.latest_display_name,
                         p.pay_grade_level,
                         MIN(e.observed_at) AS first_seen_at,
                         MAX(e.observed_at) AS last_seen_at,
                         (SELECT COUNT(DISTINCT sa.room_id) FROM session_appearance sa
                          WHERE sa.person_id = p.id AND sa.target_id = ?) AS session_count,
                         COUNT(DISTINCT e.source_room_id || ':' || e.battle_id || ':' || e.peer_anchor_id) AS external_pk_count
                  FROM person p
                  JOIN pk_external_appearance e ON e.person_id = p.id AND e.source_target_id = ?
                  WHERE ({where_clause})
                  GROUP BY p.id"""
        return db.execute(sql, [target_id, target_id, *where_params]).fetchall()

    # scope == "all" 且指定 target_id：用单次 GROUP BY CTE 聚合本房与外房打卡，避免逐行相关子查询。
    sql = f"""WITH room_agg AS (
                  SELECT person_id,
                         MIN(started_at) AS min_ts,
                         MAX(started_at) AS max_ts,
                         COUNT(DISTINCT room_id) AS cnt
                  FROM session_appearance
                  WHERE target_id = ? AND person_id IS NOT NULL
                  GROUP BY person_id
              ),
              ext_agg AS (
                  SELECT person_id,
                         MIN(observed_at) AS min_ts,
                         MAX(observed_at) AS max_ts,
                         COUNT(DISTINCT source_room_id || ':' || battle_id || ':' || peer_anchor_id) AS cnt
                  FROM pk_external_appearance
                  WHERE source_target_id = ? AND person_id IS NOT NULL
                  GROUP BY person_id
              )
              SELECT p.id, p.uid, p.sec_uid, p.latest_nickname, p.latest_display_name,
                     p.pay_grade_level,
                     CASE
                         WHEN r.min_ts IS NOT NULL AND e.min_ts IS NOT NULL THEN MIN(r.min_ts, e.min_ts)
                         ELSE COALESCE(r.min_ts, e.min_ts, p.first_seen_at)
                     END AS first_seen_at,
                     CASE
                         WHEN r.max_ts IS NOT NULL AND e.max_ts IS NOT NULL THEN MAX(r.max_ts, e.max_ts)
                         ELSE COALESCE(r.max_ts, e.max_ts, p.last_seen_at)
                     END AS last_seen_at,
                     COALESCE(r.cnt, 0) AS session_count,
                     COALESCE(e.cnt, 0) AS external_pk_count
              FROM person p
              LEFT JOIN room_agg r ON r.person_id = p.id
              LEFT JOIN ext_agg e ON e.person_id = p.id
              WHERE (r.person_id IS NOT NULL OR e.person_id IS NOT NULL)
                AND ({where_clause})"""
    return db.execute(sql, [target_id, target_id, *where_params]).fetchall()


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
    """跨场、跨年按昵称/曾用名/UID/sec_uid 检索观众；默认 scope='room' 仅搜本房观众，不混入纯外房 PK 路人。"""
    if scope not in ("room", "all", "pk_external"):
        raise ValueError("scope 必须为 room、all 或 pk_external")
    needle = q.strip()
    needle_lower = needle.lower()
    like_pat = f"%{_escape_like(needle_lower)}%"
    like_exact = f"%{_escape_like(needle)}%"
    years = available_years(data_dir)
    scan_years = [year] if (year is not None and year in years) else ([] if year is not None else years)

    per_year_records: list[dict[str, Any]] = []
    seen_year_pids: dict[int, set[int]] = {}
    matched_uids: set[str] = set()
    matched_secs: set[str] = set()

    needle_where = """p.uid = ?
       OR p.sec_uid = ?
       OR (p.uid IS NOT NULL AND length(?) >= 4 AND p.uid LIKE ? ESCAPE '\\')
       OR (p.sec_uid IS NOT NULL AND length(?) >= 4 AND p.sec_uid LIKE ? ESCAPE '\\')
       OR lower(COALESCE(p.latest_nickname, '')) LIKE ? ESCAPE '\\'
       OR EXISTS (
           SELECT 1 FROM person_alias a
           WHERE a.person_id = p.id AND a.name_lower LIKE ? ESCAPE '\\'
       )"""
    needle_params: list[Any] = [needle, needle, needle, like_exact, needle, like_exact, like_pat, like_pat]

    for y in scan_years:
        db_path = year_db_path(data_dir, y)
        if not db_path.is_file():
            continue
        try:
            with closing(connect_year(db_path, readonly=True)) as db:
                has_ext = _has_external_pk_schema(db)
                rows = _search_year_rows(
                    db,
                    scope=scope,
                    target_id=target_id,
                    has_ext=has_ext,
                    where_clause=needle_where,
                    where_params=needle_params,
                )
                hydrated = _hydrate_year_rows(db, y, rows)
                per_year_records.extend(hydrated)
                seen_set = seen_year_pids.setdefault(y, set())
                for rec in hydrated:
                    seen_set.add(rec["pid"])
                    if rec["uid"]:
                        matched_uids.add(rec["uid"])
                    if rec["sec_uid"]:
                        matched_secs.add(rec["sec_uid"])
        except sqlite3.Error:
            logger.warning("读取观众索引年库失败 year=%s", y)

    # 跨年曾用名补全：若某人在 A 年用老名字命中，补查其余待扫年份里同一 uid/sec_uid 的最新昵称与场次数。
    if len(scan_years) > 1 and (matched_uids or matched_secs):
        for y in scan_years:
            db_path = year_db_path(data_dir, y)
            if not db_path.is_file():
                continue
            already = seen_year_pids.setdefault(y, set())
            try:
                with closing(connect_year(db_path, readonly=True)) as db:
                    has_ext = _has_external_pk_schema(db)
                    found_by_id: dict[int, sqlite3.Row] = {}
                    for uid_chunk_start in range(0, len(matched_uids), _BATCH_KEYS):
                        chunk = list(matched_uids)[uid_chunk_start : uid_chunk_start + _BATCH_KEYS]
                        marks = ",".join("?" for _ in chunk)
                        for r in _search_year_rows(
                            db,
                            scope=scope,
                            target_id=target_id,
                            has_ext=has_ext,
                            where_clause=f"p.uid IN ({marks})",
                            where_params=chunk,
                        ):
                            pid = int(r["id"])
                            if pid not in already:
                                found_by_id[pid] = r
                    for sec_chunk_start in range(0, len(matched_secs), _BATCH_KEYS):
                        chunk = list(matched_secs)[sec_chunk_start : sec_chunk_start + _BATCH_KEYS]
                        marks = ",".join("?" for _ in chunk)
                        for r in _search_year_rows(
                            db,
                            scope=scope,
                            target_id=target_id,
                            has_ext=has_ext,
                            where_clause=f"p.sec_uid IN ({marks})",
                            where_params=chunk,
                        ):
                            pid = int(r["id"])
                            if pid not in already:
                                found_by_id[pid] = r
                    if found_by_id:
                        hydrated = _hydrate_year_rows(db, y, list(found_by_id.values()))
                        per_year_records.extend(hydrated)
                        already.update(found_by_id.keys())
            except sqlite3.Error:
                logger.warning("跨年补全观众索引失败 year=%s", y)

    merged = _merge_cross_year_persons(per_year_records)
    merged.sort(
        key=lambda p: (
            1 if (p["uid"] == needle or p["sec_uid"] == needle) else 0,
            1 if ((p["latest_nickname"] or "").lower() == needle_lower) else 0,
            p["last_seen_at"],
            p["session_count"] + p["external_pk_count"],
        ),
        reverse=True,
    )
    total = len(merged)
    return {
        "items": merged[offset : offset + limit],
        "total": total,
        "limit": limit,
        "offset": offset,
        "scope": scope,
        "available_years": years,
    }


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
    """按有效 uid/sec_uid/user_key 查询某观众跨场出场记录（默认 scope='all' 含本房与外房 PK 打卡，按时间倒序）。"""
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

    years = available_years(data_dir)
    scan_years = [year] if (year is not None and year in years) else ([] if year is not None else years)

    # 先跨现存年库扩展关联的 uid/sec_uid，确保某年只记 sec_uid、另一年记双键时仍能串全。
    known_uids: set[str] = {clean_uid} if clean_uid else set()
    known_secs: set[str] = {clean_sec} if clean_sec else set()
    for _ in range(2):
        before = (len(known_uids), len(known_secs))
        for y in years:
            db_path = year_db_path(data_dir, y)
            if not db_path.is_file():
                continue
            try:
                with closing(connect_year(db_path, readonly=True)) as db:
                    clauses = []
                    params: list[Any] = []
                    if known_uids:
                        clauses.append(f"uid IN ({','.join('?' for _ in known_uids)})")
                        params.extend(known_uids)
                    if known_secs:
                        clauses.append(f"sec_uid IN ({','.join('?' for _ in known_secs)})")
                        params.extend(known_secs)
                    if not clauses:
                        continue
                    for r in db.execute(f"SELECT uid, sec_uid FROM person WHERE {' OR '.join(clauses)}", params):
                        if r["uid"]:
                            known_uids.add(r["uid"])
                        if r["sec_uid"]:
                            known_secs.add(r["sec_uid"])
            except sqlite3.Error:
                continue
        if (len(known_uids), len(known_secs)) == before:
            break

    per_year_profiles: list[dict[str, Any]] = []
    appearances: list[dict[str, Any]] = []
    seen_rooms: set[tuple[str, str]] = set()
    seen_ext: set[tuple[str, str, str, str]] = set()

    for y in scan_years:
        db_path = year_db_path(data_dir, y)
        if not db_path.is_file():
            continue
        try:
            with closing(connect_year(db_path, readonly=True)) as db:
                has_ext = _has_external_pk_schema(db)
                clauses = []
                params = []
                if known_uids:
                    clauses.append(f"uid IN ({','.join('?' for _ in known_uids)})")
                    params.extend(known_uids)
                if known_secs:
                    clauses.append(f"sec_uid IN ({','.join('?' for _ in known_secs)})")
                    params.extend(known_secs)
                if not clauses:
                    continue
                prows = db.execute(f"SELECT * FROM person WHERE {' OR '.join(clauses)}", params).fetchall()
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

                room_count_year = 0
                if scope in ("all", "room"):
                    app_sql = f"""SELECT sa.*, s.anchor_uid, s.anchor_nickname, s.session_started_at
                                  FROM session_appearance sa
                                  LEFT JOIN indexed_session s ON s.target_id=sa.target_id AND s.room_id=sa.room_id
                                  WHERE sa.person_id IN ({marks})"""
                    app_params: list[Any] = list(pids)
                    if target_id:
                        app_sql += " AND sa.target_id=?"
                        app_params.append(target_id)
                    app_sql += " ORDER BY sa.started_at DESC, sa.id DESC"
                    for ar in db.execute(app_sql, app_params).fetchall():
                        rkey = (ar["target_id"], ar["room_id"])
                        if rkey in seen_rooms:
                            continue
                        seen_rooms.add(rkey)
                        room_count_year += 1
                        row_uid = ar["uid"]
                        row_sec = ar["sec_uid"]
                        jump_key = _stable_user_key(row_uid, row_sec) or _appearance_user_key(dict(ar))
                        appearances.append({
                            "appearance_kind": "room",
                            "target_id": ar["target_id"],
                            "room_id": ar["room_id"],
                            "anchor_uid": ar["anchor_uid"],
                            "anchor_nickname": ar["anchor_nickname"],
                            "started_at": float(ar["session_started_at"] or ar["started_at"]),
                            "year": y,
                            "display_name": ar["display_name"],
                            "nickname": ar["nickname"],
                            "fans_club_level": ar["fans_club_level"],
                            "pay_grade_level": ar["pay_grade_level"],
                            "hidden": bool(ar["hidden"]) if ar["hidden"] is not None else None,
                            "mystery_man": ar["mystery_man"],
                            "user_key": jump_key,
                        })

                ext_count_year = 0
                if scope in ("all", "pk_external") and has_ext:
                    ext_sql = f"""SELECT e.*, s.anchor_uid AS source_anchor_uid,
                                         s.anchor_nickname AS source_anchor_nickname,
                                         s.session_started_at
                                  FROM pk_external_appearance e
                                  LEFT JOIN indexed_session s
                                    ON s.target_id=e.source_target_id AND s.room_id=e.source_room_id
                                  WHERE e.person_id IN ({marks})"""
                    ext_params: list[Any] = list(pids)
                    if target_id:
                        ext_sql += " AND e.source_target_id=?"
                        ext_params.append(target_id)
                    ext_sql += " ORDER BY e.observed_at DESC, e.id DESC"
                    for er in db.execute(ext_sql, ext_params).fetchall():
                        ekey = (er["source_target_id"], er["source_room_id"], er["battle_id"], er["peer_anchor_id"])
                        if ekey in seen_ext:
                            continue
                        seen_ext.add(ekey)
                        ext_count_year += 1
                        jump_key = _stable_user_key(er["uid"], er["sec_uid"])
                        obs_ts = float(er["observed_at"] or er["session_started_at"] or er["started_at"])
                        appearances.append({
                            "appearance_kind": "pk_external",
                            "target_id": er["source_target_id"],
                            "room_id": er["source_room_id"],
                            "anchor_uid": er["source_anchor_uid"],
                            "anchor_nickname": er["source_anchor_nickname"],
                            "started_at": obs_ts,
                            "session_started_at": float(er["session_started_at"] or er["started_at"]),
                            "observed_at": obs_ts,
                            "year": y,
                            "display_name": er["display_name"],
                            "nickname": er["nickname"],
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

                if room_count_year > 0 or ext_count_year > 0:
                    for pr in prows:
                        cols = set(pr.keys())
                        per_year_profiles.append({
                            "uid": pr["uid"],
                            "sec_uid": pr["sec_uid"],
                            "latest_nickname": pr["latest_nickname"],
                            "latest_display_name": pr["latest_display_name"],
                            "pay_grade_level": pr["pay_grade_level"],
                            "first_seen_at": float(pr["first_seen_at"]),
                            "last_seen_at": float(pr["last_seen_at"]),
                            "session_count": room_count_year if scope in ("all", "room") else int(pr["session_count"] or 0),
                            "external_pk_count": (
                                ext_count_year
                                if scope in ("all", "pk_external")
                                else (int(pr["external_pk_count"] or 0) if "external_pk_count" in cols else 0)
                            ),
                            "alias_map": alias_map,
                            "year": y,
                        })
        except sqlite3.Error:
            logger.warning("查询观众出场记录失败 year=%s", y)

    appearances.sort(key=lambda it: (it["started_at"], it["room_id"], it.get("battle_id") or ""), reverse=True)
    profile: dict[str, Any] | None = None
    if per_year_profiles:
        # 同一人的跨年/同年度未合并分片按非冲突原则归并为单一档案（即使按单年筛选不含桥接年也能完整汇总）
        acc: dict[str, Any] = {
            "uid": per_year_profiles[0]["uid"],
            "sec_uid": per_year_profiles[0]["sec_uid"],
            "latest_nickname": per_year_profiles[0]["latest_nickname"],
            "latest_display_name": per_year_profiles[0]["latest_display_name"],
            "pay_grade_level": per_year_profiles[0]["pay_grade_level"],
            "first_seen_at": float(per_year_profiles[0]["first_seen_at"]),
            "last_seen_at": float(per_year_profiles[0]["last_seen_at"]),
            "session_count": int(per_year_profiles[0]["session_count"]),
            "external_pk_count": int(per_year_profiles[0].get("external_pk_count") or 0),
            "alias_map": dict(per_year_profiles[0]["alias_map"]),
            "years": {int(per_year_profiles[0]["year"])},
        }
        for rec in per_year_profiles[1:]:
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
            "latest_display_name": acc["latest_display_name"],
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
        "available_years": years,
    }


def rebuild_index(store: Any, data_dir: Path, *, year: int | None = None) -> dict[str, Any]:
    """本机灾备按需重建：从库内已登记的已封口 visitors.jsonl 重建指定年份或全部年份观众索引。"""
    with _WRITE_LOCK:
        if year is not None:
            remove_book(year_db_path(data_dir, year))
        else:
            for y in available_years(data_dir):
                remove_book(year_db_path(data_dir, y))

    with store.read_snapshot() as db:
        rows = db.execute(
            """SELECT cs.target_id, cs.room_id, cs.anchor_uid, cs.directory, cs.started_at, cs.updated_at,
                      t.nickname AS target_nickname
               FROM companion_sessions cs
               LEFT JOIN targets t ON t.id = cs.target_id
               WHERE cs.directory IS NOT NULL
               ORDER BY cs.updated_at DESC, cs.rowid DESC"""
        ).fetchall()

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
        "years": available_years(data_dir),
    }
