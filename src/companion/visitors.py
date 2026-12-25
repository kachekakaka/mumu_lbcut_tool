"""本场游客身份与双名字。只接收已有观察，不跨场补资料。"""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

from .parser import _clean_id, _positive, valid_name
from .readonly_pool import SHARED_READONLY_POOL

VISITORS = "visitors.jsonl"
MILESTONES = "rank_thousand_milestones.jsonl"
LEVELS = ("fans_club_level", "pay_grade_level")


def account(value, numeric=False):
    value = _clean_id(value)
    if not value or not value.strip("*＊"):
        return None
    if numeric and not (value.isascii() and value.isdecimal() and value.lstrip("0")):
        return None
    return value


def public_user(raw, profile=None):
    if not isinstance(raw, dict):
        return None
    item = dict(raw)
    display = item.get("display_name", item.get("nickname"))
    item["display_name"] = display
    item["nickname"] = (profile or {}).get("nickname") or valid_name(item)
    if profile:
        for key in LEVELS:
            if profile.get(key):
                item[key] = profile[key]
    return item


def book_path(data_dir, token):
    if not isinstance(token, str) or not re.fullmatch("[0-9a-f]{32}", token):
        raise ValueError("游客档案版本无效")
    return Path(data_dir) / "companion_visitors" / (token + ".sqlite3")


def remove_book(path: Path) -> None:
    """删除可重建的游客库及其 WAL/SHM 伴随文件，删前先驱逐只读连接池中的句柄（T149）。"""
    p = Path(path)
    SHARED_READONLY_POOL.evict_path(p)
    p.unlink(missing_ok=True)
    for suffix in ("-wal", "-shm"):
        try:
            p.with_name(p.name + suffix).unlink(missing_ok=True)
        except OSError:
            pass


def connect(path, *, readonly=False, check_same_thread=True):
    if readonly:
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=.2, check_same_thread=check_same_thread)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=.5, check_same_thread=check_same_thread)
    try:
        _configure(db, readonly)
    except BaseException:
        db.close()
        raise
    return db


def _configure(db, readonly):
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA cache_size=-2048" if readonly else "PRAGMA cache_size=-8192")
    db.execute("PRAGMA busy_timeout=1000" if readonly else "PRAGMA busy_timeout=5000")
    if not readonly:
        db.execute("PRAGMA page_size=4096")
        db.execute("PRAGMA max_page_count=65536")
        db.execute("PRAGMA journal_mode=WAL")
        # T144：直播期临时游客工作库定位为可重建缓冲（权威原档 visitors.jsonl 封口仍严格 fsync），
        # 放宽同步与 WAL 自动检查点以消除机械盘高频慢提交毛刺。
        db.execute("PRAGMA synchronous=OFF")
        db.execute("PRAGMA wal_autocheckpoint=4000")
        db.executescript("""
        CREATE TABLE IF NOT EXISTS visitor(
         id INTEGER PRIMARY KEY, uid TEXT, sec_uid TEXT, webcast_uid TEXT,
         display_name TEXT, nickname TEXT, hidden INTEGER, mystery_man INTEGER,
         id_placeholder INTEGER, rank_hidden INTEGER, is_anonymous INTEGER, placeholder_privacy INTEGER,
         fans_club_level INTEGER, pay_grade_level INTEGER,
         observed INTEGER, named INTEGER, hidden_at INTEGER, mystery_at INTEGER, fan_at INTEGER, pay_at INTEGER,
         conflict INTEGER DEFAULT 0, wconflict INTEGER DEFAULT 0);
        CREATE INDEX IF NOT EXISTS by_uid ON visitor(uid) WHERE uid IS NOT NULL;
        CREATE INDEX IF NOT EXISTS by_sec ON visitor(substr(sec_uid,-12)) WHERE sec_uid IS NOT NULL;
        CREATE INDEX IF NOT EXISTS by_room ON visitor(substr(webcast_uid,-12)) WHERE webcast_uid IS NOT NULL;
        CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, state TEXT NOT NULL);
        """)
        existing_cols = {r["name"] for r in db.execute("PRAGMA table_info(visitor)")}
        for col in ("rank_hidden", "is_anonymous", "placeholder_privacy"):
            if col not in existing_cols:
                db.execute(f"ALTER TABLE visitor ADD COLUMN {col} INTEGER")


def _matches(db, uid, sec, wuid=None):
    rows = {}
    if uid:
        for row in db.execute("SELECT * FROM visitor WHERE uid=? LIMIT 2", (uid,)):
            rows[row["id"]] = row
    for field, key in (("sec_uid", sec), ("webcast_uid", wuid)):
        if key:
            # 一元 + 阻止 SQLite 把完整值常量传播到 substr，避免把索引点查退化为全扫。
            for row in db.execute(f"""SELECT * FROM visitor WHERE {field} IS NOT NULL
                    AND substr({field},-12)=? AND +{field}=? LIMIT 2""", (key[-12:], key)):
                rows[row["id"]] = row
    return list(rows.values())


def as_profile(row):
    cols = set(row.keys()) if hasattr(row, "keys") else set(row)
    result = {k: row[k] for k in ("uid", "sec_uid", "webcast_uid", "display_name", "nickname",
                                  "mystery_man", *LEVELS)}
    if result["nickname"] == "":
        result["nickname"] = result["display_name"]
    result["hidden"] = bool(row["hidden"]) if row["hidden"] is not None else None
    if "rank_hidden" in cols and row["rank_hidden"] is not None:
        result["rank_hidden"] = bool(row["rank_hidden"])
    if "is_anonymous" in cols and row["is_anonymous"] is not None:
        result["is_anonymous"] = bool(row["is_anonymous"])
    if "placeholder_privacy" in cols and row["placeholder_privacy"]:
        result["placeholder_privacy"] = True
    for key in ("id_placeholder", "conflict", "wconflict"):
        if row[key]:
            result[key] = True
    return result


def profile_for(db, user):
    uid, sec = account(user.get("uid"), True), account(user.get("sec_uid"))
    wuid = account(user.get("webcast_uid"))
    rows = _matches(db, uid, sec)
    if not rows and wuid:
        rows = _matches(db, None, None, wuid)
        if any(r["wconflict"] for r in rows):
            return {"wconflict": True}
    if len(rows) != 1:
        return {"conflict": True} if rows else None
    row = rows[0]
    if row["conflict"] or (uid and row["uid"] not in (None, uid)) or (sec and row["sec_uid"] not in (None, sec)):
        return {"conflict": True}
    return as_profile(row)


_BATCH_KEYS = 200


def profiles_for_batch(db, users):
    """按去重后的账号键分批 IN 查询，语义与逐条 profile_for 完全等价。"""
    if not users:
        return []
    parsed = []
    unique_keys = []
    seen_keys = set()
    uids = set()
    secs = set()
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
        for row in db.execute(f"SELECT * FROM visitor WHERE uid IN ({marks})", chunk):
            by_uid.setdefault(row["uid"], []).append(row)

    by_sec: dict[str, list[sqlite3.Row]] = {}
    sec_suffixes = list({s[-12:] for s in secs})
    for start in range(0, len(sec_suffixes), _BATCH_KEYS):
        chunk = sec_suffixes[start : start + _BATCH_KEYS]
        marks = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"SELECT * FROM visitor WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN ({marks})",
            chunk,
        ):
            sec_val = row["sec_uid"]
            if sec_val in secs:
                by_sec.setdefault(sec_val, []).append(row)

    primary_matches: dict[tuple[str | None, str | None, str | None], list[sqlite3.Row]] = {}
    needed_wuids = set()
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
            f"SELECT * FROM visitor WHERE webcast_uid IS NOT NULL AND substr(webcast_uid,-12) IN ({marks})",
            chunk,
        ):
            w_val = row["webcast_uid"]
            if w_val in needed_wuids:
                by_wuid.setdefault(w_val, []).append(row)

    resolved: dict[tuple[str | None, str | None, str | None], dict | None] = {}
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


_COLUMNS = ("uid", "sec_uid", "webcast_uid", "display_name", "nickname", "hidden", "mystery_man",
            "id_placeholder", "rank_hidden", "is_anonymous", "placeholder_privacy",
            *LEVELS, "observed", "named", "hidden_at", "mystery_at",
            "fan_at", "pay_at", "conflict", "wconflict")
_FIELDS = f"INSERT INTO visitor({','.join(_COLUMNS)})"
_VALUES = ",".join("?" for _ in _COLUMNS)
_INSERT = f"{_FIELDS} VALUES({_VALUES})"
_UPDATE = "UPDATE visitor SET " + ",".join(k + "=?" for k in _COLUMNS) + " WHERE id=?"


# 常见新访客一次索引探测并插入，命中旧记录时才展开逐字段合并。
_INSERT_NEW = f"""{_FIELDS} SELECT {_VALUES}
 WHERE NOT EXISTS(SELECT 1 FROM visitor WHERE uid=?)
 AND NOT EXISTS(SELECT 1 FROM visitor WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=?)
 AND NOT EXISTS(SELECT 1 FROM visitor WHERE webcast_uid IS NOT NULL AND substr(webcast_uid,-12)=? AND +webcast_uid=?)"""


def _merge(dest, incoming):
    # 时间相同按输入顺序处理。对空值不作清除，等级、名字分别有自己的观察时间。
    for key in ("uid", "sec_uid", "webcast_uid"):
        if not dest.get(key):
            dest[key] = incoming.get(key)
    for stamp, fields in (("observed", ("display_name", "id_placeholder")), ("named", ("nickname",)),
                          ("hidden_at", ("hidden", "is_anonymous")), ("mystery_at", ("mystery_man",)),
                          ("fan_at", ("fans_club_level",)),
                          ("pay_at", ("pay_grade_level",))):
        if incoming.get(stamp) is not None and (dest.get(stamp) is None or incoming[stamp] >= dest[stamp]):
            for key in fields:
                if incoming.get(key) is not None:
                    dest[key] = incoming[key]
            dest[stamp] = incoming[stamp]
    if incoming.get("rank_hidden"):
        dest["rank_hidden"] = 1
    elif dest.get("rank_hidden") is None and incoming.get("rank_hidden") is not None:
        dest["rank_hidden"] = int(bool(incoming["rank_hidden"]))
    if incoming.get("placeholder_privacy"):
        dest["placeholder_privacy"] = 1
    for key in ("conflict", "wconflict"):
        dest[key] = int(bool(dest.get(key) or incoming.get(key)))


def _opt_int_bool(value):
    return None if value is None else int(bool(value))


def observe(db, user, at, anchor_uid):
    """返回本次新增的游客数。双键合并会减少一人，增量计数避免反复扫描工作库。"""
    uid, sec = account(user.get("uid"), True), account(user.get("sec_uid"))
    if not (uid or sec) or (uid and uid == str(anchor_uid)):
        return 0
    wuid = account(user.get("webcast_uid"))
    name = valid_name(user)
    display = user.get("display_name", user.get("nickname"))
    display = display if isinstance(display, str) and display.strip() else None
    stamp = int(at * 1_000_000)
    fan, pay = (_positive(user.get(k)) for k in LEVELS)
    raw_hidden = user.get("hidden")
    raw_anon = user.get("is_anonymous")
    raw_rank_hidden = user.get("rank_hidden")
    fresh = dict(uid=uid, sec_uid=sec, webcast_uid=wuid, display_name=display, nickname=name,
                 hidden=_opt_int_bool(raw_hidden), mystery_man=user.get("mystery_man"),
                 id_placeholder=int(bool(user.get("id_placeholder"))) if display else None,
                 rank_hidden=_opt_int_bool(raw_rank_hidden),
                 is_anonymous=_opt_int_bool(raw_anon),
                 placeholder_privacy=1 if user.get("placeholder_privacy") is True else None,
                 fans_club_level=fan, pay_grade_level=pay, observed=stamp if display else None,
                 named=stamp if name else None,
                 hidden_at=stamp if (raw_hidden is not None or raw_anon is not None) else None,
                 mystery_at=stamp if user.get("mystery_man") is not None else None,
                 fan_at=stamp if fan else None, pay_at=stamp if pay else None, conflict=0, wconflict=0)
    values = tuple("" if k == "nickname" and name and name == display else fresh[k] for k in _COLUMNS)
    if db.execute(_INSERT_NEW, (*values, uid, sec and sec[-12:], sec, wuid and wuid[-12:], wuid)).rowcount:
        return 1
    rows = _matches(db, uid, sec)
    if any(row["conflict"] or (uid and row["uid"] not in (None, uid))
           or (sec and row["sec_uid"] not in (None, sec)) for row in rows):
        db.executemany("UPDATE visitor SET conflict=1 WHERE id=? AND conflict=0", [(r["id"],) for r in rows])
        return 0
    if wuid:
        for other in _matches(db, None, None, wuid):
            if not any(r["id"] == other["id"] for r in rows):
                fresh["wconflict"] = 1
                db.execute("UPDATE visitor SET wconflict=1 WHERE id=? AND wconflict=0", (other["id"],))
        if any(r["webcast_uid"] not in (None, wuid) for r in rows):
            fresh["wconflict"] = 1
    if rows:
        combined = {}
        for row in rows:
            _merge(combined, dict(row) | as_profile(row))
        _merge(combined, fresh)
        fresh = combined
    if fresh.get("nickname") and fresh["nickname"] == fresh.get("display_name"):
        fresh["nickname"] = ""  # 空串表示同值，NULL 表示尚无有效名。
    for bkey in ("hidden", "id_placeholder", "rank_hidden", "is_anonymous", "placeholder_privacy"):
        if fresh.get(bkey) is not None:
            fresh[bkey] = int(bool(fresh[bkey]))
    values = tuple(fresh.get(k) for k in _COLUMNS)
    if not rows:
        db.execute(_INSERT, values)
    else:
        for row in rows[1:]:
            db.execute("DELETE FROM visitor WHERE id=?", (row["id"],))
        if values != tuple(rows[0][k] for k in _COLUMNS):
            db.execute(_UPDATE, (*values, rows[0]["id"]))
    return 1 - len(rows)
