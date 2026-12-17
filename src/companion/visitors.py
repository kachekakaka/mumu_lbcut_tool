"""本场游客身份与双名字。只接收已有观察，不跨场补资料。"""
from __future__ import annotations

import json
import re
import sqlite3
from pathlib import Path

from .parser import PLACEHOLDERS, _clean_id, _positive

VISITORS = "visitors.jsonl"
MILESTONES = "rank_thousand_milestones.jsonl"
LEVELS = ("fans_club_level", "pay_grade_level")
ALIAS = re.compile(r"神秘人(?:[一二三四五六七]阶|[0-9]+)")
MASK = re.compile(r"[*＊]{2,}")


def account(value, numeric=False):
    value = _clean_id(value)
    if not value or not value.strip("*＊"):
        return None
    if numeric and not (value.isascii() and value.isdecimal() and value.lstrip("0")):
        return None
    return value


def valid_name(user):
    name = user.get("display_name", user.get("nickname"))
    name = name.strip() if isinstance(name, str) else ""
    if (not name or not name.strip("*＊") or MASK.search(name) or ALIAS.fullmatch(name)
            or name in ("神秘人", "匿名用户")):
        return None
    if re.fullmatch("dou[0-9]+", name) and (
            user.get("id_placeholder") or user.get("hidden") or user.get("is_hidden") or
            user.get("mystery_man") == 2 or user.get("is_anonymous")
            or any(str(user.get(k)).strip() in PLACEHOLDERS for k in ("uid", "sec_uid"))):
        return None
    return name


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


def connect(path, *, readonly=False):
    if readonly:
        db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=.2)
    else:
        path.parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(path, timeout=.5)
    try:
        _configure(db, readonly)
    except BaseException:
        db.close()
        raise
    return db


def _configure(db, readonly):
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA cache_size=-1024" if readonly else "PRAGMA cache_size=-2048")
    if not readonly:
        db.execute("PRAGMA page_size=4096")
        db.execute("PRAGMA max_page_count=10240")
        db.execute("PRAGMA journal_mode=DELETE")
        db.executescript("""
        CREATE TABLE IF NOT EXISTS visitor(
         id INTEGER PRIMARY KEY, uid TEXT, sec_uid TEXT, webcast_uid TEXT,
         display_name TEXT, nickname TEXT, hidden INTEGER, mystery_man INTEGER,
         id_placeholder INTEGER, fans_club_level INTEGER, pay_grade_level INTEGER,
         observed INTEGER, named INTEGER, hidden_at INTEGER, mystery_at INTEGER, fan_at INTEGER, pay_at INTEGER,
         conflict INTEGER DEFAULT 0, wconflict INTEGER DEFAULT 0);
        CREATE INDEX IF NOT EXISTS by_uid ON visitor(uid) WHERE uid IS NOT NULL;
        CREATE INDEX IF NOT EXISTS by_sec ON visitor(substr(sec_uid,-12)) WHERE sec_uid IS NOT NULL;
        CREATE INDEX IF NOT EXISTS by_room ON visitor(substr(webcast_uid,-12)) WHERE webcast_uid IS NOT NULL;
        CREATE TABLE IF NOT EXISTS progress(id INTEGER PRIMARY KEY, state TEXT NOT NULL);
        """)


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
    result = {k: row[k] for k in ("uid", "sec_uid", "webcast_uid", "display_name", "nickname",
                                  "mystery_man", *LEVELS)}
    if result["nickname"] == "":
        result["nickname"] = result["display_name"]
    result["hidden"] = bool(row["hidden"]) if row["hidden"] is not None else None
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


_COLUMNS = ("uid", "sec_uid", "webcast_uid", "display_name", "nickname", "hidden", "mystery_man",
            "id_placeholder", *LEVELS, "observed", "named", "hidden_at", "mystery_at",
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
                          ("hidden_at", ("hidden",)), ("mystery_at", ("mystery_man",)),
                          ("fan_at", ("fans_club_level",)),
                          ("pay_at", ("pay_grade_level",))):
        if incoming.get(stamp) is not None and (dest.get(stamp) is None or incoming[stamp] >= dest[stamp]):
            for key in fields:
                if incoming.get(key) is not None:
                    dest[key] = incoming[key]
            dest[stamp] = incoming[stamp]
    for key in ("conflict", "wconflict"):
        dest[key] = int(bool(dest.get(key) or incoming.get(key)))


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
    fresh = dict(uid=uid, sec_uid=sec, webcast_uid=wuid, display_name=display, nickname=name,
                 hidden=user.get("hidden"), mystery_man=user.get("mystery_man"),
                 id_placeholder=bool(user.get("id_placeholder")) if display else None,
                 fans_club_level=fan, pay_grade_level=pay, observed=stamp if display else None,
                 named=stamp if name else None, hidden_at=stamp if user.get("hidden") is not None else None,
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
    values = tuple(fresh.get(k) for k in _COLUMNS)
    if not rows:
        db.execute(_INSERT, values)
    else:
        for row in rows[1:]:
            db.execute("DELETE FROM visitor WHERE id=?", (row["id"],))
        if values != tuple(rows[0][k] for k in _COLUMNS):
            db.execute(_UPDATE, (*values, rows[0]["id"]))
    return 1 - len(rows)


def restore(db, path):
    """只从本场已封口游客文件还原可丢弃索引，不读取互动原文。"""
    # 这是可丢弃的只读索引，异常中断后一律从封口文件重建。
    db.execute("PRAGMA cache_size=-1024")
    db.execute("PRAGMA synchronous=OFF")
    db.execute("PRAGMA journal_mode=OFF")
    with path.open("rb") as stream:
        while lines := stream.readlines(256 * 1024):
            with db:
                for line in lines:
                    row = json.loads(line)
                    if row.get("nickname") and row["nickname"] == row.get("display_name"):
                        row["nickname"] = ""
                    db.execute(_INSERT, tuple(row.get(k, 0 if k in ("conflict", "wconflict") else None)
                                              for k in _COLUMNS))
