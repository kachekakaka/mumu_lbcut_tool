"""伴随摘要的后台增量批次。消息写入和 WS 回执均不进入此模块。"""
from __future__ import annotations

from contextlib import contextmanager
import json
import logging
import os
import sqlite3
import threading
import tempfile
import time
from pathlib import Path
from uuid import uuid4

from .archive_writer import PK_EVENTS_FILE
from .message_log import parse_line
from .pk_parser import is_anonymous_uid
from .rank_history import (
    compact_rank_entry,
    decode_rank_ops,
    decode_rank_record,
    delta_needs_prev_for_visitors,
    hydrate_rank_entry,
    is_delta_record,
    op_touches_visitor_fields,
)
from .visitors import MILESTONES, VISITORS, account, as_profile, book_path, connect, observe

WRITE_BATCH = threading.Lock()
logger = logging.getLogger(__name__)
LOCK_DELAYS = (5, 15, 60)
BATCH_BYTES = 2 * 1024 * 1024
BATCH_ROWS = 2048
SOURCES = (
    "messages.jsonl",
    "rank_thousand_history.jsonl",
    "rank_34_history.jsonl",
    "rank_30_history.jsonl",
    "like_visitors.jsonl",
    PK_EVENTS_FILE,
)
LATEST = (
    "rank_thousand_latest.json",
    "rank_34_latest.json",
    "rank_30_latest.json",
)
_LATEST_TO_HISTORY = {
    LATEST[0]: SOURCES[1],
    LATEST[1]: SOURCES[2],
    LATEST[2]: SOURCES[3],
}
_LINE_SOURCES = frozenset(("messages.jsonl", "like_visitors.jsonl", PK_EVENTS_FILE))
_RANK_SOURCE_BY_FILE = {
    "rank_thousand_history.jsonl": "thousand",
    "rank_thousand_latest.json": "thousand",
    "rank_34_history.jsonl": "audience34",
    "rank_34_latest.json": "audience34",
    "rank_30_history.jsonl": "audience30",
    "rank_30_latest.json": "audience30",
}
MAX_ALLOWED_INVALID_ROWS = 5


def _replay_rank_prev_compact(stream, kf_offset: int, target_offset: int, *, source: str) -> list[dict]:
    """从最近关键帧重放到 target_offset 之前，还原紧邻上一版紧凑榜单条目。"""
    saved_pos = stream.tell()
    try:
        stream.seek(kf_offset)
        prev_compact: list[dict] | None = None
        while stream.tell() < target_offset:
            raw_line = stream.readline(min(target_offset - stream.tell(), 8 * 1024 * 1024 + 1))
            if not raw_line or not raw_line.endswith(b"\n"):
                raise ValueError("榜单增量重放前驱行不完整")
            rec = json.loads(raw_line)
            if not isinstance(rec, dict):
                raise ValueError("榜单增量重放前驱内容无效")
            prev_compact, _ = decode_rank_record(rec, prev_compact, source=source)
        if prev_compact is None:
            raise ValueError("榜单增量缺少前驱基准")
        return prev_compact
    finally:
        stream.seek(saved_pos)
MAX_ALLOWED_INVALID_RATIO = 0.001


class VisitorWorkbook:
    """单场活跃伴随共用的游客工作库连接句柄（T87）：复用连接与初始化状态，仍按批提交释放全局写锁。"""

    def __init__(self, data_dir: Path, token: str):
        self.path = book_path(data_dir, token)
        self._lock = threading.RLock()
        self._conn: sqlite3.Connection | None = None

    @contextmanager
    def borrow(self):
        """在持锁期间独占复用连接，杜绝并发 close() 在 sqlite3 C 层触发访问冲突。"""
        with self._lock:
            if self._conn is None:
                self._conn = connect(self.path, check_same_thread=False)
            yield self._conn

    def close(self) -> None:
        with self._lock:
            conn = self._conn
            self._conn = None
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    def __enter__(self) -> "VisitorWorkbook":
        return self

    def __exit__(self, *args) -> None:
        self.close()


def invalid_rows_allowed(invalid_rows: int, valid_rows: int) -> bool:
    """偶发断电残缺或极少量损坏行允许带告警封口；超标仍拦下核对。"""
    if invalid_rows <= 0 or invalid_rows <= MAX_ALLOWED_INVALID_ROWS:
        return True
    total = valid_rows + invalid_rows
    return total > 0 and (invalid_rows / total) < MAX_ALLOWED_INVALID_RATIO


def lock_conflict(exc):
    code = getattr(exc, "sqlite_errorcode", 0) or 0
    return isinstance(exc, sqlite3.Error) and code & 255 in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


@contextmanager
def _batch(stage):
    """区分跨房间排队和操作耗时，异常离开写锁后才记录。"""
    start = time.monotonic()
    with WRITE_BATCH:
        acquired = time.monotonic()
        def mark(name):
            nonlocal stage, since
            stage, since = name, time.monotonic()
        since = acquired
        try:
            yield mark
        except sqlite3.Error as exc:
            exc.visitor_stage = stage
            exc.visitor_wait_ms = round((acquired - start) * 1000)
            exc.visitor_elapsed_ms = round((time.monotonic() - since) * 1000)
            raise
    elapsed = time.monotonic() - acquired
    if elapsed >= 1 or acquired - start >= 1:
        logger.info("游客工作库慢批次 stage=%s 排队=%.0fms 执行=%.0fms", stage, (acquired-start)*1000, elapsed*1000)


def log_sqlite(exc, attempts):
    if isinstance(exc, sqlite3.Error):
        code = getattr(exc, "sqlite_errorcode", None)
        logger.warning("游客工作库 stage=%s 主码=%s 名称=%s 排队=%sms 执行=%sms 连续争锁=%d",
                       getattr(exc, "visitor_stage", "unknown"), code & 255 if code is not None else None,
                       getattr(exc, "sqlite_errorname", None), getattr(exc, "visitor_wait_ms", None),
                       getattr(exc, "visitor_elapsed_ms", None), attempts)


def stamp(path):
    try:
        stat = path.stat()
    except FileNotFoundError:
        return [0, 0, 0]
    if path.resolve() != path or not path.is_file():
        raise ValueError("伴随源文件路径不符")
    return [stat.st_ino, stat.st_size, stat.st_mtime_ns]


def _line(item):
    return (json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n").encode()


def _milestone(record, user):
    fields = ("uid", "sec_uid", "webcast_uid", "nickname", "hidden", "mystery_man", "id_placeholder",
              "desensitized_nickname", "fans_club_level", "pay_grade_level")
    return _line(dict(message_id=record.get("message_id"), received_at=record["received_at"],
                      milestone_no=record["detail"]["milestone_no"],
                      **{k: user[k] for k in fields if k in user}))


def _side_path(root, state):
    name = state.get("rebuild")
    if not name:
        return root / MILESTONES
    if len(name) != 32 or not all(c in "0123456789abcdef" for c in name):
        raise ValueError("补录代次无效")
    return root / (".milestones-" + name + ".tmp")


def _advance(db, root, state, anchor, room, final, current):
    """每次事务一个批次。只发布已提交前缀，崩溃恢复时原始输入始终只读。"""
    if state and state.get("owner") != [anchor, room]:
        raise ValueError("游客工作库归属不符")
    files = state.setdefault("sources", {})
    extra = _side_path(root, state)
    side = stamp(extra)
    prior = state.get("side", [0, 0, 0])
    # 上次已替换成功但尚未提交发布结果。
    if state.get("rebuild") and not side[0] and prior[0] and stamp(root / MILESTONES) == prior:
        state.pop("rebuild")
        extra = root / MILESTONES
        side = prior
    replaced = any(files[name][0] and (files[name][0] != current[name][0]
                   or files[name][1] > current[name][1]
                   or (files[name][1] == current[name][1] and files[name] != current[name]))
                   for name in SOURCES if name in files)
    if (replaced or side[1] < prior[1] or side[0] != prior[0]
            or (side[1] == prior[1] and side != prior)):
        # 续播、合并目录或来源被换代时，从本场原档分批派生到新文件。
        # 旧代已提交前缀保持可读，绝不截短旧代或身份不明的文件。
        db.execute("DELETE FROM visitor")
        state.clear()
        files = state.setdefault("sources", {})
        if side[0] or (root / MILESTONES).exists():
            state["rebuild"] = uuid4().hex
            state["old_side"] = stamp(root / MILESTONES)
        extra = _side_path(root, state)
        side = prior = [0, 0, 0]
    if side[1] > prior[1]:
        if not prior[0] or side[0] != prior[0]:
            raise ValueError("无法核实副档写入代次")
        with extra.open("r+b") as stream:
            if os.fstat(stream.fileno()).st_ino != prior[0]:
                raise ValueError("副档已替换")
            stream.truncate(prior[1])
        side = stamp(extra)
    state["owner"] = [anchor, room]
    state["side"] = side
    state.setdefault("visitor_count", 0)
    additions = bytearray()
    pending_obs: list[tuple[dict, float]] = []
    last_obs_by_key: dict[tuple, tuple[int, tuple]] = {}
    rank_prev_compact: dict[str, list[dict]] = {}

    _OBS_SIG_KEYS = (
        "uid", "sec_uid", "webcast_uid", "nickname", "display_name",
        "hidden", "mystery_man", "id_placeholder", "rank_hidden",
        "is_anonymous", "placeholder_privacy", "fans_club_level", "pay_grade_level",
    )

    def _queue_obs(user_obj: dict, obs_at: float) -> None:
        sig = tuple(
            v if isinstance(v, (str, int, float, bool, type(None))) else repr(v)
            for v in (user_obj.get(k) for k in _OBS_SIG_KEYS)
        )
        pkey = (sig[0], sig[1], sig[2])
        if pkey == (None, None, None):
            pkey = sig
        prev = last_obs_by_key.get(pkey)
        if prev is not None and prev[1] == sig and obs_at >= pending_obs[prev[0]][1]:
            pending_obs[prev[0]] = (user_obj, obs_at)
            return
        idx = len(pending_obs)
        pending_obs.append((user_obj, obs_at))
        last_obs_by_key[pkey] = (idx, sig)

    def _flush_obs() -> None:
        if not pending_obs:
            return
        for obs_user, obs_at in pending_obs:
            state["visitor_count"] += observe(db, obs_user, obs_at, anchor)
        pending_obs.clear()
        last_obs_by_key.clear()

    for name in (*SOURCES, *LATEST):
        actual = current[name]
        old = files.get(name, [0, 0, 0])
        if old == actual:
            continue
        state.pop("published", None)
        if not actual[1]:
            files[name] = actual
            continue
        latest = name in LATEST
        if latest:
            # T87：对应榜单历史文件非空时，历史已覆盖全部变化版本，无需重复解析 latest.json。
            hist_name = _LATEST_TO_HISTORY.get(name)
            if hist_name and current.get(hist_name, [0, 0, 0])[1] > 0:
                files[name] = actual
                continue
        offset = 0 if latest else old[1]
        is_line_source = name in _LINE_SOURCES
        with (root / name).open("rb") as stream:
            stream.seek(offset)
            for _ in range(BATCH_ROWS if is_line_source else 1):
                start = stream.tell()
                if start >= actual[1]:
                    break
                limit = BATCH_BYTES if is_line_source else 8 * 1024 * 1024
                size = min(actual[1] - start, limit + 1)
                line = stream.read(size) if latest else stream.readline(size)
                if len(line) > limit:
                    raise ValueError("伴随单行过大，尚未封口")
                if not line.endswith(b"\n"):
                    if final:
                        if is_line_source:
                            # 异常断电留下的半截尾行按 1 条无效行纳入阈值，不无条件阻断封口。
                            state["invalid_rows"] = state.get("invalid_rows", 0) + 1
                            break
                        raise ValueError("伴随源文件尾行不完整")
                    stream.seek(start)
                    break
                if start > offset and stream.tell() - offset > BATCH_BYTES:
                    stream.seek(start)
                    break
                if name == "messages.jsonl":
                    record = parse_line(line)
                    if not record or record.get("room_id") not in (None, room):
                        state["invalid_rows"] = state.get("invalid_rows", 0) + 1
                        continue
                    state["valid_rows"] = state.get("valid_rows", 0) + 1
                    user = record.get("sender")
                    if isinstance(user, dict):
                        if record["event_type"] == "thousand_milestone":
                            additions.extend(_milestone(record, user))
                            state["milestone_count"] = state.get("milestone_count", 0) + 1
                        _queue_obs(user, record["received_at"])
                elif name == "like_visitors.jsonl":
                    try:
                        record = json.loads(line)
                    except (ValueError, UnicodeError):
                        record = None
                    user = record.get("user") if isinstance(record, dict) else None
                    at = record.get("observed_at") if isinstance(record, dict) else None
                    if not isinstance(user, dict) or type(at) not in (int, float):
                        state["invalid_rows"] = state.get("invalid_rows", 0) + 1
                        continue
                    state["valid_rows"] = state.get("valid_rows", 0) + 1
                    _queue_obs(user, at)
                elif name == PK_EVENTS_FILE:
                    # T144：高频纯 scores 行不含任何贡献者名单，轻量字节预检直接跳过避免无谓 json.loads()。
                    if (
                        line.startswith(b"{")
                        and line.endswith(b"}\n")
                        and b'"pk":' in line
                        and b'"received_at":' in line
                        and (b'"kind":"scores"' in line or b'"kind": "scores"' in line)
                        and (b'"contributors":[]' in line or b'"contributors": []' in line)
                    ):
                        state["valid_rows"] = state.get("valid_rows", 0) + 1
                        continue
                    try:
                        record = json.loads(line)
                    except (ValueError, UnicodeError):
                        record = None
                    pk = record.get("pk") if isinstance(record, dict) else None
                    at = record.get("received_at") if isinstance(record, dict) else None
                    if not isinstance(pk, dict) or type(at) not in (int, float):
                        state["invalid_rows"] = state.get("invalid_rows", 0) + 1
                        continue
                    state["valid_rows"] = state.get("valid_rows", 0) + 1
                    anchor_str = str(anchor).strip() if anchor else ""
                    if not anchor_str:
                        continue
                    for group in pk.get("contributors") or ():
                        if not isinstance(group, dict):
                            continue
                        if str(group.get("anchor_id") or "").strip() != anchor_str:
                            # 严格只收录本房主播侧 PK 贡献者；外房侧绝不污染本场 visitors.jsonl
                            continue
                        for raw_user in group.get("users") or ():
                            if not isinstance(raw_user, dict):
                                continue
                            clean_sec = account(raw_user.get("sec_uid"))
                            if raw_user.get("is_anonymous") or (is_anonymous_uid(raw_user.get("uid")) and not clean_sec):
                                continue
                            fc_anchor = raw_user.get("fans_club_anchor_id")
                            fc_level = (
                                raw_user.get("fans_club_level")
                                if (fc_anchor is None or str(fc_anchor).strip() == anchor_str)
                                else None
                            )
                            obs_user = {
                                "uid": raw_user.get("uid"),
                                "sec_uid": raw_user.get("sec_uid"),
                                "webcast_uid": raw_user.get("webcast_uid"),
                                "nickname": raw_user.get("nickname"),
                                "display_name": raw_user.get("nickname"),
                                "pay_grade_level": raw_user.get("pay_grade_level"),
                                "fans_club_level": fc_level,
                                "hidden": raw_user.get("hidden"),
                                "mystery_man": raw_user.get("mystery_man"),
                                "is_anonymous": raw_user.get("is_anonymous"),
                            }
                            _queue_obs(obs_user, at)
                else:
                    rank = json.loads(line)
                    if not isinstance(rank, dict):
                        raise ValueError("榜单内容无效")
                    at = rank.get("last_checked_at" if latest else "observed_at")
                    rank_source = _RANK_SOURCE_BY_FILE.get(name, "audience34")
                    if is_delta_record(rank):
                        ops = rank.get("ops")
                        if type(at) not in (int, float) or not isinstance(ops, list) or len(ops) > 2000:
                            raise ValueError("榜单增量行数超限")
                        if delta_needs_prev_for_visitors(ops):
                            prev_compact = rank_prev_compact.get(name)
                            if prev_compact is None:
                                kf_offset = (state.get("rank_kf") or {}).get(name)
                                if type(kf_offset) is not int or kf_offset < 0 or kf_offset >= start:
                                    raise ValueError("榜单增量缺少关键帧偏移")
                                prev_compact = _replay_rank_prev_compact(stream, kf_offset, start, source=rank_source)
                            curr_compact = decode_rank_ops(ops, prev_compact)
                            rank_prev_compact[name] = curr_compact
                            entries = [
                                hydrate_rank_entry(curr_compact[i], source=rank_source)
                                for i, op in enumerate(ops)
                                if op_touches_visitor_fields(op)
                            ]
                        else:
                            # 仅 rank/分值微调的增量行：只观察新增人员字典，彻底跳过 95%+ 重复老面孔。
                            rank_prev_compact.pop(name, None)
                            entries = [
                                hydrate_rank_entry(op, source=rank_source)
                                for op in ops
                                if isinstance(op, dict)
                            ]
                    else:
                        raw_entries = rank.get("entries")
                        if type(at) not in (int, float) or not isinstance(raw_entries, list) or len(raw_entries) > 2000:
                            raise ValueError("榜单行数超限")
                        if not latest:
                            state.setdefault("rank_kf", {})[name] = start
                            rank_prev_compact[name] = [
                                compact_rank_entry(e) for e in raw_entries if isinstance(e, dict)
                            ]
                        entries = [
                            hydrate_rank_entry(e, source=rank_source)
                            if isinstance(e, dict)
                            else e
                            for e in raw_entries
                        ]
                    cursor = state.get("rank", {})
                    index = cursor.get("index", 0) if cursor.get("source") == [name, start, actual[0]] else 0
                    used = 0
                    for entry in entries[index:index + BATCH_ROWS]:
                        size = len(_line(entry))
                        if used + size > BATCH_BYTES:
                            if not used:
                                raise ValueError("榜单单行超限")
                            break
                        used += size
                        if not isinstance(entry, dict):
                            raise ValueError("榜单条目无效")
                        _queue_obs(entry, at)
                        index += 1
                    if index < len(entries):
                        state["rank"] = dict(source=[name, start, actual[0]], index=index)
                        stream.seek(start)
                    else:
                        state.pop("rank", None)
            _flush_obs()
            files[name] = [actual[0], stream.tell(), actual[2]]
        if additions:
            with extra.open("ab") as output:
                output.write(additions)
                output.flush()
                os.fsync(output.fileno())
            state["side"] = stamp(extra)
        return any(files.get(n, [0, 0, 0]) != v for n, v in current.items()) and (files[name][1] > offset or "rank" in state)
    return False


def _export(db, directory, state, current, before_publish, mark):
    dest = directory / VISITORS
    if state.get("published") and stamp(dest) == state["published"]:
        return
    fd, name = tempfile.mkstemp(dir=directory, prefix=".visitors-", suffix=".tmp")
    tmp = Path(name)
    try:
        with os.fdopen(fd, "wb") as out:
            exported = 0
            for row in db.execute("SELECT * FROM visitor ORDER BY id"):
                out.write(_line({"version": 1, **as_profile(row)}))
                exported += 1
            if exported != state["visitor_count"]:
                raise ValueError("游客导出条数不符")
            out.flush()
            os.fsync(out.fileno())
        if (not current() or stamp(directory / MILESTONES) != state["side"]
                or any(stamp(directory / n) != state["sources"].get(n, [0, 0, 0]) for n in (*SOURCES, *LATEST))):
            raise ValueError("游客封口期间源文件或归属改变")
        state["published"] = stamp(tmp)
        with db:
            _save(db, state)
            mark("export_commit")
        mark("publish")
        if not current():
            raise ValueError("游客写入代次已变化")
        if before_publish:
            before_publish()
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)


def _save(db, state):
    db.execute("INSERT OR REPLACE INTO progress VALUES(1,?)", (json.dumps(state),))


@contextmanager
def _noop_db(db):
    yield db


def advance(directory, data_dir, token, anchor, room, *, final=False, current=lambda: True, single=False,
            before_publish=None, workbook: VisitorWorkbook | None = None):
    """每批释放写权。直播时可复用工作库连接并主动让位，封口只处理已确认归属的本场文件。"""
    path = book_path(data_dir, token)
    reusable = workbook is not None and workbook.path == path
    owned_db = None
    if not reusable:
        with _batch("connect"):
            owned_db = connect(path)
    try:
        while True:
            with _batch("transaction") as mark:
                with (workbook.borrow() if reusable else _noop_db(owned_db)) as db:
                    if not current():
                        raise ValueError("写者已切换")
                    raw = db.execute("SELECT state FROM progress WHERE id=1").fetchone()
                    state = json.loads(raw[0]) if raw else {}
                    sources = {name: stamp(directory / name) for name in (*SOURCES, *LATEST)}
                    with db:
                        again = _advance(db, directory, state, anchor, room, final, sources)
                        if not current():
                            raise ValueError("写者已切换")
                        if not raw or json.dumps(state) != raw[0]:
                            _save(db, state)
                        mark("commit")
                    if again and (not single or final):
                        continue
                    if not again and state.get("rebuild"):
                        tmp = _side_path(directory, state)
                        dest = directory / MILESTONES
                        if not current() or stamp(dest) != state["old_side"]:
                            raise ValueError("副档已换代")
                        if not tmp.exists():
                            tmp.touch(exist_ok=False)
                        if before_publish:
                            before_publish()
                        os.replace(tmp, dest)
                        state.pop("rebuild")
                        state.pop("old_side")
                        state["side"] = stamp(dest)
                        mark("milestone")
                        with db:
                            _save(db, state)
                            mark("milestone_commit")
                    count = state["visitor_count"]
                    invalid = int(state.get("invalid_rows") or 0)
                    valid = int(state.get("valid_rows") or 0)
                    allowed_invalid = invalid_rows_allowed(invalid, valid)
                    if final:
                        if not allowed_invalid:
                            raise ValueError(f"伴随数据无效行过多（跳过 {invalid} 行），请核对原档")
                        mark("export")
                        _export(db, directory, state, current, before_publish, mark)
                    side = [0, 0, 0] if state.get("rebuild") else state["side"]
                    return dict(visitor_generation=token, visitors_sealed=final, visitor_count=count,
                                visitor_pending=bool(again), visitor_incomplete=bool((not allowed_invalid) or
                                    (not again and any(state["sources"].get(n, [0, 0, 0]) != v for n, v in sources.items()))),
                                visitor_sources=state["sources"],
                                invalid_rows=invalid,
                                milestone_count=state.get("milestone_count", 0) if side[1] else 0,
                                milestone_length=side[1], milestone_stamp=side, visitor_stamp=state.get("published"))
    except BaseException:
        if reusable:
            workbook.close()
        elif owned_db is not None:
            owned_db.close()
        raise
    finally:
        if final and reusable:
            workbook.close()
        elif not reusable and owned_db is not None:
            owned_db.close()
