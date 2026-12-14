"""场次伴随数据只读读模型：按 (target_id, room_id) 归口解析磁盘档案并做无哈希轻量缓存。"""

from __future__ import annotations

from collections import Counter, OrderedDict
from dataclasses import dataclass, field
import json
from pathlib import Path
import threading
import time
from typing import Any

from src.orchestrator import recording_archive, playback
from src.orchestrator.reasons import reason_object
from src.orchestrator.storage import ControlError

from .archive_writer import (
    AUDIENCE34_HISTORY_FILE,
    AUDIENCE34_LATEST_FILE,
    COMPANION_SUBDIR,
    MESSAGES_FILE,
    META_FILE,
    THOUSAND_HISTORY_FILE,
    THOUSAND_LATEST_FILE,
)

from .message_log import ALL_EVENT_TYPES, count_messages, parse_line
from .parser import _clean_id

LIVE_STATES = frozenset({"connecting", "collecting", "reconnecting", "rate_limited", "credential_invalid"})
MAX_DENSE_BUCKETS = 2000

_COMPANION_ROOM_SELECT = """SELECT cs.*,
       t.nickname, t.raw AS target_raw, t.canonical AS target_canonical,
       t.anchor_uid AS target_anchor_uid, t.enabled AS target_enabled,
       t.trusted_status AS target_trusted_status, t.room_id AS target_room_id, t.session_key AS target_session
FROM companion_sessions cs
LEFT JOIN targets t ON t.id = cs.target_id"""


def _file_stamp(directory):
    stamps = []
    for name in (META_FILE, MESSAGES_FILE):
        try:
            stat = (directory / name).stat()
            stamps.append((stat.st_ino, stat.st_mtime_ns, stat.st_size))
        except OSError:
            stamps.append(None)
    return tuple(stamps)


def _read_json_safe(path: Path) -> dict[str, Any] | None:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        return raw if isinstance(raw, dict) else None
    except (OSError, ValueError):
        return None


def _is_formal_companion_dir(path: Path) -> bool:
    return path.name == COMPANION_SUBDIR


def _combine_error(code: str | None, detail: str | None) -> dict[str, Any] | None:
    if not code and not detail:
        return None
    if code and detail:
        return reason_object(f"{code}: {detail}")
    return reason_object(code or detail)


def _pos_int(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if val > 0 else None
    if isinstance(val, str) and val.strip().isdigit():
        num = int(val.strip())
        return num if num > 0 else None
    return None


def _nonneg_int(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if val >= 0 else None
    if isinstance(val, str) and val.strip().isdigit():
        return int(val.strip())
    return None


def canonical_user_key(user: dict[str, Any] | None) -> str | None:
    """消息统计和连击保留账号优先的顺序，避免部分帧缺失单场标识时重复计数。"""
    if not isinstance(user, dict):
        return None
    uid = _clean_id(user.get("uid"))
    if uid:
        return f"uid:{uid}"
    sec_uid = _clean_id(user.get("sec_uid"))
    if sec_uid:
        return f"sec:{sec_uid}"
    webcast_uid = _clean_id(user.get("webcast_uid"))
    if webcast_uid:
        return f"wuid:{webcast_uid}"
    nick = str(user.get("nickname") or "").strip()
    if nick:
        return f"nick:{nick}"
    return None


def _locate_segment(ts, segments):
    if ts is None:
        return None, "消息时刻不明"
    matches = [s for s in segments if s["started_at"] is not None and s["started_at"] <= ts < s["ended_at"]]
    if len(matches) > 1:
        return None, "多片时间重叠"
    if not matches:
        if not segments or any(s["started_at"] is None for s in segments):
            return None, "没有可核实的录像位置"
        if ts < min(s["started_at"] for s in segments):
            return None, "录像开始前"
        if ts >= max(s["ended_at"] for s in segments):
            return None, "已验画面结束后"
        return None, "片间空档"
    seg = matches[0]
    offset = ts - seg["started_at"]
    if not 0 <= offset < seg["duration_sec"]:
        return None, "超出可播范围"
    return {k: seg[k] for k in ("session_index", "file_name", "segment_kind")} | {"offset_sec": offset}, None


def _public_user(user):
    if not isinstance(user, dict) or user.get("mystery_man") != 2:
        return user
    return dict(user, uid=None, sec_uid=None, nickname="神秘人", desensitized_nickname=None)


def _public_key(user, key, combo=None):
    if not isinstance(user, dict) or user.get("mystery_man") != 2:
        return key
    wuid = combo.webcast_uid if combo else _clean_id(user.get("webcast_uid"))
    return f"wuid:{wuid}" if wuid else None


def _matches_user_key(rec: dict[str, Any], user_key: str, combo: _ComboState | None = None) -> bool:
    sender = rec.get("sender")
    if not isinstance(sender, dict):
        return False
    if user_key.startswith("wuid:"):
        wuid = combo.webcast_uid if combo else _clean_id(sender.get("webcast_uid"))
        return wuid == user_key[5:]
    if sender.get("mystery_man") == 2:
        return False
    if user_key.startswith("uid:"):
        return _clean_id(sender.get("uid")) == user_key[4:]
    if user_key.startswith("sec:"):
        return _clean_id(sender.get("sec_uid")) == user_key[4:]
    if user_key.startswith("nick:"):
        return str(sender.get("nickname") or "").strip() == user_key[5:]
    return user_key in (
        _clean_id(sender.get("uid")),
        _clean_id(sender.get("sec_uid")),
        _clean_id(sender.get("webcast_uid")),
        str(sender.get("nickname") or "").strip(),
    )


def _matches_query(rec: dict[str, Any], needle: str) -> bool:
    parts: list[str] = []
    if rec.get("content"):
        parts.append(str(rec["content"]))
    sender = _public_user(rec.get("sender"))
    if isinstance(sender, dict):
        for k in ("nickname", "desensitized_nickname", "uid"):
            if sender.get(k):
                parts.append(str(sender[k]))
    detail = rec.get("detail")
    if isinstance(detail, dict) and detail.get("gift_name"):
        parts.append(str(detail["gift_name"]))
    return needle in " ".join(parts).lower()


def _public_message(rec, gift_summary, location) -> dict[str, Any]:
    seg_ref, reason = location
    return {
        "seq": rec["_seq"],
        "event_type": rec.get("event_type"),
        "message_id": rec.get("message_id"),
        "received_at": rec.get("received_at"),
        "received_at_bj": rec.get("received_at_bj"),
        "platform_time": rec.get("platform_time"),
        "platform_time_unit": rec.get("platform_time_unit"),
        "sender": _public_user(rec.get("sender")),
        "user_key": _public_key(rec.get("sender"), rec.get("_user_key")),
        "recipient": _public_user(rec.get("recipient")),
        "content": rec.get("content"),
        "detail": rec.get("detail") or {},
        "gift_summary": gift_summary,
        "segment_ref": seg_ref,
        "position_unavailable_reason": reason,
    }


def _parse_rank_num(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip()
    return int(text) if text.isdigit() else None


def _parse_score_num(entry: dict[str, Any]) -> int | float | None:
    for key in ("exactly_score", "score"):
        raw = entry.get(key)
        if raw is None or isinstance(raw, bool):
            continue
        text = str(raw).strip().replace(",", "")
        if not text:
            continue
        if text.isdigit():
            return int(text)
        try:
            num = float(text)
            if num == num:
                return int(num) if num.is_integer() else num
        except ValueError:
            continue
    return None


def _rank_score_text(entry: dict[str, Any]) -> str | None:
    for key in ("exactly_score", "score", "score_description"):
        val = entry.get(key)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    return None


def _read_rank_history(path: Path) -> list[dict[str, Any]]:
    snapshots: list[dict[str, Any]] = []
    with path.open("rb") as stream:
        for raw_line in stream:
            stripped = raw_line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                continue
            if isinstance(item, dict) and isinstance(item.get("entries"), list):
                snapshots.append(item)
    return snapshots


@dataclass
class _RankIdentity:
    """只在本场、本榜单的本次读取中使用。冲突一旦出现，后面的快照不能把它冲掉。"""

    uid: str | None = None
    sec_uid: str | None = None
    conflict: bool = False
    hidden: bool = False

    def include(self, row):
        uid, sec = _clean_id(row.get("uid")), _clean_id(row.get("sec_uid"))
        if (uid and self.uid and uid != self.uid) or (sec and self.sec_uid and sec != self.sec_uid):
            self.conflict = True
        self.uid = self.uid or uid
        self.sec_uid = self.sec_uid or sec
        self.hidden |= row.get("hidden") is True or row.get("mystery_man") == 2


def _rank_identities(snapshots):
    identities: dict[str, _RankIdentity] = {}
    for snap in snapshots:
        for row in snap["entries"]:
            if isinstance(row, dict) and (wuid := _clean_id(row.get("webcast_uid"))):
                identities.setdefault(wuid, _RankIdentity()).include(row)
    return identities


def _rank_user_key(row, identity):
    if identity and identity.conflict:
        # 单场号已指向多个账号，不能再用它筛出混在一起的消息。
        if row["hidden"]:
            return None
        return canonical_user_key({"uid": row["uid"], "sec_uid": row["sec_uid"]})
    if row["webcast_uid"]:
        return "wuid:" + row["webcast_uid"]
    return None if row["hidden"] else canonical_user_key(row)


def _rank_order(row):
    score = _parse_score_num(row)
    rank = _parse_rank_num(row.get("rank"))
    return (score if score is not None else float("-inf"), -rank if rank is not None else float("-inf"))


def _rank_entries(entries, identities, source):
    """34 榜选择高分、名次靠前、先出现的原条目，保留它的位置，不改原档案。"""
    winners = {}
    if source == "audience34":
        for index, row in enumerate(entries):
            if not isinstance(row, dict):
                continue
            wuid = _clean_id(row.get("webcast_uid"))
            if not wuid or identities[wuid].conflict:
                continue
            if wuid not in winners or _rank_order(row) > _rank_order(entries[winners[wuid]]):
                winners[wuid] = index

    result = []
    for index, row in enumerate(entries):
        if not isinstance(row, dict):
            continue
        wuid = _clean_id(row.get("webcast_uid"))
        if wuid in winners and winners[wuid] != index:
            continue
        identity = identities.get(wuid)
        item = dict(row, webcast_uid=wuid, uid=_clean_id(row.get("uid")), sec_uid=_clean_id(row.get("sec_uid")))
        if wuid in winners:
            item.update(uid=identity.uid, sec_uid=identity.sec_uid)
        # 局域网可直接读取 JSON。副条目和历史快照的明文身份也不能随响应返回。
        if ((identity and not identity.conflict and identity.hidden)
                or row.get("hidden") is True or row.get("mystery_man") == 2):
            item.update(hidden=True, uid=None, sec_uid=None, nickname="神秘人")
        else:
            item["hidden"] = False
        item["user_key"] = _rank_user_key(item, identity)
        result.append(item)
    return result


def _audience_count(directory, latest, parsed):
    """仅在榜单版本变化时核实跨快照的身份冲突，五秒摘要轮询复用本场人数。"""
    if not directory:
        return 0
    path = directory / AUDIENCE34_HISTORY_FILE
    try:
        stat = path.stat()
    except FileNotFoundError:
        stat = None
    seq = int((latest or {}).get("change_seq") or 0)
    version = (seq, stat.st_size, stat.st_mtime_ns) if stat else None
    if version and parsed:
        cached = parsed.audience_count
        if cached and cached[0] == version:
            return cached[1]
    try:
        history = _read_rank_history(path) if stat else []
    except FileNotFoundError:
        history = []
    if latest and isinstance(latest.get("entries"), list):
        history.append(latest)
    if not history:
        return 0
    current = max(enumerate(history), key=lambda pair: int(pair[1].get("change_seq") or pair[0] + 1))[1]
    count = len(_rank_entries(current["entries"], _rank_identities(history), "audience34"))
    if version and parsed:
        parsed.audience_count = (version, count)
    return count


def _compute_rank_diff(
    prev_entries: list[dict[str, Any]] | None,
    curr_entries: list[dict[str, Any]],
    *,
    source: str,
) -> tuple[list[dict[str, Any]], int, int]:
    """计算当前榜单相对上一版的升降变化，返回 (增强条目列表, 新上榜数, 名次变动数)。"""
    # 昵称和列表位置不能证明是同一个人。两版均只有一条的有效标识才参与升降比对。
    prev_counts = Counter(row["user_key"] for row in prev_entries or [])
    curr_counts = Counter(row["user_key"] for row in curr_entries)
    prev_map = {
        key: (idx, row) for idx, row in enumerate(prev_entries or [])
        if (key := row["user_key"]) and not key.startswith("nick:")
        and prev_counts[key] == curr_counts[key] == 1
    }

    enriched: list[dict[str, Any]] = []
    added_count = 0
    moved_count = 0

    for idx, row in enumerate(curr_entries):
        item = dict(row)

        if prev_entries is None:
            item.update(
                diff_status="initial",
                prev_rank=None,
                rank_delta=None,
                score_changed=False,
                score_delta=None,
            )
            if source == "thousand":
                item["online_changed"] = False
            enriched.append(item)
            continue

        prev_pair = prev_map.get(item["user_key"])
        if prev_pair is None:
            added_count += 1
            item.update(
                diff_status="new",
                prev_rank=None,
                rank_delta=None,
                score_changed=False,
                score_delta=None,
            )
            if source == "thousand":
                item["online_changed"] = False
            enriched.append(item)
            continue

        prev_idx, prev_row = prev_pair
        prev_rank_str = prev_row.get("rank")
        curr_rank_num = _parse_rank_num(row.get("rank"))
        prev_rank_num = _parse_rank_num(prev_rank_str)
        if curr_rank_num is None:
            curr_rank_num = idx + 1
        if prev_rank_num is None:
            prev_rank_num = prev_idx + 1

        delta = prev_rank_num - curr_rank_num
        if delta > 0:
            diff_status = "up"
            moved_count += 1
        elif delta < 0:
            diff_status = "down"
            moved_count += 1
        else:
            diff_status = "same"

        curr_score_txt = _rank_score_text(row)
        prev_score_txt = _rank_score_text(prev_row)
        score_changed = curr_score_txt != prev_score_txt
        curr_num = _parse_score_num(row)
        prev_num = _parse_score_num(prev_row)
        score_delta = (curr_num - prev_num) if (curr_num is not None and prev_num is not None and curr_num != prev_num) else None

        item.update(
            diff_status=diff_status,
            prev_rank=str(prev_rank_str) if prev_rank_str is not None else str(prev_idx + 1),
            rank_delta=delta if delta != 0 else None,
            score_changed=score_changed,
            score_delta=score_delta,
        )
        if source == "thousand":
            item["online_changed"] = row.get("online") != prev_row.get("online")
        enriched.append(item)

    return enriched, added_count, moved_count


def _standard_gift_count(detail: dict[str, Any]) -> int:
    counts = [
        c
        for c in (
            _pos_int(detail.get("combo_count")),
            _pos_int(detail.get("repeat_count")),
            _pos_int(detail.get("group_count")),
        )
        if c is not None
    ]
    return max(counts) if counts else 1


def _light_gift_count(detail: dict[str, Any]) -> int:
    for field_name in ("count", "combo_count", "repeat_count"):
        val = _pos_int(detail.get(field_name))
        if val is not None:
            return val
    return 1


@dataclass(frozen=True)
class RoomIdentity:
    target_id: str
    room_id: str
    nickname: str | None
    web_rid: str | None
    is_live: bool
    finalizing: bool
    pending_segments: int
    pending_reason: str | None
    state: str
    directory: Path | None
    recording_root: Path
    started_at: float | None
    ended_at: float | None
    updated_at: float
    message_count: int
    message_read_error: bool
    thousand_updated_at: float | None
    thousand_changes: int
    audience34_updated_at: float | None
    audience34_changes: int
    gap_count: int
    segment_count: int
    last_error: dict[str, Any] | None


@dataclass
class _ComboState:
    seq: int
    record: dict[str, Any]
    latest_ts: float | None
    effective_count: int
    end_frame_count: int | None
    diamond_unit: int | None
    estimated_diamonds: int | None
    combo_finalized: bool
    frame_count: int
    webcast_uid: str | None
    webcast_conflict: bool = False


@dataclass
class _ParsedRoomCache:
    """单场伴随消息的进程内无哈希缓存：带单场锁，按完整换行字节偏移支持追加增量解析。"""

    directory: Path
    lock: threading.RLock = field(default_factory=threading.RLock)
    messages_path: Path | None = None
    messages_offset: int = 0
    messages_inode: int = 0
    messages_size: int = 0
    messages_mtime_ns: int = 0
    audience_count: tuple[tuple[int, int, int], int] | None = None
    corrupt_lines_skipped: int = 0
    trailing_partial_skipped: bool = False
    collected_count: int = 0
    seen_ids: dict[str, set[str]] = field(default_factory=lambda: {k: set() for k in ALL_EVENT_TYPES})
    # 仅保留首次收到的互动，尚未折叠连击。原始有效行序号可能不连续。
    raw_messages: list[dict[str, Any]] = field(default_factory=list)
    combo_groups: dict[tuple[Any, ...], _ComboState] = field(default_factory=dict)
    type_counts: dict[str, int] = field(default_factory=lambda: {k: 0 for k in ALL_EVENT_TYPES})
    member_user_keys: set[str] = field(default_factory=set)
    gift_sender_keys: set[str] = field(default_factory=set)
    light_gift_diamonds: int = 0
    light_gift_count: int = 0
    first_msg_ts: float | None = None
    last_msg_ts: float | None = None

    @property
    def has_partial_line_skipped(self) -> bool:
        return self.trailing_partial_skipped or self.corrupt_lines_skipped > 0

    def _reset(self, directory: Path, messages_path: Path | None) -> None:
        self.directory = directory
        self.messages_path = messages_path
        self.messages_offset = 0
        self.messages_mtime_ns = 0
        self.corrupt_lines_skipped = 0
        self.trailing_partial_skipped = False
        self.collected_count = 0
        for ids in self.seen_ids.values():
            ids.clear()
        self.raw_messages.clear()
        self.combo_groups.clear()
        self.type_counts = {k: 0 for k in ALL_EVENT_TYPES}
        self.member_user_keys.clear()
        self.gift_sender_keys.clear()
        self.light_gift_diamonds = 0
        self.light_gift_count = 0
        self.first_msg_ts = None
        self.last_msg_ts = None

    def _ingest_record(self, rec: dict[str, Any]) -> None:
        seq = self.collected_count
        self.collected_count += 1
        event_type = rec["event_type"]
        mid = rec.get("message_id")
        # 只认采集端写出的正整数字符串。缺编号时保留每一条，不按内容猜测。
        if isinstance(mid, str) and mid.isascii() and mid.isdigit() and not mid.startswith("0"):
            ids = self.seen_ids[event_type]
            if mid in ids:
                return
            ids.add(mid)
        self.type_counts[event_type] += 1

        ts_raw = rec.get("received_at")
        ts = float(ts_raw) if isinstance(ts_raw, (int, float)) else None
        if ts is not None:
            if self.first_msg_ts is None or ts < self.first_msg_ts:
                self.first_msg_ts = ts
            if self.last_msg_ts is None or ts > self.last_msg_ts:
                self.last_msg_ts = ts

        detail = rec.get("detail") if isinstance(rec.get("detail"), dict) else {}
        sender = rec.get("sender") if isinstance(rec.get("sender"), dict) else None
        ukey = canonical_user_key(sender)

        enriched = dict(rec)
        enriched["_seq"] = seq
        enriched["_user_key"] = ukey

        if event_type == "member":
            if ukey:
                self.member_user_keys.add(ukey)
        elif event_type == "gift":
            if ukey:
                self.gift_sender_keys.add(ukey)
            gid = _pos_int(detail.get("group_id"))
            gift_id = detail.get("gift_id")
            combo_key = (ukey or "unknown", gift_id, gid) if gid is not None else ("__single__", seq)
            unit = _nonneg_int(detail.get("diamond_count"))
            cnt = _standard_gift_count(detail)
            is_end = _nonneg_int(detail.get("repeat_end")) == 1
            webcast_uid = _clean_id(sender.get("webcast_uid")) if sender else None
            enriched["_gift_summary"] = {
                "effective_count": cnt,
                "diamond_unit": unit,
                "estimated_diamonds": (unit * cnt) if unit is not None else None,
                "combo_finalized": is_end if gid is not None else True,
                "frame_count": 1,
                "is_light_gift": False,
            }
            existing = self.combo_groups.get(combo_key)
            if existing is None:
                self.combo_groups[combo_key] = _ComboState(
                    seq=seq,
                    record=enriched,
                    latest_ts=ts,
                    effective_count=cnt,
                    end_frame_count=cnt if is_end else None,
                    diamond_unit=unit,
                    estimated_diamonds=(unit * cnt) if unit is not None else None,
                    combo_finalized=is_end if gid is not None else True,
                    frame_count=1,
                    webcast_uid=webcast_uid,
                )
            else:
                # 最后一帧可能没有单场标识。仅将组内唯一的有效值用于榜单筛选。
                if webcast_uid and not existing.webcast_conflict:
                    if existing.webcast_uid and existing.webcast_uid != webcast_uid:
                        existing.webcast_conflict = True
                        existing.webcast_uid = None
                    else:
                        existing.webcast_uid = webcast_uid
                existing.frame_count += 1
                next_unit = unit if unit is not None else existing.diamond_unit
                existing.diamond_unit = next_unit
                # 优先采用 repeat_end == 1 帧中的最大有效次数；缺结束帧时取全部帧最大值。
                if is_end:
                    existing.combo_finalized = True
                    existing.end_frame_count = cnt if existing.end_frame_count is None else max(existing.end_frame_count, cnt)
                    existing.effective_count = existing.end_frame_count
                elif existing.end_frame_count is None:
                    existing.effective_count = max(existing.effective_count, cnt)
                existing.estimated_diamonds = (next_unit * existing.effective_count) if next_unit is not None else None
                # 展示代表记录取最新帧时间，同时间优先结束帧。
                if ts is not None and (existing.latest_ts is None or ts > existing.latest_ts or (ts == existing.latest_ts and is_end)):
                    existing.latest_ts = ts
                    existing.record = enriched
                    existing.seq = seq
                elif existing.latest_ts is None and is_end:
                    existing.record = enriched
                    existing.seq = seq
        elif event_type == "light_gift":
            unit = _nonneg_int(detail.get("diamond_count"))
            cnt = _light_gift_count(detail)
            est = (unit * cnt) if unit is not None else None
            self.light_gift_count += 1
            if est is not None:
                self.light_gift_diamonds += est
            enriched["_gift_summary"] = {
                "effective_count": cnt,
                "diamond_unit": unit,
                "estimated_diamonds": est,
                "combo_finalized": True,
                "frame_count": 1,
                "is_light_gift": True,
            }

        self.raw_messages.append(enriched)

    def sync_messages(self, directory: Path) -> None:
        path = directory / MESSAGES_FILE
        try:
            stat = path.stat()
        except FileNotFoundError:
            if not directory.is_dir():
                raise
            self._reset(directory, None)
            return

        resolved = path.resolve()
        if (
            self.messages_path == resolved
            and stat.st_size == self.messages_size and stat.st_ino == self.messages_inode
            and stat.st_mtime_ns == self.messages_mtime_ns
        ):
            return

        if self.messages_path != resolved or stat.st_ino != self.messages_inode or stat.st_size <= self.messages_size:
            self._reset(directory, resolved)
        self.messages_inode = stat.st_ino
        self.messages_size = stat.st_size

        trailing_partial = False
        new_offset = self.messages_offset
        with resolved.open("rb") as stream:
            stream.seek(self.messages_offset)
            while True:
                line_start = stream.tell()
                raw_line = stream.readline()
                if not raw_line:
                    break
                # 末尾尚未以换行符结束时，统一保留偏移至最后完整换行符，防止并发写入截断。
                if not raw_line.endswith(b"\n"):
                    trailing_partial = True
                    new_offset = line_start
                    break
                stripped = raw_line.strip()
                if not stripped:
                    new_offset = stream.tell()
                    continue
                parsed = parse_line(raw_line)
                if parsed is None:
                    self.corrupt_lines_skipped += 1
                else:
                    self._ingest_record(parsed)
                new_offset = stream.tell()

        self.messages_offset = new_offset
        self.messages_mtime_ns = stat.st_mtime_ns
        self.trailing_partial_skipped = trailing_partial

    def standard_gift_diamonds(self) -> int:
        return sum(c.estimated_diamonds for c in self.combo_groups.values() if c.estimated_diamonds is not None)

    def build_top_gifters(self, limit: int = 20) -> list[dict[str, Any]]:
        """基于折叠后的标准礼物汇总本场送礼榜 Top N（轻量礼物无发送者不计入）。"""
        agg: dict[str, dict[str, Any]] = {}
        for combo in self.combo_groups.values():
            sender = combo.record.get("sender")
            ukey = combo.record.get("_user_key") or canonical_user_key(sender)
            if not ukey:
                continue
            user = _public_user(sender) or {}
            nick = user.get("nickname") or user.get("desensitized_nickname") or _clean_id(user.get("uid"))
            diamonds = combo.estimated_diamonds or 0
            detail = combo.record.get("detail") if isinstance(combo.record.get("detail"), dict) else {}
            gift_name = combo.record.get("content") or detail.get("gift_name") or "礼物"

            slot = agg.get(ukey)
            if slot is None:
                slot = {
                    "user_key": _public_key(sender, ukey, combo),
                    "nickname": str(nick) if nick else "未知观众",
                    "estimated_diamonds": 0,
                    "gift_count": 0,
                    "top_gift_name": str(gift_name),
                    "_top_gift_val": -1,
                }
                agg[ukey] = slot
            elif user.get("mystery_man") == 2:
                slot.update(nickname="神秘人", user_key=_public_key(sender, ukey, combo))
            slot["estimated_diamonds"] += diamonds
            slot["gift_count"] += 1
            if diamonds > slot["_top_gift_val"]:
                slot["_top_gift_val"] = diamonds
                slot["top_gift_name"] = str(gift_name)

        ranked = sorted(
            agg.values(),
            key=lambda it: (it["estimated_diamonds"], it["gift_count"], it["nickname"]),
            reverse=True,
        )[:limit]
        return [
            {
                "rank": idx + 1,
                "user_key": item["user_key"],
                "nickname": item["nickname"],
                "estimated_diamonds": item["estimated_diamonds"],
                "gift_count": item["gift_count"],
                "top_gift_name": item["top_gift_name"],
            }
            for idx, item in enumerate(ranked)
        ]

    @staticmethod
    def build_highlights(buckets: list[dict[str, Any]], bucket_sec: int, limit: int = 3) -> list[dict[str, Any]]:
        """从趋势桶中挑出最多 3 个高能时段（优先礼物峰值，补充聊天峰值）。"""
        if not buckets:
            return []
        picked: dict[float, dict[str, Any]] = {}
        gift_ranked = sorted(
            [b for b in buckets if b["gift_diamonds"] > 0],
            key=lambda b: (b["gift_diamonds"], b["chat_count"]),
            reverse=True,
        )
        for b in gift_ranked[:2]:
            picked[b["bucket_start"]] = {
                "bucket_start": b["bucket_start"],
                "bucket_sec": bucket_sec,
                "kind": "gift",
                "chat_count": b["chat_count"],
                "gift_count": b["gift_count"],
                "gift_diamonds": b["gift_diamonds"],
            }

        chat_ranked = sorted(
            [b for b in buckets if b["chat_count"] > 0 and b["bucket_start"] not in picked],
            key=lambda b: (b["chat_count"], b["gift_diamonds"]),
            reverse=True,
        )
        for b in chat_ranked:
            if len(picked) >= limit:
                break
            picked[b["bucket_start"]] = {
                "bucket_start": b["bucket_start"],
                "bucket_sec": bucket_sec,
                "kind": "chat",
                "chat_count": b["chat_count"],
                "gift_count": b["gift_count"],
                "gift_diamonds": b["gift_diamonds"],
            }

        return [picked[k] for k in sorted(picked)]

    def build_buckets(self, bucket_sec: int) -> list[dict[str, Any]]:
        buckets: dict[int, dict[str, Any]] = {}

        def _ensure(b_start: int) -> dict[str, Any]:
            slot = buckets.get(b_start)
            if slot is None:
                slot = {
                    "bucket_start": float(b_start),
                    "chat_count": 0,
                    "gift_count": 0,
                    "gift_diamonds": 0,
                    "member_count": 0,
                    "other_count": 0,
                    "peak_room_members": None,
                }
                buckets[b_start] = slot
            return slot

        for rec in self.raw_messages:
            etype = rec.get("event_type")
            if etype == "gift":
                continue
            ts = rec.get("received_at")
            if not isinstance(ts, (int, float)):
                continue
            b_start = int(ts // bucket_sec) * bucket_sec
            slot = _ensure(b_start)
            if etype in ("chat", "emoji_chat"):
                slot["chat_count"] += 1
            elif etype == "light_gift":
                slot["gift_count"] += 1
                gs = rec.get("_gift_summary")
                if gs and gs.get("estimated_diamonds"):
                    slot["gift_diamonds"] += int(gs["estimated_diamonds"])
            elif etype == "member":
                slot["member_count"] += 1
                detail = rec.get("detail") if isinstance(rec.get("detail"), dict) else {}
                mc = _nonneg_int(detail.get("member_count"))
                if mc is not None:
                    prev = slot["peak_room_members"]
                    slot["peak_room_members"] = mc if prev is None else max(prev, mc)
            elif etype in ("social", "fansclub"):
                slot["other_count"] += 1

        for combo in self.combo_groups.values():
            ts = combo.record.get("received_at")
            if not isinstance(ts, (int, float)):
                continue
            b_start = int(ts // bucket_sec) * bucket_sec
            slot = _ensure(b_start)
            slot["gift_count"] += 1
            if combo.estimated_diamonds is not None:
                slot["gift_diamonds"] += combo.estimated_diamonds

        if not buckets:
            return []
        min_b, max_b = min(buckets), max(buckets)
        span_count = ((max_b - min_b) // bucket_sec) + 1
        if span_count <= MAX_DENSE_BUCKETS:
            return [
                buckets.get(
                    b,
                    {
                        "bucket_start": float(b),
                        "chat_count": 0,
                        "gift_count": 0,
                        "gift_diamonds": 0,
                        "member_count": 0,
                        "other_count": 0,
                        "peak_room_members": None,
                    },
                )
                for b in range(min_b, max_b + bucket_sec, bucket_sec)
            ]
        return [buckets[b] for b in sorted(buckets)]


class CompanionRoomReader:
    """只读读取与缓存场次伴随档案；绝不阻塞写入或修改数据库。"""

    def __init__(self, runtime: Any, *, max_cached_rooms: int = 8, clock=time.time):
        self.runtime = runtime
        self.max_cached_rooms = max(1, int(max_cached_rooms))
        self.clock = clock
        self._lock = threading.RLock()
        self._cache: OrderedDict[tuple[str, str], _ParsedRoomCache] = OrderedDict()
        self._history = {}

    def _require_store(self):
        store = getattr(self.runtime, "store", None)
        if store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return store

    def _default_output_root(self) -> Path:
        return Path(self.runtime.config.output_dir).resolve()

    def _safe_dir(self, raw_dir: str | None, roots: list[Path]) -> Path | None:
        if not raw_dir:
            return None
        candidate = Path(raw_dir)
        for root in roots:
            try:
                resolved_root = root.resolve()
                if not resolved_root.is_dir():
                    continue
                if recording_archive.stable(candidate) and candidate.is_relative_to(resolved_root):
                    return candidate
            except OSError:
                continue
        return None

    def _candidate_roots(self, db, target_id: str, room_id: str) -> list[Path]:
        roots: list[Path] = [self._default_output_root()]
        rows = db.execute(
            """SELECT DISTINCT recording_root FROM recording_sessions
               WHERE target_id=? AND room_id=? AND recording_root IS NOT NULL
               UNION
               SELECT DISTINCT recording_root FROM jobs
               WHERE target_id=? AND room_id=? AND recording_root IS NOT NULL""",
            (target_id, room_id, target_id, room_id),
        ).fetchall()
        for r in rows:
            p = Path(r["recording_root"]).resolve()
            if p not in roots:
                roots.append(p)
        return roots

    def _build_room_identity(self, db, rows: list[Any]) -> RoomIdentity:
        latest = next((r for r in rows if r["session_key"] == r["target_session"]), rows[0])
        target_id = latest["target_id"]
        room_id = latest["room_id"]
        roots = self._candidate_roots(db, target_id, room_id)

        formal_candidates: list[Path] = []
        other_candidates: list[Path] = []
        for r in rows:
            safe = self._safe_dir(r["directory"], roots)
            if safe is not None:
                if _is_formal_companion_dir(safe):
                    formal_candidates.append(safe)
                else:
                    other_candidates.append(safe)

        anchor_uid = next((r["anchor_uid"] for r in rows if r["anchor_uid"]), latest["target_anchor_uid"])
        if anchor_uid:
            for root in roots:
                binding = db.execute(
                    "SELECT directory FROM session_room_bindings WHERE recording_root=? AND anchor_uid=? AND room_id=? LIMIT 1",
                    (str(root), anchor_uid, room_id),
                ).fetchone()
                if binding and binding["directory"]:
                    comp_dir = Path(binding["directory"]) / COMPANION_SUBDIR
                    safe = self._safe_dir(str(comp_dir), roots)
                    if safe is not None:
                        formal_candidates.insert(0, safe)

        chosen_dir: Path | None = None
        for path in formal_candidates + other_candidates:
            if path.is_dir():
                chosen_dir = path
                break
        if chosen_dir is None and (formal_candidates or other_candidates):
            chosen_dir = (formal_candidates + other_candidates)[0]

        chosen_root = roots[0]
        if chosen_dir is not None:
            for root in roots:
                try:
                    if chosen_dir.is_relative_to(root):
                        chosen_root = root
                        break
                except OSError:
                    continue

        meta = _read_json_safe(chosen_dir / META_FILE) if (chosen_dir and chosen_dir.is_dir()) else None

        is_live = bool(
            latest["target_enabled"]
            and latest["target_trusted_status"] == "live"
            and latest["target_room_id"] == room_id
            and latest["session_key"] == latest["target_session"]
            and latest["state"] in LIVE_STATES
        )
        state = latest["state"]
        tail = db.execute("""SELECT j.status,j.error_reason,f.detail FROM jobs j
            LEFT JOIN segments s ON s.job_id=j.id
            LEFT JOIN archive_file_errors f ON f.job_id=j.id AND f.segment_index=s.segment_index
            WHERE j.target_id=? AND j.room_id=? AND (j.status IN
            ('pending','starting','running','stopping','needs_reconcile','archive_failed') OR
            s.archive_state IN ('pending','preparing','published','review_pending','review_preparing','review_published'))
            ORDER BY f.detail IS NOT NULL DESC,j.status='archive_failed' DESC LIMIT 1""", (target_id, room_id)).fetchone()
        unfinished = db.execute("""SELECT s.session_index,s.reason,c.phase,c.detail,f.detail archive_error,
            json_extract(c.last_error,'$.detail') media_error
            FROM segments s JOIN jobs j ON j.id=s.job_id
            LEFT JOIN recording_admissions a ON a.job_id=j.id
            LEFT JOIN segment_checks c ON c.job_id=j.id AND c.segment_index=s.segment_index
            LEFT JOIN archive_file_errors f ON f.job_id=j.id AND f.segment_index=s.segment_index
            WHERE j.target_id=? AND j.room_id=? AND (a.anchor_uid IS NULL OR a.anchor_uid=?)
            AND (s.archive_state IN ('pending','preparing','published','review_pending','review_preparing',
            'review_published','checking','checked') OR c.phase IN ('ready','running','retry','validated','publishing','review'))
            ORDER BY c.phase='retry' DESC,s.session_index""", (target_id,room_id,anchor_uid)).fetchall()
        finalizing = not is_live and (state in LIVE_STATES or state == "closing" or bool(tail) or bool(unfinished))
        pending_reason = None
        if unfinished:
            item = unfinished[0]
            pending_reason = (item["archive_error"] or item["detail"] if item["phase"]=="retry" else
                              item["archive_error"] or item["media_error"] or item["detail"])
            pending_reason = pending_reason or item["reason"] or "等待录像归档"
        else:
            review = db.execute("""SELECT s.session_index,COALESCE(c.detail,s.reason) reason
                FROM segments s JOIN jobs j ON j.id=s.job_id JOIN recording_admissions a ON a.job_id=j.id
                LEFT JOIN segment_checks c ON c.job_id=j.id AND c.segment_index=s.segment_index
                WHERE j.target_id=? AND j.room_id=? AND a.anchor_uid=? AND s.archive_state IN ('review_saved','review')
                ORDER BY s.session_index LIMIT 1""",(target_id,room_id,anchor_uid)).fetchone()
            if review:
                pending_reason = f"第 {review['session_index']} 片待核对，{review['reason'] or '请检查原片'}"
        last_error = _combine_error(latest["last_error_code"], latest["last_error_detail"])
        if tail and (tail["detail"] or tail["status"] in ("archive_failed", "needs_reconcile")):
            last_error = _combine_error("archive_failed", "尾片归档待重试，请在任务详情核对原片")
        seg_count_row = db.execute(
            f"""SELECT count(*) AS cnt, min(s.started_at) AS min_start, max(s.ended_at) AS max_end
               FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN recording_admissions a ON a.job_id=j.id
               WHERE j.target_id=? AND j.room_id=? AND (a.anchor_uid IS NULL OR a.anchor_uid=?) AND {playback.SAVED}""",
            (target_id, room_id, anchor_uid),
        ).fetchone()
        segment_count = int(seg_count_row["cnt"])

        meta_started = meta.get("started_at") if meta and isinstance(meta.get("started_at"), (int, float)) else None
        meta_ended = meta.get("ended_at") if meta and isinstance(meta.get("ended_at"), (int, float)) else None
        started_at = float(meta_started) if meta_started is not None else (
            float(seg_count_row["min_start"]) if seg_count_row and seg_count_row["min_start"] is not None else min(float(r["updated_at"] or 0) for r in rows) or None
        )
        ended_at = None if is_live else (float(meta_ended) if meta_ended is not None else (float(seg_count_row["max_end"]) if seg_count_row and seg_count_row["max_end"] is not None else float(latest["updated_at"] or 0) or None))

        message_count = int(latest["message_count"] or 0)
        message_read_error = False
        if chosen_dir:
            path = chosen_dir / MESSAGES_FILE
            try:
                if path.is_file():
                    message_count = count_messages(path)
            except OSError:
                # 暂时读不到档案时沿用台账，不能将其解释为零条互动。
                message_read_error = True
        thousand_changes = max([int(r["thousand_changes"] or 0) for r in rows] + ([int(meta["thousand_changes"])] if meta and isinstance(meta.get("thousand_changes"), int) else []))
        audience34_changes = max([int(r["audience34_changes"] or 0) for r in rows] + ([int(meta["audience34_changes"])] if meta and isinstance(meta.get("audience34_changes"), int) else []))
        gap_count = max([int(r["gap_count"] or 0) for r in rows] + ([len(meta["gaps"])] if meta and isinstance(meta.get("gaps"), list) else []))
        thousand_updated_at = max((float(r["thousand_updated_at"]) for r in rows if r["thousand_updated_at"] is not None), default=None)
        audience34_updated_at = max((float(r["audience34_updated_at"]) for r in rows if r["audience34_updated_at"] is not None), default=None)

        return RoomIdentity(
            target_id=target_id,
            room_id=room_id,
            nickname=latest["nickname"] or (meta.get("nickname") if meta else None),
            web_rid=latest["web_rid"] or latest["target_canonical"] or (meta.get("web_rid") if meta else None),
            is_live=is_live,
            finalizing=finalizing,
            pending_segments=len(unfinished),pending_reason=pending_reason,
            state=state,
            directory=chosen_dir,
            recording_root=chosen_root,
            started_at=started_at,
            ended_at=ended_at,
            updated_at=float(latest["updated_at"] or 0),
            message_count=message_count,
            message_read_error=message_read_error,
            thousand_updated_at=thousand_updated_at,
            thousand_changes=thousand_changes,
            audience34_updated_at=audience34_updated_at,
            audience34_changes=audience34_changes,
            gap_count=gap_count,
            segment_count=segment_count,
            last_error=last_error,
        )

    def _query_room_rows(self, db, target_id: str, room_id: str) -> list[Any]:
        rows = db.execute(
            f"{_COMPANION_ROOM_SELECT} WHERE cs.target_id = ? AND cs.room_id = ? ORDER BY cs.updated_at DESC, cs.rowid DESC",
            (target_id, room_id),
        ).fetchall()
        if not rows:
            raise ControlError("room_not_found", "找不到该场次的伴随数据记录", 404)
        return rows

    def _resolve_room(self, target_id: str, room_id: str) -> tuple[RoomIdentity, list[dict[str, Any]]]:
        store = self._require_store()
        with store.read_snapshot() as db:
            rows = self._query_room_rows(db, target_id, room_id)
            ident = self._build_room_identity(db, rows)
            uid = next((r["anchor_uid"] for r in rows if r["anchor_uid"]), rows[0]["target_anchor_uid"])
            segments = playback.room_segments(db, target_id, room_id, uid)
        return ident, segments

    def _get_room_cache_slot(self, target_id: str, room_id: str, directory: Path) -> _ParsedRoomCache:
        key = (target_id, room_id)
        with self._lock:
            entry = self._cache.get(key)
            if entry is None:
                entry = _ParsedRoomCache(directory=directory)
                self._cache[key] = entry
                while len(self._cache) > self.max_cached_rooms:
                    self._cache.popitem(last=False)
            else:
                self._cache.move_to_end(key)
            return entry

    def _load_room_with_retry(self, target_id: str, room_id: str) -> tuple[RoomIdentity, list[dict[str, Any]], _ParsedRoomCache | None]:
        for attempt in range(2):
            ident, segments = self._resolve_room(target_id, room_id)
            if ident.directory is None:
                return ident, segments, None
            entry = self._get_room_cache_slot(target_id, room_id, ident.directory)
            with entry.lock:
                try:
                    entry.sync_messages(ident.directory)
                except OSError as exc:
                    # 可能在一批记录中途读失败，下次从完整档案重建。
                    entry._reset(ident.directory, None)
                    if attempt == 0 and isinstance(exc, FileNotFoundError):
                        continue
                    return ident, segments, None
            return ident, segments, entry
        ident, segments = self._resolve_room(target_id, room_id)
        return ident, segments, None

    def list_rooms(
        self,
        *,
        target_id: str | None = None,
        q: str | None = None,
        live_only: bool | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        store = self._require_store()
        now = self.clock()
        with store.read_snapshot() as db:
            sql = _COMPANION_ROOM_SELECT
            params: list[Any] = []
            if target_id is not None:
                sql += " WHERE cs.target_id = ?"
                params.append(target_id)
            sql += " ORDER BY cs.updated_at DESC, cs.rowid DESC"
            all_rows = db.execute(sql, params).fetchall()

            grouped: dict[tuple[str, str], list[Any]] = {}
            for row in all_rows:
                key = (row["target_id"], row["room_id"])
                grouped.setdefault(key, []).append(row)

            items: list[RoomIdentity] = []
            needle = q.strip().lower() if q and q.strip() else None
            # 只复用已结束且磁盘与台账都没有变化的历史场次。活动场次始终重新取数。
            changes = {(r[0], r[1]): tuple(r)[2:] for r in db.execute("""SELECT j.target_id,j.room_id,
                count(*),max(j.rowid),max(j.ended_at),max(s.updated_at),sum(s.archive_state='archived'),
                sum(s.archive_state IN ('review_saved','review_published')),
                sum(j.status IN ('pending','starting','running','stopping','archive_failed','needs_reconcile')),
                count(c.job_id),sum(c.version),sum(c.attempt),sum(c.phase IN ('held','archived'))
                FROM jobs j LEFT JOIN segments s ON s.job_id=j.id LEFT JOIN segment_checks c
                ON c.job_id=j.id AND c.segment_index=s.segment_index GROUP BY j.target_id,j.room_id""")}
            for key, rows in grouped.items():
                stamp = (tuple(map(tuple, rows)), changes.get(key))
                cached = self._history.get(key)
                if cached and cached[0] == stamp and cached[1] == _file_stamp(cached[2].directory):
                    ident = cached[2]
                else:
                    ident = self._build_room_identity(db, rows)
                    if not ident.is_live and not ident.finalizing and not ident.message_read_error and ident.directory is not None:
                        self._history[key] = (stamp, _file_stamp(ident.directory), ident)
                if live_only is True and not ident.is_live:
                    continue
                if live_only is False and ident.is_live:
                    continue
                if needle is not None:
                    haystack = " ".join(
                        part.lower()
                        for part in (ident.nickname or "", ident.room_id, ident.web_rid or "", rows[0]["target_raw"] or "")
                        if part
                    )
                    if needle not in haystack:
                        continue
                items.append(ident)

        items.sort(
            key=lambda it: (
                1 if it.is_live else 0,
                it.started_at or 0.0,
                it.updated_at,
                it.room_id,
            ),
            reverse=True,
        )
        total = len(items)
        sliced = items[offset : offset + limit]
        return {
            "items": [
                {
                    "target_id": it.target_id,
                    "room_id": it.room_id,
                    "nickname": it.nickname,
                    "web_rid": it.web_rid,
                    "is_live": it.is_live,
                    "finalizing": it.finalizing,
                    "pending_segments": it.pending_segments, "pending_reason": it.pending_reason,
                    "state": it.state,
                    "started_at": it.started_at,
                    "ended_at": it.ended_at,
                    "updated_at": it.updated_at,
                    "message_count": it.message_count,
                    "thousand_updated_at": it.thousand_updated_at,
                    "thousand_changes": it.thousand_changes,
                    "audience34_updated_at": it.audience34_updated_at,
                    "audience34_changes": it.audience34_changes,
                    "gap_count": it.gap_count,
                    "segment_count": it.segment_count,
                    "has_directory": bool(it.directory and it.directory.is_dir()),
                    "last_error": it.last_error,
                }
                for it in sliced
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
            "generated_at": now,
        }

    def get_summary(self, target_id: str, room_id: str, *, bucket_sec: int = 60) -> dict[str, Any]:
        now = self.clock()
        ident, segments, parsed = self._load_room_with_retry(target_id, room_id)
        meta = _read_json_safe(ident.directory / META_FILE) if (ident.directory and ident.directory.is_dir()) else None
        t_latest = _read_json_safe(ident.directory / THOUSAND_LATEST_FILE) if (ident.directory and ident.directory.is_dir()) else None
        a_latest = _read_json_safe(ident.directory / AUDIENCE34_LATEST_FILE) if (ident.directory and ident.directory.is_dir()) else None

        gaps_raw = meta.get("gaps") if (meta and isinstance(meta.get("gaps"), list)) else []
        gaps: list[dict[str, Any]] = []
        gap_total_sec = 0.0
        for g in gaps_raw:
            if not isinstance(g, dict):
                continue
            st = g.get("started_at")
            en = g.get("ended_at")
            dur = (float(en) - float(st)) if isinstance(st, (int, float)) and isinstance(en, (int, float)) and en >= st else 0.0
            gap_total_sec += dur
            gaps.append(
                {
                    "started_at": float(st) if isinstance(st, (int, float)) else None,
                    "ended_at": float(en) if isinstance(en, (int, float)) else None,
                    "duration_sec": round(dur, 2),
                    "reason": str(g.get("reason") or "unknown"),
                }
            )

        t_entries = t_latest.get("entries") if (t_latest and isinstance(t_latest.get("entries"), list)) else []
        audience_count = _audience_count(ident.directory, a_latest, parsed)
        thousand_online = sum(1 for item in t_entries if isinstance(item, dict) and item.get("online") is True)

        if parsed is not None:
            with parsed.lock:
                type_counts = dict(parsed.type_counts)
                std_diamonds = parsed.standard_gift_diamonds()
                light_diamonds = parsed.light_gift_diamonds
                std_groups = len(parsed.combo_groups)
                light_cnt = parsed.light_gift_count
                gift_senders = len(parsed.gift_sender_keys)
                unique_members = len(parsed.member_user_keys)
                total_msgs = parsed.collected_count if parsed.messages_path else ident.message_count
                effective_msgs = len(parsed.raw_messages) if parsed.messages_path else None
                buckets = parsed.build_buckets(bucket_sec)
                top_gifters = parsed.build_top_gifters()
                highlights = parsed.build_highlights(buckets, bucket_sec)
                first_msg_ts = parsed.first_msg_ts
                last_msg_ts = parsed.last_msg_ts
                partial_skipped = parsed.has_partial_line_skipped
        else:
            type_counts = {k: 0 for k in ALL_EVENT_TYPES}
            std_diamonds = light_diamonds = std_groups = light_cnt = gift_senders = unique_members = 0
            total_msgs = ident.message_count
            effective_msgs = None
            buckets = []
            top_gifters = []
            highlights = []
            first_msg_ts = last_msg_ts = None
            partial_skipped = False

        started_at = ident.started_at if ident.started_at is not None else first_msg_ts
        ended_at = ident.ended_at
        end_ref = now if ident.is_live else (ended_at or last_msg_ts)
        duration_sec = round(max(0.0, float(end_ref) - float(started_at)), 2) if (started_at is not None and end_ref is not None) else None

        return {
            "room": {
                "target_id": ident.target_id,
                "room_id": ident.room_id,
                "nickname": ident.nickname,
                "web_rid": ident.web_rid,
                "is_live": ident.is_live,
                "finalizing": ident.finalizing,
                "pending_segments": ident.pending_segments, "pending_reason": ident.pending_reason,
                "state": ident.state,
                "directory_ready": bool(ident.directory and ident.directory.is_dir()),
                "started_at": started_at,
                "ended_at": ended_at,
                "duration_sec": duration_sec,
                "data_updated_at": ident.updated_at,
                "thousand_changes": ident.thousand_changes,
                "audience34_changes": ident.audience34_changes,
                "last_error": ident.last_error,
                "has_partial_line_skipped": partial_skipped,
            },
            "metrics": {
                "chat_count": type_counts["chat"],
                "emoji_chat_count": type_counts["emoji_chat"],
                "total_chat_count": type_counts["chat"] + type_counts["emoji_chat"],
                "standard_gift_groups": std_groups,
                "light_gift_count": light_cnt,
                "standard_gift_diamonds": std_diamonds,
                "light_gift_diamonds": light_diamonds,
                "estimated_total_diamonds": std_diamonds + light_diamonds,
                "gift_sender_count": gift_senders,
                "member_events": type_counts["member"],
                "unique_member_users": unique_members,
                "social_count": type_counts["social"],
                "fansclub_count": type_counts["fansclub"],
                "thousand_count": len(t_entries),
                "thousand_online_count": thousand_online,
                "audience34_count": audience_count,
                "gap_count": max(ident.gap_count, len(gaps)),
                "gap_total_sec": round(gap_total_sec, 2),
                "total_messages": total_msgs,
                "effective_messages": effective_msgs,
            },
            "type_counts": type_counts,
            "bucket_sec": bucket_sec,
            "buckets": buckets,
            "highlights": highlights,
            "top_gifters": top_gifters,
            "segments": segments,
            "gaps": gaps,
            "generated_at": now,
        }

    def get_messages(
        self,
        target_id: str,
        room_id: str,
        *,
        types: set[str] | None = None,
        collapse_gifts: bool = True,
        q: str | None = None,
        user_key: str | None = None,
        from_time: float | None = None,
        to_time: float | None = None,
        order: str = "desc",
        limit: int = 100,
        offset: int = 0,
    ) -> dict[str, Any]:
        now = self.clock()
        _ident, segments, parsed = self._load_room_with_retry(target_id, room_id)
        if parsed is None:
            return {
                "items": [],
                "total": 0,
                "limit": limit,
                "offset": offset,
                "collapse_gifts": collapse_gifts,
                "order": order,
                "generated_at": now,
            }

        needle = q.strip().lower() if q and q.strip() else None
        ukey = user_key.strip() if user_key and user_key.strip() else None

        with parsed.lock:
            combo_by_seq = {c.seq: c for c in parsed.combo_groups.values()} if collapse_gifts else {}

            candidates: list[tuple[dict[str, Any], dict[str, Any] | None]] = []
            source_iter = reversed(parsed.raw_messages) if order == "desc" else iter(parsed.raw_messages)
            for rec in source_iter:
                etype = rec.get("event_type")
                if types is not None and etype not in types:
                    continue
                gift_summary: dict[str, Any] | None = None
                combo = None
                if etype == "gift":
                    if collapse_gifts:
                        combo = combo_by_seq.get(rec["_seq"])
                        if combo is None:
                            continue
                        gift_summary = {
                            "effective_count": combo.effective_count,
                            "diamond_unit": combo.diamond_unit,
                            "estimated_diamonds": combo.estimated_diamonds,
                            "combo_finalized": combo.combo_finalized,
                            "frame_count": combo.frame_count,
                            "is_light_gift": False,
                        }
                    else:
                        gift_summary = rec.get("_gift_summary")
                elif etype == "light_gift":
                    gift_summary = rec.get("_gift_summary")

                ts = rec.get("received_at")
                if from_time is not None and (not isinstance(ts, (int, float)) or ts < from_time):
                    continue
                if to_time is not None and (not isinstance(ts, (int, float)) or ts >= to_time):
                    continue
                if ukey is not None and not _matches_user_key(rec, ukey, combo):
                    continue
                if needle is not None and not _matches_query(rec, needle):
                    continue
                candidates.append((rec, gift_summary))

            total = len(candidates)
            page_items = [
                _public_message(
                    rec,
                    gs,
                    _locate_segment(
                        float(rec["received_at"]) if isinstance(rec.get("received_at"), (int, float)) else None,
                        segments,
                    ),
                )
                for rec, gs in candidates[offset : offset + limit]
            ]
        return {
            "items": page_items,
            "total": total,
            "limit": limit,
            "offset": offset,
            "collapse_gifts": collapse_gifts,
            "order": order,
            "generated_at": now,
        }

    def get_ranks(self, target_id: str, room_id: str, source: str, *, change_seq: int | None = None) -> dict[str, Any]:
        if source not in ("thousand", "audience34"):
            raise ControlError("invalid_parameters", "不支持的榜单类型", 422)
        now = self.clock()
        hist_file = THOUSAND_HISTORY_FILE if source == "thousand" else AUDIENCE34_HISTORY_FILE
        latest_file = THOUSAND_LATEST_FILE if source == "thousand" else AUDIENCE34_LATEST_FILE

        latest: dict[str, Any] | None = None
        snapshots: list[dict[str, Any]] = []
        # 遇暂存目录原子迁往正式目录瞬间触发 FileNotFoundError 时，重新查库定位最新目录重试一次。
        for attempt in range(2):
            ident, _segments = self._resolve_room(target_id, room_id)
            directory = ident.directory
            if directory is None:
                break
            try:
                latest = _read_json_safe(directory / latest_file)
                hist_path = directory / hist_file
                snapshots = _read_rank_history(hist_path) if hist_path.is_file() else []
                if not snapshots and latest is None and not directory.is_dir():
                    raise FileNotFoundError(directory)
                break
            except FileNotFoundError:
                if attempt == 0:
                    continue
                latest = None
                snapshots = []

        # 按 change_seq 递增稳定排序，并在 latest 比历史末条更新时自动补齐对齐。
        snapshots = [
            snap
            for _, snap in sorted(
                enumerate(snapshots),
                key=lambda pair: (int(pair[1].get("change_seq") or (pair[0] + 1)), pair[0]),
            )
        ]
        if latest and isinstance(latest.get("entries"), list):
            latest_seq = int(latest.get("change_seq") or 1)
            last_hist_seq = int(snapshots[-1].get("change_seq") or len(snapshots)) if snapshots else 0
            if not snapshots or latest_seq > last_hist_seq:
                snapshots.append(
                    {
                        "observed_at": latest.get("last_changed_at") or latest.get("last_checked_at"),
                        "observed_at_bj": latest.get("last_checked_at_bj"),
                        "capture_phase": latest.get("capture_phase") or "live",
                        "change_seq": latest_seq,
                        "groups": latest.get("groups"),
                        "platform_total": latest.get("platform_total"),
                        "has_more": latest.get("has_more"),
                        "entries": latest.get("entries") or [],
                    }
                )

        if not snapshots:
            if change_seq is not None:
                raise ControlError("rank_snapshot_not_found", "找不到指定的榜单历史快照", 404)
            return {
                "source": source,
                "latest_checked_at": latest.get("last_checked_at") if latest else None,
                "latest_changed_at": latest.get("last_changed_at") if latest else None,
                "timeline": [],
                "snapshot": None,
                "generated_at": now,
            }

        timeline: list[dict[str, Any]] = []
        enriched_snapshots: list[dict[str, Any]] = []
        prev_entries: list[dict[str, Any]] | None = None

        identities = _rank_identities(snapshots)
        for idx, snap in enumerate(snapshots):
            seq_val = int(snap.get("change_seq") or (idx + 1))
            entries = _rank_entries(snap["entries"], identities, source)
            diff_entries, added_cnt, moved_cnt = _compute_rank_diff(prev_entries, entries, source=source)
            timeline.append(
                {
                    "change_seq": seq_val,
                    "observed_at": snap.get("observed_at"),
                    "observed_at_bj": snap.get("observed_at_bj"),
                    "capture_phase": snap.get("capture_phase") or "live",
                    "entry_count": len(diff_entries),
                    "added_count": added_cnt,
                    "moved_count": moved_cnt,
                }
            )
            built = {
                "change_seq": seq_val,
                "observed_at": snap.get("observed_at"),
                "observed_at_bj": snap.get("observed_at_bj"),
                "capture_phase": snap.get("capture_phase") or "live",
                "entries": diff_entries,
            }
            if source == "thousand":
                built["groups"] = snap.get("groups") or []
            else:
                built["platform_total"] = snap.get("platform_total")
                built["has_more"] = snap.get("has_more")
            enriched_snapshots.append(built)
            prev_entries = entries

        if change_seq is None:
            selected = enriched_snapshots[-1]
        else:
            selected = next((s for s in enriched_snapshots if s["change_seq"] == change_seq), None)
            if selected is None:
                raise ControlError("rank_snapshot_not_found", f"找不到第 {change_seq} 版榜单快照", 404)

        return {
            "source": source,
            "latest_checked_at": (latest.get("last_checked_at") if latest else selected.get("observed_at")),
            "latest_changed_at": (latest.get("last_changed_at") if latest else selected.get("observed_at")),
            "timeline": timeline,
            "snapshot": selected,
            "generated_at": now,
        }

    def resolve_room_folder(self, target_id: str, room_id: str) -> Path:
        """为本机桌面打开目录接口解析并复核场次伴随目录安全边界。"""
        store = self._require_store()
        with store.read_snapshot() as db:
            rows = self._query_room_rows(db, target_id, room_id)
            roots = self._candidate_roots(db, target_id, room_id)
            ident = self._build_room_identity(db, rows)

        if ident.directory is None:
            raw_dirs = [r["directory"] for r in rows if r["directory"]]
            if raw_dirs:
                if not any(root.is_dir() for root in roots):
                    raise ControlError("folder_not_found", f"原录像根不可用：{roots[0]}", 404)
                raise ControlError("path_forbidden", "伴随数据目录不在录像输出目录内", 403)
            raise ControlError("companion_folder_not_ready", "当前场次尚无伴随数据目录", 404)
        if not ident.recording_root.is_dir():
            raise ControlError("folder_not_found", f"原录像根不可用：{ident.recording_root}", 404)
        if not recording_archive.stable(ident.directory) or not ident.directory.is_relative_to(ident.recording_root):
            raise ControlError("path_forbidden", "伴随数据目录不在录像输出目录内", 403)
        if not ident.directory.is_dir():
            raise ControlError("folder_not_found", f"伴随数据目录不存在：{ident.directory}", 404)
        anchor = next((r["anchor_uid"] for r in rows if r["anchor_uid"]), None)
        meta = _read_json_safe(ident.directory / META_FILE)
        staging = ident.recording_root / "_录制中" / "_伴随" / room_id
        if (not meta or not anchor or meta.get("anchor_uid") != anchor or meta.get("room_id") != room_id
                or (ident.directory.name != COMPANION_SUBDIR and ident.directory != staging)):
            raise ControlError("path_forbidden", "无法核实伴随数据目录的主播与场次", 403)
        return ident.directory
