"""场次伴随数据只读读模型：按 (target_id, room_id) 归口解析磁盘档案并做无哈希轻量缓存。"""

from __future__ import annotations

from array import array
from bisect import bisect_left
from collections import Counter, OrderedDict
from contextlib import closing, contextmanager, ExitStack
from functools import wraps
import heapq
import sys
import sqlite3
from dataclasses import dataclass, field, replace
import json
import math
from pathlib import Path
import threading
import time
from typing import Any

from src.orchestrator import recording_archive, playback
from src.orchestrator.reasons import reason_object
from src.orchestrator.storage import ControlError

from .config import LEGACY_ITEMS
from .archive_writer import (
    AUDIENCE30_HISTORY_FILE,
    AUDIENCE30_LATEST_FILE,
    AUDIENCE34_HISTORY_FILE,
    AUDIENCE34_LATEST_FILE,
    COMPANION_SUBDIR,
    LIKE_VISITORS_FILE,
    MESSAGES_FILE,
    META_FILE,
    PK_EVENTS_FILE,
    THOUSAND_HISTORY_FILE,
    THOUSAND_LATEST_FILE,
)

from .message_log import ALL_EVENT_TYPES, TYPE_CODE, count_messages, message_key, parse_line
from .pk_projection import IncrementalPkProjector
from .rank_history import decode_rank_record, hydrate_rank_entry, is_delta_record
from .visitor_index import (
    connect_year,
    ensure_session_indexed,
    iter_session_visitor_sort_rows,
    list_session_visitors,
    list_session_visitors_by_ids,
    lookup_session_profile,
    lookup_session_profiles,
)
from .visitors import (MILESTONES, VISITORS, account, as_profile, book_path, connect, profile_for,
                       profiles_for_batch, public_user, remove_book)
from .parser import (
    _clean_id,
    _parse_rank_num,
    _parse_score_num,
    _positive,
    consolidate_rank_entries,
    is_anonymous_or_mystery,
    valid_name,
)

LIVE_STATES = frozenset({"connecting", "collecting", "collecting_guest", "reconnecting", "rate_limited", "credential_invalid"})
MAX_DENSE_BUCKETS = 2000
_RANK_FILES = {
    "thousand": (THOUSAND_HISTORY_FILE, THOUSAND_LATEST_FILE),
    "audience34": (AUDIENCE34_HISTORY_FILE, AUDIENCE34_LATEST_FILE),
    "audience30": (AUDIENCE30_HISTORY_FILE, AUDIENCE30_LATEST_FILE),
}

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


def _locate_origin_volume(ts, origin_volumes):
    if not origin_volumes:
        return None, None
    hits = []
    valid_vols = []
    for vol in origin_volumes:
        spans = vol.get("spans") or ()
        if not spans or vol.get("position_unavailable_reason"):
            continue
        valid_vols.append(vol)
        for wall_start, wall_end, media_offset in spans:
            if wall_start <= ts < wall_end:
                offset = media_offset + (ts - wall_start)
                if vol["duration_sec"] is not None and 0 <= offset < vol["duration_sec"]:
                    hits.append((vol, offset))
                break
    if len(hits) > 1:
        return None, "多卷时间重叠"
    if len(hits) == 1:
        vol, offset = hits[0]
        return {
            "media_source": "origin_stream",
            "volume_index": vol["volume_index"],
            "session_index": vol["volume_index"],
            "file_name": vol["file_name"],
            "segment_kind": "origin_stream",
            "offset_sec": offset,
        }, None
    if not valid_vols:
        return None, "没有可核实的录像位置"
    first_start = min(v["started_at"] for v in valid_vols if v["started_at"] is not None)
    last_end = max(v["ended_at"] for v in valid_vols if v["ended_at"] is not None)
    if ts < first_start:
        return None, "录像开始前"
    if ts >= last_end:
        return None, "已验画面结束后"
    return None, "原始流段间空档"


def _locate_segment(ts, segments, origin_volumes=None):
    if ts is None:
        return None, "消息时刻不明"
    matches = [s for s in segments if s["started_at"] is not None and s["started_at"] <= ts < s["ended_at"]]
    if len(matches) > 1:
        return None, "多片时间重叠"
    if matches:
        seg = matches[0]
        offset = ts - seg["started_at"]
        if not 0 <= offset < seg["duration_sec"]:
            return None, "超出可播范围"
        return {
            **{k: seg[k] for k in ("session_index", "file_name", "segment_kind")},
            "media_source": "simulator",
            "offset_sec": offset,
        }, None
    # 模拟器切片未覆盖或无模拟器切片时，自动兜底检索已发布原始流分卷。
    if origin_volumes:
        ref, origin_reason = _locate_origin_volume(ts, origin_volumes)
        if ref is not None:
            return ref, None
        if not segments:
            return None, origin_reason
    if not segments or any(s["started_at"] is None for s in segments):
        return None, "没有可核实的录像位置"
    if ts < min(s["started_at"] for s in segments):
        return None, "录像开始前"
    if ts >= max(s["ended_at"] for s in segments):
        return None, "已验画面结束后"
    return None, "片间空档"


def _matches_user_key(rec: dict[str, Any], user_key: str, combo: _ComboState | None = None) -> bool:
    sender = rec.get("sender")
    if not isinstance(sender, dict):
        return False
    if user_key.startswith("wuid:"):
        wuid = combo.webcast_uid if combo else _clean_id(sender.get("webcast_uid"))
        return wuid == user_key[5:]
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
    sender = public_user(rec.get("sender"))
    if isinstance(sender, dict):
        for k in ("display_name", "nickname", "desensitized_nickname", "uid", "sec_uid", "webcast_uid"):
            if sender.get(k):
                parts.append(str(sender[k]))
    detail = rec.get("detail")
    if isinstance(detail, dict):
        for dk in ("gift_name", "mode_label", "battle_id"):
            if detail.get(dk):
                parts.append(str(detail[dk]))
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
        "sender": public_user(rec.get("sender")),
        "user_key": rec.get("_user_key"),
        "recipient": public_user(rec.get("recipient")),
        "content": rec.get("content"),
        "detail": rec.get("detail") or {},
        "gift_summary": gift_summary,
        "segment_ref": seg_ref,
        "position_unavailable_reason": reason,
    }


def _rank_score_text(entry: dict[str, Any]) -> str | None:
    for key in ("exactly_score", "score", "score_description"):
        val = entry.get(key)
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    return None


@dataclass
class _RankIdentity:
    """只在本场、本榜单的本次读取中使用。冲突一旦出现，后面的快照不能把它冲掉。"""

    uid: str | None = None
    sec_uid: str | None = None
    conflict: bool = False
    pay_grade_level: int | None = None
    fans_club_level: int | None = None
    nickname: str | None = None

    def include(self, row):
        uid, sec = _clean_id(row.get("uid")), _clean_id(row.get("sec_uid"))
        if (uid and self.uid and uid != self.uid) or (sec and self.sec_uid and sec != self.sec_uid):
            self.conflict = True
        self.uid = self.uid or uid
        self.sec_uid = self.sec_uid or sec
        if pay := _positive(row.get("pay_grade_level")):
            self.pay_grade_level = pay if self.pay_grade_level is None else max(self.pay_grade_level, pay)
        if fan := _positive(row.get("fans_club_level")):
            self.fans_club_level = fan if self.fans_club_level is None else max(self.fans_club_level, fan)
        if not self.conflict:
            if real := valid_name(row):
                self.nickname = real


def _rank_user_key(row, identity):
    if identity and identity.conflict:
        # 单场号已指向多个账号，不能再用它筛出混在一起的消息。
        return canonical_user_key({"uid": row.get("uid"), "sec_uid": row.get("sec_uid")})
    if row.get("webcast_uid"):
        return "wuid:" + row["webcast_uid"]
    return canonical_user_key(row)


def _rank_entries(entries, identities, source):
    """34/30 榜复用共享无冲突 webcast_uid 整合逻辑，兼容历史未合并旧档并执行跨快照身份/等级/真名回填。"""
    if source in ("audience34", "audience30"):
        source_rows = consolidate_rank_entries(entries, source=source, cross_identities=identities)
        owns_row = True
    else:
        source_rows = entries
        owns_row = False
    result = []
    for row in source_rows:
        if not isinstance(row, dict):
            continue
        wuid = _clean_id(row.get("webcast_uid"))
        identity = identities.get(wuid)
        item = row if owns_row else dict(row)
        item["webcast_uid"] = wuid
        item["uid"] = _clean_id(item.get("uid"))
        item["sec_uid"] = _clean_id(item.get("sec_uid"))
        is_anon = item.get("is_anonymous") is True
        item["is_anonymous"] = is_anon
        if isinstance(item.get("rank_hidden"), bool):
            rank_hid = item["rank_hidden"]
        else:
            rank_hid = bool(item.get("hidden") is True and not is_anonymous_or_mystery(item))
        item["rank_hidden"] = rank_hid
        item["hidden"] = bool(item.get("hidden") is True or rank_hid or is_anonymous_or_mystery(item))
        item["user_key"] = _rank_user_key(item, identity)
        result.append(public_user(item))
    return result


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
    archive_meta: dict[str, Any] | None = field(default=None, repr=False)
    has_directory: bool | None = field(default=None, repr=False)


@dataclass(slots=True)
class _ComboState:
    index: int
    effective_count: int
    diamond_unit: int | None
    webcast_uid: str | None
    gift: str
    end_count: int = 0
    frames: int = 1
    webcast_conflict: bool = False

    @property
    def diamonds(self):
        return (self.diamond_unit or 0) * self.effective_count

    def summary(self):
        return dict(effective_count=self.effective_count, diamond_unit=self.diamond_unit,
                    estimated_diamonds=None if self.diamond_unit is None else self.diamonds,
                    combo_finalized=bool(self.end_count), frame_count=self.frames, is_light_gift=False)


def _single_gift(rec):
    d = rec.get("detail") or {}
    light = rec["event_type"] == "light_gift"
    unit = _nonneg_int(d.get("diamond_count"))
    count = _light_gift_count(d) if light else _standard_gift_count(d)
    return dict(effective_count=count, diamond_unit=unit,
                estimated_diamonds=None if unit is None else unit * count,
                combo_finalized=light or _nonneg_int(d.get("repeat_end")) == 1,
                frame_count=1, is_light_gift=light)


def _empty_bucket(start):
    return dict(bucket_start=float(start), chat_count=0, gift_count=0, gift_diamonds=0,
                member_count=0, other_count=0, peak_room_members=None)


def _numeric_key(key):
    if key and key.startswith("uid:"):
        num = key[4:]
        if len(num) <= 20 and num.isascii() and num.isdecimal() and not num.startswith("0"):
            return int(num)
    return key


class _Full(Exception):
    pass


BLOCK = 512
MAX_LINE = 512 * 1024
READ_SCRATCH = 10 * 1024 * 1024  # 单请求临时计算上限（轻槽 4 并发 + 重槽 1 并发）


@dataclass(slots=True)
class _VisitorSource:
    db: sqlite3.Connection
    annual: bool
    target_id: str
    room_id: str

    def profiles_for_batch(self, raws: list[dict[str, Any]]) -> list[dict[str, Any] | None]:
        if self.annual:
            return lookup_session_profiles(self.db, self.room_id, raws)
        return profiles_for_batch(self.db, raws)

    def profile_for(self, raw: dict[str, Any]) -> dict[str, Any] | None:
        if self.annual:
            return lookup_session_profile(self.db, self.room_id, raw)
        return profile_for(self.db, raw)

    def list_visitors(self, *, limit: int, offset: int, count_hint: int | None) -> tuple[list[dict[str, Any]], int]:
        if self.annual:
            items, total = list_session_visitors(self.db, self.room_id, limit=limit, offset=offset)
            return items, (count_hint if count_hint is not None else total)
        total = count_hint
        if total is None:
            total = self.db.execute("SELECT count(*) FROM visitor").fetchone()[0]
        rows = self.db.execute("SELECT * FROM visitor ORDER BY id LIMIT ? OFFSET ?", (limit, offset))
        items = []
        for row in rows:
            item = as_profile(row)
            item["user_key"] = None if item.get("conflict") else canonical_user_key(item)
            items.append(item)
        return items, int(total)

    def list_visitors_by_ids(self, row_ids: list[int]) -> dict[int, dict[str, Any]]:
        if not row_ids:
            return {}
        if self.annual:
            return list_session_visitors_by_ids(self.db, self.room_id, row_ids)
        out: dict[int, dict[str, Any]] = {}
        for start in range(0, len(row_ids), 500):
            chunk = row_ids[start : start + 500]
            marks = ",".join("?" for _ in chunk)
            for row in self.db.execute(f"SELECT * FROM visitor WHERE id IN ({marks})", chunk):
                item = as_profile(row)
                item["user_key"] = None if item.get("conflict") else canonical_user_key(item)
                out[int(row["id"])] = item
        return out

    def iter_sort_rows(self, *, count_hint: int | None):
        """流式返回排序所需最小标识元组 (row_id, uid, sec_uid, webcast_uid, display_name, nickname) 与总数。"""
        if self.annual:
            it, total = iter_session_visitor_sort_rows(self.db, self.room_id)

            def _annual_gen():
                for rid, uid, sec, disp, nick in it:
                    yield rid, uid, sec, None, disp, nick

            return _annual_gen(), (count_hint if count_hint is not None else total)

        total = count_hint
        if total is None:
            total = self.db.execute("SELECT count(*) FROM visitor").fetchone()[0]

        def _book_gen():
            cur = self.db.cursor()
            cur.row_factory = None
            cur.execute(
                "SELECT id, uid, sec_uid, CASE WHEN wconflict=0 THEN webcast_uid END, "
                "CASE WHEN uid IS NULL AND sec_uid IS NULL THEN COALESCE(NULLIF(nickname,''), display_name) END "
                "FROM visitor ORDER BY id"
            )
            while True:
                batch = cur.fetchmany(8192)
                if not batch:
                    break
                for r in batch:
                    yield r[0], r[1], r[2], r[3], r[4], r[4]

        return _book_gen(), int(total)


class _ParsedRoomCache:
    """只保留偏移、精确键和增量统计。单场写锁只在只读请求间共享。"""

    def __init__(self, directory, reserve=None, *, target_id: str = "", room_id: str = ""):
        self.lock = threading.RLock()
        self.target_id = target_id
        self.room_id = room_id
        self.directory = directory
        self.reserve = reserve
        self.reserved = 0
        self.last_use = 0
        self.busy = 0
        self.live = False
        self.ranks = {}
        self.rank_bytes = {}
        self.latest_ranks: dict[str, tuple[tuple[int, int, int], dict[str, Any] | None]] = {}
        self.latest_rank_bytes: dict[str, int] = {}
        self.profile_version = self.visitor_page = None
        self.wuid_stamp = None
        self.wuid_map: dict[str, dict[str, Any]] = {}
        self.wuid_bytes = 0
        self.pinned_parts: dict[str, int] = {}
        self.activity_stamp = None
        self.activity_by_key: dict[str, dict[str, Any]] = {}
        self.activity_privacy_by_key: dict[str, dict[str, Any]] = {}
        self.activity_slot_keys: dict[int, set[str]] = {}
        self.activity_slot_count = 0
        self.activity_msg_inode = 0
        self.activity_msg_processed = 0
        self.activity_like_inode = 0
        self.activity_like_offset = 0
        self.activity_conflicted_wkeys: set[str] = set()
        self.activity_rank_stamps: tuple[Any, ...] = ()
        self.activity_ranked_slots: list[dict[str, Any]] = []
        self.activity_givers_applied: dict[str, tuple[int, int]] = {}
        self.activity_wuid_bridged: set[str] = set()
        self.activity_bytes = 0
        self.sorted_visitors_cache = None
        self.sorted_visitors_bytes = 0
        self.retired = set()
        self.profiles = {}
        self.profile_sizes = {}
        self.enriched = {}
        self.profile_bytes = self.visitor_bytes = self.projecting = 0
        self.pk_stamp = None
        self.pk_inode = 0
        self.pk_offset = 0
        self.pk_projector: IncrementalPkProjector | None = None
        self.pk_bytes = 0
        self._reset(directory, None)

    def _reset(self, directory, path):
        self.directory, self.messages_path = directory, path
        self.messages_inode = self.messages_size = self.messages_mtime_ns = self.messages_offset = 0
        self.collected_count = self.corrupt_lines_skipped = 0
        self.trailing_partial_skipped = self.incomplete = False
        self.offsets, self.types = array("Q"), array("B")
        self.sequences, self.times = array("I"), array("d")
        self.blocks = []
        self.type_counts = dict.fromkeys(ALL_EVENT_TYPES, 0)
        self.seen_ids, self.member_user_keys, self.gift_sender_keys = set(), set(), set()
        self.combo_groups, self.representatives = {}, {}
        self.givers, self.top = {}, None
        self.light_gift_count = self.light_gift_diamonds = self.std_diamonds = 0
        self.first_msg_ts = self.last_msg_ts = None
        self.trend = {60: {}, 300: {}}
        self.cached_trend = {}
        self.search_key = self.page = None
        self.search_dirty = set()
        self.hits = array("I")
        self.searched = self.key_bytes = self.other_bytes = self.page_bytes = 0
        self.latest_ranks.clear()
        self.latest_rank_bytes.clear()
        self.wuid_stamp = None
        self.wuid_map.clear()
        self.wuid_bytes = 0
        self.activity_stamp = None
        self.activity_by_key.clear()
        self.activity_privacy_by_key.clear()
        self.activity_slot_keys.clear()
        self.activity_slot_count = 0
        self.activity_msg_inode = 0
        self.activity_msg_processed = 0
        self.activity_like_inode = 0
        self.activity_like_offset = 0
        self.activity_conflicted_wkeys.clear()
        self.activity_rank_stamps = ()
        self.activity_ranked_slots.clear()
        self.activity_givers_applied.clear()
        self.activity_wuid_bridged.clear()
        self.activity_bytes = 0
        self.sorted_visitors_cache = None
        self.sorted_visitors_bytes = 0
        self.pk_stamp = None
        self.pk_inode = 0
        self.pk_offset = 0
        self.pk_projector = None
        self.pk_bytes = 0
        self.allowance = 0

    @property
    def has_partial_line_skipped(self):
        return self.trailing_partial_skipped or self.corrupt_lines_skipped > 0

    @contextmanager
    def pin_parts(self, *names: str):
        for name in names:
            self.pinned_parts[name] = self.pinned_parts.get(name, 0) + 1
        try:
            yield
        finally:
            for name in names:
                cnt = self.pinned_parts.get(name, 0) - 1
                if cnt > 0:
                    self.pinned_parts[name] = cnt
                else:
                    self.pinned_parts.pop(name, None)

    def _is_pinned(self, name: str) -> bool:
        return self.pinned_parts.get(name, 0) > 0

    def size(self):
        return (sum(sys.getsizeof(o) for o in (self.offsets, self.types, self.times, self.sequences, self.hits,
                self.seen_ids, self.member_user_keys, self.gift_sender_keys, self.combo_groups,
                self.representatives, self.givers, self.search_dirty)) + self.key_bytes + self.other_bytes + self.page_bytes
                + len(self.blocks) * 768 + sum(map(len, self.trend.values())) * 640
                + sum(self.rank_bytes.values()) + sum(self.latest_rank_bytes.values())
                + sum(v[2] for v in self.enriched.values())
                + self.profile_bytes + self.visitor_bytes + self.wuid_bytes
                + self.activity_bytes + self.sorted_visitors_bytes
                + self.pk_bytes + self.projecting + 8192
                + sum(len(rows) * 384 for rows, _ in self.cached_trend.values()))

    def trim_idle(self):
        """调用方已持读层总锁且本场无在用请求。只释放可按页重建的展示数据。"""
        self.trim_unpinned(1 << 60)
        for rank in self.ranks.values():
            rank.stopped_at = None
        self.reserved = self.size()

    def trim_unpinned(self, target_release: int) -> int:
        """在持总锁且由当前占有者调用时，按优先级释放本房当前未 pin 的可重建闲置子缓存，返回实际释放字节数。"""
        if target_release <= 0:
            return 0
        before = self.size()

        def _freed() -> int:
            return max(0, before - self.size())

        if not self._is_pinned("page") and (self.page is not None or self.page_bytes):
            self.page = None
            self.page_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("visitor_page") and (self.visitor_page is not None or self.visitor_bytes):
            self.visitor_page = None
            self.visitor_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("sorted_visitors") and (self.sorted_visitors_cache is not None or self.sorted_visitors_bytes):
            self.sorted_visitors_cache = None
            self.sorted_visitors_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("enriched") and self.enriched:
            self.enriched.clear()
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("rank_selected"):
            for source, rank in self.ranks.items():
                if rank.selected is not None or "selected" in rank.view_bytes:
                    rank.selected = None
                    if released := rank.view_bytes.pop("selected", 0):
                        self.rank_bytes[source] = max(0, self.rank_bytes.get(source, 0) - released)
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("wuid_map") and (self.wuid_map or self.wuid_bytes):
            self.wuid_stamp = None
            self.wuid_map.clear()
            self.wuid_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("pk_records") and (self.pk_projector is not None or self.pk_bytes):
            self.pk_stamp = None
            self.pk_inode = 0
            self.pk_offset = 0
            self.pk_projector = None
            self.pk_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("activity") and (self.activity_by_key or self.activity_bytes):
            self.activity_stamp = None
            self.activity_by_key.clear()
            self.activity_privacy_by_key.clear()
            self.activity_slot_keys.clear()
            self.activity_slot_count = 0
            self.activity_msg_inode = 0
            self.activity_msg_processed = 0
            self.activity_like_inode = 0
            self.activity_like_offset = 0
            self.activity_conflicted_wkeys.clear()
            self.activity_rank_stamps = ()
            self.activity_ranked_slots.clear()
            self.activity_givers_applied.clear()
            self.activity_wuid_bridged.clear()
            self.activity_bytes = 0
            if not self._is_pinned("sorted_visitors"):
                self.sorted_visitors_cache = None
                self.sorted_visitors_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("cached_trend") and (self.cached_trend or self.top is not None):
            self.cached_trend.clear()
            self.top = None
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("profiles") and (self.profiles or self.profile_bytes):
            self.profiles.clear()
            self.profile_sizes.clear()
            self.profile_bytes = 0
            if _freed() >= target_release:
                return _freed()

        if not self._is_pinned("latest_ranks") and (self.latest_ranks or self.latest_rank_bytes):
            self.latest_ranks.clear()
            self.latest_rank_bytes.clear()
            if _freed() >= target_release:
                return _freed()

        return _freed()

    def _charge(self, additional):
        if additional <= 0:
            return
        if self.reserve and additional > self.allowance:
            batch = max(65536, additional)
            if self.reserve(self, self.size() + batch):
                self.allowance = batch
            elif batch > additional and self.reserve(self, self.size() + additional):
                self.allowance = additional
            else:
                self.allowance = 0
                raise _Full
        self.allowance -= additional

    @staticmethod
    def _growth(keys):
        # CPython set 在填充到 3/5 时扩容。预留增长而不是给每类键划死额度。
        n = len(keys) + 1
        slots = max(8, (keys.__sizeof__() - set().__sizeof__()) // 16)
        if n * 5 < (slots - 1) * 3:
            return 0
        return 16 * ((1 << (n * (2 if n > 50000 else 4)).bit_length()) - slots)

    def _ingest_record(self, rec, offset=0):
        etype = rec["event_type"]
        mid = message_key(etype, rec.get("message_id"))
        if mid is not None and mid in self.seen_ids:
            self.collected_count += 1
            return
        stamp = float(rec["received_at"])
        sender = rec.get("sender") or {}
        key = canonical_user_key(sender) if etype in ("member", "gift") else None
        person = _numeric_key(key)
        keys = self.member_user_keys if etype == "member" else self.gift_sender_keys
        new_key = bool(key and person not in keys)
        charge = (sys.getsizeof(mid) if mid is not None else 0) + (sys.getsizeof(person) if new_key else 0)
        if isinstance(mid, tuple):
            charge += sys.getsizeof(mid[1])
        growth = (self._growth(self.seen_ids) if mid is not None else 0) + (self._growth(keys) if new_key else 0)
        i = len(self.offsets)
        detail = rec.get("detail") or {}
        extra = 0
        if etype == "gift":
            gid = _pos_int(detail.get("group_id"))
            group = (key, detail.get("gift_id"), gid) if gid else i
            if group not in self.combo_groups:
                extra = (768 + sys.getsizeof(key) + sys.getsizeof(rec.get("content") or detail.get("gift_name"))
                         + sys.getsizeof(sender.get("webcast_uid")))
            if key and key not in self.givers:
                extra += 1280 + sum(map(sys.getsizeof, sender.values()))
        # 只在分配边界检查真实容量。为数组扩容和新桶留余量。
        alloc = sum((i // 16 + 10) * a.itemsize for a in (self.offsets, self.times, self.types, self.sequences)
                    if a.__sizeof__() <= 64 + i * a.itemsize)
        self._charge(charge + growth + extra + alloc + (768 if i % BLOCK == 0 else 0) +
                     640 * sum(int(stamp // span) * span not in buckets for span, buckets in self.trend.items()))
        self.key_bytes += charge
        self.other_bytes += extra
        if mid is not None:
            self.seen_ids.add(mid)
        if new_key:
            keys.add(person)
        self.sequences.append(self.collected_count)
        self.collected_count += 1
        self.offsets.append(offset)
        self.types.append(TYPE_CODE[etype])
        self.times.append(stamp)
        if not i % BLOCK:
            self.blocks.append([stamp, stamp, [0] * len(ALL_EVENT_TYPES), 0])
        block = self.blocks[-1]
        block[0] = min(block[0], stamp)
        block[1] = max(block[1], stamp)
        block[2][TYPE_CODE[etype]] += 1
        self.type_counts[etype] += 1
        self.first_msg_ts = stamp if self.first_msg_ts is None else min(self.first_msg_ts, stamp)
        self.last_msg_ts = stamp if self.last_msg_ts is None else max(self.last_msg_ts, stamp)
        self.page = None
        self.page_bytes = 0
        self.cached_trend.clear()
        if etype == "gift":
            self._gift(i, group, rec, key)
        else:
            amount = 0
            if etype == "light_gift":
                self.light_gift_count += 1
                amount = _single_gift(rec)["estimated_diamonds"] or 0
                self.light_gift_diamonds += amount
            self._bucket(i, etype, amount, _nonneg_int(detail.get("member_count")))

    def _bucket(self, i, kind, diamonds, members=None, delta=1):
        for span, buckets in self.trend.items():
            start = int(self.times[i] // span) * span
            if start not in buckets:
                buckets[start] = _empty_bucket(start)
            row = buckets[start]
            if kind in ("chat", "emoji_chat"):
                row["chat_count"] += 1
            elif kind == "member":
                row["member_count"] += 1
                if members is not None:
                    row["peak_room_members"] = max(row["peak_room_members"] or 0, members)
            elif kind in ("gift", "light_gift"):
                row["gift_count"] += delta
                row["gift_diamonds"] += diamonds * delta
                if delta < 0 and not any(row[k] for k in ("chat_count", "gift_count", "member_count", "other_count")):
                    del buckets[start]
            else:
                row["other_count"] += 1

    def _gift(self, i, group, rec, key):
        detail, sender = rec.get("detail") or {}, rec.get("sender") or {}
        wuid = _clean_id(sender.get("webcast_uid"))
        unit, count = _nonneg_int(detail.get("diamond_count")), _standard_gift_count(detail)
        end = _nonneg_int(detail.get("repeat_end")) == 1
        combo = self.combo_groups.get(group)
        giver = self.givers.get(key)
        old = 0
        if combo is None:
            combo = _ComboState(i, count, unit, wuid, rec.get("content") or detail.get("gift_name") or "礼物")
            self.combo_groups[group] = combo
            if key:
                if not giver:
                    giver = self.givers[key] = dict(estimated_diamonds=0, gift_count=0, gifts={})
                giver["gift_count"] += 1
        else:
            previous_index = combo.index
            old = combo.diamonds
            self._bucket(combo.index, "gift", old, delta=-1)
            self.blocks[combo.index // BLOCK][3] -= 1
            self.representatives.pop(combo.index)
            if wuid and not combo.webcast_conflict:
                if combo.webcast_uid and combo.webcast_uid != wuid:
                    combo.webcast_conflict = True
                    combo.webcast_uid = None
                else:
                    combo.webcast_uid = wuid
            combo.frames += 1
            if unit is not None:
                combo.diamond_unit = unit
            if self.times[i] > self.times[combo.index] or (end and self.times[i] == self.times[combo.index]):
                combo.index = i
                combo.gift = rec.get("content") or detail.get("gift_name") or "礼物"
            if self.search_key and self.search_key[2] and self.searched:
                # 尚未搜索的行会由下面的增量游标访问，不为每一帧另留脏标记。
                if previous_index < self.searched:
                    self.search_dirty.add(previous_index)
                if combo.index < self.searched:
                    self.search_dirty.add(combo.index)
        if end:
            combo.end_count = max(combo.end_count, count)
        combo.effective_count = combo.end_count or max(combo.effective_count, count)
        self.representatives[combo.index] = combo
        self.blocks[combo.index // BLOCK][3] += 1
        self.std_diamonds += combo.diamonds - old
        self._bucket(combo.index, "gift", combo.diamonds)
        if giver:
            giver["estimated_diamonds"] += combo.diamonds - old
            giver["gifts"][group] = combo
            giver["user"] = sender
            self.top = None

    def standard_gift_diamonds(self):
        return self.std_diamonds

    def build_top_gifters(self, limit=20):
        if self.top is None:
            winners = heapq.nlargest(limit, self.givers.items(), key=lambda pair: (
                pair[1]["estimated_diamonds"], pair[1]["gift_count"], pair[1]["user"].get("nickname") or ""))
            self.top = [dict(public_user(g["user"]), rank=idx + 1, user_key=key,
                             estimated_diamonds=g["estimated_diamonds"], gift_count=g["gift_count"],
                             top_gift_name=max(g["gifts"].values(), key=lambda combo: combo.diamonds).gift)
                        for idx, (key, g) in enumerate(winners)]
        return self.top

    def build_buckets(self, bucket_sec):
        if bucket_sec not in self.cached_trend:
            buckets = self.trend[bucket_sec]
            if not buckets:
                return []
            left, right = min(buckets), max(buckets)
            starts = (range(left, right + bucket_sec, bucket_sec) if (right-left)//bucket_sec < MAX_DENSE_BUCKETS
                      else sorted(buckets))
            self._charge(len(starts) * 384)
            rows = [buckets[b].copy() if b in buckets else _empty_bucket(b) for b in starts]
            self.cached_trend[bucket_sec] = (rows, self.build_highlights(rows, bucket_sec))
        return self.cached_trend[bucket_sec][0]

    def sync_messages(self, directory):
        path = directory / MESSAGES_FILE
        try:
            stat = path.stat()
        except FileNotFoundError:
            if not directory.is_dir():
                raise
            if self.messages_path:
                self._reset(directory, None)
            return
        if (self.messages_path == path and stat.st_ino == self.messages_inode
                and stat.st_size == self.messages_size and stat.st_mtime_ns == self.messages_mtime_ns
                and not self.incomplete):
            return
        if self.messages_path != path or stat.st_ino != self.messages_inode or (
                stat.st_size <= self.messages_size and not self.incomplete) or stat.st_size < self.messages_offset:
            self._reset(directory, path)
        self.messages_inode, self.messages_size = stat.st_ino, stat.st_size
        self.messages_mtime_ns = stat.st_mtime_ns
        self.trailing_partial_skipped = self.incomplete = False
        with path.open("rb") as stream:
            stream.seek(self.messages_offset)
            while stream.tell() < stat.st_size:
                line = stream.readline(min(MAX_LINE + 1, stat.st_size - stream.tell()))
                if len(line) > MAX_LINE:
                    self.incomplete = True
                    break
                if not line.endswith(b"\n"):
                    self.trailing_partial_skipped = True
                    break
                rec = parse_line(line)
                if rec is not None:
                    try:
                        self._ingest_record(rec, self.messages_offset)
                    except _Full:
                        self.incomplete = True
                        break
                elif line.strip():
                    self.corrupt_lines_skipped += 1
                self.messages_offset = stream.tell()

    def _record(self, stream, i):
        stream.seek(self.offsets[i])
        rec = parse_line(stream.readline(MAX_LINE + 1))
        if not rec:
            raise OSError("读取时消息档案已变化")
        rec["_seq"] = self.sequences[i]
        rec["_user_key"] = canonical_user_key(rec.get("sender"))
        return rec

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


    def _search(self, stream, needle, user, collapse):
        key = needle, user, collapse
        if key != self.search_key:
            self.hits = array("I")
            self.searched = 0
            self.search_dirty = set()
            self.search_key = key

        def matches(i):
            combo = self.representatives.get(i) if collapse else None
            if collapse and self.types[i] == TYPE_CODE["gift"] and not combo:
                return False
            rec = self._record(stream, i)
            return (not user or _matches_user_key(rec, user, combo)) and (not needle or _matches_query(rec, needle))

        for i in self.search_dirty:
            if i >= self.searched:
                continue
            pos = bisect_left(self.hits, i)
            if pos < len(self.hits) and self.hits[pos] == i:
                self.hits.pop(pos)
            if matches(i):
                self.hits.insert(pos, i)
        self.search_dirty.clear()
        for i in range(self.searched, len(self.offsets)):
            if matches(i):
                self._charge(5)
                self.hits.append(i)
            self.searched = i + 1
        return self.hits

    def _select(self, stream, types, collapse, needle, user, start, end, reverse, limit, offset):
        eligible = {TYPE_CODE[k] for k in (types if types is not None else ALL_EVENT_TYPES)}
        gift = TYPE_CODE["gift"]
        left = start if start is not None else float("-inf")
        right = end if end is not None else float("inf")
        chosen, total = [], 0
        if needle or user:
            hits = self._search(stream, needle, user, collapse)
            user_counts = [0] * len(ALL_EVENT_TYPES) if user else None
            indices = reversed(hits) if reverse else hits
            for i in indices:
                if not left <= self.times[i] < right:
                    continue
                tcode = self.types[i]
                if user_counts is not None:
                    user_counts[tcode] += 1
                if tcode in eligible:
                    if offset <= total < offset + limit:
                        chosen.append(i)
                    total += 1
            counts_map = (
                {etype: user_counts[TYPE_CODE[etype]] for etype in ALL_EVENT_TYPES}
                if user_counts is not None
                else None
            )
            return chosen, total, counts_map
        blocks = range(len(self.blocks))
        for b in reversed(blocks) if reverse else blocks:
            low, high, counts, folded = self.blocks[b]
            if high < left or low >= right:
                continue
            count = sum(folded if collapse and k == gift else counts[k] for k in eligible)
            if not count:
                continue
            if left <= low and high < right and (total + count <= offset or len(chosen) == limit):
                total += count
                continue
            block = range(b * BLOCK, min((b + 1) * BLOCK, len(self.offsets)))
            for i in reversed(block) if reverse else block:
                k = self.types[i]
                if k not in eligible or not left <= self.times[i] < right:
                    continue
                if collapse and k == gift and i not in self.representatives:
                    continue
                if offset <= total < offset + limit:
                    chosen.append(i)
                total += 1
        return chosen, total, None

    def messages(self, segments, types, collapse, needle, user, start, end, order, limit, offset, *, origin_volumes=None):
        args = (frozenset(types) if types is not None else None, collapse, needle, user, start, end, order, limit, offset)
        if not self.messages_path or not self.offsets:
            return [], 0, (dict.fromkeys(ALL_EVENT_TYPES, 0) if user else None)
        if self.page and self.page[0] == args:
            raw, total, user_type_counts = self.page[1:]
        else:
            raw = []
            size = 0
            with self.messages_path.open("rb") as stream:
                selected, total, user_type_counts = self._select(
                    stream, types, collapse, needle, user, start, end,
                    order == "desc", limit, offset,
                )
                for i in selected:
                    rec = self._record(stream, i)
                    combo = self.representatives.get(i) if collapse else None
                    gift = combo.summary() if combo else (
                        _single_gift(rec) if rec["event_type"] in ("gift", "light_gift") else None)
                    size += stream.tell() - self.offsets[i]
                    if size > 2 * 1024 * 1024:
                        raise _Full
                    raw.append((rec, gift))
            self.page_bytes = 0
            self.page = None
            self._charge(size * 4 + len(raw) * 3000)
            self.page_bytes = size * 4 + len(raw) * 3000
            self.page = args, raw, total, user_type_counts
        return [
            _public_message(rec, gift, _locate_segment(rec["received_at"], segments, origin_volumes))
            for rec, gift in raw
        ], total, user_type_counts



def _stamp(path):
    try:
        stat = path.stat()
        return stat.st_ino, stat.st_size, stat.st_mtime_ns
    except FileNotFoundError:
        return 0, 0, 0


class _RankIndex:
    """历史只存行偏移、涉及的身份与差异摘要。末版和最近回看的版本各留一份。"""
    def __init__(self, directory, source):
        self.source = source
        hist_name, latest_name = _RANK_FILES[source]
        self.history = directory / hist_name
        self.latest = directory / latest_name
        self.side = directory / MILESTONES
        self.hstamp = self.lstamp = self.sstamp = None
        self.offset = self.side_offset = 0
        self.offsets, self.identities, self.affected = {}, {}, {}
        self.keyframes: dict[int, int] = {}
        self.is_delta: set[int] = set()
        self._tail_compact: list[dict[str, Any]] | None = None
        self._tail_kf_seq: int | None = None
        self.timeline, self.latest_data = [], {}
        self.last = self.selected = None
        self.milestones, self.supplements = [], []
        self.seen = set()
        self.dirty = set()
        self.view_bytes = {}
        self.supplement_dirty = True
        self.pending = False
        self.stopped_at = None
        self.side_bytes = self.side_lines = 0
        self.side_blocked = None

    def _read_raw_line(self, seq, *, stream=None):
        offset = self.offsets[seq]
        if offset is None:
            data = self.latest_data
            return dict(data, observed_at=data.get("last_changed_at", data.get("last_checked_at")),
                        observed_at_bj=data.get("last_checked_at_bj"))
        if stream is not None:
            stream.seek(offset)
            return json.loads(stream.readline(8 * 1024 * 1024))
        with self.history.open("rb") as fh:
            fh.seek(offset)
            return json.loads(fh.readline(8 * 1024 * 1024))

    def _read(self, seq, *, stream=None, raw_cache=None):
        if raw_cache is not None and seq in raw_cache:
            return raw_cache[seq]
        offset = self.offsets[seq]
        if offset is None:
            data = self.latest_data
            hydrated = [
                hydrate_rank_entry(e, source=self.source)
                for e in (data.get("entries") or ())
                if isinstance(e, dict)
            ]
            out = dict(
                data,
                entries=hydrated,
                observed_at=data.get("last_changed_at", data.get("last_checked_at")),
                observed_at_bj=data.get("last_checked_at_bj"),
            )
            if raw_cache is not None:
                raw_cache[seq] = out
            return out
        if seq not in self.is_delta:
            raw = self._read_raw_line(seq, stream=stream)
            _, hydrated = decode_rank_record(raw, None, source=self.source)
            out = {**raw, "entries": hydrated}
            if raw_cache is not None:
                raw_cache[seq] = out
            return out
        kf_seq = self.keyframes.get(seq)
        if kf_seq is None:
            raise ValueError("榜单增量缺少关键帧索引")
        chain = [s for s in sorted(self.offsets) if kf_seq <= s <= seq and self.offsets.get(s) is not None]
        with ExitStack() as stack:
            fh = stream
            if fh is None:
                fh = stack.enter_context(self.history.open("rb"))
            prev_compact = None
            last_out = None
            for step_seq in chain:
                raw = self._read_raw_line(step_seq, stream=fh)
                prev_compact, hydrated = decode_rank_record(raw, prev_compact, source=self.source)
                last_out = {**raw, "entries": hydrated}
                if raw_cache is not None:
                    raw_cache[step_seq] = last_out
            if last_out is None:
                raise ValueError("榜单增量重放结果为空")
            return last_out

    def _include(self, data, offset, cache):
        rows = data["entries"]
        if len(rows) > 2000:
            raise _Full
        seq = int(data.get("change_seq") or len(self.offsets) + 1)
        if not 0 < seq < 2**32:
            raise ValueError("榜单版本号无效")
        # 先为本版的新键、关联序号和时间线预留。失败时上个完整偏移和待更新版本都不变。
        growth = 800 if seq not in self.offsets else 0
        keys = {}
        for row in rows:
            if isinstance(row, dict) and (wuid := _clean_id(row.get("webcast_uid"))):
                keys.setdefault(wuid, []).append(row)
        for wuid, changes in keys.items():
            if wuid not in self.identities:
                growth += 640 + sys.getsizeof(wuid) + sys.getsizeof(changes[0].get("sec_uid"))
            if wuid not in self.affected or not self.affected[wuid] or self.affected[wuid][-1] != seq:
                growth += 5
        self._reserve(cache, growth)
        self.offsets[seq] = offset
        self.dirty.add(seq)
        for wuid, changes in keys.items():
            if wuid not in self.identities:
                self.identities[wuid] = _RankIdentity()
                self.affected[wuid] = array("I")
            identity = self.identities[wuid]
            conflicted = identity.conflict
            for row in changes:
                identity.include(row)
            if not conflicted and identity.conflict:
                self.dirty.update(self.affected[wuid])
            if not self.affected[wuid] or self.affected[wuid][-1] != seq:
                self.affected[wuid].append(seq)

    def _view(self, cache, name, rows):
        size = sum(2200 + sum(map(sys.getsizeof, row.values())) for row in rows if isinstance(row, dict))
        delta = size - self.view_bytes.get(name, 0)
        if name == "selected":
            with cache.pin_parts("rank_selected"):
                self._reserve(cache, delta)
        else:
            self._reserve(cache, delta)
        self.view_bytes[name] = size

    def _build(self, seq, previous, *, stream=None, raw_cache=None, prev_entries=None):
        raw = self._read(seq, stream=stream, raw_cache=raw_cache)
        if prev_entries is None and previous is not None:
            prev_entries = _rank_entries(
                self._read(previous, stream=stream, raw_cache=raw_cache)["entries"],
                self.identities,
                self.source,
            )
        entries = _rank_entries(raw["entries"], self.identities, self.source)
        rows, added, moved = _compute_rank_diff(prev_entries, entries, source=self.source)
        item = dict(change_seq=seq, observed_at=raw.get("observed_at"), observed_at_bj=raw.get("observed_at_bj"),
                    capture_phase=raw.get("capture_phase") or "live")
        snap = dict(item, entries=rows)
        if self.source == "thousand":
            snap["groups"] = raw.get("groups") or []
        else:
            snap.update(platform_total=raw.get("platform_total"), has_more=raw.get("has_more"))
        return snap, dict(item, entry_count=len(rows), added_count=added, moved_count=moved), entries

    def _reserve(self, cache, extra):
        if extra > 0:
            cache._charge(extra)
        cache.rank_bytes[self.source] = cache.rank_bytes.get(self.source, 4096) + extra

    def _update(self, hs, ls, cache):
        dirty = self.dirty
        if ls[1] > 2 * 1024 * 1024:
            raise _Full
        if ls != self.lstamp:
            latest = _read_json_safe(self.latest) or {}
            if not isinstance(latest.get("entries", []), list) or len(latest.get("entries", [])) > 2000:
                raise _Full
            self._view(cache, "latest", latest.get("entries", []))
            self.latest_data = latest
        raw_cache: dict[int, dict[str, Any]] = {}
        # T93 / T137：单次打开 history.jsonl 完成关键帧＋增量解码、增量扫描与脏版本滚动差分。
        with ExitStack() as stack:
            stream = None
            if hs[1] > self.offset and self.history.is_file():
                stream = stack.enter_context(self.history.open("rb"))
                stream.seek(self.offset)
                rolling_compact = self._tail_compact
                rolling_kf_seq = self._tail_kf_seq
                while stream.tell() < hs[1]:
                    line_offset = stream.tell()
                    line = stream.readline(min(hs[1] - line_offset, 2 * 1024 * 1024 + 1))
                    if len(line) > 2 * 1024 * 1024:
                        raise _Full
                    if not line.endswith(b"\n"):
                        break
                    try:
                        data = json.loads(line)
                        if isinstance(data, dict) and (isinstance(data.get("entries"), list) or is_delta_record(data)):
                            raw_len = len(data["ops"]) if is_delta_record(data) else len(data["entries"])
                            if raw_len > 2000:
                                raise _Full
                            seq = int(data.get("change_seq") or len(self.offsets) + 1)
                            compact_rows, hydrated_rows = decode_rank_record(data, rolling_compact, source=self.source)
                            hydrated_data = {**data, "entries": hydrated_rows}
                            self._include(hydrated_data, line_offset, cache)
                            if is_delta_record(data):
                                if rolling_kf_seq is None:
                                    raise ValueError("榜单增量缺少前置关键帧")
                                self.is_delta.add(seq)
                                self.keyframes[seq] = rolling_kf_seq
                            else:
                                self.is_delta.discard(seq)
                                rolling_kf_seq = seq
                                self.keyframes[seq] = seq
                            rolling_compact = compact_rows
                            raw_cache[seq] = hydrated_data
                    except (ValueError, TypeError):
                        pass
                    self.offset = stream.tell()
                    self._tail_compact = rolling_compact
                    self._tail_kf_seq = rolling_kf_seq
            latest_seq = int(self.latest_data.get("change_seq") or 1)
            if isinstance(self.latest_data.get("entries"), list) and latest_seq > max(self.offsets, default=0):
                self._include(self.latest_data, None, cache)
            if dirty:
                ordered = sorted(self.offsets)
                keep = {item["change_seq"]: item for item in self.timeline}
                self.selected = None
                self._view(cache, "selected", [])
                if stream is None and any(self.offsets.get(s) is not None for s in ordered) and self.history.is_file():
                    stream = stack.enter_context(self.history.open("rb"))
                prev_seq_built: int | None = None
                prev_entries_built: list[dict[str, Any]] | None = None
                for i, seq in enumerate(ordered):
                    previous = ordered[i - 1] if i else None
                    if seq in dirty or previous in dirty:
                        reuse_prev = prev_entries_built if (previous is not None and previous == prev_seq_built) else None
                        snap, keep[seq], curr_entries = self._build(
                            seq,
                            previous,
                            stream=stream,
                            raw_cache=raw_cache,
                            prev_entries=reuse_prev,
                        )
                        prev_seq_built = seq
                        prev_entries_built = curr_entries
                        if seq == ordered[-1]:
                            self._view(cache, "last", snap["entries"])
                            self.last = snap
                    else:
                        prev_seq_built = None
                        prev_entries_built = None
                self.timeline = [keep[seq] for seq in ordered]
                dirty.clear()
        self.hstamp, self.lstamp = hs, ls

    def _clear_side(self, cache):
        self._reserve(cache, -self.side_bytes)
        self.milestones.clear()
        self.seen.clear()
        self.side_offset = self.side_bytes = self.side_lines = 0
        self.sstamp = None
        self.supplements = []
        cache.enriched.pop("milestones", None)

    def _read_side(self, meta, cache):
        committed = meta.get("milestone_length", 0)
        proof = meta.get("milestone_stamp")
        stamp = (meta.get("visitor_generation"), committed, proof, meta.get("milestone_count", 0))
        actual = _stamp(self.side) if committed else (0, 0, 0)
        self.pending = bool(meta.get("visitor_pending") or meta.get("visitor_incomplete"))
        if self.side_blocked == (stamp, actual):
            self.pending = True
            return False
        if committed and (not stamp[0] or not isinstance(proof, list) or len(proof) != 3
                          or proof[1] != committed or actual[0] != proof[0] or actual[1] < committed
                          or (actual[1] == committed and actual[2] != proof[2])
                          or self.side.resolve() != self.side):
            self._clear_side(cache)
            self.pending = True
            return False
        if stamp == self.sstamp:
            return False
        if self.sstamp and (stamp[0] != self.sstamp[0] or committed <= self.side_offset
                            or not self.sstamp[2] or proof[0] != self.sstamp[2][0]):
            self._clear_side(cache)
        self.side_blocked = None
        if committed:
            with self.side.open("rb") as stream:
                stream.seek(self.side_offset)
                while stream.tell() < committed:
                    raw = stream.readline(min(MAX_LINE, committed - stream.tell()))
                    record = json.loads(raw) if raw.endswith(b"\n") else None
                    if not isinstance(record, dict) or not isinstance(record.get("milestone_no"), str):
                        raise ValueError("补录行不完整")
                    key = message_key("thousand_milestone", record.get("message_id"))
                    if key is None or key not in self.seen:
                        growth = 2100 + sum(map(sys.getsizeof, record.values()))
                        self._reserve(cache, growth)
                        self.side_bytes += growth
                        if key is not None:
                            self.seen.add(key)
                        self.milestones.append(record)
                    self.side_offset = stream.tell()
                    self.side_lines += 1
        if self.side_lines != stamp[3]:
            raise ValueError("补录行数与摘要不符")
        self.sstamp = stamp
        return True

    def _supplement(self):
        http = (self.last or {}).get("entries", [])
        # 两个账号键、冲突集合、单场号及归一化行按 1.5 KiB/人预留，字符串复用原行。
        if (len(http) + len(self.milestones)) * 1536 > READ_SCRATCH:
            raise _Full
        # 只复制补录涉及的单场号。身份历史本身不受 WS 临时冲突影响。
        identities = {}
        for item in self.milestones:
            if wuid := account(item.get("webcast_uid")):
                if wuid not in identities:
                    old = self.identities.get(wuid)
                    identities[wuid] = replace(old) if old else _RankIdentity()
                identities[wuid].include(item)
        keys, conflicts = {}, set()
        records = [*http, *self.milestones]
        normalized = []
        for row in records:
            uid, sec, w = account(row.get("uid"), True), account(row.get("sec_uid")), account(row.get("webcast_uid"))
            identity = identities.get(w)
            if identity and identity.conflict:
                w = None
            elif identity:
                uid = uid or account(identity.uid, True)
                sec = sec or account(identity.sec_uid)
            if uid and sec:
                for a, b in ((("uid", uid), sec), (("sec", sec), uid)):
                    if keys.setdefault(a, b) != b:
                        conflicts.add(a)
            normalized.append((uid, sec, w))
        added, known = [], set()
        for index, (uid, sec, w) in enumerate(normalized):
            if uid and not sec and ("uid", uid) not in conflicts:
                sec = keys.get(("uid", uid))
            if sec and not uid and ("sec", sec) not in conflicts:
                uid = keys.get(("sec", sec))
            ids = {(kind, val) for kind, val in (("uid", uid), ("sec", sec), ("wuid", w))
                   if val and (kind, val) not in conflicts}
            if not ids:
                continue
            if index >= len(http) and not ids.intersection(known):
                item = public_user(records[index])
                item.update(online=None, score=None, exactly_score=None, rank=None, supplement_source="ws_milestone",
                            user_key=_rank_user_key(item, identities.get(account(item.get("webcast_uid")))))
                added.append(item)
            known.update(ids)
        self.supplements = added

    def read(self, cache, meta, seq=None):
        hs, ls = _stamp(self.history), _stamp(self.latest)
        if self.hstamp and (hs[0] != self.hstamp[0] or hs[1] < self.offset
                            or hs != self.hstamp and hs[1] == self.hstamp[1]):
            cache.rank_bytes.pop(self.source, None)
            self.__init__(self.history.parent, self.source)
        changed = hs != self.hstamp or ls != self.lstamp
        if self.stopped_at == (hs, ls, meta.get("milestone_stamp"), seq):
            raise _Full
        if changed:
            self._update(hs, ls, cache)
            self.supplement_dirty = True
        if self.source == "thousand" and seq is None:
            try:
                if self._read_side(meta, cache) or self.supplement_dirty:
                    if self.milestones:
                        self._supplement()
                    else:
                        self.supplements = []
                    # HTTP 追平后不会再调用 _enrich，更新时就释放上次补录的投影。
                    cache.enriched.pop("milestones", None)
                    self.supplement_dirty = False
            except (OSError, ValueError, _Full):
                # 副档损坏或内存不足不影响 HTTP 榜单。相同坏版本不会每次刷新重读。
                self._clear_side(cache)
                self.pending = True
                self.side_blocked = ((meta.get("visitor_generation"), meta.get("milestone_length", 0),
                                      meta.get("milestone_stamp"), meta.get("milestone_count", 0)), _stamp(self.side))
        snap = self.last
        if seq is not None:
            if seq not in self.offsets:
                raise ControlError("rank_snapshot_not_found", "找不到指定的榜单历史快照", 404)
            if not snap or seq != snap["change_seq"]:
                if not self.selected or self.selected["change_seq"] != seq:
                    previous = max((s for s in self.offsets if s < seq), default=None)
                    selected = self._build(seq, previous, raw_cache={})[0]
                    self._view(cache, "selected", selected["entries"])
                    self.selected = selected
                snap = self.selected
        return snap

def _is_heavy_message_query(self, target_id, room_id, *, q=None, user_key=None, **_kwargs):
    return bool((q and str(q).strip()) or (user_key and str(user_key).strip()))


def _read_batch(method=None, *, is_heavy=None):
    def decorate(fn):
        @wraps(fn)
        def read(self, *args, **kwargs):
            sem = self._heavy_readers if (is_heavy and is_heavy(self, *args, **kwargs)) else self._light_readers
            with sem:
                self._request.pinned = []
                try:
                    return fn(self, *args, **kwargs)
                except (sqlite3.Error, _Full):
                    raise ControlError("room_index_pending", "房间索引资源暂不足，已保留进度", 503) from None
                finally:
                    with self._lock:
                        for item in self._request.pinned:
                            item.busy -= 1
                            item.last_use = self.clock()
                            if not item.busy:
                                item.reserved = item.size()
                                item.allowance = 0
                                self._release_books(item)
                        self._request.pinned = []
        return read
    return decorate(method) if method is not None else decorate


class CompanionRoomReader:
    """只读访问场次原档与台账，必要时从已封口游客文件重建可丢弃的私有索引。"""

    def __init__(self, runtime: Any, *, max_cached_rooms: int = 8, clock=time.time):
        self.runtime = runtime
        self.max_cached_rooms = min(8, max(1, int(max_cached_rooms)))
        self.clock = clock
        self._lock = threading.RLock()
        self._cache: OrderedDict[tuple[str, str], _ParsedRoomCache] = OrderedDict()
        self._history = OrderedDict()
        self._last_list = 0
        # 拆分为轻查询槽（4 并发）与重扫描槽（1 并发），隔离关键词/按人全文搜索，不饿死摘要/榜单/普通分页。
        self._light_readers = threading.BoundedSemaphore(4)
        self._heavy_readers = threading.BoundedSemaphore(1)
        self._request = threading.local()
        # T136：总读预算放宽至 256 MiB（保持 300 秒空闲释放、本房未 pin 子缓存自回收与单请求触顶不锁死整场）。
        self.budget = 256 * 1024 * 1024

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
        if candidate.name != COMPANION_SUBDIR or candidate.parent.parent.name.casefold() == "_录制中":
            return None
        for root in roots:
            try:
                resolved_root = root.resolve()
                if not resolved_root.is_dir():
                    continue
                if candidate.parent.parent.parent == resolved_root and recording_archive.stable(candidate):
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

    def _room_source(self, db, rows):
        """只定位同场目录和摘要。榜单、游客无需触发消息计数或录像查询。"""
        latest = next((r for r in rows if r["session_key"] == r["target_session"]), rows[0])
        target_id = latest["target_id"]
        room_id = latest["room_id"]
        roots = self._candidate_roots(db, target_id, room_id)

        formal_candidates: list[Path] = []
        for r in rows:
            safe = self._safe_dir(r["directory"], roots)
            if safe is not None:
                formal_candidates.append(safe)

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

        chosen_dir = next((path for path in formal_candidates if path.is_dir()), None)
        if chosen_dir is None and formal_candidates:
            chosen_dir = formal_candidates[0]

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
        if meta and meta.get("visitor_generation") and not any(
            r["anchor_uid"] == meta.get("anchor_uid") and r["session_key"] == meta.get("session_key")
            and meta.get("room_id") == room_id for r in rows
        ):
            raise ControlError("path_forbidden", "伴随档案与本场台账不符", 403)
        return latest, anchor_uid, chosen_dir, chosen_root, is_live, meta

    def _build_room_identity(self, db, rows: list[Any], *, count=True) -> RoomIdentity:
        latest, anchor_uid, chosen_dir, chosen_root, is_live, meta = self._room_source(db, rows)
        target_id, room_id = latest["target_id"], latest["room_id"]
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
        if chosen_dir and count:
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
            archive_meta=None if count else meta,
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

    def _resolve_source(self, target_id, room_id):
        with self._require_store().read_snapshot() as db:
            _, _, directory, _, live, meta = self._room_source(db, self._query_room_rows(db, target_id, room_id))
        return directory, live, meta or {}

    def _resolve_room(self, target_id: str, room_id: str) -> tuple[RoomIdentity, list[dict[str, Any]], list[dict[str, Any]]]:
        store = self._require_store()
        with store.read_snapshot() as db:
            rows = self._query_room_rows(db, target_id, room_id)
            ident = self._build_room_identity(db, rows, count=False)
            uid = next((r["anchor_uid"] for r in rows if r["anchor_uid"]), rows[0]["target_anchor_uid"])
            segments = playback.room_segments(db, target_id, room_id, uid)
            origin_volumes = playback.room_origin_volumes(db, target_id, room_id, uid)
        return ident, segments, origin_volumes

    def retire_book(self, key, path):
        with self._lock:
            item = self._cache.get(key)
            if item and item.busy:
                item.retired.add(path)
                return
            remove_book(path)

    @staticmethod
    def _release_books(entry):
        for path in tuple(entry.retired):
            try:
                remove_book(path)
                entry.retired.remove(path)
            except OSError:
                pass

    def _drop(self, key):
        entry = self._cache.pop(key)
        self._release_books(entry)

    def release_idle(self):
        with self._lock:
            now = self.clock()
            if now - self._last_list >= 300:
                self._history.clear()
            for key, item in list(self._cache.items()):
                if not item.busy and now - item.last_use >= 300:
                    self._drop(key)

    def _reserve(self, owner, needed):
        with self._lock:
            # 使用中的页在最后一个请求退出前始终计费。
            others = [(k, e) for k, e in self._cache.items() if e is not owner]
            total = needed + sum(e.reserved for _, e in others)
            # 先还闲置展示页，再按最近使用顺序淘汰冷场。活跃场保留精确索引。
            for _, other in others:
                if total <= self.budget:
                    break
                if not other.busy:
                    before = other.reserved
                    other.trim_idle()
                    total -= before - other.reserved
            for key, other in others:
                if total <= self.budget:
                    break
                if not other.busy and not other.live:
                    self._drop(key)
                    total -= other.reserved
            # T93：若仍超预算，允许淘汰空闲超过 60 秒的冷置 live 槽（busy==0）。
            now = self.clock()
            for key, other in others:
                if total <= self.budget:
                    break
                if key in self._cache and not other.busy and other.live and now - other.last_use >= 60.0:
                    self._drop(key)
                    total -= other.reserved
            # T136：若仍超预算，回收本房当前请求未 pin 的可重建闲置子缓存。
            if total > self.budget:
                freed = owner.trim_unpinned(total - self.budget)
                if freed > 0:
                    needed = max(0, needed - freed)
                    total -= freed
            if total > self.budget:
                # 极端触顶仅令当前重请求降级，绝不将超限 needed 写入 owner.reserved 污染账本。
                owner.reserved = min(owner.reserved, owner.size())
                return False
            owner.reserved = needed
            return True

    def _get_room_cache_slot(self, target_id, room_id, directory, live=False):
        key = target_id, room_id
        with self._lock:
            self.release_idle()
            entry = self._cache.get(key)
            if entry and entry.directory != directory:
                if entry.busy:
                    raise _Full
                self._drop(key)
                entry = None
            if entry is None:
                if len(self._cache) >= self.max_cached_rooms:
                    victim = next((k for k, v in self._cache.items() if not v.busy and not v.live), None)
                    if victim is None:
                        now = self.clock()
                        victim = next(
                            (k for k, v in self._cache.items() if not v.busy and v.live and now - v.last_use >= 60.0),
                            None,
                        )
                    if victim is None:
                        raise _Full
                    self._drop(victim)
                entry = _ParsedRoomCache(directory, self._reserve, target_id=target_id, room_id=room_id)
                if not self._reserve(entry, entry.size()):
                    raise _Full
                self._cache[key] = entry
            self._cache.move_to_end(key)
            entry.last_use = self.clock()
            entry.live = live
            if entry not in self._request.pinned:
                entry.busy += 1
                self._request.pinned.append(entry)
            return entry

    @contextmanager
    def _profiles(self, entry, meta):
        token = (meta or {}).get("visitor_generation")
        if not token:
            yield None
            return
        try:
            path = book_path(self.runtime.config.data_dir, token)
        except ValueError:
            yield None
            return
        if path.is_file():
            with closing(connect(path, readonly=True)) as db:
                db.execute("BEGIN")
                row = db.execute("SELECT state FROM progress WHERE id=1").fetchone()
                if not row or json.loads(row[0]).get("owner") != [meta["anchor_uid"], meta["room_id"]]:
                    yield None
                    return
                yield _VisitorSource(db, False, entry.target_id, entry.room_id)
            return
        if not meta.get("visitors_sealed"):
            yield None
            return
        # T95：已封口历史场次直接读自然年观众索引库（必要时从 visitors.jsonl 惰性自愈），绝不创建 .read.sqlite3。
        source = entry.directory / VISITORS
        expected_stamp = meta.get("visitor_stamp")
        if source.is_file() and expected_stamp is not None:
            if list(_stamp(source)) != expected_stamp or source.resolve() != source:
                yield None
                return
        try:
            year_path = ensure_session_indexed(
                self.runtime.config.data_dir,
                target_id=entry.target_id,
                room_id=entry.room_id,
                anchor_uid=meta.get("anchor_uid"),
                anchor_nickname=meta.get("nickname"),
                session_started_at=meta.get("started_at"),
                visitor_generation=token,
                visitors_path=source,
            )
        except (OSError, ValueError, sqlite3.Error):
            raise _Full from None
        if not year_path or not year_path.is_file():
            yield None
            return
        with closing(connect_year(year_path, readonly=True)) as db:
            db.execute("BEGIN")
            yield _VisitorSource(db, True, entry.target_id, entry.room_id)

    def _profile_version(self, entry, meta):
        version = (meta.get("visitor_generation"), meta.get("visitor_sources"), meta.get("visitor_stamp"),
                   meta.get("visitors_sealed"), meta.get("visitor_pending"), meta.get("visitor_incomplete"))
        if version != entry.profile_version:
            # 游客源进度变化时清空单页资料缓存（现由 profiles_for_batch 一次批量回源），确保直播中实名/等级升级与冲突检测即时生效。
            entry.profiles.clear()
            entry.profile_sizes.clear()
            entry.enriched.clear()
            entry.visitor_page = None
            entry.sorted_visitors_cache = None
            entry.wuid_stamp = None
            entry.wuid_map.clear()
            entry.profile_bytes = entry.visitor_bytes = entry.sorted_visitors_bytes = entry.wuid_bytes = 0
            entry.profile_version = version

    def _ensure_wuid_map(
        self,
        entry: _ParsedRoomCache,
        directory: Path | None,
        meta: dict[str, Any] | None,
        *,
        needed: set[str] | None = None,
    ) -> dict[str, dict[str, Any]]:
        """T138/T136：已封口历史场次仅在实际遇到缺失 uid/sec_uid 的蒙面/匿名 wuid 时懒读 visitors.jsonl 构建内存映射。

        预算充裕时全量缓存供后续翻页 O(1) 复用；预算极紧放不下全量映射时自动降级为仅返回本次 needed 集合，
        避免因单条蒙面行将整页消息或轻查询拖垮为 503。
        """
        if not directory or not meta or not meta.get("visitors_sealed"):
            return {}
        source = directory / VISITORS
        actual = _stamp(source)
        if actual == (0, 0, 0):
            return {}
        expected_stamp = meta.get("visitor_stamp")
        if expected_stamp is not None and list(actual) != expected_stamp:
            return {}
        try:
            if source.resolve() != source:
                return {}
        except OSError:
            return {}
        if entry.wuid_stamp == actual:
            return entry.wuid_map

        def _merge_wuid_entry(target: dict[str, dict[str, Any]], wuid: str, item: dict[str, Any]) -> None:
            if item.get("wconflict"):
                target[wuid] = {"wconflict": True}
                return
            uid = account(item.get("uid"), True)
            sec_uid = account(item.get("sec_uid"))
            prev = target.get(wuid)
            if prev is not None:
                if prev.get("wconflict"):
                    return
                if (uid and prev.get("uid") and uid != prev["uid"]) or (
                    sec_uid and prev.get("sec_uid") and sec_uid != prev["sec_uid"]
                ):
                    target[wuid] = {"wconflict": True}
                    return
            disp = item.get("display_name", item.get("nickname"))
            nick = item.get("nickname")
            target[wuid] = {
                "uid": uid,
                "sec_uid": sec_uid,
                "webcast_uid": wuid,
                "display_name": disp,
                "nickname": nick,
                "mystery_man": item.get("mystery_man"),
                "fans_club_level": _positive(item.get("fans_club_level")),
                "pay_grade_level": _positive(item.get("pay_grade_level")),
                "hidden": item.get("hidden"),
                "rank_hidden": item.get("rank_hidden"),
                "is_anonymous": item.get("is_anonymous"),
                "placeholder_privacy": item.get("placeholder_privacy"),
                "conflict": bool(item.get("conflict")),
                "wconflict": False,
            }

        wmap: dict[str, dict[str, Any]] | None = {}
        partial: dict[str, dict[str, Any]] = {}
        proj_added = 0
        with entry.pin_parts("wuid_map"):
            try:
                with source.open("rb") as fh:
                    for raw_line in fh:
                        line = raw_line.strip()
                        if not line:
                            continue
                        try:
                            item = json.loads(line)
                        except ValueError:
                            continue
                        if not isinstance(item, dict):
                            continue
                        wuid = account(item.get("webcast_uid"))
                        if not wuid:
                            continue
                        if needed is not None and wuid in needed:
                            _merge_wuid_entry(partial, wuid, item)
                        if wmap is not None:
                            _merge_wuid_entry(wmap, wuid, item)
                            if len(wmap) % 512 == 0:
                                est_now = len(wmap) * 512
                                delta = est_now - (entry.wuid_bytes + proj_added)
                                if delta > 0:
                                    try:
                                        entry._charge(delta)
                                        entry.projecting += delta
                                        proj_added += delta
                                    except _Full:
                                        wmap = None
                                        if proj_added:
                                            entry.projecting = max(0, entry.projecting - proj_added)
                                            proj_added = 0
                                        if not needed:
                                            return {}
                if wmap is not None:
                    est_final = len(wmap) * 512
                    delta = est_final - (entry.wuid_bytes + proj_added)
                    if delta > 0:
                        try:
                            entry._charge(delta)
                            entry.projecting += delta
                            proj_added += delta
                        except _Full:
                            wmap = None
                if wmap is not None:
                    entry.wuid_map = wmap
                    entry.wuid_bytes = len(wmap) * 512
                    entry.wuid_stamp = actual
                    return wmap
                return partial
            except OSError:
                return {}
            finally:
                if proj_added:
                    entry.projecting = max(0, entry.projecting - proj_added)

    @contextmanager
    def _lookup(self, entry, meta):
        self._profile_version(entry, meta)
        with ExitStack() as stack:
            database = []
            batch_cache: dict[tuple[Any, Any, Any], Any] = {}

            def ensure_db():
                if not database:
                    database.append(stack.enter_context(self._profiles(entry, meta)))
                return database[0]

            def remember(key, user):
                batch_cache[key] = user
                if key not in entry.profiles and len(entry.profiles) < 256:
                    size = 768 + sum(map(sys.getsizeof, key)) + sum(map(sys.getsizeof, (user or {}).values()))
                    with entry.pin_parts("profiles"):
                        entry._charge(size)
                    entry.profile_bytes += size
                    entry.profile_sizes[key] = size
                    entry.profiles[key] = user

            def prefetch(raws):
                missing_keys = []
                missing_raws = []
                seen = set()
                for raw in raws:
                    if not isinstance(raw, dict):
                        continue
                    key = tuple(raw.get(k) for k in ("uid", "sec_uid", "webcast_uid"))
                    if key in entry.profiles or key in batch_cache or key in seen:
                        continue
                    seen.add(key)
                    missing_keys.append(key)
                    missing_raws.append(raw)
                if not missing_raws:
                    return
                src = ensure_db()
                if not src:
                    return
                batch = src.profiles_for_batch(missing_raws)
                wmap: dict[str, dict[str, Any]] | None = None
                needed_wuids: set[str] | None = None
                for key, raw, user in zip(missing_keys, missing_raws, batch):
                    if user is None and src.annual:
                        wuid = account(raw.get("webcast_uid"))
                        if wuid:
                            if wmap is None:
                                needed_wuids = {
                                    w
                                    for r, u in zip(missing_raws, batch)
                                    if u is None and (w := account(r.get("webcast_uid")))
                                }
                                wmap = self._ensure_wuid_map(entry, entry.directory, meta, needed=needed_wuids)
                            user = wmap.get(wuid)
                    remember(key, user)

            def find(raw):
                key = tuple(raw.get(k) for k in ("uid", "sec_uid", "webcast_uid"))
                if key in entry.profiles:
                    return entry.profiles[key]
                if key in batch_cache:
                    return batch_cache[key]
                src = ensure_db()
                if not src:
                    return None
                user = src.profile_for(raw)
                if user is None and src.annual:
                    wuid = account(raw.get("webcast_uid"))
                    if wuid:
                        wmap = self._ensure_wuid_map(entry, entry.directory, meta, needed={wuid})
                        user = wmap.get(wuid)
                remember(key, user)
                return user

            find.prefetch = prefetch
            yield find

    @staticmethod
    def _safe_key(key, raw, user):
        if user and user.get("conflict"):
            return None
        if user and user.get("wconflict") and str(key).startswith("wuid:"):
            return canonical_user_key({"uid": raw.get("uid"), "sec_uid": raw.get("sec_uid")})
        return key

    def _enrich(self, entry, meta, items, view=None):
        if not items or not meta or not meta.get("visitor_generation"):
            return items
        with entry.pin_parts("profiles", "wuid_map"):
            with self._lookup(entry, meta) as find:
                if view:
                    cached = entry.enriched.get(view)
                    if cached and cached[0] is items:
                        return cached[1]
                    entry.enriched.pop(view, None)
                find.prefetch(items)
                output = []
                proj_added = 0
                try:
                    for raw in items:
                        user = find(raw)
                        item = public_user(raw, user)
                        item["user_key"] = self._safe_key(item.get("user_key"), raw, user)
                        if view:
                            # 原行、账号与现场名共享，只另存本次投影的字典及补齐值。
                            growth = sys.getsizeof(item) + 16 + sum(sys.getsizeof(v) for k, v in item.items()
                                                                    if raw.get(k) is not v)
                            entry._charge(growth)
                            entry.projecting += growth
                            proj_added += growth
                        output.append(item)
                    if view:
                        entry.enriched[view] = items, output, proj_added
                    return output
                finally:
                    if proj_added:
                        entry.projecting = max(0, entry.projecting - proj_added)

    def _read_rank_latest_only(
        self,
        entry: _ParsedRoomCache,
        directory: Path,
        source: str,
        meta: dict[str, Any] | None,
    ) -> tuple[Any, dict[str, Any] | None]:
        """T136：冷开时仅读取轻量 *_latest.json 获取末版条目与人数；若该榜已在内存解析则复用 _RankIndex 保持跨快照冲突口径一致。"""
        if source in entry.ranks:
            idx, snap = self._rank(entry, source, meta)
            return ("hist", idx.hstamp, idx.lstamp, idx.sstamp), snap
        hist_name, latest_name = _RANK_FILES[source]
        latest_path = directory / latest_name
        lstamp = _stamp(latest_path)
        if lstamp == (0, 0, 0):
            entry.latest_ranks.pop(source, None)
            entry.latest_rank_bytes.pop(source, None)
            # 仅当 latest.json 缺失而 history.jsonl 存在时（如最小合成档案）回退全量读。
            if (directory / hist_name).is_file():
                idx, snap = self._rank(entry, source, meta)
                return ("hist", idx.hstamp, idx.lstamp, idx.sstamp), snap
            return ("none",), None

        cached = entry.latest_ranks.get(source)
        if cached and cached[0] == lstamp:
            return ("latest", lstamp), cached[1]
        if lstamp[1] > 2 * 1024 * 1024:
            raise _Full
        latest_data = _read_json_safe(latest_path)
        if not isinstance(latest_data, dict):
            return ("latest", lstamp), None
        raw_entries = latest_data.get("entries")
        if not isinstance(raw_entries, list):
            raw_entries = []
        if len(raw_entries) > 2000:
            raise _Full
        hydrated = [
            hydrate_rank_entry(row, source=source)
            for row in raw_entries
            if isinstance(row, dict)
        ]
        entries = _rank_entries(hydrated, {}, source)
        snap = {
            "change_seq": int(latest_data.get("change_seq") or 1),
            "observed_at": latest_data.get("last_changed_at", latest_data.get("last_checked_at")),
            "observed_at_bj": latest_data.get("last_checked_at_bj"),
            "capture_phase": latest_data.get("capture_phase") or "live",
            "entries": entries,
        }
        est = 256 + sum(1024 + sum(map(sys.getsizeof, r.values())) for r in entries)
        old_bytes = entry.latest_rank_bytes.get(source, 0)
        with entry.pin_parts("latest_ranks"):
            if est > old_bytes:
                entry._charge(est - old_bytes)
        entry.latest_ranks[source] = (lstamp, snap)
        entry.latest_rank_bytes[source] = est
        return ("latest", lstamp), snap

    def _rank(self, entry, source, meta, seq=None):
        if source not in entry.ranks:
            entry.ranks[source] = _RankIndex(entry.directory, source)
        index = entry.ranks[source]
        try:
            snap = index.read(entry, meta or {}, seq)
        except _Full:
            # 压力下相同请求不自动重复冷扫。保留游标，源变化或释放缓存后再试。
            index.stopped_at = (_stamp(index.history), _stamp(index.latest), (meta or {}).get("milestone_stamp"), seq)
            raise
        return index, snap

    @staticmethod
    def _identity_keys(user: dict[str, Any] | None) -> list[str]:
        if not isinstance(user, dict):
            return []
        keys: list[str] = []
        if uid := _clean_id(user.get("uid")):
            keys.append(f"uid:{uid}")
        if sec := _clean_id(user.get("sec_uid")):
            keys.append(f"sec:{sec}")
        if wuid := _clean_id(user.get("webcast_uid")):
            keys.append(f"wuid:{wuid}")
        if not keys:
            nick = str(user.get("nickname") or user.get("display_name") or "").strip()
            if nick:
                keys.append(f"nick:{nick}")
        return keys

    @staticmethod
    def _empty_activity() -> dict[str, Any]:
        return {
            "gift_diamonds": 0,
            "gift_count": 0,
            "thousand_rank": None,
            "thousand_milestone": False,
            "audience34_rank": None,
            "chat_count": 0,
            "last_interaction_at": None,
            "last_rank_at": None,
            "last_active_at": None,
            "is_active": False,
        }

    def _ensure_activity_index(
        self, entry: _ParsedRoomCache, directory: Path, meta: dict[str, Any] | None
    ) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]], dict[str, Any]]:
        """按文件戳惰性聚合单场游客活跃度与醒目标（供 T119 排序/筛选与 T121 信息卡复用）。"""
        try:
            entry.sync_messages(directory)
        except OSError:
            entry._reset(directory, None)
            raise _Full from None
        like_path = directory / LIKE_VISITORS_FILE
        like_stamp = _stamp(like_path)
        snaps: dict[str, Any] = {}
        rank_stamps = []
        with entry.pin_parts("latest_ranks"):
            for source in ("thousand", "audience34", "audience30"):
                rstamp, snap = self._read_rank_latest_only(entry, directory, source, meta)
                rank_stamps.append(rstamp)
                snaps[source] = snap
            stamp = (
                entry.messages_inode,
                entry.messages_size,
                entry.messages_mtime_ns,
                like_stamp,
                tuple(rank_stamps),
            )
            if entry.activity_stamp == stamp:
                return entry.activity_by_key, entry.activity_privacy_by_key, snaps

            conflicted_wkeys = {
                f"wuid:{w}"
                for idx in entry.ranks.values()
                for w, rec in idx.identities.items()
                if rec.conflict
            }
            need_full_reset = (
                entry.activity_stamp is None
                or entry.messages_inode != entry.activity_msg_inode
                or len(entry.offsets) < entry.activity_msg_processed
                or (like_stamp[0] != entry.activity_like_inode and entry.activity_like_offset > 0)
                or like_stamp[1] < entry.activity_like_offset
                or conflicted_wkeys != entry.activity_conflicted_wkeys
            )
            if need_full_reset:
                index: dict[str, dict[str, Any]] = {}
                privacy_by_key: dict[str, dict[str, Any]] = {}
                slot_keys: dict[int, set[str]] = {}
                slot_count = 0
                ranked_slots: list[dict[str, Any]] = []
                givers_applied: dict[str, tuple[int, int]] = {}
                wuid_bridged: set[str] = set()
                msg_start = 0
                like_start = 0
                ranks_dirty = True
            else:
                index = entry.activity_by_key
                privacy_by_key = entry.activity_privacy_by_key
                slot_keys = entry.activity_slot_keys
                slot_count = entry.activity_slot_count
                ranked_slots = entry.activity_ranked_slots
                givers_applied = entry.activity_givers_applied
                wuid_bridged = entry.activity_wuid_bridged
                msg_start = entry.activity_msg_processed
                like_start = entry.activity_like_offset
                ranks_dirty = tuple(rank_stamps) != entry.activity_rank_stamps

            touched_slots: dict[int, dict[str, Any]] = {}
            proj_added = 0

            def _touch(slot: dict[str, Any]) -> None:
                touched_slots[id(slot)] = slot

            def _charge_progress(force: bool = False) -> int:
                nonlocal proj_added
                est = slot_count * 512 + len(index) * 96 + len(privacy_by_key) * 160
                delta = est - (entry.activity_bytes + proj_added)
                if (force and delta > 0) or delta >= 65536:
                    entry._charge(delta)
                    entry.projecting += delta
                    proj_added += delta
                return est

            def _record_privacy(keys: list[str], obj: Any) -> None:
                if not isinstance(obj, dict) or not keys:
                    return
                is_pp = obj.get("placeholder_privacy") is True
                is_rh = obj.get("rank_hidden") is True
                is_anon = obj.get("is_anonymous") is True
                is_mm = obj.get("mystery_man") == 2 and not isinstance(obj.get("mystery_man"), bool)
                if not (is_pp or is_rh or is_anon or is_mm):
                    return
                for k in keys:
                    if k in conflicted_wkeys and any(not other.startswith("wuid:") for other in keys):
                        continue
                    flags = privacy_by_key.get(k)
                    if flags is None:
                        flags = {}
                        privacy_by_key[k] = flags
                    if is_pp:
                        flags["placeholder_privacy"] = True
                    if is_rh:
                        flags["rank_hidden"] = True
                        flags.pop("is_anonymous", None)
                    elif is_anon and not flags.get("rank_hidden"):
                        flags["is_anonymous"] = True
                    if is_mm:
                        flags["mystery_man"] = 2

            def _slots_conflict(a_id: int, b_id: int) -> bool:
                ak = slot_keys.get(a_id, set())
                bk = slot_keys.get(b_id, set())
                for prefix in ("uid:", "sec:"):
                    au = {x for x in ak if x.startswith(prefix)}
                    bu = {x for x in bk if x.startswith(prefix)}
                    if au and bu and au != bu:
                        return True
                return False

            def _get_slot(raw_keys: list[str]) -> dict[str, Any] | None:
                nonlocal slot_count
                if not raw_keys:
                    return None
                # 已知冲突的 webcast_uid 在有强键时不参与关联，防止跨人串算活跃度。
                strong = [k for k in raw_keys if not k.startswith("wuid:")]
                keys = [k for k in raw_keys if not (k in conflicted_wkeys and strong)]
                if not keys:
                    return None
                slot = None
                for k in keys:
                    if k in index:
                        slot = index[k]
                        break
                if slot is None:
                    slot = {
                        "gift_diamonds": 0,
                        "gift_count": 0,
                        "thousand_rank": None,
                        "thousand_milestone": False,
                        "audience34_rank": None,
                        "chat_count": 0,
                        "last_interaction_at": None,
                        "last_rank_at": None,
                        "last_active_at": None,
                        "is_active": False,
                    }
                    slot_keys[id(slot)] = set()
                    slot_count += 1
                    if slot_count % 512 == 0:
                        _charge_progress()
                sid = id(slot)
                for k in keys:
                    existing = index.get(k)
                    if existing is not None and existing is not slot:
                        eid = id(existing)
                        if _slots_conflict(sid, eid):
                            continue
                        slot["gift_diamonds"] = max(slot["gift_diamonds"], existing["gift_diamonds"])
                        slot["gift_count"] = max(slot["gift_count"], existing["gift_count"])
                        slot["thousand_milestone"] = bool(slot["thousand_milestone"] or existing["thousand_milestone"])
                        if existing["thousand_rank"] is not None:
                            slot["thousand_rank"] = (
                                existing["thousand_rank"]
                                if slot["thousand_rank"] is None
                                else min(slot["thousand_rank"], existing["thousand_rank"])
                            )
                        if existing["audience34_rank"] is not None:
                            slot["audience34_rank"] = (
                                existing["audience34_rank"]
                                if slot["audience34_rank"] is None
                                else min(slot["audience34_rank"], existing["audience34_rank"])
                            )
                        slot["chat_count"] += existing["chat_count"]
                        if existing["last_interaction_at"] is not None:
                            slot["last_interaction_at"] = max(
                                slot["last_interaction_at"] or 0.0, existing["last_interaction_at"]
                            )
                        if existing["last_rank_at"] is not None:
                            slot["last_rank_at"] = max(slot["last_rank_at"] or 0.0, existing["last_rank_at"])
                        moved = slot_keys.pop(eid, set())
                        for alias in moved:
                            index[alias] = slot
                        slot_keys[sid].update(moved)
                        for r_idx, r_slot in enumerate(ranked_slots):
                            if r_slot is existing:
                                ranked_slots[r_idx] = slot
                        slot_count = max(1, slot_count - 1)
                    else:
                        index[k] = slot
                        slot_keys[sid].add(k)
                _touch(slot)
                return slot

            with entry.pin_parts("activity", "wuid_map"):
                try:
                    # 1. 增量同步已折叠连击的送礼统计（givers）
                    for gkey, ginfo in entry.givers.items():
                        pair = (int(ginfo.get("estimated_diamonds") or 0), int(ginfo.get("gift_count") or 0))
                        if givers_applied.get(gkey) == pair:
                            continue
                        slot = _get_slot([gkey])
                        if slot is not None:
                            slot["gift_diamonds"] = max(slot["gift_diamonds"], pair[0])
                            slot["gift_count"] = max(slot["gift_count"], pair[1])
                        givers_applied[gkey] = pair

                    # 2. T141：仅增量扫描新增尾部的消息行，顺序读取避免逐行重复 seek
                    total_offsets = len(entry.offsets)
                    if entry.messages_path and msg_start < total_offsets and entry.messages_path.is_file():
                        try:
                            offsets = entry.offsets
                            with entry.messages_path.open("rb") as stream:
                                cur_pos = offsets[msg_start]
                                stream.seek(cur_pos)
                                for i in range(msg_start, total_offsets):
                                    target_off = offsets[i]
                                    if cur_pos != target_off:
                                        stream.seek(target_off)
                                        cur_pos = target_off
                                    raw_line = stream.readline(MAX_LINE + 1)
                                    cur_pos += len(raw_line)
                                    rec = parse_line(raw_line)
                                    if not rec:
                                        raise OSError("读取时消息档案已变化")
                                    etype = rec.get("event_type")
                                    sender = rec.get("sender")
                                    keys = self._identity_keys(sender)
                                    if not keys:
                                        continue
                                    _record_privacy(keys, sender)
                                    slot = _get_slot(keys)
                                    if slot is None:
                                        continue
                                    raw_ts = rec.get("received_at")
                                    ts = float(raw_ts) if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool) and math.isfinite(raw_ts) else 0.0
                                    if ts > 0 and (slot["last_interaction_at"] is None or ts > slot["last_interaction_at"]):
                                        slot["last_interaction_at"] = ts
                                    if etype in ("chat", "emoji_chat", "fansclub", "social"):
                                        slot["chat_count"] += 1
                                    elif etype == "thousand_milestone":
                                        slot["thousand_milestone"] = True
                        except OSError:
                            entry._reset(directory, None)
                            raise _Full from None

                    # 3. 增量追尾扫描点赞游客文件（like_visitors.jsonl）
                    new_like_offset = like_start
                    if like_path.is_file() and like_stamp[1] > like_start:
                        try:
                            with like_path.open("rb") as stream:
                                if like_start > 0:
                                    stream.seek(like_start)
                                while True:
                                    pos_before = stream.tell()
                                    raw_line = stream.readline(MAX_LINE + 1)
                                    if not raw_line:
                                        break
                                    if len(raw_line) > MAX_LINE or not raw_line.endswith(b"\n"):
                                        stream.seek(pos_before)
                                        break
                                    new_like_offset = stream.tell()
                                    try:
                                        row = json.loads(raw_line)
                                    except ValueError:
                                        continue
                                    if not isinstance(row, dict):
                                        continue
                                    user_obj = row.get("user") if isinstance(row.get("user"), dict) else row
                                    keys = self._identity_keys(user_obj)
                                    _record_privacy(keys, user_obj)
                                    slot = _get_slot(keys)
                                    raw_ts = row.get("observed_at")
                                    if raw_ts is None:
                                        raw_ts = row.get("received_at")
                                    ts = float(raw_ts) if isinstance(raw_ts, (int, float)) and not isinstance(raw_ts, bool) and math.isfinite(raw_ts) else 0.0
                                    if slot is not None and ts > 0 and (
                                        slot["last_interaction_at"] is None or ts > slot["last_interaction_at"]
                                    ):
                                        slot["last_interaction_at"] = ts
                        except OSError:
                            pass

                    # 4. 仅在三榜最新榜变化时局部刷新上榜名次（O(上榜人数 <= 200)，绝不触发全量重扫）
                    if ranks_dirty:
                        for old_slot in ranked_slots:
                            old_slot["thousand_rank"] = None
                            old_slot["audience34_rank"] = None
                            old_slot["last_rank_at"] = None
                            _touch(old_slot)
                        ranked_slots = []
                        ranked_seen: set[int] = set()
                        for source in ("thousand", "audience34", "audience30"):
                            snap = snaps.get(source)
                            if not isinstance(snap, dict):
                                continue
                            obs = snap.get("observed_at")
                            obs_ts = float(obs) if isinstance(obs, (int, float)) and not isinstance(obs, bool) and math.isfinite(obs) and obs > 0 else None
                            for pos, row in enumerate(snap.get("entries") or (), start=1):
                                if not isinstance(row, dict):
                                    continue
                                keys = self._identity_keys(row)
                                _record_privacy(keys, row)
                                slot = _get_slot(keys)
                                if slot is None:
                                    continue
                                if id(slot) not in ranked_seen:
                                    ranked_seen.add(id(slot))
                                    ranked_slots.append(slot)
                                rank_num = _parse_rank_num(row.get("rank")) or pos
                                if source == "thousand":
                                    slot["thousand_rank"] = (
                                        rank_num if slot["thousand_rank"] is None else min(slot["thousand_rank"], rank_num)
                                    )
                                elif source == "audience34":
                                    slot["audience34_rank"] = (
                                        rank_num if slot["audience34_rank"] is None else min(slot["audience34_rank"], rank_num)
                                    )
                                if obs_ts is not None and (slot["last_rank_at"] is None or obs_ts > slot["last_rank_at"]):
                                    slot["last_rank_at"] = obs_ts

                    # 4.5 T138：已封口历史场次若存在未桥接纯 wuid: 活跃槽，按需懒读 visitors.jsonl 桥接到强键。
                    if meta and meta.get("visitors_sealed"):
                        pure_wuids: set[str] = set()
                        for ks in slot_keys.values():
                            if not any(k.startswith(("uid:", "sec:")) for k in ks):
                                for k in ks:
                                    if k.startswith("wuid:") and k not in conflicted_wkeys and k[5:] not in wuid_bridged:
                                        pure_wuids.add(k[5:])
                        if pure_wuids:
                            wmap = self._ensure_wuid_map(entry, directory, meta, needed=pure_wuids)
                            for wuid in pure_wuids:
                                wuid_bridged.add(wuid)
                                prof = wmap.get(wuid)
                                if not prof or prof.get("conflict") or prof.get("wconflict"):
                                    continue
                                bridge_strong: list[str] = []
                                if prof.get("uid"):
                                    bridge_strong.append(f"uid:{prof['uid']}")
                                if prof.get("sec_uid"):
                                    bridge_strong.append(f"sec:{prof['sec_uid']}")
                                if not bridge_strong:
                                    continue
                                wkey = f"wuid:{wuid}"
                                _get_slot([wkey, *bridge_strong])
                                if wflags := privacy_by_key.get(wkey):
                                    for sk in bridge_strong:
                                        dst = privacy_by_key.setdefault(sk, {})
                                        for fk, fv in wflags.items():
                                            if fv:
                                                if fk == "rank_hidden":
                                                    dst["rank_hidden"] = True
                                                    dst.pop("is_anonymous", None)
                                                elif fk == "is_anonymous" and dst.get("rank_hidden"):
                                                    continue
                                                else:
                                                    dst[fk] = fv

                    # 5. 仅对本次新增或变更的槽位刷新 is_active、last_active_at 及预计算排序键（避免排序循环重复 9 次取值）
                    for slot in touched_slots.values():
                        last_inter = slot["last_interaction_at"]
                        last_rank = slot["last_rank_at"]
                        slot["last_active_at"] = last_inter if last_inter is not None else last_rank
                        gd = slot["gift_diamonds"]
                        gc = slot["gift_count"]
                        tr = slot["thousand_rank"]
                        tm = slot["thousand_milestone"]
                        r34 = slot["audience34_rank"]
                        cc = slot["chat_count"]
                        slot["is_active"] = bool(
                            gd > 0 or gc > 0 or tr is not None or tm or r34 is not None or cc > 0
                        )
                        if last_inter is not None:
                            slot["_recent_key"] = (0, -last_inter)
                        elif last_rank:
                            slot["_recent_key"] = (1, -last_rank)
                        else:
                            slot["_recent_key"] = None
                        neg_inter = -last_inter if last_inter is not None else 0.0
                        neg_rank = -last_rank if last_rank is not None else 0.0
                        if gd > 0 or gc > 0:
                            slot["_weight_key"] = (0, 0, -gd, -gc, neg_inter, neg_rank)
                        elif tr is not None:
                            slot["_weight_key"] = (1, 0, tr, 0, neg_inter, neg_rank)
                        elif tm:
                            slot["_weight_key"] = (1, 1, 0, 0, neg_inter, neg_rank)
                        elif r34 is not None:
                            slot["_weight_key"] = (2, 0, r34, 0, neg_inter, neg_rank)
                        elif cc > 0:
                            slot["_weight_key"] = (3, 0, -cc, 0, neg_inter, neg_rank)
                        elif last_inter is not None:
                            slot["_weight_key"] = (4, 0, 0, 0, -last_inter, 0.0)
                        elif last_rank:
                            slot["_weight_key"] = (4, 1, 0, 0, -last_rank, 0.0)
                        else:
                            slot["_weight_key"] = None

                    est_final = _charge_progress(force=True)
                    entry.activity_bytes = est_final
                    entry.activity_by_key = index
                    entry.activity_privacy_by_key = privacy_by_key
                    entry.activity_slot_keys = slot_keys
                    entry.activity_slot_count = slot_count
                    entry.activity_msg_inode = entry.messages_inode
                    entry.activity_msg_processed = total_offsets
                    entry.activity_like_inode = like_stamp[0]
                    entry.activity_like_offset = new_like_offset
                    entry.activity_conflicted_wkeys = conflicted_wkeys
                    entry.activity_rank_stamps = tuple(rank_stamps)
                    entry.activity_ranked_slots = ranked_slots
                    entry.activity_givers_applied = givers_applied
                    entry.activity_wuid_bridged = wuid_bridged
                    entry.activity_stamp = stamp
                    entry.sorted_visitors_cache = None
                    entry.sorted_visitors_bytes = 0
                    return index, privacy_by_key, snaps
                except _Full:
                    # 防止半途触发预算上限后遗留已原地累加但未推进游标/未算排序键的脏活跃度状态。
                    entry.activity_stamp = None
                    entry.activity_by_key.clear()
                    entry.activity_privacy_by_key.clear()
                    entry.activity_slot_keys.clear()
                    entry.activity_slot_count = 0
                    entry.activity_msg_inode = 0
                    entry.activity_msg_processed = 0
                    entry.activity_like_inode = 0
                    entry.activity_like_offset = 0
                    entry.activity_conflicted_wkeys.clear()
                    entry.activity_rank_stamps = ()
                    entry.activity_ranked_slots.clear()
                    entry.activity_givers_applied.clear()
                    entry.activity_wuid_bridged.clear()
                    entry.activity_bytes = 0
                    entry.sorted_visitors_cache = None
                    entry.sorted_visitors_bytes = 0
                    raise
                finally:
                    if proj_added:
                        entry.projecting = max(0, entry.projecting - proj_added)

    def _apply_privacy_flags(
        self,
        item: dict[str, Any],
        privacy_by_key: dict[str, dict[str, Any]],
        extra_key: str | None = None,
    ) -> dict[str, Any]:
        keys = self._identity_keys(item)
        if extra_key and extra_key not in keys:
            keys.append(extra_key)
        merged: dict[str, Any] = {}
        for k in keys:
            flags = privacy_by_key.get(k)
            if flags:
                merged.update(flags)
        if not merged:
            return item
        out = dict(item)
        for fk, fv in merged.items():
            if fv:
                out[fk] = fv
        return out

    def _activity_for_visitor(self, item: dict[str, Any], index: dict[str, dict[str, Any]]) -> dict[str, Any]:
        for k in self._identity_keys(item):
            if k in index:
                return {fk: fv for fk, fv in index[k].items() if not fk.startswith("_")}
        return self._empty_activity()

    @_read_batch
    def get_visitors(self, target_id, room_id, *, limit=50, offset=0, sort="default", active_only=False):
        directory, live, meta = self._resolve_source(target_id, room_id)
        result = dict(
            items=[],
            total=0,
            room_total=0,
            active_total=0,
            offset=offset,
            limit=limit,
            sort=sort,
            active_only=bool(active_only),
            sealed=False,
            available=False,
        )
        if not directory:
            return result
        entry = self._get_room_cache_slot(target_id, room_id, directory, live)
        with entry.lock:
            self._profile_version(entry, meta)
            # 冷读默认顺序且不过滤活跃时，保持不扫描 messages.jsonl 的快速只读契约。
            if sort == "default" and not active_only:
                cache_key = (offset, limit, sort, False, entry.profile_version)
                if entry.visitor_page and entry.visitor_page[:5] == cache_key:
                    return entry.visitor_page[5]
                with self._profiles(entry, meta) as src:
                    if src is None:
                        return result
                    size = 0
                    items, total = src.list_visitors(limit=limit, offset=offset, count_hint=meta.get("visitor_count"))
                    for row in items:
                        size += 768 + sum(map(sys.getsizeof, row.values()))
                        if size > 2 * 1024 * 1024:
                            raise _Full
                    result.update(
                        items=items,
                        total=total,
                        room_total=total,
                        available=True,
                        sealed=bool(meta.get("visitors_sealed")),
                        pending=bool(meta.get("visitor_pending") or meta.get("visitor_incomplete")),
                    )
                    with entry.pin_parts("visitor_page"):
                        if size > entry.visitor_bytes:
                            entry._charge(size - entry.visitor_bytes)
                    entry.visitor_bytes = size
                    entry.visitor_page = (*cache_key, result)
                    return result

            activity_index, privacy_by_key, _ = self._ensure_activity_index(entry, directory, meta)
            with entry.pin_parts("activity"):
                cache_key = (offset, limit, sort, bool(active_only), (entry.profile_version, entry.activity_stamp))
                if entry.visitor_page and entry.visitor_page[:5] == cache_key:
                    return entry.visitor_page[5]
                with self._profiles(entry, meta) as src:
                    if src is None:
                        return result
                    sorted_key = (entry.profile_version, entry.activity_stamp, sort, bool(active_only))
                    if entry.sorted_visitors_cache and entry.sorted_visitors_cache[:4] == sorted_key:
                        sorted_ids, total_all, room_total, active_total = entry.sorted_visitors_cache[4:]
                    else:
                        sortable: list[tuple[Any, int, int]] = []
                        tail_rids: list[int] = []
                        active_total = 0
                        proj_added = 0
                        row_iter, room_total = src.iter_sort_rows(count_hint=meta.get("visitor_count"))
                        idx_get = activity_index.get
                        key_field = "_recent_key" if sort == "recent" else "_weight_key"
                        want_active_only = bool(active_only)
                        max_rid = 0
                        with entry.pin_parts("sorted_visitors"):
                            try:
                                orig_idx = 0
                                for rid, uid, sec_uid, wuid, disp, nick in row_iter:
                                    act = idx_get("uid:" + uid) if uid else None
                                    if act is None and sec_uid:
                                        act = idx_get("sec:" + sec_uid)
                                    if act is None and wuid:
                                        act = idx_get("wuid:" + wuid)
                                    if act is None and not uid and not sec_uid and not wuid:
                                        name = (nick or disp or "").strip()
                                        if name:
                                            act = idx_get("nick:" + name)
                                    if act is None:
                                        if not want_active_only:
                                            tail_rids.append(rid)
                                            if rid > max_rid:
                                                max_rid = rid
                                    else:
                                        is_act = act["is_active"]
                                        if is_act:
                                            active_total += 1
                                        if not (want_active_only and not is_act):
                                            if rid > max_rid:
                                                max_rid = rid
                                            skey = act[key_field]
                                            if skey is not None:
                                                sortable.append((skey, orig_idx, rid))
                                            else:
                                                tail_rids.append(rid)
                                    orig_idx += 1
                                    if (orig_idx & 4095) == 0:
                                        est_tmp = len(sortable) * 160 + len(tail_rids) * 8
                                        delta = est_tmp - (entry.sorted_visitors_bytes + proj_added)
                                        if delta > 0:
                                            entry._charge(delta)
                                            entry.projecting += delta
                                            proj_added += delta
                                if orig_idx > room_total:
                                    room_total = orig_idx
                                sortable.sort()
                                typecode = "I" if max_rid <= 0xFFFFFFFF else "Q"
                                sorted_ids = array(typecode, (item[2] for item in sortable))
                                if tail_rids:
                                    sorted_ids.extend(tail_rids)
                                total_all = len(sorted_ids)
                                del sortable, tail_rids
                                est_final = sys.getsizeof(sorted_ids) + 256
                                need_extra = est_final - (entry.sorted_visitors_bytes + proj_added)
                                if need_extra > 0:
                                    entry._charge(need_extra)
                                    entry.projecting += need_extra
                                    proj_added += need_extra
                                entry.sorted_visitors_bytes = est_final
                                entry.sorted_visitors_cache = (*sorted_key, sorted_ids, total_all, room_total, active_total)
                            finally:
                                if proj_added:
                                    entry.projecting = max(0, entry.projecting - proj_added)

                    with entry.pin_parts("sorted_visitors"):
                        page_ids = list(sorted_ids[offset : offset + limit])
                        by_id = src.list_visitors_by_ids(page_ids)
                        page_items: list[dict[str, Any]] = []
                        for rid in page_ids:
                            raw_item = by_id.get(rid)
                            if raw_item is None:
                                continue
                            enriched = self._apply_privacy_flags(raw_item, privacy_by_key)
                            enriched["activity"] = self._activity_for_visitor(raw_item, activity_index)
                            page_items.append(enriched)
                        size = sum(768 + sum(map(sys.getsizeof, r.values())) for r in page_items)
                        if size > 2 * 1024 * 1024:
                            raise _Full
                        result.update(
                            items=page_items,
                            total=total_all,
                            room_total=room_total,
                            active_total=active_total,
                            available=True,
                            sealed=bool(meta.get("visitors_sealed")),
                            pending=bool(meta.get("visitor_pending") or meta.get("visitor_incomplete")),
                        )
                        with entry.pin_parts("visitor_page"):
                            if size > entry.visitor_bytes:
                                entry._charge(size - entry.visitor_bytes)
                        entry.visitor_bytes = size
                        entry.visitor_page = (*cache_key, result)
                        return result

    @_read_batch
    def get_visitor_card(self, target_id: str, room_id: str, *, user_key: str) -> dict[str, Any]:
        """返回单场指定观众的轻量游客信息卡片（T121）：档案 + 醒目标字段 + 本场互动摘要。"""
        directory, live, meta = self._resolve_source(target_id, room_id)
        if not directory:
            raise ControlError("room_not_found", "找不到对应的场次伴随目录", 404)
        entry = self._get_room_cache_slot(target_id, room_id, directory, live)
        ukey = user_key.strip()
        with entry.lock:
            self._profile_version(entry, meta)
            activity_index, privacy_by_key, latest_snaps = self._ensure_activity_index(entry, directory, meta)
            probe: dict[str, Any] = {}
            if ":" in ukey:
                prefix, val = ukey.split(":", 1)
                field = {"uid": "uid", "sec": "sec_uid", "wuid": "webcast_uid", "nick": "nickname"}.get(prefix)
                if field and val:
                    probe[field] = val
            profile = None
            in_archive = False
            with self._lookup(entry, meta) as find:
                if probe and any(k in probe for k in ("uid", "sec_uid", "webcast_uid")):
                    found = find(probe)
                    if found is not None and not found.get("conflict") and not found.get("wconflict"):
                        profile = found
                        in_archive = True
            # 若游客档案尚未写入（如刚入房、冲突哨兵或纯昵称键），直接复用已拉取的最新三榜，不重复盘查。
            if profile is None:
                for source in ("thousand", "audience34", "audience30"):
                    snap = latest_snaps.get(source)
                    for row in (snap or {}).get("entries") or ():
                        if isinstance(row, dict) and ukey in self._identity_keys(row):
                            profile = dict(row)
                            break
                    if profile is not None:
                        break
            # 仍未命中时局部逆序扫描消息流提取最近发送者，严禁覆写 entry.search_key / hits 共享搜索缓存。
            if profile is None and entry.messages_path and entry.offsets and entry.messages_path.is_file():
                try:
                    with entry.messages_path.open("rb") as stream:
                        for idx_i in range(len(entry.offsets) - 1, -1, -1):
                            rec = entry._record(stream, idx_i)
                            sender = rec.get("sender")
                            if isinstance(sender, dict) and ukey in self._identity_keys(sender):
                                profile = dict(sender)
                                break
                except OSError:
                    pass
            # 仍未命中时检索本场增量 PK 投影器（支持点击外房 PK 贡献者直接弹出轻量信息卡，不带外房粉丝牌）
            if profile is None:
                host_uid = str((meta or {}).get("anchor_uid") or "").strip()
                projector = self._sync_pk_projector(entry, directory)
                found = (
                    projector.find_contributor(
                        ukey, host_anchor_id=host_uid, identity_keys_fn=self._identity_keys
                    )
                    if projector is not None
                    else None
                )
                if found is not None:
                    u, is_external = found
                    raw_disp = u.get("nickname")
                    safe_nick = valid_name({
                        "display_name": raw_disp,
                        "nickname": raw_disp,
                        "uid": u.get("uid"),
                        "sec_uid": u.get("sec_uid"),
                        "hidden": u.get("hidden"),
                        "mystery_man": u.get("mystery_man"),
                        "is_anonymous": u.get("is_anonymous"),
                    })
                    profile = {
                        "uid": u.get("uid"),
                        "sec_uid": u.get("sec_uid"),
                        "webcast_uid": u.get("webcast_uid"),
                        "display_name": raw_disp,
                        "nickname": safe_nick,
                        "hidden": u.get("hidden"),
                        "mystery_man": u.get("mystery_man"),
                        "is_anonymous": u.get("is_anonymous"),
                        "pay_grade_level": u.get("pay_grade_level"),
                        "fans_club_level": None if is_external else u.get("fans_club_level"),
                    }
            if profile is None:
                profile = {
                    "uid": probe.get("uid"),
                    "sec_uid": probe.get("sec_uid"),
                    "webcast_uid": probe.get("webcast_uid"),
                    "display_name": probe.get("nickname"),
                    "nickname": probe.get("nickname"),
                }
            user_out = public_user(profile, profile if in_archive else None) or dict(profile)
            user_out = self._apply_privacy_flags(user_out, privacy_by_key, extra_key=ukey)
            activity = self._activity_for_visitor(user_out, activity_index)
            if not activity["is_active"] and ukey in activity_index:
                activity = {fk: fv for fk, fv in activity_index[ukey].items() if not fk.startswith("_")}
            resolved_key = canonical_user_key(user_out) or ukey
            return {
                "user": user_out,
                "user_key": resolved_key,
                "activity": activity,
                "in_visitor_archive": in_archive,
            }

    def _load_room_with_retry(
        self, target_id: str, room_id: str
    ) -> tuple[RoomIdentity, list[dict[str, Any]], list[dict[str, Any]], _ParsedRoomCache | None]:
        for attempt in range(2):
            ident, segments, origin_volumes = self._resolve_room(target_id, room_id)
            if ident.directory is None:
                return ident, segments, origin_volumes, None
            entry = self._get_room_cache_slot(target_id, room_id, ident.directory, ident.is_live)
            with entry.lock:
                try:
                    entry.sync_messages(ident.directory)
                except OSError as exc:
                    # 可能在一批记录中途读失败，下次从完整档案重建。
                    entry._reset(ident.directory, None)
                    if attempt == 0 and isinstance(exc, FileNotFoundError):
                        continue
                    return ident, segments, origin_volumes, None
            return ident, segments, origin_volumes, entry
        ident, segments, origin_volumes = self._resolve_room(target_id, room_id)
        return ident, segments, origin_volumes, None

    @staticmethod
    def _lexical_safe_dir(raw_dir: str | None, roots: list[Path]) -> tuple[Path | None, Path | None]:
        """纯字符串路径归属校验（不触发磁盘 stat），供已封口历史房间列表快速判定目录归属。"""
        if not raw_dir:
            return None, None
        candidate = Path(raw_dir)
        if candidate.name != COMPANION_SUBDIR or candidate.parent.parent.name.casefold() == "_录制中":
            return None, None
        for root in roots:
            if candidate.parent.parent.parent == root:
                return candidate, root
        return None, None

    def _aggregate_rooms_local(self, db, keys: list[tuple[str, str, str | None]]) -> dict[tuple[str, str], tuple[Any, ...]]:
        """仅对候选 (target_id, room_id) 集合分批局部聚合，走 jobs(target_id, room_id) 索引避免全库三表 GROUP BY。"""
        result: dict[tuple[str, str], tuple[Any, ...]] = {}
        if not keys:
            return result
        saved_cond = f"(a.anchor_uid IS NULL OR a.anchor_uid=k.anchor_uid) AND {playback.SAVED}"
        for start in range(0, len(keys), 80):
            chunk = keys[start : start + 80]
            placeholders = ",".join("(?,?,?)" for _ in chunk)
            params: list[Any] = []
            for tid, rid, uid in chunk:
                params.extend((tid, rid, uid))
            rows = db.execute(
                f"""WITH keys(target_id, room_id, anchor_uid) AS (VALUES {placeholders})
                    SELECT k.target_id, k.room_id,
                           count(*), max(j.rowid), max(j.ended_at), max(s.updated_at),
                           sum(s.archive_state='archived'),
                           sum(s.archive_state IN ('review_saved','review_published')),
                           sum(j.status IN ('pending','starting','running','stopping','archive_failed','needs_reconcile')),
                           sum(s.archive_state IN ('pending','preparing','published','review_pending','review_preparing',
                               'review_published','checking','checked')
                               OR c.phase IN ('ready','running','retry','validated','publishing','review')),
                           count(c.job_id), sum(c.version), sum(c.attempt), sum(c.phase IN ('held','archived')),
                           sum(CASE WHEN {saved_cond} THEN 1 ELSE 0 END),
                           min(CASE WHEN {saved_cond} THEN s.started_at END),
                           max(CASE WHEN {saved_cond} THEN s.ended_at END),
                           sum(CASE WHEN a.anchor_uid=k.anchor_uid AND s.archive_state IN ('review_saved','review') THEN 1 ELSE 0 END),
                           max(j.recording_root)
                    FROM keys k
                    JOIN jobs j ON j.target_id=k.target_id AND j.room_id=k.room_id
                    LEFT JOIN segments s ON s.job_id=j.id
                    LEFT JOIN segment_checks c ON c.job_id=j.id AND c.segment_index=s.segment_index
                    LEFT JOIN recording_admissions a ON a.job_id=j.id
                    GROUP BY k.target_id, k.room_id""",
                params,
            ).fetchall()
            for r in rows:
                result[(r[0], r[1])] = tuple(r)[2:]
        return result

    def _build_finished_room_from_db(
        self,
        db,
        rows: list[Any],
        latest: Any,
        anchor_uid: str | None,
        agg: tuple[Any, ...] | None,
        default_root: Path,
    ) -> RoomIdentity:
        """已结束且无收尾任务的历史房间：列表页直接信任库内台账与局部聚合，不触碰磁盘 stat。"""
        target_id, room_id = latest["target_id"], latest["room_id"]
        roots: list[Path] = [default_root]
        agg_root = agg[16] if agg else None
        if agg_root:
            p = Path(agg_root)
            if p not in roots:
                roots.append(p)
        chosen_dir: Path | None = None
        chosen_root = default_root
        raw_dirs = [r["directory"] for r in rows if r["directory"]]
        for raw_dir in raw_dirs:
            d, r = self._lexical_safe_dir(raw_dir, roots)
            if d is not None:
                chosen_dir, chosen_root = d, r
                break
        if chosen_dir is None and raw_dirs:
            # 仅当目录不在默认/任务根下时查库内历史 recording_sessions 根（纯 DB，不触盘）。
            extra_roots = db.execute(
                "SELECT DISTINCT recording_root FROM recording_sessions WHERE target_id=? AND room_id=? AND recording_root IS NOT NULL",
                (target_id, room_id),
            ).fetchall()
            for er in extra_roots:
                p = Path(er["recording_root"])
                if p not in roots:
                    roots.append(p)
            for raw_dir in raw_dirs:
                d, r = self._lexical_safe_dir(raw_dir, roots)
                if d is not None:
                    chosen_dir, chosen_root = d, r
                    break

        segment_count = int(agg[12] or 0) if agg else 0
        min_start = agg[13] if agg else None
        max_end = agg[14] if agg else None
        review_cnt = int(agg[15] or 0) if agg else 0
        pending_reason = None
        if review_cnt > 0 and anchor_uid:
            review = db.execute(
                """SELECT s.session_index,COALESCE(c.detail,s.reason) reason
                   FROM segments s JOIN jobs j ON j.id=s.job_id JOIN recording_admissions a ON a.job_id=j.id
                   LEFT JOIN segment_checks c ON c.job_id=j.id AND c.segment_index=s.segment_index
                   WHERE j.target_id=? AND j.room_id=? AND a.anchor_uid=? AND s.archive_state IN ('review_saved','review')
                   ORDER BY s.session_index LIMIT 1""",
                (target_id, room_id, anchor_uid),
            ).fetchone()
            if review:
                pending_reason = f"第 {review['session_index']} 片待核对，{review['reason'] or '请检查原片'}"

        started_at = float(min_start) if min_start is not None else (min(float(r["updated_at"] or 0) for r in rows) or None)
        ended_at = float(max_end) if max_end is not None else (float(latest["updated_at"] or 0) or None)
        return RoomIdentity(
            target_id=target_id,
            room_id=room_id,
            nickname=latest["nickname"],
            web_rid=latest["web_rid"] or latest["target_canonical"],
            is_live=False,
            finalizing=False,
            pending_segments=0,
            pending_reason=pending_reason,
            state=latest["state"],
            directory=chosen_dir,
            recording_root=chosen_root,
            started_at=started_at,
            ended_at=ended_at,
            updated_at=float(latest["updated_at"] or 0),
            message_count=int(latest["message_count"] or 0),
            message_read_error=False,
            thousand_updated_at=max((float(r["thousand_updated_at"]) for r in rows if r["thousand_updated_at"] is not None), default=None),
            thousand_changes=max((int(r["thousand_changes"] or 0) for r in rows), default=0),
            audience34_updated_at=max((float(r["audience34_updated_at"]) for r in rows if r["audience34_updated_at"] is not None), default=None),
            audience34_changes=max((int(r["audience34_changes"] or 0) for r in rows), default=0),
            gap_count=max((int(r["gap_count"] or 0) for r in rows), default=0),
            segment_count=segment_count,
            last_error=_combine_error(latest["last_error_code"], latest["last_error_detail"]),
            has_directory=chosen_dir is not None,
        )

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
        default_root = self._default_output_root()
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

            needle = q.strip().lower() if q and q.strip() else None
            candidates: list[tuple[tuple[str, str], list[Any], Any, bool, str | None]] = []
            for key, rows in grouped.items():
                latest = next((r for r in rows if r["session_key"] == r["target_session"]), rows[0])
                is_live = bool(
                    latest["target_enabled"]
                    and latest["target_trusted_status"] == "live"
                    and latest["target_room_id"] == key[1]
                    and latest["session_key"] == latest["target_session"]
                    and latest["state"] in LIVE_STATES
                )
                if live_only is True and not is_live:
                    continue
                if live_only is False and is_live:
                    continue
                if needle is not None and not is_live and latest["state"] in ("finished", "stopped") and latest["nickname"]:
                    haystack = " ".join(
                        part.lower()
                        for part in (latest["nickname"] or "", key[1], latest["web_rid"] or latest["target_canonical"] or "", rows[0]["target_raw"] or "")
                        if part
                    )
                    if needle not in haystack:
                        continue
                anchor_uid = next((r["anchor_uid"] for r in rows if r["anchor_uid"]), latest["target_anchor_uid"])
                candidates.append((key, rows, latest, is_live, anchor_uid))

            # T93：无可能改写过滤集合的缺昵称项时，先排序分页再只对当前页候选执行局部聚合，避免全库聚合后再切片。
            can_pre_paginate = (needle is None) or all(
                bool(c[2]["nickname"]) and not c[3] and c[2]["state"] in ("finished", "stopped")
                for c in candidates
            )
            if can_pre_paginate:
                candidates.sort(
                    key=lambda c: (
                        1 if c[3] else 0,
                        float(c[2]["started_at"] or 0) or float(c[2]["updated_at"] or 0),
                        float(c[2]["updated_at"] or 0),
                        c[0][1],
                    ),
                    reverse=True,
                )
                total = len(candidates)
                work_candidates = candidates[offset : offset + limit]
            else:
                total = None
                work_candidates = candidates

            changes = self._aggregate_rooms_local(
                db,
                [(key[0], key[1], anchor_uid) for key, _, _, _, anchor_uid in work_candidates],
            )
            self._last_list = self.clock()
            items: list[RoomIdentity] = []
            for key, rows, latest, is_live, anchor_uid in work_candidates:
                agg = changes.get(key)
                stamp = (tuple(map(tuple, rows)), agg)
                is_clean_terminal = (
                    not is_live
                    and latest["state"] in ("finished", "stopped")
                    and (agg is None or (int(agg[6] or 0) == 0 and int(agg[7] or 0) == 0))
                )
                with self._lock:
                    cached = self._history.get(key)
                    if cached is not None:
                        self._history.move_to_end(key)
                if cached and cached[0] == stamp and (cached[1] is None or cached[1] == _file_stamp(cached[2].directory)):
                    ident = cached[2]
                elif is_clean_terminal:
                    ident = self._build_finished_room_from_db(db, rows, latest, anchor_uid, agg, default_root)
                    with self._lock:
                        self._history[key] = (stamp, None, ident)
                        self._history.move_to_end(key)
                        if len(self._history) > 128:
                            self._history.popitem(last=False)
                else:
                    ident = self._build_room_identity(db, rows)
                    if not ident.is_live and not ident.finalizing and not ident.message_read_error and ident.directory is not None:
                        saved = stamp, _file_stamp(ident.directory), ident
                        with self._lock:
                            self._history[key] = saved
                            self._history.move_to_end(key)
                            if len(self._history) > 128:
                                self._history.popitem(last=False)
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
        if total is None:
            total = len(items)
            sliced = items[offset : offset + limit]
        else:
            sliced = items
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
                    "has_directory": it.has_directory if it.has_directory is not None else bool(it.directory and it.directory.is_dir()),
                    "last_error": it.last_error,
                }
                for it in sliced
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
            "generated_at": now,
        }

    def _lookup_host_anchor_uid(self, target_id: str, room_id: str) -> str | None:
        store = self._require_store()
        with store.read_snapshot() as db:
            row = db.execute(
                """SELECT COALESCE(
                       (SELECT anchor_uid FROM companion_sessions WHERE target_id=? AND room_id=? AND anchor_uid IS NOT NULL ORDER BY updated_at DESC LIMIT 1),
                       (SELECT anchor_uid FROM targets WHERE id=?)
                   ) AS anchor_uid""",
                (target_id, room_id, target_id),
            ).fetchone()
            return str(row["anchor_uid"]) if (row and row["anchor_uid"]) else None

    def _sync_pk_projector(self, entry: _ParsedRoomCache, directory: Path) -> IncrementalPkProjector | None:
        """T140：按文件偏移增量追尾 pk_events.jsonl 喂入紧凑战局投影器，零双份全量列表常驻。"""
        path = directory / PK_EVENTS_FILE
        try:
            st = path.stat()
        except OSError:
            entry.pk_stamp = None
            entry.pk_inode = 0
            entry.pk_offset = 0
            entry.pk_projector = None
            entry.pk_bytes = 0
            return None
        file_stamp = (st.st_ino, st.st_size, st.st_mtime_ns)
        if entry.pk_stamp == file_stamp and entry.pk_projector is not None:
            return entry.pk_projector
        reset = (
            entry.pk_projector is None
            or entry.pk_inode != st.st_ino
            or st.st_size < entry.pk_offset
        )
        projector = IncrementalPkProjector() if reset else entry.pk_projector
        start_offset = 0 if reset else entry.pk_offset
        proj_added = 0
        with entry.pin_parts("pk_records"):
            try:
                new_offset = start_offset
                if st.st_size > start_offset:
                    try:
                        with path.open("rb") as stream:
                            if start_offset > 0:
                                stream.seek(start_offset)
                            fed = 0
                            while True:
                                pos_before = stream.tell()
                                raw_line = stream.readline(MAX_LINE + 1)
                                if not raw_line:
                                    break
                                if len(raw_line) > MAX_LINE or not raw_line.endswith(b"\n"):
                                    stream.seek(pos_before)
                                    break
                                new_offset = stream.tell()
                                try:
                                    obj = json.loads(raw_line)
                                except ValueError:
                                    continue
                                if isinstance(obj, dict) and isinstance(obj.get("pk"), dict):
                                    projector.feed(obj)
                                    fed += 1
                                    if fed % 256 == 0:
                                        est_now = projector.estimated_bytes()
                                        delta = est_now - (entry.pk_bytes + proj_added)
                                        if delta >= 65536:
                                            entry._charge(delta)
                                            entry.projecting += delta
                                            proj_added += delta
                    except OSError:
                        return entry.pk_projector
                est = projector.estimated_bytes()
                delta = est - (entry.pk_bytes + proj_added)
                if delta > 0:
                    entry._charge(delta)
                    entry.projecting += delta
                    proj_added += delta
                entry.pk_bytes = est
                entry.pk_projector = projector
                entry.pk_inode = st.st_ino
                entry.pk_offset = new_offset
                entry.pk_stamp = file_stamp
                return projector
            finally:
                if proj_added:
                    entry.projecting = max(0, entry.projecting - proj_added)

    @_read_batch
    def get_pk(self, target_id: str, room_id: str, *, battle_id: str | None = None) -> dict[str, Any]:
        """读取单场全部 PK 战局摘要与所选战局详情（含 2～9+ 主播榜与分值跳变录像定位）。"""
        now = self.clock()
        ident, segments, origin_volumes, parsed = self._load_room_with_retry(target_id, room_id)
        meta = ident.archive_meta or {}
        host_anchor_id = meta.get("anchor_uid") or self._lookup_host_anchor_uid(target_id, room_id)
        if parsed is None or ident.directory is None:
            if battle_id:
                raise ControlError("pk_battle_not_found", "找不到指定的 PK 战局", 404)
            return {
                "battle_count": 0,
                "battles": [],
                "selected_battle": None,
                "host_anchor_id": host_anchor_id,
                "can_manual_fetch": bool(ident.is_live),
                "generated_at": now,
            }
        with parsed.lock:
            projector = self._sync_pk_projector(parsed, ident.directory)
            if projector is None or projector.battle_count() == 0:
                if battle_id:
                    raise ControlError("pk_battle_not_found", "找不到指定的 PK 战局", 404)
                return {
                    "battle_count": 0,
                    "battles": [],
                    "selected_battle": None,
                    "host_anchor_id": host_anchor_id,
                    "can_manual_fetch": bool(ident.is_live),
                    "generated_at": now,
                }
            briefs, selected = projector.list_briefs_and_selected(
                host_anchor_id=host_anchor_id,
                battle_id=battle_id,
                segments=segments,
                origin_volumes=origin_volumes,
            )
            if battle_id and selected is None:
                raise ControlError("pk_battle_not_found", "找不到指定的 PK 战局", 404)
            if selected is not None and host_anchor_id and meta.get("visitor_generation"):
                host_key = str(host_anchor_id)
                host_grp = (selected.get("contributors_by_anchor") or {}).get(host_key)
                if isinstance(host_grp, dict) and host_grp.get("users"):
                    non_anon = [u for u in host_grp["users"] if isinstance(u, dict) and not u.get("is_anonymous")]
                    if non_anon:
                        with self._lookup(parsed, meta) as find:
                            find.prefetch(non_anon)
                            enriched_users = []
                            for u in host_grp["users"]:
                                if not isinstance(u, dict) or u.get("is_anonymous"):
                                    enriched_users.append(u)
                                    continue
                                prof = find(u)
                                merged = public_user(u, prof) or dict(u)
                                merged["user_key"] = self._safe_key(u.get("user_key"), u, prof)
                                enriched_users.append(merged)
                            selected = {
                                **selected,
                                "contributors_by_anchor": {
                                    **selected["contributors_by_anchor"],
                                    host_key: {**host_grp, "users": enriched_users},
                                },
                            }
            return {
                "battle_count": len(briefs),
                "battles": briefs,
                "selected_battle": selected,
                "host_anchor_id": host_anchor_id,
                "can_manual_fetch": bool(ident.is_live),
                "generated_at": now,
            }

    @_read_batch
    def get_summary(self, target_id: str, room_id: str, *, bucket_sec: int = 60) -> dict[str, Any]:
        now = self.clock()
        ident, segments, origin_volumes, parsed = self._load_room_with_retry(target_id, room_id)
        meta = ident.archive_meta
        t_entries = []
        audience_count = audience30_count = supplements = 0
        if parsed is not None:
            with parsed.lock:
                thousand, latest = self._rank(parsed, "thousand", meta)
                t_entries = (latest or {}).get("entries", [])
                supplements = len(thousand.supplements)
                if ident.directory:
                    _, audience = self._read_rank_latest_only(parsed, ident.directory, "audience34", meta)
                    audience_count = len((audience or {}).get("entries", []))
                    _, audience30 = self._read_rank_latest_only(parsed, ident.directory, "audience30", meta)
                    audience30_count = len((audience30 or {}).get("entries", []))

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
                effective_msgs = len(parsed.offsets) if parsed.messages_path and not parsed.incomplete else None
                buckets = parsed.build_buckets(bucket_sec)
                highlights = parsed.cached_trend[bucket_sec][1] if buckets else []
                top_gifters = self._enrich(parsed, meta, parsed.build_top_gifters())
                first_msg_ts = parsed.first_msg_ts
                last_msg_ts = parsed.last_msg_ts
                partial_skipped = parsed.has_partial_line_skipped
                try:
                    projector = self._sync_pk_projector(parsed, ident.directory) if ident.directory else None
                    pk_summary = (
                        projector.summarize(host_anchor_id=(meta or {}).get("anchor_uid"), is_live=ident.is_live)
                        if projector is not None
                        else {"battle_count": 0, "active_battle": None}
                    )
                except _Full:
                    pk_summary = {"battle_count": 0, "active_battle": None}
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
            pk_summary = {"battle_count": 0, "active_battle": None}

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
                "index_incomplete": bool(parsed and parsed.incomplete),
                "started_at": started_at,
                "ended_at": ended_at,
                "duration_sec": duration_sec,
                "data_updated_at": ident.updated_at,
                "thousand_changes": ident.thousand_changes,
                "audience34_changes": ident.audience34_changes,
                "audience30_changes": int(meta.get("audience30_changes") or 0) if meta else 0,
                "audience30_updated_at": meta.get("audience30_updated_at") if meta else None,
                "like_visitor_count": int(meta.get("like_visitor_count") or 0) if meta else 0,
                "channel_mode": meta.get("channel_mode") if meta else None,
                "effective_items": (
                    meta.get("effective_items")
                    if (meta and isinstance(meta.get("effective_items"), dict))
                    else (LEGACY_ITEMS.to_dict() if meta else None)
                ),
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
                "thousand_count": len(t_entries) + supplements,
                "thousand_supplement_count": supplements,
                "thousand_online_count": thousand_online,
                "audience34_count": audience_count,
                "audience30_count": audience30_count,
                "like_visitor_count": int(meta.get("like_visitor_count") or 0) if meta else 0,
                "gap_count": max(ident.gap_count, len(gaps)),
                "gap_total_sec": round(gap_total_sec, 2),
                "total_messages": total_msgs,
                "effective_messages": effective_msgs,
            },
            "type_counts": type_counts,
            "pk_summary": pk_summary,
            "bucket_sec": bucket_sec,
            "buckets": buckets,
            "highlights": highlights,
            "top_gifters": top_gifters,
            "segments": segments,
            "origin_volumes": [{k: v for k, v in vol.items() if k != "spans"} for vol in origin_volumes],
            "gaps": gaps,
            "generated_at": now,
        }

    @_read_batch(is_heavy=_is_heavy_message_query)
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
        _ident, segments, origin_volumes, parsed = self._load_room_with_retry(target_id, room_id)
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
            meta = _ident.archive_meta or {}
            with self._lookup(parsed, meta) as find:
                # 关联冲突后不能继续使用旧的按人查询命中页。
                if ukey and meta.get("visitor_generation") and ":" in ukey:
                    prefix, value = ukey.split(":", 1)
                    field = {"wuid": "webcast_uid", "uid": "uid", "sec": "sec_uid"}.get(prefix)
                    if field and self._safe_key(ukey, {}, find({field: value})) is None:
                        raise ControlError("room_identity_conflict", "账号关联有冲突，请清除筛选后重新选择", 409)
                items, total, user_type_counts = parsed.messages(
                    segments, types, collapse_gifts, needle, ukey, from_time, to_time,
                    order, limit, offset, origin_volumes=origin_volumes,
                )
                if meta.get("visitor_generation"):
                    find.prefetch([raw for item in items for field in ("sender", "recipient") if (raw := item.get(field))])
                    for item in items:
                        for field in ("sender", "recipient"):
                            raw = item.get(field)
                            if raw:
                                profile = find(raw)
                                item[field] = public_user(raw, profile)
                                if field == "sender":
                                    item["user_key"] = self._safe_key(item["user_key"], raw, profile)
        resp = dict(items=items, total=total, limit=limit, offset=offset, collapse_gifts=collapse_gifts,
                    order=order, generated_at=now, index_incomplete=parsed.incomplete)
        if user_type_counts is not None:
            resp["user_type_counts"] = user_type_counts
        return resp

    @_read_batch
    def get_ranks(self, target_id, room_id, source, *, change_seq=None):
        if source not in ("thousand", "audience34", "audience30"):
            raise ControlError("invalid_parameters", "不支持的榜单类型", 422)
        result = dict(source=source, timeline=[], snapshot=None, latest_checked_at=None,
                      latest_changed_at=None, supplements=[], generated_at=self.clock())
        for attempt in range(2):
            directory, live, meta = self._resolve_source(target_id, room_id)
            if not directory:
                if change_seq is not None:
                    raise ControlError("rank_snapshot_not_found", "找不到指定的榜单历史快照", 404)
                return result
            try:
                entry = self._get_room_cache_slot(target_id, room_id, directory, live)
                with entry.lock:
                    index, snap = self._rank(entry, source, meta, change_seq)
                    if snap:
                        result["snapshot"] = dict(snap, entries=self._enrich(entry, meta, snap["entries"], source))
                    if change_seq is None and index.supplements:
                        result["supplements"] = self._enrich(entry, meta, index.supplements, "milestones")
                    latest = index.latest_data
                    meta_checked = (meta or {}).get(f"{source}_updated_at")
                    file_checked = latest.get("last_checked_at", (index.last or {}).get("observed_at"))
                    checked_at = max((v for v in (meta_checked, file_checked) if isinstance(v, (int, float))), default=None)
                    return dict(result, timeline=index.timeline, supplement_pending=change_seq is None and index.pending,
                                latest_checked_at=checked_at,
                                latest_changed_at=latest.get("last_changed_at", (index.last or {}).get("observed_at")))
            except FileNotFoundError:
                if attempt:
                    raise ControlError("room_index_pending", "场次档案暂不可用", 503) from None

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
        if not meta or not anchor or meta.get("anchor_uid") != anchor or meta.get("room_id") != room_id:
            raise ControlError("path_forbidden", "无法核实伴随数据目录的主播与场次", 403)
        return ident.directory
