"""互动消息 Protobuf 解码（过滤点赞）与榜单解析/无哈希业务变更判定。"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import gzip
import json
import re
from typing import Any

from .protocol import load_webcast_proto

BEIJING = timezone(timedelta(hours=8))
SCHEMA_VERSION = 1
MAX_WIRE_FIELDS = 100_000
MAX_LENGTH_DELIMITED_BYTES = 64 * 1024 * 1024
MAX_RANK_ROWS = 2000

SUPPORTED_METHODS: dict[str, tuple[str, str]] = {
    "WebcastRoomMessage": ("thousand_milestone", "RoomMessage"),
    "WebcastChatMessage": ("chat", "ChatMessage"),
    "WebcastEmojiChatMessage": ("emoji_chat", "EmojiChatMessage"),
    "WebcastGiftMessage": ("gift", "GiftMessage"),
    "WebcastLightGiftMessage": ("light_gift", "LightGiftMessage"),
    "WebcastMemberMessage": ("member", "MemberMessage"),
    "WebcastSocialMessage": ("social", "SocialMessage"),
    "WebcastFansclubMessage": ("fansclub", "FansclubMessage"),
}


class WireDecodeError(ValueError):
    pass


class RankParseError(ValueError):
    def __init__(self, message: str, status_code: int | None = None):
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class WireField:
    number: int
    wire_type: int
    value: int | bytes


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    value = 0
    for shift in range(0, 70, 7):
        if pos >= len(data):
            raise WireDecodeError("varint 截断")
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, pos
    raise WireDecodeError("varint 超过 64 位限制")


def parse_wire_fields(data: bytes) -> tuple[WireField, ...]:
    pos = 0
    fields: list[WireField] = []
    while pos < len(data):
        if len(fields) >= MAX_WIRE_FIELDS:
            raise WireDecodeError("wire 字段数超过限制")
        tag, pos = _read_varint(data, pos)
        number, wire_type = tag >> 3, tag & 0x07
        if number == 0:
            raise WireDecodeError("wire 字段号不能为 0")
        if wire_type == 0:
            val, pos = _read_varint(data, pos)
        elif wire_type == 1:
            end = pos + 8
            if end > len(data):
                raise WireDecodeError("fixed64 截断")
            val, pos = data[pos:end], end
        elif wire_type == 2:
            length, pos = _read_varint(data, pos)
            if length > MAX_LENGTH_DELIMITED_BYTES or pos + length > len(data):
                raise WireDecodeError("长度字段越界或截断")
            val, pos = data[pos : pos + length], pos + length
        elif wire_type == 5:
            end = pos + 4
            if end > len(data):
                raise WireDecodeError("fixed32 截断")
            val, pos = data[pos:end], end
        else:
            raise WireDecodeError(f"不支持的 wire type {wire_type}")
        fields.append(WireField(number, wire_type, val))
    return tuple(fields)


def first_varint(data: bytes | None, field_number: int) -> int | None:
    if not data:
        return None
    for f in parse_wire_fields(data):
        if f.number == field_number and f.wire_type == 0:
            return int(f.value)
    return None


def first_bytes(data: bytes | None, field_number: int) -> bytes | None:
    if not data:
        return None
    for f in parse_wire_fields(data):
        if f.number == field_number and f.wire_type == 2:
            return bytes(f.value)
    return None


def _text(raw: bytes | None) -> str | None:
    if raw is None:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _numeric_value(data: bytes | None, field_number: int) -> int | None:
    if not data:
        return None
    val = first_varint(data, field_number)
    if val is not None:
        return val
    text = _text(first_bytes(data, field_number))
    return int(text) if text and text.isascii() and text.isdecimal() else None


def format_bj_iso(timestamp: float) -> str:
    return datetime.fromtimestamp(timestamp, tz=BEIJING).isoformat(timespec="milliseconds")


MILESTONE_KEY = "live_signal_msg_special_key"
MILESTONE_PATTERN = "恭喜{0:user}成为No.{1:string}本场1000贡献用户"
PLACEHOLDERS = {"0", "-1", "111111"}


def _positive(value):
    if type(value) is int:
        return value if 0 < value < 2**63 else None
    if isinstance(value, str) and len(value) <= 20 and value.isascii() and value.isdecimal():
        return _positive(int(value))
    return None


def _grades(pay, level, owner, anchor_uid):
    result = {}
    if grade := _positive(pay):
        result["pay_grade_level"] = grade
    if anchor_uid and _clean_id(owner) == str(anchor_uid) and (club := _positive(level)):
        result["fans_club_level"] = club
    return result


def _extract_user(user_obj, user_wire, anchor_uid=None):
    if user_wire is None and user_obj is None:
        return None
    # 真实的 id 和荣耀等级可能走 varint，描述符中却是字符串。用户正文只遍历一遍。
    fields = {f.number: f.value for f in parse_wire_fields(user_wire or b"") if f.wire_type in (0, 2)}

    def string(n):
        val = fields.get(n)
        return _text(val) if isinstance(val, bytes) else str(val) if val is not None else None

    # 线上的 id 可能显式为 0，此时仍应优先采用有效的 id_str。
    raw_uid = string(1)
    uid = _clean_id(raw_uid)
    if uid is None:
        raw_uid = _scalar_str(raw_uid)
        for value in (string(1028), getattr(user_obj, "id_str", None), getattr(user_obj, "id", None)):
            if uid := _clean_id(value):
                break
            raw_uid = raw_uid or _scalar_str(value)
    sec = string(46) or None
    mystery = fields.get(66)
    user = {
        "uid": uid or raw_uid, "sec_uid": sec, "webcast_uid": string(73) or None,
        "nickname": string(3), "desensitized_nickname": string(68),
        "mystery_man": mystery if type(mystery) is int else None,
    }
    if (uid is None and raw_uid) or (sec and not _clean_id(sec)):
        user["id_placeholder"] = True
    if 71 in fields:
        user["hidden"] = fields[71] == 1
    fan = first_bytes(fields[24], 1) if isinstance(fields.get(24), bytes) else None
    pay = fields.get(23) if isinstance(fields.get(23), bytes) else None
    user.update(_grades(_numeric_value(pay, 6), _numeric_value(fan, 2),
                        _numeric_value(fan, 6), anchor_uid))
    return user


def _milestone(common, anchor_uid):
    raw = first_bytes(common, 8)
    if not raw:
        return None
    fields = parse_wire_fields(raw)
    strings = {f.number: f.value for f in fields if f.wire_type == 2 and f.number in (1, 2)}
    if strings.get(1) != MILESTONE_KEY.encode() or strings.get(2) != MILESTONE_PATTERN.encode():
        return None
    pieces = [f.value for f in fields if f.number == 4 and f.wire_type == 2]
    if len(pieces) != 2:
        return None
    number = _text(first_bytes(pieces[1], 11))
    if not number or not re.fullmatch(r"[1-9][0-9]*", number):
        return None
    user = _extract_user(None, first_bytes(first_bytes(pieces[0], 21), 1), anchor_uid)
    if not user or not (_positive(_clean_id(user["uid"])) or _clean_id(user["sec_uid"])
                        or _clean_id(user["webcast_uid"])):
        return None
    return user, number


def _index_wire_fields(data: bytes | None) -> tuple[dict[int, int], dict[int, bytes]]:
    """单遍扫描 Protobuf wire 字段，记录各字段号首次出现的 varint 与 length-delimited 字节。"""
    if not data:
        return {}, {}
    varints: dict[int, int] = {}
    blobs: dict[int, bytes] = {}
    for f in parse_wire_fields(data):
        if f.wire_type == 0 and f.number not in varints:
            varints[f.number] = int(f.value)
        elif f.wire_type == 2 and f.number not in blobs:
            blobs[f.number] = bytes(f.value)
    return varints, blobs


def _indexed_num(indexed: tuple[dict[int, int], dict[int, bytes]], field_number: int) -> int | None:
    varints, blobs = indexed
    val = varints.get(field_number)
    if val is not None:
        return val
    text = _text(blobs.get(field_number))
    return int(text) if text and text.isascii() and text.isdecimal() else None


def _platform_time_indexed(
    payload_idx: tuple[dict[int, int], dict[int, bytes]],
    common_idx: tuple[dict[int, int], dict[int, bytes]],
    method: str,
) -> tuple[int | None, str | None]:
    raw = common_idx[0].get(4)
    unit: str | None = "ms" if raw is not None else None
    if method == "WebcastChatMessage" and raw in (None, 0):
        event_time = payload_idx[0].get(15)
        if event_time is not None:
            raw = event_time
            unit = "s" if 946684800 <= raw < 4102444800 else "unknown"
    elif method in ("WebcastGiftMessage", "WebcastLightGiftMessage") and raw is not None:
        if 946684800 <= raw < 4102444800:
            unit = "s"
        elif 946684800000 <= raw < 4102444800000:
            unit = "ms"
        else:
            unit = "unknown"
    return raw, unit


def parse_webcast_message(
    raw_message: Any,
    *,
    room_id: str,
    received_at: float,
    anchor_uid: str | None = None,
    enabled_types: frozenset[str] | None = None,
) -> dict[str, Any] | None:
    """解析单条 Response.messages 条目；显式过滤点赞、未启用类型与范围外消息。"""
    method = str(getattr(raw_message, "method", "") or "")
    if method == "WebcastLikeMessage" or method not in SUPPORTED_METHODS:
        return None
    event_type, class_name = SUPPORTED_METHODS[method]
    if enabled_types is not None and event_type not in enabled_types:
        return None
    proto = load_webcast_proto()
    cls = proto.get(class_name)
    if cls is None:
        return None
    payload = bytes(raw_message.payload)
    if method != "WebcastRoomMessage":
        decoded = cls()
        decoded.ParseFromString(payload)

    # T93：单遍扫描 payload 与 common 的 wire 字段并复用，避免同一消息重复扫描 7～20 次。
    payload_idx = _index_wire_fields(payload)
    p_blobs = payload_idx[1]
    common = p_blobs.get(1)
    common_idx = _index_wire_fields(common)

    msg_id_val = getattr(raw_message, "msg_id", 0)
    message_id = str(msg_id_val) if isinstance(msg_id_val, int) and not isinstance(msg_id_val, bool) and msg_id_val > 0 else None
    ptime, punit = _platform_time_indexed(payload_idx, common_idx, method)
    msg_room = common_idx[0].get(3)
    effective_room = str(msg_room) if msg_room else room_id

    sender: dict[str, Any] | None = None
    recipient: dict[str, Any] | None = None
    content: str | None = None
    detail: dict[str, Any] = {}

    if method == "WebcastRoomMessage":
        if not msg_room or effective_room != room_id or not (hit := _milestone(common, anchor_uid)):
            return None
        sender, number = hit
        detail = {"milestone_no": number}
        content = f"本场千钻达标 · No.{number}"
    elif method == "WebcastChatMessage":
        sender = _extract_user(decoded.user, p_blobs.get(2), anchor_uid)
        content = str(decoded.content)
    elif method == "WebcastEmojiChatMessage":
        sender = _extract_user(decoded.user, p_blobs.get(2), anchor_uid)
        text = str(decoded.default_content or "")
        if not text and decoded.emoji_content.default_pattern:
            pieces = decoded.emoji_content.pieces

            def _replace(match: re.Match[str]) -> str:
                idx = int(match.group(1))
                if idx < len(pieces):
                    return pieces[idx].string_value or pieces[idx].user_value.user.nickname or "[表情]"
                return "[表情]"

            text = re.sub(r"\{(\d+)(?::[^}]+)?\}", _replace, decoded.emoji_content.default_pattern)
        content = text or "[表情]"
        detail = {"emoji_id": str(decoded.emoji_id) if decoded.emoji_id else None}
    elif method == "WebcastGiftMessage":
        sender = _extract_user(decoded.user, p_blobs.get(7), anchor_uid)
        to_user_wire = p_blobs.get(8)
        recipient = _extract_user(decoded.to_user, to_user_wire, anchor_uid) if to_user_wire is not None else None
        gift_idx = _index_wire_fields(p_blobs.get(15))
        gift_name = str(decoded.gift.name) or None
        content = gift_name
        detail = {
            "gift_id": _indexed_num(payload_idx, 2),
            "gift_name": gift_name,
            "diamond_count": _indexed_num(gift_idx, 12),
            "gift_type": _indexed_num(gift_idx, 11),
            "group_id": _indexed_num(payload_idx, 11),
            "group_count": _indexed_num(payload_idx, 4),
            "repeat_count": _indexed_num(payload_idx, 5),
            "combo_count": _indexed_num(payload_idx, 6),
            "total_count": _indexed_num(payload_idx, 29),
            "repeat_end": val if (val := _indexed_num(payload_idx, 9)) is not None else int(decoded.repeat_end),
        }
    elif method == "WebcastLightGiftMessage":
        gift_info_wire = p_blobs.get(7)
        gift_struct_wire = p_blobs.get(13)
        gift_struct_idx = _index_wire_fields(gift_struct_wire)
        gift_name = str(decoded.gift_struct.name) or None
        content = gift_name
        gift_id = (
            int(decoded.gift_info.gift_id)
            if gift_info_wire is not None and decoded.gift_info.gift_id
            else _indexed_num(gift_struct_idx, 5)
        )
        diamond_count = _indexed_num(gift_struct_idx, 12)
        if diamond_count is None and gift_struct_wire is not None and decoded.gift_struct.diamond_count:
            diamond_count = int(decoded.gift_struct.diamond_count)
        detail = {
            "gift_id": gift_id,
            "gift_name": gift_name,
            "diamond_count": diamond_count,
            "group_count": _indexed_num(payload_idx, 2),
            "repeat_count": _indexed_num(payload_idx, 3),
            "combo_count": _indexed_num(payload_idx, 4),
            "to_user_id": str(val) if (val := _indexed_num(payload_idx, 5)) is not None else None,
            "count": _indexed_num(payload_idx, 10),
            "sender_unavailable": True,
        }
    elif method == "WebcastMemberMessage":
        sender = _extract_user(decoded.user, p_blobs.get(2), anchor_uid)
        action = _indexed_num(payload_idx, 10)
        content = "来了" if action == 1 else (str(decoded.action_description) or None)
        detail = {
            "action": action,
            "enter_type": _indexed_num(payload_idx, 9),
            "member_count": _indexed_num(payload_idx, 3),
        }
    elif method == "WebcastSocialMessage":
        sender = _extract_user(decoded.user, p_blobs.get(2), anchor_uid)
        action = int(decoded.action)
        kind = {1: "follow", 3: "share"}.get(action, "other")
        content = {1: "关注了主播", 3: "分享了直播间"}.get(action, f"社交互动({action})")
        detail = {"action": action, "kind": kind}
    elif method == "WebcastFansclubMessage":
        sender = _extract_user(decoded.user, p_blobs.get(4), anchor_uid)
        action = _indexed_num(payload_idx, 2)
        content = str(decoded.content) or "粉丝团通知"
        detail = {"action": action}

    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": event_type,
        "method": method,
        "message_id": message_id,
        "room_id": effective_room,
        "platform_time": ptime,
        "platform_time_unit": punit,
        "received_at": received_at,
        "received_at_bj": format_bj_iso(received_at),
        "sender": sender,
        "recipient": recipient,
        "content": content,
        "detail": detail,
    }


def parse_like_visitor(
    raw_message: Any,
    *,
    received_at: float,
    anchor_uid: str | None = None,
) -> dict[str, Any] | None:
    """仅提取 WebcastLikeMessage 发送者信息用于观众归档，绝不写入 messages.jsonl。"""
    method = str(getattr(raw_message, "method", "") or "")
    if method != "WebcastLikeMessage":
        return None
    payload = bytes(raw_message.payload)
    if not payload:
        return None
    payload_idx = _index_wire_fields(payload)
    user_wire = payload_idx[1].get(5)
    user_obj = None
    proto = load_webcast_proto()
    like_cls = proto.get("LikeMessage")
    if like_cls is not None:
        try:
            decoded = like_cls()
            decoded.ParseFromString(payload)
            user_obj = decoded.user
        except Exception:
            user_obj = None
    user = _extract_user(user_obj, user_wire, anchor_uid)
    if not user:
        return None
    if not any(user.get(k) for k in ("uid", "sec_uid", "webcast_uid", "nickname")):
        return None
    return {
        "schema_version": SCHEMA_VERSION,
        "observed_at": received_at,
        "user": user,
    }


@dataclass(frozen=True)
class DecodedPushFrame:
    log_id: int
    payload_type: str
    need_ack: bool
    internal_ext: str
    cursor: str
    messages: tuple[Any, ...]


def decode_push_frame(frame_bytes: bytes) -> DecodedPushFrame:
    """解码 WebSocket 二进制 PushFrame，解压 gzip 并解析内部 Response。"""
    proto = load_webcast_proto()
    frame = proto.PushFrame()
    frame.ParseFromString(frame_bytes)
    payload = bytes(frame.payload)
    if not payload:
        return DecodedPushFrame(int(frame.logId), str(frame.payloadType), False, "", "", ())
    if payload.startswith(b"\x1f\x8b"):
        payload = gzip.decompress(payload)
    response = proto.Response()
    response.ParseFromString(payload)
    return DecodedPushFrame(
        log_id=int(frame.logId),
        payload_type=str(frame.payloadType),
        need_ack=bool(response.need_ack),
        internal_ext=str(response.internal_ext),
        cursor=str(response.cursor),
        messages=tuple(response.messages),
    )


def _scalar_str(value: object) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float, str)):
        text = str(value).strip()
        return text if text != "" else None
    return None


def _clean_id(value: object) -> str | None:
    text = _scalar_str(value)
    return None if not text or text in PLACEHOLDERS or not text.strip("*＊") else text


def _mystery_man(user: dict[str, Any]) -> int | None:
    value = user.get("mystery_man")
    return value if type(value) is int else None


def _is_hidden(row: dict[str, Any], user: dict[str, Any]) -> bool:
    # 平台枚举 1 是普通观众。Python 中 True == 1，必须分开判断。
    return bool(
        row.get("is_hidden") is True
        or user.get("is_anonymous") is True
        or user.get("mystery_man") is True
        or _mystery_man(user) == 2
    )


def _rank_entry(row: dict[str, Any], *, source: str, online: bool | None, anchor_uid=None) -> dict[str, Any]:
    user_key = "user_info" if source == "thousand" else "user"
    user = row.get(user_key)
    user = user if isinstance(user, dict) else {}
    if source == "thousand":
        uid = _clean_id(user.get("user_id"))
        sec_uid = _clean_id(user.get("sec_id"))
        nickname = _scalar_str(user.get("nick_name"))
    else:
        uid = _clean_id(user.get("id_str") if "id_str" in user else user.get("id"))
        sec_uid = _clean_id(user.get("sec_uid"))
        nickname = _scalar_str(user.get("nickname"))
    strip_score = source == "audience30"
    entry: dict[str, Any] = {
        "rank": _scalar_str(row.get("rank")),
        "uid": uid,
        "sec_uid": sec_uid,
        "webcast_uid": _clean_id(user.get("webcast_uid")),
        "nickname": nickname,
        "hidden": _is_hidden(row, user),
        "mystery_man": _mystery_man(user),
        "score": None if strip_score else _scalar_str(row.get("score")),
        "exactly_score": None if strip_score else _scalar_str(row.get("exactly_score")),
        "score_description": None if strip_score else _scalar_str(row.get("score_description")),
        "gap_description": None if strip_score else _scalar_str(row.get("gap_description")),
    }
    if any(_scalar_str(user.get(k)) in PLACEHOLDERS for k in ("id", "id_str", "user_id", "sec_uid", "sec_id")):
        entry["id_placeholder"] = True
    if user.get("desensitized_nickname"):
        entry["desensitized_nickname"] = _scalar_str(user["desensitized_nickname"])
    if source == "thousand":
        entry["online"] = online
    else:
        def obj(value):
            return value if isinstance(value, dict) else {}
        fan = obj(obj(user.get("fans_club")).get("data"))
        entry.update(_grades(obj(user.get("pay_grade")).get("level"), fan.get("level"),
                             fan.get("anchor_id"), anchor_uid))
    return entry


@dataclass(frozen=True)
class ParsedRank:
    source: str  # "thousand" | "audience34" | "audience30"
    observed_at: float
    observed_at_bj: str
    capture_phase: str  # "live" | "after_end"
    entries: list[dict[str, Any]]
    groups: list[dict[str, Any]] | None = None
    platform_total: str | None = None
    has_more: bool | None = None


def rank_user_keys(entries: list[dict[str, Any]]) -> frozenset[str]:
    """提取去重后的上榜人员名单集合（忽略名次、分值文案和在线状态波动）。"""
    keys: set[str] = set()
    for item in entries:
        if not isinstance(item, dict):
            continue
        uid = _clean_id(item.get("uid"))
        if uid:
            keys.add(f"uid:{uid}")
            continue
        sec_uid = _clean_id(item.get("sec_uid"))
        if sec_uid:
            keys.add(f"sec:{sec_uid}")
            continue
        wuid = _clean_id(item.get("webcast_uid"))
        if wuid:
            keys.add(f"wuid:{wuid}")
            continue
        nick = _scalar_str(item.get("nickname"))
        if nick:
            keys.add(f"nick:{nick}")
    return frozenset(keys)


def rank_entries_changed(previous: list[dict[str, Any]] | None, current: list[dict[str, Any]]) -> bool:
    """仅看去重后的上榜人员名单集合是否变化（含 1 进 1 出换人），不使用任何哈希摘要。"""
    if previous is None:
        return True
    return rank_user_keys(previous) != rank_user_keys(current)


def _decode_rank_json(body: bytes) -> dict[str, Any]:
    try:
        raw = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeError) as exc:
        raise RankParseError("榜单响应 JSON 无效") from exc
    if not isinstance(raw, dict):
        raise RankParseError("榜单响应根节点不是对象")
    status_code = raw.get("status_code")
    if type(status_code) is not int or status_code != 0:
        code = status_code if type(status_code) is int else None
        raise RankParseError(f"榜单接口返回业务错误 status_code={code}", code)
    data = raw.get("data")
    if not isinstance(data, dict):
        raise RankParseError("榜单响应缺少 data 对象")
    return data


def parse_thousand_rank(body: bytes, *, observed_at: float, capture_phase: str = "live") -> ParsedRank:
    data = _decode_rank_json(body)
    stalls = data.get("stalls")
    if not isinstance(stalls, list):
        raise RankParseError("千钻排行缺少 stalls 列表")
    groups: list[dict[str, Any]] = []
    entries: list[dict[str, Any]] = []
    for idx, stall in enumerate(stalls):
        if not isinstance(stall, dict) or not isinstance(stall.get("seats"), list):
            continue
        online = stall.get("online") if type(stall.get("online")) is bool else None
        seats = [row for row in stall["seats"] if isinstance(row, dict)]
        groups.append({"index": idx, "online": online, "count": len(seats)})
        for row in seats:
            if len(entries) >= MAX_RANK_ROWS:
                break
            entries.append(_rank_entry(row, source="thousand", online=online))
    return ParsedRank(
        source="thousand",
        observed_at=observed_at,
        observed_at_bj=format_bj_iso(observed_at),
        capture_phase=capture_phase,
        entries=entries,
        groups=groups,
    )


def parse_audience34_rank(body: bytes, *, observed_at: float, capture_phase: str = "live", anchor_uid=None) -> ParsedRank:
    data = _decode_rank_json(body)
    ranks = data.get("ranks")
    if not isinstance(ranks, list):
        raise RankParseError("34 榜单缺少 ranks 列表")
    entries = [
        _rank_entry(row, source="audience34", online=None, anchor_uid=anchor_uid)
        for row in ranks[:MAX_RANK_ROWS]
        if isinstance(row, dict)
    ]
    has_more = data.get("has_more") if type(data.get("has_more")) is bool else None
    return ParsedRank(
        source="audience34",
        observed_at=observed_at,
        observed_at_bj=format_bj_iso(observed_at),
        capture_phase=capture_phase,
        entries=entries,
        platform_total=_scalar_str(data.get("total")),
        has_more=has_more,
    )


def parse_audience30_rank(body: bytes, *, observed_at: float, capture_phase: str = "live", anchor_uid=None) -> ParsedRank:
    """解析 30 在线榜（纯游客、不取分值；score 等分值字段统一置 None）。"""
    data = _decode_rank_json(body)
    ranks = data.get("ranks")
    if not isinstance(ranks, list):
        raise RankParseError("30 在线榜缺少 ranks 列表")
    entries = [
        _rank_entry(row, source="audience30", online=None, anchor_uid=anchor_uid)
        for row in ranks[:MAX_RANK_ROWS]
        if isinstance(row, dict)
    ]
    has_more = data.get("has_more") if type(data.get("has_more")) is bool else None
    return ParsedRank(
        source="audience30",
        observed_at=observed_at,
        observed_at_bj=format_bj_iso(observed_at),
        capture_phase=capture_phase,
        entries=entries,
        platform_total=_scalar_str(data.get("total")),
        has_more=has_more,
    )
