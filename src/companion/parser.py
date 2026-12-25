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
    has_id_placeholder = bool((uid is None and raw_uid) or (sec and not _clean_id(sec)))
    if has_id_placeholder:
        user["id_placeholder"] = True
    if 71 in fields:
        user["hidden"] = fields[71] == 1
    fan = first_bytes(fields[24], 1) if isinstance(fields.get(24), bytes) else None
    pay = fields.get(23) if isinstance(fields.get(23), bytes) else None
    avatar_wire = fields.get(9)
    raw_nick = user.get("nickname") or ""
    looks_room_masked = bool(raw_nick and (MASK.search(raw_nick) or raw_nick == "匿名用户"))
    if (
        (isinstance(avatar_wire, bytes) and _PRIVATE_AVATAR_MARK_B in avatar_wire)
        or (has_id_placeholder and uid is None and not _clean_id(sec) and not looks_room_masked)
    ):
        user["placeholder_privacy"] = True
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


_DISPLAY_PLACEHOLDER_RE = re.compile(r"\{(\d+)(?::([^}]+))?\}")


def _extract_text_wire(text_wire: bytes | None) -> tuple[str, list[bytes]]:
    """纯 wire 提取 Text(default_pattern=2, repeated pieces=4)。"""
    if not text_wire:
        return "", []
    pattern_raw: bytes | None = None
    pieces: list[bytes] = []
    for f in parse_wire_fields(text_wire):
        if f.number == 2 and f.wire_type == 2:
            pattern_raw = bytes(f.value)
        elif f.number == 4 and f.wire_type == 2:
            pieces.append(bytes(f.value))
    return (_text(pattern_raw) or ""), pieces


def _piece_string_and_nick_wire(piece_wire: bytes) -> tuple[str, str]:
    """纯 wire 提取 TextPiece(string_value=11, user_value=21->user=1->nickname=3)。"""
    s_raw: bytes | None = None
    uv_raw: bytes | None = None
    for f in parse_wire_fields(piece_wire):
        if f.number == 11 and f.wire_type == 2:
            s_raw = bytes(f.value)
        elif f.number == 21 and f.wire_type == 2:
            uv_raw = bytes(f.value)
    s_val = _text(s_raw) or ""
    nick = ""
    if uv_raw:
        u_raw = first_bytes(uv_raw, 1)
        if u_raw:
            nick = _text(first_bytes(u_raw, 3)) or ""
    return s_val, nick


def _render_common_display_text_wire(
    common_idx: tuple[dict[int, int], dict[int, bytes]],
    *,
    omit_sender_piece: bool = True,
) -> str | None:
    """纯 wire 提取平台 common.display_text 文案模板，与原反射解码语义逐字等价。"""
    pattern_raw, pieces = _extract_text_wire(common_idx[1].get(8))
    pattern = pattern_raw.strip()
    if not pattern:
        return None
    piece_cache: dict[int, tuple[str, str]] = {}

    def _get_piece(idx: int) -> tuple[str, str]:
        cached = piece_cache.get(idx)
        if cached is None:
            cached = _piece_string_and_nick_wire(pieces[idx])
            piece_cache[idx] = cached
        return cached

    def _replace(match: re.Match[str]) -> str:
        idx = int(match.group(1))
        kind = (match.group(2) or "").strip().lower()
        if omit_sender_piece and idx == 0:
            if kind == "user":
                return ""
            if idx < len(pieces):
                s0, _ = _get_piece(0)
                if not s0.strip():
                    return ""
            else:
                return ""
        if idx < len(pieces):
            s_val, nick = _get_piece(idx)
            s_clean = s_val.strip()
            if s_clean:
                return s_clean
            nick_clean = nick.strip()
            if nick_clean:
                return nick_clean
        return ""

    rendered = re.sub(r"\s+", " ", _DISPLAY_PLACEHOLDER_RE.sub(_replace, pattern)).strip()
    return rendered or None


def _render_emoji_text_wire(emoji_content_wire: bytes | None) -> str:
    """纯 wire 渲染 EmojiChatMessage.emoji_content(field 4)。"""
    pattern, pieces = _extract_text_wire(emoji_content_wire)
    if not pattern:
        return ""
    piece_cache: dict[int, tuple[str, str]] = {}

    def _replace(match: re.Match[str]) -> str:
        idx = int(match.group(1))
        if idx < len(pieces):
            cached = piece_cache.get(idx)
            if cached is None:
                cached = _piece_string_and_nick_wire(pieces[idx])
                piece_cache[idx] = cached
            s_val, nick = cached
            return s_val or nick or "[表情]"
        return "[表情]"

    return _DISPLAY_PLACEHOLDER_RE.sub(_replace, pattern)


def _member_display_content_wire(
    common_idx: tuple[dict[int, int], dict[int, bytes]],
    p_blobs: dict[int, bytes],
    action: int | None,
) -> str | None:
    """优先提取平台 common.display_text 中的原始进场描述（如「通过用户推荐来了」），缺失时回退。"""
    rendered = _render_common_display_text_wire(common_idx, omit_sender_piece=True)
    if rendered:
        return rendered
    desc = (_text(p_blobs.get(11)) or "").strip()
    if desc:
        return desc
    return "来了" if action == 1 else None


def parse_webcast_message(
    raw_message: Any,
    *,
    room_id: str,
    received_at: float,
    anchor_uid: str | None = None,
    enabled_types: frozenset[str] | None = None,
) -> dict[str, Any] | None:
    """解析单条 Response.messages 条目；高频消息全程单遍 wire 解码，显式过滤点赞与未启用类型。"""
    method = str(getattr(raw_message, "method", "") or "")
    if method == "WebcastLikeMessage" or method not in SUPPORTED_METHODS:
        return None
    event_type, _class_name = SUPPORTED_METHODS[method]
    if enabled_types is not None and event_type not in enabled_types:
        return None
    payload = bytes(raw_message.payload)

    # T151：彻底移除高频消息的动态 message_factory 反射 ParseFromString，单遍扫描 wire 索引提取全部字段。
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
        sender = _extract_user(None, p_blobs.get(2, b""), anchor_uid)
        content = _text(p_blobs.get(3)) or ""
    elif method == "WebcastEmojiChatMessage":
        sender = _extract_user(None, p_blobs.get(2, b""), anchor_uid)
        text = _text(p_blobs.get(5)) or ""
        if not text:
            text = _render_emoji_text_wire(p_blobs.get(4))
        content = text or "[表情]"
        emoji_id = _indexed_num(payload_idx, 3)
        detail = {"emoji_id": str(emoji_id) if emoji_id else None}
    elif method == "WebcastGiftMessage":
        sender = _extract_user(None, p_blobs.get(7, b""), anchor_uid)
        to_user_wire = p_blobs.get(8)
        recipient = _extract_user(None, to_user_wire, anchor_uid) if to_user_wire is not None else None
        gift_idx = _index_wire_fields(p_blobs.get(15))
        gift_name = _text(gift_idx[1].get(16)) or None
        content = gift_name
        repeat_end = _indexed_num(payload_idx, 9)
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
            "repeat_end": repeat_end if repeat_end is not None else 0,
        }
    elif method == "WebcastLightGiftMessage":
        gift_info_wire = p_blobs.get(7)
        gift_struct_wire = p_blobs.get(13)
        gift_struct_idx = _index_wire_fields(gift_struct_wire)
        gift_name = _text(gift_struct_idx[1].get(16)) or None
        content = gift_name
        gift_info_id = _indexed_num(_index_wire_fields(gift_info_wire), 1) if gift_info_wire is not None else None
        gift_id = gift_info_id if gift_info_id else _indexed_num(gift_struct_idx, 5)
        diamond_count = _indexed_num(gift_struct_idx, 12)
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
        sender = _extract_user(None, p_blobs.get(2, b""), anchor_uid)
        action = _indexed_num(payload_idx, 10)
        content = _member_display_content_wire(common_idx, p_blobs, action)
        detail = {
            "action": action,
            "enter_type": _indexed_num(payload_idx, 9),
            "member_count": _indexed_num(payload_idx, 3),
        }
    elif method == "WebcastSocialMessage":
        sender = _extract_user(None, p_blobs.get(2, b""), anchor_uid)
        action_val = _indexed_num(payload_idx, 4)
        action = action_val if action_val is not None else 0
        kind = {1: "follow", 3: "share"}.get(action, "other")
        content = (
            _render_common_display_text_wire(common_idx, omit_sender_piece=True)
            or {1: "关注了主播", 3: "分享了直播间"}.get(action, f"社交互动({action})")
        )
        detail = {"action": action, "kind": kind}
    elif method == "WebcastFansclubMessage":
        sender = _extract_user(None, p_blobs.get(4, b""), anchor_uid)
        action = _indexed_num(payload_idx, 2)
        raw_content = (_text(p_blobs.get(3)) or "").strip()
        content = (
            raw_content
            or _render_common_display_text_wire(common_idx, omit_sender_piece=True)
            or "粉丝团通知"
        )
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
    if user_wire is None:
        return None
    user = _extract_user(None, user_wire, anchor_uid)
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


ALIAS = re.compile(r"神秘人(?:[一二三四五六七]阶|[0-9]+)")
MASK = re.compile(r"[*＊]{2,}")
_DOU_ALIAS = re.compile(r"dou[0-9]+")


_PRIVATE_AVATAR_MARK = "webcast/private/"
_PRIVATE_AVATAR_MARK_B = _PRIVATE_AVATAR_MARK.encode("ascii")


def _image_matches(image: Any, markers: tuple[str, ...]) -> bool:
    if not isinstance(image, dict):
        return False
    uri = image.get("uri")
    if isinstance(uri, str) and any(m in uri for m in markers):
        return True
    urls = image.get("url_list")
    if isinstance(urls, list):
        for url in urls:
            if isinstance(url, str) and any(m in url for m in markers):
                return True
    return False


def _has_placeholder_privacy_signal(
    user: dict[str, Any],
    *,
    uid: str | None,
    sec_uid: str | None,
    has_id_placeholder: bool,
) -> bool:
    """按平台物理信号识别不限前缀的占位隐身（与房间级 is_anonymous 及普通实名隐藏荣耀图标区分）。"""
    if user.get("is_anonymous") is True:
        return False
    if _image_matches(user.get("avatar_thumb"), (_PRIVATE_AVATAR_MARK,)):
        return True
    raw_nick = _scalar_str(user.get("nickname")) or ""
    if raw_nick and (MASK.search(raw_nick) or raw_nick == "匿名用户"):
        return False
    return bool(has_id_placeholder and not uid and not sec_uid)


def is_anonymous_or_mystery(user: Any) -> bool:
    """判定是否带平台显式匿名/神秘人标记；严格区分 Python True == 1。"""
    if not isinstance(user, dict):
        return False
    value = user.get("mystery_man")
    return (type(value) is int and value == 2) or value is True or user.get("is_anonymous") is True


def _valid_name_text(name: str, user: dict[str, Any], *, check_privacy_flags: bool) -> str | None:
    if (
        not name
        or not name.strip("*＊")
        or MASK.search(name)
        or ALIAS.fullmatch(name)
        or name in ("神秘人", "匿名用户")
    ):
        return None
    # 仅在校验当前现场名（check_privacy_flags=True）时，按当前帧的占位/隐藏/匿名信号拦截 dou+数字；
    # 若已与 display_name 分离出核实真名，则不再用当前现场帧的 id_placeholder 反向误杀默认 dou+数字真名。
    if check_privacy_flags and _DOU_ALIAS.fullmatch(name):
        placeholder = bool(
            user.get("id_placeholder")
            or any(str(user.get(k)).strip() in PLACEHOLDERS for k in ("uid", "sec_uid"))
        )
        flagged = bool(
            user.get("hidden")
            or user.get("rank_hidden")
            or user.get("is_hidden")
            or is_anonymous_or_mystery(user)
        )
        if placeholder or flagged:
            return None
    return name


def valid_name(user: Any) -> str | None:
    """判定可写入真实昵称主槽位的有效名称（显式匿名/神秘人标记主导 + 脱敏/占位兜底）。"""
    if not isinstance(user, dict):
        return None
    raw_display = user.get("display_name")
    raw_nick = user.get("nickname")
    display = raw_display.strip() if isinstance(raw_display, str) else ""
    nick = raw_nick.strip() if isinstance(raw_nick, str) else ""
    # 若内部已分离出与现场 display_name 不同的已核实 nickname（例如穿脱皮肤或同快照互补），
    # 校验该真实 nickname 时不受最新现场 mystery/hidden/id_placeholder 标记反向误杀，但仍须过脱敏与占位词检查。
    if display and nick and nick != display:
        return _valid_name_text(nick, user, check_privacy_flags=False)
    if is_anonymous_or_mystery(user) or user.get("placeholder_privacy") is True or user.get("id_placeholder") is True:
        return None
    candidate = display or nick
    return _valid_name_text(candidate, user, check_privacy_flags=True)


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


def _rank_primary_key(row: dict[str, Any], index: int) -> tuple[float, float, int, int, int, int]:
    score = _parse_score_num(row)
    rank = _parse_rank_num(row.get("rank"))
    has_valid_id = 1 if (_clean_id(row.get("uid")) or _clean_id(row.get("sec_uid"))) else 0
    anon_or_myst = is_anonymous_or_mystery(row)
    rank_hid = row.get("rank_hidden") is True or (
        row.get("rank_hidden") is None and row.get("hidden") is True and not anon_or_myst
    )
    return (
        score if score is not None else float("-inf"),
        -rank if rank is not None else float("-inf"),
        has_valid_id,
        0 if anon_or_myst else 1,
        0 if rank_hid else 1,
        -index,
    )


def consolidate_rank_entries(
    entries: list[dict[str, Any]],
    *,
    source: str,
    cross_identities: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """按无冲突 webcast_uid 整合 34/30 榜单同场重复行，保留主行原 rank 与现场态并互补有效字段。"""
    if source not in ("audience34", "audience30"):
        return [dict(row) for row in entries if isinstance(row, dict)]

    cleaned_wuids: list[str | None] = []
    groups: dict[str, list[int]] = {}
    for idx, row in enumerate(entries):
        if not isinstance(row, dict):
            cleaned_wuids.append(None)
            continue
        wuid = _clean_id(row.get("webcast_uid"))
        cleaned_wuids.append(wuid)
        if wuid:
            groups.setdefault(wuid, []).append(idx)

    winner_by_wuid: dict[str, int] = {}
    merged_by_index: dict[int, dict[str, Any]] = {}

    for wuid, indices in groups.items():
        ci = cross_identities.get(wuid) if cross_identities else None
        # 单快照无重复且无跨快照上下文时走快路径，免去集合分配、分值解析与正则开销。
        if len(indices) == 1 and ci is None:
            continue

        conflict = bool(getattr(ci, "conflict", False)) if ci is not None else False
        if conflict:
            continue

        ci_uid = _clean_id(getattr(ci, "uid", None)) if ci is not None else None
        ci_sec = _clean_id(getattr(ci, "sec_uid", None)) if ci is not None else None
        if len(indices) == 1:
            row = entries[indices[0]]
            r_uid = _clean_id(row.get("uid"))
            r_sec = _clean_id(row.get("sec_uid"))
            if (r_uid and ci_uid and r_uid != ci_uid) or (r_sec and ci_sec and r_sec != ci_sec):
                continue
            winner_idx = indices[0]
            best_uid = r_uid or ci_uid
            best_sec = r_sec or ci_sec
        else:
            uids: set[str] = {ci_uid} if ci_uid else set()
            secs: set[str] = {ci_sec} if ci_sec else set()
            for idx in indices:
                row = entries[idx]
                if r_uid := _clean_id(row.get("uid")):
                    uids.add(r_uid)
                if r_sec := _clean_id(row.get("sec_uid")):
                    secs.add(r_sec)
            if len(uids) > 1 or len(secs) > 1:
                continue
            winner_idx = max(indices, key=lambda i: _rank_primary_key(entries[i], i))
            primary_row = entries[winner_idx]
            best_uid = _clean_id(primary_row.get("uid")) or (next(iter(uids)) if uids else None)
            best_sec = _clean_id(primary_row.get("sec_uid")) or (next(iter(secs)) if secs else None)

        winner_by_wuid[wuid] = winner_idx
        primary = entries[winner_idx]
        merged = dict(primary)
        merged["webcast_uid"] = wuid
        merged["uid"] = best_uid
        merged["sec_uid"] = best_sec

        primary_display = _scalar_str(primary.get("display_name")) or _scalar_str(primary.get("nickname"))

        # 同快照互补或跨快照回填到有效账号后清理占位标记；但 dou+数字 占位现场保留标记以便防误入真名与双显。
        if merged.get("id_placeholder") and (best_uid or best_sec):
            keep_dou_placeholder = bool(
                primary_display
                and _DOU_ALIAS.fullmatch(primary_display)
                and not is_anonymous_or_mystery(primary)
                and not primary.get("hidden")
            )
            if not keep_dou_placeholder:
                merged.pop("id_placeholder", None)

        for level_key in ("pay_grade_level", "fans_club_level"):
            best_level = _positive(getattr(ci, level_key, None)) if ci is not None else None
            for idx in indices:
                lvl = _positive(entries[idx].get(level_key))
                if lvl is not None:
                    best_level = lvl if best_level is None else max(best_level, lvl)
            if best_level is not None:
                merged[level_key] = best_level

        if not valid_name(primary):
            real_name: str | None = None
            if len(indices) > 1:
                for idx in indices:
                    if idx == winner_idx:
                        continue
                    real_name = valid_name(entries[idx])
                    if real_name:
                        break
            if not real_name and ci is not None:
                ci_nick = getattr(ci, "nickname", None)
                if isinstance(ci_nick, str) and ci_nick.strip():
                    real_name = ci_nick.strip()
            if real_name:
                if primary_display:
                    merged["display_name"] = primary_display
                elif is_anonymous_or_mystery(primary):
                    # 神秘人/匿名主行现场名为空时补齐与前端一致的占位现场名，避免与真名分离失败被下游误清。
                    m_val = primary.get("mystery_man")
                    merged["display_name"] = (
                        "神秘人" if ((type(m_val) is int and m_val == 2) or m_val is True) else "匿名用户"
                    )
                merged["nickname"] = real_name

        merged_by_index[winner_idx] = merged

    result: list[dict[str, Any]] = []
    for idx, row in enumerate(entries):
        if not isinstance(row, dict):
            continue
        wuid = cleaned_wuids[idx]
        if wuid and wuid in winner_by_wuid:
            if winner_by_wuid[wuid] == idx:
                result.append(merged_by_index[idx])
            continue
        result.append(dict(row))
    return result


def _is_hidden(row: dict[str, Any], user: dict[str, Any]) -> bool:
    # 平台枚举 1 是普通观众。Python 中 True == 1，必须分开判断。
    return bool(
        row.get("is_hidden") is True
        or is_anonymous_or_mystery(user)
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
    rank_hidden = row.get("is_hidden") is True
    is_anonymous = user.get("is_anonymous") is True
    entry: dict[str, Any] = {
        "rank": _scalar_str(row.get("rank")),
        "uid": uid,
        "sec_uid": sec_uid,
        "webcast_uid": _clean_id(user.get("webcast_uid")),
        "nickname": nickname,
        "hidden": _is_hidden(row, user),
        "rank_hidden": rank_hidden,
        "is_anonymous": is_anonymous,
        "mystery_man": _mystery_man(user),
        "score": None if strip_score else _scalar_str(row.get("score")),
        "exactly_score": None if strip_score else _scalar_str(row.get("exactly_score")),
        "score_description": None if strip_score else _scalar_str(row.get("score_description")),
        "gap_description": None if strip_score else _scalar_str(row.get("gap_description")),
    }
    has_id_placeholder = any(
        _scalar_str(user.get(k)) in PLACEHOLDERS for k in ("id", "id_str", "user_id", "sec_uid", "sec_id")
    )
    if has_id_placeholder:
        entry["id_placeholder"] = True
    if _has_placeholder_privacy_signal(
        user,
        uid=uid,
        sec_uid=sec_uid,
        has_id_placeholder=has_id_placeholder,
    ):
        entry["placeholder_privacy"] = True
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
    entries = consolidate_rank_entries(
        [
            _rank_entry(row, source="audience34", online=None, anchor_uid=anchor_uid)
            for row in ranks[:MAX_RANK_ROWS]
            if isinstance(row, dict)
        ],
        source="audience34",
    )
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
    entries = consolidate_rank_entries(
        [
            _rank_entry(row, source="audience30", online=None, anchor_uid=anchor_uid)
            for row in ranks[:MAX_RANK_ROWS]
            if isinstance(row, dict)
        ],
        source="audience30",
    )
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
