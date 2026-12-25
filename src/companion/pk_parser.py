"""多人与多玩法 PK 的无状态 Protobuf wire 与双通道 HTTP 精简解析（ADR 0037）。"""

from __future__ import annotations

from collections import Counter
import json
from typing import Any

from .parser import SCHEMA_VERSION, first_bytes, first_varint, format_bj_iso, parse_wire_fields

PK_METHODS = frozenset(
    {
        "LinkMicMethod",
        "LinkMicBattleMethod",
        "LinkMicArmiesMethod",
        "LinkMicBattleFinishMethod",
        "BattleStatusMessage",
        "BattleEndPunishMessage",
        "BattleRankSeasonMessage",
    }
)

ANONYMOUS_PLACEHOLDER_UIDS = frozenset({"", "0", "-1", "111111"})
MAX_RANKLIST_USERS = 100
MAX_MAP_USERS = 20


def is_anonymous_uid(uid: str | None) -> bool:
    return uid is None or str(uid).strip() in ANONYMOUS_PLACEHOLDER_UIDS


def _wire_text(data: bytes, field: int) -> str | None:
    value = first_bytes(data, field)
    if value is None:
        return None
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        return None


def _wire_identity(data: bytes, number: int, string: int | None = None) -> str | None:
    explicit = _wire_text(data, string) if string else None
    value = first_varint(data, number)
    return explicit or (str(value) if value else None)


def _wire_children(data: bytes, field: int) -> list[bytes]:
    return [bytes(item.value) for item in parse_wire_fields(data) if item.number == field and item.wire_type == 2]


def _str_id(value: Any) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return str(value) if value > 0 else None
    if isinstance(value, str):
        cleaned = value.strip()
        return cleaned if cleaned and cleaned != "0" else None
    return None


def _int_opt(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    return None


def _str_opt(value: Any, *, max_len: int = 160) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned[:max_len] if cleaned else None


def derive_mode_label(
    *,
    shell_name: str | None = None,
    theme: str | None = None,
    finish_title: str | None = None,
    play_mode: int | None = None,
    team_mode: int | None = None,
) -> tuple[str, bool]:
    """按平台原文配置优先推导玩法名称与是否双阵营团战。"""
    is_team = bool(team_mode == 1)
    for raw in (shell_name, theme):
        cleaned = (raw or "").strip()
        if cleaned:
            return cleaned, is_team
    if finish_title:
        cleaned = finish_title.strip()
        for suffix in ("结束", "结算", "完成"):
            if cleaned.endswith(suffix) and len(cleaned) > len(suffix):
                cleaned = cleaned[: -len(suffix)].strip()
                break
        if cleaned:
            return cleaned, is_team
    if play_mode == 201:
        return "比拼", is_team
    if play_mode == 101:
        return "投票", is_team
    if is_team:
        return "团战", True
    return "PK", False


def _decode_score(data: bytes, *, finish: bool = False) -> dict[str, Any]:
    value = first_varint(data, 1)
    blur = _wire_text(data, 15 if finish else 7)
    relative = _wire_text(data, 12 if finish else 4)
    relative_text = _wire_text(data, 19) if not finish else None
    raw = str(value) if value is not None else None
    is_blurred = bool(relative) or (blur is not None and blur != "" and blur != raw)
    entry: dict[str, Any] = {
        "anchor_id": _wire_identity(data, 2, 8 if finish else 21),
        "value": raw,
        "display": blur or relative or raw,
        "quality": "blurred" if is_blurred else ("observed" if raw is not None else "unknown"),
        "battle_rank": first_varint(data, 16 if finish else 8),
    }
    if not finish:
        team_id = first_varint(data, 12)
        team_score = first_varint(data, 11)
        if team_id is not None and team_id > 0:
            entry["team_id"] = team_id
        if team_score is not None:
            entry["team_score"] = str(team_score)
        if relative_text:
            entry["relative_text"] = relative_text
    return entry


def _decode_contributors(data: bytes, *, finish: bool = False) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for index, user in enumerate(_wire_children(data, 2 if finish else 1)):
        value = first_varint(user, 4 if finish else 2)
        uid = _wire_identity(user, 1, 5 if finish else None)
        result.append(
            {
                "uid": uid,
                "nickname": _wire_text(user, 2 if finish else 3),
                "position": index + 1,
                "value": str(value) if value is not None else None,
                "is_anonymous": is_anonymous_uid(uid),
            }
        )
    return result


def _decode_anchor(entry: bytes) -> dict[str, Any]:
    anchor_id = _wire_identity(entry, 1)
    detail = first_bytes(entry, 2) or b""
    user = first_bytes(detail, 1) or b""
    uid = _wire_identity(user, 1, 5) or anchor_id
    nickname = _wire_text(user, 2)
    sec_uid = _wire_text(user, 6)
    team_id = first_varint(detail, 10)
    room_id = _wire_text(detail, 13)
    item: dict[str, Any] = {
        "anchor_id": uid,
        "nickname": nickname,
        "sec_anchor_id": sec_uid,
        "room_id": room_id,
    }
    if team_id is not None and team_id > 0:
        item["team_id"] = team_id
    return item


def _decode_settings(settings: bytes) -> dict[str, Any]:
    f18 = first_bytes(settings, 18) or b""
    f31 = first_bytes(settings, 31) or b""
    finish_title = _wire_text(f18, 2)
    theme = _wire_text(settings, 7)
    play_mode = None
    team_mode = None
    activity_mode = None
    shell_name = None
    season_hint = None
    raw_cfg = _wire_text(settings, 39)
    if raw_cfg and raw_cfg.lstrip().startswith("{"):
        try:
            cfg = json.loads(raw_cfg)
        except ValueError:
            cfg = None
        if isinstance(cfg, dict):
            bcs = cfg.get("battle_config_setting")
            if isinstance(bcs, dict):
                shell = bcs.get("shell_config")
                if isinstance(shell, dict) and isinstance(shell.get("name"), str) and shell["name"].strip():
                    shell_name = shell["name"].strip()
                if isinstance(bcs.get("play_mode"), int):
                    play_mode = bcs["play_mode"]
                if isinstance(bcs.get("team_mode"), int):
                    team_mode = bcs["team_mode"]
                if isinstance(bcs.get("activity_mode"), int):
                    activity_mode = bcs["activity_mode"]
            if not shell_name:
                tcfg = cfg.get("title_config")
                if isinstance(tcfg, dict):
                    for key in ("title", "name", "content"):
                        val = tcfg.get(key)
                        if isinstance(val, str) and val.strip():
                            shell_name = val.strip()
                            break
            rsi = cfg.get("rank_season_info")
            if isinstance(rsi, dict) and isinstance(rsi.get("start_notify_content"), str) and rsi["start_notify_content"].strip():
                season_hint = rsi["start_notify_content"].strip()
    if play_mode is None:
        play_mode = first_varint(f31, 9)
    if team_mode is None:
        team_mode = first_varint(f31, 10)
    mode_label, is_team_mode = derive_mode_label(
        shell_name=shell_name,
        theme=theme,
        finish_title=finish_title,
        play_mode=play_mode,
        team_mode=team_mode,
    )
    info: dict[str, Any] = {
        "battle_id": _wire_identity(settings, 2, 42),
        "channel_id": _wire_identity(settings, 6, 43),
        "start_time_ms": first_varint(settings, 3),
        "duration_seconds": first_varint(settings, 4),
        "punish_duration_seconds": first_varint(settings, 19),
        "status_raw": first_varint(settings, 40),
        "battle_type": first_varint(settings, 35),
        "play_mode": play_mode,
        "team_mode": team_mode,
        "mode_label": mode_label,
        "is_team_mode": is_team_mode,
    }
    if activity_mode is not None:
        info["activity_mode"] = activity_mode
    if finish_title:
        info["finish_title"] = finish_title
    if theme:
        info["theme"] = theme
    if season_hint:
        info["season_hint"] = season_hint
    return info


def score_preview(scores: list[dict[str, Any]]) -> str:
    if not scores:
        return ""
    ranked = sorted(
        scores,
        key=lambda item: (
            item.get("battle_rank") if isinstance(item.get("battle_rank"), int) and item["battle_rank"] > 0 else 999,
            -(int(item["value"]) if isinstance(item.get("value"), str) and item["value"].isdigit() else -1),
        ),
    )
    if len(ranked) == 2:
        left = ranked[0].get("display") or "未知"
        right = ranked[1].get("display") or "未知"
        return f"{left} : {right}"
    top = " / ".join(f"第{idx + 1} {item.get('display') or '未知'}" for idx, item in enumerate(ranked[:3]))
    return f"{top} 等{len(ranked)}人" if len(ranked) > 3 else top


def summary_text(pk: dict[str, Any]) -> str:
    """生成主公屏里程碑与检索可读中文摘要。"""
    kind = str(pk.get("kind") or "unknown")
    mode = str(pk.get("mode_label") or "PK")
    count = pk.get("anchor_count")
    prefix = f"{count}人{mode}" if isinstance(count, int) and count > 2 else mode
    scores = pk.get("scores") if isinstance(pk.get("scores"), list) else []
    preview = score_preview(scores)
    if kind == "start":
        names = [str(a.get("nickname")) for a in (pk.get("anchors") or []) if isinstance(a, dict) and a.get("nickname")]
        suffix = f"（{' vs '.join(names[:3])}{' 等' if len(names) > 3 else ''}）" if names else ""
        return f"{prefix} 开打{suffix}"
    if kind == "finish":
        stage = "结束·进惩罚" if pk.get("status_raw") == 2 else "结束"
        return f"{prefix} {stage}{f'（{preview}）' if preview else ''}"
    if kind == "punish_end":
        return f"{prefix} 惩罚结束"
    if kind == "scores":
        return f"{prefix} 比分更新{f'（{preview}）' if preview else ''}"
    if kind == "contributors":
        groups = pk.get("contributors") if isinstance(pk.get("contributors"), list) else []
        return f"PK 贡献榜观察（{len(groups)}方）"
    if kind == "http_snapshot":
        return f"{prefix} 战局快照{f'（{preview}）' if preview else ''}"
    if kind == "ranklist_snapshot":
        uv = pk.get("contributer_total_uv")
        return f"{prefix} 完整贡献榜{f'（共{uv}人助力）' if isinstance(uv, int) else ''}"
    if kind == "season_rank":
        hint = pk.get("season_hint")
        return f"PK 段位提示：{hint}" if hint else "PK 段位观察"
    if kind == "status":
        st = pk.get("status_raw")
        stage = "进行中" if st == 1 else "进入惩罚" if st == 2 else "已结束" if st == 3 else "状态更新"
        return f"{prefix} {stage}"
    return "PK 观察"


def decode_ws_pk(method: str, payload: bytes) -> dict[str, Any] | None:
    """无状态解码单条 PK WebSocket 消息；装饰性辅助帧返回 None。"""
    canonical = method.removeprefix("Webcast")
    if canonical not in PK_METHODS or not payload:
        return None
    common = first_bytes(payload, 1) or b""
    created = first_varint(common, 4)
    created_ms = created * 1000 if created and created < 100_000_000_000 else created
    value: dict[str, Any] = {
        "kind": "unknown",
        "milestone": None,
        "battle_id": None,
        "channel_id": None,
        "source_room_id": _wire_identity(common, 3),
        "source_time_ms": created_ms,
        "scores": [],
        "contributors": [],
        "contributors_provided": False,
        "field_basis": "pk-wire/2",
        "common_message_id": _wire_identity(common, 2),
    }

    if canonical == "LinkMicMethod":
        if first_varint(payload, 2) != 202:
            return None
        scores = [_decode_score(item) for item in _wire_children(payload, 17)]
        is_team = any(item.get("team_id") is not None for item in scores)
        value.update(
            kind="scores",
            battle_id=_wire_identity(payload, 104, 114),
            channel_id=_wire_identity(payload, 8),
            start_time_ms=first_varint(payload, 26),
            scores=scores,
            anchor_count=len(scores) or None,
            is_team_mode=is_team or None,
        )
        return value

    if canonical == "LinkMicArmiesMethod":
        value["kind"] = "contributors"
        value["contributors_provided"] = any(_wire_children(payload, number) for number in (2, 3))
        mapped: Counter[bytes] = Counter()
        for entry in _wire_children(payload, 2):
            army = first_bytes(entry, 2) or b""
            mapped[army] += 1
            value["contributors"].append({"anchor_id": _wire_identity(entry, 1), "users": _decode_contributors(army)})
        for army in _wire_children(payload, 3):
            if mapped[army]:
                mapped[army] -= 1
                continue
            value["contributors"].append({"anchor_id": None, "users": _decode_contributors(army)})
        value["ranklist_scope"] = "ws_top20"
        return value

    if canonical == "BattleStatusMessage":
        # 平台实测确认：BattleStatusMessage 中 f2 为 channel_id、f3 为 battle_id（与 BattleMethod 相反）。
        channel_id = _wire_text(payload, 2) or _wire_identity(payload, 2)
        battle_id = _wire_text(payload, 3) or _wire_identity(payload, 3)
        status_raw = first_varint(payload, 4)
        start_raw = _wire_text(payload, 8)
        start_ms = int(start_raw) if start_raw and start_raw.isdigit() else first_varint(payload, 8)
        value.update(
            kind="status",
            battle_id=battle_id,
            channel_id=channel_id,
            status_raw=status_raw,
            duration_seconds=first_varint(payload, 6),
            punish_duration_seconds=first_varint(payload, 7),
            start_time_ms=start_ms,
        )
        return value

    if canonical == "BattleEndPunishMessage":
        settings = first_bytes(payload, 2) or b""
        value.update(_decode_settings(settings))
        value["kind"] = "punish_end"
        value["milestone"] = "punish_end"
        return value

    if canonical == "BattleRankSeasonMessage":
        body = first_bytes(payload, 2) or b""
        score_delta_box = first_bytes(body, 1) or b""
        value.update(
            kind="season_rank",
            season_hint=_wire_text(body, 3),
            season_delta=_wire_text(score_delta_box, 1),
        )
        return value

    # LinkMicBattleMethod / LinkMicBattleFinishMethod
    settings = first_bytes(payload, 2) or b""
    decoded_settings = _decode_settings(settings)
    status = decoded_settings.get("status_raw")
    value.update(decoded_settings)
    if canonical == "LinkMicBattleMethod":
        anchors = [_decode_anchor(item) for item in _wire_children(payload, 6)]
        if anchors:
            value["anchors"] = anchors
            value["anchor_count"] = len(anchors)
            if not value.get("is_team_mode") and any(a.get("team_id") is not None for a in anchors):
                value["is_team_mode"] = True
                if value.get("mode_label") == "PK":
                    value["mode_label"] = "团战"
        value["kind"] = "start" if status == 1 else "status"
        if value["kind"] == "start":
            value["milestone"] = "start"
    else:
        finish_scores = [_decode_score(item, finish=True) for item in _wire_children(payload, 4)]
        finish_contributors = [
            {"anchor_id": _wire_identity(item, 1, 3), "users": _decode_contributors(item, finish=True)}
            for item in _wire_children(payload, 3)
        ]
        value.update(
            kind="finish",
            milestone="finish",
            end_reason=first_varint(payload, 8),
            contributors_provided=bool(finish_contributors),
            scores=finish_scores,
            contributors=finish_contributors,
            anchor_count=len(finish_scores) or len(finish_contributors) or None,
        )
    return value


def build_pk_milestone_message(
    pk: dict[str, Any],
    *,
    method: str,
    message_id: str | None,
    room_id: str,
    received_at: float,
) -> dict[str, Any] | None:
    """仅将 start / finish / punish_end 里程碑封装为紧凑公屏消息（不带大数组）。"""
    milestone = pk.get("milestone")
    if milestone not in ("start", "finish", "punish_end"):
        return None
    scores = pk.get("scores") if isinstance(pk.get("scores"), list) else []
    detail: dict[str, Any] = {
        "battle_id": pk.get("battle_id"),
        "channel_id": pk.get("channel_id"),
        "kind": pk.get("kind"),
        "milestone": milestone,
        "mode_label": pk.get("mode_label") or "PK",
        "anchor_count": pk.get("anchor_count"),
        "is_team_mode": bool(pk.get("is_team_mode")),
        "status_raw": pk.get("status_raw"),
    }
    preview = score_preview(scores)
    if preview:
        detail["score_preview"] = preview
    source_room = pk.get("source_room_id") or pk.get("room_id")
    if source_room is not None and str(source_room) != str(room_id):
        detail["source_room_id"] = str(source_room)
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": "pk",
        "method": method,
        "message_id": message_id,
        "room_id": str(room_id),
        "platform_time": pk.get("source_time_ms"),
        "platform_time_unit": "ms" if pk.get("source_time_ms") is not None else None,
        "received_at": received_at,
        "received_at_bj": format_bj_iso(received_at),
        "sender": None,
        "recipient": None,
        "content": summary_text(pk),
        "detail": detail,
    }


def _extract_mode_from_config(cfg: Any, *, theme: str | None = None) -> tuple[str, bool, int | None, int | None]:
    shell_name = None
    play_mode = None
    team_mode = None
    if isinstance(cfg, dict):
        shell = cfg.get("shell_config")
        if isinstance(shell, dict):
            shell_name = _str_opt(shell.get("name"), max_len=64)
        play_mode = _int_opt(cfg.get("play_mode"))
        team_mode = _int_opt(cfg.get("team_mode"))
    mode_label, is_team = derive_mode_label(
        shell_name=shell_name,
        theme=theme,
        play_mode=play_mode,
        team_mode=team_mode,
    )
    return mode_label, is_team, play_mode, team_mode


def _has_private_avatar(user: dict[str, Any]) -> bool:
    for key in ("avatar_thumb", "avatar_medium", "avatar_large"):
        av = user.get(key)
        if not isinstance(av, dict):
            continue
        uri = str(av.get("uri") or "")
        if "webcast/private/" in uri:
            return True
        urls = av.get("url_list")
        if isinstance(urls, list) and any(isinstance(u, str) and "webcast/private/" in u for u in urls):
            return True
    return False


def _is_placeholder_sec_uid(sec_uid: str | None) -> bool:
    if not sec_uid:
        return False
    cleaned = sec_uid.strip()
    return not cleaned or not cleaned.strip("*＊")


def _compact_ranklist_user(entry: Any, position: int) -> dict[str, Any] | None:
    if not isinstance(entry, dict):
        return None
    user = entry.get("user") if isinstance(entry.get("user"), dict) else {}
    uid = _str_id(user.get("id_str")) or _str_id(user.get("id")) or _str_id(entry.get("user_id_str")) or _str_id(entry.get("user_id"))
    sec_uid = _str_opt(user.get("sec_uid"), max_len=160)
    if _is_placeholder_sec_uid(sec_uid):
        sec_uid = None
    nickname = _str_opt(user.get("nickname"), max_len=120) or _str_opt(entry.get("nickname"), max_len=120)
    score_val = _int_opt(entry.get("score"))
    mystery_man = _int_opt(user.get("mystery_man"))
    if mystery_man is None:
        mystery_man = _int_opt(entry.get("mystery_man"))
    secret_raw = user.get("secret")
    hidden_flag = bool(
        (isinstance(secret_raw, bool) and secret_raw)
        or (isinstance(secret_raw, int) and secret_raw == 1)
        or entry.get("is_hidden") is True
        or _has_private_avatar(user)
    )
    explicit_anon = bool(entry.get("is_anonymous") is True or user.get("is_anonymous") is True or mystery_man == 2)
    is_anon = explicit_anon or (is_anonymous_uid(uid) and not sec_uid)
    if uid == "111111":
        is_anon = True
        sec_uid = None
    pay_grade = user.get("pay_grade") if isinstance(user.get("pay_grade"), dict) else {}
    pay_grade_level = _int_opt(pay_grade.get("level"))
    fans_club = user.get("fans_club") if isinstance(user.get("fans_club"), dict) else {}
    fc_data = fans_club.get("data") if isinstance(fans_club.get("data"), dict) else {}
    fans_club_level = _int_opt(fc_data.get("level"))
    fans_club_anchor_id = _str_id(fc_data.get("anchor_id")) or _str_id(fc_data.get("anchor_id_str"))
    return {
        "uid": uid,
        "sec_uid": sec_uid,
        "nickname": nickname,
        "position": position,
        "value": str(score_val) if score_val is not None else None,
        "is_anonymous": is_anon,
        "hidden": hidden_flag,
        "mystery_man": mystery_man,
        "pay_grade_level": pay_grade_level,
        "fans_club_level": fans_club_level,
        "fans_club_anchor_id": fans_club_anchor_id,
    }


def decode_linkmic_list_json(
    raw_body: bytes,
    *,
    room_id: str,
    battle_id: str | None = None,
    channel_id: str | None = None,
    received_at: float,
) -> dict[str, Any] | None:
    """精简解析纯游客 /webcast/linkmic/list/ 响应。"""
    try:
        raw = json.loads(raw_body)
    except (ValueError, UnicodeError):
        return None
    if not isinstance(raw, dict) or raw.get("status_code") != 0:
        return None
    data = raw.get("data")
    if not isinstance(data, dict):
        return None
    battle_stats = data.get("battle_stats") if isinstance(data.get("battle_stats"), dict) else {}
    settings = battle_stats.get("battle_settings") if isinstance(battle_stats.get("battle_settings"), dict) else {}
    resolved_battle_id = _str_id(battle_stats.get("battle_id")) or _str_id(settings.get("battle_id")) or _str_id(battle_id)
    resolved_channel_id = _str_id(battle_stats.get("channel_id")) or _str_id(settings.get("channel_id")) or _str_id(channel_id)
    if not resolved_battle_id and not battle_stats:
        return None

    theme = _str_opt(settings.get("theme"), max_len=64)
    mode_label, is_team, play_mode, team_mode = _extract_mode_from_config(
        settings.get("battle_config_setting"),
        theme=theme,
    )
    anchors: list[dict[str, Any]] = []
    anchor_by_id: dict[str, dict[str, Any]] = {}
    team_id_by_anchor: dict[str, int] = {}

    def _extract_own_room_id(user_obj: dict[str, Any]) -> str | None:
        own_room = user_obj.get("own_room")
        if not isinstance(own_room, dict):
            return None
        for key in ("room_ids_str", "room_ids"):
            vals = own_room.get(key)
            if isinstance(vals, list) and vals:
                rid = _str_id(vals[0])
                if rid:
                    return rid
        return None

    for item in data.get("user") if isinstance(data.get("user"), list) else []:
        if not isinstance(item, dict):
            continue
        user_obj = item.get("user") if isinstance(item.get("user"), dict) else item
        aid = (
            _str_id(user_obj.get("id_str"))
            or _str_id(user_obj.get("id"))
            or _str_id(item.get("id_str"))
            or _str_id(item.get("id"))
        )
        if not aid or aid in anchor_by_id:
            continue
        entry_a: dict[str, Any] = {
            "anchor_id": aid,
            "sec_anchor_id": _str_opt(user_obj.get("sec_uid"), max_len=160) or _str_opt(item.get("sec_uid"), max_len=160),
            "nickname": _str_opt(user_obj.get("nickname") or user_obj.get("nick_name"), max_len=120)
            or _str_opt(item.get("nickname") or item.get("nick_name"), max_len=120),
            "room_id": _str_id(item.get("room_id")) or _str_id(user_obj.get("room_id")) or _extract_own_room_id(user_obj),
        }
        anchor_by_id[aid] = entry_a
        anchors.append(entry_a)

    user_infos = battle_stats.get("user_infos") if isinstance(battle_stats.get("user_infos"), dict) else {}
    for raw_aid, info in user_infos.items():
        if not isinstance(info, dict):
            continue
        user_obj = info.get("user") if isinstance(info.get("user"), dict) else info
        aid = (
            _str_id(raw_aid)
            or _str_id(user_obj.get("user_id_str"))
            or _str_id(user_obj.get("user_id"))
            or _str_id(user_obj.get("id_str"))
            or _str_id(user_obj.get("id"))
        )
        if not aid:
            continue
        sec_uid = _str_opt(user_obj.get("sec_uid"), max_len=160) or _str_opt(info.get("sec_uid"), max_len=160)
        nickname = _str_opt(user_obj.get("nick_name") or user_obj.get("nickname"), max_len=120) or _str_opt(
            info.get("nick_name") or info.get("nickname"), max_len=120
        )
        rid = _str_id(info.get("room_id")) or _str_id(user_obj.get("room_id")) or _extract_own_room_id(user_obj)
        team_id = _int_opt(info.get("multi_pk_team_id")) or _int_opt(info.get("team_id"))
        if team_id is not None and team_id > 0:
            team_id_by_anchor[aid] = team_id
            is_team = True
        existing = anchor_by_id.get(aid)
        if existing is not None:
            if not existing.get("sec_anchor_id") and sec_uid:
                existing["sec_anchor_id"] = sec_uid
            if not existing.get("nickname") and nickname:
                existing["nickname"] = nickname
            if not existing.get("room_id") and rid:
                existing["room_id"] = rid
            if team_id is not None and team_id > 0:
                existing["team_id"] = team_id
        else:
            entry_a = {
                "anchor_id": aid,
                "sec_anchor_id": sec_uid,
                "nickname": nickname,
                "room_id": rid,
            }
            if team_id is not None and team_id > 0:
                entry_a["team_id"] = team_id
            anchor_by_id[aid] = entry_a
            anchors.append(entry_a)

    scores: list[dict[str, Any]] = []
    for item in battle_stats.get("battle_scores") if isinstance(battle_stats.get("battle_scores"), list) else []:
        if not isinstance(item, dict):
            continue
        aid = _str_id(item.get("user_id_str")) or _str_id(item.get("user_id"))
        val = _int_opt(item.get("score"))
        raw_str = str(val) if val is not None else None
        blur = _str_opt(item.get("score_blur_text"), max_len=64)
        rel_text = _str_opt(item.get("score_relative_text"), max_len=64)
        is_blurred = bool(rel_text) or (blur is not None and blur != raw_str)
        team_id = _int_opt(item.get("team_id")) or (team_id_by_anchor.get(aid) if aid else None)
        entry: dict[str, Any] = {
            "anchor_id": aid,
            "value": raw_str,
            "display": blur or rel_text or raw_str,
            "quality": "blurred" if is_blurred else ("observed" if raw_str is not None else "unknown"),
            "battle_rank": _int_opt(item.get("battle_rank")),
        }
        if team_id is not None and team_id > 0:
            entry["team_id"] = team_id
            is_team = True
            team_score = _int_opt(item.get("multi_pk_team_score"))
            if team_score is not None:
                entry["team_score"] = str(team_score)
        scores.append(entry)

    contributors: list[dict[str, Any]] = []
    for group in battle_stats.get("battle_armies") if isinstance(battle_stats.get("battle_armies"), list) else []:
        if not isinstance(group, dict):
            continue
        aid = _str_id(group.get("anchor_id_str")) or _str_id(group.get("anchor_id"))
        rank_list = group.get("rank_list") if isinstance(group.get("rank_list"), list) else []
        users_out: list[dict[str, Any]] = []
        for idx, u in enumerate(rank_list[:MAX_MAP_USERS]):
            if not isinstance(u, dict):
                continue
            inner_u = u.get("user") if isinstance(u.get("user"), dict) else u
            uid = (
                _str_id(u.get("user_id_str"))
                or _str_id(u.get("user_id"))
                or _str_id(inner_u.get("id_str"))
                or _str_id(inner_u.get("id"))
            )
            val = _int_opt(u.get("score"))
            sec_uid = _str_opt(inner_u.get("sec_uid"), max_len=160)
            is_anon = is_anonymous_uid(uid) and not sec_uid
            if uid == "111111":
                is_anon = True
                sec_uid = None
            users_out.append(
                {
                    "uid": uid,
                    "sec_uid": sec_uid,
                    "nickname": _str_opt(u.get("nickname") or inner_u.get("nickname"), max_len=120),
                    "position": idx + 1,
                    "value": str(val) if val is not None else None,
                    "is_anonymous": is_anon,
                }
            )
        contributors.append(
            {
                "anchor_id": aid,
                "scope": "guest_top3",
                "total_uv": _int_opt(group.get("user_count")),
                "users": users_out,
            }
        )

    finished_flag = _int_opt(settings.get("finished"))
    received_ms = int(received_at * 1000)
    return {
        "kind": "http_snapshot",
        "milestone": None,
        "ranklist_scope": "guest_top3",
        "battle_id": resolved_battle_id,
        "channel_id": resolved_channel_id,
        "source_room_id": _str_id(room_id),
        "source_time_ms": received_ms,
        "start_time_ms": _int_opt(settings.get("start_time_ms")),
        "duration_seconds": _int_opt(settings.get("duration")),
        "status_raw": 2 if finished_flag == 1 else 1,
        "play_mode": play_mode,
        "team_mode": team_mode,
        "mode_label": mode_label,
        "is_team_mode": is_team,
        "anchor_count": len(anchors) or len(scores) or len(contributors) or None,
        "anchors": anchors,
        "scores": scores,
        "contributors": contributors,
        "contributors_provided": bool(contributors),
        "field_basis": "pk-http/1",
    }


def decode_ranklist_armies_json(
    raw_body: bytes,
    *,
    room_id: str,
    battle_id: str | None,
    channel_id: str | None,
    target_anchor_id: str | None,
    received_at: float,
) -> dict[str, Any] | None:
    """精简解析登录态 /webcast/linkmic/battle/ranklist_armies/（严禁整包塞入业务日志）。"""
    try:
        raw = json.loads(raw_body)
    except (ValueError, UnicodeError):
        return None
    if not isinstance(raw, dict) or raw.get("status_code") != 0:
        return None
    data = raw.get("data")
    if not isinstance(data, dict):
        return None
    resolved_battle_id = _str_id(battle_id)
    resolved_channel_id = _str_id(channel_id)
    resolved_target = _str_id(target_anchor_id)
    mode_label, is_team, play_mode, team_mode = _extract_mode_from_config(data.get("battle_config_setting"))

    contributors: list[dict[str, Any]] = []
    seen_target = False
    raw_users = data.get("users") if isinstance(data.get("users"), list) else []
    target_users = [
        compact for idx, entry in enumerate(raw_users[:MAX_RANKLIST_USERS]) if (compact := _compact_ranklist_user(entry, idx + 1)) is not None
    ]
    total_uv = _int_opt(data.get("contributer_total_uv"))
    relative_score = _str_opt(data.get("anchor_relative_score"), max_len=120)
    if resolved_target or target_users:
        seen_target = bool(resolved_target)
        contributors.append(
            {
                "anchor_id": resolved_target,
                "scope": "full_top100",
                "total_uv": total_uv,
                "relative_score": relative_score,
                "users": target_users,
            }
        )

    anchor_map = data.get("anchor_users_map") if isinstance(data.get("anchor_users_map"), dict) else {}
    for raw_aid, box in anchor_map.items():
        aid = _str_id(raw_aid)
        if not aid or (seen_target and aid == resolved_target) or not isinstance(box, dict):
            continue
        m_users = box.get("users") if isinstance(box.get("users"), list) else []
        compact_list = [
            compact for idx, entry in enumerate(m_users[:MAX_MAP_USERS]) if (compact := _compact_ranklist_user(entry, idx + 1)) is not None
        ]
        contributors.append(
            {
                "anchor_id": aid,
                "scope": "anchor_map",
                "total_uv": None,
                "users": compact_list,
            }
        )

    return {
        "kind": "ranklist_snapshot",
        "milestone": None,
        "ranklist_scope": "full_top100",
        "battle_id": resolved_battle_id,
        "channel_id": resolved_channel_id,
        "target_anchor_id": resolved_target,
        "source_room_id": _str_id(room_id),
        "source_time_ms": int(received_at * 1000),
        "anchor_rank": _int_opt(data.get("anchor_rank")),
        "anchor_relative_score": relative_score,
        "contributer_total_uv": total_uv,
        "pk_value_unit_type": _str_opt(data.get("pk_value_unit_type"), max_len=32),
        "play_mode": play_mode,
        "team_mode": team_mode,
        "mode_label": mode_label,
        "is_team_mode": is_team,
        "anchor_count": len(contributors) or None,
        "scores": [],
        "contributors": contributors,
        "contributors_provided": bool(contributors),
        "field_basis": "pk-http/1",
    }


def pk_dedupe_signature(pk: dict[str, Any]) -> tuple[Any, ...] | None:
    """对高频无变化 scores 与 contributors 帧生成排序无关的去重指纹；里程碑与 HTTP 快照返回 None（永不跳过）。"""
    kind = pk.get("kind")
    if kind == "scores":
        scores = [s for s in (pk.get("scores") or []) if isinstance(s, dict)]
        scores.sort(key=lambda s: (str(s.get("anchor_id") or ""), int(s.get("team_id") or 0)))
        return (
            "scores",
            tuple(
                (
                    s.get("anchor_id"),
                    s.get("value"),
                    s.get("display"),
                    s.get("battle_rank"),
                    s.get("team_id"),
                    s.get("team_score"),
                )
                for s in scores
            ),
        )
    if kind == "contributors":
        groups = [g for g in (pk.get("contributors") or []) if isinstance(g, dict)]
        groups.sort(key=lambda g: str(g.get("anchor_id") or ""))
        return (
            "contributors",
            tuple(
                (
                    g.get("anchor_id"),
                    tuple(
                        (u.get("uid"), u.get("nickname"), u.get("value"), u.get("position"))
                        for u in (g.get("users") or [])
                        if isinstance(u, dict)
                    ),
                )
                for g in groups
            ),
        )
    return None
