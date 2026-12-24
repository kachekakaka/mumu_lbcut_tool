"""榜单历史去空字段与关键帧／增量补丁编解码（T137 / ADR 0038）。"""

from __future__ import annotations

from typing import Any

from .parser import _clean_id, is_anonymous_or_mystery

KEYFRAME_INTERVAL = 25

# 默认值为 False、省略时按 False 还原的布尔字段（注意：thousand 榜的 online=False 具有明确离线语义，不可省略）。
_FALSE_DEFAULT_BOOL_KEYS = frozenset({"hidden", "rank_hidden", "is_anonymous"})

# 仅在为真时出现的可选布尔标记。
_TRUE_ONLY_FLAG_KEYS = frozenset({"id_placeholder", "placeholder_privacy"})

# 触发游客档案观察的身份、昵称、隐私与等级字段集合（用于 visitor_archive 增量跳过未变行）。
VISITOR_OBSERVE_FIELDS = frozenset(
    {
        "uid",
        "sec_uid",
        "webcast_uid",
        "nickname",
        "display_name",
        "hidden",
        "rank_hidden",
        "is_anonymous",
        "mystery_man",
        "id_placeholder",
        "placeholder_privacy",
        "desensitized_nickname",
        "pay_grade_level",
        "fans_club_level",
    }
)


def _entry_identity_key(entry: dict[str, Any]) -> tuple[str, str] | None:
    uid = _clean_id(entry.get("uid"))
    if uid:
        return ("uid", uid)
    sec = _clean_id(entry.get("sec_uid"))
    if sec:
        return ("sec", sec)
    wuid = _clean_id(entry.get("webcast_uid"))
    if wuid:
        return ("wuid", wuid)
    nick = entry.get("nickname")
    if isinstance(nick, str) and nick.strip():
        return ("nick", nick.strip())
    return None


def compact_rank_entry(entry: dict[str, Any]) -> dict[str, Any]:
    """剔除 None、空串与默认 False 隐私键，输出紧凑条目字典（保留 online=False 与有效数值）。"""
    out: dict[str, Any] = {}
    for key, val in entry.items():
        if val is None or val == "":
            continue
        if key in _FALSE_DEFAULT_BOOL_KEYS and val is False:
            continue
        if key in _TRUE_ONLY_FLAG_KEYS and not val:
            continue
        out[key] = val
    return out


def hydrate_rank_entry(raw: dict[str, Any], *, source: str) -> dict[str, Any]:
    """将紧凑或完整榜单条目还原为带齐默认键的标准字典，确保读层与前端契约无损一致。"""
    hidden = bool(raw.get("hidden", False))
    is_anon = bool(raw.get("is_anonymous", False))
    if isinstance(raw.get("rank_hidden"), bool):
        rank_hid = raw["rank_hidden"]
    else:
        rank_hid = bool(hidden and not is_anonymous_or_mystery(raw))
    out: dict[str, Any] = {
        "rank": raw.get("rank"),
        "uid": raw.get("uid"),
        "sec_uid": raw.get("sec_uid"),
        "webcast_uid": raw.get("webcast_uid"),
        "nickname": raw.get("nickname"),
        "hidden": hidden,
        "rank_hidden": rank_hid,
        "is_anonymous": is_anon,
        "mystery_man": raw.get("mystery_man"),
        "score": raw.get("score"),
        "exactly_score": raw.get("exactly_score"),
        "score_description": raw.get("score_description"),
        "gap_description": raw.get("gap_description"),
    }
    if source == "thousand":
        out["online"] = raw.get("online")
    for key, val in raw.items():
        if key not in out:
            out[key] = val
    return out


def is_delta_record(record: Any) -> bool:
    return isinstance(record, dict) and record.get("kind") == "delta" and isinstance(record.get("ops"), list)


def encode_thousand_snapshot(meta_fields: dict[str, Any], entries: list[dict[str, Any]]) -> dict[str, Any]:
    """千钻榜历史行：单场仅数十 KiB，保持完整快照仅剔除默认空字段。"""
    return {
        **meta_fields,
        "entries": [compact_rank_entry(e) for e in entries if isinstance(e, dict)],
    }


def encode_rank_keyframe(meta_fields: dict[str, Any], entries: list[dict[str, Any]]) -> dict[str, Any]:
    """30／34 榜关键帧：周期全量基准，剔除默认空字段。"""
    return {
        "v": 2,
        "kind": "keyframe",
        **meta_fields,
        "entries": [compact_rank_entry(e) for e in entries if isinstance(e, dict)],
    }


def encode_rank_delta(
    meta_fields: dict[str, Any],
    prev_entries: list[dict[str, Any]],
    curr_entries: list[dict[str, Any]],
) -> dict[str, Any]:
    """30／34 榜增量补丁：相对紧邻上一版编码，无损保留非连续平台原 rank 与属性变化。"""
    prev_compact = [compact_rank_entry(e) for e in prev_entries if isinstance(e, dict)]
    prev_index: dict[tuple[str, str], list[int]] = {}
    for idx, row in enumerate(prev_compact):
        key = _entry_identity_key(row)
        if key is not None:
            prev_index.setdefault(key, []).append(idx)

    ops: list[Any] = []
    for pos, raw in enumerate(curr_entries, start=1):
        if not isinstance(raw, dict):
            continue
        curr = compact_rank_entry(raw)
        key = _entry_identity_key(curr)
        matched_idx: int | None = None
        if key is not None:
            bucket = prev_index.get(key)
            if bucket:
                matched_idx = bucket.pop(0)
        if matched_idx is None:
            ops.append(curr)
            continue

        prev = prev_compact[matched_idx]
        patch: dict[str, Any] = {}
        for field in curr.keys() | prev.keys():
            if field == "rank":
                continue
            cval = curr.get(field)
            pval = prev.get(field)
            if cval != pval:
                patch[field] = cval

        default_rank = str(pos)
        curr_rank = curr.get("rank")
        if not patch and curr_rank == default_rank:
            ops.append(matched_idx)
        else:
            if curr_rank != default_rank:
                patch["rank"] = curr_rank
            ops.append([matched_idx, patch])

    return {
        "v": 2,
        "kind": "delta",
        **meta_fields,
        "ops": ops,
    }


def decode_rank_ops(
    ops: list[Any],
    prev_compact: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """按紧邻上一版紧凑条目还原当前版紧凑条目列表。"""
    result: list[dict[str, Any]] = []
    prev_len = len(prev_compact)
    for pos, op in enumerate(ops, start=1):
        if type(op) is int:
            if not (0 <= op < prev_len):
                raise ValueError(f"榜单增量索引越界：{op}")
            row = dict(prev_compact[op])
            row["rank"] = str(pos)
            result.append(row)
        elif isinstance(op, list) and len(op) == 2 and type(op[0]) is int and isinstance(op[1], dict):
            idx, patch = op
            if not (0 <= idx < prev_len):
                raise ValueError(f"榜单增量索引越界：{idx}")
            row = dict(prev_compact[idx])
            row["rank"] = str(pos)
            for k, v in patch.items():
                if v is None:
                    row.pop(k, None)
                else:
                    row[k] = v
            result.append(row)
        elif isinstance(op, dict):
            result.append(compact_rank_entry(op))
        else:
            raise ValueError("榜单增量操作项无效")
    return result


def decode_rank_record(
    record: dict[str, Any],
    prev_compact: list[dict[str, Any]] | None,
    *,
    source: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """解码单条榜单历史记录，返回 (紧凑条目列表, 补齐默认键的标准条目列表)。"""
    if is_delta_record(record):
        if prev_compact is None:
            raise ValueError("榜单增量记录缺少前置关键帧")
        compact_rows = decode_rank_ops(record["ops"], prev_compact)
    else:
        raw_entries = record.get("entries")
        if not isinstance(raw_entries, list):
            raise ValueError("榜单历史行缺少 entries 列表")
        compact_rows = [compact_rank_entry(e) for e in raw_entries if isinstance(e, dict)]
    hydrated = [hydrate_rank_entry(e, source=source) for e in compact_rows]
    return compact_rows, hydrated


def op_touches_visitor_fields(op: Any) -> bool:
    """判断单条增量 op 是否属于需触发游客观察的新增行或身份／等级／隐私补丁项。"""
    if isinstance(op, dict):
        return True
    return (
        isinstance(op, list)
        and len(op) == 2
        and isinstance(op[1], dict)
        and bool(VISITOR_OBSERVE_FIELDS.intersection(op[1].keys()))
    )


def delta_needs_prev_for_visitors(ops: list[Any]) -> bool:
    """判断一条增量记录中是否存在触及游客身份／等级／隐私字段的补丁项。"""
    return any(isinstance(op, list) and op_touches_visitor_fields(op) for op in ops)
