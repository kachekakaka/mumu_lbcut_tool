"""切片和房间共用的只读播放证据。磁盘文件和原始事件只核对，不重新解码。"""
import json
import math
from pathlib import Path

from . import recording_archive, recording_review


def finite_time(value):
    """未知时间投影为空；不能让单条异常风险拖垮整个响应。"""
    return value if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def interrupted_playback(row, terminal, measured, *, verify_disk=True):
    """只展示已封口的同一份文件的双轨证据。查询不启动媒体工具；列表视图可按 verify_disk=False 跳过逐片 stat。"""
    media = measured if measured is not None else terminal
    if row['measurement_conflict']:
        return 'conflict', None
    if media.get('validation_error') or str(terminal.get('reason', '')).startswith('validation_'):
        return 'failed', None
    identity = media.get('decoded_file')
    duration = finite_time(media.get('duration_sec'))
    if not (isinstance(identity, list) and len(identity) == 4 and all(type(i) is int for i in identity)
            and duration and duration > 0 and row['recording_root']):
        return 'pending', None
    if row['archive_state'] in recording_review.SAVED_STATES:
        file = row['archive_path']
    else:
        file = row['file_path'] if row['archive_state'] == 'archived' else row['terminal_path']
    if not file:
        return 'missing', None
    path = Path(file)
    root = Path(row['recording_root'])
    if not path.is_relative_to(root) or not root.is_absolute():
        return 'changed', None
    if verify_disk:
        try:
            if recording_archive.identity(path) != identity:
                return 'changed', None
        except FileNotFoundError:
            return 'missing', None
        except (OSError, ValueError, RuntimeError):
            return 'changed', None
    return 'verified', duration


SAVED = """s.session_index IS NOT NULL AND
    ((s.archive_state IN ('published','archived') AND s.status IN ('finished','aborted'))
     OR s.archive_state IN ('review_published','review_saved'))"""


def _simulator_volume_spans(manifest, duration_sec):
    """按模拟器合卷 source_manifest 中的实测 media_offset 与源段起止构造空档映射，绝不平推重连／复播空档。"""
    if not manifest or not duration_sec or duration_sec <= 0:
        return []
    spans = []
    for entry in manifest:
        st = finite_time(entry.get("started_at"))
        off = finite_time(entry.get("media_offset"))
        seg_dur = finite_time(entry.get("playable_duration_sec")) or finite_time(entry.get("written_duration_sec")) or finite_time(entry.get("duration_sec"))
        if st is None or st <= 0 or off is None or off < 0 or seg_dur is None or seg_dur <= 0:
            return []
        remaining = duration_sec - off
        if remaining <= 0:
            break
        use_dur = min(seg_dur, remaining)
        if use_dur <= 0:
            continue
        spans.append([st, st + use_dur, off])
    return spans


def room_segments(db, target_id, room_id, anchor_uid):
    """T169：从 simulator_volumes 只读投影本场已发布正式成片与待核对占位卷（含多段空档 spans）。"""
    rows = list(db.execute(
        """SELECT v.*, b.directory
           FROM simulator_volumes v
           LEFT JOIN session_room_bindings b
             ON b.recording_root=v.recording_root AND b.anchor_uid=v.anchor_uid AND b.room_id=v.room_id
           WHERE v.target_id=? AND v.room_id=? AND v.state IN ('published','review_saved')
             AND (? IS NULL OR v.anchor_uid=?)
           ORDER BY v.volume_index ASC, v.rowid ASC""",
        (target_id, room_id, anchor_uid, anchor_uid),
    ))
    segments = []
    for row in rows:
        vol_idx = int(row["volume_index"])
        review = row["kind"] == "review" or row["state"] == "review_saved"
        kind = "review" if review else ("aborted" if row["kind"] == "aborted" else "normal")
        path = Path(row["file_path"]) if row["file_path"] else None
        root = Path(row["recording_root"]) if row["recording_root"] else None
        directory = Path(row["directory"]) if row["directory"] else None
        reason = None
        if not path or not root or not directory or not root.is_absolute() or not directory.is_relative_to(root):
            reason = "录像目录未核实"
        elif not path.is_file():
            reason = "文件缺失"
        else:
            expected = (recording_review.destination(directory, vol_idx) if review else
                        directory / (f"{vol_idx:03d}-中断.mp4" if kind == "aborted" else f"{vol_idx:03d}.mp4"))
            try:
                expected_ident = json.loads(row["file_identity"] or "null")
                if path != expected or not recording_archive.stable(path) or recording_archive.identity(path) != expected_ident:
                    reason = "文件已变化"
            except (OSError, ValueError, TypeError):
                reason = "文件或归档证据异常"
        manifest = json.loads(row["source_manifest"] or "[]")
        duration = finite_time(row["duration_sec"])
        spans = []
        if review:
            detail = (manifest[0].get("reason") if manifest else None) or "原片待核对"
            reason = f"{detail}，{reason}" if (reason and detail != reason) else (reason or detail)
        elif reason is None:
            if not duration or duration <= 0:
                reason = "可播时长无效"
            else:
                spans = _simulator_volume_spans(manifest, duration)
                if not spans:
                    reason = "缺少可核对的媒体起点或时长"
        started_at = spans[0][0] if spans else None
        ended_at = spans[-1][1] if spans else None
        notes = []
        if not review:
            if row["has_audio"]:
                notes.append("双轨")
            elif row["has_audio"] is not None:
                notes.append("缺音轨")
            if row["contains_interrupted"] and kind == "normal":
                notes.append("含中断续接")
            if row["degraded_from_merge"]:
                notes.append("合卷降级直发")
            for part in manifest:
                for note in filter(None, [part.get("audio_action"), *(part.get("warnings") or ())]):
                    if note not in notes:
                        notes.append(note)
        segments.append(dict(
            media_source="simulator",
            volume_index=vol_idx,
            session_index=vol_idx,
            segment_kind=kind,
            notes=notes,
            file_name=path.name if path else row["file_name"],
            started_at=started_at,
            ended_at=ended_at,
            duration_sec=duration if not review and reason is None else None,
            spans=spans,
            source_count=int(row["source_count"] or 0),
            contains_interrupted=bool(row["contains_interrupted"]),
            degraded_from_merge=bool(row["degraded_from_merge"]),
            position_unavailable_reason=reason,
        ))
    return segments


def _origin_volume_spans(parts, duration_sec):
    """按原始流源段起止时间构造卷内分段映射 (wall_start, wall_end, media_offset)，保留重连空档不平推。"""
    valid = []
    for p in parts:
        st = finite_time(p["started_at"])
        en = finite_time(p["ended_at"])
        if st is None or st <= 0:
            continue
        valid.append((st, en))
    if not valid or not duration_sec or duration_sec <= 0:
        return []
    if len(valid) == 1:
        st = valid[0][0]
        return [(st, st + duration_sec, 0.0)]
    spans = []
    offset = 0.0
    for idx, (st, en) in enumerate(valid):
        remaining = duration_sec - offset
        if remaining <= 0:
            break
        if en is not None and en > st:
            seg_dur = min(en - st, remaining)
        elif idx == len(valid) - 1:
            seg_dur = remaining
        else:
            # 非末段缺少有效结束时间无法可靠累计后续偏移，保守返回不可定位，避免误标时刻。
            return []
        if seg_dur <= 0:
            continue
        spans.append((st, st + seg_dur, offset))
        offset += seg_dur
    return spans


def room_origin_volumes(db, target_id, room_id, anchor_uid):
    """只读投影本场已发布原始流分卷的可定位时间区间（不启动媒体工具，按源段分段防重连偏移）。"""
    rows = list(db.execute(
        """SELECT target_id, session_key, volume_index, recording_root, anchor_uid, room_id,
                  file_name, file_path, file_identity, duration_sec, has_audio, actual_label
           FROM origin_stream_volumes
           WHERE target_id=? AND room_id=? AND state='published'
             AND (? IS NULL OR anchor_uid=?)
           ORDER BY volume_index, rowid""",
        (target_id, room_id, anchor_uid, anchor_uid),
    ))
    if not rows:
        return []
    session_keys = sorted({r["session_key"] for r in rows})
    placeholders = ",".join("?" for _ in session_keys)
    part_rows = list(db.execute(
        f"""SELECT session_key, volume_index, run_seq, part_seq, started_at, ended_at
            FROM origin_stream_segments
            WHERE target_id=? AND session_key IN ({placeholders}) AND volume_index IS NOT NULL
            ORDER BY volume_index, run_seq, part_seq""",
        (target_id, *session_keys),
    ))
    parts_by_vol = {}
    for p in part_rows:
        parts_by_vol.setdefault((p["session_key"], int(p["volume_index"])), []).append(p)

    volumes = []
    for row in rows:
        vol_idx = int(row["volume_index"])
        label_name = f"原始流-{vol_idx:03d}.mp4"
        duration = finite_time(row["duration_sec"])
        reason = None
        path = Path(row["file_path"]) if row["file_path"] else None
        root = Path(row["recording_root"]) if row["recording_root"] else None
        if not path or not root or not root.is_absolute() or not path.is_relative_to(root):
            reason = "录像目录未核实"
        elif not path.is_file():
            reason = "文件缺失"
        else:
            try:
                expected_ident = json.loads(row["file_identity"] or "null")
                if not recording_archive.stable(path) or recording_archive.identity(path) != expected_ident:
                    reason = "文件已变化"
            except (OSError, ValueError, TypeError):
                reason = "文件或归档证据异常"
        spans = []
        if reason is None:
            if not duration or duration <= 0:
                reason = "可播时长无效"
            else:
                spans = _origin_volume_spans(parts_by_vol.get((row["session_key"], vol_idx), ()), duration)
                if not spans:
                    reason = "缺少源段起点"
        started_at = spans[0][0] if spans else None
        ended_at = spans[-1][1] if spans else None
        notes = [n for n in (row["actual_label"], "双轨" if row["has_audio"] else "无音轨") if n]
        volumes.append(dict(
            media_source="origin_stream",
            volume_index=vol_idx,
            session_index=vol_idx,
            segment_kind="origin_stream",
            file_name=label_name,
            notes=notes,
            started_at=started_at,
            ended_at=ended_at,
            duration_sec=duration,
            spans=spans,
            position_unavailable_reason=reason,
        ))
    return volumes
