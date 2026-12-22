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
    ((s.archive_state='archived' AND s.status IN ('finished','aborted'))
     OR s.archive_state IN ('review_published','review_saved'))"""


def _position(db, row, path, kind):
    if not path or not path.is_file():
        return "文件缺失"
    root = Path(row["recording_root"] or "")
    directory = Path(row["directory"] or "")
    if not directory.is_relative_to(root) or not root.is_absolute():
        return "录像目录未核实"
    number = row["session_index"]
    expected = (recording_review.destination(directory, number) if kind == "review" else
                directory / (f"{number:03d}-中断.mp4" if kind == "aborted" else f"{number:03d}.mp4"))
    if (path != expected or not recording_archive.stable(path)
            or recording_archive.identity(path) != json.loads(row["archive_identity"] or "null")):
        return "文件已变化"
    if not row["worker_run_id"] or not row["raw_path"] or row["raw_path"] != row["terminal_path"]:
        return "缺少原片归属证据"
    from . import segment_checks
    current = segment_checks.get(db, (row["job_id"], row["segment_index"]))
    if current and current["phase"]:
        problem = segment_checks.proof_error(db, current, archived=kind != "review")
        if problem:
            return problem
        if kind == "review":
            return row["reason"] or "原片待核对"
        origin, duration = finite_time(row["playback_origin"]), finite_time(row["duration_sec"])
        video = (json.loads(current["decoded"] or "{}").get("bounds") or {}).get("video")
        if video and duration:
            # 消息以首个视频帧为起点，不能把音频单独延长的部分算成可回看的画面。
            duration = min(duration,video[1]-video[0])
        if not origin or origin <= 0 or not duration or duration <= 0 or not math.isfinite(origin + duration):
            return "缺少可核对的媒体起点或时长"
        return None, origin, duration
    if segment_checks.risk(row):
        return "画面身份未确认"
    events = [json.loads(r[0]) for r in db.execute("""SELECT payload FROM events WHERE job_id=?
        AND kind IN ('segment_started','segment_finished','segment_aborted','segment_measured','segment_tail_candidate')
        AND json_extract(payload,'$.segment_index')=? AND json_extract(payload,'$.run_id')=?
        AND json_extract(payload,'$.file_path')=? ORDER BY rowid""",
        (row["job_id"], row["segment_index"], row["worker_run_id"], row["terminal_path"]))]
    starts = [e for e in events if e["event"] == "segment_started"]
    ends = [e for e in events if e["event"] in ("segment_" + row["status"], "segment_tail_candidate")]
    if len(starts) != 1 or len(ends) != 1:
        return "缺少唯一封口证据"
    start, end = starts[0], ends[0]
    generation = start.get("generation_id")
    if (end.get("generation_id") != generation or type(generation) is not int or generation < 1
            or any(e.get("job_id", row["job_id"]) != row["job_id"] for e in (start, end))):
        return "采集轮次不符"
    if any(e.get("room_identity_status") != "verified" for e in (start, end)):
        return "画面身份未确认"
    origin = finite_time(row["playback_origin"])
    if not origin or origin <= 0:
        return "媒体起点缺失"
    measurements = [e for e in events if e["event"] == "segment_measured"
                    and e.get("generation_id") == generation and e.get("job_id", row["job_id"]) == row["job_id"]]
    if any(e.get("validation_error") for e in [end, *measurements]) or str(end.get("reason", "")).startswith("validation_"):
        return "解码失败"
    proofs = [e for e in [end, *measurements] if e.get("decoded_file")]
    if not proofs:
        return "缺少双轨解码证据"
    duration = finite_time(proofs[0].get("duration_sec"))
    if not duration or duration <= 0 or not math.isfinite(origin + duration):
        return "可播时长无效"
    if any(e["decoded_file"] != proofs[0]["decoded_file"] or
           abs((finite_time(e.get("duration_sec")) or 0) - duration) > .001 for e in proofs):
        return "时长冲突"
    if row["status"] == "finished" and abs((finite_time(row["duration_sec"]) or 0) - duration) > .001:
        return "时长冲突"
    state, _ = interrupted_playback(dict(row, measurement_conflict=False), end, proofs[-1])
    if state != "verified":
        return {"changed": "文件已变化", "failed": "解码失败", "missing": "文件缺失"}.get(state, "缺少双轨解码证据")
    return None, origin, duration


def room_segments(db, target_id, room_id, anchor_uid):
    rows = db.execute(f"""SELECT s.*,j.worker_run_id,j.recording_root,p.started_at playback_origin,
        b.directory,a.anchor_uid,a.room_id admitted_room,c.decoded FROM jobs j JOIN segments s ON s.job_id=j.id
        LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
        LEFT JOIN recording_admissions a ON a.job_id=j.id
        LEFT JOIN segment_playback p ON p.job_id=s.job_id AND p.segment_index=s.segment_index
        LEFT JOIN session_room_bindings b ON b.recording_root=j.recording_root AND b.anchor_uid=a.anchor_uid
             AND b.room_id=j.room_id
        WHERE j.target_id=? AND j.room_id=? AND (a.anchor_uid IS NULL OR a.anchor_uid=?) AND {SAVED}
        ORDER BY s.session_index,j.rowid,s.segment_index""", (target_id, room_id, anchor_uid))
    segments = []
    for row in rows:
        review = row["archive_state"] in recording_review.SAVED_STATES
        kind = "review" if review else "aborted" if row["status"] == "aborted" else "normal"
        file = row["archive_path"] if review else row["file_path"]
        path = Path(file) if file else None
        try:
            proof = _position(db, row, path, kind)
            if row["admitted_room"] and row["admitted_room"] != room_id:
                proof = "画面身份未确认"
        except (OSError, ValueError, TypeError, KeyError, RuntimeError, OverflowError, AttributeError):
            proof = "文件或归档证据异常"
        reason, start, duration = (proof, None, None) if isinstance(proof, str) else proof
        if review and row["reason"] and reason and row["reason"] != reason:
            reason = row["reason"] + "，" + reason
        info = json.loads(row["decoded"] or "{}")
        notes = list(filter(None,[info.get("audio_action"),*info.get("warnings",[])]))
        if not reason and info.get("has_audio") and not notes:
            notes.append("双轨")
        if not reason and any(r.get("flag")=="identity_unconfirmed" for r in json.loads(row["risk_json"] or "[]")):
            notes.append("身份已复核")
        if row["reason"] and "末尾可能漏录" in row["reason"]:
            notes.append("末尾可能漏录")
        segments.append(dict(session_index=row["session_index"], segment_kind=kind,notes=notes,
            file_name=path.name if path else f"{row['session_index']:03d}.mp4",
            started_at=start, ended_at=start + duration if start is not None else None,
            duration_sec=duration, position_unavailable_reason=reason))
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
