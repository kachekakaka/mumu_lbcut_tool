"""百度选卷只查台账和文件身份。失败卷连同其全部源段一起留在本地。"""
import json
from pathlib import Path

from .baidu_evidence import checked, identity, positive, require, source_id, waiting


FIELDS = ("run_seq", "part_seq", "protocol", "raw_path", "file_identity")
LOCAL = {"media_invalid": "媒体不合格", "timeout_killed": "处理超时，已退出",
         "probe_retry_exhausted": "探测重试耗尽", "io_retry_exhausted": "读写重试耗尽",
         "missing_entry_on_crash": "中断时无视频入口", "truncated_on_crash": "中断时未完整封口"}


def _detail_head(detail):
    return (detail or "").split(":", 1)[0].strip()


def _probe_exhausted_cause(detail):
    parts = [part.strip() for part in (detail or "").split(":", 2)]
    if len(parts) >= 2 and parts[0] == "probe_retry_exhausted":
        return parts[1]
    return ""


def _published(volume):
    result = json.loads(volume["verification"] or "{}")
    saved = json.loads(volume["file_identity"] or "null")
    counts = result.get("kept_counts", {})
    parts = result.get("parts", [])
    tracks = {"video", "audio"} if volume["has_audio"] else {"video"}
    require(saved and saved == json.loads(volume["candidate_identity"] or "null")
            and saved[2] == volume["size_bytes"] > 0 and positive(volume["published_at"])
            and positive(volume["duration_sec"]) and result.get("duration_sec") == volume["duration_sec"]
            and type(result.get("has_audio")) is bool and result["has_audio"] == volume["has_audio"]
            and set(counts) == tracks and len(parts) == volume["source_count"]
            and all(set(p.get("kept_counts", {})) == tracks
                    and all(type(n) is int and n > 0 for n in p["kept_counts"].values()) for p in parts)
            and all(sum(p["kept_counts"][k] for p in parts) == counts[k] for k in tracks)
            and volume["sources_cleaned"] and not volume["error_code"], "原始流发布或清源凭据不完整")


def selection(db, row, session, key):
    from src.origin_stream.space import IO_DELAYS
    stream = db.execute("""SELECT target_id,session_key,room_id,anchor_uid,recording_root,directory,epoch,
        stage_id,writer_epoch,state,hls_missing_segments,disk_stopped,permanent_error_code
        FROM origin_stream_sessions WHERE target_id=? AND session_key=?""", key).fetchone()
    if stream:
        require(all(stream[k] == session[k] for k in ("room_id", "anchor_uid", "recording_root"))
                and (not stream["directory"] or stream["directory"] == session["recording_directory"]),
                "原始流与正式场次绑定不符")
        if stream["writer_epoch"] is not None or stream["state"] in ("recording", "queued"):
            waiting("等待原始流写者退出")
    if db.execute("""SELECT 1 FROM origin_stream_volumes WHERE target_id=? AND session_key=?
                  AND state='preparing' LIMIT 1""", key).fetchone():
        waiting("等待原始流合卷退出")
    if not json.loads(row["binding"]).get("include_origin_stream", True) or not (stream or row["origin_stream"]):
        return None
    require(stream and row["origin_stream"], "缺少本场原始流登记")
    volumes = [dict(v) for v in db.execute("""SELECT volume_index,room_id,anchor_uid,recording_root,epoch,file_name,
        file_path,candidate_identity,file_identity,size_bytes,duration_sec,has_audio,source_manifest,source_count,
        state,sources_cleaned,io_attempts,retry_at,error_code,
        CASE WHEN error_code='io_retry_exhausted' THEN error_detail END error_detail,published_at,verification
        FROM origin_stream_volumes WHERE target_id=? AND session_key=?
        ORDER BY volume_index""", key)]
    parts = [dict(p) for p in db.execute("""SELECT * FROM origin_stream_segments WHERE target_id=? AND session_key=?
        ORDER BY run_seq,part_seq""", key)]
    pending = [v["retry_at"] for v in volumes if v["state"] in ("deferred_space", "retry_io")
               or v["state"] == "published" and not v["sources_cleaned"]
               and v["error_code"] in (None, "sources_cleanup_retry")]
    pending.extend(p["probe_retry_at"] for p in parts if p["state"] in ("recording", "ready", "finalizing"))
    if pending or stream["state"] == "finalizing":
        waiting("等待原始流完成收尾", min((t for t in pending if t), default=None))
    require(stream["state"] == "finished", "原始流尚无可信终态")
    warnings, causes, assigned = [], set(), {}
    missed = 0
    cur_vol: int | None = None
    closed_vols: set[int] = set()
    for p in parts:
        label = f"原始流源段 {p['run_seq']}/{p['part_seq']}"
        require(0 < p["epoch"] <= stream["epoch"] and p["protocol"] in ("flv", "hls")
                and positive(p["started_at"]) and positive(p["ended_at"]) and p["started_at"] <= p["ended_at"]
                and p["probe_retry_at"] is None, "原始流源段时间或代次不符")
        if p["hls_seq_gap"]:
            require(p["protocol"] == "hls" and p["hls_seq_gap"] > 0, "HLS 漏片计数冲突")
            missed += p["hls_seq_gap"]
        if p["forced_cut_no_entry"]:
            require(p["has_media"] and p["protocol"] == "flv", "强切标记不符")
            warnings.append(label + " 曾强切，未等到新入口")
            causes.add("forced_cut_no_entry")
        n = p["volume_index"]
        if p["state"] == "skipped_empty":
            require(not p["has_media"] and n is None, "空段归属不符")
            continue
        saved = json.loads(p["file_identity"] or "null")
        require(p["has_media"] and saved and saved[:2] == json.loads(p["file_owner"] or "null")
                and saved[2] == p["size_bytes"] > 0, "原始流源段无法确认身份")
        if n is not None:
            if cur_vol is not None and cur_vol != n:
                closed_vols.add(cur_vol)
            require(0 < n <= len(volumes) and n not in closed_vols and not p["error_detail"], "原始流跨坏段或卷号异常")
            cur_vol = n
            assigned.setdefault(n, []).append(p)
            continue
        detail = p["error_detail"] or ""
        code = _detail_head(detail)
        probe_cause = _probe_exhausted_cause(detail)
        require(p["state"] in ("failed", "manual_cleaned") and (code in ("media_invalid", "timeout_killed",
                "missing_entry_on_crash", "truncated_on_crash") or (probe_cause in ("io_error", "timeout_killed")
                and p["probe_attempts"] == len(IO_DELAYS))),
                "原始流未分卷段失败原因或重试凭据异常")
        causes.add("crash_truncated_segment" if code == "truncated_on_crash" else code)
        cleaned_note = "，失败源段已人工清理" if p["state"] == "manual_cleaned" else ""
        warnings.append(f"{label} 未备份，{LOCAL[code]}{cleaned_note}（{detail}）")
        if cur_vol is not None:
            closed_vols.add(cur_vol)
            cur_vol = None
    for n, v in enumerate(volumes, 1):
        group = assigned.get(n, [])
        name = f"{n:03d}.mp4"
        expected_part_state = "manual_cleaned" if (v["state"] == "failed" and v["sources_cleaned"]) else v["state"]
        require(stream["directory"] and v["volume_index"] == n and v["file_name"] == name
                and v["file_path"] == str(Path(stream["directory"]) / "原始流" / name)
                and all(v[k] == stream[k] for k in ("room_id", "anchor_uid", "recording_root"))
                and 0 < len(group) == v["source_count"] <= 64 and v["retry_at"] is None
                and all(p["state"] == expected_part_state and p["epoch"] <= v["epoch"] <= stream["epoch"] for p in group)
                and json.loads(v["source_manifest"]) == [{k: p[k] for k in FIELDS} for p in group],
                "原始流分卷归属、编号或源段覆盖不符")
        if v["state"] == "published":
            _published(v)
            continue
        code = v["error_code"]
        require(v["state"] == "failed" and not v["file_identity"] and not v["published_at"]
                and v["sources_cleaned"] in (0, 1) and (code in ("media_invalid", "timeout_killed")
                or (code == "io_retry_exhausted" and v["io_attempts"] == len(IO_DELAYS)
                    and _detail_head(v["error_detail"]) == "io_error")), "原始流失败卷涉及身份、载荷或未确认异常")
        causes.add(code)
        cleaned_suffix = "，失败源段已人工清理" if v["sources_cleaned"] else ""
        warnings.append(f"原始流缺 {n:03d}，{LOCAL[code]}（{code}{cleaned_suffix}）")
    require(missed == stream["hls_missing_segments"], "HLS 漏片计数不符")
    if missed:
        warnings.append(f"HLS 漏 {missed} 片")
        causes.add("hls_segments_missed")
    if stream["disk_stopped"]:
        warnings.append("原始流曾因低盘停拉")
        causes.add("disk_space_stopped")
    has_published = any(v["state"] == "published" for v in volumes)
    code = stream["permanent_error_code"]
    manual_disabled = code == "stopped_by_user"
    clean = (
        not stream["disk_stopped"]
        and not any(v["state"] != "published" for v in volumes)
        and not any(p["state"] in ("failed", "manual_cleaned") and p["volume_index"] is None for p in parts)
    )
    if not has_published and not manual_disabled:
        warnings.append("原始流无可用成片（no_media）")
        causes.add("no_media")
    if manual_disabled:
        if has_published:
            warnings.append("原始流录制已在本场中途手动关闭，已备份关前合格分卷与模拟器成片")
        else:
            warnings.append("原始流录制已在本场中途手动关闭，已备份模拟器成片")
    else:
        require(not code or code in causes or code == "no_media", "原始流存在无法解释的异常：" + str(code))
    if code == "no_media" and "no_media" not in causes:
        warnings.append("原始流曾无成片（no_media）")
    return dict(session=dict(stream), parts=parts, volumes=volumes, warnings=warnings,
                manual_disabled=manual_disabled, clean=clean)


def inspect(stream, root):
    from src.origin_stream.segments import verified_raw
    if not stream:
        return {}
    for p in stream["parts"]:
        if p["state"] == "failed":
            verified_raw(stream["session"], p)
    files = {}
    directory = root / "原始流"
    try:
        checked(directory, directory=True)
    except FileNotFoundError:
        require(not any(v["state"] == "published" for v in stream["volumes"]), "原始流目录缺失")
        return files
    for v in stream["volumes"]:
        name = v["file_name"]
        if v["state"] == "failed":
            require(source_id(directory / name) is None, "原始流失败卷目标位置有异物")
            continue
        actual = identity(checked(directory / name))
        require(actual == json.loads(v["file_identity"]), "原始流成片已被替换")
        files[name] = actual
    return files
