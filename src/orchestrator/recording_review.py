"""同一场次中需人工回看的原片及说明。正式投稿清单只使用正式切片路径。"""
import json
import os
from pathlib import Path
import tempfile
from src.temp_cleanup import discard_temp
import threading


_summary_lock = threading.Lock()


DIRECTORY = "待核对"
SUMMARY = "待核对说明.txt"
SAVED_STATES = ("review_published", "review_saved")


def destination(session_dir, number):
    return session_dir / DIRECTORY / f"{number:03d}-待核对.mp4"


def _entry(row):
    # 沿用控制台对媒体时刻、跨片和未知位置的判定。
    from .queries import quality_flags

    risks = json.loads(row["risk_json"] or "[]")
    identity = [r for r in risks if r.get("flag") in ("identity_mismatch", "identity_unconfirmed")]
    flags = quality_flags(identity or risks, row["playback_origin"], row["duration_sec"])
    positions = [f for f in flags if f["offset_sec"] is not None]
    advice = "位置未知，建议从片头 00:00 回看"
    if positions:
        first = min(positions, key=lambda f: f["offset_sec"])
        minutes, ms = divmod(round(first["offset_sec"] * 1000), 60000)
        seconds, fraction = divmod(ms, 1000)
        point = f"{minutes:02d}:{seconds:02d}.{fraction:03d}"
        kind = "告警触发位置" if first["position_kind"] == "trigger" else "疑似开始位置"
        advice = f"{kind}约 {point}，建议从此处回看"
    reason = (row["reason"] or "原因未记录").replace("\n", " ").replace("\r", " ")
    if any(r.get("flag") == "identity_mismatch" for r in identity) and "不符" not in reason:
        reason += "（直播间身份不符）"
    number = row["session_index"]
    duration = f"　原片 {row['duration_sec']:.3f} 秒" if row["duration_sec"] else ""
    return f"第 {number:03d} 片{duration}　{reason}\n  {advice}\n  文件　{DIRECTORY}/{Path(row['archive_path']).name}\n"


def write_summary(store, job, session_dir):
    with _summary_lock:
        return _write_summary(store, job, session_dir)


def _write_summary(store, job, session_dir):
    from .recording_archive import identity, stable

    key = (job["recording_root"], job["anchor_uid"], job["room_id"])
    binding = store.row("""SELECT * FROM session_room_bindings
        WHERE recording_root=? AND anchor_uid=? AND room_id=?""", key)
    if (not binding or binding["directory"] != str(session_dir) or not stable(session_dir)
            or not session_dir.is_relative_to(Path(key[0]))):
        raise OSError("待核对说明的场次目录归属有误")
    rows = store.rows("""SELECT s.*,p.started_at playback_origin,a.anchor_uid,a.room_id,j.recording_root,
        COALESCE(s.volume_index, s.session_index) AS display_index
        FROM jobs j JOIN segments s ON s.job_id=j.id
        LEFT JOIN segment_playback p USING(job_id,segment_index)
        JOIN recording_sessions r ON r.target_id=j.target_id AND r.session_key=j.session_key
        LEFT JOIN recording_admissions a ON a.job_id=j.id
        WHERE r.recording_directory=? AND s.archive_state IN ('review_published','review_saved')
        ORDER BY display_index""", (str(session_dir),))
    seen = set()
    for row in rows:
        idx = row["display_index"]
        row["session_index"] = idx
        path = destination(session_dir, idx)
        if (idx in seen or (row["recording_root"], row["anchor_uid"], row["room_id"]) != key
                or str(path) != row["archive_path"] or not stable(path)):
            raise OSError(f"第 {idx} 片待核对原片的归属、片号或文件已变化")
        try:
            matches = identity(path) == json.loads(row["archive_identity"])
        except FileNotFoundError:
            if (row["archive_state"] != "review_saved" or not session_dir.is_dir()
                    or (row["job_id"], row["segment_index"]) == (job.get("job_id"), job.get("segment_index"))):
                raise
            row["reason"] = "原文件不存在或已移动，保留原登记。" + (row["reason"] or "")
        else:
            if not matches:
                raise OSError(f"第 {idx} 片待核对原片的归属、片号或文件已变化")
        seen.add(idx)
    if job.get("phase") != "archived" and not any(row["job_id"] == job["job_id"] and row["segment_index"] == job["segment_index"]
               and row["archive_path"] == job["archive_path"] and row["risk_json"] == job["risk_json"]
               for row in rows):
        return False
    header = f"本场待核对原片\n场次记录　{binding['primary_session_key']}\n主播与场次　{key[1]} / {key[2]}\n"
    notice = session_dir / SUMMARY
    if notice.resolve() != notice:
        raise OSError(f"待核对说明路径已变化：{notice}")
    body = header + "\n" + "\n".join(_entry(row) for row in rows)
    restored = store.rows("""SELECT COALESCE(s.volume_index, s.session_index) AS display_index,c.source FROM segment_checks c
        JOIN segments s USING(job_id,segment_index) JOIN jobs j ON j.id=s.job_id
        JOIN recording_sessions r ON r.target_id=j.target_id AND r.session_key=j.session_key
        WHERE r.recording_directory=? AND c.phase='archived' AND c.origin='manual'
        ORDER BY display_index""", (str(session_dir),))
    if restored:
        if not rows:
            body += "已无待核对片。\n"
        body += "\n".join(f"第 {r['display_index']:03d} 片复验通过，保留原件　{r['source']}" for r in restored) + "\n"
    try:
        previous = notice.read_bytes()
    except FileNotFoundError:
        previous = None
    data = body.encode("utf-8")
    if previous == data:
        return True
    if previous is not None and not previous.startswith(header.encode("utf-8")):
        raise OSError(f"场次内已有其他同名说明，请核对：{notice}")
    stream = tempfile.NamedTemporaryFile(dir=session_dir, prefix=".待核对-", suffix=".tmp", delete=False)
    temp = Path(stream.name)
    try:
        with stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        if previous is None:
            os.link(temp, notice)
        else:
            if not stable(notice) or notice.read_bytes() != previous:
                raise OSError("待核对说明在更新期间已被改动")
            os.replace(temp, notice)
    finally:
        discard_temp(temp)
    return True
