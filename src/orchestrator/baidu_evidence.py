"""只读核实整单。无录像目录猜测、媒体重解码或历史正文扫描。"""
import ctypes
import json
import os
from pathlib import Path
import re
import stat

from src.companion import rank_health
from src.companion.archive_writer import COMPANION_SUBDIR, META_FILE
from src.companion.visitor_archive import SOURCES, LATEST
from src.companion.visitors import MILESTONES, VISITORS

from . import baidu_ledger, session_ledger
from .upload_manifest import file_snapshot
from .upload_platform import BridgeError


APPEND = (*SOURCES, MILESTONES)
ATOMIC = (META_FILE, *LATEST, VISITORS)
MAX_FILES = 1000
MAX_BYTES = 1024**3


def require(value, message):
    if not value:
        raise BridgeError("baidu_review", message)


def waiting(message):
    raise BridgeError("baidu_wait", message, 503)


def checked(path, directory=False):
    info = path.lstat()
    require(not stat.S_ISLNK(info.st_mode)
            and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
            and (stat.S_ISDIR if directory else stat.S_ISREG)(info.st_mode),
            "目录或文件已被替换或包含重解析点")
    return info


def local_root(root):
    require(root.is_absolute() and not str(root).startswith("\\") and ".." not in root.parts,
            "录像路径必须在本机正式目录内")
    if os.name == "nt":
        require(ctypes.windll.kernel32.GetDriveTypeW(str(root.anchor)) != 4, "网盘自动上传不能使用网络盘")
    for parent in (*reversed(root.parents), root):
        checked(parent, directory=True)
    require(root.resolve(strict=True) == root, "正式目录已变化")


def identity(info):
    require(info.st_ino, "文件没有可核对的身份")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def source_id(path):
    try:
        return identity(checked(path))
    except FileNotFoundError:
        return None


def _companion(db, key, session):
    room = session["room_id"]
    queued = db.execute("""SELECT r.version,v.token,f.kind,f.reason,r.retry_at AS refresh_at,v.retry_at AS visitor_at
        FROM (SELECT ? target_id,? room_id) k
        LEFT JOIN companion_refresh r USING(target_id,room_id)
        LEFT JOIN companion_visitor_work v USING(target_id,room_id)
        LEFT JOIN companion_repair_faults f ON f.target_id=k.target_id AND f.room_id=k.room_id
          AND f.session_key=? AND f.version IS r.version AND f.token IS v.token""", (key[0], room, key[1])).fetchone()
    if queued["kind"] == "confirmed":
        raise BridgeError("baidu_review", "伴随档案核对失败：" + queued["reason"])
    if queued["version"] is not None or queued["token"] is not None:
        exc = BridgeError("baidu_wait", "等待伴随档案核对或游客补导", 503)
        exc.retry_at = min(t for t in (queued["refresh_at"], queued["visitor_at"]) if t is not None)
        raise exc
    row = db.execute("""SELECT c.*,g.visitor_generation FROM companion_sessions c
        LEFT JOIN baidu_companion_generations g USING(target_id,session_key,anchor_uid,room_id)
        WHERE c.target_id=? AND c.session_key=? AND c.anchor_uid=? AND c.room_id=?""",
        (*key, session["anchor_uid"], room)).fetchone()
    require(row and row["state"] == "finished" and row["last_error_code"] is None and row["directory"],
            "伴随未正常结束或无档案" + ("：" + row["last_error_code"] if row and row["last_error_code"] else ""))
    require(Path(row["directory"]) == Path(session["recording_directory"]) / COMPANION_SUBDIR, "伴随与录像目录不符")
    return dict(row)


def gate(db, row, now):
    """发单权提交时重查同一组库内条件，不在写事务中读文件或联网。"""
    key = row["target_id"], row["session_key"]
    active = db.execute("""SELECT 1 FROM baidu_deliveries d JOIN baidu_settings b USING(target_id)
        WHERE d.id=? AND d.version=? AND d.notice IS NULL AND b.enabled=1
          AND b.revision=d.revision AND b.binding=d.binding""", (row["id"], row["version"])).fetchone()
    require(active, "设置或场次已变化，请核对原单")
    require(not db.execute("SELECT 1 FROM isolated_test WHERE ended IS NOT NULL").fetchone(),
            "隔离录制已让位，未自动交付")
    session = db.execute("""SELECT s.*,e.ended_at,e.grace_sec FROM recording_sessions s
        JOIN session_end_times e USING(target_id,session_key) WHERE target_id=? AND session_key=?""", key).fetchone()
    require(session and session["close_reason"] == "anchor_offline", "缺少本场自然下播依据")
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND status IN
            ('pending','starting','running','stopping','needs_reconcile','archive_failed') LIMIT 1""", key).fetchone():
        waiting("等待录制任务退出或完成对账")
    if session_ledger.unresolved(db, key):
        waiting("等待切片归档或复验")
    summary = db.execute("""SELECT COUNT(*) n,COUNT(a.completed) archived,MAX(a.completed) latest,
        SUM(CASE WHEN s.status='finished' AND s.archive_state='archived' THEN 1 ELSE 0 END) complete
        FROM jobs j JOIN segments s ON s.job_id=j.id LEFT JOIN archive_times a
        ON a.job_id=s.job_id AND a.segment_index=s.segment_index
        WHERE j.target_id=? AND j.session_key=?""", key).fetchone()
    require(0 < summary["n"] <= MAX_FILES and summary["complete"] == summary["n"] == summary["archived"],
            "没有正式成片、超过文件上限、片段异常或归档时间不全")
    deadline = max(summary["latest"], session["ended_at"]) + session["grace_sec"]
    if now < deadline:
        exc = BridgeError("baidu_wait", "等待下播静默期", 503)
        exc.retry_at = deadline
        raise exc
    require(session["recording_root"] and session["recording_directory"], "缺少正式录像目录")
    binding = db.execute("""SELECT directory FROM session_room_bindings
        WHERE recording_root=? AND anchor_uid=? AND room_id=?""",
        (session["recording_root"], session["anchor_uid"], session["room_id"])).fetchone()
    require(binding and binding[0] == session["recording_directory"], "场次与正式目录绑定不符")
    require(not db.execute("""SELECT 1 FROM baidu_split WHERE target_id=? AND session_key=?
        UNION ALL SELECT 1 FROM recording_sessions WHERE anchor_uid=? AND room_id=? AND recording_root=?
        AND recording_directory=? AND (target_id<>? OR session_key<>?) LIMIT 1""",
        (*key, session["anchor_uid"], session["room_id"], session["recording_root"],
         session["recording_directory"], *key)).fetchone(), baidu_ledger.SPLIT)
    companion = None
    if row["companion"] or json.loads(row["binding"])["include_companion"]:
        companion = _companion(db, key, session)
    return dict(root=session["recording_directory"], recording_root=session["recording_root"],
                uid=session["anchor_uid"], room=session["room_id"], ended=session["ended_at"], deadline=deadline,
                latest=summary["latest"], count=summary["n"], check=session_ledger.check_version(db, key),
                companion=companion)


def gaps(db, key, gate_info, meta, clips):
    values = meta.get("gaps")
    require(isinstance(values, list) and len(values) == gate_info["companion"]["gap_count"], "伴随缺口计数不符")
    reopened = db.execute("SELECT reopened_count FROM session_reopens WHERE target_id=? AND session_key=?", key).fetchone()
    history = db.execute("SELECT * FROM baidu_reopen_history WHERE target_id=? AND session_key=? ORDER BY seq", key).fetchall()
    require(len(values) == len(history) == (reopened[0] if reopened else 0), "复播与伴随空档次数不符")
    jobs = {}
    for clip in clips:
        jobs.setdefault(clip["job_id"], clip["started_at"])
    require(len(jobs) == len(history) + 1, "录制分段缺少对应的自然下播证据")
    ordered = list(jobs)
    previous = 0
    for index, (gap, h) in enumerate(zip(values, history)):
        require(isinstance(gap, dict) and gap.get("reason") == "session_reopened" and h["finished"]
                and h["seq"] == index + 1 and h["room_id"] == gate_info["room"] and h["anchor_uid"] == gate_info["uid"]
                and h["job_id"] == ordered[index] and h["reason"] == "anchor_offline", "伴随存在失采或复播归属不明")
        start, end = gap.get("started_at"), gap.get("ended_at")
        require(all(type(t) in (int, float) and t > 0 for t in (start, end, h["first_end"], h["ended_at"],
                h["confirmed"], h["reopened_at"], h["scan"], h["ended_interval"]))
                and previous <= h["first_end"] <= h["ended_at"] <= h["confirmed"] <= start == h["previous_at"]
                and start <= h["reopened_at"] <= end == h["resumed_at"] and end <= jobs[ordered[index + 1]]
                and h["confirmed"] - h["first_end"] <= rank_health.interval_limit(h["scan"], h["ended_interval"])
                and start - h["confirmed"] <= h["scan"] + 10 and end - h["reopened_at"] <= h["scan"],
                "复播起止时间无法与下播、收尾和续录一一对应")
        previous = end


def companion_files(db, key, info, root, clips):
    directory = root / COMPANION_SUBDIR
    checked(directory, directory=True)
    path = directory / META_FILE
    before = identity(checked(path))
    # 摘要只含计数、来源和最多千片的定位信息。异常膨胀时禁止无界读取。
    with path.open("rb") as stream:
        require(identity(os.fstat(stream.fileno())) == before, "伴随摘要已替换")
        content = stream.read(min(before[2], 2 * 1024**2) + 1)
        require(len(content) <= 2 * 1024**2, "伴随摘要超过 2 MiB，请核对")
        meta = json.loads(content.decode("utf8"))
    row = info["companion"]
    require(isinstance(meta, dict) and meta.get("state") == "finished"
            and type(meta.get("ended_at")) in (float, int) and meta["ended_at"] >= info["ended"]
            and all(meta.get(k) == row[k] for k in ("anchor_uid", "room_id", "session_key", "message_count",
                                                    "thousand_changes", "audience34_changes")), "伴随摘要与场次不符")
    segments = meta.get("segments")
    require(isinstance(segments, list) and len(segments) == len(clips), "伴随片单数量不符")
    for entry, clip in zip(segments, clips):
        require(isinstance(entry, dict) and entry.get("session_index") == clip["session_index"]
                and entry.get("segment_kind") == "normal" and entry.get("file_name") == Path(clip["file_path"]).name
                and "position_unavailable_reason" in entry and entry["position_unavailable_reason"] is None
                and entry.get("started_at") and entry.get("duration_sec", 0) > 0, "伴随片单不可定位或混有其他场次")
    for rank in ("thousand", "audience34"):
        health = meta["rank_health"][rank]
        require(isinstance(health, dict) and "pending" not in health and not health.get("error"), "榜单仍有待核对错误")
    gaps(db, key, info, meta, clips)
    require(meta.get("visitor_generation") == row["visitor_generation"]
            and re.fullmatch("[0-9a-f]{32}", meta.get("visitor_generation") or "")
            and meta.get("visitors_sealed") is True and meta.get("visitor_pending") is False
            and meta.get("visitor_incomplete") is False, "游客档案未完整封口")
    sources = meta["visitor_sources"]
    require(isinstance(sources, dict) and set(sources) <= set(SOURCES + LATEST), "游客档案来源不符")
    files = {META_FILE: before}
    counters = ("message_count", "thousand_changes", "audience34_changes", "thousand_checks", "audience34_checks")
    for name, counter in zip(SOURCES + LATEST + (MILESTONES, VISITORS), counters + ("milestone_count", "visitor_count")):
        count = meta[counter]
        actual = source_id(directory / name)
        if actual is None and (count or name == VISITORS):
            checked(Path(info["recording_root"]), directory=True)
        stamp = actual[1:] if actual else [0, 0, 0]
        expected = sources.get(name, [0, 0, 0])
        if name == MILESTONES:
            expected = meta["milestone_stamp"]
            require(meta["milestone_length"] == stamp[1], "千钻达标副档长度不符")
        if name == VISITORS:
            expected = meta["visitor_stamp"]
            require(actual, "本代游客档案缺失")
        require(type(count) is int and count >= 0 and expected == stamp and bool(count) == bool(stamp[1]),
                f"伴随文件缺失、未完整提交或已变化：{name}")
        if count:
            files[name] = actual
    require(identity(checked(path)) == before, "伴随摘要已换代")
    return files


def inspect(store, row, now):
    key = row["target_id"], row["session_key"]
    with store.read_snapshot() as db:
        info = gate(db, row, now)
        root = Path(info["root"])
        require(root.parent.parent == Path(info["recording_root"]) and root.parent.name.casefold() != "_录制中",
                "录像根与正式目录不符")
        local_root(root)
        session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
        clips, issue = session_ledger.gather_evidence(db, session, posting=False)
        require(not issue and len(clips) == info["count"], issue or "片单不完整")
        videos = {}
        for index, clip in enumerate(clips, 1):
            name = f"{index:03d}.mp4"
            path = root / name
            require(clip["session_index"] == index and clip["file_path"] == str(path)
                    and clip["status"] == "finished" and clip["archive_state"] == "archived", "非连续正式片单")
            checked(path)
            snap = file_snapshot(path, root)
            recorded = json.loads(clip["archive_identity"])
            require(recorded == [snap[k] for k in ("device", "file_id", "size", "mtime_ns")], "录像归档身份已变化")
            videos[name] = recorded
        files = companion_files(db, key, info, root, clips) if info["companion"] else {}
    if not json.loads(row["binding"])["include_companion"]:
        files = {}
    require(len(files) + len(videos) <= MAX_FILES and sum(v[2] for v in files.values()) <= MAX_BYTES,
            "网盘交付超过 1,000 个文件或伴随快照超过 1 GiB，请人工核对")
    return dict(gate=info, videos=videos, files=files)
