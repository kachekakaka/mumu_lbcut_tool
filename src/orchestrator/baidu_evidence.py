"""只读核实整单。无录像目录猜测、媒体重解码或历史正文扫描。"""
import ctypes
import json
import math
import os
from pathlib import Path
import re
import stat
from datetime import datetime, timezone, timedelta

from src.companion.archive_writer import COMPANION_SUBDIR, META_FILE
from src.companion.raw_archive import RAW_SUBDIR
from src.companion.visitor_archive import SOURCES, LATEST
from src.companion.visitors import MILESTONES, VISITORS

from . import baidu_ledger, session_ledger, recording_review
from .upload_manifest import file_snapshot
from .upload_platform import BridgeError


APPEND = (*SOURCES, MILESTONES)
ATOMIC = (META_FILE, *LATEST, VISITORS)


def require(value, message):
    if not value:
        raise BridgeError("baidu_review", message)


def positive(value):
    return type(value) in (float, int) and math.isfinite(value) and value > 0


def waiting(message, retry_at=None):
    exc = BridgeError("baidu_wait", message, 503)
    exc.retry_at = retry_at or 0
    raise exc


def checked(path, directory=False):
    info = path.stat()
    require((stat.S_ISDIR if directory else stat.S_ISREG)(info.st_mode), "路径类型与预期不符")
    return info


def local_root(root):
    require(root.is_absolute() and not str(root).startswith("\\") and ".." not in root.parts,
            "录像路径必须在本机正式目录内")
    if os.name == "nt":
        require(ctypes.windll.kernel32.GetDriveTypeW(str(root.anchor)) != 4, "网盘自动上传不能使用网络盘")
    checked(root, directory=True)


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
    row = db.execute("""SELECT target_id,session_key,anchor_uid,room_id,state,directory,message_count,
        thousand_changes,audience34_changes,gap_count,last_error_code,updated_at
        FROM companion_sessions WHERE target_id=? AND session_key=?""", key).fetchone()
    generation = db.execute("SELECT * FROM baidu_companion_generations WHERE target_id=? AND session_key=?", key).fetchone()
    for item in (row, generation):
        require(not item or (item["anchor_uid"], item["room_id"]) == (session["anchor_uid"], room),
                "伴随登记与本场身份冲突")
    require(not row or not row["directory"] or Path(row["directory"]) ==
            Path(session["recording_directory"]) / COMPANION_SUBDIR, "伴随与录像目录不符")
    fault = None
    if queued["kind"] == "confirmed":
        fault = queued["reason"]
        require(fault in ("meta_missing", "meta_corrupt", "messages_missing", "visitors_missing",
                "visitor_archive_missing", "directory_missing", "visitor_source_missing", "messages_corrupt"),
                "伴随档案核对失败：" + fault)
    elif queued["version"] is not None or queued["token"] is not None:
        waiting("等待伴随档案核对或游客补导",
                min(t for t in (queued["refresh_at"], queued["visitor_at"]) if t is not None))
    if not row:
        require(not generation, "伴随写者登记缺失")
        return None
    switch = db.execute("SELECT enabled,updated_at FROM companion_settings WHERE target_id=?", (key[0],)).fetchone()
    return dict(row, visitor_generation=generation["visitor_generation"] if generation else None,
                stopped_at=switch["updated_at"] if switch and not switch["enabled"] and row["state"] == "stopped" else None,
                fault=fault, refresh=queued["version"], token=queued["token"])


def gate(db, row, now):
    """发单权提交时重查同一组库内条件，不在写事务中读文件或联网。"""
    key = row["target_id"], row["session_key"]
    from . import baidu_origin, baidu_rounds
    active = db.execute("""SELECT 1 FROM baidu_deliveries d JOIN baidu_settings b USING(target_id)
        JOIN baidu_session_freeze f USING(target_id,session_key) JOIN targets t ON d.target_id=t.id
        WHERE d.id=? AND d.version=? AND d.notice IS NULL AND b.enabled=1
          AND f.authorized=1 AND t.enabled=1 AND d.target_id=? AND d.session_key=?
          AND b.revision=d.revision AND b.binding=d.binding AND d.binding=? AND d.deployment=?
          AND d.deployment=json_extract(b.binding,'$.deployment')""",
        (row["id"], row["version"], *key, row["binding"], row["deployment"])).fetchone()
    require(active, "设置或场次已变化，请核对原单")
    require(not db.execute("SELECT 1 FROM isolated_test WHERE ended IS NOT NULL").fetchone(),
            "隔离录制已让位，未自动交付")
    session = db.execute("""SELECT s.*,e.ended_at,e.grace_sec FROM recording_sessions s
        JOIN session_end_times e USING(target_id,session_key) WHERE target_id=? AND session_key=?""", key).fetchone()
    require(session and session["close_reason"] == "anchor_offline" and session["anchor_uid"] and session["room_id"]
            and positive(session["started_at"]) and session["started_at"] <= session["ended_at"],
            "缺少本场自然下播依据")
    origin = baidu_origin.selection(db, row, session, key)
    published = max((v["published_at"] for v in origin["volumes"] if v["state"] == "published"),
                    default=None) if origin else None
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND status IN
            ('pending','starting','running','stopping','needs_reconcile','archive_failed') LIMIT 1""", key).fetchone():
        waiting("等待录制任务退出或完成对账")
    require(not db.execute("""SELECT 1 FROM jobs j JOIN segment_checks c ON j.id=c.job_id
        WHERE j.target_id=? AND j.session_key=? AND c.phase='held' AND c.publish_path IS NOT NULL LIMIT 1""",
        key).fetchone(), "待核对原件存在发布冲突")
    if session["status"] in ("waiting_merge", "merging"):
        waiting("等待合场静默期或模拟器合卷收尾")
    if session_ledger.unresolved(db, key) or db.execute("""SELECT 1 FROM jobs j JOIN segment_checks c
            ON j.id=c.job_id WHERE j.target_id=? AND j.session_key=? AND (c.phase='reviewing'
            OR c.process IS NOT NULL OR c.cleanup_error IS NOT NULL) LIMIT 1""", key).fetchone():
        waiting("等待切片核验或模拟器合卷收尾")
    summary = db.execute("""SELECT COUNT(*) n,
        SUM(CASE WHEN s.archive_state IN ('published','review_saved') THEN 1 ELSE 0 END) settled,
        MAX(a.completed) latest
        FROM jobs j JOIN segments s ON s.job_id=j.id LEFT JOIN archive_times a
        ON a.job_id=s.job_id AND a.segment_index=s.segment_index
        WHERE j.target_id=? AND j.session_key=?""", key).fetchone()
    sim_vol_published = db.execute(
        "SELECT MAX(published_at) FROM simulator_volumes WHERE target_id=? AND session_key=? AND state='published'",
        key,
    ).fetchone()[0]
    has_jobs = db.execute(f"""SELECT 1 FROM jobs j WHERE target_id=? AND session_key=?
        AND NOT {baidu_ledger.EMPTY_CANCEL} LIMIT 1""", key).fetchone()
    origin_manual_disabled = bool(origin and origin.get("manual_disabled"))
    origin_clean_natural = bool(
        origin
        and published is not None
        and not origin_manual_disabled
        and origin.get("clean")
    )
    has_sim_disabled = bool(db.execute(f"""SELECT 1 FROM jobs j WHERE target_id=? AND target_id=j.target_id AND j.session_key=?
        AND j.stop_reason='simulator_disabled' AND NOT {baidu_ledger.EMPTY_CANCEL} LIMIT 1""", key).fetchone())
    allow_sim_disable = bool(has_sim_disabled and origin_clean_natural)
    sim_disabled_empty = bool(
        allow_sim_disable
        and summary["n"] == 0
        and not session["first_job_id"]
        and not db.execute(f"""SELECT 1 FROM jobs j WHERE target_id=? AND session_key=?
            AND NOT {baidu_ledger.EMPTY_CANCEL}
            AND NOT (j.stop_reason='simulator_disabled' AND j.exit_code=0
                     AND j.status IN ('finished','finished_with_warnings','cancelled')) LIMIT 1""", key).fetchone()
    )
    pure = not (session["first_job_id"] or has_jobs or summary["n"])
    clips = []
    round_segments = []
    if not pure and not sim_disabled_empty:
        require(0 < summary["n"] == summary["settled"], "没有正式成片或合卷发布不全")
        clips, issue = session_ledger.gather_evidence(
            db, session, posting=False, allow_manual_disable=allow_sim_disable
        )
        require(not issue and bool(clips) and all(
            c["volume_index"] == i for i, c in enumerate(clips, 1)), issue or "本场卷号或合卷归档不完整")
        if has_sim_disabled:
            require(all(c["phase"] == "archived" for c in clips), "模拟器关闭前存在未通过核验的坏片，请人工核对")
        round_segments = [
            dict(
                job_id=r["job_id"],
                segment_index=r["segment_index"],
                started_at=r["started_at"],
                phase="held" if r["archive_state"] == "review_saved" else "archived",
            )
            for r in db.execute(
                """SELECT s.job_id, s.segment_index, s.started_at, s.archive_state
                   FROM segments s JOIN jobs j ON j.id=s.job_id
                   WHERE j.target_id=? AND j.session_key=?
                   ORDER BY s.started_at, j.rowid, s.segment_index""",
                key,
            )
        ]
    if origin_manual_disabled:
        require(
            not pure
            and not has_sim_disabled
            and bool(clips)
            and all(c["phase"] == "archived" for c in clips)
            and bool(origin.get("clean")),
            "原始流已在本场中途手动关闭，请人工核对",
        )
    require(published or any(c["phase"] == "archived" for c in clips), "本场没有选中的合格视频（no_media）")
    # 有模拟器合卷时，前置 5 分钟合场静默期已在 session_ledger 统一等完，合卷发布后零额外等待直接放行。
    deadline = max(summary["latest"] or 0, published or 0, session["ended_at"]) + session["grace_sec"]
    if sim_vol_published is None and now < deadline:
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
    with_companion = baidu_ledger.includes_companion(row)
    companion = _companion(db, key, session) if with_companion else None
    rounds, history = baidu_rounds.collect(
        db, key, session, round_segments, origin, include_companion=with_companion, allow_sim_disable=allow_sim_disable
    )
    return dict(root=session["recording_directory"], recording_root=session["recording_root"], started=session["started_at"],
                uid=session["anchor_uid"], room=session["room_id"], ended=session["ended_at"], deadline=deadline,
                latest=sim_vol_published or summary["latest"], count=len(clips), check=session_ledger.check_version(db, key),
                companion=companion, origin=origin, pure=pure, clips=clips, rounds=rounds, history=history)


def _check_playlist(db, key, info, meta):
    from .playback import room_segments
    clips = info["clips"]
    expected = room_segments(db, key[0], info["room"], info["uid"])
    listed = meta.get("segments")
    require(isinstance(listed, list) and len(listed) == len(clips) == len(expected), "伴随片单数量或场次不符")
    for entry, actual, clip in zip(listed, expected, clips):
        kind = "review" if clip["phase"] == "held" else "aborted" if clip["status"] == "aborted" else "normal"
        require(isinstance(entry, dict) and entry.get("session_index") == clip["volume_index"]
                and entry.get("segment_kind") == kind and entry.get("file_name") == Path(clip["archive_path"]).name
                and all(k in entry and entry[k] == actual[k] for k in
                        ("session_index", "segment_kind", "file_name", "started_at", "duration_sec", "ended_at"))
                and entry.get("spans", actual["spans"]) == actual["spans"],
                "伴随片单编号、名称、时段或空档映射与本场不符")
        if kind != "review":
            require(entry.get("position_unavailable_reason", True) is None and not actual["position_unavailable_reason"]
                    and positive(entry["started_at"]) and positive(entry["duration_sec"]), "入选录像缺少伴随定位")
        else:
            require(entry.get("position_unavailable_reason"), "伴随片单未标记待核对原件")


def _sealed_files(directory, row, meta, *, include_raw=True):
    """ADR 0032：不做 4 元指纹防篡改拦截，仅核实封口后直接收集存在且非空的业务伴随与原始报文。"""
    complete = (meta.get("visitors_sealed") is True and meta.get("visitor_pending") is False
                and meta.get("visitor_incomplete") is False and not row["fault"])
    if not complete:
        return {}, {}
    files = {}
    for name in (META_FILE, *SOURCES, *LATEST, MILESTONES, VISITORS):
        path = directory / name
        try:
            info = checked(path)
        except FileNotFoundError:
            continue
        if info.st_size > 0:
            files[name] = int(info.st_size)
    if META_FILE not in files:
        return {}, {}
    # 最小存在性核实：摘要记录有互动或已封口游客，但对应原档被删失时，不静默漏传。
    if int(meta.get("message_count") or 0) > 0 and SOURCES[0] not in files:
        return {}, {}
    if not (directory / VISITORS).is_file():
        return {}, {}
    if int(meta.get("visitor_count") or 0) > 0 and VISITORS not in files:
        return {}, {}
    raw_files = {}
    if include_raw:
        raw_dir = directory / RAW_SUBDIR
        if raw_dir.is_dir():
            for child in sorted(raw_dir.iterdir(), key=lambda p: p.name):
                if not child.name.endswith(".gz"):
                    continue
                try:
                    info = checked(child)
                except OSError:
                    continue
                if info.st_size > 0:
                    raw_files[child.name] = int(info.st_size)
    return files, raw_files


def _capture(info, meta):
    from .baidu_rounds import check_gaps
    row = info["companion"]
    require(all(meta.get(k) == row[k] for k in ("anchor_uid", "room_id", "session_key"))
            and meta.get("visitor_generation") == row["visitor_generation"]
            and re.fullmatch("[0-9a-f]{32}", meta.get("visitor_generation") or ""), "伴随摘要归属或代次不符")
    end, reason = meta.get("ended_at"), meta.get("capture_end_reason")
    require(meta.get("state") == row["state"] and positive(end) and positive(meta.get("started_at"))
            and meta["started_at"] <= end <= row["updated_at"], "伴随结束状态或时序不符")
    manual = (reason == "manual_disabled" and row["state"] == "stopped" and positive(row["stopped_at"])
              and meta["started_at"] <= row["stopped_at"] <= end)
    credential = (reason == "credential_invalid" and row["state"] == "finished"
                  and row["last_error_code"] == "credential_invalid")
    require((manual or credential) and end >= info["started"] or (row["state"] == "finished" and reason == "anchor_offline"
            and end >= info["ended"]), "伴随未正常收尾或主控已中断")
    warnings = check_gaps(info, meta)
    if manual or credential:
        when = datetime.fromtimestamp(end, timezone(timedelta(hours=8))).strftime("%m-%d %H:%M:%S")
        warnings.append(("仅停伴随" if manual else "伴随凭据失效") + f"，采集截至 {when}（北京时间）")
    elif row["last_error_code"] in ("credential_invalid", "credential_unconfigured"):
        warnings.append("伴随采集凭据曾缺失或失效，可能缺部分需登录互动或千钻榜")
    elif row["last_error_code"] in ("network_error", "http_error", "ws_disconnected", "rate_limited") and not warnings:
        warnings.append("伴随收尾有网络异常，可能缺部分互动")
    invalid_rows = meta.get("invalid_rows")
    if type(invalid_rows) is int and invalid_rows > 0:
        warnings.append(f"伴随消息跳过 {invalid_rows} 条无效行")
    return warnings


def _rank_warnings(meta, warnings):
    health = meta.get("rank_health")
    if not isinstance(health, dict):
        return False
    for rank, title, optional in (("thousand", "千钻榜", False), ("audience34", "34 榜", False), ("audience30", "30 榜", True)):
        entry = health.get(rank)
        if entry is None and optional:
            continue
        if not isinstance(entry, dict) or "pending" in entry:
            return False
        failures, code = entry.get("failures", 0), entry.get("error")
        if type(failures) is not int or failures < 0:
            return False
        if code:
            if code not in ("network_error", "http_error", "rate_limited", "guest_ttwid_failed", rank + "_timeout", rank + "_parse_failed"):
                return False
            if not failures or not positive(entry.get("at")) or entry["at"] > meta["ended_at"]:
                return False
            warnings.append(f"{title} 请求失败 {failures} 次，末次未取到（{code}）")
        elif failures:
            warnings.append(f"{title} 曾请求失败 {failures} 次，已恢复")
    return True


def companion_files(db, key, info, root, *, include_raw=True):
    directory = root / COMPANION_SUBDIR
    row = info["companion"]
    if not row or not row["directory"]:
        require(not any(h["finished"] or h["resumed_at"] for h in info["history"]),
                "缺少已覆盖的伴随复播记录")
        require(not row or not row["visitor_generation"], "伴随封口目录登记缺失")
        return {}, {}, ["整套伴随未备份，未采集或没有档案"]
    path = directory / META_FILE
    try:
        checked(directory, directory=True)
        checked(path)
        content = path.read_bytes()
    except FileNotFoundError:
        checked(root, directory=True)
        require(not any(h["finished"] for h in info["history"]), "缺少已覆盖的伴随复播记录")
        return {}, {}, ["整套伴随未备份，档案缺失"]
    try:
        meta = json.loads(content.decode("utf8"))
    except (ValueError, UnicodeError, RecursionError):
        meta = None
    if not isinstance(meta, dict) or not meta:
        require(not any(h["finished"] for h in info["history"]), "缺少已覆盖的伴随复播记录")
        return {}, {}, ["整套伴随未备份，摘要损坏"]
    warnings = _capture(info, meta)
    _check_playlist(db, key, info, meta)
    files, raw_files = _sealed_files(directory, row, meta, include_raw=include_raw)
    if not files or not _rank_warnings(meta, warnings):
        return {}, {}, ["整套伴随未备份，" + (row["fault"] or "封口、计数或来源核对不完整")]
    return files, raw_files, warnings


def _videos(root, clips, warnings):
    videos = {}
    for clip in clips:
        index = clip["volume_index"]
        review = clip["phase"] == "held"
        suffix = "-中断" if clip["status"] == "aborted" else ""
        path = recording_review.destination(root, index) if review else root / f"{index:03d}{suffix}.mp4"
        require(clip["archive_path"] == str(path), "卷号与登记归档路径不符")
        if review:
            checked(path.parent, directory=True)
            require(not any(source_id(root / f"{index:03d}{end}.mp4") for end in ("", "-中断")),
                    "排除卷的正式位置有异物")
        checked(path)
        snap = file_snapshot(path, root)
        recorded = json.loads(clip["archive_identity"])
        require(recorded == [snap[k] for k in ("device", "file_id", "size", "mtime_ns")], "录像归档身份已变化")
        if review:
            warnings.append(f"模拟器缺 {index:03d}，媒体不合格，已保留原片（{clip['media_step'] or 'review'}）")
            continue
        if suffix:
            warnings.append(f"模拟器 {index:03d} 为已核实的中断片")
        elif clip.get("contains_interrupted"):
            warnings.append(f"模拟器 {index:03d} 含中断续接分段")
        if clip.get("degraded_from_merge"):
            warnings.append(f"模拟器 {index:03d} 合卷失败已降级按原分段直发")
        if not clip["audio"]:
            warnings.append(f"模拟器 {index:03d} 缺音轨")
        videos[path.name] = recorded
    return videos


def inspect(store, row, now):
    from . import baidu_origin
    key = row["target_id"], row["session_key"]
    with store.read_snapshot() as db:
        info = gate(db, row, now)
        root = Path(info["root"])
        require(root.parent.parent == Path(info["recording_root"]) and root.parent.name.casefold() != "_录制中",
                "录像根与正式目录不符")
        local_root(root)
        warnings = []
        for i, entry in enumerate(info["rounds"], 1):
            if not entry["usable"]:
                reason = "排队时自然下播" if entry["queued"] else "该轮媒体未能交付"
                warnings.append(f"第 {i} 轮无可用录像，{reason}")
        if any(entry.get("saw_shutdown") for entry in info["rounds"]):
            warnings.append("模拟器录制期间主控曾关闭或重启，已同场续录")
        if any(entry.get("sim_disabled") for entry in info["rounds"]):
            warnings.append("模拟器录制已在本场中途手动关闭，已备份关前合格切片与原始流")
        videos = _videos(root, info["clips"], warnings)
        origin = baidu_origin.inspect(info["origin"], root)
        if info["origin"]:
            warnings.extend(info["origin"]["warnings"])
        if baidu_ledger.includes_companion(row):
            files, raw_files, notes = companion_files(
                db, key, info, root, include_raw=baidu_ledger.includes_companion_raw(row)
            )
            warnings.extend(notes)
        else:
            files, raw_files = {}, {}
    require(videos or origin, "未选中合格视频")
    summary = f"共 {len(warnings)} 项提示，" + "。".join(warnings[:10]) if warnings else None
    return dict(gate=info, videos=videos, files=files, raw_files=raw_files, origin=origin, warnings=warnings, backup_warning=summary)
