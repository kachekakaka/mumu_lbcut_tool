"""开录资料、正常收尾和自动投稿意图。调用方负责调度库事务。"""

import json
import time

from . import baidu_ledger


SCHEMA = """
CREATE TABLE IF NOT EXISTS posting_settings (
 target_id TEXT PRIMARY KEY REFERENCES targets(id), enabled INTEGER NOT NULL,
 media_source TEXT NOT NULL DEFAULT 'simulator' CHECK(media_source IN ('simulator','origin_stream','both')),
 binding TEXT
);
CREATE TABLE IF NOT EXISTS recording_admissions (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), room_id TEXT NOT NULL, anchor_uid TEXT NOT NULL,
 nickname TEXT, web_rid TEXT NOT NULL, observed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS recording_sessions (
 target_id TEXT NOT NULL REFERENCES targets(id), session_key TEXT NOT NULL,
 first_job_id TEXT REFERENCES jobs(id), started_at REAL NOT NULL,
 room_id TEXT NOT NULL, anchor_uid TEXT NOT NULL, nickname TEXT, web_rid TEXT NOT NULL,
 title TEXT, title_observed_at REAL, title_step TEXT NOT NULL DEFAULT 'none', title_deadline REAL,
 close_reason TEXT, status TEXT NOT NULL DEFAULT 'recording', stopped INTEGER NOT NULL DEFAULT 0,
 binding TEXT, evidence TEXT, recording_root TEXT, recording_directory TEXT,
 problem TEXT, retry_at REAL NOT NULL DEFAULT 0,
 arrangement_id TEXT REFERENCES deliveries(id),
 PRIMARY KEY(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS recording_sessions_status ON recording_sessions(status, started_at);
CREATE INDEX IF NOT EXISTS recording_sessions_target_room ON recording_sessions(target_id, room_id);
CREATE INDEX IF NOT EXISTS recording_sessions_arrangement ON recording_sessions(arrangement_id) WHERE arrangement_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS recording_sessions_root_dir ON recording_sessions(recording_root, recording_directory) WHERE recording_directory IS NOT NULL;
CREATE INDEX IF NOT EXISTS recording_sessions_title ON recording_sessions(title_step, title_deadline) WHERE title_step<>'done';
CREATE INDEX IF NOT EXISTS recording_sessions_deliver ON recording_sessions(status, retry_at) WHERE status IN ('pending','checking','review');
CREATE INDEX IF NOT EXISTS jobs_session ON jobs(target_id, session_key);
CREATE TABLE IF NOT EXISTS job_session_endings (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_merge_windows (
 target_id TEXT NOT NULL, session_key TEXT NOT NULL,
 room_id TEXT NOT NULL, grace_until REAL NOT NULL,
 reopened_count INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
 PRIMARY KEY(target_id, session_key),
 FOREIGN KEY(target_id, session_key) REFERENCES recording_sessions(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS session_merge_windows_room ON session_merge_windows(target_id, room_id);
CREATE TABLE IF NOT EXISTS session_end_times (
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, ended_at REAL NOT NULL, grace_sec INTEGER NOT NULL,
 PRIMARY KEY(target_id, session_key)
);
CREATE TABLE IF NOT EXISTS session_reopens (
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, reopened_at REAL NOT NULL, short_break INTEGER NOT NULL,
 reopened_count INTEGER NOT NULL, unresumed_preempt INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id, session_key)
);
CREATE TABLE IF NOT EXISTS target_session_identity (
 target_id TEXT PRIMARY KEY, anchor_uid TEXT NOT NULL, room_id TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_checks (
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, version INTEGER NOT NULL DEFAULT 1,
 PRIMARY KEY(target_id, session_key)
);
CREATE TABLE IF NOT EXISTS job_control_versions (
 job_id TEXT PRIMARY KEY, revision INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS recording_blocks (
 target_id TEXT PRIMARY KEY, reason TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS session_changes(
 target_id TEXT,session_key TEXT,old_uid TEXT,old_room TEXT,new_uid TEXT,new_room TEXT,observed REAL,
 PRIMARY KEY(target_id,session_key)
);
CREATE TABLE IF NOT EXISTS session_names(
 target_id TEXT,session_key TEXT,source TEXT,PRIMARY KEY(target_id,session_key)
);
CREATE TABLE IF NOT EXISTS session_choices(
 target_id TEXT,session_key TEXT,request_id TEXT UNIQUE,body TEXT NOT NULL,excluded TEXT NOT NULL,
 arrangement_id TEXT,decided REAL,PRIMARY KEY(target_id,session_key)
);
CREATE TABLE IF NOT EXISTS session_failures(
 target_id TEXT,session_key TEXT,first_at REAL,first_error TEXT,last_at REAL,last_error TEXT,stage TEXT,
 attempts INTEGER,recovered REAL,PRIMARY KEY(target_id,session_key)
);
CREATE TABLE IF NOT EXISTS upload_media_checks(
 job_id TEXT,segment_index INTEGER,identity TEXT NOT NULL,PRIMARY KEY(job_id,segment_index)
);
""" + baidu_ledger.SCHEMA


def first_segment(db, job_id, stamp, now, replay):
    inserted = db.execute("""INSERT OR IGNORE INTO recording_sessions
        (target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,
         title_step,title_deadline,close_reason)
        SELECT j.target_id,j.session_key,j.id,?,a.room_id,a.anchor_uid,a.nickname,a.web_rid,?,?,
            CASE WHEN EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL) THEN 'test_yielded'
                 WHEN t.session_key=j.session_key AND t.trusted_status='live'
                      AND t.suppressed_session IS NOT j.session_key
                      AND (t.record_session_key=j.session_key OR t.auto_record)
                      AND v.revision<>t.control_revision THEN NULL
                 WHEN j.stop_reason IN ('manual_stop','anchor_offline') THEN j.stop_reason
                 WHEN ending.reason IS NOT NULL THEN ending.reason
                 WHEN j.stop_reason='live_session_changed' THEN j.stop_reason
                 WHEN t.session_key=j.session_key AND t.trusted_status='ended' THEN 'anchor_offline' END
        FROM jobs j JOIN recording_admissions a ON a.job_id=j.id JOIN targets t ON t.id=j.target_id
        LEFT JOIN job_session_endings ending ON ending.job_id=j.id
        LEFT JOIN job_control_versions v ON v.job_id=j.id
        WHERE j.id=? ON CONFLICT(target_id,session_key) DO UPDATE SET
            first_job_id=excluded.first_job_id,started_at=min(recording_sessions.started_at,excluded.started_at),
            title_step=CASE WHEN recording_sessions.title_step='none' THEN excluded.title_step ELSE recording_sessions.title_step END,
            title_deadline=CASE WHEN recording_sessions.title_step='none' THEN excluded.title_deadline ELSE recording_sessions.title_deadline END,
            close_reason=coalesce(recording_sessions.close_reason,excluded.close_reason),status='recording'
        WHERE recording_sessions.first_job_id IS NULL RETURNING target_id,session_key""",
        (stamp, 'opening_done' if replay else 'opening_wait', now + 30, job_id)).fetchone()
    if inserted:
        if replay:
            # 崩溃前无首片授权记录时，不能依据恢复时的设置补投。
            db.execute("INSERT OR IGNORE INTO baidu_session_freeze VALUES(?,?,0,?)", (*inserted, stamp))
        else:
            baidu_ledger.opened(db, tuple(inserted))
    db.execute("DELETE FROM job_session_endings WHERE job_id=?", (job_id,))


def manual_reason(db, session, *, include_simulator: bool = True):
    if "target_id" in session.keys() and "session_key" in session.keys():
        if db.execute("SELECT 1 FROM session_choices WHERE target_id=? AND session_key=? AND arrangement_id IS NULL",
                      (session["target_id"],session["session_key"])).fetchone():
            return "已决定仅保留录像"
    if not include_simulator:
        return None
    rows = list(db.execute("""SELECT session_index,reason FROM posting_decisions
        WHERE anchor_uid=? AND room_id=? ORDER BY session_index""", (session["anchor_uid"], session["room_id"])))
    if rows:
        return "本场投稿需人工决定，" + "、".join(f"第 {r[0]} 片{r[1]}" for r in rows)


def media_source_of(binding) -> str:
    """从 binding JSON 字符串提取投稿视频源，未绑定时默认 simulator。"""
    if not binding:
        return "simulator"
    try:
        data = json.loads(binding) if isinstance(binding, str) else binding
    except ValueError:
        return "simulator"
    if isinstance(data, dict) and data.get("media_source") in ("simulator", "origin_stream", "both"):
        return data["media_source"]
    return "simulator"


def origin_unresolved(db, key):
    if db.execute("""SELECT 1 FROM origin_stream_sessions WHERE target_id=? AND session_key=?
            AND (writer_epoch IS NOT NULL OR state IN ('recording','queued','finalizing')) LIMIT 1""", key).fetchone():
        return True
    if db.execute("""SELECT 1 FROM origin_stream_segments WHERE target_id=? AND session_key=?
            AND state IN ('recording','ready','finalizing') LIMIT 1""", key).fetchone():
        return True
    if db.execute("""SELECT 1 FROM origin_stream_volumes WHERE target_id=? AND session_key=?
            AND (state IN ('preparing','deferred_space','retry_io')
                 OR (state='published' AND sources_cleaned=0 AND COALESCE(error_code,'') IN ('','sources_cleanup_retry')))
            LIMIT 1""", key).fetchone():
        return True
    return False


def effective_channels(db, session, media_source: str, *, bypass_only: bool = False) -> tuple[bool, bool]:
    """返回本场实际参与 B 站自动投稿核对的通道 (want_simulator, want_origin_stream)。"""
    if media_source == "simulator":
        return True, False
    if media_source == "origin_stream":
        return False, True
    key = (session["target_id"], session["session_key"])
    has_sim = session["first_job_id"] is not None or bool(db.execute(
        f"SELECT 1 FROM jobs j WHERE j.target_id=? AND j.session_key=? AND NOT {baidu_ledger.EMPTY_CANCEL} LIMIT 1",
        key,
    ).fetchone())
    has_origin = bool(db.execute(
        "SELECT 1 FROM origin_stream_sessions WHERE target_id=? AND session_key=? LIMIT 1",
        key,
    ).fetchone())
    t_row = db.execute("SELECT simulator_enabled FROM targets WHERE id=?", (key[0],)).fetchone()
    o_row = db.execute("SELECT enabled FROM origin_stream_settings WHERE target_id=?", (key[0],)).fetchone()
    want_sim = has_sim or (bool(t_row and t_row["simulator_enabled"]) and not bypass_only)
    want_origin = has_origin or bool(o_row and o_row["enabled"])
    return want_sim, want_origin


def _sim_unresolved(db, key):
    from . import simulator_volumes
    if db.execute("""SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
        LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
        WHERE j.target_id=? AND j.session_key=? AND j.recording_root IS NOT NULL AND (
            s.archive_state IS NULL
            OR s.archive_state IN ('preparing','pending','review_preparing','review_pending','review_published','checking','checked')
            OR c.phase IN ('ready','running','retry','validated','publishing','review')
        ) LIMIT 1""", key).fetchone():
        return True
    return simulator_volumes.has_pending_work(db, key)


def _sim_checks_unresolved(db, key):
    """仅检查录中单段核验是否尚未落定，不把等待合卷算作核验未完。"""
    return bool(db.execute("""SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
        LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
        WHERE j.target_id=? AND j.session_key=? AND j.recording_root IS NOT NULL AND (
            s.archive_state IS NULL
            OR s.archive_state IN ('preparing','pending','review_preparing','review_pending','review_published','checking','checked')
            OR c.phase IN ('ready','running','retry','validated','publishing','review')
        ) LIMIT 1""", key).fetchone())


def unresolved(db, key, media_source: str = "simulator", *, bypass_only: bool = False):
    if media_source == "simulator":
        return _sim_unresolved(db, key)
    if media_source == "origin_stream":
        return origin_unresolved(db, key)
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session:
        return _sim_unresolved(db, key) or origin_unresolved(db, key)
    want_sim, want_origin = effective_channels(db, session, media_source, bypass_only=bypass_only)
    if want_sim and _sim_unresolved(db, key):
        return True
    if want_origin and origin_unresolved(db, key):
        return True
    return False


def staged(db, row, now, grace):
    """单段录中核验通过落入 staged 暂存态后登记完成时刻并推进场次收尾判定。"""
    key = row["target_id"], row["session_key"]
    added = db.execute("INSERT OR IGNORE INTO archive_times VALUES(?,?,?)",
                       (row["job_id"], row["segment_index"], now)).rowcount
    if added:
        invalidate_check(db, key)
    close_session(db, *key, now=now, merge_grace_sec=grace, new_archive=bool(added))


def clear_boundary(db, session):
    change = db.execute("SELECT * FROM session_changes WHERE target_id=? AND session_key=?",
                        (session["target_id"],session["session_key"])).fetchone()
    if (not change or not change["old_uid"] or change["old_uid"] != session["anchor_uid"]
            or change["old_uid"] != change["new_uid"] or change["old_room"] != session["room_id"]
            or change["old_room"] == change["new_room"]):
        return False
    if session["first_job_id"] is None:
        stream = db.execute(
            "SELECT state,room_id,anchor_uid FROM origin_stream_sessions WHERE target_id=? AND session_key=?",
            (session["target_id"], session["session_key"]),
        ).fetchone()
        return bool(stream and stream["state"] == "finished"
                    and stream["room_id"] == session["room_id"] and stream["anchor_uid"] == session["anchor_uid"])
    last = db.execute("""SELECT j.id,j.worker_run_id,c.generation FROM jobs j JOIN segments s ON j.id=s.job_id
        LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
        WHERE j.target_id=? AND j.session_key=? ORDER BY s.session_index DESC LIMIT 1""",
        (session["target_id"],session["session_key"])).fetchone()
    if not last or not last["generation"]:
        return False
    events = [json.loads(r[0]) for r in db.execute("""SELECT payload FROM events WHERE job_id=?
        AND kind='capture_session' AND json_extract(payload,'$.run_id')=?
        ORDER BY json_extract(payload,'$.event_seq')""", (last["id"],last["worker_run_id"]))]
    return bool(events and events[-1].get("action") == "stopped"
                and events[-1].get("generation_id") == last["generation"]
                and 0 < (events[-1].get("capture_stopped_at") or 0) <= change["observed"])


def _backup_clip(db, row, review):
    """交接与归属另由 proof_error 统一核对。仅从本次验片的结构化结果认定媒体缺口。"""
    if not row or not row["phase"] or row["origin"] == "salvage" or row["archive_error"]:
        return None
    result = dict(check_version=row["version"], generation=row["generation"], run_id=row["run_id"],
                  archive_path=row["archive_path"], duration=row["duration_sec"], phase=row["phase"],
                  verdict=row["verdict"], source_id=row["source_id"], attempt=row["attempt"])
    if review:
        error = json.loads(row["last_error"] or "{}")
        attempt = db.execute("""SELECT result FROM check_history WHERE job_id=? AND segment_index=?
            AND attempt=?""", (row["job_id"], row["segment_index"], row["attempt"])).fetchone()
        if (row["archive_state"] != "review_saved" or row["phase"] != "held" or row["status"] != "aborted"
                or row["origin"] != "automatic" or row["verdict"] not in ("finished", "aborted")
                or row["file_path"] or row["publish_path"] or row["source"] != row["raw_path"]
                or not row["source_id"] or json.loads(row["source_id"]) != json.loads(row["archive_identity"] or "null")
                or not json.loads(row["handoff"]).get("closed") or row["decoded"]
                or error.get("kind") != "invalid" or not error.get("stage")
                or error.get("media_step") not in ("media_command", "container", "tracks", "decode")
                or not attempt or json.loads(attempt[0]).get("error") != error):
            return None
        result["media_step"] = error["media_step"]
    else:
        decoded = json.loads(row["decoded"] or "{}")
        if (row["phase"] not in ("staged", "archived") or row["status"] not in ("finished", "aborted")
                or decoded.get("format") != "mp4" or decoded.get("has_video") is not True
                or type(decoded.get("has_audio")) is not bool or not decoded.get("duration", 0) > 0):
            return None
        result["audio"] = decoded["has_audio"]
    return result


def gather_evidence(db, session, *, selection=False, posting=True, allow_manual_disable=False):
    """核验本场全部模拟器任务与源分段完整性，并按 simulator_volumes 汇总有序成片与占位待核对清单。"""
    from pathlib import Path
    jobs = list(db.execute("""SELECT j.*,a.anchor_uid,a.room_id AS admitted_room
        FROM jobs j LEFT JOIN recording_admissions a ON a.job_id=j.id
        WHERE j.target_id=? AND j.session_key=?
        ORDER BY (SELECT MIN(s.session_index) FROM segments s WHERE s.job_id=j.id) NULLS LAST,
            (SELECT MIN(s.started_at) FROM segments s WHERE s.job_id=j.id) NULLS LAST, j.rowid""",
                           (session['target_id'], session['session_key'])))
    issues, seg_records = [], []
    seg_issues_by_vol: dict[int, list[str]] = {}
    seg_backup_by_vol: dict[int, list[dict]] = {}
    if posting and not selection and not session["arrangement_id"] and (reason := manual_reason(db, session)):
        issues.append(reason)
    previous = None
    effective_jobs = []
    saw_preempt = False
    saw_sim_disabled = False
    for job in jobs:
        job_id = job['id']
        segments = list(db.execute("SELECT * FROM segments WHERE job_id=? ORDER BY segment_index", (job_id,)))
        if job["stop_reason"] == "simulator_disabled":
            saw_sim_disabled = True
        if not segments and job['status'] == 'cancelled' and (posting or db.execute(
                f"SELECT 1 FROM jobs j WHERE id=? AND {baidu_ledger.EMPTY_CANCEL}", (job_id,)).fetchone()):
            continue
        if job["stop_reason"] in ("preempted", "rebind_switch", "scheduler_shutdown"):
            saw_preempt = True
            if not segments and job["exit_code"] == 0 and job["status"] in ("finished", "finished_with_warnings", "cancelled"):
                continue
            if job["status"] not in ("finished", "finished_with_warnings") or job["exit_code"] != 0:
                stop_label = "主控关闭停录" if job["stop_reason"] == "scheduler_shutdown" else "抢占或换机停录"
                issues.append(f"任务 {job_id} {stop_label}异常退出")
        effective_jobs.append(job)
        allowed_stop = job["stop_reason"] in (
            ("anchor_offline", "preempted", "rebind_switch", "scheduler_shutdown", "simulator_disabled")
            if allow_manual_disable
            else ("anchor_offline", "preempted", "rebind_switch", "scheduler_shutdown")
        )
        if not posting and (job["status"] not in ("finished", "finished_with_warnings") or not job["ended_at"]
                            or not allowed_stop or job["exit_code"] != 0 or not segments
                            or job["room_id"] != session["room_id"]
                            or job["recording_root"] != session["recording_root"]):
            issues.append(f"任务 {job_id} 未核实自然下播、退出或录像归属")
        if not job['collection_complete']:
            issues.append(f"任务 {job_id} 的 Worker 事件未收齐")
        proof = {}
        for row in db.execute("""SELECT kind,payload FROM events WHERE job_id=?
                AND kind IN ('segment_started','segment_finished','segment_tail_candidate') ORDER BY rowid""", (job_id,)):
            event = json.loads(row['payload'])
            if event.get('run_id') == job['worker_run_id']:
                proof.setdefault((event['segment_index'], row['kind']), []).append(event)
        from . import segment_checks
        checked_map = segment_checks.get_many(db, [(job_id, clip['segment_index']) for clip in segments])
        for expected, clip in enumerate(segments, 1):
            index = clip['segment_index']
            label = f"任务 {job_id} 第 {index} 片"
            if index != expected:
                issues.append(f"{label} 的片号中断（预期第 {expected} 片）")
            stamp = clip['started_at']
            openings = proof.get((index, 'segment_started'), [])
            opening = openings[0] if openings else {}
            if (not clip['started'] or stamp is None or stamp != opening.get('timestamp')
                or (previous is not None and stamp < previous)):
                issues.append(f"{label} 缺少有效开录时间或顺序冲突")
            if stamp is not None:
                previous = stamp
            seg_issue_list: list[str] = []
            review = (clip['archive_state'] or '') in ('review', 'staged_review', 'review_saved')
            if review and posting:
                seg_issue_list.append(f"{label} 待核对（{clip['reason'] or '原片需人工回看'}）")
            elif not review and (clip['archive_state'] not in ('published', 'archived') or clip['status'] not in ('finished', 'aborted')):
                seg_issue_list.append(f"{label} 尚未完成合卷发布（{clip['reason'] or clip['archive_state'] or clip['status']}）")
            risks = json.loads(clip['risk_json'] or '[]')
            endings = proof.get((index, 'segment_finished'), [])
            if not endings and clip['is_final']:
                endings = [
                    e for e in proof.get((index, 'segment_tail_candidate'), [])
                    if e.get('generation_id') == opening.get('generation_id')
                    and e.get('file_path') == clip['terminal_path']
                ]
            checked = checked_map.get((job_id, index))
            error = None
            backup = None if posting else _backup_clip(db, checked, review)
            if not posting and not backup:
                seg_issue_list.append(f"{label} 缺少正式成片或本场坏片留源凭据")
            if checked and checked["phase"]:
                error = segment_checks.proof_error(db, checked, archived=not review)
                if error and (not posting or not review or error != clip["reason"]):
                    seg_issue_list.append(f"{label} {error}")
                endings = [json.loads(checked["handoff"])]
            states = [e.get('room_identity_status') for group in (openings, endings) for e in group or [{}]]
            if clip['status'] == 'aborted' and not review and not (checked and checked["phase"] in ("staged", "archived")):
                seg_issue_list.append(f"{label} 未正常封口（{clip['reason'] or clip['status']}）")
            if (job['admitted_room'], job['anchor_uid']) != (session['room_id'], session['anchor_uid']) or not (checked and checked["phase"]) and (
                any(state != 'verified' for state in states)
                or any(risk.get('flag') in ('identity_unconfirmed', 'identity_mismatch') for risk in risks)
            ):
                reason = '录错房' if 'mismatch' in states or any(r.get('flag') == 'identity_mismatch' for r in risks) else '身份未核实'
                if reason == '录错房' or error != '画面身份未确认':
                    seg_issue_list.append(f"{label} {reason}")
            vol_idx = clip["volume_index"]
            if vol_idx is None:
                seg_issue_list.append(f"{label} 尚未分配合卷号")
            else:
                if seg_issue_list:
                    seg_issues_by_vol.setdefault(int(vol_idx), []).extend(seg_issue_list)
                if backup:
                    seg_backup_by_vol.setdefault(int(vol_idx), []).append(backup)
            if not selection:
                issues.extend(seg_issue_list)
            seg_records.append(dict(job_id=job_id, segment_index=index, started_at=stamp,
                                    volume_index=vol_idx, phase="held" if review else "archived"))

    reopen_row = db.execute(
        "SELECT unresumed_preempt FROM session_reopens WHERE target_id=? AND session_key=?",
        (session["target_id"], session["session_key"]),
    ).fetchone()
    unresumed_prior_round = bool(reopen_row and reopen_row["unresumed_preempt"])
    if posting and not selection and saw_sim_disabled and not allow_manual_disable:
        issues.append("本场中途已手动关闭模拟器录制，请人工核对")
    if not seg_records:
        issues.append('本场没有正式成片')
    elif unresumed_prior_round or (saw_preempt and (
            not effective_jobs
            or effective_jobs[-1]["stop_reason"] not in (
                ("anchor_offline", "simulator_disabled") if allow_manual_disable else ("anchor_offline",)
            )
    )):
        issues.append("本场因抢占、换机或主控关闭中断后未续录至自然下播，请人工核对")

    # 按 simulator_volumes 汇总本场有序成片与占位待核对清单。
    vol_rows = list(db.execute(
        """SELECT * FROM simulator_volumes
           WHERE target_id=? AND session_key=?
           ORDER BY volume_index ASC""",
        (session["target_id"], session["session_key"]),
    ))
    clips = []
    seen_paths = set()
    for expected_idx, v in enumerate(vol_rows, 1):
        vol_idx = int(v["volume_index"])
        vol_issues = list(seg_issues_by_vol.get(vol_idx, ()))
        if vol_idx != expected_idx:
            vol_issues.append(f"模拟器卷号中断（预期第 {expected_idx} 卷）")
        is_review = v["kind"] == "review" or v["state"] == "review_saved"
        if is_review:
            if posting:
                vol_issues.append(f"模拟器第 {vol_idx} 卷待核对")
        else:
            if v["state"] != "published":
                vol_issues.append(f"模拟器第 {vol_idx} 卷尚未发布（{v['state']}）")
            elif not v["sources_cleaned"] or (v["error_code"] and v["error_code"] != "degraded_from_merge"):
                vol_issues.append(f"模拟器第 {vol_idx} 卷清源未完成（{v['error_code'] or 'sources_uncleaned'}）")
        if (v["room_id"], v["anchor_uid"], v["recording_root"]) != (
            session["room_id"], session["anchor_uid"], session["recording_root"]
        ):
            vol_issues.append(f"模拟器第 {vol_idx} 卷归属与场次不符")
        if v["file_path"] in seen_paths:
            vol_issues.append(f"模拟器第 {vol_idx} 卷与其他卷共用文件")
        seen_paths.add(v["file_path"])
        if not selection:
            for item in vol_issues:
                if item not in issues:
                    issues.append(item)
        blocked = "；".join(dict.fromkeys(vol_issues)) or None
        b_list = seg_backup_by_vol.get(vol_idx, ())
        media_step = next((b["media_step"] for b in b_list if b.get("media_step")), None)
        clips.append({
            "asset_kind": "simulator",
            "target_id": session["target_id"],
            "session_key": session["session_key"],
            "volume_index": vol_idx,
            "session_index": vol_idx,
            "kind": v["kind"],
            "status": "aborted" if v["kind"] == "aborted" else "finished",
            "archive_state": v["state"],
            "phase": "held" if is_review else "archived",
            "file_name": v["file_name"],
            "file_path": v["file_path"],
            "archive_path": v["file_path"],
            "archive_identity": v["file_identity"],
            "size_bytes": v["size_bytes"],
            "duration_sec": v["duration_sec"],
            "has_audio": bool(v["has_audio"]) if v["has_audio"] is not None else None,
            "audio": bool(v["has_audio"]) if v["has_audio"] is not None else False,
            "contains_interrupted": bool(v["contains_interrupted"]),
            "degraded_from_merge": bool(v["degraded_from_merge"]),
            "source_count": int(v["source_count"]),
            "quality_flags": json.loads(v["quality_flags_json"] or "[]"),
            "media_step": media_step,
            "blocked": blocked,
        })
    if not clips and seg_records and "本场没有正式成片" not in issues:
        issues.append("本场尚未生成模拟器成片卷")
    return clips, '；'.join(dict.fromkeys(issues)) or None


def _origin_volume_block_reason(v, stream) -> str | None:
    """核对单卷原始流发布与清源台账凭据，不读盘。"""
    from pathlib import Path
    if v["state"] != "published":
        return f"分卷状态异常（{v['error_code'] or v['state']}）"
    if not v["sources_cleaned"] or v["error_code"]:
        return f"清源未完成或存在异常（{v['error_code'] or 'sources_uncleaned'}）"
    expected_name = f"{v['volume_index']:03d}.mp4"
    if not stream["directory"] or v["file_name"] != expected_name or v["file_path"] != str(Path(stream["directory"]) / "原始流" / expected_name):
        return "原始流分卷路径与场次登记不符"
    if (v["room_id"], v["anchor_uid"], v["recording_root"]) != (stream["room_id"], stream["anchor_uid"], stream["recording_root"]):
        return "原始流分卷归属与场次不符"
    try:
        saved = json.loads(v["file_identity"] or "null")
        cand = json.loads(v["candidate_identity"] or "null")
        result = json.loads(v["verification"] or "{}")
    except ValueError:
        return "原始流分卷核验元数据损坏"
    tracks = {"video", "audio"} if v["has_audio"] else {"video"}
    counts = result.get("kept_counts", {})
    parts = result.get("parts", [])
    if not (
        saved and saved == cand
        and type(v["size_bytes"]) is int and v["size_bytes"] > 0 and saved[2] == v["size_bytes"]
        and isinstance(v["published_at"], (int, float)) and v["published_at"] > 0
        and isinstance(v["duration_sec"], (int, float)) and v["duration_sec"] > 0
        and result.get("duration_sec") == v["duration_sec"]
        and type(result.get("has_audio")) is bool and result["has_audio"] == bool(v["has_audio"])
        and set(counts) == tracks and len(parts) == v["source_count"]
        and all(set(p.get("kept_counts", {})) == tracks
                and all(type(n) is int and n > 0 for n in p["kept_counts"].values()) for p in parts)
        and all(sum(p["kept_counts"][k] for p in parts) == counts[k] for k in tracks)
    ):
        return "原始流发布或校验凭据不完整"
    return None


def gather_origin_evidence(db, session, *, selection=False, allow_manual_disable=False):
    """核对本场原始流分卷与源段，返回有序原始流素材列表与阻塞原因。"""
    key = (session["target_id"], session["session_key"])
    stream = db.execute("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not stream:
        if selection:
            return [], None
        return [], "本场没有原始流录制记录"
    issues = []
    if (
        (stream["room_id"], stream["anchor_uid"], stream["recording_root"])
        != (session["room_id"], session["anchor_uid"], session["recording_root"])
        or (stream["directory"] and session["recording_directory"] and stream["directory"] != session["recording_directory"])
    ):
        issues.append("原始流与正式场次绑定不符")
    if not selection and stream["state"] != "finished":
        issues.append("原始流尚未完成收尾")
    parts = list(db.execute(
        "SELECT * FROM origin_stream_segments WHERE target_id=? AND session_key=? ORDER BY run_seq,part_seq",
        key,
    ))
    volumes = list(db.execute(
        "SELECT * FROM origin_stream_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index",
        key,
    ))
    failed_unvolumed = [p for p in parts if p["state"] == "failed" and p["volume_index"] is None]
    if not selection and failed_unvolumed:
        issues.append(f"原始流存在 {len(failed_unvolumed)} 个未分卷失败源段")
    items = []
    for expected_idx, v in enumerate(volumes, 1):
        blocked = _origin_volume_block_reason(v, stream)
        if not blocked and v["volume_index"] != expected_idx:
            blocked = f"原始流卷号中断（预期第 {expected_idx} 卷）"
        if not selection and blocked:
            issues.append(f"原始流第 {v['volume_index']} 卷：{blocked}")
        items.append({
            "asset_kind": "origin_stream",
            "target_id": session["target_id"],
            "session_key": session["session_key"],
            "volume_index": v["volume_index"],
            "file_name": v["file_name"],
            "file_path": v["file_path"],
            "file_identity": v["file_identity"],
            "recording_root": stream["recording_root"],
            "directory": stream["directory"],
            "size_bytes": v["size_bytes"],
            "duration_sec": v["duration_sec"],
            "has_audio": bool(v["has_audio"]) if v["has_audio"] is not None else None,
            "actual_label": v["actual_label"] or stream["actual_label"],
            "actual_resolution": stream["actual_resolution"],
            "state": v["state"],
            "blocked": blocked,
        })
    if not selection:
        if stream["disk_stopped"]:
            issues.append("原始流曾因磁盘空间不足停拉")
        code = stream["permanent_error_code"]
        manual_disabled = bool(allow_manual_disable and code == "stopped_by_user")
        if code and not manual_disabled:
            issues.append(f"原始流存在异常（{code}）")
        if not items and not manual_disabled:
            issues.append("本场没有可用的原始流成片")
    return items, "；".join(issues) or None


def gather_posting_evidence(db, session, media_source: str = "simulator", *, bypass_only: bool = False):
    """按主播投稿视频源汇总 B 站整场自动投稿素材（模拟器在前、原始流在后）及门禁结论。"""
    if media_source == "simulator":
        return gather_evidence(db, session, allow_manual_disable=False)
    if media_source == "origin_stream":
        issues = []
        if not session["arrangement_id"] and (reason := manual_reason(db, session, include_simulator=False)):
            issues.append(reason)
        vols, problem = gather_origin_evidence(db, session, selection=False, allow_manual_disable=False)
        if problem:
            issues.append(problem)
        return vols, "；".join(issues) or None

    # media_source == "both"：按本场实际生效通道自动收录；任一参与通道有坏件／冲突转待核对；
    # 某通道未开启（或无模拟器运行态跳过模拟器）或双开中途仅手关其中一路且无坏件时照常自动合投；
    # 若两路在中途均被手动关闭则一律转待核对。
    want_sim, want_origin = effective_channels(db, session, "both", bypass_only=bypass_only)
    key = (session["target_id"], session["session_key"])
    sim_disabled = bool(want_sim and db.execute(
        "SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND stop_reason='simulator_disabled' LIMIT 1",
        key,
    ).fetchone())
    origin_disabled = bool(want_origin and db.execute(
        "SELECT 1 FROM origin_stream_sessions WHERE target_id=? AND session_key=? AND permanent_error_code='stopped_by_user' LIMIT 1",
        key,
    ).fetchone())
    allow_sim_disable = bool(want_sim and want_origin and not origin_disabled)
    allow_origin_disable = bool(want_sim and want_origin and not sim_disabled)
    sim_clips, origin_vols, issues = [], [], []
    if not session["arrangement_id"] and (reason := manual_reason(db, session, include_simulator=want_sim)):
        issues.append(reason)
    if want_sim:
        sim_clips, sim_problem = gather_evidence(db, session, allow_manual_disable=allow_sim_disable)
        # 若本场双开且仅模拟器在中途被手动关闭、关前未录出任何片，不算坏件（允许自动只投原始流）
        sim_manual_disabled_empty = bool(
            allow_sim_disable and sim_disabled and not sim_clips and sim_problem == "本场没有正式成片"
        )
        if sim_problem and not sim_manual_disabled_empty:
            issues.append(sim_problem)
    if want_origin:
        origin_vols, origin_problem = gather_origin_evidence(
            db, session, selection=False, allow_manual_disable=allow_origin_disable,
        )
        if origin_problem:
            issues.append(origin_problem)
    combined = [*sim_clips, *origin_vols]
    if not combined and not issues:
        issues.append("本场没有可供投稿的正式成片或原始流分卷")
    return combined, "；".join(issues) or None


def invalidate_check(db, key):
    db.execute("""INSERT INTO session_checks VALUES(?,?,1) ON CONFLICT(target_id,session_key)
        DO UPDATE SET version=version+1""", key)


def check_version(db, key):
    row = db.execute("SELECT version FROM session_checks WHERE target_id=? AND session_key=?", key).fetchone()
    return row[0] if row else 0


def prior_order(db, session):
    return db.execute("""SELECT s.arrangement_id,d.stopped,d.sent,d.task_id FROM recording_sessions s
        JOIN deliveries d ON d.id=s.arrangement_id
        WHERE s.target_id=? AND s.anchor_uid=? AND s.room_id=? LIMIT 1""",
        (session["target_id"], session["anchor_uid"], session["room_id"])).fetchone()


def record_reopen(db, key, now, *, unresumed_preempt=False):
    # 短断只作事实记录。等待为零时投稿立即核对，短断仍以五分钟为界。
    db.execute("""INSERT INTO session_reopens
        (target_id,session_key,reopened_at,short_break,reopened_count,unresumed_preempt)
        SELECT target_id,session_key,?,COALESCE(? < ended_at+COALESCE(NULLIF(grace_sec,0),300),0),1,?
        FROM recording_sessions LEFT JOIN session_end_times USING(target_id,session_key)
        WHERE target_id=? AND session_key=? AND (ended_at IS NOT NULL OR close_reason IS NOT NULL)
        ON CONFLICT(target_id,session_key) DO UPDATE SET reopened_at=excluded.reopened_at,
            short_break=excluded.short_break,reopened_count=reopened_count+1,
            unresumed_preempt=MAX(session_reopens.unresumed_preempt,excluded.unresumed_preempt)""",
        (now, now, int(unresumed_preempt), *key))


def reopen(db, key, now, *, scan=30):
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session or session["arrangement_id"] or (not session["close_reason"] and not db.execute(
            "SELECT 1 FROM session_end_times WHERE target_id=? AND session_key=?", key).fetchone()):
        return
    last_job = db.execute(f"""SELECT stop_reason FROM jobs j WHERE j.target_id=? AND j.session_key=?
        AND NOT {baidu_ledger.EMPTY_CANCEL} ORDER BY j.created_at DESC,j.rowid DESC LIMIT 1""", key).fetchone()
    unresumed = bool(last_job and last_job["stop_reason"] in ("preempted", "rebind_switch", "scheduler_shutdown"))
    invalidate_check(db, key)
    baidu_ledger.reopened(db, key, now, scan)
    record_reopen(db, key, now, unresumed_preempt=unresumed)
    db.execute("DELETE FROM session_end_times WHERE target_id=? AND session_key=?", key)
    db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
    db.execute("DELETE FROM session_changes WHERE target_id=? AND session_key=?", key)
    db.execute("""UPDATE recording_sessions SET status='recording',close_reason=NULL,
        binding=NULL,evidence=NULL,retry_at=0 WHERE target_id=? AND session_key=?""", key)
    # 手停模拟器时旁路可能仍在正常拉流。只重启确已停拉且仍启用的旁路。
    db.execute("""UPDATE origin_stream_sessions SET epoch=epoch+1,state='recording',updated_at=?
        WHERE target_id=? AND session_key=? AND state IN ('finalizing','finished')
        AND EXISTS(SELECT 1 FROM origin_stream_settings WHERE target_id=? AND enabled=1)""", (now, *key, key[0]))


def _has_sim_media_or_checks(db, key):
    return bool(db.execute(
        """SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
           WHERE j.target_id=? AND j.session_key=? LIMIT 1""",
        key,
    ).fetchone() or db.execute(
        "SELECT 1 FROM simulator_volumes WHERE target_id=? AND session_key=? LIMIT 1",
        key,
    ).fetchone())


def _has_active_sim_checks(db, key):
    return bool(db.execute(
        """SELECT 1 FROM segment_checks c JOIN jobs j ON j.id=c.job_id
           WHERE j.target_id=? AND j.session_key=?
             AND c.phase IN ('ready','running','retry','validated','publishing','review')
           LIMIT 1""",
        key,
    ).fetchone())


def promote_merge_window(db, target_id, session_key, *, now=None, bypass_only: bool = False):
    """合场静默期满或观测到新 room_id 时，先进入 merging 合卷阶段，无待合卷再直接推进至终态。"""
    from . import simulator_volumes
    key = (target_id, session_key)
    now_ts = time.time() if now is None else now
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session or session['status'] != 'waiting_merge':
        db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
        return
    media_source = media_source_of(session['binding']) if session['binding'] else (
        "origin_stream" if session["first_job_id"] is None else "simulator"
    )
    want_sim, want_origin = effective_channels(db, session, media_source, bypass_only=bypass_only)
    has_sim_media = _has_sim_media_or_checks(db, key)
    need_sim_gate = want_sim or (has_sim_media and (
        not session['binding'] or simulator_volumes.has_pending_work(db, key) or _has_active_sim_checks(db, key)
    ))
    if need_sim_gate and db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
        AND status IN ('pending','starting','running','stopping','needs_reconcile','archive_failed')""",
                  key).fetchone():
        return
    if need_sim_gate and _sim_checks_unresolved(db, key):
        return
    if want_origin and origin_unresolved(db, key):
        return
    db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
    # 存在未合卷的模拟器分段或待处理合卷时，先推进至 merging，待全部卷发布清源后再走投稿判定。
    if need_sim_gate and simulator_volumes.has_pending_work(db, key):
        db.execute(
            "UPDATE recording_sessions SET status='merging',problem=NULL WHERE target_id=? AND session_key=?",
            key,
        )
        return
    setting = db.execute("SELECT enabled FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
    if session['stopped'] or not session['binding'] or not (setting and setting['enabled']):
        db.execute("UPDATE recording_sessions SET status='only_record',binding=NULL WHERE target_id=? AND session_key=?",
                   key)
        return
    clips, problem = gather_posting_evidence(db, session, media_source, bypass_only=bypass_only)
    prior_submitted = prior_order(db, session)
    if prior_submitted:
        note = ('同房号原场次已提交投稿' if prior_submitted['task_id'] else '同房号原单已冻结') + '，补录片请人工核对投稿'
        problem = note + ('。' + problem if problem else '')
    status = 'review' if problem else 'checking'
    db.execute("""UPDATE recording_sessions SET status=?,evidence=?,problem=?
        WHERE target_id=? AND session_key=?""", (status, json.dumps(clips), problem, *key))


def close_session(db, target_id, session_key, reason=None, *, now=None, merge_grace_sec=300,
                  new_archive=False, bypass_only: bool = False):
    from . import simulator_volumes
    key = (target_id, session_key)
    if reason in ("anchor_offline", "live_session_changed", "test_yielded", "target_removed", "manual_stop"):
        stopped_origin = db.execute("""UPDATE origin_stream_sessions SET state='finalizing',updated_at=?
            WHERE target_id=? AND session_key=? AND state IN ('recording','queued')""",
            (time.time() if now is None else now, *key)).rowcount
        if reason == "manual_stop" and stopped_origin:
            from src.origin_stream.segments import fault
            fault(db, key, "stopped_by_user")
    if reason:
        saved = db.execute("""UPDATE recording_sessions SET
            close_reason=CASE WHEN ?='manual_stop' THEN ? ELSE COALESCE(close_reason,?) END,
            status=CASE WHEN ?='manual_stop' AND status='waiting_merge' THEN 'recording' ELSE status END
            WHERE target_id=? AND session_key=? AND arrangement_id IS NULL""", (reason, reason, reason, reason, *key))
        if not saved.rowcount:
            # 首片未到且任务另有停录原因时，分别保留场次的结束依据与任务的故障原因。
            db.execute("""INSERT OR IGNORE INTO job_session_endings SELECT j.id,? FROM jobs j
                JOIN recording_admissions a ON a.job_id=j.id WHERE j.target_id=? AND j.session_key=?
                AND j.status IN ('starting','running','stopping','needs_reconcile','archive_failed')
                AND COALESCE(j.stop_reason,'') NOT IN ('manual_stop','anchor_offline','live_session_changed')""",
                       (reason, *key))
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session:
        return
    closing = session['status'] in ('recording', 'waiting_archive', 'merging') and session['close_reason']
    now_ts = time.time() if now is None else now
    if closing and session['close_reason'] == 'anchor_offline':
        db.execute("INSERT OR IGNORE INTO session_end_times VALUES(?,?,?,?)", (*key, now_ts, merge_grace_sec))
    if reason or session["close_reason"] or new_archive:
        # 迟到的自然下播不能掩盖首片到达前已发生的手停、让位或强制换场。
        effective = session["close_reason"] if reason in (None, "anchor_offline") else reason
        baidu_ledger.schedule(db, key, effective or reason, new_archive=new_archive)
    if not closing:
        return
    setting = db.execute("SELECT * FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
    binding = setting['binding'] if setting and setting['enabled'] else None
    if session['stopped'] or db.execute("SELECT 1 FROM isolated_test WHERE ended IS NOT NULL").fetchone():
        binding = None
    media_source = media_source_of(binding) if binding else (
        "origin_stream" if session["first_job_id"] is None else "simulator"
    )
    want_sim, want_origin = effective_channels(db, session, media_source, bypass_only=bypass_only)
    has_sim_media = _has_sim_media_or_checks(db, key)
    if media_source == "simulator" and not has_sim_media and session["first_job_id"] is None and not db.execute(
        f"SELECT 1 FROM jobs j WHERE j.target_id=? AND j.session_key=? AND NOT {baidu_ledger.EMPTY_CANCEL} LIMIT 1",
        key,
    ).fetchone():
        db.execute("""UPDATE recording_sessions SET status='only_record',binding=NULL
            WHERE target_id=? AND session_key=?""", key)
        return
    pending_sim_merge = has_sim_media and simulator_volumes.has_pending_work(db, key)
    need_sim_gate = want_sim or (has_sim_media and (
        not binding or pending_sim_merge or _has_active_sim_checks(db, key)
    ))
    if not need_sim_gate and not want_origin:
        db.execute("""UPDATE recording_sessions SET status='only_record',binding=NULL
            WHERE target_id=? AND session_key=?""", key)
        return
    if need_sim_gate and db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
        AND status IN ('pending','starting','running','stopping','needs_reconcile')""", key).fetchone():
        return
    if (need_sim_gate and (_sim_checks_unresolved(db, key) or db.execute(
            "SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND status='archive_failed'", key).fetchone())
            or (want_origin and origin_unresolved(db, key))):
        db.execute("""UPDATE recording_sessions SET status='waiting_archive',binding=?
            WHERE target_id=? AND session_key=?""", (binding, *key))
        return

    # 统一前置合场静默等待期：所有自然下播且存在模拟器待合卷（含仅录制主播）或开启 B 站投稿（且同房尚未出单）的自然下播场次均先等待。
    prior_submitted = prior_order(db, session)
    if session['close_reason'] == 'anchor_offline':
        ended_at, merge_grace_sec = db.execute(
            "SELECT ended_at,grace_sec FROM session_end_times WHERE target_id=? AND session_key=?", key).fetchone()
        latest_saved = ended_at
        if need_sim_gate:
            sim_saved = db.execute("""SELECT MAX(a.completed) FROM archive_times a JOIN jobs j ON j.id=a.job_id
                WHERE j.target_id=? AND j.session_key=?""", key).fetchone()[0]
            if sim_saved:
                latest_saved = max(latest_saved, sim_saved)
        if want_origin:
            origin_saved = db.execute("""SELECT MAX(published_at) FROM origin_stream_volumes
                WHERE target_id=? AND session_key=? AND state='published'""", key).fetchone()[0]
            if origin_saved:
                latest_saved = max(latest_saved, origin_saved)
        grace_until = latest_saved + merge_grace_sec
        if (pending_sim_merge or (binding and not prior_submitted)) and session['status'] != 'merging' and merge_grace_sec and merge_grace_sec > 0:
            target = db.execute("SELECT trusted_status, room_id FROM targets WHERE id=?", (target_id,)).fetchone()
            newer_room_live = bool(
                target and target['trusted_status'] == 'live'
                and target['room_id'] and target['room_id'] != session['room_id']
            )
            if not newer_room_live and grace_until > now_ts:
                db.execute("""UPDATE recording_sessions SET status='waiting_merge',binding=?,problem=NULL
                    WHERE target_id=? AND session_key=?""", (binding, *key))
                db.execute("""INSERT INTO session_merge_windows(target_id,session_key,room_id,grace_until,reopened_count,updated_at)
                    VALUES(?,?,?,?,COALESCE((SELECT reopened_count FROM session_reopens WHERE target_id=? AND session_key=?),0),?)
                    ON CONFLICT(target_id,session_key) DO UPDATE SET
                        room_id=excluded.room_id,
                        grace_until=excluded.grace_until,
                        updated_at=excluded.updated_at""",
                    (target_id, session_key, session['room_id'], grace_until, *key, now_ts))
                return

    # 静默期满或非自然结束：只要还有模拟器未合卷／未清源工作，就先进入 merging 等待合卷协程收尾。
    if pending_sim_merge:
        db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
        db.execute("""UPDATE recording_sessions SET status='merging',binding=?,problem=NULL
            WHERE target_id=? AND session_key=?""", (binding, *key))
        return

    switched = session['close_reason'] == 'live_session_changed'
    prior_submitted = prior_order(db, session)
    if binding:
        clips, problem = gather_posting_evidence(db, session, media_source, bypass_only=bypass_only)
    elif session["first_job_id"] is not None and (session['recording_directory'] or switched or prior_submitted):
        clips, problem = gather_evidence(db, session)
    else:
        clips, problem = None, None
    if switched and binding and not clear_boundary(db,session):
        problem = '已换场，未确认旧场下播' + ('。' + problem if problem else '')
    if prior_submitted:
        note = ('同房号原场次已提交投稿' if prior_submitted['task_id'] else '同房号原单已冻结') + '，补录片请人工核对投稿'
        problem = note + ('。' + problem if problem else '')
    if db.execute("SELECT 1 FROM session_choices WHERE target_id=? AND session_key=? AND arrangement_id IS NULL",
                  key).fetchone():
        binding,problem = None,None
    status = 'review' if problem else 'checking' if binding else 'only_record'
    db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
    db.execute("""UPDATE recording_sessions SET status=?,binding=?,evidence=?,problem=?
        WHERE target_id=? AND session_key=?""", (status, binding, json.dumps(clips), problem, *key))
