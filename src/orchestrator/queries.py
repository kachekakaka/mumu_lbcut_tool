"""控制台只读投影：一次响应一个 SQLite 快照，固定筛选与排序。"""
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import time

from src.companion.credentials import CredentialStore
from src.companion.config import DEFAULT_ITEMS, load_companion_config
from src.orchestrator.emulator_config import (
    DEFAULT_CAPTURE_BITRATE,
    DEFAULT_CAPTURE_FPS,
    DEFAULT_CAPTURE_RESOLUTION,
    load_emulator_config,
    resolve_capture_settings,
)
from src.orchestrator.storage import ACTIVE, NEEDS_FIX, ControlError
from src.orchestrator.reasons import reason_object
from src.orchestrator import recording_archive, recording_review
from . import quality_decisions
from .playback import finite_time, interrupted_playback

ACTIVE_SQL = "('pending','starting','running','stopping','needs_reconcile')"
TARGET_SQL = f"""SELECT t.*, COALESCE(cs.enabled,0) companion_enabled, cm.state companion_state,
 j.id active_job_id,j.status active_job_status,j.vmindex active_job_vmindex,j.error_reason active_job_error_reason,
 bi.name bound_instance_name,
 CASE WHEN t.bound_vmindex IS NULL THEN NULL
      WHEN bi.vmindex IS NULL OR bi.reason='not_discovered' THEN 'not_discovered'
      WHEN bi.status='reconcile' THEN 'reconcile'
      WHEN bi.enabled=0 THEN 'disabled'
      ELSE bi.status END bound_instance_status,
 COALESCE(os.enabled,0) origin_stream_enabled, COALESCE(os.min_tier,5) origin_stream_min_tier,
 COALESCE(os.max_tier,5) origin_stream_max_tier, o.state,o.actual_label,o.actual_resolution,
 o.reconnect_count,o.estimated_gap_sec,
 (SELECT count(*) FROM origin_stream_volumes v WHERE v.target_id=t.id AND v.session_key=t.session_key
  AND v.state='published') volume_count,
 (SELECT f.id FROM jobs f WHERE f.target_id=t.id AND f.session_key=t.session_key
  AND (f.status IN ('failed','needs_reconcile') OR (f.status IN ('finished','finished_with_warnings') AND f.stop_reason IS NULL)) ORDER BY f.ended_at DESC,f.id DESC LIMIT 1) last_failure_job_id,
 (t.record_session_key IS NOT NULL AND t.record_session_key=t.session_key) recording_intent,
 (t.suppressed_session IS NOT NULL AND t.suppressed_session=t.session_key) session_suppressed,
 CASE WHEN t.note LIKE 'needs_fix: %' THEN substr(t.note,12)
      WHEN t.trusted_status='live' AND t.suppressed_session IS NOT t.session_key
      THEN (SELECT reason FROM recording_blocks WHERE target_id=t.id) END needs_fix_reason
 FROM targets t LEFT JOIN companion_settings cs ON cs.target_id=t.id
 LEFT JOIN companion_sessions cm ON cm.target_id=t.id AND cm.session_key=t.session_key
 LEFT JOIN instances bi ON bi.vmindex=t.bound_vmindex
 LEFT JOIN origin_stream_settings os ON os.target_id=t.id
 LEFT JOIN origin_stream_sessions o ON o.target_id=t.id AND o.session_key=t.session_key
 LEFT JOIN jobs j ON j.target_id=t.id AND j.status IN {ACTIVE_SQL}"""
TARGET_VIEW = f"""WITH base AS ({TARGET_SQL}), targets_view AS (SELECT base.*,
 (base.trusted_status='live' AND base.session_suppressed) suppressed,
 lf.error_reason last_failure_reason, lf.ended_at failure_at,
 (base.trusted_status='live' AND base.recording_intent AND base.attempts>0 AND lf.ended_at IS NOT NULL
  AND NOT base.session_suppressed
  AND base.needs_fix_reason IS NULL
  AND COALESCE(base.active_job_status,'') NOT IN ('running','stopping','needs_reconcile')) is_retrying
 FROM base LEFT JOIN jobs lf ON lf.id=base.last_failure_job_id)
 SELECT * FROM targets_view"""
JOB_BASE_SQL = """SELECT j.*,t.nickname,t.raw target_raw
 FROM jobs j LEFT JOIN targets t ON t.id=j.target_id"""
SEGMENT_SQL = """SELECT s.*,q.ignored,q.effective_count,q.last_effective,j.target_id,j.session_key,j.recording_root,t.nickname,t.raw target_raw,f.detail archive_error,
 (s.status='finished' AND s.is_final=1 AND s.archive_state IN ('staged','published','archived') AND j.stop_reason='anchor_offline'
  AND tc.confirmed_at>=tc.first_ended) saved_offline_tail,
 terminal.payload terminal_event,measurement.payload measured_event,
 EXISTS(SELECT 1 FROM events other WHERE json_type(measurement.payload,'$.decoded_file')='array'
   AND other.job_id=s.job_id AND other.kind='segment_measured'
   AND json_extract(other.payload,'$.segment_index')=s.segment_index
   AND json_extract(other.payload,'$.run_id')=j.worker_run_id
   AND json_extract(other.payload,'$.file_path')=s.terminal_path
   AND json_extract(other.payload,'$.generation_id') IS json_extract(terminal.payload,'$.generation_id')
   AND json_type(other.payload,'$.decoded_file')='array'
   AND (json_extract(other.payload,'$.decoded_file')<>json_extract(measurement.payload,'$.decoded_file')
     OR abs(json_extract(other.payload,'$.duration_sec')-json_extract(measurement.payload,'$.duration_sec'))>0.001)
 ) measurement_conflict,
 COALESCE(s.started_at,s.created_at) sort_time, p.started_at playback_origin,p.job_id IS NULL legacy_clock,
 CASE WHEN r.confirmed=1 THEN r.resumed_index END resumed_index,r.last_failure retry_failure
 FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN targets t ON t.id=j.target_id
 LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index
 LEFT JOIN archive_file_errors f ON f.job_id=s.job_id AND f.segment_index=s.segment_index
 LEFT JOIN tail_room_checks tc ON tc.job_id=s.job_id
 LEFT JOIN segment_playback p ON p.job_id=s.job_id AND p.segment_index=s.segment_index
 LEFT JOIN segment_recoveries r ON r.job_id=s.job_id AND r.segment_index=s.segment_index
 LEFT JOIN events opening ON opening.rowid=(
   SELECT e.rowid FROM events e WHERE s.status IN ('aborted','tail_pending')
   AND e.job_id=s.job_id AND e.kind='segment_started'
   AND json_extract(e.payload,'$.segment_index')=s.segment_index
   AND json_extract(e.payload,'$.run_id') IS j.worker_run_id
   AND json_extract(e.payload,'$.file_path')=s.raw_path ORDER BY e.rowid LIMIT 1)
 LEFT JOIN events terminal ON terminal.rowid=(
   SELECT e.rowid FROM events e WHERE s.status IN ('aborted','tail_pending')
   AND e.job_id=s.job_id AND e.kind IN ('segment_aborted','segment_tail_candidate','segment_handed_off')
   AND (e.kind='segment_started' OR e.kind='segment_handed_off' OR e.kind='segment_aborted' OR e.kind='segment_measured' OR e.kind='segment_tail_candidate')
   AND json_extract(e.payload,'$.segment_index')=s.segment_index
   AND json_extract(e.payload,'$.run_id') IS j.worker_run_id
   AND json_extract(e.payload,'$.file_path')=s.terminal_path
   AND (json_extract(opening.payload,'$.generation_id') IS NULL OR
        json_extract(e.payload,'$.generation_id') IS json_extract(opening.payload,'$.generation_id'))
   AND (s.raw_path IS NULL OR s.raw_path=s.terminal_path) ORDER BY e.rowid LIMIT 1)
 LEFT JOIN events measurement ON measurement.rowid=(
   SELECT e.rowid FROM events e WHERE terminal.kind='segment_aborted'
   AND e.job_id=s.job_id AND e.kind='segment_measured'
   AND json_extract(e.payload,'$.segment_index')=s.segment_index
   AND json_extract(e.payload,'$.run_id')=j.worker_run_id
   AND json_extract(e.payload,'$.file_path')=s.terminal_path
   AND json_extract(e.payload,'$.generation_id') IS json_extract(terminal.payload,'$.generation_id')
   ORDER BY (json_type(e.payload,'$.decoded_file') IS 'array' OR json_type(e.payload,'$.validation_error') IS 'text') DESC,
            json_extract(e.payload,'$.event_seq') DESC,e.rowid DESC LIMIT 1)"""


def fields(row, names):
    return {name: row[name] for name in names.split(",")}


def target_object(row, emulator_cfg=None, companion_cfg=None):
    data = fields(row, "id,raw,nickname,created_at,updated_at,trusted_status,observed_status,observed_at,confirmed_at,auto_record,simulator_enabled,priority,bound_vmindex,bound_instance_name,bound_instance_status,companion_enabled,companion_state,room_id,anchor_uid,session_key,recording_intent,suppressed,needs_fix_reason,note,attempts,retry_at,is_retrying,last_failure_reason,active_job_id,active_job_status,active_job_vmindex,active_job_error_reason")
    data.update(fields(row, "origin_stream_enabled,origin_stream_min_tier,origin_stream_max_tier"))
    data["origin_stream"] = fields(row, "state,actual_label,actual_resolution,volume_count,reconnect_count,estimated_gap_sec") if row["state"] else None
    for key in ("auto_record", "simulator_enabled", "companion_enabled", "origin_stream_enabled", "recording_intent", "suppressed", "is_retrying"):
        data[key] = bool(data[key])
    data["priority"] = int(data["priority"])
    for key in ("observed_at", "confirmed_at"):
        data[key] = data[key] or None
    if emulator_cfg is not None:
        res_override = emulator_cfg.target_capture_resolution.get(row["id"])
        br_override = emulator_cfg.target_capture_bitrate.get(row["id"])
        fps_override = emulator_cfg.target_capture_fps.get(row["id"])
        eff_res, _, eff_br, eff_fps = resolve_capture_settings(emulator_cfg, row["id"])
    else:
        res_override, br_override, fps_override = None, None, None
        eff_res, eff_br, eff_fps = DEFAULT_CAPTURE_RESOLUTION, DEFAULT_CAPTURE_BITRATE, DEFAULT_CAPTURE_FPS
    data["simulator_resolution_override"] = res_override
    data["effective_simulator_resolution"] = eff_res
    data["simulator_bitrate_override"] = br_override
    data["effective_simulator_bitrate"] = eff_br
    data["simulator_fps_override"] = fps_override
    data["effective_simulator_fps"] = eff_fps
    if companion_cfg is not None:
        c_override = companion_cfg.target_items.get(row["id"])
        c_effective = companion_cfg.resolve_items(row["id"])
    else:
        c_override, c_effective = None, DEFAULT_ITEMS
    data["companion_items_override"] = c_override.to_dict() if c_override is not None else None
    data["effective_companion_items"] = c_effective.to_dict()
    data["companion_needs_login"] = c_effective.needs_login()
    data["needs_fix_reason"] = reason_object(data["needs_fix_reason"], "target_invalid")
    data["last_failure_reason"] = reason_object(data["last_failure_reason"])
    data["active_job_error_reason"] = reason_object(data["active_job_error_reason"])
    return data


def recovery_context(row, events_list):
    """摘要来自持久化事件，不从最终 cancelled 倒推中断原因。"""
    if not events_list:
        return None
    context = dict(trigger=reason_object(events_list[0].get("reason")), last_failure=None, outcome="recovering")
    failures = {"retry", "retry_picture", "page_changed", "budget_exhausted", "device_lost", "navigation_exhausted"}
    for event in events_list[1:]:
        kind, reason = event.get("event"), event.get("reason")
        if kind == "stall_healed":
            context["outcome"] = "recovered"
            if event.get("gap_sec") is not None:
                context.update(gap_sec=event["gap_sec"], gap_estimated=bool(event.get("gap_estimated")))
        elif kind == 'recovery_attempt_failed':
            context["last_failure"] = reason_object(reason)
        elif kind == "room_navigation":
            if reason == "cancelled":
                context["outcome"] = "cancelled"
            elif event.get("action") in failures and reason:
                context["last_failure"] = reason_object(reason)
                if event.get("action") == "navigation_exhausted":
                    context["outcome"] = "failed"
        elif kind in ("worker_stopped", "worker_failed") and context["outcome"] != "recovered":
            context["outcome"] = "cancelled" if reason in ("cancelled", "stop_requested") else "failed"
    if context["outcome"] == "recovering" and row["ended_at"] is not None:
        context["outcome"] = "failed"
    return context


def hydrate_jobs(db, raw_rows):
    """对已分页的少量任务批量聚合切片统计、归档错误与恢复上下文，避免逐行子查询退化。"""
    rows = [dict(r) for r in raw_rows]
    if not rows:
        return []
    job_ids = [r["id"] for r in rows]
    seg_stats: dict[str, tuple[float | None, int, int]] = {}
    publish_errors: dict[str, str] = {}
    stall_starts: dict[str, int] = {}
    recovery_events: dict[str, list[dict]] = {}
    for start in range(0, len(job_ids), 200):
        chunk = job_ids[start:start + 200]
        placeholders = ",".join("?" for _ in chunk)
        for s in db.execute(
            f"""SELECT job_id,
                       MIN(started_at) AS recording_started_at,
                       SUM(CASE WHEN status='finished' AND COALESCE(archive_state,'') NOT GLOB 'review*' THEN 1 ELSE 0 END) AS finished_segment_count,
                       SUM(CASE WHEN status='aborted' OR (status='finished' AND archive_state GLOB 'review*') THEN 1 ELSE 0 END) AS aborted_segment_count
                FROM segments WHERE job_id IN ({placeholders}) GROUP BY job_id""",
            chunk,
        ):
            seg_stats[s["job_id"]] = (
                s["recording_started_at"],
                int(s["finished_segment_count"] or 0),
                int(s["aborted_segment_count"] or 0),
            )
        for err in db.execute(
            f"SELECT job_id, segment_index, detail FROM archive_file_errors WHERE job_id IN ({placeholders}) ORDER BY job_id, segment_index",
            chunk,
        ):
            publish_errors.setdefault(err["job_id"], f"第 {err['segment_index']} 片归档失败：{err['detail']}")
        for st in db.execute(
            f"SELECT job_id, MAX(seq) AS start_seq FROM events WHERE job_id IN ({placeholders}) AND kind='stall_detected' GROUP BY job_id",
            chunk,
        ):
            stall_starts[st["job_id"]] = int(st["start_seq"])
    if stall_starts:
        stall_ids = list(stall_starts)
        for start in range(0, len(stall_ids), 200):
            chunk = stall_ids[start:start + 200]
            placeholders = ",".join("?" for _ in chunk)
            for ev in db.execute(
                f"""SELECT job_id, seq, payload FROM events
                    WHERE job_id IN ({placeholders})
                      AND kind IN ('stall_detected','stall_healed','room_navigation','recovery_attempt_failed','worker_stopped','worker_failed')
                    ORDER BY job_id, seq""",
                chunk,
            ):
                if ev["seq"] >= stall_starts[ev["job_id"]]:
                    recovery_events.setdefault(ev["job_id"], []).append(json.loads(ev["payload"]))
    result = []
    for row in rows:
        rec_start, fin_cnt, abort_cnt = seg_stats.get(row["id"], (None, 0, 0))
        row["recording_started_at"] = rec_start
        row["finished_segment_count"] = fin_cnt
        row["aborted_segment_count"] = abort_cnt
        row["publish_error"] = publish_errors.get(row["id"])
        row["_recovery_events"] = recovery_events.get(row["id"], [])
        result.append(job_object(row))
    return result


def job_object(row):
    data = fields(row, "id,target_id,nickname,target_raw,vmindex,status,created_at,started_at,recording_started_at,ended_at,exit_code,stop_reason,error_reason,finished_segment_count,aborted_segment_count,reconcile_requested")
    for key in ("stop_reason", "error_reason"):
        data[key] = reason_object(data[key])
    heartbeat = json.loads(row["heartbeat_json"] or "{}")
    for key in ("elapsed_sec", "fps", "room_identity_status", "room_identity_checked_at",
                "room_identity_confirmed_at", "room_identity_age_sec", "room_identity_stale", "room_identity_reason"):
        data[key] = heartbeat.get(key)
    data["heartbeat_at"] = heartbeat.get("timestamp")
    data["window_check_pending"] = row["status"] == "running" and heartbeat.get("window_check_pending") is True
    if row["status"] in ("starting", "running", "stopping") and heartbeat.get("wait_reason"):
        data.update(wait_reason=heartbeat["wait_reason"], wait_sec=heartbeat.get("wait_sec", 0),
                    wait_detail=heartbeat.get("wait_detail", ""))
    data["reconcile_requested"] = bool(data["reconcile_requested"])
    data["archive_problem"] = row["error_reason"] if row["status"] == "archive_failed" else row["publish_error"]
    data["recovery_context"] = recovery_context(row, row.get("_recovery_events") if isinstance(row, dict) else None)
    return data


def quality_flags(risks, origin=None, duration=None, approximate=False):
    result = []
    for risk in risks:
        suspected = finite_time(risk.get('suspected_start_time'))
        trigger = finite_time(risk.get('trigger_time', risk.get('timestamp')))
        item = dict(flag=risk.get('flag'), suspected_start_time=suspected, triggered_at=trigger)
        location = risk.get('position_kind')
        if location is not None:
            offset = finite_time(risk.get('offset_sec'))
            if (location in ('media', 'continued', 'trigger') and offset is not None and offset >= 0
                    and (location != 'continued' or offset == 0) and (duration is None or offset <= duration)):
                item.update(position_kind=location, offset_sec=offset)
            else:
                item.update(position_kind='unknown', offset_sec=None)
        elif suspected is not None and trigger is not None and trigger < suspected:
            item.update(position_kind='unknown', offset_sec=None)
        elif risk.get('continued') is True:
            item.update(position_kind='continued', offset_sec=None)
        else:
            for kind, stamp in [('start', suspected), ('trigger', trigger)]:
                if origin is None or stamp is None or stamp <= 0:
                    continue
                offset = stamp - origin
                if offset < 0 or (duration is not None and offset > duration) or (approximate and offset < 1):
                    continue
                item.update(position_kind=kind, offset_sec=offset)
                break
            else:
                item.update(position_kind='unknown', offset_sec=None)
        result.append(item)
    return result


def segment_object(row, db=None, *, verify_disk=True, check=None, preloaded_check=False):
    data = fields(row, "job_id,target_id,nickname,target_raw,segment_index,status,file_path,duration_sec,file_size_mb,is_final,reason,created_at,started_at,ended_at,updated_at")
    data["is_final"] = bool(data["is_final"])
    data["saved_offline_tail"] = bool(row["saved_offline_tail"])
    data["reason"] = reason_object(data["reason"])
    review = (row['archive_state'] or '').startswith('review') or row['archive_state'] == 'staged_review'
    if review and data["status"] == "finished":
        data.update(status="aborted", is_final=False)
    if row['status'] == 'tail_pending' and row['retry_failure']:
        data['retry_failure'] = reason_object(row['retry_failure'])
    if row["status"] in ("started", "tail_pending"):
        data["file_path"] = row["file_path"] or row["raw_path"]
    if row["archive_state"] == "staged":
        data["file_path"] = row["file_path"] or row["raw_path"]
        data["file_hint"] = "已暂存待合卷"
    elif row["archive_state"] == "staged_review":
        data["file_path"] = row["file_path"] or row["raw_path"] or row["terminal_path"]
        data["file_hint"] = "暂存待核对（停录合卷后落盘）"
    elif row["status"] in ("aborted", "finished") and not data["file_path"]:
        if row["raw_path"] or row["terminal_path"]:
            data["file_hint"] = "待归档" if row["archive_state"] in ("preparing", "pending", "published") else "待核对"
    if row["archive_state"] in recording_review.SAVED_STATES:
        data.update(file_path=row["archive_path"], file_hint="待核对原片")
    if row["archive_error"]:
        hint = "待核对原片保存待重试" if review else "待归档"
        data["file_hint"] = hint + "（" + row["archive_error"] + "）"
    origin = row['playback_origin']
    approximate = bool(row['legacy_clock'])
    if (approximate and row['status'] == 'finished' and row['started_at'] and row['ended_at']
            and row['duration_sec'] and abs(row['ended_at'] - row['started_at'] - row['duration_sec']) <= 3):
        origin = row['started_at']
    risks = quality_decisions.effective(row)
    if row['status'] in ('aborted', 'tail_pending'):
        terminal = json.loads(row['terminal_event'] or '{}')
        measured = json.loads(row['measured_event'] or 'null')
        data['interruption_reason'] = reason_object(terminal.get('interruption_reason') or terminal.get('reason'))
        data['playback_state'], data['playable_duration_sec'] = interrupted_playback(row, terminal, measured, verify_disk=verify_disk)
        if data['playback_state'] == 'failed':
            data['playback_error'] = (measured or {}).get('validation_error') or terminal.get('reason')
        generation = terminal.get('generation_id')
        risks = [r for r in risks if r.get('generation_id') in (None, generation)]
        if terminal.get('room_identity_status') in ('unconfirmed','mismatch') and not any(
                r.get('flag') in ('identity_unconfirmed','identity_mismatch') for r in risks):
            risks.append({'flag': 'identity_mismatch' if terminal['room_identity_status']=='mismatch' else 'identity_unconfirmed'})
    data["quality_flags"] = quality_flags(risks, origin, data.get('playable_duration_sec') or row['duration_sec'], approximate)
    if (row['resumed_index'] and row['status'] == 'aborted'
            and not (row['archive_state'] or '').startswith('review')
            and not any(r['flag'] in ('identity_unconfirmed','identity_mismatch') for r in data['quality_flags'])):
        data['resumed_index'] = row['resumed_index']
    if db is not None:
        from . import segment_checks, media_queue
        if not preloaded_check:
            check = segment_checks.get(db, (row["job_id"], row["segment_index"]))
        if check is None:
            return data
        history = segment_checks.history(db, check)
        phase = check["phase"]
        if history or phase:
            actions = []
            issue = None
            if history:
                check = segment_checks.historical_source(check, history)
                if verify_disk:
                    issue = media_queue.available(check)
                    if not issue:
                        actions.append("recheck")
                elif check.get("source") and check.get("source_id"):
                    actions.append("recheck")
            if phase in ("ready","running","retry","validated"):
                actions.append("mark-review")
                if check["origin"] == "automatic":
                    data["file_path"] = check["source"]
            if phase in ("staged", "archived"):
                if verify_disk:
                    issue = segment_checks.proof_error(db, check, archived=True)
                info_dec = json.loads(check["decoded"] or "{}")
                if phase == "staged" and info_dec.get("file_path"):
                    data["file_path"] = info_dec["file_path"]
                if row["status"] == "aborted":
                    terminal = json.loads(check["handoff"] or "{}")
                    if info_dec.get("identity") and info_dec.get("duration"):
                        state, duration = interrupted_playback(row, {},
                            dict(decoded_file=info_dec["identity"], duration_sec=info_dec["duration"]), verify_disk=verify_disk)
                        data.update(playback_state=state, playable_duration_sec=duration,
                                    interruption_reason=reason_object(terminal.get("interruption_reason")))
            elif phase and data.get("playback_state") == "failed":
                data.update(playback_error=None,playback_state="pending")
            if verify_disk and phase in ("ready","running","retry","validated","publishing","review"):
                issue = media_queue.available(check)
            if phase == "held" and not history and check["origin"] == "manual":
                if verify_disk:
                    issue = media_queue.available(check)
                if not issue:
                    data["file_path"] = check["source"]
            label = {"ready":"等待校验","running":"正在校验","retry":"等待复验",
                     "validated":"归档失败" if check["last_error"] else "等待暂存" if check["verdict"] else "等待尾片判定",
                     "publishing":"归档失败" if check["last_error"] else "正在处理",
                     "staged":"已暂存待合卷",
                     "review":"待核对","reviewing":"待核对",
                     "held":"暂存待核对" if row["archive_state"] == "staged_review" else "待核对",
                     "archived":"已归档"}.get(phase,"待核对")
            data["verification"] = dict(state=phase or "historical", label=label, actions=actions,
                version=check["version"] or 0, attempt=check["attempt"] or 0, attempted_at=check["attempted_at"],
                origin=check["origin"], next_at=check["due"] or None, source=check["source"], unavailable=issue,
                first=json.loads(check["first_error"] or "null"), latest=json.loads(check["last_error"] or "null"),
                cleanup=json.loads(check["cleanup_error"] or "null"), trace=json.loads(check["trace"] or "[]"),
                detail=check["detail"] or row["reason"], original_reason=check["original_reason"])
            info = json.loads(check["decoded"] or "{}")
            first = data["verification"]["first"] or {}
            recheck_reason = None
            if phase == "held" and not actions:
                if row["archive_state"] == "staged_review":
                    recheck_reason = "停录合卷落盘待核对原片后开放重新校验"
                else:
                    recheck_reason = issue or "缺少可重新校验的原件或仍在清理"
            data["verification"].update(
                has_audio=info.get("has_audio"),bounds=info.get("bounds"),warnings=info.get("warnings",[]),
                audio_action=info.get("audio_action"),preserve_reason=check["preserve_reason"],
                needs_attention=bool(check["last_error"] and first.get("at") and time.time()-first["at"]>=300),
                session_eligible=phase in ("staged", "archived") and not issue,
                single_eligible=False,
                identity_resolved=bool(phase in ("staged", "archived") and not issue and segment_checks.risk(check)),
                recheck_reason=recheck_reason)
            if check["first_error"]:
                previous = db.execute("""SELECT result FROM check_history WHERE job_id=? AND segment_index=?
                    AND json_type(result,'$.cleanup')='object' ORDER BY attempt DESC LIMIT 1""",
                    (row["job_id"], row["segment_index"])).fetchone()
                if previous:
                    data["verification"]["previous_cleanup"] = json.loads(previous[0])["cleanup"]
            if issue:
                data.update(file_hint=issue, file_path=None)
    return data


def command_object(row):
    data = fields(row, "id,request_id,kind,subject,status,error_code,message,created_at,started_at,finished_at")
    data["result"] = json.loads(row["result_json"]) if row["result_json"] else None
    return data


def page(db, sql, params, order, convert, limit, offset, now):
    total = db.execute(f"SELECT count(*) FROM ({sql})", params).fetchone()[0]
    items = [convert(r) for r in db.execute(sql + " ORDER BY " + order + " LIMIT ? OFFSET ?", (*params, limit, offset))]
    return dict(items=items, total=total, limit=limit, offset=offset, generated_at=now)


def segment_group_page(db, where, values, limit, offset, now, *, include_segments=True):
    # 先按任务分页并直接聚合轻摘要；折叠态传 include_segments=False 时跳过明细与核验预载。
    summary = """SELECT s.job_id,j.status,j.started_at,j.target_id,t.nickname,t.raw target_raw,
        MAX(COALESCE(s.started_at,s.created_at)) latest,
        COUNT(*) segment_count,
        SUM(CASE WHEN s.status='finished' AND COALESCE(s.archive_state,'') NOT GLOB 'review*' THEN 1 ELSE 0 END) finished_count,
        SUM(CASE WHEN s.status='aborted' OR (s.status='finished' AND s.archive_state GLOB 'review*') THEN 1 ELSE 0 END) aborted_count,
        MAX(CASE WHEN COALESCE(q.effective_count,COALESCE(s.risk_json,'[]')<>'[]')>0 THEN 1 ELSE 0 END) has_quality_flags
        FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN targets t ON t.id=j.target_id
        LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index"""

    def group(row):
        return dict(
            fields(row, "job_id,status,started_at,target_id,nickname,target_raw"),
            segment_count=int(row["segment_count"] or 0),
            finished_count=int(row["finished_count"] or 0),
            aborted_count=int(row["aborted_count"] or 0),
            has_quality_flags=bool(row["has_quality_flags"]),
            segments=[],
        )

    if not where:
        total = db.execute("SELECT count(DISTINCT job_id) FROM segments").fetchone()[0]
    else:
        total = db.execute(
            """SELECT count(DISTINCT s.job_id) FROM segments s JOIN jobs j ON j.id=s.job_id
               LEFT JOIN targets t ON t.id=j.target_id
               LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index""" + where,
            values,
        ).fetchone()[0]
    items = [group(r) for r in db.execute(
        summary + where + " GROUP BY s.job_id ORDER BY latest DESC,s.job_id DESC LIMIT ? OFFSET ?",
        (*values, limit, offset),
    )]
    result = dict(items=items, total=total, limit=limit, offset=offset, generated_at=now)
    groups = {item["job_id"]: item for item in result["items"]}
    if groups and include_segments:
        from . import segment_checks
        placeholders = ",".join("?" for _ in groups)
        sql = SEGMENT_SQL + where + (" AND " if where else " WHERE ")
        sql += f"s.job_id IN ({placeholders}) ORDER BY s.job_id,s.segment_index"
        seg_rows = db.execute(sql, (*values, *groups)).fetchall()
        checks = segment_checks.get_many(db, [(r["job_id"], r["segment_index"]) for r in seg_rows])
        for row in seg_rows:
            key = (row["job_id"], row["segment_index"])
            groups[row["job_id"]]["segments"].append(
                segment_object(row, db, verify_disk=False, check=checks.get(key), preloaded_check=True)
            )
    return result


class Queries:
    def __init__(self, store, clock=time.time):
        self.store, self.clock = store, clock

    def listing(self, kind, filters, limit=50, offset=0):
        conditions, values = [], []
        def condition(sql, value):
            conditions.append(sql)
            values.append(value)
        if kind == "targets":
            emulator_cfg = load_emulator_config(self.store.path.parent)
            companion_cfg = load_companion_config(self.store.path.parent)
            sql, order = TARGET_VIEW, "created_at DESC,id DESC"
            convert = lambda r: target_object(r, emulator_cfg, companion_cfg)
            conditions.append("enabled=1")
            for key in ("trusted_status", "auto_record"):
                if filters.get(key) is not None:
                    condition(key + "=?", filters[key])
            if filters.get("q") is not None:
                conditions.append("(instr(COALESCE(nickname,''),?)>0 OR instr(raw,?)>0)")
                values.extend([filters["q"]] * 2)
            if filters.get("has_notice") is not None:
                condition("(suppressed OR needs_fix_reason IS NOT NULL OR is_retrying)=?", filters["has_notice"])
        elif kind == "instances":
            sql = "SELECT i.*,j.target_id,t.nickname FROM instances i LEFT JOIN jobs j ON j.id=i.job_id LEFT JOIN targets t ON t.id=j.target_id"
            def instance_object(r):
                data = dict(
                    fields(r, "vmindex,name,status,enabled,douyin_logged_in,login_expired_at,job_id,updated_at,target_id,nickname"),
                    reason=reason_object(r["reason"]),
                    login_expired_reason=reason_object(r["login_expired_reason"]),
                )
                data["enabled"] = bool(data["enabled"])
                data["douyin_logged_in"] = bool(data["douyin_logged_in"])
                return data
            order, convert = "vmindex", instance_object
            if filters.get("status"):
                condition("i.status=?", filters["status"])
            if filters.get("enabled") is not None:
                condition("i.enabled=?", int(filters["enabled"]))
        elif kind == "jobs":
            sql, order, convert = JOB_BASE_SQL, "j.created_at DESC,j.id DESC", None
            conditions.append("j.status " + ("IN " if filters.get("active", True) else "NOT IN ") + ACTIVE_SQL)
            for key in ("target_id", "status"):
                if filters.get(key) is not None:
                    condition("j." + key + "=?", filters[key])
        else:
            sql, order = SEGMENT_SQL, "sort_time DESC,s.job_id DESC,s.segment_index DESC"
            convert = None
            for key in ("target_id", "job_id", "status"):
                if filters.get(key) is not None:
                    if key == "status" and filters[key] in ("finished", "aborted"):
                        condition("""(CASE WHEN s.status='finished' AND s.archive_state GLOB 'review*'
                            THEN 'aborted' ELSE s.status END)=?""", filters[key])
                    else:
                        condition(("j." if key == "target_id" else "s.") + key + "=?", filters[key])
            if filters.get("has_quality_flags") is not None:
                condition("(COALESCE(q.effective_count,COALESCE(s.risk_json,'[]')<>'[]')>0)=?", filters["has_quality_flags"])
        for key, op in (("from_time", ">="), ("to_time", "<")):
            if filters.get(key) is not None:
                condition(("j.created_at" if kind == "jobs" else "COALESCE(s.started_at,s.created_at)") + op + "?", filters[key])
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        with self.store.read_snapshot() as db:
            if kind == "jobs":
                total = db.execute("SELECT count(*) FROM jobs j" + where, values).fetchone()[0]
                raw_rows = db.execute(sql + where + " ORDER BY " + order + " LIMIT ? OFFSET ?", (*values, limit, offset)).fetchall()
                items = hydrate_jobs(db, raw_rows)
                return dict(items=items, total=total, limit=limit, offset=offset, generated_at=self.clock())
            if kind == "segment-groups":
                return segment_group_page(
                    db, where, values, limit, offset, self.clock(),
                    include_segments=bool(filters.get("include_segments", True)),
                )
            if kind == "segments":
                from . import segment_checks
                if not where:
                    total = db.execute("SELECT count(*) FROM segments").fetchone()[0]
                else:
                    total = db.execute(
                        """SELECT count(*) FROM segments s JOIN jobs j ON j.id=s.job_id
                           LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index""" + where,
                        values,
                    ).fetchone()[0]
                raw_rows = db.execute(sql + where + " ORDER BY " + order + " LIMIT ? OFFSET ?", (*values, limit, offset)).fetchall()
                checks = segment_checks.get_many(db, [(r["job_id"], r["segment_index"]) for r in raw_rows])
                items = [
                    segment_object(r, db, verify_disk=False, check=checks.get((r["job_id"], r["segment_index"])), preloaded_check=True)
                    for r in raw_rows
                ]
                return dict(items=items, total=total, limit=limit, offset=offset, generated_at=self.clock())
            return page(db, sql + where, values, order, convert, limit, offset, self.clock())

    def simulator_volume_groups(self, filters, limit=50, offset=0):
        """按场次 (target_id, session_key) 分页列出模拟器合卷成片与录中暂存分段。"""
        from . import segment_checks
        from .task_queries import simulator_volume_object

        with self.store.read_snapshot() as db:
            conds, values = [], []
            if filters.get("target_id"):
                conds.append("s.target_id=?")
                values.append(filters["target_id"])
            if filters.get("session_key"):
                conds.append("s.session_key=?")
                values.append(filters["session_key"])
            if filters.get("job_id"):
                conds.append("EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key AND j.id=?)")
                values.append(filters["job_id"])
            if filters.get("from_time") is not None:
                conds.append("s.started_at>=?")
                values.append(filters["from_time"])
            if filters.get("to_time") is not None:
                conds.append("s.started_at<?")
                values.append(filters["to_time"])

            state_filter = filters.get("state")
            if state_filter == "recording":
                conds.append(f"""(
                    EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key AND j.status IN {ACTIVE_SQL})
                    OR COALESCE(rs.status,'recording')='recording'
                )""")
            elif state_filter == "waiting_merge":
                conds.append("rs.status='waiting_merge'")
            elif state_filter == "merging":
                conds.append("""(
                    rs.status='merging'
                    OR EXISTS (SELECT 1 FROM simulator_volumes v WHERE v.target_id=s.target_id AND v.session_key=s.session_key
                               AND (v.state IN ('planned','preparing','deferred_space','retry_io','degraded')
                                    OR (v.state='published' AND v.sources_cleaned=0)))
                )""")
            elif state_filter == "completed":
                conds.append(f"""(
                    NOT EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key AND j.status IN {ACTIVE_SQL})
                    AND COALESCE(rs.status,'') NOT IN ('recording','waiting_merge','merging')
                    AND NOT EXISTS (SELECT 1 FROM simulator_volumes v WHERE v.target_id=s.target_id AND v.session_key=s.session_key
                                    AND (v.state IN ('planned','preparing','deferred_space','retry_io','degraded')
                                         OR (v.state='published' AND v.sources_cleaned=0)))
                )""")
            elif state_filter == "degraded":
                conds.append("""EXISTS (SELECT 1 FROM simulator_volumes v WHERE v.target_id=s.target_id AND v.session_key=s.session_key
                    AND (v.degraded_from_merge=1 OR v.state='degraded'))""")
            elif state_filter:
                conds.append("""EXISTS (SELECT 1 FROM simulator_volumes v WHERE v.target_id=s.target_id AND v.session_key=s.session_key
                    AND v.state=?)""")
                values.append(state_filter)

            if filters.get("has_quality_flags") is not None:
                hq_expr = """(
                    EXISTS (SELECT 1 FROM simulator_volumes v WHERE v.target_id=s.target_id AND v.session_key=s.session_key
                            AND COALESCE(v.quality_flags_json,'[]')<>'[]')
                    OR EXISTS (SELECT 1 FROM segments seg JOIN jobs j ON j.id=seg.job_id
                               LEFT JOIN segment_quality q ON q.job_id=seg.job_id AND q.segment_index=seg.segment_index
                               WHERE j.target_id=s.target_id AND j.session_key=s.session_key AND seg.volume_index IS NULL
                                 AND COALESCE(q.effective_count, COALESCE(seg.risk_json,'[]')<>'[]')>0)
                )"""
                conds.append(hq_expr if filters["has_quality_flags"] else f"NOT {hq_expr}")

            where = (" WHERE " + " AND ".join(conds)) if conds else ""
            sessions_cte = """WITH sim_sessions AS (
                SELECT target_id, session_key, MIN(started_at) AS started_at, MAX(updated_at) AS updated_at FROM (
                    SELECT j.target_id, j.session_key,
                           COALESCE(seg.started_at, seg.created_at, j.started_at, j.created_at) AS started_at,
                           COALESCE(seg.updated_at, j.ended_at, j.created_at) AS updated_at
                    FROM segments seg JOIN jobs j ON j.id=seg.job_id
                    UNION ALL
                    SELECT v.target_id, v.session_key,
                           COALESCE(v.published_at, 0) AS started_at,
                           COALESCE(v.published_at, 0) AS updated_at
                    FROM simulator_volumes v
                )
                GROUP BY target_id, session_key
            )"""
            base = """ FROM sim_sessions s
                LEFT JOIN recording_sessions rs ON rs.target_id=s.target_id AND rs.session_key=s.session_key
                LEFT JOIN session_merge_windows mw ON mw.target_id=s.target_id AND mw.session_key=s.session_key
                LEFT JOIN targets t ON t.id=s.target_id"""
            total = db.execute(f"{sessions_cte} SELECT COUNT(*) {base}{where}", values).fetchone()[0]
            group_rows = db.execute(
                f"""{sessions_cte}
                SELECT s.target_id, s.session_key,
                       COALESCE(rs.room_id, (SELECT j.room_id FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key ORDER BY j.created_at DESC LIMIT 1)) AS room_id,
                       COALESCE(t.nickname, rs.nickname) AS nickname, t.raw AS target_raw,
                       COALESCE(rs.started_at, NULLIF(s.started_at, 0), s.updated_at) AS started_at,
                       MAX(COALESCE(rs.started_at, 0), s.updated_at) AS updated_at,
                       rs.status AS rs_status, mw.grace_until AS merge_due_at
                {base}{where}
                ORDER BY COALESCE(rs.started_at, NULLIF(s.started_at, 0), s.updated_at) DESC, s.session_key DESC
                LIMIT ? OFFSET ?""",
                (*values, limit, offset),
            ).fetchall()

            keys = [(r["target_id"], r["session_key"]) for r in group_rows]
            vols_by_key: dict[tuple[str, str], list[dict]] = {k: [] for k in keys}
            jobs_by_key: dict[tuple[str, str], list[dict]] = {k: [] for k in keys}
            staged_by_key: dict[tuple[str, str], list[dict]] = {k: [] for k in keys}
            review_seg_keys: list[tuple[str, int]] = []
            staged_seg_rows: list = []

            if keys:
                ph = ",".join("(?,?)" for _ in keys)
                flat = [x for pair in keys for x in pair]
                vol_conds = [f"(v.target_id, v.session_key) IN (VALUES {ph})"]
                vol_vals = list(flat)
                if state_filter == "degraded":
                    vol_conds.append("(v.degraded_from_merge=1 OR v.state='degraded')")
                elif state_filter and state_filter not in ("recording", "waiting_merge", "merging", "completed"):
                    vol_conds.append("v.state=?")
                    vol_vals.append(state_filter)
                for v in db.execute(
                    f"""SELECT v.* FROM simulator_volumes v
                        WHERE {' AND '.join(vol_conds)}
                        ORDER BY v.target_id, v.session_key, v.volume_index ASC""",
                    vol_vals,
                ):
                    vd = dict(v)
                    vols_by_key[(vd["target_id"], vd["session_key"])].append(vd)
                    if vd["state"] == "review_saved":
                        manifest = json.loads(vd["source_manifest"] or "[]")
                        if manifest:
                            review_seg_keys.append((manifest[0]["job_id"], int(manifest[0]["segment_index"])))
                for j in db.execute(
                    f"""SELECT j.id, j.target_id, j.session_key, j.status
                        FROM jobs j
                        WHERE (j.target_id, j.session_key) IN (VALUES {ph})
                        ORDER BY j.created_at DESC, j.id DESC""",
                    flat,
                ):
                    jobs_by_key[(j["target_id"], j["session_key"])].append(dict(j))
                staged_seg_rows = list(db.execute(
                    SEGMENT_SQL + f" WHERE (j.target_id, j.session_key) IN (VALUES {ph}) AND s.volume_index IS NULL"
                    " ORDER BY COALESCE(p.started_at, s.started_at, s.created_at) ASC, s.job_id ASC, s.segment_index ASC",
                    flat,
                ))

            check_keys = list(dict.fromkeys([
                *review_seg_keys,
                *[(r["job_id"], r["segment_index"]) for r in staged_seg_rows],
            ]))
            checks = segment_checks.get_many(db, check_keys) if check_keys else {}
            staged_counts: dict[tuple[str, str], list[int]] = {k: [0, 0] for k in keys}
            for r in staged_seg_rows:
                pair = (r["target_id"], r["session_key"])
                if pair not in staged_by_key:
                    continue
                if r["archive_state"] == "staged":
                    staged_counts[pair][0] += 1
                elif r["archive_state"] == "staged_review":
                    staged_counts[pair][1] += 1
                seg_obj = segment_object(r, db, verify_disk=False, check=checks.get((r["job_id"], r["segment_index"])), preloaded_check=True)
                staged_by_key[pair].append(seg_obj)

            items = []
            for g in group_rows:
                key = (g["target_id"], g["session_key"])
                raw_vols = vols_by_key[key]
                sess_jobs = jobs_by_key[key]
                staged = staged_by_key[key]
                volumes = [simulator_volume_object(db, v, checks=checks) for v in raw_vols]
                has_active_job = any(j["status"] in ACTIVE for j in sess_jobs)
                pending_vols = sum(
                    1 for v in raw_vols
                    if v["state"] in ("planned", "preparing", "deferred_space", "retry_io", "degraded")
                    or (v["state"] == "published" and not v["sources_cleaned"])
                )
                rs_status = g["rs_status"]
                if has_active_job:
                    merge_state = "recording"
                elif rs_status == "waiting_merge":
                    merge_state = "waiting_merge"
                elif rs_status == "merging" or pending_vols > 0:
                    merge_state = "merging"
                elif rs_status == "recording" and staged:
                    merge_state = "recording"
                else:
                    merge_state = "completed"
                staged_ok, staged_rev = staged_counts[key]
                active_seg = max(0, len(staged) - staged_ok - staged_rev)
                has_qf = (
                    any(bool(v["quality_flags"]) for v in volumes)
                    or any(bool(seg["quality_flags"]) for seg in staged)
                )
                items.append(dict(
                    target_id=g["target_id"],
                    session_key=g["session_key"],
                    room_id=g["room_id"],
                    nickname=g["nickname"],
                    target_raw=g["target_raw"],
                    started_at=g["started_at"],
                    updated_at=g["updated_at"],
                    merge_state=merge_state,
                    merge_due_at=g["merge_due_at"] if merge_state == "waiting_merge" else None,
                    job_ids=[j["id"] for j in sess_jobs],
                    latest_job_id=sess_jobs[0]["id"] if sess_jobs else None,
                    latest_job_status=sess_jobs[0]["status"] if sess_jobs else None,
                    volume_count=len(volumes),
                    published_count=sum(1 for v in raw_vols if v["state"] == "published"),
                    review_count=sum(1 for v in raw_vols if v["state"] == "review_saved"),
                    degraded_count=sum(1 for v in raw_vols if v["degraded_from_merge"]),
                    pending_volume_count=pending_vols,
                    staged_count=staged_ok,
                    staged_review_count=staged_rev,
                    active_segment_count=active_seg,
                    has_quality_flags=has_qf,
                    volumes=volumes,
                    staged_segments=staged,
                ))
            return dict(items=items, total=total, limit=limit, offset=offset, generated_at=self.clock())

    def origin_volume_groups(self, filters, limit=50, offset=0):
        """按场次分页列出原始流分卷，供「切片」页「原始流分卷」页签只读展示与操作。"""
        with self.store.read_snapshot() as db:
            conds, values = [], []
            if filters.get("target_id"):
                conds.append("v.target_id=?")
                values.append(filters["target_id"])
            if filters.get("state"):
                conds.append("v.state=?")
                values.append(filters["state"])
            if filters.get("from_time") is not None:
                conds.append("COALESCE(v.published_at, s.started_at, s.updated_at)>=?")
                values.append(filters["from_time"])
            if filters.get("to_time") is not None:
                conds.append("COALESCE(v.published_at, s.started_at, s.updated_at)<?")
                values.append(filters["to_time"])
            where = (" WHERE " + " AND ".join(conds)) if conds else ""
            base = (
                " FROM origin_stream_volumes v"
                " JOIN origin_stream_sessions s ON s.target_id=v.target_id AND s.session_key=v.session_key"
                " LEFT JOIN targets t ON t.id=v.target_id"
                " LEFT JOIN recording_sessions rs ON rs.target_id=v.target_id AND rs.session_key=v.session_key"
            )
            total = db.execute(
                f"SELECT COUNT(*) FROM (SELECT 1 {base}{where} GROUP BY v.target_id, v.session_key)",
                values,
            ).fetchone()[0]
            group_rows = db.execute(
                f"""SELECT v.target_id, v.session_key, s.room_id, s.state AS session_state,
                    COALESCE(rs.started_at, s.started_at, s.updated_at) AS started_at,
                    s.updated_at, s.actual_label, s.actual_resolution, s.directory,
                    COALESCE(t.nickname, rs.nickname) AS nickname, t.raw AS target_raw,
                    COUNT(*) AS volume_count,
                    SUM(v.state='published' AND v.sources_cleaned=1 AND v.error_code IS NULL) AS published_count,
                    SUM(v.state='failed') AS failed_count
                    {base}{where}
                    GROUP BY v.target_id, v.session_key
                    ORDER BY COALESCE(rs.started_at, s.started_at, s.updated_at) DESC, v.session_key DESC
                    LIMIT ? OFFSET ?""",
                (*values, limit, offset),
            ).fetchall()
            from .task_queries import _volume_object

            vols_by_session: dict[tuple[str, str], list[dict]] = {}
            if group_rows:
                pair_placeholders = ",".join("(?,?)" for _ in group_rows)
                v_conds = [f"(v.target_id, v.session_key) IN (VALUES {pair_placeholders})"]
                v_vals = [item for g in group_rows for item in (g["target_id"], g["session_key"])]
                if filters.get("state"):
                    v_conds.append("v.state=?")
                    v_vals.append(filters["state"])
                for v in db.execute(
                    f"""SELECT v.* FROM origin_stream_volumes v
                        WHERE {' AND '.join(v_conds)}
                        ORDER BY v.target_id, v.session_key, v.volume_index""",
                    v_vals,
                ):
                    vols_by_session.setdefault((v["target_id"], v["session_key"]), []).append(dict(v))
            items = []
            for g in group_rows:
                volumes = []
                for v in vols_by_session.get((g["target_id"], g["session_key"]), ()):
                    vol_obj = _volume_object(v)
                    if not vol_obj["actual_label"]:
                        vol_obj["actual_label"] = g["actual_label"]
                    volumes.append(vol_obj)
                items.append(dict(
                    target_id=g["target_id"],
                    session_key=g["session_key"],
                    room_id=g["room_id"],
                    nickname=g["nickname"],
                    target_raw=g["target_raw"],
                    started_at=g["started_at"],
                    updated_at=g["updated_at"],
                    session_state=g["session_state"],
                    actual_label=g["actual_label"],
                    actual_resolution=g["actual_resolution"],
                    directory=g["directory"],
                    volume_count=g["volume_count"],
                    published_count=g["published_count"] or 0,
                    failed_count=g["failed_count"] or 0,
                    volumes=volumes,
                ))
            return dict(items=items, total=total, limit=limit, offset=offset, generated_at=self.clock())

    def tasks(self, filters, limit=50, offset=0):
        from .task_queries import list_tasks
        with self.store.read_snapshot() as db:
            return list_tasks(db, filters, limit=limit, offset=offset, now=self.clock())

    def task_detail(self, *, target_id=None, session_key=None, job_id=None):
        from .task_queries import get_task_detail
        with self.store.read_snapshot() as db:
            return get_task_detail(db, target_id=target_id, session_key=session_key, job_id=job_id)

    def command(self, key):
        with self.store.read_snapshot() as db:
            row = db.execute("SELECT * FROM commands WHERE id=?", (key,)).fetchone()
            if not row:
                raise ControlError("command_not_found", "命令不存在", 404)
            return command_object(row)

    def segment(self, job_id, segment_index):
        with self.store.read_snapshot() as db:
            row = db.execute(SEGMENT_SQL + " WHERE s.job_id=? AND s.segment_index=?", (job_id, segment_index)).fetchone()
            if not row:
                raise ControlError("segment_not_found", "切片记录不存在", 404)
            return segment_object(row, db)

    def job(self, key):
        with self.store.read_snapshot() as db:
            row = db.execute(JOB_BASE_SQL + " WHERE j.id=?", (key,)).fetchone()
            if not row:
                raise ControlError("job_not_found", "任务不存在", 404)
            data = hydrate_jobs(db, [row])[0]
            data["session_key"] = row["session_key"]
            retry = db.execute("SELECT since,due,attempts FROM job_rechecks WHERE job_id=?",(key,)).fetchone()
            data["automatic_retry"] = dict(retry,alert=self.clock()-retry["since"]>=300) if retry else None
            from . import session_ledger
            session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?",
                                 (row["target_id"],row["session_key"])).fetchone()
            data["posting_decision"] = session_ledger.manual_reason(db, session) if session else None
            data["account_expired"] = bool(db.execute(
                "SELECT 1 FROM events WHERE job_id=? AND kind='account_expired'", (key,)).fetchone())
            timing = db.execute("SELECT * FROM instance_waits WHERE job_id=?", (key,)).fetchone()
            if timing:
                data["instance_wait"] = dict(timing, seconds=(timing["first_media"]-timing["requested"]
                                             if timing["first_media"] is not None else None))
            data["file_progress"] = dict(db.execute("""SELECT
                count(*) FILTER (WHERE phase NOT IN ('archived','held')) AS pending,
                min(created) FILTER (WHERE phase NOT IN ('archived','held')) AS oldest,
                sum(COALESCE(json_extract(work_id,'$[2]'),0)) AS work_bytes,
                min(free_bytes) AS free_bytes, count(cleanup_error) AS cleanup
                FROM segment_checks WHERE job_id=?""", (key,)).fetchone())
            data["diagnostics"] = json.loads(row["heartbeat_json"] or "{}").get("diagnostics")
            comp_setting = db.execute("SELECT enabled FROM companion_settings WHERE target_id=?", (row["target_id"],)).fetchone()
            comp_session = db.execute(
                "SELECT * FROM companion_sessions WHERE target_id=? AND session_key=?",
                (row["target_id"], row["session_key"]),
            ).fetchone()
            comp_enabled = bool(comp_setting and comp_setting["enabled"])
            if comp_session or comp_enabled:
                last_error = None
                if comp_session and (comp_session["last_error_code"] or comp_session["last_error_detail"]):
                    if comp_session["last_error_code"]:
                        raw_err = (
                            f"{comp_session['last_error_code']}: {comp_session['last_error_detail']}"
                            if comp_session["last_error_detail"]
                            else comp_session["last_error_code"]
                        )
                        last_error = reason_object(raw_err)
                    else:
                        last_error = reason_object(comp_session["last_error_detail"])
                data["companion"] = dict(
                    enabled=comp_enabled,
                    state=comp_session["state"] if comp_session else "idle",
                    room_id=comp_session["room_id"] if comp_session else row["room_id"],
                    message_count=int(comp_session["message_count"]) if comp_session else 0,
                    thousand_updated_at=comp_session["thousand_updated_at"] if comp_session else None,
                    thousand_changes=int(comp_session["thousand_changes"]) if comp_session else 0,
                    audience34_updated_at=comp_session["audience34_updated_at"] if comp_session else None,
                    audience34_changes=int(comp_session["audience34_changes"]) if comp_session else 0,
                    gap_count=int(comp_session["gap_count"]) if comp_session else 0,
                    directory=comp_session["directory"] if comp_session else None,
                    last_error=last_error,
                )
            else:
                data["companion"] = None
            events = db.execute(
                "SELECT * FROM events WHERE job_id=? AND kind<>'heartbeat' AND kind NOT LIKE 'segment_%' ORDER BY received_at DESC,seq DESC LIMIT 50",
                (key,),
            )
            data["recent_events"] = []
            for event in events:
                payload = json.loads(event["payload"])
                item = {k: payload.get(k) for k in ("event_id", "event", "timestamp", "action", "reason", "phase", "attempt")}
                item["received_at"] = event["received_at"]
                item["reason"] = reason_object(item["reason"])
                if (payload.get('event') == 'capture_startup' and payload.get('action') == 'discarded'
                        and payload.get('room_identity_status') == 'unconfirmed' and payload.get('media_state') != 'empty'):
                    item['review_directory'] = payload.get('directory')
                data["recent_events"].append(item)
            return data

    def log(self, key, lines=200):
        self.job(key)
        root = (self.store.path.parent / "events").resolve()
        latest = self.store.row("SELECT MAX(attempt) AS n FROM launch_attempts WHERE job_id=?", (key,))["n"]
        # 历史任务只有任务号。按登记的尝试号构造文件名，绝不从请求或库中读取任意路径。
        name = f"{key}-{latest:04d}.log" if latest is not None else f"{key}.log"
        path = (root / name).resolve()
        if not path.is_relative_to(root):
            raise ControlError("invalid_log_path", "日志路径越界", 400)
        base = dict(job_id=key, available=False, text="", returned_lines=0, truncated=False, reason=None)
        try:
            with path.open("rb") as stream:
                size = stream.seek(0, 2)
                start = max(0, size - 1024 * 1024)
                stream.seek(start)
                raw = stream.read(1024 * 1024)
        except FileNotFoundError:
            base["reason"] = "任务尚未启动或日志尚未生成"
            return base
        except OSError as exc:
            raise ControlError("log_read_failed", "日志读取失败", 500) from exc
        text = raw.decode("utf-8", errors="replace")
        rows = text.splitlines(keepends=True)
        return dict(job_id=key, available=True, text="".join(rows[-lines:]), returned_lines=min(lines, len(rows)), truncated=start > 0 or len(rows) > lines, reason=None)

    def overview(self, limit=50, offset=0, *, system_alerts=()):
        now = self.clock()
        midnight = datetime.fromtimestamp(now, timezone(timedelta(hours=8))).replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        with self.store.read_snapshot() as db:
            instances = {state: 0 for state in ("idle", "busy", "booting", "offline", "reconcile")}
            jobs = {state: 0 for state in (*ACTIVE, "archive_failed", "finished", "finished_with_warnings", "failed", "cancelled")}
            instances.update({r[0]: r[1] for r in db.execute(
                "SELECT status,count(*) FROM instances WHERE enabled=1 OR status='reconcile' GROUP BY status")})
            jobs.update({r[0]: r[1] for r in db.execute("SELECT status,count(*) FROM jobs GROUP BY status")})
            today = db.execute("""SELECT count(*) FROM simulator_volumes WHERE state='published'
                AND published_at>=? AND published_at<?""",
                               (midnight, midnight + 86400)).fetchone()[0]
            # 告警先形成全部匹配项再统一分页，时间只取持久记录；使用专用轻查询避免全量复用重视图。
            alerts = []
            for t in db.execute(f"""WITH t_fail AS (
                    SELECT t.id, t.raw, t.nickname, t.trusted_status, t.attempts, t.retry_at, t.updated_at,
                           j.id active_job_id, j.status active_job_status,
                           (t.record_session_key IS NOT NULL AND t.record_session_key=t.session_key) recording_intent,
                           -- 仅用于底层排除已抑制场次不报重试告警，不对外暴露抑制展示态。
                           (t.suppressed_session IS NOT NULL AND t.suppressed_session=t.session_key) session_suppressed,
                           CASE WHEN t.note LIKE 'needs_fix: %' THEN substr(t.note,12)
                                WHEN t.trusted_status='live' AND t.suppressed_session IS NOT t.session_key
                                THEN (SELECT reason FROM recording_blocks WHERE target_id=t.id) END needs_fix_reason,
                           (SELECT f.id FROM jobs f WHERE f.target_id=t.id AND f.session_key=t.session_key
                            AND (f.status IN ('failed','needs_reconcile') OR (f.status IN ('finished','finished_with_warnings') AND f.stop_reason IS NULL))
                            ORDER BY f.ended_at DESC,f.id DESC LIMIT 1) last_failure_job_id,
                           (SELECT COALESCE(ended_at,created_at) FROM jobs f WHERE f.target_id=t.id AND f.exit_code=9 ORDER BY ended_at DESC,id DESC LIMIT 1) fix_at
                    FROM targets t
                    LEFT JOIN jobs j ON j.target_id=t.id AND j.status IN {ACTIVE_SQL}
                    WHERE t.enabled=1
                      AND (t.attempts>0 OR t.note LIKE 'needs_fix: %'
                           OR EXISTS (SELECT 1 FROM recording_blocks rb WHERE rb.target_id=t.id))
                )
                SELECT t_fail.*, lf.error_reason last_failure_reason, lf.ended_at failure_at,
                       (t_fail.trusted_status='live' AND t_fail.recording_intent AND t_fail.attempts>0 AND lf.ended_at IS NOT NULL AND NOT t_fail.session_suppressed
                        AND t_fail.needs_fix_reason IS NULL
                        AND COALESCE(t_fail.active_job_status,'') NOT IN ('running','stopping','needs_reconcile')) is_retrying
                FROM t_fail LEFT JOIN jobs lf ON lf.id=t_fail.last_failure_job_id"""):
                for kind, message in (("retrying", t["last_failure_reason"] or "retrying"), ("needs_fix", t["needs_fix_reason"])):
                    if (kind == "retrying" and t["is_retrying"]) or (kind == "needs_fix" and message):
                        stamp = t["fix_at"] if kind == "needs_fix" else t["failure_at"]
                        alerts.append(dict(type=kind, object_type="target", target_id=t["id"], nickname=t["nickname"], target_raw=t["raw"], job_id=t["active_job_id"], segment_index=None,
                                           reason=reason_object(message, "target_invalid" if kind == "needs_fix" else "unspecified"), attempts=t["attempts"] if kind == "retrying" else None,
                                           retry_at=t["retry_at"] if kind == "retrying" else None, timestamp=stamp or t["updated_at"]))
            for j in db.execute("""WITH abnormal_jobs AS (
                    SELECT id FROM jobs WHERE status IN ('needs_reconcile','archive_failed')
                    UNION
                    SELECT DISTINCT job_id AS id FROM archive_file_errors
                )
                SELECT j.id, j.target_id, j.status, j.error_reason, j.ended_at, j.created_at,
                    t.nickname, t.raw target_raw,
                    (SELECT '第 '||f.segment_index||' 片归档失败：'||f.detail FROM archive_file_errors f
                     WHERE f.job_id=j.id ORDER BY f.segment_index LIMIT 1) publish_error
                    FROM abnormal_jobs aj JOIN jobs j ON j.id=aj.id LEFT JOIN targets t ON t.id=j.target_id"""):
                kind = "needs_reconcile" if j["status"] == "needs_reconcile" else "archive_failed"
                alerts.append(dict(type=kind, object_type="job", target_id=j["target_id"], nickname=j["nickname"], target_raw=j["target_raw"], job_id=j["id"], segment_index=None,
                                   reason=reason_object(j["publish_error"] or j["error_reason"] or kind), attempts=None, retry_at=None, timestamp=j["ended_at"] or j["created_at"]))
            for s in db.execute("""SELECT s.job_id, s.segment_index, s.status, s.reason, s.risk_json, s.ended_at, s.updated_at,
                    q.ignored, q.effective_count, q.last_effective,
                    j.target_id, t.nickname, t.raw target_raw
                    FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN targets t ON t.id=j.target_id
                    LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index
                    WHERE s.updated_at>=?""", (now - 86400,)):
                risks = s["effective_count"]
                risk_time = s["last_effective"] or 0
                if risks is None:
                    risks = quality_decisions.effective(s)
                    times = [finite_time(r.get("timestamp")) for r in risks]
                    risk_time = max((stamp if stamp is not None else s["updated_at"] for stamp in times), default=0)
                for kind, stamp, message in (("segment_quality", risk_time, "segment_quality"), ("segment_aborted", s["ended_at"] or 0, s["reason"] or "segment_aborted")):
                    if stamp < now - 86400 or (kind == "segment_quality" and not risks) or (kind == "segment_aborted" and s["status"] != "aborted"):
                        continue
                    alerts.append(dict(type=kind, object_type="segment", target_id=s["target_id"], nickname=s["nickname"], target_raw=s["target_raw"], job_id=s["job_id"], segment_index=s["segment_index"],
                                       reason=reason_object(message), attempts=None, retry_at=None, timestamp=stamp))
            cred_status = CredentialStore(self.store.path.parent).public_status()
            cred_state = cred_status["state"]
            if cred_state == "invalid":
                alerts.append(dict(
                    type="companion_credential_invalid",
                    object_type="companion",
                    target_id=None,
                    nickname=cred_status.get("nickname"),
                    target_raw=None,
                    job_id=None,
                    segment_index=None,
                    reason=reason_object(cred_status.get("last_error") or "credential_invalid", "credential_invalid"),
                    attempts=None,
                    retry_at=None,
                    timestamp=cred_status.get("verified_at") or now,
                ))
            for c in db.execute(f"""SELECT cs.*, t.nickname, t.raw target_raw, j.id active_job_id
                    FROM companion_sessions cs
                    JOIN targets t ON t.id=cs.target_id
                    LEFT JOIN jobs j ON j.target_id=t.id AND j.session_key=cs.session_key AND j.status IN {ACTIVE_SQL}
                    WHERE t.enabled=1 AND t.trusted_status='live' AND t.session_key=cs.session_key
                      AND cs.state IN ('credential_invalid','collecting_guest','rate_limited','reconnecting')"""):
                if (
                    c["state"] in ("credential_invalid", "collecting_guest")
                    and cred_state == "invalid"
                    and c["last_error_code"] == "credential_invalid"
                ):
                    continue
                alert_type = {
                    "credential_invalid": "companion_credential_invalid",
                    "collecting_guest": "companion_credential_invalid",
                    "rate_limited": "companion_rate_limited",
                    "reconnecting": "companion_disconnected",
                }[c["state"]]
                err_text = (
                    f"{c['last_error_code']}: {c['last_error_detail']}"
                    if c["last_error_code"] and c["last_error_detail"]
                    else (c["last_error_code"] or c["last_error_detail"] or alert_type)
                )
                alerts.append(dict(
                    type=alert_type,
                    object_type="target",
                    target_id=c["target_id"],
                    session_key=c["session_key"],
                    nickname=c["nickname"],
                    target_raw=c["target_raw"],
                    job_id=c["active_job_id"],
                    segment_index=None,
                    reason=reason_object(err_text, alert_type),
                    attempts=None,
                    retry_at=None,
                    timestamp=c["updated_at"] or now,
                ))
            for inst in db.execute("SELECT vmindex,name,login_expired_at,login_expired_reason FROM instances WHERE login_expired_at IS NOT NULL"):
                label = f"{inst['name']} (#{inst['vmindex']})" if inst["name"] else f"#{inst['vmindex']}"
                alerts.append(dict(
                    type="instance_login_expired",
                    object_type="instance",
                    target_id=None,
                    nickname=label,
                    target_raw=None,
                    job_id=None,
                    segment_index=None,
                    reason=reason_object(inst["login_expired_reason"] or "emulator_account_expired"),
                    attempts=None,
                    retry_at=None,
                    timestamp=inst["login_expired_at"],
                ))
            for v in db.execute("""SELECT v.target_id, v.session_key, v.volume_index, v.state, v.error_code,
                    v.error_detail, v.io_attempts, v.retry_at, v.published_at,
                    t.nickname, t.raw target_raw, s.updated_at session_updated_at
                    FROM origin_stream_volumes v
                    LEFT JOIN targets t ON t.id=v.target_id
                    LEFT JOIN origin_stream_sessions s ON s.target_id=v.target_id AND s.session_key=v.session_key
                    WHERE v.state='failed'
                       OR v.error_code='sources_cleanup_anomaly'
                       OR COALESCE(v.error_detail,'') LIKE '%work_cleanup_pending%'"""):
                has_cleanup_issue = (
                    v["error_code"] == "sources_cleanup_anomaly"
                    or "work_cleanup_pending" in (v["error_detail"] or "")
                )
                alert_type = "origin_volume_failed" if v["state"] == "failed" else "origin_volume_cleanup"
                code_text = v["error_code"] or ("work_cleanup_pending" if has_cleanup_issue else "origin_volume_failed")
                err_text = f"{code_text}: {v['error_detail']}" if v["error_detail"] else code_text
                alerts.append(dict(
                    type=alert_type,
                    object_type="origin_volume",
                    target_id=v["target_id"],
                    session_key=v["session_key"],
                    nickname=v["nickname"],
                    target_raw=v["target_raw"],
                    job_id=None,
                    segment_index=v["volume_index"],
                    reason=reason_object(err_text, alert_type),
                    attempts=v["io_attempts"] if v["state"] == "retry_io" else None,
                    retry_at=v["retry_at"] if v["state"] == "retry_io" else None,
                    timestamp=v["published_at"] or v["session_updated_at"] or now,
                ))
            for sv in db.execute("""SELECT v.target_id, v.session_key, v.volume_index, v.state,
                    v.degraded_from_merge, v.error_code, v.error_detail, v.io_attempts, v.retry_at, v.published_at,
                    t.nickname, t.raw target_raw, COALESCE(v.updated_at, rs.started_at) session_ts
                    FROM simulator_volumes v
                    LEFT JOIN targets t ON t.id=v.target_id
                    LEFT JOIN recording_sessions rs ON rs.target_id=v.target_id AND rs.session_key=v.session_key
                    WHERE (v.degraded_from_merge=1 AND COALESCE(v.published_at,0)>=?)
                       OR (v.state='review_saved' AND COALESCE(v.published_at,0)>=?)
                       OR v.state='deferred_space'
                       OR v.error_code IN ('sources_cleanup_anomaly','sources_cleanup_retry')
                       OR COALESCE(v.error_detail,'') LIKE '%work_cleanup_pending%'""", (now - 86400, now - 86400)):
                has_cleanup = (
                    sv["error_code"] in ("sources_cleanup_anomaly", "sources_cleanup_retry")
                    or "work_cleanup_pending" in (sv["error_detail"] or "")
                )
                if sv["state"] == "deferred_space":
                    alert_type = "simulator_volume_deferred_space"
                    code_text = sv["error_code"] or "disk_full"
                elif has_cleanup:
                    alert_type = "simulator_volume_cleanup"
                    code_text = sv["error_code"] or "work_cleanup_pending"
                elif sv["state"] == "review_saved":
                    alert_type = "simulator_volume_review"
                    code_text = sv["error_code"] or "validation_failed"
                else:
                    alert_type = "simulator_volume_degraded"
                    code_text = sv["error_code"] or "degraded_from_merge"
                err_text = f"{code_text}: {sv['error_detail']}" if sv["error_detail"] else code_text
                alerts.append(dict(
                    type=alert_type,
                    object_type="simulator_volume",
                    target_id=sv["target_id"],
                    session_key=sv["session_key"],
                    nickname=sv["nickname"],
                    target_raw=sv["target_raw"],
                    job_id=None,
                    segment_index=sv["volume_index"],
                    reason=reason_object(err_text, alert_type),
                    attempts=sv["io_attempts"] if sv["state"] in ("retry_io", "deferred_space") else None,
                    retry_at=sv["retry_at"] if sv["state"] in ("retry_io", "deferred_space") else None,
                    timestamp=sv["published_at"] or sv["session_ts"] or now,
                ))
            if system_alerts:
                alerts.extend(system_alerts)
            alerts.sort(key=lambda a: (a["timestamp"], a["type"], a["target_id"] or "", a["job_id"] or "", a["segment_index"] or 0), reverse=True)
            return dict(instance_counts=instances, job_counts=jobs, recording_count=jobs["running"], pending_count=jobs["pending"], today_finished_segments=today,
                        statistics_timezone="Asia/Shanghai", generated_at=now,
                        companion_credential_state=cred_state,
                        alerts=dict(items=alerts[offset:offset + limit], total=len(alerts), limit=limit, offset=offset, generated_at=now))
