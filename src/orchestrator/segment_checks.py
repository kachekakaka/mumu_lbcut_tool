"""交接、人工决定及媒体裁决。只在调用方事务内读写台账，不访问录像盘。"""
import json
import math
from pathlib import Path

from . import quality_decisions, recording_archive, recording_tail, session_ledger

SCHEMA = quality_decisions.SCHEMA + """
CREATE TABLE IF NOT EXISTS segment_checks(
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, run_id TEXT NOT NULL, generation INTEGER NOT NULL,
 origin TEXT NOT NULL, source TEXT NOT NULL, source_id TEXT, handoff TEXT NOT NULL,
 phase TEXT NOT NULL, verdict TEXT, detail TEXT, attempt INTEGER DEFAULT 0, version INTEGER DEFAULT 1,
 due REAL DEFAULT 0, attempted_at REAL, first_error TEXT, last_error TEXT, trace TEXT, process TEXT,
 work TEXT, work_id TEXT, decoded TEXT, result_at REAL, cleanup_error TEXT, cleanup_at REAL,
 free_bytes INTEGER, created REAL NOT NULL, original_reason TEXT, publish_path TEXT,
 PRIMARY KEY(job_id,segment_index), FOREIGN KEY(job_id,segment_index) REFERENCES segments(job_id,segment_index)
);
CREATE INDEX IF NOT EXISTS checks_due ON segment_checks(phase,due) WHERE due IS NOT NULL;
CREATE TABLE IF NOT EXISTS media_progress(
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, checkpoint TEXT, preserve_reason TEXT,
 PRIMARY KEY(job_id,segment_index), FOREIGN KEY(job_id,segment_index) REFERENCES segment_checks(job_id,segment_index)
);
CREATE TABLE IF NOT EXISTS archive_times(
 job_id TEXT, segment_index INTEGER, completed REAL NOT NULL, PRIMARY KEY(job_id,segment_index)
);
CREATE TABLE IF NOT EXISTS posting_decisions(
 anchor_uid TEXT, room_id TEXT, job_id TEXT, segment_index INTEGER, session_index INTEGER,
 reason TEXT, decided REAL, PRIMARY KEY(job_id,segment_index)
);
CREATE INDEX IF NOT EXISTS posting_decisions_room ON posting_decisions(anchor_uid,room_id,session_index);
CREATE TABLE IF NOT EXISTS check_history(
 job_id TEXT, segment_index INTEGER, attempt INTEGER, result TEXT, recorded REAL,
 PRIMARY KEY(job_id,segment_index,attempt)
);
"""

ROW_PREFIX = """SELECT s.*,j.id,j.recording_root,j.worker_run_id,j.room_id,j.session_key,j.target_id,
 j.status job_status,j.collection_complete,j.stop_reason,a.anchor_uid,r.recording_directory,r.recording_root session_root,
 q.ignored,q.effective_count,q.last_effective,r.room_id session_room,r.anchor_uid session_uid,c.phase,c.origin,c.version,c.source,c.source_id,c.handoff,
 c.verdict,c.detail,c.attempt,c.attempted_at,c.first_error,c.last_error,c.trace,c.process,c.work,c.work_id,
 c.decoded,c.cleanup_error,c.cleanup_at,c.due,c.free_bytes,c.generation,c.run_id,c.created,c.original_reason,
 c.result_at,c.publish_path,f.detail archive_error,m.checkpoint,m.preserve_reason
 FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN recording_admissions a ON a.job_id=j.id
 LEFT JOIN recording_sessions r ON r.target_id=j.target_id AND r.session_key=j.session_key
 LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
 LEFT JOIN segment_quality q ON q.job_id=s.job_id AND q.segment_index=s.segment_index
 LEFT JOIN media_progress m ON m.job_id=s.job_id AND m.segment_index=s.segment_index
 LEFT JOIN archive_file_errors f ON f.job_id=s.job_id AND f.segment_index=s.segment_index"""

ROW = ROW_PREFIX + " WHERE s.job_id=? AND s.segment_index=?"


def get(db, key):
    row = db.execute(ROW, key).fetchone()
    return dict(row) if row else None


def get_many(db, keys):
    """按任务批量读取核验投影，消除列表页逐片 N+1 查询。"""
    wanted = set(keys)
    if not wanted:
        return {}
    job_ids = list({job_id for job_id, _ in wanted})
    result = {}
    for start in range(0, len(job_ids), 200):
        chunk = job_ids[start:start + 200]
        placeholders = ",".join("?" for _ in chunk)
        for row in db.execute(f"{ROW_PREFIX} WHERE s.job_id IN ({placeholders})", chunk):
            key = (row["job_id"], row["segment_index"])
            if key in wanted:
                result[key] = dict(row)
    return result


def events(db, key):
    return [json.loads(r[0]) for r in db.execute("""SELECT payload FROM events WHERE job_id=?
        AND json_extract(payload,'$.segment_index')=? AND kind IN ('segment_started','segment_handed_off',
        'segment_aborted','segment_finished','segment_tail_candidate','segment_measured') ORDER BY rowid""", key)]


def risk(row):
    return any(r.get("flag") in ("identity_unconfirmed", "identity_mismatch")
               for r in json.loads(row["risk_json"] or "[]"))


AWAIT_IDENTITY = "等待本轮身份复核"


def _offline_end(db, row, sample, end, complete):
    """只解释最后一次在下播附近来不及完成的观察，不改变媒体覆盖裁决。"""
    if not complete or row["stop_reason"] != "anchor_offline":
        return False
    check = db.execute("SELECT * FROM tail_room_checks WHERE job_id=?", (row["job_id"],)).fetchone()
    if not check or not check["first_ended"] or not check["confirmed_at"]:
        return False
    when = sample.get("sample_finished_at")
    last = (end.get("tail") or {}).get("last_media_at") or end.get("timestamp")
    if (end.get("interruption_reason") not in (None,"","video_frozen","file_progress_stalled","recovered_tail")
            or not when or not last or not (sample["prior_confirmed_at"] <= when <= check["confirmed_at"]
            and check["first_ended"] <= check["confirmed_at"] and last >= sample["prior_confirmed_at"]
            and (when >= check["first_ended"] or abs(when-last) <= 30)
            and (not check["last_live"] or check["last_live"] <= check["first_ended"]))):
        return False
    return not db.execute("""SELECT 1 FROM segments WHERE job_id=? AND segment_index>?
        UNION ALL SELECT 1 FROM events WHERE job_id=? AND kind='capture_session'
        AND json_extract(payload,'$.action')='started' AND json_extract(payload,'$.generation_id')>? LIMIT 1""",
        (row["job_id"], row["segment_index"], row["job_id"], row["generation"])).fetchone()


def identity_error(db, row, start, end, complete=None):
    """按同一运行、代次和风险编号解释警告。迟到或跨片时只读有序事件，不改原始状态。"""
    risks = [r for r in json.loads(row["risk_json"] or "[]")
             if r.get("flag") in ("identity_unconfirmed","identity_mismatch")]
    edges = [start, end]
    if end["event"] == "segment_handed_off":
        edges.append(end.get("start_identity") or {})
    if any(e.get("room_identity_status") == "mismatch" for e in edges) or any(
            r["flag"] == "identity_mismatch" for r in risks):
        return "确认录错房"
    if end.get("interruption_reason") == "runtime_left_live_page":
        return "已离开直播间，画面身份未确认"
    uncertain = any(e.get("room_identity_status") != "verified" or e.get("room_identity_stale") for e in edges)
    # 观察与切片告警可能分批到达，片内已接受的异 UID 不能因缺少标记而漏判。
    conflict = db.execute("""SELECT payload FROM events WHERE job_id=? AND kind='room_identity_check'
        AND json_extract(payload,'$.run_id')=? AND json_extract(payload,'$.generation_id')=?
        AND json_extract(payload,'$.accepted')=1 AND json_extract(payload,'$.action')!='discarded'
        AND json_extract(payload,'$.sample_status')='mismatch'
        AND json_extract(payload,'$.event_seq') BETWEEN ? AND ? LIMIT 1""",
        (row["job_id"],row["run_id"],row["generation"],start["event_seq"],end["event_seq"])).fetchone()
    if conflict:
        observed = json.loads(conflict[0])
        return ("曾读到其他主播" if observed.get("observed_anchor_uid") not in (None,row["anchor_uid"])
                else "曾读到其他场次")
    if not risks and not uncertain:
        return None
    waiting = row["job_status"] in ("starting","running","stopping","needs_reconcile") and complete is None
    missing = AWAIT_IDENTITY if waiting else "画面身份未确认"
    if not risks or any(r.get("generation_id") != row["generation"] or
            type(r.get("identity_risk_number")) is not int for r in risks):
        return missing
    groups = {r["identity_risk_number"]: [] for r in risks}
    stopped_at = None
    for record in db.execute("""SELECT payload, kind FROM events WHERE job_id=? AND kind IN ('room_identity_check','capture_session')
            AND json_extract(payload,'$.run_id')=? AND json_extract(payload,'$.generation_id')=?
            ORDER BY json_extract(payload,'$.event_seq')""", (row["job_id"], row["run_id"], row["generation"])):
        e = json.loads(record[0])
        if record[1] == "capture_session":
            if e.get("action") == "stopped":
                stopped_at = e.get("capture_stopped_at")
            continue
        number = e.get("identity_risk_number")
        if not e.get("accepted") or number not in groups or e.get("action") == "discarded":
            continue
        # 只排除有停采边界且此后才发起的准入观察。跨片或迟到的运行期证据仍归原风险。
        started = e.get("sample_started_at")
        if (e.get("continuous") is False and type(stopped_at) in (int, float)
                and type(started) in (int, float) and 0 < stopped_at <= started < math.inf):
            continue
        if (e.get("expected_room_id"), e.get("expected_anchor_uid")) != (row["room_id"], row["anchor_uid"]):
            return "身份观察与准入目标冲突"
        if e.get("sample_status") == "mismatch":
            if e.get("observed_anchor_uid") and e["observed_anchor_uid"] != row["anchor_uid"]:
                return "曾读到其他主播"
            return "曾读到其他场次"
        groups[number].append(e)
    spans = []
    for samples in groups.values():
        if not samples or samples[0].get("action") != "suspect":
            return missing
        first = samples[0]
        if not first.get("prior_confirmed_at") or not all(s.get("continuous") for s in samples):
            return missing
        if samples[-1].get("action") != "recovered":
            if _offline_end(db, row, first, end, row["collection_complete"] if complete is None else complete):
                spans.append((first["event_seq"],end["event_seq"]))
                continue
            return missing
        one, two = samples[-2:]
        if (one.get("action") != "sample" or not one.get("probe_id") or not two.get("probe_id")
                or one["probe_id"] == two.get("probe_id")
                or any(s.get("sample_status") != "verified" or (s.get("observed_room_id"),
                    s.get("observed_anchor_uid")) != (row["room_id"], row["anchor_uid"]) for s in (one,two))):
            return missing
        times = [first.get("sample_finished_mono"), one.get("sample_started_mono"), one.get("sample_finished_mono"),
                 two.get("sample_started_mono"), two.get("sample_finished_mono")]
        if (not all(type(t) in (float,int) and math.isfinite(t) for t in times) or sorted(times) != times
                or times[4] - times[0] > 30 or times[4] - times[3] > 5 or times[2] - times[1] > 5):
            return "身份复核超时或时序冲突"
        spans.append((first["event_seq"],two["event_seq"]))
    for edge in edges:
        if edge.get("room_identity_status") == "verified" and not edge.get("room_identity_stale"):
            continue
        seq = end["event_seq"] if edge is end else start["event_seq"]
        if edge.get("room_identity_status") not in ("verified","unconfirmed") or not any(
                before <= seq <= after for before,after in spans):
            return missing
    return None


def proof_error(db, row, *, archived=False, complete=None):
    key = row["job_id"], row["segment_index"]
    proof = events(db, key)
    starts = [e for e in proof if e["event"] == "segment_started"]
    ends = [e for e in proof if e["event"] not in ("segment_started", "segment_measured")]
    if len(starts) != 1 or len(ends) != 1:
        return "缺少唯一开片和封口记录"
    start, end = starts[0], ends[0]
    if (row["run_id"] != row["worker_run_id"] or row["room_id"] != row["session_room"]
            or not row["anchor_uid"] or row["anchor_uid"] != row["session_uid"]
            or not row["raw_path"] or row["raw_path"] != row["terminal_path"]
            or any(e.get("job_id") != key[0] or e.get("run_id") != row["run_id"]
                   or e.get("generation_id") != row["generation"] or e.get("file_path") != row["raw_path"]
                   for e in proof) or start.get("event_seq", 0) >= end.get("event_seq", 0)):
        return "采集轮次、开片路径或原片归属冲突"
    problem = identity_error(db, row, start, end, complete)
    source_id = json.loads(row["source_id"] or "null")
    if end["event"] == "segment_handed_off":
        if (end.get("source_identity") != source_id or not source_id or not end.get("start_identity")
                or end != json.loads(row["handoff"])):
            return "交接与原件身份不符"
        if row["verdict"] == "finished" and not end.get("closed"):
            return "缺少正常封口证据"
    elif end["event"] != "segment_aborted" or row["origin"] != "manual":
        return "切片终态冲突"
    if (any(e.get("decoded_file") and e["decoded_file"] != source_id for e in proof)
            or len([e for e in proof if e["event"] == "segment_measured"]) > 1):
        return "原片测量证据冲突"
    if archived:
        result = json.loads(row["decoded"] or "{}")
        if (row["phase"] != "archived" or row["archive_state"] != "archived"
                or row["verdict"] != row["status"] or not result.get("identity")
                or result["identity"] != json.loads(row["archive_identity"] or "null")
                or result["duration"] != row["duration_sec"] or row["file_path"] != row["archive_path"]
                or row["publish_path"] != row["archive_path"]):
            return "缺少对应成片的解码和归档记录"
    return problem


def publication_error(db, row):
    if row["origin"] != "salvage":
        return proof_error(db, row)
    if (row["verdict"] != "aborted" or row["raw_path"] != row["terminal_path"]
            or row["source"] != row["raw_path"] or risk(row)
            or any(e["event"] != "segment_started" or e.get("run_id") != row["run_id"]
                   or e.get("generation_id", row["generation"]) != row["generation"]
                   or e.get("file_path") != row["raw_path"] for e in events(db, (row["job_id"],row["segment_index"])))):
        return "抢救原片的归属或终态冲突"


def receive(db, job, idx, old, event, stamp):
    key = (job, idx)
    start = [e for e in events(db, key) if e["event"] == "segment_started"]
    if (event["event"] != "segment_handed_off" or not old or old["status"] != "started"
            or not old["session_index"] or not old["started"] or len(start) != 1
            or old["raw_path"] != event.get("file_path") or start[0].get("run_id") != event.get("run_id")
            or start[0].get("generation_id") != event.get("generation_id")
            or start[0].get("event_seq", 0) >= event.get("event_seq", 0)):
        recording_archive.hold(db, *key, "切片交接与开片或终态冲突")
        db.execute("UPDATE segments SET status='conflicted',is_final=0 WHERE job_id=? AND segment_index=?", key)
        db.execute("""UPDATE segment_checks SET phase='held',version=version+1,
                    due=CASE WHEN work IS NOT NULL AND publish_path IS NULL THEN COALESCE(due,0) ELSE NULL END
                    WHERE job_id=? AND segment_index=?""", key)
        db.execute("""UPDATE jobs SET collection_complete=0,status='failed',error_reason='segment_terminal_conflict'
                    WHERE id=? AND status IN ('finished','finished_with_warnings')""", (job,))
        quality_decisions.recompute(db, *key)
        return
    reason = event.get("interruption_reason")
    verdict = None if event.get("tail") else "aborted" if reason or not event["closed"] else "finished"
    source_id = event.get("source_identity")
    db.execute("""INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,
        handoff,phase,verdict,detail,created,original_reason) VALUES(?,?,?,?,'automatic',?,?,?,'ready',?,?,?,?)""",
        (*key, event["run_id"], event["generation_id"], event["file_path"],
         json.dumps(source_id) if source_id else None, json.dumps(event), verdict, reason, stamp, reason))
    db.execute("""UPDATE segments SET status='handed_off',terminal_path=?,ended_at=?,archive_state='checking',
        is_final=?,reason='正在等待媒体校验' WHERE job_id=? AND segment_index=?""",
        (event["file_path"], stamp, int(bool(event.get("is_final"))), *key))
    if event.get("tail"):
        recording_tail.record_resume(db, job, event, stamp)


def settle_tails(db, job_id, matching, complete, scan_interval=30):
    job = db.execute("SELECT stop_reason FROM jobs WHERE id=?", (job_id,)).fetchone()
    check = db.execute("SELECT * FROM tail_room_checks WHERE job_id=?", (job_id,)).fetchone()
    for item in list(db.execute("SELECT * FROM segment_checks WHERE job_id=? AND verdict IS NULL", (job_id,))):
        key = (job_id, item["segment_index"])
        event = json.loads(item["handoff"])
        tail = event.get("tail") or {}
        row = get(db, key)
        later = db.execute("SELECT 1 FROM segments WHERE job_id=? AND segment_index>?", key).fetchone()
        resumed = db.execute("""SELECT 1 FROM segment_recoveries WHERE job_id=? AND segment_index=?
            AND resumed_index IS NOT NULL AND generation_id>?""", (*key, item["generation"])).fetchone()
        final = (complete and not later and not resumed and job["stop_reason"] == "anchor_offline"
                 and tail.get("reason") in ("video_frozen", "file_progress_stalled", "recovered_tail")
                 and not recording_tail.may_have_later_media(matching, item["generation"])
                 and event.get("closed") and not proof_error(db, row, complete=complete) and recording_tail.near_end(tail, check))
        if final and tail["reason"] == "video_frozen":
            quality_decisions.covered(db, key, event, check, scan_interval)
        if resumed and not proof_error(db, row):
            db.execute("UPDATE segment_recoveries SET confirmed=1 WHERE job_id=? AND segment_index=?", key)
        detail = ("尾片覆盖下播" if final else "中断片，末尾可能漏录" if not later and not resumed
                  and job["stop_reason"] == "anchor_offline" else "中断片") + "，最后有效媒体 " + (
            recording_tail.display_time(tail.get("last_media_at"))) + "，确认下播 " + (
            recording_tail.display_time(check["confirmed_at"] if check else None))
        db.execute("""UPDATE segment_checks SET verdict=?,original_reason=?,detail=?,
            due=CASE WHEN phase='validated' THEN 0 ELSE due END WHERE job_id=? AND segment_index=?""",
            ("finished" if final else "aborted", detail, detail, *key))
        db.execute("UPDATE segments SET is_final=? WHERE job_id=? AND segment_index=?", (int(final), *key))
    db.execute("UPDATE segment_checks SET due=0 WHERE job_id=? AND phase IN ('validated','publishing') AND detail=?",
               (job_id, AWAIT_IDENTITY))


def history(db, row):
    """历史原件仅认已有失败与登记身份。后续同代开片能证明前一片正常轮转。"""
    if not row or row["status"] != "aborted" or not row["session_index"]:
        return
    if row["archive_state"] not in ("review_saved", "review") or row["job_status"] not in (
            "finished", "failed", "finished_with_warnings"):
        return
    key = row["job_id"], row["segment_index"]
    if row["phase"]:
        if (row["phase"] != "held" or row["work"] or row["publish_path"] or not row["source_id"]
                or row["origin"] == "salvage" or (row["archive_state"] == "review_saved" and not row["archive_identity"])
                or row["archive_identity"] and json.loads(row["source_id"]) != json.loads(row["archive_identity"])):
            return
        event = json.loads(row["handoff"])
        if event.get("event") != "segment_handed_off" or event.get("source_identity") != json.loads(row["source_id"]):
            return
        path = row["archive_path"] if row["archive_state"] == "review_saved" else row["raw_path"]
        if path:
            verdict = "finished" if event["closed"] and not event.get("interruption_reason") else "aborted"
            if event.get("tail"):
                verdict = "finished" if row["verdict"] == "finished" else "aborted"
            return path,event,verdict
        return
    if not row["archive_identity"]:
        return
    ends = [e for e in events(db, key) if e["event"] == "segment_aborted"]
    if len(ends) != 1 or not str(ends[0].get("reason")).startswith("validation_"):
        return
    end = ends[0]
    if (end.get("run_id") != row["worker_run_id"] or type(end.get("generation_id")) is not int
            or end.get("file_path") != row["raw_path"] or row["raw_path"] != row["terminal_path"]):
        return
    path = row["archive_path"] if row["archive_state"] == "review_saved" else row["raw_path"]
    if not path:
        return
    next_piece = db.execute("""SELECT 1 FROM events WHERE job_id=? AND kind='segment_started'
        AND json_extract(payload,'$.segment_index')=? AND json_extract(payload,'$.run_id')=?
        AND json_extract(payload,'$.generation_id')=? AND json_extract(payload,'$.event_seq')<?""",
        (key[0], key[1]+1, end["run_id"], end["generation_id"], end.get("event_seq"))).fetchone()
    interrupted = (end.get("interruption_reason") not in (None, "", end["reason"])
                   or end.get("recovery_attempt_failed"))
    verdict = ("aborted" if interrupted else "finished" if row["collection_complete"] and
               (end.get("closed") is True or end.get("closed") is None and next_piece) else "review")
    return path, end, verdict


def historical_source(row, old):
    source, event, _ = old
    return dict(row, source=source, source_id=row["source_id"] or row["archive_identity"], origin="manual",
                run_id=event["run_id"], generation=event["generation_id"])


def decision(db, row, reason, now):
    db.execute("""INSERT OR IGNORE INTO posting_decisions VALUES(?,?,?,?,?,?,?)""",
               (row["anchor_uid"], row["room_id"], row["job_id"], row["segment_index"],
                row["session_index"], reason, now))
    for other in list(db.execute("""SELECT target_id,session_key FROM recording_sessions
            WHERE anchor_uid=? AND room_id=? AND arrangement_id IS NULL""", (row["anchor_uid"], row["room_id"]))):
        session_ledger.invalidate_check(db, tuple(other))
    db.execute("""UPDATE recording_sessions SET problem=?,status=CASE WHEN status IN
        ('checking','waiting_merge','only_record') THEN 'review' ELSE status END
        WHERE anchor_uid=? AND room_id=? AND arrangement_id IS NULL""",
        (session_ledger.manual_reason(db, row), row["anchor_uid"], row["room_id"]))


def control(db, op, job, payload, now=None):
    from .storage import ControlError
    key = job, payload["segment_index"]
    row = get(db, key)
    if not row:
        raise ControlError("segment_not_found", "切片不存在", 404)
    old = history(db, row) if op == "recheck" else None
    if ((row["version"] or 0) != payload["version"] or (op == "recheck" and not old)
            or (op == "mark-review" and row["phase"] not in ("ready", "running", "retry", "validated"))):
        raise ControlError("segment_changed", "切片状态已变化，请刷新后核对")
    if now is None:
        return
    if old:
        source, end, verdict = old
        if row["phase"] == "held":
            db.execute("UPDATE media_progress SET checkpoint=NULL WHERE job_id=? AND segment_index=?",key)
            db.execute("""UPDATE segment_checks SET source=?,origin='manual',phase='ready',verdict=?,version=version+1,
                due=0,last_error=NULL,cleanup_at=NULL,decoded=NULL,detail='正在重新校验原件'
                WHERE job_id=? AND segment_index=?""",(source,verdict,*key))
            decision(db,row,"手动复验原件",now)
        else:
            db.execute("""INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,
                handoff,phase,verdict,created,original_reason,first_error) VALUES(?,?,?,?,'manual',?,?,?,'ready',?,?,?,?)""",
                (*key, end["run_id"], end["generation_id"], source, row["archive_identity"], json.dumps(end),
                 verdict, now, row["reason"], json.dumps(dict(stage="历史校验", detail=end["reason"], at=end.get("timestamp")))))
        session_ledger.invalidate_check(db, (row["target_id"], row["session_key"]))
    else:
        db.execute("""UPDATE segment_checks SET phase='review',version=version+1,due=0,
            verdict='review',detail='已转待核对，原片待归档' WHERE job_id=? AND segment_index=?""", key)
        db.execute("""UPDATE segments SET status='aborted',is_final=0,reason='已转待核对，原片待归档'
            WHERE job_id=? AND segment_index=?""", key)
        decision(db, row, "人工转为待核对", now)
    quality_decisions.recompute(db, *key)
    return dict(job_id=job, segment_index=key[1], outcome="registered")
