"""开录资料、正常收尾和自动投稿意图。调用方负责调度库事务。"""

import json
import time


SCHEMA = """
CREATE TABLE IF NOT EXISTS posting_settings (
 target_id TEXT PRIMARY KEY REFERENCES targets(id), enabled INTEGER NOT NULL, binding TEXT
);
CREATE TABLE IF NOT EXISTS recording_admissions (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), room_id TEXT NOT NULL, anchor_uid TEXT NOT NULL,
 nickname TEXT, web_rid TEXT NOT NULL, observed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS recording_sessions (
 target_id TEXT NOT NULL REFERENCES targets(id), session_key TEXT NOT NULL,
 first_job_id TEXT NOT NULL REFERENCES jobs(id), started_at REAL NOT NULL,
 room_id TEXT NOT NULL, anchor_uid TEXT NOT NULL, nickname TEXT, web_rid TEXT NOT NULL,
 title TEXT, title_observed_at REAL, title_step TEXT NOT NULL, title_deadline REAL,
 close_reason TEXT, status TEXT NOT NULL DEFAULT 'recording', stopped INTEGER NOT NULL DEFAULT 0,
 binding TEXT, evidence TEXT, recording_root TEXT, recording_directory TEXT,
 problem TEXT, retry_at REAL NOT NULL DEFAULT 0,
 arrangement_id TEXT REFERENCES deliveries(id),
 PRIMARY KEY(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS recording_sessions_status ON recording_sessions(status, started_at);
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
"""


def first_segment(db, job_id, stamp, now, replay):
    db.execute("""INSERT OR IGNORE INTO recording_sessions
        (target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,
         title_step,title_deadline,close_reason)
        SELECT j.target_id,j.session_key,j.id,?,a.room_id,a.anchor_uid,a.nickname,a.web_rid,?,?,
            CASE WHEN j.stop_reason IN ('manual_stop','anchor_offline') THEN j.stop_reason
                 WHEN ending.reason IS NOT NULL THEN ending.reason
                 WHEN j.stop_reason='live_session_changed' THEN j.stop_reason
                 WHEN t.session_key=j.session_key AND t.trusted_status='ended' THEN 'anchor_offline' END
        FROM jobs j JOIN recording_admissions a ON a.job_id=j.id JOIN targets t ON t.id=j.target_id
        LEFT JOIN job_session_endings ending ON ending.job_id=j.id
        WHERE j.id=?""", (stamp, 'opening_done' if replay else 'opening_wait', now + 30, job_id))
    db.execute("DELETE FROM job_session_endings WHERE job_id=?", (job_id,))


def gather_evidence(db, session):
    """按任务首片及台账次序排列，验证完整性和 Worker 记录的身份。"""
    jobs = list(db.execute("""SELECT j.*,a.anchor_uid,a.room_id AS admitted_room
        FROM jobs j LEFT JOIN recording_admissions a ON a.job_id=j.id
        WHERE j.target_id=? AND j.session_key=?
        ORDER BY (SELECT MIN(s.session_index) FROM segments s WHERE s.job_id=j.id) NULLS LAST,
            (SELECT MIN(s.started_at) FROM segments s WHERE s.job_id=j.id) NULLS LAST, j.rowid""",
                           (session['target_id'], session['session_key'])))
    issues, clips, paths = [], [], set()
    previous = None
    for job in jobs:
        job_id = job['id']
        segments = list(db.execute("SELECT * FROM segments WHERE job_id=? ORDER BY segment_index", (job_id,)))
        if not segments and job['status'] == 'cancelled':
            continue
        if not job['collection_complete']:
            issues.append(f"任务 {job_id} 的 Worker 事件未收齐")
        proof = {}
        for row in db.execute("""SELECT kind,payload FROM events WHERE job_id=?
                AND kind IN ('segment_started','segment_finished','segment_tail_candidate') ORDER BY rowid""", (job_id,)):
            event = json.loads(row['payload'])
            if event.get('run_id') == job['worker_run_id']:
                proof.setdefault((event['segment_index'], row['kind']), []).append(event)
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
            if (clip['archive_state'] or '').startswith('review'):
                issues.append(f"{label} 待核对（{clip['reason'] or '原片需人工回看'}）")
            elif clip['status'] != 'finished' or not clip['file_path']:
                issues.append(f"{label} 未正常封口（{clip['reason'] or clip['status']}）")
            risks = json.loads(clip['risk_json'] or '[]')
            endings = proof.get((index, 'segment_finished'), [])
            if not endings and clip['is_final'] and clip['status'] == 'finished' and clip['archive_state'] == 'archived':
                # 下播尾片的封口证据是原候选事件。片号相同但来源文件或采集轮次不同不能借用。
                generation = opening.get('generation_id')
                path = opening.get('file_path')
                if type(generation) is int and generation > 0 and path and path == clip['raw_path'] == clip['terminal_path']:
                    candidates = [e for e in proof.get((index, 'segment_tail_candidate'), [])
                                  if type(e.get('generation_id')) is int and e['generation_id'] == generation
                                  and e.get('file_path') == path]
                    if len(candidates) == 1:
                        endings = candidates
            states = [e.get('room_identity_status') for group in (openings, endings) for e in group or [{}]]
            if (job['admitted_room'], job['anchor_uid']) != (session['room_id'], session['anchor_uid']) or (
                any(state != 'verified' for state in states)
                or any(risk.get('flag') in ('identity_unconfirmed', 'identity_mismatch') for risk in risks)
            ):
                reason = '录错房' if 'mismatch' in states or any(r.get('flag') == 'identity_mismatch' for r in risks) else '身份未核实'
                issues.append(f"{label} {reason}")
            if clip['file_path'] and clip['file_path'] in paths:
                issues.append(f"{label} 与其他切片共用同一个文件")
            paths.add(clip['file_path'])
            clips.append({k: clip[k] for k in ('job_id', 'segment_index', 'file_path', 'started_at', 'session_index')}
                         | {'risks': risks})
    if not clips:
        issues.append('本场没有正式成片')
    return clips, '；'.join(issues) or None


def promote_merge_window(db, target_id, session_key, *, now=None):
    """合场静默期满或观测到新 room_id 时，复核条件并将 waiting_merge 推进至 checking / review / only_record。"""
    key = (target_id, session_key)
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session or session['status'] != 'waiting_merge':
        db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
        return
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
        AND status IN ('pending','starting','running','stopping','needs_reconcile','archive_failed')""",
                  key).fetchone():
        return
    if db.execute("""SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
        WHERE j.target_id=? AND j.session_key=? AND s.archive_state IN
        ('preparing','pending','published','review_preparing','review_pending','review_published') LIMIT 1""",
                  key).fetchone():
        return
    db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
    setting = db.execute("SELECT enabled FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
    if session['stopped'] or not session['binding'] or not (setting and setting['enabled']):
        db.execute("UPDATE recording_sessions SET status='only_record',binding=NULL WHERE target_id=? AND session_key=?",
                   key)
        return
    clips, problem = gather_evidence(db, session)
    status = 'review' if problem else 'checking'
    db.execute("""UPDATE recording_sessions SET status=?,evidence=?,problem=?
        WHERE target_id=? AND session_key=?""", (status, json.dumps(clips), problem, *key))


def close_session(db, target_id, session_key, reason=None, *, now=None, merge_grace_sec=300):
    key = (target_id, session_key)
    if reason:
        saved = db.execute("""UPDATE recording_sessions SET close_reason=COALESCE(close_reason,?)
            WHERE target_id=? AND session_key=?""", (reason, *key))
        if not saved.rowcount:
            # 首片未到且任务另有停录原因时，分别保留场次的结束依据与任务的故障原因。
            db.execute("""INSERT OR IGNORE INTO job_session_endings SELECT j.id,? FROM jobs j
                JOIN recording_admissions a ON a.job_id=j.id WHERE j.target_id=? AND j.session_key=?
                AND j.status IN ('starting','running','stopping','needs_reconcile','archive_failed')
                AND COALESCE(j.stop_reason,'') NOT IN ('manual_stop','anchor_offline','live_session_changed')""",
                       (reason, *key))
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session or session['status'] not in ('recording', 'waiting_archive') or not session['close_reason']:
        return
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
        AND status IN ('pending','starting','running','stopping','needs_reconcile')""", key).fetchone():
        return
    setting = db.execute("SELECT * FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
    binding = (session['binding'] if session['status'] == 'waiting_archive' else setting['binding']
               if setting and setting['enabled'] else None)
    if session['stopped']:
        binding = None
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND status='archive_failed'
        UNION ALL SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
        WHERE j.target_id=? AND j.session_key=? AND s.archive_state IN
        ('preparing','pending','published','review_preparing','review_pending','review_published') LIMIT 1""",
                  (*key, *key)).fetchone():
        db.execute("""UPDATE recording_sessions SET status='waiting_archive',binding=?
            WHERE target_id=? AND session_key=?""", (binding, *key))
        return
    switched = session['close_reason'] == 'live_session_changed'
    prior_submitted = db.execute("""SELECT 1 FROM recording_sessions
        WHERE target_id=? AND room_id=? AND session_key<>?
          AND (arrangement_id IS NOT NULL OR status IN ('checking','pending','delivered','review'))
        LIMIT 1""", (target_id, session['room_id'], session_key)).fetchone()
    clips, problem = gather_evidence(db, session) if binding or session['recording_directory'] or switched or prior_submitted else (None, None)
    if switched and binding:
        problem = '已换场，未确认旧场下播' + ('。' + problem if problem else '')
    if prior_submitted:
        note = '同房号原场次已提交投稿，续录段已归入同目录待人工核对'
        problem = note + ('。' + problem if problem else '')
    if not problem and binding and session['close_reason'] == 'anchor_offline' and merge_grace_sec and merge_grace_sec > 0:
        target = db.execute("SELECT trusted_status, room_id FROM targets WHERE id=?", (target_id,)).fetchone()
        newer_room_live = bool(
            target and target['trusted_status'] == 'live'
            and target['room_id'] and target['room_id'] != session['room_id']
        )
        if not newer_room_live:
            now_ts = time.time() if now is None else now
            grace_until = now_ts + merge_grace_sec
            db.execute("""UPDATE recording_sessions SET status='waiting_merge',binding=?,evidence=?,problem=NULL
                WHERE target_id=? AND session_key=?""", (binding, json.dumps(clips), *key))
            db.execute("""INSERT INTO session_merge_windows(target_id,session_key,room_id,grace_until,reopened_count,updated_at)
                VALUES(?,?,?,?,0,?)
                ON CONFLICT(target_id,session_key) DO UPDATE SET
                    room_id=excluded.room_id,
                    grace_until=excluded.grace_until,
                    updated_at=excluded.updated_at""",
                (target_id, session_key, session['room_id'], grace_until, now_ts))
            return
    status = 'review' if problem else 'checking' if binding else 'only_record'
    db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", key)
    db.execute("""UPDATE recording_sessions SET status=?,binding=?,evidence=?,problem=?
        WHERE target_id=? AND session_key=?""", (status, binding, json.dumps(clips), problem, *key))
