"""记录同场查房的实际返回时间。Worker 的有序事件收齐后再定冻结末片。"""
from datetime import datetime
import json
import math

from . import recording_archive

TAIL_STALL_REASONS = frozenset({'video_frozen', 'file_progress_stalled', 'player_video_stalled'})
TAIL_ELIGIBLE_REASONS = TAIL_STALL_REASONS | {'recovered_tail'}
OFFLINE_TAIL_SUPPRESS_REASONS = frozenset({'video_frozen', 'player_video_stalled'})


SCHEMA = """
CREATE TABLE IF NOT EXISTS tail_room_checks (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), last_live REAL, first_ended REAL,
 confirmed_at REAL, confirmed_mono REAL
);
CREATE TABLE IF NOT EXISTS segment_recoveries (
 job_id TEXT NOT NULL REFERENCES jobs(id), segment_index INTEGER NOT NULL,
 resumed_index INTEGER, generation_id INTEGER, last_failure TEXT, confirmed INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(job_id,segment_index)
);
CREATE TABLE IF NOT EXISTS segment_playback (
 job_id TEXT NOT NULL REFERENCES jobs(id), segment_index INTEGER NOT NULL,
 started_at REAL, PRIMARY KEY(job_id,segment_index)
);
"""


def observe(db, meta, room, completed, mono, interval):
    job = db.execute("""SELECT j.id,j.room_id,a.anchor_uid FROM jobs j
        LEFT JOIN recording_admissions a ON a.job_id=j.id
        WHERE j.target_id=? AND j.session_key=? AND j.status='running' AND j.stop_reason IS NULL""",
        (meta['target_id'], meta['session_key'])).fetchone()
    if job is None:
        return
    key = job['id']
    status = room.status.value
    if (room.room_id and room.room_id != job['room_id'] or
            room.anchor_uid and job['anchor_uid'] and room.anchor_uid != job['anchor_uid']):
        status = 'unknown'
    db.execute("INSERT OR IGNORE INTO tail_room_checks(job_id) VALUES(?)", (key,))
    if status == 'ended':
        started = meta['observed_at']
        db.execute("""UPDATE tail_room_checks SET first_ended=COALESCE(first_ended,?),
            confirmed_at=CASE WHEN ?-first_ended>=? THEN COALESCE(confirmed_at,?) ELSE confirmed_at END,
            confirmed_mono=CASE WHEN ?-first_ended>=? THEN COALESCE(confirmed_mono,?) ELSE confirmed_mono END
            WHERE job_id=?""", (started, started, interval, completed, started, interval, mono, key))
    else:
        db.execute("""UPDATE tail_room_checks SET first_ended=NULL,confirmed_at=NULL,confirmed_mono=NULL,
            last_live=CASE WHEN ?='live' THEN ? ELSE last_live END WHERE job_id=?""",
            (status, meta['observed_at'], key))


def near_end(event, check):
    if not check or check['confirmed_at'] is None or check['first_ended'] is None:
        return False
    last, mono = event.get('last_media_at'), event.get('last_media_mono')
    if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in
               (last, mono, check['confirmed_mono'], check['confirmed_at'], check['first_ended'])):
        return False
    wall_gap = check['confirmed_at'] - last
    elapsed = check['confirmed_mono'] - mono
    # 首次查房发出后仍可能收到最后几帧。窗口终点取第二次同场核对完成时刻。
    return (check['first_ended'] <= check['confirmed_at']
            and (check['last_live'] is None or check['last_live'] < last)
            and 0 <= elapsed <= 60 and 0 <= wall_gap <= 60 and abs(wall_gap - elapsed) < .5)


def display_time(value):
    return datetime.fromtimestamp(value).strftime('%H:%M:%S') if value else '未知'


def may_have_later_media(events, generation):
    for event in events:
        started = event['event'] == 'capture_session' and event.get('action') == 'started'
        discarded = (event['event'] == 'capture_startup' and event.get('action') == 'discarded'
                     and event.get('media_state') != 'empty')
        if started or discarded:
            other = event.get('generation_id')
            if type(other) is not int or other < 1 or other > generation:
                return True
    return False


def record_resume(db, job_id, event, now):
    """校验结果和恢复结果可以先后到达。两者齐备时只归档一次。"""
    if event['event'] == 'recovery_attempt_failed':
        indices = event.get('interrupted_indices')
        if isinstance(indices, (list, tuple)) and isinstance(event.get('reason'), str) and event.get('run_id'):
            db.executemany("""INSERT INTO segment_recoveries(job_id,segment_index,last_failure) VALUES(?,?,?)
                ON CONFLICT(job_id,segment_index) DO UPDATE SET last_failure=excluded.last_failure
                WHERE resumed_index IS NULL""", ((job_id,i,event['reason']) for i in indices if type(i) is int and 0 < i < 2**63))
        return
    if event['event'] == 'stall_healed':
        target = event.get('first_segment_index')
        generation = event.get('generation_id')
        if (type(target) is not int or not 0 < target < 2**63 or not event.get('run_id')
                or type(generation) is not int or not 0 < generation < 2**63
                or event.get('room_identity_status') != 'verified'):
            return
        indices = event.get('interrupted_indices') or ()
        if not isinstance(indices, (list, tuple)):
            return
        indices = [i for i in indices if type(i) is int and 0 < i < target]
        for index in indices:
            db.execute("""INSERT INTO segment_recoveries(job_id,segment_index,resumed_index,generation_id)
                VALUES(?,?,?,?) ON CONFLICT(job_id,segment_index) DO UPDATE SET
                resumed_index=excluded.resumed_index,generation_id=excluded.generation_id WHERE resumed_index IS NULL""",
                (job_id, index, target, generation))
    else:
        indices = [event['segment_index']]
    for index in indices:
        key = job_id, index
        handed = db.execute("""SELECT c.generation,r.resumed_index FROM segment_checks c
            JOIN segment_recoveries r USING(job_id,segment_index)
            WHERE c.job_id=? AND c.segment_index=? AND c.run_id=? AND c.verdict IS NULL
            AND r.resumed_index IS NOT NULL AND r.generation_id>c.generation""",
            (*key, event.get("run_id"))).fetchone()
        if handed:
            from . import segment_checks
            if not segment_checks.proof_error(db, segment_checks.get(db,key)):
                db.execute("UPDATE segment_recoveries SET confirmed=1 WHERE job_id=? AND segment_index=?",key)
            db.execute("""UPDATE segment_checks SET verdict='aborted',due=CASE WHEN phase='validated' THEN 0 ELSE due END,
                detail=original_reason WHERE job_id=? AND segment_index=?""", key)
            continue
        row = db.execute("""SELECT r.generation_id FROM segments s JOIN segment_recoveries r USING(job_id,segment_index)
            WHERE s.job_id=? AND s.segment_index=? AND s.status='tail_pending' AND r.resumed_index IS NOT NULL""",
            (job_id, index)).fetchone()
        if row is None:
            continue
        candidate = db.execute("""SELECT payload FROM events WHERE job_id=? AND kind='segment_tail_candidate'
            AND json_extract(payload,'$.segment_index')=? AND json_extract(payload,'$.run_id')=?
            ORDER BY rowid LIMIT 1""", (job_id, index, event.get('run_id'))).fetchone()
        if candidate is None:
            continue
        clip = json.loads(candidate[0])
        if clip['generation_id'] >= row[0]:
            continue
        if clip.get('room_identity_status') == 'verified':
            db.execute('UPDATE segment_recoveries SET confirmed=1 WHERE job_id=? AND segment_index=?', (job_id,index))
        db.execute("UPDATE segments SET status='aborted',file_path=terminal_path,reason=? WHERE job_id=? AND segment_index=?",
                   (clip.get('reason'), job_id, index))
        recording_archive.terminal(db, job_id, index, dict(clip, event='segment_aborted'), clip['timestamp'], now)


def settle(db, job_id, events, complete, now):
    candidates = [e for e in events if e['event'] == 'segment_tail_candidate']
    if not candidates:
        return
    job = db.execute("SELECT stop_reason FROM jobs WHERE id=?", (job_id,)).fetchone()
    check = db.execute("SELECT * FROM tail_room_checks WHERE job_id=?", (job_id,)).fetchone()
    segments = list(db.execute("SELECT * FROM segments WHERE job_id=? ORDER BY segment_index", (job_id,)))
    openings = {(e['segment_index'], e.get('file_path')): e.get('generation_id')
                for e in events if e['event'] == 'segment_started'}
    for clip in segments:
        if clip['status'] != 'tail_pending':
            continue
        index = clip['segment_index']
        generation = openings.get((index, clip['raw_path']))
        proofs = [e for e in candidates if e['segment_index'] == index and e.get('file_path') == clip['terminal_path']
                  and (generation is None or e['generation_id'] == generation)]
        if len(proofs) != 1:
            db.execute("""UPDATE segments SET status='aborted',is_final=0 WHERE job_id=? AND segment_index=?""",
                       (job_id, index))
            reason = "尾片封口证据缺失或冲突，原片待核对"
            identities = {tuple(e['decoded_file']) for e in proofs if e.get('decoded_file')}
            if generation is not None and clip['raw_path'] == clip['terminal_path'] and len(identities) <= 1:
                run = db.execute("SELECT worker_run_id FROM jobs WHERE id=?", (job_id,)).fetchone()[0]
                recording_archive.queue_terminal(db, job_id, index, dict(run_id=run, generation_id=generation,
                    file_path=clip['raw_path']), expected=next(iter(identities), None), review_reason=reason)
            else:
                recording_archive.hold(db, job_id, index, reason)
            continue
        event = proofs[0]
        later = [s for s in segments if s['segment_index'] > index]
        later_media = may_have_later_media(events, event['generation_id'])
        trusted = event.get('room_identity_status') == 'verified' and not any(
            r.get('flag') in ('identity_mismatch', 'identity_unconfirmed') for r in json.loads(clip['risk_json'] or '[]'))
        natural = job['stop_reason'] == 'anchor_offline'
        eligible = event.get('reason') in TAIL_ELIGIBLE_REASONS
        final = complete and natural and trusted and eligible and not later and not later_media and near_end(event, check)
        detail = ('尾片已保存' if final else '中断片已保存，末尾覆盖待核对' if natural
                  and not any(s['status'] in ('finished', 'tail_pending') for s in later) else '中断片已保存')
        if not trusted:
            detail = '身份待核对'
        elif natural:
            detail += '（最后有效媒体 ' + display_time(event.get('last_media_at')) + '，确认下播 ' + display_time(
                check['confirmed_at'] if check else None) + '）'
        if event.get('recovery_attempt_failed') and not final:
            detail = event['reason'] + ': 续录尝试中断，' + detail
        status = 'finished' if final else 'aborted'
        db.execute("""UPDATE segments SET status=?,is_final=?,reason=? WHERE job_id=? AND segment_index=?""",
                   (status, int(final), detail, job_id, index))
        recording_archive.terminal(db, job_id, index, dict(event, event='segment_'+status, reason=detail,
                                   is_final=final), event['timestamp'], now, tail=True)
        db.execute("""UPDATE segments SET status='aborted',is_final=0
                WHERE job_id=? AND segment_index=? AND archive_state IN ('review','review_preparing')""", (job_id, index))
