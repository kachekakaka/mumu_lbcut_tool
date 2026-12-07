"""实机长测按场次跟踪调度重试和后续常规片。只读查询，不发起录制。"""
import json


def stoppable_sessions(rows):
    """截点按本场意图下达停止，即使此刻正在两次任务之间等待。"""
    return rows("""SELECT t.id,t.session_key,j.id job,j.vmindex,j.status FROM targets t
        LEFT JOIN jobs j ON j.target_id=t.id AND j.session_key=t.session_key
            AND j.status IN ('pending','starting','running','stopping')
        WHERE t.record_session_key=t.session_key AND t.suppressed_session IS NOT t.session_key
        AND EXISTS(SELECT 1 FROM jobs f WHERE f.target_id=t.id AND f.session_key=t.session_key)""")


def stopped_while_recording(attempt):
    reply = attempt.get('reply') or {}
    result = reply.get('result') or {}
    return (attempt['status_at_stop'] == 'running' and reply.get('status') == 'succeeded'
            and result.get('session_key') == attempt['session_key'] and result.get('target_id') == attempt['target_id']
            and attempt['job'] in result.get('affected_job_ids', []))


def verified_normal(rows, segment):
    """用开片、封口事件及已归档文件身份核对常规片。"""
    events = rows("""SELECT kind,payload FROM events WHERE job_id=? AND kind IN
        ('segment_started','segment_finished') AND json_extract(payload,'$.segment_index')=? ORDER BY rowid""",
        (segment['job_id'], segment['segment_index']))
    proof = {row['kind']: json.loads(row['payload']) for row in events}
    start, finish = proof.get('segment_started'), proof.get('segment_finished')
    if (not start or not finish or start['run_id'] != segment['worker_run_id']
            or finish['run_id'] != start['run_id'] or type(start.get('generation_id')) is not int or start['generation_id'] < 1
            or finish.get('generation_id') != start['generation_id']
            or not finish.get('decoded_file') or finish['decoded_file'] != json.loads(segment['archive_identity'])):
        raise ValueError('常规片的采集事件、运行编号或已解码文件身份不匹配')
    return (not finish['is_final'] and not segment['is_final'] and segment['status'] == 'finished'
            and segment['archive_state'] == 'archived' and start['room_identity_status'] == finish['room_identity_status'] == 'verified'
            and not any(r['flag'] in ('identity_unconfirmed', 'identity_mismatch') for r in json.loads(segment['risk_json'] or '[]')))


def retry_job(one, failed_job):
    """返回后继任务、仍应等待的原任务，或本场已不能重试时的 None。"""
    row = one("""SELECT f.id, f.session_key, t.enabled, t.session_key AS current_session,
            t.trusted_status, t.record_session_key, t.suppressed_session, t.note, t.retry_at,
            (SELECT j.id FROM jobs j WHERE j.target_id=f.target_id AND j.session_key=f.session_key
             AND j.room_id=f.room_id AND j.rowid>f.rowid ORDER BY j.rowid LIMIT 1) AS successor
        FROM jobs f JOIN targets t ON t.id=f.target_id
        WHERE f.id=? AND f.status='failed' AND f.collection_complete=1
          AND f.exit_code NOT IN (2,9) AND f.stop_reason IS NULL""", failed_job)
    if not row or not row['session_key']:
        return None
    if row['successor']:
        return row['successor']
    key = row['session_key']
    if (row['enabled'] and row['current_session'] == key and row['record_session_key'] == key
            and row['suppressed_session'] != key and row['trusted_status'] == 'live'
            and not (row['note'] or '').startswith('needs_fix:') and row['retry_at'] > 0):
        return failed_job
    return None


def follow_retry(host, job):
    successor = retry_job(host.one, job)
    if successor is not None and successor != job:
        host.note('跟踪主控自动续录', previous=job, job=successor)
        host.jobs.add(successor)
    return successor


def continued_clip(origin, clips):
    """待核对片按场次片号找下一片，已退出任务按退出时间找后继任务的片。"""
    fields = ('target_id', 'session_key', 'room_id', 'anchor_uid')
    if not all(origin.get(key) for key in fields):
        return None
    for clip in clips:
        if not (clip['status'] == 'finished' and clip['state'] == 'archived' and not clip['final']
                and clip.get('verified') and clip['fully_decoded']
                and all(clip.get(key) == origin[key] for key in fields)):
            continue
        if 'ended_at' in origin:
            if clip['job'] != origin['job'] and clip['captured_at'] >= origin['ended_at']:
                return clip
        elif clip['number'] > origin['number'] and clip['captured_at'] > origin['captured_at']:
            return clip
    return None
