"""实机长测按场次跟踪调度重试和后续常规片。只读查询，不发起录制。"""
import json
from pathlib import Path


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


def verified_normal(db, segment):
    """未归档返回 False，证据冲突报错。调用方另做双轨完整解码。"""
    from src.orchestrator import recording_archive, segment_checks
    key = segment['job_id'], segment['segment_index']
    events = list(db.execute("""SELECT kind,payload FROM events WHERE job_id=? AND kind IN
        ('segment_started','segment_handed_off','segment_finished','segment_aborted','segment_tail_candidate')
        AND json_extract(payload,'$.segment_index')=? ORDER BY rowid""", key))
    proof = {row['kind']: json.loads(row['payload']) for row in events}
    start, finish = proof.get('segment_started'), proof.get('segment_handed_off')
    if len(events) == 1 and start and segment['status'] == 'started':
        return False
    if (len(events) != 2 or not start or not finish or start['run_id'] != segment['worker_run_id']
            or finish['run_id'] != start['run_id'] or type(start.get('generation_id')) is not int or start['generation_id'] < 1
            or finish.get('generation_id') != start['generation_id']
            or not finish.get('source_identity') or start.get('file_path') != finish.get('file_path')):
        raise ValueError('常规片开片与交接证据不匹配')
    check = segment_checks.get(db, key)
    if (not check or check['generation'] != start['generation_id'] or check['run_id'] != start['run_id']
            or json.loads(check['handoff'] or '{}') != finish or check['raw_path'] != finish['file_path']
            or json.loads(check['source_id'] or 'null') != finish['source_identity']
            or check['phase'] in ('review', 'reviewing', 'held') or check['status'] == 'conflicted'):
        raise ValueError('交接与后台结论不匹配或需要人工核对')
    if check['phase'] in ('ready', 'running', 'retry', 'validated', 'publishing'):
        return False
    if (finish['is_final'] or check['is_final'] or not finish.get('closed') or finish.get('interruption_reason')
            or finish.get('tail') or check['status'] != 'finished'):
        return False
    error = segment_checks.proof_error(db, check, archived=True)
    if error:
        raise ValueError(error)
    if check['archive_state'] == 'staged':
        decoded = json.loads(check['decoded'] or '{}')
        path = decoded.get('file_path') or check['source']
        expected_id = decoded.get('identity')
        if not path or not expected_id or recording_archive.identity(Path(path)) != expected_id:
            raise ValueError('暂存录像与后台校验文件身份不匹配')
    elif recording_archive.identity(Path(check['archive_path'])) != json.loads(check['archive_identity']):
        raise ValueError('正式录像与后台校验文件身份不匹配')
    return True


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
        if not (clip['status'] == 'finished' and clip['state'] in ('staged', 'published', 'archived') and not clip['final']
                and clip.get('verified') and clip['fully_decoded']
                and all(clip.get(key) == origin[key] for key in fields)):
            continue
        if 'ended_at' in origin:
            if clip['job'] != origin['job'] and clip['captured_at'] >= origin['ended_at']:
                return clip
        elif clip['number'] > origin['number'] and clip['captured_at'] > origin['captured_at']:
            return clip
    return None
