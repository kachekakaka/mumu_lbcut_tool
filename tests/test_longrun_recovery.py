"""实机长测等待主控退避，并按原场次核对已归档的后续片。"""
import json
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from scripts._longrun_recovery import (
    continued_clip, follow_retry, retry_job, stoppable_sessions, stopped_while_recording, verified_normal,
)
from src.orchestrator import recording_archive
from test_scheduler_integration import system
from test_media_queue import step
from test_session_deliveries import add_job, capture, emit, finish_worker, room


def test_failed_worker_backoff_then_same_session_archives_009(system, valid_media, media_tools):
    e = system
    store = e.store
    target = store.add_target('live-a', now=e.clock())
    first = add_job(store, target, room(), e.clock())
    with store.transaction() as db:
        db.execute("UPDATE jobs SET vmindex=1, status='running' WHERE id=?", (first,))
    root = e.tmp / '录像'
    directory = capture(store, first, root, first_media=e.clock())
    owner = dict(target_id=target, session_key=store.row('SELECT session_key FROM jobs WHERE id=?',(first,))['session_key'],
                 room_id=room().room_id, anchor_uid=room().anchor_uid)

    def record(job, directory, index, *, review=False, decode=False):
        e.clock.advance()
        raw = directory / f'part_{index:06d}.mp4'
        shutil.copyfile(valid_media, raw)
        fields = dict(file_path=str(raw), segment_index=index, generation_id=1, room_identity_status='verified')
        emit(store,job,'segment_started',e.clock(),**fields)
        e.clock.advance()
        fields.update(decoded_file=recording_archive.identity(raw), duration_sec=1)
        if review:
            fields['room_identity_status'] = 'unconfirmed'
            emit(store,job,'segment_aborted',e.clock(),reason='runtime_left_live_page',**fields)
            finish_worker(store,job,e.clock(),30)
            row = store.row("""SELECT s.*, j.worker_run_id FROM segments s JOIN jobs j ON j.id=s.job_id
                WHERE s.job_id=? AND s.segment_index=?""", (job,index))
            file = Path(row['raw_path'])
            if decode:
                subprocess.run([media_tools.ffmpeg, '-nostdin', '-v','error','-xerror','-i',file,'-map','0:v:0',
                                '-map','0:a:0','-abort_on','empty_output_stream','-f','null','-'],check=True,timeout=15)
            return dict(owner,job=job,index=index,number=row['session_index'],captured_at=row['started_at'],
                        status=row['status'],state=row['archive_state'],final=bool(row['is_final']),fully_decoded=True,
                        verified=False, file=file)
        emit(store,job,'segment_handed_off',e.clock(),is_final=False,closed=True,
             source_identity=recording_archive.identity(raw),start_identity={'room_identity_status':'verified'},**fields)
        pending = store.row("""SELECT s.*,j.worker_run_id FROM segments s JOIN jobs j ON j.id=s.job_id
            WHERE s.job_id=? AND s.segment_index=?""", (job,index))
        with store.read_snapshot() as db:
            assert not verified_normal(db,pending)
        assert step(store,job,index,e.clock())['phase'] == 'validated'
        staged = step(store,job,index,e.clock())
        assert staged['phase'] == 'staged'
        row = store.row("""SELECT s.*, j.worker_run_id FROM segments s JOIN jobs j ON j.id=s.job_id
            WHERE s.job_id=? AND s.segment_index=?""", (job,index))
        decoded = json.loads(staged['decoded'])
        file = Path(decoded['file_path'])
        assert decoded['identity'] == list(recording_archive.identity(file))
        if decode:
            subprocess.run([media_tools.ffmpeg, '-nostdin', '-v','error','-xerror','-i',file,'-map','0:v:0',
                            '-map','0:a:0','-abort_on','empty_output_stream','-f','null','-'],check=True,timeout=15)
        with store.read_snapshot() as db:
            verified = verified_normal(db,row)
        return dict(owner,job=job,index=index,number=row['session_index'],captured_at=row['started_at'],
                    status=row['status'],state=row['archive_state'],final=bool(row['is_final']),fully_decoded=True,
                    verified=verified, file=file)

    clips = [record(first,directory,i,review=i==8,decode=i==8) for i in range(1,9)]
    review = clips[-1]
    assert review['status'] == 'aborted' and review['file'].is_file()
    failed = dict(owner,job=first,ended_at=e.clock())
    one = lambda sql,*args: store.row(sql,args)
    notices = []
    host = SimpleNamespace(one=one, jobs={first}, note=lambda message, **fields: notices.append(fields))
    due = one('SELECT retry_at FROM targets WHERE id=?',target)['retry_at']
    e.clock.advance(due-e.clock()-1.118)
    e.scheduler._reconcile_targets()
    assert follow_retry(host,first) == first and not notices and len(store.rows('SELECT id FROM jobs')) == 1
    assert continued_clip(review,clips) is None and continued_clip(failed,clips) is None
    e.clock.advance(1.118)
    e.scheduler._reconcile_targets()
    successor = follow_retry(host,first)
    assert successor and successor != first
    assert host.jobs == {first,successor} and notices == [dict(previous=first,job=successor)]
    assert one('SELECT status FROM jobs WHERE id=?',successor)['status'] == 'pending'
    assert continued_clip(review,clips) is None
    # 模拟后继 Worker 获准，仍通过实际场次台账分配片号、就地暂存核验、完整解码。
    assert add_job(store,target,room(),e.clock()) == successor
    with store.transaction() as db:
        db.execute("UPDATE jobs SET vmindex=1, status='running' WHERE id=?", (successor,))
    directory = capture(store,successor,root,first_media=e.clock())
    following = record(successor,directory,1,decode=True)
    assert following['state'] == 'staged' and following['file'].is_file()
    assert following['index'] == 1 and following['number'] == 9
    assert continued_clip(review,[*clips,following]) == continued_clip(failed,[*clips,following]) == following


@pytest.mark.parametrize('change', [
    {'number':7}, {'number':8}, {'target_id':'另一个目标'}, {'session_key':'下一场'},
    {'room_id':'其他房间'}, {'anchor_uid':'其他主播'}, {'state':'review_saved'}, {'state':'pending'},
    {'status':'aborted'}, {'final':True}, {'verified':False}, {'fully_decoded':False}, {'captured_at':99},
])
def test_old_or_unverified_clip_cannot_complete_recovery(change):
    original = dict(target_id='目标',session_key='本场',room_id='房间',anchor_uid='主播',job='a',
                    number=8,captured_at=100)
    later = dict(original,job='b',number=9,captured_at=120,status='finished',state='archived',
                 final=False,verified=True,fully_decoded=True)
    assert continued_clip(original,[dict(later,**change)]) is None


@pytest.mark.parametrize('change', [
    {'run_id':'上轮运行'}, {'generation_id':2}, {'source_identity':None}, {'file_path':'other.mp4'},
])
def test_mismatched_events_cannot_certify_archived_file(change):
    started = dict(run_id='本次运行',generation_id=1,room_identity_status='verified')
    ended = dict(started,is_final=False,source_identity=[1,2,8,32])
    segment = dict(job_id='任务',segment_index=1,worker_run_id='本次运行',archive_identity='[1,2,8,32]',
                   is_final=0,status='finished',archive_state='archived',risk_json='[]')
    events = [{'kind':'segment_started','payload':json.dumps(started)},
              {'kind':'segment_handed_off','payload':json.dumps(dict(ended,**change))}]
    with pytest.raises(ValueError, match='不匹配'):
        verified_normal(SimpleNamespace(execute=lambda sql,params:events),segment)


@pytest.mark.parametrize('end', ['人工停止','换场','已下播','目标停用','需处理','事件未收齐'])
def test_ended_retry_is_not_kept_waiting(system,end):
    e=system
    target=e.store.add_target('live-a',now=e.clock())
    job=add_job(e.store,target,room(),e.clock())
    e.store.finish_job(job,30,e.clock(),end!='事件未收齐')
    statements={'人工停止':'suppressed_session=session_key','换场':"session_key='下一场'",
        '已下播':"trusted_status='ended'",'目标停用':'enabled=0','需处理':"note='needs_fix: 检查'"}
    if end in statements:
        with e.store.transaction() as db:
            db.execute('UPDATE targets SET '+statements[end]+' WHERE id=?',(target,))
    assert retry_job(lambda sql,*args:e.store.row(sql,args),job) is None


@pytest.mark.parametrize('in_backoff', [True, False])
def test_stop_at_deadline_owns_session_during_backoff_or_recording(system, in_backoff):
    e = system
    target = e.store.add_target('live-a', now=e.clock())
    job = add_job(e.store, target, room(), e.clock())
    if in_backoff:
        e.store.finish_job(job, 30, e.clock(), True)
    else:
        with e.store.transaction() as db:
            db.execute("UPDATE jobs SET status='running',vmindex=1 WHERE id=?", (job,))
    row, = stoppable_sessions(e.store.rows)
    assert row['id'] == target and row['job'] == (None if in_backoff else job)
    with e.store.transaction():
        result = e.store.apply_control(dict(kind='stop_target', subject=target,
            payload_json=json.dumps({'session_key':row['session_key']})), e.clock())
    assert result['outcome'] == ('intent_cancelled' if in_backoff else 'stop_requested')
    receipt = dict(job=row['job'], status_at_stop=row['status'], session_key=row['session_key'], target_id=target,
                   reply={'status':'succeeded', 'result':result})
    assert stopped_while_recording(receipt) is (not in_backoff)
    assert not stopped_while_recording(dict(receipt, reply={'status':'failed'}))
    assert not stopped_while_recording(dict(receipt, session_key='另一场'))
    e.clock.advance(310)
    e.scheduler._reconcile_targets()
    assert not stoppable_sessions(e.store.rows) and len(e.store.rows('SELECT id FROM jobs')) == 1
