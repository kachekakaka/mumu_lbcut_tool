"""归档失败留在原任务，重试时使用已保存的证据和原片。"""
import json
import shutil
import sqlite3
import threading
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from console_helpers import DeferredQueries, serve_http
from src.orchestrator import recording_archive, recording_tail, session_ledger
from src.orchestrator.queries import Queries
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.server import Runtime, ServerConfig, create_app
from src.orchestrator.storage import Store
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from test_session_deliveries import STARTED, add_job, binding_settings, capture, emit, room
from upload_platform_fixture import Platform


def prepare(store, root, media):
    target = store.add_target('live-a')
    job = add_job(store, target, room(), STARTED)
    directory = capture(store, job, root)
    source = directory/'part_000001.mp4'
    shutil.copyfile(media, source)
    fields = dict(segment_index=1, file_path=str(source), generation_id=1, room_identity_status='verified')
    emit(store, job, 'segment_started', STARTED, **fields)
    emit(store, job, 'segment_quality_warning', STARTED+3, segment_index=1, flag='overlay', generation_id=None)
    emit(store, job, 'segment_tail_candidate', STARTED+40, reason='video_frozen',
         duration_sec=2, file_size_mb=.01, last_media_at=STARTED+20, last_media_mono=1020, **fields)
    emit(store, job, 'worker_stopped', STARTED+42, exit_code=0)
    with store.transaction() as db:
        db.execute("INSERT INTO tail_room_checks VALUES (?,?,?,?,?)", (job, STARTED, STARTED+16, STARTED+41, 1041))
        db.execute("UPDATE jobs SET status='stopping',vmindex=1,stop_reason='anchor_offline' WHERE id=?", (job,))
        db.execute("INSERT INTO instances(vmindex,enabled,status,job_id,updated_at) VALUES(1,1,'busy',?,?)", (job, STARTED))
        db.execute("UPDATE recording_sessions SET close_reason='anchor_offline' WHERE target_id=?", (target,))
    return target, job, source


def scheduler_for(store, root, probe):
    return Scheduler(store, root, pool=SimpleNamespace(refresh=lambda: []), query_executor=DeferredQueries(),
                     process_probe=probe, auto_scan=False)


@pytest.mark.parametrize('replace', [False, True])
def test_start_persists_number_when_recording_root_disappears(tmp_path, replace):
    with closing(Store(tmp_path/'work.db')) as store:
        target = store.add_target('live-a')
        job = add_job(store, target, room(), STARTED)
        root = tmp_path/'录像'
        path = capture(store, job, root) / 'part_000001.mp4'
        path.write_bytes(b'first')
        verified = recording_archive.identity(path)
        away = tmp_path/'未挂载'
        root.rename(away)
        event = emit(store, job, 'segment_started', STARTED, segment_index=1,
                     file_path=str(path), room_identity_status='verified')
        assert store.row('SELECT session_index FROM segments WHERE job_id=?', (job,))['session_index'] == 1
        assert store.row('SELECT COUNT(*) n FROM events WHERE job_id=?', (job,))['n'] == 1
        store.record_event(job, event, STARTED+1, replay=True)
        root_missing = recording_archive.publish(store)
        assert job in root_missing
        emit(store, job, 'segment_finished', STARTED+2, segment_index=1, file_path=str(path),
             room_identity_status='verified', duration_sec=2, is_final=True, generation_id=1, decoded_file=verified)
        away.rename(root)
        if replace:
            path.rename(path.with_suffix('.saved'))
            path.write_bytes(b'new media')
        recording_archive.publish(store)
        final = recording_archive.location(store, job, 1)
        assert final['session_index'] == 1
        if replace:
            assert final['archive_state'] == 'review' and final['file_path'] is None
            assert path.read_bytes() == b'new media' and path.with_suffix('.saved').read_bytes() == b'first'
        else:
            assert final['archive_state'] == 'archived' and Path(final['file_path']).read_bytes() == b'first'


@pytest.mark.parametrize('change', ['原片保留', '原片更换', '原片缺失'])
def test_restart_after_archive_directory_failure_preserves_original_evidence(tmp_path, monkeypatch, change):
    database, root = tmp_path/'state.sqlite3', tmp_path/'原盘'
    with closing(Store(database)) as store:
        job = add_job(store, store.add_target('live-a'), room(), STARTED)
        source = capture(store, job, root)/'part_000001.mp4'
        source.write_bytes(b'original')
        fields = dict(segment_index=1, file_path=str(source), room_identity_status='verified', generation_id=1)
        start = emit(store, job, 'segment_started', STARTED, **fields)
    with closing(Store(database)) as store:
        store.record_event(job, start, STARTED+1, replay=True)
        end = emit(store, job, 'segment_finished', STARTED+2, duration_sec=2, **fields)
        def denied(*args):
            raise PermissionError('正式目录不可写')
        with monkeypatch.context() as patch:
            patch.setattr(recording_archive, 'reserve_directory', denied)
            recording_archive.publish(store)
        assert recording_archive.location(store, job, 1)['archive_state'] == 'preparing'
    if change != '原片保留':
        source.rename(source.with_suffix('.original'))
        if change == '原片更换':
            source.write_bytes(b'different media')
    with closing(Store(database)) as store:
        store.record_event(job, end, STARTED+3, replay=True)
        for _ in range(2):
            recording_archive.publish(store)
        clip = recording_archive.location(store, job, 1)
        assert clip['session_index'] == 1
        if change == '原片保留':
            assert Path(clip['file_path']).read_bytes() == b'original' and not source.exists()
        else:
            assert clip['archive_state'] == 'review' and clip['file_path'] is None
            assert source.with_suffix('.original').read_bytes() == b'original'
            assert ('身份已变化' if change == '原片更换' else '缺失') in store.row('SELECT reason FROM segments')['reason']


@pytest.mark.parametrize('failure', ['正式目录', '原录像根'])
def test_two_recordings_and_commands_survive_disk_failure(tmp_path, monkeypatch, failure):
    from test_scheduler_integration import Child
    config = ServerConfig(tmp_path/'state', tmp_path/'录像', [1, 2])
    release = threading.Event()
    faulty, healthy = tmp_path/'甲盘', tmp_path/'乙盘'
    original = recording_archive.reserve_directory
    def reserve(parent, name, reserved):
        if failure == '正式目录' and parent == faulty and not release.is_set():
            raise PermissionError(f'正式目录创建失败 {parent/name}')
        return original(parent, name, reserved)
    monkeypatch.setattr(recording_archive, 'reserve_directory', reserve)
    children = []
    class Recording(Child):
        def clip(self, index, *, opening=True, ending=True):
            path = self.directory / f'part_{index:06d}.mp4'
            fields = dict(segment_index=index, file_path=str(path), generation_id=1, room_identity_status='verified')
            if opening:
                self.emit('segment_started', **fields)
            if ending:
                self.emit('segment_finished', duration_sec=2, **fields)
        def stop(self, timeout_sec=30):
            if self is children[0]:
                release.wait(8)
            self.emit('worker_stopped', exit_code=0)
            self.alive = False
            self.events_complete = True
            return 0
    def factory(store, output, indices, **options):
        sched = scheduler_for(store, output, lambda _: 'absent')
        for slot, (name, root) in enumerate([('a', faulty), ('b', healthy)], 1):
            target = store.add_target(name)
            job = add_job(store, target, ResolvedRoom(name, RoomStatus.LIVE, str(1200+slot), None, name, str(9000+slot)), STARTED)
            child = Recording(SimpleNamespace(job_id=job), lambda event, key=job: sched._events.put_nowait(
                (key, dict(event, run_id=f'run_1_{key}'))))
            child.directory = capture(store, job, root)
            child.alive = True
            with store.transaction() as db:
                db.execute("UPDATE jobs SET vmindex=? WHERE id=?", (slot, job))
                db.execute("INSERT INTO instances(vmindex,enabled,status,job_id,updated_at) VALUES(?,1,'busy',?,?)",
                           (slot, job, STARTED))
            for i in (1, 2):
                (child.directory/f'part_{i:06d}.mp4').write_bytes(f'{name}-{i}'.encode())
            children.append(child)
            sched._handles[job] = child
        if failure == '原录像根':
            faulty.rename(tmp_path/'离线')
        children[0].clip(1, ending=failure == '正式目录')
        children[1].clip(1)
        return sched

    def until(check):
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            if value := check():
                return value
            time.sleep(.03)
        pytest.fail(f'{failure}场景未满足条件，主控异常 {runtime.failure}')

    runtime = Runtime(config, factory)
    runtime.start()
    try:
        a, b = children
        store = runtime.store
        one, two = a.spec.job_id, b.spec.job_id
        def location(job, i):
            return recording_archive.location(store, job, i) or {}
        until(lambda: location(two, 1).get('archive_state') == 'archived')
        until(lambda: Queries(store).job(one)['archive_problem'])
        if failure == '正式目录':
            a.clip(2)
            until(lambda: location(one, 2).get('session_index') == 2)
            assert '正式目录创建失败' in Queries(store).segment(one, 1)['file_hint']
            assert Queries(store).job(one)['status'] == 'running' and a.alive
        else:
            until(lambda: Queries(store).job(one)['status'] == 'stopping')
            assert store.row('SELECT job_id FROM instances WHERE vmindex=1')['job_id'] == one
            assert store.row('SELECT stop_reason FROM jobs WHERE id=?',(one,))['stop_reason'] == 'recording_root_unavailable'
            assert location(one, 1)['session_index'] == 1
        for address in ['https://v.douyin.com/example/', 'https://v.douyin.com/example']:
            cmd = runtime.submit('add', '', dict(targets=[address], manual_only=True, allow_unconfirmed_identity=False), str(uuid4()))
            item = until(lambda: Queries(store).command(cmd)['result'])['items'][0]
            if address.endswith('/'):
                from console_helpers import observe_room
                primary = item['target_id']
                observe_room(store, primary, ResolvedRoom('55123', RoomStatus.ENDED), time.time())
            else:
                assert item['target_id'] == primary and item['outcome'] == 'existing'
        b.clip(2)
        until(lambda: location(two, 2).get('archive_state') == 'archived')
        assert b.alive and Path(location(two, 2)['file_path']).read_bytes() == b'b-2'
        if failure == '原录像根':
            (tmp_path/'离线').rename(faulty)
            a.clip(1, opening=False)
        release.set()
        for i in range(1, 3 if failure == '正式目录' else 2):
            until(lambda: location(one, i).get('archive_state') == 'archived')
            final = Path(location(one, i)['file_path'])
            assert final.name == f'{i:03d}.mp4' and final.read_bytes() == f'a-{i}'.encode()
        assert runtime.system()['scheduler_running'] and runtime.failure is None and b.alive
    finally:
        release.set()
        runtime.close()


def test_confirmed_mux_write_error_stops_worker_without_reopening(monkeypatch, tmp_path, valid_media):
    from src.worker.continuous_pipeline import ContinuousPipeline
    from worker_harness import build_worker
    worker = build_worker(monkeypatch, tmp_path, valid_media, crashes=(1,))
    opened = worker.pipeline_type.start
    def start(pipe):
        opened(pipe)
        pipe._mux.poll = lambda: pipe.exit_code
        (pipe.directory/'segmenter.stderr.log').write_text('Error writing trailer: No space left on device', 'utf8')
    monkeypatch.setattr(worker.pipeline_type, 'start', start)
    monkeypatch.setattr(worker.pipeline_type, 'mux_error_tail', ContinuousPipeline.mux_error_tail, raising=False)
    monkeypatch.setattr(worker.pipeline_type, 'recording_write_failed', ContinuousPipeline.recording_write_failed, raising=False)
    assert worker.controller.run() == 30
    pipe, = worker.pipelines
    assert pipe.stopped and any(e['event']=='worker_stopped' and e['reason']=='recording_write_failed'
                                for e in worker.events())
    (pipe.directory/'segmenter.stderr.log').write_text('Invalid data found when processing input', 'utf8')
    assert not pipe.recording_write_failed()


def test_retry_before_first_segment_still_requires_original_root(tmp_path):
    with closing(Store(tmp_path/'state.db')) as store:
        scheduler = Scheduler(store, tmp_path/'新默认盘', auto_scan=False, pool=SimpleNamespace(refresh=lambda: []),
                              query_executor=DeferredQueries(), process_probe=lambda _: 'absent', clock=lambda: STARTED+8)
        try:
            target = store.add_target('live-a')
            old = add_job(store, target, room(), STARTED)
            original = tmp_path/'原盘'
            capture(store, old, original)
            emit(store, old, 'worker_failed', STARTED+1, exit_code=30, reason='recording_write_failed')
            emit(store, old, 'worker_stopped', STARTED+2, exit_code=30, reason='recording_write_failed')
            store.finish_worker(old, STARTED+2, 30)
            original.rename(tmp_path/'拔下的盘')
            retry = add_job(store, target, room(), STARTED+7)
            scheduler._launch(store.row('SELECT * FROM jobs WHERE id=?',(retry,)),
                              store.row('SELECT * FROM targets WHERE id=?',(target,)), room())
            waiting = store.row('SELECT status,error_reason FROM jobs WHERE id=?',(retry,))
            assert waiting['status'] == 'pending' and str(original) in waiting['error_reason']
            assert not original.exists() and not (tmp_path/'新默认盘').exists()
        finally:
            scheduler.close()


def test_task_archive_error_rolls_back_and_retries_without_claiming_slot(tmp_path, valid_media, monkeypatch):
    store = Store(tmp_path/'work.db')
    scheduler = scheduler_for(store, tmp_path, lambda job: 'absent')
    try:
        target, job, source = prepare(store, tmp_path/'录像', valid_media)
        with monkeypatch.context() as m:
            def fail(db, job_id, *args):
                db.execute("UPDATE segments SET is_final=1 WHERE job_id=?", (job_id,))
                raise TypeError('模拟尾片结算失败')
            m.setattr(recording_tail, 'settle', fail)
            scheduler._finish_recording(job, 0, '')
            scheduler._media_repairs[job][0].result(timeout=5)
            scheduler._collect()
            assert store.row("SELECT is_final FROM segments")['is_final'] == 0
            assert store.row("SELECT status FROM jobs WHERE id=?", (job,))['status'] == 'archive_failed'
            assert '第 1 片归档失败' in Queries(store).job(job)['archive_problem']
            assert store.row("SELECT status FROM instances")['status'] == 'idle'
            # 已退出但原录像根不可达时保留意图，不能向新位置排队。
            away = tmp_path/'未挂载'
            source.parents[4].rename(away)
            assert store.create_pending(target, STARTED+50) is None
            away.rename(tmp_path/'录像')
            from console_helpers import observe_room
            for ts in (STARTED+51, STARTED+55):
                observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), ts)
            assert source.is_file()
        other = add_job(store, store.add_target('live-b'), room(number='1300'), STARTED+50)
        with store.transaction() as db:
            db.execute("UPDATE instances SET status='busy',job_id=?", (other,))
            db.execute("UPDATE jobs SET status='running',vmindex=1 WHERE id=?", (other,))
            result = store.apply_control(dict(kind='reconcile', subject=job, payload_json='{}'), STARTED+60)
            assert result['job_ids'] == [job]
        for _ in range(2):
            scheduler.reconcile(job)
            if job in scheduler._media_repairs:
                scheduler._media_repairs[job][0].result(timeout=5)
                scheduler._collect()
            recording_archive.publish(store)
        assert store.row("SELECT job_id FROM instances")['job_id'] == other
        assert store.row("SELECT COUNT(*) n FROM jobs WHERE target_id=?", (target,))['n'] == 1
        assert not store.rows("SELECT * FROM job_archive_retries")
        assert store.row("SELECT status FROM jobs WHERE id=?", (job,))['status'] == 'finished_with_warnings'
        clip = store.row("SELECT * FROM segments WHERE job_id=?", (job,))
        assert clip['is_final'] and clip['archive_state'] == 'archived' and not source.exists()
        assert Path(clip['file_path']).read_bytes() == valid_media.read_bytes()
        assert Queries(store).job(job)['archive_problem'] is None
        session = store.row("SELECT * FROM recording_sessions WHERE target_id=?", (target,))
        assert session['status'] == 'only_record' and session['problem'] is None
        # 使用其他轮次、同名片号的候选事件不能给原片证明身份。
        with store.transaction() as db:
            row = db.execute("SELECT seq,payload FROM events WHERE job_id=? AND kind='segment_tail_candidate'", (job,)).fetchone()
            packet = json.loads(row['payload'])
            for change in ({'generation_id': 2}, {'file_path': str(source.parent/'other.mp4')},
                           {'run_id': 'other'}, {'room_identity_status': 'mismatch'}):
                db.execute("UPDATE events SET payload=? WHERE seq=?", (json.dumps(packet | change), row['seq']))
                assert session_ledger.gather_evidence(db, session)[1]
    finally:
        scheduler.close()
        store.close()


def test_due_archive_retry_recovers_once_after_volume_returns(tmp_path, valid_media, monkeypatch):
    from test_scheduler_integration import Clock
    clock = Clock()
    root, away = tmp_path/'录像', tmp_path/'离线'
    original = recording_archive.recover_recording
    attempts = []

    def recover(store, key, now):
        attempts.append(key)
        if not root.exists():
            raise OSError('录像盘未就绪')
        return original(store, key, now)

    monkeypatch.setattr(recording_archive, 'recover_recording', recover)
    with closing(Store(tmp_path/'state.db')) as store, closing(Scheduler(
            store, root, pool=SimpleNamespace(refresh=lambda: []), query_executor=DeferredQueries(),
            clock=clock, process_probe=lambda job: 'absent', auto_scan=False)) as scheduler:
        target, job, source = prepare(store, root, valid_media)
        root.rename(away)
        scheduler._finish_recording(job, 0, '')
        with pytest.raises(OSError, match='录像盘未就绪'):
            scheduler._media_repairs[job][0].result(timeout=5)
        scheduler._collect()
        assert store.row('SELECT status FROM jobs')['status'] == 'archive_failed'
        assert store.row('SELECT status,job_id FROM instances') == dict(status='idle', job_id=None)
        retry = store.row('SELECT * FROM job_rechecks')
        assert retry['job_id'] == job and retry['due'] > clock()
        assert '录像盘未就绪' in retry['reason']
        assert not Queries(store, clock=clock).job(job)['automatic_retry']['alert']
        clock.advance(5)
        scheduler._retry_jobs()
        assert attempts == [job] and not scheduler._media_repairs
        clock.advance(300)
        assert Queries(store, clock=clock).job(job)['automatic_retry']['alert']
        away.rename(root)
        scheduler._retry_jobs()
        future = scheduler._media_repairs[job][0]
        scheduler.reconcile(job)
        assert scheduler._media_repairs[job][0] is future
        future.result(timeout=5)
        scheduler._collect()
        recording_archive.publish(store)
        clock.advance(300)
        scheduler._retry_jobs()
        assert attempts == [job, job] and not scheduler._media_repairs
        assert not store.rows('SELECT * FROM job_rechecks') and not store.rows('SELECT * FROM job_archive_retries')
        assert Queries(store, clock=clock).job(job)['automatic_retry'] is None
        clip = recording_archive.location(store, job, 1)
        assert clip['session_index'] == 1 and Path(clip['file_path']).read_bytes() == valid_media.read_bytes()
        assert not source.exists() and store.row('SELECT status FROM jobs')['status'] == 'finished_with_warnings'
        assert store.row('SELECT status FROM recording_sessions WHERE target_id=?', (target,))['status'] == 'only_record'


def test_archive_retry_allows_safe_continuation(tmp_path, valid_media):
    with closing(Store(tmp_path/'state.db')) as store:
        target, old, source = prepare(store, tmp_path/'录像', valid_media)
        store.defer_archive(old, STARTED+43, 0, '', '结算失败')
        from console_helpers import observe_room
        observe_room(store, target, room(), STARTED+45)
        ids = {store.create_pending(target, STARTED+50) for _ in range(3)}
        assert None not in ids and len(ids) == 1
        new = ids.pop()
        assert store.claim(new, 1, STARTED+51)
        with store.transaction() as db:
            db.execute("INSERT INTO recording_admissions SELECT ?,room_id,anchor_uid,nickname,web_rid,observed_at FROM recording_admissions WHERE job_id=?", (new, old))
        path = capture(store, new, tmp_path/'录像')/'part_000001.mp4'
        path.write_bytes(b"002")
        emit(store, new, 'segment_started', STARTED+52, segment_index=1, file_path=str(path), room_identity_status='verified')
        store.finish_worker(old, STARTED+55, 0)
        recording_archive.publish(store)
        assert store.row("SELECT job_id FROM instances")['job_id'] == new
        assert [s['session_index'] for s in store.rows("SELECT * FROM segments ORDER BY rowid")] == [1, 2]
        assert store.row("SELECT status FROM recording_sessions")['status'] == 'recording'


def test_storage_failure_and_unconfirmed_old_process(tmp_path, valid_media, monkeypatch):
    store = Store(tmp_path/'work.db')
    scheduler = scheduler_for(store, tmp_path, lambda job: 'unknown')
    try:
        _, job, source = prepare(store, tmp_path/'录像', valid_media)
        def fail(error):
            def settle(*args):
                raise error
            monkeypatch.setattr(recording_tail, 'settle', settle)
        fail(sqlite3.OperationalError('数据库不可写'))
        scheduler._finish_recording(job, 0, '')
        scheduler._media_repairs[job][0].result(timeout=5)
        with pytest.raises(sqlite3.OperationalError):
            scheduler._collect()
        fail(ValueError('该片无法整理'))
        scheduler._collect()
        assert source.is_file() and store.row("SELECT job_id FROM instances")['job_id'] == job
        assert store.row("SELECT status FROM jobs")['status'] == 'needs_reconcile'
    finally:
        scheduler.close()
        store.close()


def test_locked_archive_can_retry_the_same_file(tmp_path, valid_media, monkeypatch):
    with closing(Store(tmp_path/'work.db')) as store:
        _, job, source = prepare(store, tmp_path/'录像', valid_media)
        store.finish_worker(job, STARTED+43, 0)
        with monkeypatch.context() as m:
            def locked(*args):
                raise PermissionError('目标目录暂时被占用')
            m.setattr(recording_archive.os, 'link', locked)
            recording_archive.publish(store)
        assert '目标目录暂时被占用' in Queries(store).job(job)['archive_problem']
        assert source.is_file()
        with store.transaction():
            store.apply_control(dict(kind='reconcile', subject=job, payload_json='{}'), STARTED+45)
        recording_archive.publish(store)
        recording_archive.publish(store)
        assert not source.exists() and not store.rows("SELECT * FROM archive_file_errors")
        assert store.row("SELECT archive_state FROM segments")['archive_state'] == 'archived'


def test_console_and_upload_panel_survive_tail_error_and_retry_by_http(tmp_path, valid_media, monkeypatch):
    config = ServerConfig(tmp_path/'state', tmp_path/'录像', [1], static_root=tmp_path/'web')
    config.static_root.mkdir()
    (config.static_root/'index.html').write_text('切片管理', encoding='utf-8')
    with closing(Store(config.data_dir/'orchestrator.sqlite3')) as store:
        target, job, source = prepare(store, config.output_dir, valid_media)
        binding_settings(config.data_dir)
        journal = config.data_dir/'events.ndjson'
        journal.write_text(''.join(r['payload']+'\n' for r in store.rows(
            'SELECT payload FROM events WHERE job_id=? ORDER BY rowid', (job,))), encoding='utf-8')
        with store.transaction() as db:
            db.execute('UPDATE jobs SET event_log_path=? WHERE id=?', (str(journal), job))
            db.execute("UPDATE targets SET trusted_status='ended' WHERE id=?", (target,))

    allow_finish = threading.Event()
    original = recording_tail.settle
    def settle(*args):
        if not allow_finish.is_set():
            raise TypeError('模拟单片归档异常')
        return original(*args)
    monkeypatch.setattr(recording_tail, 'settle', settle)

    def factory(*args, **kwargs):
        return Scheduler(*args, **kwargs, auto_scan=False, pool=SimpleNamespace(refresh=lambda: []),
                         query_executor=DeferredQueries(), process_probe=lambda _: 'absent')
    runtime = Runtime(config, factory)
    app = create_app(config, runtime, platform=Platform().client)
    with serve_http(app) as url, httpx.Client(base_url=url, trust_env=False) as client:
        def wait_job(status):
            deadline = time.monotonic() + 6
            while time.monotonic() < deadline:
                row = client.get('/api/jobs/'+job).raise_for_status().json()
                if row['status'] == status:
                    return row
                time.sleep(.05)
            pytest.fail(f'原任务未进入 {status}，当前记录为 {row}')

        assert '模拟单片归档异常' in wait_job('archive_failed')['archive_problem'] and source.is_file()
        assert client.get('/segments').text == '切片管理'
        assert client.get('/api/system').json()['scheduler_running']
        assert client.get('/api/uploads/panel?page=overview', headers={'Host': '127.0.0.1:8000'}).json()['ready']
        allow_finish.set()
        ack = client.post('/api/reconcile', json={'job_id': job}, headers={'Idempotency-Key': str(uuid4())})
        ack.raise_for_status()
        assert wait_job('finished_with_warnings')['archive_problem'] is None
        assert client.get('/api/jobs?active=true').json()['total'] == 0
        history, = client.get('/api/jobs?active=false').json()['items']
        assert history['id'] == job
        deadline = time.monotonic() + 6
        while True:
            clip, = client.get('/api/segments').json()['items']
            if clip['file_path'] or time.monotonic() >= deadline:
                break
            assert clip['file_hint'] == '待归档'
            time.sleep(.05)
        assert clip['is_final'] and Path(clip['file_path']).read_bytes() == valid_media.read_bytes()
        assert client.get('/api/system').json()['scheduler_running'] and runtime.failure is None
