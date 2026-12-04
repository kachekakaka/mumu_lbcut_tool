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
            assert store.row("SELECT is_final FROM segments")['is_final'] == 0
            assert store.row("SELECT status FROM jobs WHERE id=?", (job,))['status'] == 'archive_failed'
            assert '第 1 片归档失败' in Queries(store).job(job)['archive_problem']
            assert store.row("SELECT status FROM instances")['status'] == 'idle'
            assert store.create_pending(target, STARTED+50) is None
            assert source.is_file()
        other = add_job(store, store.add_target('live-b'), room(number='1300'), STARTED+50)
        with store.transaction() as db:
            db.execute("UPDATE instances SET status='busy',job_id=?", (other,))
            db.execute("UPDATE jobs SET status='running',vmindex=1 WHERE id=?", (other,))
            result = store.apply_control(dict(kind='reconcile', subject=job, payload_json='{}'), STARTED+60)
            assert result['job_ids'] == [job]
        for _ in range(2):
            scheduler.reconcile(job)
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
            row = db.execute("SELECT id,payload FROM events WHERE job_id=? AND kind='segment_tail_candidate'", (job,)).fetchone()
            packet = json.loads(row['payload'])
            for change in ({'generation_id': 2}, {'file_path': str(source.parent/'other.mp4')},
                           {'run_id': 'other'}, {'room_identity_status': 'mismatch'}):
                db.execute("UPDATE events SET payload=? WHERE id=?", (json.dumps(packet | change), row['id']))
                assert session_ledger.gather_evidence(db, session)[1]
    finally:
        scheduler.close()
        store.close()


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
        with pytest.raises(sqlite3.OperationalError):
            scheduler._finish_recording(job, 0, '')
        fail(ValueError('该片无法整理'))
        scheduler._finish_recording(job, 0, '')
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
        clip, = client.get('/api/segments').json()['items']
        assert clip['is_final'] and Path(clip['file_path']).read_bytes() == valid_media.read_bytes()
        assert client.get('/api/system').json()['scheduler_running'] and runtime.failure is None
