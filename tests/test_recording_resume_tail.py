"""同一任务恢复的开采集次数，以及冻结片在查房、封口乱序时的最终归属。"""
from pathlib import Path
from queue import Queue
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest

from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import recording_archive, recording_tail
from src.orchestrator.storage import Store
from src.orchestrator.queries import Queries, quality_flags
from src.worker.continuous_pipeline import RecoveryTimeout
from src.worker.continuous_session import ContinuousSession
from test_session_deliveries import STARTED, add_job, capture, emit, finish_worker, room, start_clip
from test_scheduler_integration import observe, pump, system
from worker_harness import build_worker


@pytest.mark.parametrize('outcome', ['续录', 'manual_stop', 'anchor_offline', 'live_session_changed'])
def test_reentry_008_retries_capture_before_first_frame(monkeypatch, tmp_path, valid_media, media_tools, outcome):
    """回放 008 的次序：退回首页、原房已核实、新采集在写头前退出。"""
    from worker_harness import FakeStreamMonitor
    from src.worker.continuous_pipeline import ContinuousPipeline

    h = build_worker(monkeypatch, tmp_path, valid_media, total=52, segment=4)
    c = h.controller
    c.config.job_id = c.run_id
    c.config.session_key = '本场直播'
    c._admission_replies = Queue()
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready', lambda _: True)
    send = c.emitter.emit
    grants = []
    def admit(event, **fields):
        send(event, **fields)
        if event.event == 'adb_admission':
            grants.append(event.token)
            if len(h.pipelines) == 2:
                assert all(p.stopped for p in h.pipelines)
                if outcome != '续录':
                    c.request_stop(outcome)
            c._admission_replies.put([c.config.job_id, c.config.session_key, event.token])
    monkeypatch.setattr(c.emitter, 'emit', admit)
    surface = h.navigator_type.inspect_live_surface
    def home(nav, **kwargs):
        if not kwargs and len(h.pipelines) == 1 and 8 in h.pipelines[0].rows:
            return {'activity':'MainActivity', 'douyin_home':True, 'ui_available':True}
        return surface(nav, **kwargs)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', home)
    poll = ContinuousSession.poll_surface
    def poll_at_008(session):
        if session.epoch == 1 and session.latest_segment_index == 8 and session.last_readable_page != 'home':
            session.last_surface = 0
        poll(session)
    monkeypatch.setattr(ContinuousSession, 'poll_surface', poll_at_008)

    start = h.pipeline_type.start
    def start_capture(pipe):
        assert all(p.stopped for p in h.pipelines[:-1])
        start(pipe)
        if pipe.epoch == 2:
            assert c.identity_status.value.lower() == 'verified'
            pipe._end(0xC0000005)
            raise RecoveryTimeout.from_sample('capture_process_exited', 'scrcpy 退出 3221225477，分装器未收到 MKV 头',
                SimpleNamespace(available=False, frame_seq=0), None, h.clock.now, None)
        if pipe.epoch >= 3:
            pipe.fragmented_output = True
            pipe.started_at = pipe.begin
            pipe.monitor = FakeStreamMonitor()
            pipe.monitor.first_video_at = pipe.begin
            pipe.observe_restart = lambda deadline: ContinuousPipeline.observe_restart(
                pipe, deadline, h.clock.monotonic, h.clock.sleep)
    monkeypatch.setattr(h.pipeline_type, 'start', start_capture)
    assert c.run() == 0
    events = h.events()
    aborted, = (e for e in events if e['event'] == 'segment_aborted' and e['segment_index'] == 8)
    assert aborted['reason'] == 'runtime_left_live_page' and Path(aborted['file_path']).is_file()
    failure, = (e for e in events if e['event'] == 'recovery_attempt_failed')
    assert failure['reason'] == 'capture_process_exited' and failure['progress']['frame_seq'] == 0
    assert failure['progress']['mux_seconds'] is None
    assert len(set(grants)) == len(grants) and len(grants) >= 3
    assert len({e['job_id'] for e in events}) == len({e['run_id'] for e in events}) == 1
    healed = [e for e in events if e['event'] == 'stall_healed']
    if outcome != '续录':
        assert not healed and len(h.pipelines) == 2 and events[-1]['reason'] == outcome
        return
    assert len(h.pipelines) == 3 and all(p.stop_count == 1 for p in h.pipelines)
    success, = healed
    assert success['action'] == 'capture_recovered' and success['room_identity_status'] == 'verified'
    assert failure['generation_id'] < success['generation_id'] and h.pipelines[2].span() > 10
    clip, = (e for e in events if e['event'] == 'segment_finished' and e['segment_index'] == 9)
    assert not clip['is_final'] and clip['generation_id'] == success['generation_id']
    assert clip['room_identity_status'] == 'verified' and clip['decoded_file']
    subprocess.run([media_tools.ffmpeg, '-v', 'error', '-xerror', '-i', clip['file_path'],
                    '-map', '0:v:0', '-map', '0:a:0', '-f', 'null', '-'], check=True, timeout=15)


def test_running_job_can_be_readmitted_once(system):
    env = system
    env.store.add_target('A', now=env.clock())
    observe(env, {'A': RoomStatus.LIVE})
    pump(env, lambda: env.store.row("SELECT id FROM jobs WHERE status='running'"))
    child, = env.children
    replies = []
    child.admit = lambda token: replies.append(token) or True
    event = child.emit('adb_admission', session_key=child.spec.session_key, token='恢复')
    env.scheduler._collect()
    env.scheduler._check_admissions()
    env.scheduler._query_results()
    child.on_event(event)
    env.scheduler._collect()
    env.scheduler._check_admissions()
    env.scheduler._query_results()
    assert replies == ['恢复'] and env.children == [child]


@pytest.mark.parametrize("outcome", ["续录", "manual_stop", "anchor_offline"])
def test_cooldown_keeps_old_worker_and_checks_session_again(monkeypatch,tmp_path,valid_media,outcome):
    import time
    h = build_worker(monkeypatch,tmp_path,valid_media,total=18,segment=30,crashes=(1,))
    c = h.controller
    c.config.session_key = "本场"
    c._admission_replies = Queue()
    h.clock.strftime, h.clock.localtime = time.strftime, time.localtime
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready',lambda _:True)
    notices = []
    send = c.emitter.emit
    def notice(event,**fields):
        send(event,**fields)
        if event.event == "adb_admission":
            notices.append(event.token)
            c._admission_replies.put([c.config.job_id,c.config.session_key,event.token])
    monkeypatch.setattr(c.emitter,"emit",notice)
    opened = h.pipeline_type.start
    def start(pipe):
        assert all(prev.stopped for prev in h.pipelines[:-1])
        opened(pipe)
        if 2 <= pipe.epoch <= 5:
            raise RecoveryTimeout("file_progress_stalled","模拟连续封装停滞")
    monkeypatch.setattr(h.pipeline_type,"start",start)
    waits = []
    def cooldown(delay):
        assert c._wait_reason == "恢复过于频繁，正在冷却"
        assert all(pipe.stopped for pipe in h.pipelines)
        waits.append(delay)
        if outcome == "续录":
            h.clock.sleep(delay)
        else:
            c.request_stop(outcome)
    monkeypatch.setattr(c.stop_event,"wait",cooldown)
    exit_code = c.run()
    assert waits and sum(pipe.start_count for pipe in h.pipelines)==len(h.pipelines)
    assert len(set(notices))==len(notices)
    if outcome == "续录":
        assert exit_code == 0 and sum(waits) >= 290 and len(h.pipelines)==6
        assert any(e['event']=='stall_healed' for e in h.events())
    else:
        assert len(h.pipelines)==3 and not any(e['event']=='stall_healed' for e in h.events())
        assert exit_code == 0


def test_query_started_at_55_returned_at_65(tmp_path):
    store = Store(tmp_path/'test.db')
    try:
        target = store.add_target('live-a')
        job = add_job(store, target, room(), STARTED)
        start_clip(store, job, 1, tmp_path/'a.mp4', STARTED)
        session = store.row('SELECT session_key FROM jobs WHERE id=?', (job,))['session_key']
        with store.transaction() as db:
            for sent, received in [(35, 36), (55, 65)]:
                meta = dict(target_id=target, session_key=session, observed_at=STARTED+sent)
                recording_tail.observe(db, meta, ResolvedRoom('live-a', RoomStatus.ENDED),
                                       STARTED+received, 1000+received, 10)
        check = store.row('SELECT * FROM tail_room_checks WHERE job_id=?', (job,))
        assert check['confirmed_at'] == STARTED+65
        assert not recording_tail.near_end(dict(detected_at=STARTED+10, last_media_at=STARTED,
                                               last_media_mono=1000), check)
    finally:
        store.close()


@pytest.mark.parametrize("end", ["续录", "manual_stop", "anchor_offline", "live_session_changed"])
def test_successful_restarts_count_before_third_admission(monkeypatch, tmp_path, valid_media, end):
    import time
    h = build_worker(monkeypatch, tmp_path, valid_media, total=18, segment=30, crashes=(1, 2, 3))
    c = h.controller
    c.config.session_key = '原场次'
    c._admission_replies = Queue()
    h.clock.strftime, h.clock.localtime = time.strftime, time.localtime
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready', lambda _: True)
    grants = []
    send = c.emitter.emit
    def reply(event, **fields):
        send(event, **fields)
        if event.event == 'adb_admission':
            grants.append((event.token, h.clock.monotonic()))
            c._admission_replies.put([c.config.job_id, c.config.session_key, event.token])
    monkeypatch.setattr(c.emitter, 'emit', reply)
    boundary = []
    def wait(delay):
        assert c._wait_reason == '恢复过于频繁，正在冷却'
        assert len(h.pipelines) == 3 and all(p.stopped for p in h.pipelines)
        assert len(grants) == 3
        elapsed = h.clock.monotonic() - c._recovery_times[0]
        if elapsed < 299 - 1e-6:
            h.clock.sleep(min(delay, 299-elapsed))
        else:
            boundary.append(elapsed)
            if end == '续录':
                h.clock.sleep(delay)
            else:
                c.request_stop(end)
    monkeypatch.setattr(c.stop_event, 'wait', wait)
    assert c.run() == 0
    assert boundary[0] == pytest.approx(299)
    assert len(set(token for token, _ in grants)) == len(grants)
    assert len(h.pipelines) == (4 if end == '续录' else 3)
    assert sum(e['event'] == 'stall_healed' for e in h.events()) == (3 if end == '续录' else 2)
    if end == '续录':
        assert grants[3][1] >= grants[1][1] + 300


@pytest.mark.parametrize('late', ['封装进程', '传输线程'])
@pytest.mark.parametrize('outcome', ['恢复', '重新进房', '停止'])
def test_single_worker_reconnect(monkeypatch, tmp_path, valid_media, late, outcome):
    import threading
    import time

    h = build_worker(monkeypatch, tmp_path, valid_media, total=18, segment=30, crashes=(1,))
    c = h.controller
    c.config.session_key = 'test-session'
    c._admission_replies = Queue()
    tokens, children, retired = [], [], []
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready', lambda _: True)
    send = c.emitter.emit
    def notice(event, **kwargs):
        send(event, **kwargs)
        if event.event == 'adb_admission':
            tokens.append(event.token)
            if outcome == '停止' and len(tokens) == 2:
                c.request_stop('manual_stop')
            for token in (tokens[0], event.token, event.token):
                c._admission_replies.put([c.config.job_id, c.config.session_key, token])
    monkeypatch.setattr(c.emitter, 'emit', notice)
    start, stop = h.pipeline_type.start, h.pipeline_type.stop
    def open_pipe(pipe):
        assert all(p.poll() is not None for p in children)
        assert all(done.is_set() for done in retired)
        children.append(subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(45)']))
        start(pipe)
        if pipe.epoch > 1:
            h.clock.sleep(5)
            c._admission_replies.put([c.config.job_id, c.config.session_key, tokens[-1]])
            if outcome == '重新进房' and pipe.epoch == 2:
                raise TimeoutError('测试首帧后第 5 秒停滞')
            h.clock.sleep(5)
    def close_pipe(pipe, *args, **kwargs):
        if not pipe.stopped:
            children[-1].terminate()
            children[-1].wait(timeout=5)
            if pipe.epoch == 1:
                done = threading.Event()
                retired.append(done)
                if late == '封装进程':
                    mux = subprocess.Popen([sys.executable, '-c', 'import time;time.sleep(.3)'])
                    wait = lambda: mux.wait(timeout=5)
                else:
                    thread = threading.Thread(target=time.sleep, args=(.3,))
                    thread.start()
                    wait = thread.join
                for _ in range(2):
                    c._admission_replies.put([c.config.job_id, c.config.session_key, tokens[0]])
                    pipe.stop_wait_hook()
                    assert len(children) == 1
                wait()
                done.set()
        return stop(pipe, *args, **kwargs)
    monkeypatch.setattr(h.pipeline_type, 'start', open_pipe)
    monkeypatch.setattr(h.pipeline_type, 'stop', close_pipe)
    try:
        code = c.run()
        assert len(children) == {'恢复': 2, '重新进房': 3, '停止': 1}[outcome]
        assert len(set(tokens)) == len(tokens)
        assert any(e.get('wait_reason') == '正在等待旧采集退出' for e in h.events())
        if outcome != '停止':
            assert code == 0
            assert sum(e['event'] == 'stall_healed' for e in h.events()) == 1
    finally:
        for p in children:
            if p.poll() is None:
                p.kill()
                p.wait()


@pytest.mark.parametrize(('end', 'expect'), [(60, True), (60.01, False), (65, False), (300, False)])
def test_return_time_and_video_clock(end, expect):
    session = object.__new__(ContinuousSession)
    session.clock = lambda: 1030
    session.pipe = SimpleNamespace(monitor=SimpleNamespace(last_frame_at=1000), last_mux_advance=1029)
    event = session.media_evidence('video_frozen')
    assert event['last_media_mono'] == 1000
    last = event['last_media_at']
    check = dict(first_ended=last+35, last_live=None, confirmed_at=last+end, confirmed_mono=1000+end)
    assert recording_tail.near_end(event, check) == expect
    assert not recording_tail.near_end(dict(event, last_media_mono=None), check)
    assert not recording_tail.near_end(event, dict(check, last_live=last+2))


def test_end_query_before_freeze_and_mux_clock():
    check = dict(first_ended=1018.260, confirmed_at=1034.765, confirmed_mono=534.765, last_live=None)
    for detected in (1015, 1022.36):
        assert recording_tail.near_end(dict(last_media_at=1000, last_media_mono=500, detected_at=detected), check)
    assert recording_tail.near_end(dict(last_media_at=1019, last_media_mono=519, detected_at=1022), check)
    assert not recording_tail.near_end(dict(last_media_at=1035, last_media_mono=535), check)
    session = object.__new__(ContinuousSession)
    session.clock = lambda: 600
    session.pipe = SimpleNamespace(monitor=SimpleNamespace(last_frame_at=580), last_mux_advance=520)
    event = session.media_evidence('file_progress_stalled')
    assert event['last_media_mono'] == 520
    assert not recording_tail.near_end(event, dict(check, confirmed_mono=600, confirmed_at=event['last_media_at']+80))
    session.pipe.last_mux_advance = None
    assert session.media_evidence('file_progress_stalled')['last_media_at'] is None


@pytest.mark.parametrize('first', ['candidate', 'healed'])
def test_resumed_short_clip_before_next_seal(tmp_path, valid_media, first):
    store = Store(tmp_path/'test.db')
    try:
        job = add_job(store, store.add_target('live-a'), room(), STARTED)
        directory = capture(store, job, tmp_path/'录像', start_index=5)
        path = directory/'part_000005.mp4'
        shutil.copyfile(valid_media, path)
        start_clip(store, job, 5, path, STARTED)
        emit(store,job,'stall_detected',STARTED+1,reason='capture_process_exited')
        start_clip(store, job, 6, capture(store, job, tmp_path/'录像', start_index=6)/'part_000006.mp4', STARTED+3)
        def candidate():
            return emit(store, job, 'segment_tail_candidate', STARTED+7, segment_index=5, generation_id=5,
                duration_sec=2.2065, file_size_mb=.1, reason='startup_left_live_page', recovery_attempt_failed=True,
                file_path=str(path), room_identity_status='verified')
        def healed():
            return emit(store, job, 'stall_healed', STARTED+13, first_segment_index=6, generation_id=6,
                        interrupted_indices=[5], room_identity_status='verified')
        early, late = (candidate, healed) if first == 'candidate' else (healed, candidate)
        one = early()
        if first == 'candidate':
            assert '续录尝试中断' in Queries(store).segment(job, 5)['reason']['detail']
            emit(store,job,'recovery_attempt_failed',STARTED+8,reason='startup_left_live_page',interrupted_indices=[5])
            assert Queries(store).segment(job, 5)['retry_failure']['code'] == 'startup_left_live_page'
            assert Queries(store).job(job)['recovery_context']['last_failure']['code'] == 'startup_left_live_page'
        two = late()
        store.close()
        store = Store(tmp_path/'test.db')
        for event in [one, two]:
            store.record_event(job, event, STARTED+14, replay=True)
        result = Queries(store).segment(job, 5)
        assert (result['status'],result['resumed_index'],result['reason']['code']) == ('aborted',6,'startup_left_live_page')
        assert 'retry_failure' not in result
        assert result['duration_sec'] == 2.2065 and path.exists()
        assert Queries(store).segment(job, 6)['status'] == 'started'
        assert len(store.rows('SELECT * FROM segment_recoveries')) == 1
    finally:
        store.close()


@pytest.mark.parametrize('before', [True, False])
def test_duration_only_applies_to_matching_interruption(tmp_path, before):
    store = Store(tmp_path/'test.db')
    try:
        job = add_job(store, store.add_target('live-a'), room(), STARTED)
        path = tmp_path/'004.mp4'
        start_clip(store, job, 4, path, STARTED)
        def measure(p):
            return emit(store, job, 'segment_measured', STARTED+10, segment_index=4, file_path=str(p),
                        duration_sec=1053.766, file_size_mb=10, room_identity_status='verified')
        measure(tmp_path/'other.mp4')
        if before:
            measure(path)
        emit(store, job, 'segment_aborted', STARTED+11, segment_index=4,
             file_path=str(path), reason='capture_process_exited')
        if not before:
            assert Queries(store).segment(job, 4)['duration_sec'] is None
            measure(path)
        clip = Queries(store).segment(job, 4)
        assert (clip['duration_sec'],clip['status'],clip['reason']['code']) == (1053.766,'aborted','capture_process_exited')
    finally:
        store.close()


@pytest.mark.parametrize('before', [True, False])
def test_review_clip_needs_same_file_decoded_evidence_after_restart(tmp_path, before):
    dbfile = tmp_path / 'review.db'
    store = Store(dbfile)
    try:
        job = add_job(store, store.add_target('live-a'), room(), STARTED)
        folder = capture(store, job, tmp_path / 'recordings')
        path = folder / 'part_000001.mp4'
        path.write_bytes(b'fixture file identity')
        owned = dict(segment_index=1, file_path=str(path), generation_id=1,
                     room_identity_status='unconfirmed')
        emit(store, job, 'segment_started', STARTED, **owned, playback_started_at=STARTED)
        def measurement(**fields):
            return emit(store, job, 'segment_measured', STARTED + 13,
                        **(owned | dict(duration_sec=12.5, file_size_mb=1) | fields))
        measurement()
        measurement(generation_id=2, decoded_file=recording_archive.identity(path))
        measurement(file_path=str(path.with_suffix('.other')), decoded_file=recording_archive.identity(path))
        if before:
            measurement(decoded_file=recording_archive.identity(path))
        emit(store, job, 'segment_aborted', STARTED + 13, **owned, reason='capture_process_exited',
             interruption_reason='capture_device_disconnected')
        query = Queries(store)
        if not before:
            assert query.segment(job, 1)['playback_state'] == 'pending'
            event = measurement(decoded_file=recording_archive.identity(path))
            store.record_event(job, event, STARTED + 20, replay=True)
        emit(store, job, 'segment_quality_warning', STARTED + 14, segment_index=1, generation_id=2,
             flag='identity_mismatch', position_kind='media', offset_sec=1, identity_risk_number=1)
        measurement()
        store.close()
        store = Store(dbfile)
        query = Queries(store)
        clip = query.segment(job, 1)
        assert clip['playable_duration_sec'] == 12.5 and clip['playback_state'] == 'verified'
        assert clip['interruption_reason']['code'] == 'capture_device_disconnected'
        assert clip['file_hint'] == '待核对' and clip['file_path'] is None
        assert [r['flag'] for r in clip['quality_flags']] == ['identity_unconfirmed']
        assert store.row('select archive_state from segments where job_id=?', (job,))['archive_state'] == 'review_preparing'
        path.write_bytes(b'different recording')
        assert query.segment(job, 1)['playback_state'] == 'changed'
        measurement(decoded_file=recording_archive.identity(path))
        assert query.segment(job, 1)['playback_state'] == 'conflict'
        path.unlink()
        assert query.segment(job, 1)['playable_duration_sec'] is None
    finally:
        store.close()


def test_failed_decode_keeps_interruption_and_shows_reason(tmp_path):
    store = Store(tmp_path/'failed.db')
    try:
        job = add_job(store, store.add_target('test'), room(), STARTED)
        path = tmp_path / 'recording.mp4'
        start_clip(store, job, 1, path, STARTED)
        fields = dict(segment_index=1, file_path=str(path))
        emit(store, job, 'segment_aborted', STARTED+10, **fields, reason='runtime_left_live_page')
        emit(store, job, 'segment_measured', STARTED+11, **fields, validation_error='缺少音轨')
        clip = Queries(store).segment(job, 1)
        assert (clip['interruption_reason']['code'],clip['playback_state'],clip['playback_error']) == (
            'runtime_left_live_page','failed','缺少音轨')
        assert clip['playable_duration_sec'] is None
    finally:
        store.close()


@pytest.mark.parametrize(('suspect','trigger','continued','kind','offset'),
    [(0,1012,False,'trigger',12),(0,None,False,'unknown',None),(1000,1002,False,'start',0),
     (980,1002,True,'continued',None),(998,1002,False,'trigger',2),(1101,1102,False,'unknown',None)])
def test_quality_positions(suspect, trigger, continued, kind, offset):
    flag, = quality_flags([dict(flag='static_picture', suspected_start_time=suspect, triggered_at=trigger,
                                timestamp=trigger, continued=continued)], 1000, 100)
    assert (flag['position_kind'],flag['offset_sec']) == (kind,offset)


@pytest.mark.parametrize('cause', ['startup_left_live_page','file_progress_stalled','before_identity'])
def test_failed_recovery_then_ten_seconds_across_cuts(monkeypatch,tmp_path,valid_media,cause):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=24, segment=5, crashes=(1,))
    c = h.controller
    c.config.session_key = 'same-session'
    c.config.job_id = 'test-job'
    c._admission_replies = Queue()
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready', lambda _: True)
    send = c.emitter.emit
    def notice(event, **kwargs):
        send(event, **kwargs)
        if event.event == 'adb_admission':
            c._admission_replies.put([c.config.job_id,c.config.session_key,event.token])
    monkeypatch.setattr(c.emitter, 'emit', notice)
    monkeypatch.setattr(h.pipeline_type, 'started_at', property(lambda p:p.begin), raising=False)
    surface = h.navigator_type.inspect_live_surface
    def inspect(nav, **kwargs):
        p = h.pipelines[-1] if h.pipelines else None
        if p and p.epoch == 2 and not p.stopped and (
                (cause == 'before_identity' and p.span() >= .1) or
                (cause == 'startup_left_live_page' and p.span() >= 2)):
            return {'activity':'launcher','ui_available':True}
        return surface(nav, **kwargs)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', inspect)
    start = h.pipeline_type.start
    def open_pipe(p):
        start(p)
        if cause == 'before_identity' and p.epoch == 2:
            h.clock.sleep(.2)
            p.fragment_updates()
    monkeypatch.setattr(h.pipeline_type,'start',open_pipe)
    def observation(p, deadline):
        assert all(q.stopped for q in h.pipelines if q is not p)
        if p.epoch == 2:
            h.clock.sleep(2.2)
            raise RecoveryTimeout('file_progress_stalled', '封装时长停止增长',
                                  {'frame_seq':55, 'mux_seconds':2.0})
        h.clock.sleep(10.1)
        assert not any(e['event']=='stall_healed' for e in h.events())
    monkeypatch.setattr(h.pipeline_type,'observe_restart',observation,raising=False)
    assert c.run() == 0
    events = h.events()
    healed, = [e for e in events if e['event']=='stall_healed']
    failure, = [e for e in events if e['event']=='recovery_attempt_failed']
    if cause != 'before_identity':
        assert failure['progress'] == {'frame_seq':55, 'mux_seconds':2.0}
    if cause == 'before_identity':
        discarded, = [e for e in events if e.get('action')=='discarded' and e['event']=='capture_startup']
        assert failure['reason'] == discarded['reason'] == 'startup_left_live_page'
        assert discarded['room_identity_status'] == 'unconfirmed' and Path(discarded['directory']).is_dir()
        assert not any(e['event']=='segment_tail_candidate' for e in events)
    else:
        short, = [e for e in events if e['event']=='segment_tail_candidate']
        assert short['reason'] == failure['reason'] == cause and short['recovery_attempt_failed']
        assert Path(short['file_path']).is_file() and short['room_identity_status'] == 'verified'
        assert short['segment_index'] in healed['interrupted_indices']
    assert len(h.pipelines) == 3 and healed['first_segment_index'] == h.pipelines[-1].base
    assert max(e.get('segment_index',0) for e in events if e['event_seq'] < healed['event_seq']) >= healed['first_segment_index']+2


def test_four_interrupted_measurements_do_not_queue_behind_normal_validation(monkeypatch,tmp_path,valid_media):
    from threading import Event
    from src.worker.segment_verifier import finalize_segment
    from concurrent.futures import ThreadPoolExecutor

    busy, release = Event(), Event()
    attempts, emitted = [], []
    def slow_probe(path, probe):
        attempts.append(path)
        busy.set()
        release.wait(10)
        raise TimeoutError('模拟媒体探测超时')
    monkeypatch.setattr('src.worker.continuous_session.verify_playable_mp4', slow_probe)
    session = object.__new__(ContinuousSession)
    session.measurement = None
    session.media_tools = SimpleNamespace(ffprobe=None)
    session.c = SimpleNamespace(emitter=SimpleNamespace(emit=lambda event, **kw:emitted.append(event)))
    session.ledger = {i:dict(path=valid_media, identity_context={}) for i in range(1,6)}
    with ThreadPoolExecutor(1) as session.measure_pool, ThreadPoolExecutor(2) as normal:
        session.measure_interrupted(1)
        try:
            assert busy.wait(5)
            for i in range(2,5):
                session.measure_interrupted(i)
            session.pending = {5:normal.submit(finalize_segment, valid_media, valid_media)}
            session.pending[5].result(timeout=12)
            session.collect()
            assert not session.pending and [e.event for e in emitted] == ['segment_finished']
            assert attempts == [valid_media]
        finally:
            release.set()
        with pytest.raises(TimeoutError):
            session.measurement[2].result(timeout=5)
        session.collect_measurement()
        assert session.measurement is None and len(emitted) == 2
        assert emitted[-1].validation_error == '模拟媒体探测超时'
    from src.worker.segment_verifier import verify_segment_file
    for path in [tmp_path/'missing.mp4', tmp_path/'broken.mp4']:
        if path.name.startswith('broken'):
            path.write_bytes(b'broken')
        assert not verify_segment_file(path,timeout=3,require_mp4=True).is_valid


@pytest.mark.parametrize('newer', ['空文件', '可用', '损坏', '尚未核实', '迟到首帧','手动停止','采集编号缺失'])
@pytest.mark.parametrize('query_first', [True, False])
def test_file_and_confirmation_order(tmp_path, valid_media, newer, query_first):
    store = Store(tmp_path/'test.db')
    try:
        target = store.add_target('live-a')
        job = add_job(store, target, room(), STARTED-5)
        root = tmp_path/'录像'
        def candidate(index):
            directory = capture(store, job, root, start_index=index)
            path = directory/f'part_{index:06d}.mp4'
            shutil.copyfile(valid_media, path)
            start_clip(store, job, index, path, STARTED+index)
            return emit(store, job, 'segment_tail_candidate', STARTED+9, segment_index=index,
                        file_path=str(path), reason='video_frozen', generation_id=index, last_media_mono=1000+index,
                        last_media_at=STARTED+index, detected_at=STARTED+5,
                        room_identity_status='verified', duration_sec=1, file_size_mb=.01)
        # 首片已开录，接下来冻结封口和两次查房结果可按任一顺序进入调度。
        directory = capture(store, job, root)
        path = directory/'part_000001.mp4'
        shutil.copyfile(valid_media, path)
        start_clip(store, job, 1, path, STARTED)
        emit(store, job, 'segment_quality_warning', STARTED+2, segment_index=1, flag='overlay', generation_id=None)
        emit(store, job, 'segment_quality_warning', STARTED+3, segment_index=1, flag='static_picture')
        def first_seal():
            return emit(store, job, 'segment_tail_candidate', STARTED+9, segment_index=1,
                        file_path=str(path), reason='video_frozen', generation_id=1, last_media_mono=1000,
                        last_media_at=STARTED, detected_at=STARTED+5,
                        room_identity_status='verified', duration_sec=1, file_size_mb=.01)
        def confirm():
            ended = ResolvedRoom('live-a', RoomStatus.ENDED)
            session = store.row('SELECT session_key FROM jobs WHERE id=?', (job,))['session_key']
            with store.transaction() as db:
                for start, returned in [(10, 12), (25, 28)]:
                    meta = dict(target_id=target, session_key=session, observed_at=STARTED+start)
                    recording_tail.observe(db, meta, ended, STARTED+returned, 1000+returned, 10)
        if query_first:
            confirm()
        e = first_seal()
        if newer == '可用':
            candidate(2)
        elif newer == '损坏':
            second = capture(store, job, root, start_index=2)/'part_000002.mp4'
            start_clip(store, job, 2, second, STARTED+8)
            emit(store, job, 'segment_aborted', STARTED+10, segment_index=2,
                 file_path=str(second), reason='validation_failed: 损坏')
        elif newer == '迟到首帧':
            # 已确认采集过有效帧，但没有取得新片记录。首帧即使迟到也要阻止前片升级。
            late = emit(store, job, 'capture_session', STARTED+12, action='started',
                        generation_id=2, first_media_observed_at=STARTED+8)
            store.record_event(job, late, STARTED+15, replay=True)
        elif newer == '采集编号缺失':
            emit(store, job, 'capture_session', STARTED+12, action='started', generation_id=None)
        else:
            emit(store, job, 'capture_startup', STARTED+12, action='discarded', generation_id=2,
                 media_state='empty' if newer in ('空文件','手动停止') else 'unknown')
        if not query_first:
            confirm()
        assert store.row('SELECT SUM(is_final) AS n FROM segments')['n'] == 0
        store.request_stop(job, 'manual_stop' if newer == '手动停止' else 'anchor_offline')
        store.close()
        store = Store(tmp_path/'test.db')
        store.record_event(job, e, STARTED+90, replay=True)
        finish_worker(store, job, STARTED+91)
        store.finish_worker(job, STARTED+92, 0)
        recording_archive.publish(store)
        rows = store.rows('SELECT * FROM segments ORDER BY segment_index')
        finals = [r['segment_index'] for r in rows if r['is_final']]
        assert finals == {'空文件': [1], '可用': [2], '损坏': [], '尚未核实': [], '迟到首帧': [], '手动停止': [], '采集编号缺失': []}[newer]
        assert Path(rows[0]['file_path']).read_bytes() == valid_media.read_bytes()
        if newer in ('损坏', '尚未核实', '迟到首帧'):
            assert '末尾覆盖待核对' in rows[0]['reason']
    finally:
        store.close()
