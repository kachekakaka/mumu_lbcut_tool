"""持续分装与可见遮挡恢复：真实逻辑、隔离媒体/设备边界。"""
from pathlib import Path
import json
import shutil
import subprocess
import time
from unittest.mock import Mock
import pytest

from src.worker.continuous_pipeline import Fragment, ContinuousPipeline
from src.worker.navigator import WorkerNavigator
from src.mvp.dep_manager import MediaTools



def test_overlay_back_rechecks_and_does_not_leave_clean_live(monkeypatch):
    nav=WorkerNavigator.__new__(WorkerNavigator)
    commands=[]
    nav._adb=lambda *args,**kw: commands.append(args) or ''
    nav._navigation_sleep=lambda *a: True
    states=iter([{'activity':'LivePlayActivity','overlay':'live_panel_window','ui_available':True},
                 {'activity':'LivePlayActivity','overlay':None,'ui_available':True}])
    nav.inspect_live_surface=lambda **kw:next(states)
    assert nav.dismiss_live_overlay(time.monotonic()+10,lambda:False)
    assert commands==[('shell','input','keyevent','4')]
    nav.inspect_live_surface=lambda **kw:{'activity':'LivePlayActivity','overlay':None,'ui_available':True}
    commands.clear();assert nav.dismiss_live_overlay(time.monotonic()+10,lambda:False)
    assert commands==[]


def test_production_capture_command_preserves_encoded_media(monkeypatch, tmp_path):
    import io
    from types import SimpleNamespace
    import src.worker.continuous_pipeline as module

    commands = []
    class Pipe:
        name = 'synthetic-pipe'
        error = None
        def __init__(self, job):
            pass
        def start(self, sink, tap):
            pass
    def spawn(command, **kwargs):
        commands.append(command)
        return SimpleNamespace(stdin=io.BytesIO(), stdout=io.BytesIO(), poll=lambda: None)

    monkeypatch.setattr(module, 'NamedPipeBridge', Pipe)
    monkeypatch.setattr(module, 'StreamMonitor', Mock())
    monkeypatch.setattr(module, 'PipelineLogDrainer', Mock())
    monkeypatch.setattr(module.subprocess, 'Popen', spawn)
    pipeline = ContinuousPipeline('synthetic', tmp_path, 'scrcpy.exe', 'adb.exe', 2, 'ffmpeg.exe')
    def first_media():
        (pipeline.directory / 'part_000001.mp4').write_bytes(b'first'*240)
        return True
    pipeline.wait_hook = first_media
    try:
        pipeline.start()
        muxer, capture = commands
        assert {'--record-format=mkv', '--no-window', '--no-control'} <= set(capture)
        assert muxer[muxer.index('-c') + 1] == 'copy' and '-r' not in muxer
    finally:
        pipeline._progress_thread.join(2)
        pipeline._mux_log.close()


def test_fragment_cursor_handles_half_line_rotation_and_replacement(tmp_path):
    p = ContinuousPipeline('synthetic', tmp_path, 'scrcpy.exe', 'adb.exe', 2, 'ffmpeg.exe')
    p.directory.mkdir()
    first = p.directory / 'part_000001.mp4'
    first.touch()
    assert p.fragment_updates() == [Fragment(1, first, False)]
    manifest = p.directory / 'segments.csv'
    manifest.write_bytes(b'part_000001.mp4,0,')
    assert p.fragment_updates() == []
    with manifest.open('ab') as stream:
        stream.write(b'2\n')
    second = p.directory / 'part_000002.mp4'
    second.touch()
    assert p.fragment_updates() == [Fragment(1, first, True, 0, 2), Fragment(2, second, False)]
    p.progress['out_time_us'] = '2600000'
    assert p.get_current_segment_elapsed() == pytest.approx(.6)
    assert p.fragment_updates() == []
    replacement = p.directory / 'rewritten.csv'
    replacement.write_bytes(b'part_000001.mp4,0,1\npart_000002.mp4,1,0.5\n')
    replacement.replace(manifest)
    assert [f.index for f in p.fragment_updates()] == [1, 2]
    assert p.timeline_invalid
    assert p.get_current_segment_elapsed() == pytest.approx(1.6)


def test_capture_error_after_total_duration_cutoff_is_tagged_expected(tmp_path,caplog):
    import logging
    from types import SimpleNamespace
    caplog.set_level(logging.INFO,logger='src.worker.continuous_pipeline')
    line='ERROR: Failed to write trailer to \\\\.\\pipe\\mumu_capture_x'
    p=ContinuousPipeline('synthetic',tmp_path,Path('scrcpy.exe'),Path('adb.exe'),2,
                         ffmpeg_exe=Path('ffmpeg.exe'),total_duration_sec=300)
    p._mux=SimpleNamespace(poll=lambda:None)
    p._log_capture_line(line)
    p._mux=SimpleNamespace(poll=lambda:0)
    p._log_capture_line(line)
    p.total_duration_sec=0
    p._log_capture_line(line)
    messages=[r.getMessage() for r in caplog.records]
    assert messages==['[capture] '+line,'[capture] (已录满总时长，预期收尾) '+line,'[capture] '+line]
    assert list(p.logs)==[line]*3


def test_real_controller_rotates_without_restarting_capture(monkeypatch,tmp_path,valid_media):
    from worker_harness import build_worker,assert_paired
    # 只替换 capture/muxer 输出边界；Controller、事件、封口校验、会话均真实执行。
    h=build_worker(monkeypatch,tmp_path,valid_media,total=7,segment=2)
    assert h.controller.run()==0
    events=h.events();terminals=assert_paired(events)
    assert len(terminals)>=3
    made=h.pipelines
    assert len(made)==1 and made[0].start_count==1 and made[0].stop_count==1
    assert sum(e.get('is_final',False) for e in terminals)==1
    assert all(e['event']=='segment_finished' for e in terminals)
    sessions=[e for e in events if e['event']=='capture_session']
    assert [e['action'] for e in sessions]==['started','stopped']


def test_runtime_overlay_recovery_keeps_same_capture_process(tmp_path):
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerStateMachine,WorkerState
    now=time.monotonic()
    emitted=[]
    nav=SimpleNamespace(dismiss_live_overlay=Mock(return_value=True),wait_live_picture=Mock(return_value=True))
    c=SimpleNamespace(stop_requested=False,current_generation_id=1,_navigator=nav,_watchdog=None,
        config=SimpleNamespace(stall_timeout_sec=10),target_room_id='123',
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),action_dispatcher=SimpleNamespace(post_action=lambda a:None))
    class Watchdog:
        def __init__(self,**kw):pass
        def start(self):pass
    s=ContinuousSession(c,'serial',Path('scrcpy'),Path('adb'),
                        MediaTools(Path('ffmpeg.exe'),Path('ffprobe.exe')),watchdog_factory=Watchdog)
    s.pipe=object();original=s.pipe;s.epoch=1;s.last_clear_wall=time.time()-5;s.last_surface=now
    s.ledger={1:{'epoch':1,'terminal':False,'wall':time.time()}}
    sync_count=[0]
    def sync(**kwargs):
        sync_count[0]+=1
        if sync_count[0]>=2:
            # 面板关闭期间后台已切到新文件，风险事件必须覆盖后发现的文件。
            s.ledger[2]={'epoch':1,'terminal':False,'wall':time.time()}
    s.sync=sync
    from concurrent.futures import Future
    s.surface_future=Future();s.surface_future.set_result({'activity':'LivePlayActivity','overlay':'live_panel_window','ui_available':True})
    s.surface_gen=1
    try:
        s.poll_surface()
        assert s.pipe is original
        assert c.state_machine.state==WorkerState.RECORDING
        assert nav.dismiss_live_overlay.call_count==1
        assert [e.action for e in emitted if e.event=='overlay_recovery']==['detected','closed']
        assert {e.segment_index for e in emitted if e.event=='segment_quality_warning'}=={1,2}
    finally:
        s.identity_probes.shutdown(wait=True);s.probes.shutdown(wait=True);s.pool.shutdown(wait=True)


@pytest.mark.parametrize('history', [32, 128, 512, 1024])
def test_recording_iteration_avoids_history_when_media_is_unchanged(monkeypatch, tmp_path, history):
    import io
    import statistics
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.controller import WorkerConfig, WorkerController
    from src.worker.events import WorkerEventEmitter

    stream = io.StringIO()
    controller = WorkerController(WorkerConfig(vmindex=77, target='123', output_dir=tmp_path,
        target_kind='room_id', expected_anchor_uid='456',
        heartbeat_interval_sec=.05), WorkerEventEmitter(stream))
    controller.target_room_id = '123'
    pipeline = ContinuousPipeline('fixture', tmp_path, 'scrcpy.exe', 'adb.exe', 2, 'ffmpeg.exe')
    pipeline.directory.mkdir()
    manifest = pipeline.directory / 'segments.csv'
    manifest.write_text(''.join(f'part_{idx:06d}.mp4,{idx-1},{idx}\n'
                                for idx in range(1, history+1)), encoding='utf-8')
    (pipeline.directory / f'part_{history+1:06d}.mp4').touch()
    pipeline.progress['out_time_us'] = str(history * 1_000_000 + 500_000)
    seeded = pipeline.fragment_updates()
    pipeline.monitor = SimpleNamespace(drain_events=lambda: [], fps=lambda sec: 15, unavailable=False,
                                       clock=lambda: 1.0)
    monkeypatch.setattr(pipeline, 'is_recording', lambda: True)

    cfg_time = [100.0]
    durations = []
    sync_durations = []
    last = time.perf_counter()
    def sleep(_seconds):
        nonlocal last
        durations.append((time.perf_counter() - last) * 1000)
        cfg_time[0] += .1
        last = time.perf_counter()
        if len(durations) >= 21:
            controller.request_stop()

    session = ContinuousSession(controller, 'fixture', 'scrcpy.exe', 'adb.exe',
        SimpleNamespace(), clock=lambda: cfg_time[0], sleeper=sleep)
    session.pipe, session.epoch = pipeline, 2
    session.latest_segment_index = history + 1
    class NoHistory(dict):
        def __iter__(self):
            pytest.fail('无变化循环访问了历史')
        items = values = keys = __iter__
        def __getitem__(self, key):
            if key <= history:
                pytest.fail(f'无变化循环访问了历史切片 {key}')
            return super().__getitem__(key)
    session.ledger = NoHistory({row.index: dict(epoch=2, terminal=row.closed) for row in seeded})
    pipeline._fragments = NoHistory(pipeline._fragments)
    from src.worker.continuous_session import IdentityRisk
    session.identity_risks[2] = [IdentityRisk(lower=1.0, wall=1.0)]
    session.start_epoch = lambda: True
    session.poll_identity = lambda **kw: False
    session.poll_surface = lambda: None
    session.close = lambda: None
    original_sync = session.sync
    def timed_sync():
        started = time.perf_counter()
        original_sync()
        sync_durations.append((time.perf_counter() - started) * 1000)
    session.sync = timed_sync
    original_open = Path.open
    read_sizes = []

    class TracedManifest:
        def __init__(self, file):
            self.file = file
        def __enter__(self):
            self.file.__enter__()
            return self
        def __exit__(self, *args):
            return self.file.__exit__(*args)
        def __getattr__(self, key):
            return getattr(self.file, key)
        def read(self):
            data = self.file.read()
            read_sizes.append(len(data))
            return data
    def tracked_open(path, *args, **kwargs):
        file = original_open(path, *args, **kwargs)
        return TracedManifest(file) if path == manifest else file
    monkeypatch.setattr(Path, 'open', tracked_open)
    monkeypatch.setattr(Path, 'glob', lambda *args, **kwargs: pytest.fail('无变化循环枚举了目录'))
    try:
        assert session.run() == 0
        assert read_sizes == [0] * 21
        heartbeats = [json.loads(line) for line in stream.getvalue().splitlines()
                      if '"heartbeat"' in line]
        assert len(heartbeats) == 21
        print(f'历史 {history} 片，旧行访问 0，旧字节重读 0，目录枚举 0，'
              f'sync 中位数 {statistics.median(sync_durations[1:]):.3f} ms，'
              f'整轮处理耗时中位数 {statistics.median(durations[1:]):.3f} ms')
    finally:
        session.identity_probes.shutdown()
        session.probes.shutdown()
        session.pool.shutdown()


def _make_stoppable_pipeline(tmp_path, *, capture_exit=2, mux_exit=0, log_disconnect=True,
                             bridge_done=True, bridge_error=None, capture_already_exited=False,
                             pre_disconnected=False, ignore_signal=False):
    import threading

    pipeline = ContinuousPipeline('synthetic', tmp_path, 'scrcpy.exe', 'adb.exe', 2, 'ffmpeg.exe')
    pipeline.directory.mkdir()
    signals = []

    class FakeBridge:
        def __init__(self):
            self.error = bridge_error
            self.done = threading.Event()
            self.cancel = threading.Event()
            self.bytes_forwarded = 2048
            self.last_read_at = time.monotonic()

        def join(self, timeout):
            return True

    bridge = FakeBridge()
    if capture_already_exited and bridge_done:
        bridge.done.set()

    class FakeProc:
        def __init__(self, pid, initial_code=None):
            self.pid = pid
            self.code = initial_code
            self.killed = False

        def poll(self):
            return self.code

        def wait(self, timeout=None):
            if self.code is None:
                raise subprocess.TimeoutExpired(['fake'], timeout)
            return self.code

        def kill(self):
            self.killed = True
            self.code = capture_exit

    mux = FakeProc(2002, initial_code=0 if capture_already_exited else None)

    class FakeCapture(FakeProc):
        def send_signal(self, sig):
            signals.append(sig)
            if not ignore_signal:
                self.code = capture_exit
                if bridge_done:
                    bridge.done.set()
                mux.code = mux_exit

        def kill(self):
            super().kill()
            if bridge_done:
                bridge.done.set()
            mux.code = mux_exit

    class FakeDrainer:
        def __init__(self):
            self.joined_timeout = None

        def join(self, timeout=2.0):
            self.joined_timeout = timeout
            if log_disconnect:
                pipeline._log_capture_line('WARN: Device disconnected')

    pipeline._proc = FakeCapture(1001, initial_code=capture_exit if capture_already_exited else None)
    pipeline._mux = mux
    pipeline.bridge = bridge
    pipeline._capture_drainer = FakeDrainer()
    if pre_disconnected:
        pipeline.device_disconnected = True
    return pipeline, signals


def test_stop_treats_windows_ctrl_break_disconnect_exit_2_as_graceful(monkeypatch, tmp_path):
    import signal
    import src.worker.continuous_pipeline as module

    monkeypatch.setattr(module.os, 'name', 'nt')
    expected_sig = getattr(signal, 'CTRL_BREAK_EVENT', signal.SIGINT)
    monkeypatch.setattr(module.signal, 'CTRL_BREAK_EVENT', expected_sig, raising=False)

    pipeline, signals = _make_stoppable_pipeline(tmp_path)
    assert pipeline.stop(timeout_sec=2) is True
    assert pipeline.get_exit_code() == 0
    # 二次调用 stop 应保持幂等且仍返回正常退出。
    assert pipeline.stop(timeout_sec=2) is True
    assert signals == [expected_sig]
    assert pipeline._capture_drainer.joined_timeout >= 1.0
    assert pipeline.stop_details['capture_exit'] == 2
    assert pipeline.stop_details['mux_exit'] == 0
    assert pipeline.stop_details['bridge_eof'] is True
    assert pipeline.stop_details['device_disconnected'] is True
    assert pipeline.stop_details['graceful_disconnect_on_stop'] is True


@pytest.mark.parametrize('scenario', ['already_exited', 'pre_disconnected'])
def test_stop_does_not_mask_preexisting_device_disconnect(monkeypatch, tmp_path, scenario):
    import signal
    import src.worker.continuous_pipeline as module

    monkeypatch.setattr(module.os, 'name', 'nt')
    monkeypatch.setattr(module.signal, 'CTRL_BREAK_EVENT',
                        getattr(signal, 'CTRL_BREAK_EVENT', signal.SIGINT), raising=False)

    pipeline, signals = _make_stoppable_pipeline(
        tmp_path,
        capture_already_exited=(scenario == 'already_exited'),
        pre_disconnected=True,
    )
    assert pipeline.stop(timeout_sec=2) is False
    assert pipeline.get_exit_code() == 2
    assert pipeline.stop_details['device_disconnected'] is True
    assert pipeline.stop_details['graceful_disconnect_on_stop'] is False
    if scenario == 'already_exited':
        assert signals == []


@pytest.mark.parametrize('case,kwargs,expected_code', [
    ('mux_failed', {'mux_exit': 1}, 2),
    ('bridge_not_eof', {'bridge_done': False}, 2),
    ('bridge_error', {'bridge_error': 'pipe broken'}, 30),
    ('capture_exit_1', {'capture_exit': 1}, 1),
    ('missing_disconnect_log', {'log_disconnect': False}, 2),
    ('capture_force_killed', {'ignore_signal': True}, 30),
    ('non_windows', {'os_name': 'posix'}, 2),
])
def test_stop_rejects_non_graceful_exit_2_variants(monkeypatch, tmp_path, case, kwargs, expected_code):
    import signal
    import src.worker.continuous_pipeline as module

    opts = dict(kwargs)
    os_name = opts.pop('os_name', 'nt')
    monkeypatch.setattr(module.signal, 'CTRL_BREAK_EVENT',
                        getattr(signal, 'CTRL_BREAK_EVENT', signal.SIGINT), raising=False)

    pipeline, _ = _make_stoppable_pipeline(tmp_path, **opts)
    with monkeypatch.context() as scoped:
        scoped.setattr(module.os, 'name', os_name)
        stopped = pipeline.stop(timeout_sec=0.05)
    assert stopped is False
    assert pipeline.get_exit_code() == expected_code
    assert pipeline.stop_details['graceful_disconnect_on_stop'] is False


def test_end_epoch_finishes_normally_after_windows_ctrl_break_disconnect(monkeypatch, tmp_path):
    import signal
    from types import SimpleNamespace
    import src.worker.continuous_pipeline as module
    from src.worker.continuous_session import ContinuousSession

    monkeypatch.setattr(module.os, 'name', 'nt')
    monkeypatch.setattr(module.signal, 'CTRL_BREAK_EVENT',
                        getattr(signal, 'CTRL_BREAK_EVENT', signal.SIGINT), raising=False)

    emitted = []
    sync_calls = []
    controller = SimpleNamespace(
        stop_requested=True,
        current_generation_id=1,
        _watchdog=None,
        _wait_reason='',
        _failure_reason='',
        _pipeline_wait_tick=lambda: None,
        wait_status=lambda _msg: None,
        target_room_id='123',
        config=SimpleNamespace(session_key='s1', allow_unconfirmed_identity=False),
        emitter=SimpleNamespace(emit=emitted.append),
    )
    session = ContinuousSession(controller, 'serial', Path('scrcpy'), Path('adb'),
                                MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')))
    pipeline, _ = _make_stoppable_pipeline(tmp_path)
    pipeline.progress['out_time_us'] = '5000000'
    session.pipe = pipeline
    session.epoch = 1
    session.epoch_accepted = True
    session.sync = lambda **kw: sync_calls.append(kw)
    try:
        session.end_epoch(final=True, interrupted='')
        assert sync_calls == [{'ending': True, 'final': True, 'interrupted': ''}]
        assert session.last_error == ''
        stopped_events = [e for e in emitted if e.event == 'capture_session' and e.action == 'stopped']
        assert len(stopped_events) == 1
        assert stopped_events[0].reason == ''
        assert stopped_events[0].stop_details['graceful_disconnect_on_stop'] is True
    finally:
        session.identity_probes.shutdown(wait=True)
        session.probes.shutdown(wait=True)
        session.pool.shutdown(wait=True)


def _make_surface_session(observations, *, clock_box, diag_fn=None, recover_log=None):
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession

    obs_iter = iter(observations)
    recoveries = recover_log if recover_log is not None else []
    diag_calls = []

    def inspect_surface(**kwargs):
        return next(obs_iter)

    def capture_diag(timeout_sec=2.0):
        diag_calls.append(timeout_sec)
        if diag_fn is not None:
            return diag_fn(timeout_sec)
        return 'AUDIO_TRACK_STANDBY'

    controller = SimpleNamespace(
        stop_requested=False,
        current_generation_id=1,
        _watchdog=None,
        _wait_reason='',
        _failure_reason='',
        _pipeline_wait_tick=lambda: True,
        wait_status=lambda _msg: None,
        target_room_id='7721758316116069139',
        target_uid='7688736624301409338',
        _navigator=SimpleNamespace(
            inspect_live_surface=inspect_surface,
            capture_player_stall_diagnostics=capture_diag,
        ),
        config=SimpleNamespace(session_key='room:7721758316116069139', allow_unconfirmed_identity=False),
        emitter=SimpleNamespace(emit=lambda *a, **kw: None, set_context=lambda **kw: None),
        action_dispatcher=SimpleNamespace(post_action=lambda *a, **kw: None),
        request_live_admission=lambda: 'tok',
        take_live_admission=lambda tok: False,
    )
    session = ContinuousSession(
        controller, 'serial', Path('scrcpy'), Path('adb'),
        MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')),
        clock=lambda: clock_box[0],
        sleeper=lambda _s: None,
    )
    session.epoch = 1
    session.epoch_accepted = True
    session.on_live_page = True
    session.last_surface = clock_box[0]
    session.recover = lambda reason, relocate, **kw: recoveries.append((reason, relocate, kw)) or True
    return session, recoveries, diag_calls


def _poll_until_done(session):
    session.poll_surface()
    if session.surface_future is not None:
        session.surface_future.result(timeout=3.0)
        session.poll_surface()


def test_player_video_stall_requires_20s_zero_plus_5s_confirm_and_captures_blackbox():
    clock = [100.0]
    live = lambda layers: {'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity',
                           'douyin_home': False, 'overlay': None, 'ui_available': True,
                           'video_layers': layers, 'observed_at': 1000.0 + clock[0]}
    session, recoveries, diag_calls = _make_surface_session([
        live({'#538': 100}),   # t=120: 建立基线
        live({'#538': 496}),   # t=140: 正常涨帧，刷新 last_advance=140
        live({'#538': 496}),   # t=160: 整轮 20s 零增长 -> 触发 5s 快复查，尚不恢复
        live({'#538': 496}),   # t=165: 5s 快复查仍零增长 -> 确认 player_video_stalled
    ], clock_box=clock, diag_fn=lambda _t: (_ for _ in ()).throw(TimeoutError('diag timeout')))
    try:
        for t in (120.0, 140.0, 160.0):
            clock[0] = t
            _poll_until_done(session)
            assert recoveries == []
        # 首次零增长后尚未满 5s 不应触发；满 5s 立刻复查并确认
        assert session._stream_is_healthy() is False
        clock[0] = 165.0
        _poll_until_done(session)
        assert len(recoveries) == 1
        reason, relocate, _ = recoveries[0]
        assert reason == 'player_video_stalled' and relocate is True
        # 黑匣子超时抛错也被吞掉，绝不阻塞恢复
        assert diag_calls == [2.0]
    finally:
        session.identity_probes.shutdown(wait=True)
        session.probes.shutdown(wait=True)


def test_player_video_stall_cancels_when_5s_recheck_advances_and_degrades_on_pk_or_missing():
    clock = [100.0]
    live = lambda layers: {'activity': 'com.ss.android.ugc.aweme.live.LivePlayActivity',
                           'douyin_home': False, 'overlay': None, 'ui_available': True,
                           'video_layers': layers, 'observed_at': 1000.0 + clock[0]}
    session, recoveries, _ = _make_surface_session([
        live({'#538': 496}),               # t=120: 基线
        live({'#538': 496}),               # t=140: 20s 零增长 -> 疑似
        live({'#538': 512}),               # t=145: 5s 复查涨帧 -> 撤销疑似
        live({'#538': 512, '#612': 10}),   # t=165: PK 多图层进入 -> 视为健康
        live({'#538': 512, '#612': 480}),  # t=185: 仅其中一层涨帧 -> 健康
        live({'#700': 12}),                # t=205: 图层切换/帧号归零 -> 健康
        live({}),                          # t=225: 无视频层（纯语音房/改版）-> 静默降级不停录
        live(None),                        # t=245: 未读到视频层 -> 静默降级不停录
    ], clock_box=clock)
    try:
        for t in (120.0, 140.0, 145.0, 165.0, 185.0, 205.0, 225.0, 245.0):
            clock[0] = t
            _poll_until_done(session)
        assert recoveries == []
    finally:
        session.identity_probes.shutdown(wait=True)
        session.probes.shutdown(wait=True)


def test_player_video_stall_recovery_forces_reset_and_escalates_force_stop_within_3min(monkeypatch, tmp_path, valid_media):
    from queue import Queue
    from worker_harness import build_worker

    h = build_worker(monkeypatch, tmp_path, valid_media, total=400, segment=300)
    c = h.controller
    c.config.job_id = c.run_id
    c.config.session_key = 'room:7721758316116069139'
    c._admission_replies = Queue()
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready', lambda _: True)
    send = c.emitter.emit
    def admit(event, **fields):
        send(event, **fields)
        if event.event == 'adb_admission':
            c._admission_replies.put([c.config.job_id, c.config.session_key, event.token])
    monkeypatch.setattr(c.emitter, 'emit', admit)

    locate_calls = []
    orig_locate = c._locate_target_room
    def spy_locate(*, force_reset=False):
        locate_calls.append(force_reset)
        return orig_locate(force_reset=force_reset)
    monkeypatch.setattr(c, '_locate_target_room', spy_locate)

    force_stops = []
    monkeypatch.setattr(c, 'force_stop_douyin', lambda **kw: force_stops.append(kw))

    # 构造 3 次 player_video_stalled：
    # 第 1 次（刚开录通过 before_recording 基线后 25s 内）-> 热重进 reset，不 force-stop
    # 第 2 次（距第 1 次 < 180s）-> 升级 force-stop + reset
    # 第 3 次（距第 2 次 > 180s，先正常涨帧 190s 再停帧）-> 回到热重进 reset，不再 force-stop
    stage = {'epoch_frames': {1: 100, 2: 200, 3: 300}, 'stalled_epochs': set()}
    orig_surface = h.navigator_type.inspect_live_surface

    def scripted_surface(nav, **kwargs):
        res = orig_surface(nav, **kwargs)
        ep = len(h.pipelines)
        if ep == 0:
            return res
        now_t = h.clock.monotonic()
        pipe = h.pipelines[-1]
        age = now_t - pipe.begin
        if ep in (1, 2):
            # 进房即锁死在固定帧号，验证 before_recording 基线 + 20s + 5s 自动检出
            res['video_layers'] = {'#538': stage['epoch_frames'][ep]}
        elif ep == 3:
            if age < 200:
                res['video_layers'] = {'#538': 300 + int(age * 20)}
            else:
                res['video_layers'] = {'#538': 4300}
        else:
            res['video_layers'] = {'#538': 500 + int(age * 20)}
        return res

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', scripted_surface)
    monkeypatch.setattr(h.navigator_type, 'capture_player_stall_diagnostics', lambda nav, timeout_sec=2.0: 'diag-ok', raising=False)

    assert c.run() == 0
    events = h.events()
    stalls = [e for e in events if e['event'] == 'stall_detected' and e['reason'] == 'player_video_stalled']
    assert len(stalls) == 3
    assert all(e['action'] == 'relocate_target' for e in stalls)
    # 首次正常进房 force_reset=False；三次 player_video_stalled 恢复全部 force_reset=True
    assert locate_calls == [False, True, True, True]
    # 仅第 2 次（3 分钟内复发）触发强关抖音（排除退出清理 verify_serial=True），第 1 次与超 3 分钟的第 3 次均为热重进
    resume_force_stops = [kw for kw in force_stops if not kw.get('verify_serial')]
    assert len(resume_force_stops) == 1
    # 验证 handed_off 携带尾片证据且含 last_media_at/last_media_mono
    stalled_handoffs = [e for e in events if e['event'] == 'segment_handed_off'
                        and e.get('interruption_reason') == 'player_video_stalled']
    assert len(stalled_handoffs) == 3
    assert all(h_ev.get('tail', {}).get('reason') == 'player_video_stalled'
               and h_ev['tail'].get('last_media_at') is not None
               and h_ev['tail'].get('last_media_mono') is not None for h_ev in stalled_handoffs)


def test_runtime_login_prompt_dismissed_in_place_keeps_capture_and_marks_quality(tmp_path):
    """录中弹出独立登录页时原地关闭续录：不断采集、补记温和质量标记并促发身份复核。"""
    from concurrent.futures import Future
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState, WorkerStateMachine

    now = [1000.0]
    emitted = []
    nav = SimpleNamespace(
        dismiss_login_prompt=Mock(return_value=True),
        wait_live_picture=Mock(return_value=True),
    )
    c = SimpleNamespace(
        stop_requested=False,
        current_generation_id=1,
        _navigator=nav,
        _watchdog=None,
        config=SimpleNamespace(stall_timeout_sec=10),
        target_room_id='123',
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),
        action_dispatcher=SimpleNamespace(post_action=lambda a: None),
    )

    class Watchdog:
        def __init__(self, **kw):
            pass

        def start(self):
            pass

        def stop(self):
            pass

    s = ContinuousSession(
        c, 'serial', Path('scrcpy'), Path('adb'),
        MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')),
        watchdog_factory=Watchdog, clock=lambda: now[0],
    )
    s.pipe = object()
    original = s.pipe
    s.epoch = 1
    s.last_clear_wall = time.time() - 5
    s.last_surface = now[0]
    s.identity.next_at = now[0] + 25.0
    s.ledger = {1: {'epoch': 1, 'terminal': False, 'wall': time.time()}}
    s.recover = Mock()
    sync_count = [0]

    def sync(**kwargs):
        sync_count[0] += 1
        if sync_count[0] >= 2:
            s.ledger[2] = {'epoch': 1, 'terminal': False, 'wall': time.time()}

    s.sync = sync
    s.surface_future = Future()
    s.surface_future.set_result({
        'activity': 'com.ss.android.ugc.aweme.DYLoginActivity',
        'overlay': None,
        'ui_available': True,
    })
    s.surface_gen = 1
    try:
        s.poll_surface()
        assert s.pipe is original
        assert c.state_machine.state == WorkerState.RECORDING
        assert nav.dismiss_login_prompt.call_count == 1
        assert nav.wait_live_picture.call_count == 1
        assert s.recover.call_count == 0
        assert s.identity.next_at <= now[0]
        assert [(e.action, e.overlay_kind) for e in emitted if e.event == 'overlay_recovery'] == [
            ('detected', 'login_prompt'),
            ('closed', 'login_prompt'),
        ]
        warn_events = [e for e in emitted if e.event == 'segment_quality_warning']
        assert {e.segment_index for e in warn_events} == {1, 2}
        assert all(e.flag == 'overlay_login_prompt' for e in warn_events)
    finally:
        s.identity_probes.shutdown(wait=True)
        s.probes.shutdown(wait=True)
        s.pool.shutdown(wait=True)


def test_runtime_login_prompt_dismiss_failure_falls_back_to_relocate_recovery(tmp_path):
    """录中独立登录页原地关闭失败或退回首页时，立即回退到既有切段重进房恢复。"""
    from concurrent.futures import Future
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState, WorkerStateMachine

    now = [1000.0]
    emitted = []
    nav = SimpleNamespace(
        dismiss_login_prompt=Mock(return_value=False),
        wait_live_picture=Mock(return_value=True),
    )
    c = SimpleNamespace(
        stop_requested=False,
        current_generation_id=1,
        _navigator=nav,
        _watchdog=None,
        config=SimpleNamespace(stall_timeout_sec=10),
        target_room_id='123',
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),
        action_dispatcher=SimpleNamespace(post_action=lambda a: None),
    )
    s = ContinuousSession(
        c, 'serial', Path('scrcpy'), Path('adb'),
        MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')),
        clock=lambda: now[0],
    )
    s.pipe = object()
    s.epoch = 1
    s.last_clear_wall = time.time() - 5
    s.last_surface = now[0]
    s.ledger = {1: {'epoch': 1, 'terminal': False, 'wall': time.time()}}
    s.sync = lambda **kw: None
    s.recover = Mock()
    s.surface_future = Future()
    s.surface_future.set_result({
        'activity': 'com.ss.android.ugc.aweme.DYLoginActivity',
        'overlay': None,
        'ui_available': True,
    })
    s.surface_gen = 1
    try:
        s.poll_surface()
        assert nav.dismiss_login_prompt.call_count == 1
        assert nav.wait_live_picture.call_count == 0
        assert [(e.action, e.overlay_kind, e.success) for e in emitted if e.event == 'overlay_recovery'] == [
            ('detected', 'login_prompt', False),
            ('failed', 'login_prompt', False),
        ]
        s.recover.assert_called_once_with('login_prompt_detected', True)
    finally:
        s.identity_probes.shutdown(wait=True)
        s.probes.shutdown(wait=True)
        s.pool.shutdown(wait=True)


def test_runtime_login_prompt_aborts_cleanly_when_stop_requested_during_dismiss(tmp_path):
    """原地关闭登录页期间收到停录信号（如主播刚好下播）时，立即中止且不触发重进房恢复。"""
    from concurrent.futures import Future
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState, WorkerStateMachine

    emitted = []
    c = SimpleNamespace(
        stop_requested=False,
        current_generation_id=1,
        _navigator=None,
        _watchdog=None,
        config=SimpleNamespace(stall_timeout_sec=10),
        target_room_id='123',
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),
        action_dispatcher=SimpleNamespace(post_action=lambda a: None),
    )

    def dismiss_and_stop(deadline, interrupted):
        c.stop_requested = True
        return False

    c._navigator = SimpleNamespace(
        dismiss_login_prompt=Mock(side_effect=dismiss_and_stop),
        wait_live_picture=Mock(return_value=True),
    )
    s = ContinuousSession(
        c, 'serial', Path('scrcpy'), Path('adb'),
        MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')),
    )
    s.pipe = object()
    s.epoch = 1
    s.last_clear_wall = time.time() - 5
    s.last_surface = time.monotonic()
    s.ledger = {1: {'epoch': 1, 'terminal': False, 'wall': time.time()}}
    s.sync = lambda **kw: None
    s.recover = Mock()
    s.surface_future = Future()
    s.surface_future.set_result({
        'activity': 'com.ss.android.ugc.aweme.DYLoginActivity',
        'overlay': None,
        'ui_available': True,
    })
    s.surface_gen = 1
    try:
        s.poll_surface()
        assert c._navigator.dismiss_login_prompt.call_count == 1
        assert c._navigator.wait_live_picture.call_count == 0
        assert s.recover.call_count == 0
    finally:
        s.identity_probes.shutdown(wait=True)
        s.probes.shutdown(wait=True)
        s.pool.shutdown(wait=True)


@pytest.mark.parametrize('dismissed', [True, False], ids=['whitelisted_closed', 'unmatched_silent'])
def test_runtime_embedded_popup_triggers_with_cooldown_and_marks_only_on_close(tmp_path, dismissed):
    """居中白底长静止触发内嵌探测：命中关闭打温和标记；未命中零标记零中断；冷却内不重查。"""
    from types import SimpleNamespace
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState, WorkerStateMachine
    from src.worker.watchdog import WatchdogSnapshot

    now = [1000.0]
    emitted = []
    nav = SimpleNamespace(dismiss_embedded_popup=Mock(return_value=dismissed))
    snap = WatchdogSnapshot(
        generation_id=1, sampled_at=1000.0, video_motion=0.02, video_frozen_sec=0.0,
        file_stall_sec=0.0, embedded_card_static_sec=35.0,
    )
    c = SimpleNamespace(
        stop_requested=False,
        current_generation_id=1,
        _navigator=nav,
        _watchdog=SimpleNamespace(snapshot=lambda: snap),
        config=SimpleNamespace(stall_timeout_sec=10),
        target_room_id='123',
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),
        action_dispatcher=SimpleNamespace(post_action=lambda a: None),
    )
    s = ContinuousSession(
        c, 'serial', Path('scrcpy'), Path('adb'),
        MediaTools(Path('ffmpeg.exe'), Path('ffprobe.exe')),
        clock=lambda: now[0],
    )
    s.pipe = object()
    original = s.pipe
    s.epoch = 1
    s.on_live_page = True
    s.probe_failures = 0
    s.last_clear_wall = time.time() - 40
    s.identity.next_at = now[0] + 25.0
    s.ledger = {1: {'epoch': 1, 'terminal': False, 'wall': time.time()}}
    s.sync = lambda **kw: None
    s.recover = Mock()
    try:
        s.check_embedded_popup()
        assert s.embedded_popup_future is not None
        s.embedded_popup_future.result(timeout=5)
        s.check_embedded_popup()

        assert s.pipe is original
        assert s.recover.call_count == 0
        assert nav.dismiss_embedded_popup.call_count == 1
        if dismissed:
            assert [(e.action, e.overlay_kind, e.success) for e in emitted if e.event == 'overlay_recovery'] == [
                ('closed', 'embedded_popup', True),
            ]
            assert [(e.segment_index, e.flag) for e in emitted if e.event == 'segment_quality_warning'] == [
                (1, 'overlay_embedded_popup'),
            ]
            assert s.identity.next_at <= now[0]
        else:
            assert emitted == []

        # 冷却期内不重复提交探测
        now[0] += 60.0
        s.check_embedded_popup()
        assert s.embedded_popup_future is None
        assert nav.dismiss_embedded_popup.call_count == 1

        # 冷却期满后允许再次探测
        now[0] += 250.0
        s.check_embedded_popup()
        assert s.embedded_popup_future is not None
        s.embedded_popup_future.result(timeout=5)
        s.check_embedded_popup()
        assert nav.dismiss_embedded_popup.call_count == 2
    finally:
        s.identity_probes.shutdown(wait=True)
        s.probes.shutdown(wait=True)
        s.pool.shutdown(wait=True)


def test_controller_end_to_end_runtime_login_dismissed_in_place_archives_finished_segment(
    monkeypatch, tmp_path, valid_media
):
    """端到端 Controller 验收：录中弹出 DYLoginActivity 原地关掉续录，单代采完并归档为 segment_finished。"""
    from worker_harness import assert_paired, build_worker

    h = build_worker(monkeypatch, tmp_path, valid_media, total=26, segment=10)
    dismiss_calls = []
    injected = [False]
    orig_surface = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        res = orig_surface(nav, **kw)
        if h.pipelines and not injected[0] and h.clock.monotonic() - h.pipelines[0].begin >= 20.0:
            injected[0] = True
            res['activity'] = 'com.ss.android.ugc.aweme.DYLoginActivity'
        return res

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    monkeypatch.setattr(
        h.navigator_type, 'dismiss_login_prompt',
        lambda nav, deadline, stop: dismiss_calls.append(True) or True,
    )

    assert h.controller.run() == 0
    events = h.events()
    assert len(h.pipelines) == 1
    assert dismiss_calls == [True]
    assert not any(e['event'] in ('stall_detected', 'segment_aborted') for e in events)
    assert [(e['action'], e['overlay_kind']) for e in events if e['event'] == 'overlay_recovery'] == [
        ('detected', 'login_prompt'),
        ('closed', 'login_prompt'),
    ]
    assert any(
        e['event'] == 'segment_quality_warning' and e['flag'] == 'overlay_login_prompt'
        for e in events
    )
    terminals = assert_paired(events)
    assert len(terminals) >= 2
    assert all(e['event'] == 'segment_finished' for e in terminals)

