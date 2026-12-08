"""通过真实 WorkerController.run 验证录制边界，所有产物只在 tmp_path 内。"""
import pytest
from worker_harness import build_worker, assert_paired


def test_normal_rotations_and_verified_small_media(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media)
    assert h.controller.run() == 0
    terminals = assert_paired(h.events())
    assert h.launched[:2] == [1, 2]
    assert [e['is_final'] for e in terminals] == [False] * (len(terminals) - 1) + [True]
    assert all(e['event'] == 'segment_finished' for e in terminals)
    assert all(e['duration_sec'] > 0 for e in terminals)
    assert h.events()[-1]['event'] == 'worker_stopped'
    assert len(h.pipelines) == 1 and not h.pipelines[0].alive


def test_controller_runs_publish_separate_readable_outputs(monkeypatch, tmp_path, valid_media, media_tools):
    from pathlib import Path
    from src.worker.segment_verifier import verify_segment_file

    outputs = []
    for _ in range(2):
        with monkeypatch.context() as scope:
            harness = build_worker(scope, tmp_path, valid_media, total=1, segment=30)
            assert harness.controller.run() == 0
        terminal, = assert_paired(harness.events())
        path = Path(terminal['file_path'])
        assert path.parent == harness.controller.task_output_dir
        outputs.append(path)
    first, second = outputs
    assert first.parent.parent == second.parent.parent and first.parent != second.parent
    for path in outputs:
        check = verify_segment_file(path, ffprobe_exe=media_tools.ffprobe)
        assert check.is_valid and check.has_video and check.has_audio


@pytest.mark.parametrize('reason,code', [('login_blocked', 15), ('navigation_failed', 17),
                                        ('render_timeout', 16), ('device_unavailable', 20)])
def test_preflight_classification(monkeypatch, tmp_path, valid_media, reason, code):
    h = build_worker(monkeypatch, tmp_path, valid_media, gate=False, gate_reason=reason)
    assert h.controller.run() == code
    assert not h.launched
    assert any(e['event'] == 'login_blocked' for e in h.events()) == (code == 15)
    assert h.events()[-1]['exit_code'] == code


def test_two_capture_exits_restart_capture_and_preserve_indices(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=4, segment=30, crashes=(1, 2))
    assert h.controller.run() == 0
    terminals = assert_paired(h.events())
    assert h.launched == [1, 2, 3]
    assert len(h.pipelines) == 3
    assert [e['event'] for e in terminals] == ['segment_aborted', 'segment_aborted', 'segment_finished']
    assert h.events()[-1]['had_segment_errors']


def test_final_validation_failure_never_claims_success(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1, segment=30, broken_segments=(1,))
    assert h.controller.run() == 30
    terminals = assert_paired(h.events())
    assert terminals[0]['event'] == 'segment_aborted'
    assert not any(e['event'] == 'segment_finished' for e in h.events())
    assert h.events()[-1]['exit_code'] == 30


def test_expected_identity_is_not_filled_from_room_id(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, uid='999999', expected_uid='900001', allow_unconfirmed=True)
    assert h.controller.run() == 18
    assert not h.launched


def test_strict_identity_without_evidence_is_blocked(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, uid=None)
    assert h.controller.run() == 18
    assert not h.launched


def test_unconfirmed_requires_explicit_allow_and_reports_risk(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, uid=None, expected_uid=None, allow_unconfirmed=True)
    assert h.controller.run() == 0
    assert_paired(h.events())
    assert all(e['room_identity_status'] == 'unconfirmed' for e in h.events() if e['event'] == 'segment_finished')


def tick_watchdog(holder, monitor_factory):
    from src.worker.watchdog import StallWatchdog
    class TickWatchdog(StallWatchdog):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            h = holder['h']
            # 录制进程边界模拟字节持续增长；视觉信号来自实际 ndarray 差分。
            self.pipeline.get_current_file_size_mb = lambda: h.clock.monotonic() / 10
            self.pipeline.monitor = monitor_factory(h)
        def start(self):
            self._stop.clear()
            holder['h'].clock.on_sleep = lambda now: self.check_once(now)
        def stop(self):
            self._stop.set()
            holder['h'].clock.on_sleep = None
    return TickWatchdog


def test_real_watchdog_freeze_actions_reach_controller_and_budget(monkeypatch, tmp_path, valid_media):
    from worker_harness import FakeStreamMonitor
    holder = {}
    def frozen(h):
        monitor = FakeStreamMonitor()
        monitor.new_frames = False
        monitor.frozen_since = h.clock.monotonic()
        return monitor
    h = build_worker(monkeypatch, tmp_path, valid_media, total=110, segment=1800,
                     watchdog_factory=tick_watchdog(holder, frozen))
    holder['h'] = h
    assert h.controller.run() == 30
    terminals = assert_paired(h.events())
    assert len(h.launched) == 3
    assert h.controller._failure_reason == 'recovery_budget_exhausted'
    assert [e['reason'] for e in h.events() if e['event'] == 'stall_detected'] == ['video_frozen', 'video_frozen']
    assert any(e['event'] == 'segment_aborted' for e in terminals)
    assert all(not p.alive for p in h.pipelines)


def test_static_picture_checked_readonly_while_frames_continue(monkeypatch, tmp_path, valid_media):
    from worker_harness import FakeStreamMonitor
    holder = {}
    class Scripted(FakeStreamMonitor):
        """1000～1150 秒静止，1150～1160 秒画面变化，之后再次静止；每次查询都有新帧。"""
        def __init__(self, h):
            super().__init__()
            self.h = h
        def view(self):
            now = self.h.clock.monotonic()
            self.set_value(80 + int(now) % 7 * 20 if 1150 <= now < 1160 else 80)
            return super().view()
    h = build_worker(monkeypatch, tmp_path, valid_media, total=400, segment=60,
                     watchdog_factory=tick_watchdog(holder, Scripted))
    holder['h'] = h
    assert h.controller.run() == 0
    events = h.events()
    assert_paired(events)
    stalls = [e for e in events if e['event'] == 'stall_detected']
    assert not stalls
    marked = {e['segment_index'] for e in events
              if e['event'] == 'segment_quality_warning' and e['flag'] == 'static_picture'}
    assert len(marked) >= 4
    assert len(h.pipelines) == 1


def test_device_offline_during_recovery_exits_20(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=30, segment=2, crashes=(1,),
                     device_online=lambda: False)
    assert h.controller.run() == 20
    events = h.events()
    assert_paired(events)
    assert len(h.pipelines) == 1
    assert not any(e['event'] == 'stall_detected' for e in events)
    assert events[-1]['exit_code'] == 20 and events[-1]['reason'] == 'device_offline'


def test_lost_event_stream_seals_segments_into_journal(monkeypatch, tmp_path, valid_media):
    import json
    h = build_worker(monkeypatch, tmp_path, valid_media, total=0, segment=2)
    journal = tmp_path / 'job.ndjson'
    journal.touch()
    emitter = h.controller.emitter
    emitter.fallback_path = journal
    original = emitter.stream
    class Pipe:
        def write(self, text):
            if h.clock.monotonic() >= 1005:
                raise OSError(22, 'Invalid argument')
            original.write(text)
        def flush(self):
            pass
    emitter.stream = Pipe()
    assert h.controller.run() == 0
    seen, events = set(), []
    for line in original.getvalue().splitlines() + journal.read_text(encoding='utf-8').splitlines():
        event = json.loads(line)
        if event['event_id'] not in seen:
            seen.add(event['event_id']); events.append(event)
    terminals = assert_paired(events)
    assert terminals[-1]['is_final'] and all(e['event'] == 'segment_finished' for e in terminals)
    assert events[-1]['event'] == 'worker_stopped' and events[-1]['reason'] == 'event_stream_lost'
    assert not any(p.alive for p in h.pipelines)


def test_total_duration_counts_media_across_capture_restarts(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=4, segment=30, crashes=(1,))
    assert h.controller.run() == 0
    assert [round(p.limit, 3) for p in h.pipelines] == [4, 3.5]
    assert round(h.pipelines[1].media_time(), 3) == 3.5


def test_local_worker_does_not_request_network(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1, segment=20)
    def forbidden(*args, **kwargs):
        raise AssertionError('Worker 录制主流程不得访问公网')
    monkeypatch.setattr('requests.sessions.Session.request', forbidden)
    assert h.controller.run() == 0
    assert_paired(h.events())


def test_stop_request_closes_active_recording(monkeypatch, tmp_path, valid_media):
    h = build_worker(monkeypatch, tmp_path, valid_media, total=0, segment=20)
    h.clock.on_sleep = lambda now: h.controller.request_stop() if any(p.alive for p in h.pipelines) else None
    assert h.controller.run() == 0
    terminals = assert_paired(h.events())
    assert terminals[-1]['is_final']
    assert h.controller.state_machine.state.value == 'STOPPED'
    assert not any(p.alive for p in h.pipelines)


def test_worker_corrects_other_room_then_records(monkeypatch, tmp_path, valid_media):
    import src.worker.controller as cm
    from src.worker.room_locator import RoomEvidence
    h = build_worker(monkeypatch, tmp_path, valid_media)
    seen = []
    observations = iter([RoomEvidence('999', '456', '其他主播', 'fresh_profile_intent')] * 7 +
                        [RoomEvidence('7704666294802123554', '900001', '目标主播', 'fresh_profile_intent')] * 2)
    monkeypatch.setattr(cm.WorkerNavigator, 'observe_live_room', lambda self, **kw: next(observations))
    monkeypatch.setattr(cm.WorkerNavigator, 'navigate_route', lambda self, t, w, route, d, stop: seen.append(route) or True)
    assert h.controller.run() == 0
    assert seen == ['primary', 'reset']
    assert h.launched[:1] == [1]
    assert_paired(h.events())
    assert any(e['event'] == 'room_navigation' and e['action'] == 'correct_wrong_room' for e in h.events())
    assert any(e['event'] == 'room_navigation' and e['action'] == 'target_ready'
               and e['observed_room_id'] == '7704666294802123554' for e in h.events())


def test_runtime_relocation_closes_capture_before_opening_profile(monkeypatch, tmp_path, valid_media):
    import src.worker.controller as cm
    from src.worker.room_locator import RoomEvidence
    from src.worker.state_machine import ActionType, PipelineAction
    h = build_worker(monkeypatch, tmp_path, valid_media, total=5, segment=30)
    calls = []
    def observe(self, **kwargs):
        assert not any(p.alive for p in h.pipelines), '取证操作不能录入当前录像'
        calls.append(True)
        return RoomEvidence('7704666294802123554', '900001', source='fresh_profile_intent')
    monkeypatch.setattr(cm.WorkerNavigator, 'observe_live_room', observe)
    posted = [False]
    def drift(now):
        if any(p.alive for p in h.pipelines) and not posted[0]:
            posted[0] = True
            h.controller.action_dispatcher.post_action(PipelineAction(ActionType.IN_PLACE_HEAL,
                h.controller.current_generation_id, 'runtime_left_live_page'))
    h.clock.on_sleep = drift
    assert h.controller.run() == 0
    assert len(calls) == 4 and h.launched == [1, 2]
    terminals = assert_paired(h.events())
    assert [e['event'] for e in terminals] == ['segment_aborted', 'segment_finished']
    assert len(h.controller._recovery_times) == 1


def test_cancel_during_target_navigation_never_starts_media(monkeypatch, tmp_path, valid_media):
    import src.worker.controller as cm
    h = build_worker(monkeypatch, tmp_path, valid_media)
    def navigate(self, *args):
        h.controller.request_stop()
        return False
    monkeypatch.setattr(cm.WorkerNavigator, 'navigate_route', navigate)
    assert h.controller.run() == 0
    assert not h.launched


def test_recovery_budget_cooldown_and_rolling_window(tmp_path, monkeypatch):
    import io
    import time
    from types import SimpleNamespace
    from src.worker.controller import WorkerConfig, WorkerController
    from src.worker.events import WorkerEventEmitter

    def make_ctrl():
        return WorkerController(
            WorkerConfig(0, '123', tmp_path, target_kind='room_id', expected_anchor_uid='456', session_key='本场'),
            WorkerEventEmitter(io.StringIO()),
        )

    # 停止请求立即打断冷却等待，不标为致命错误
    ctrl = make_ctrl()
    assert ctrl._consume_recovery_budget()
    assert ctrl._consume_recovery_budget()
    monkeypatch.setattr(ctrl.stop_event, 'wait', lambda _: ctrl.request_stop())
    assert not ctrl._consume_recovery_budget()
    assert ctrl._wait_reason == '恢复过于频繁，正在冷却' and not ctrl._fatal_error
    assert ctrl.stop_requested

    # 跨 5 分钟滚动窗口不设整场恢复次数上限
    ctrl2 = make_ctrl()
    value = [1000.0]
    monkeypatch.setattr('src.worker.controller.time', SimpleNamespace(
        monotonic=lambda: value[0], time=lambda: 1800000000 + value[0],
        strftime=time.strftime, localtime=time.localtime,
    ))
    monkeypatch.setattr(ctrl2.stop_event, 'wait', lambda seconds: value.__setitem__(0, value[0] + seconds))
    for _ in range(10):
        value[0] += 301
        assert ctrl2._consume_recovery_budget()
    assert not ctrl2._fatal_error and not ctrl2.stop_requested
    value[0] += 10
    assert ctrl2._consume_recovery_budget()
    value[0] += 10
    before = value[0]
    assert ctrl2._consume_recovery_budget()
    assert value[0] - before == 280 and not ctrl2._fatal_error and not ctrl2.stop_requested


@pytest.mark.parametrize('stage', ['launch', 'mapping', 'settings'])
def test_worker_cancel_before_navigation(monkeypatch, tmp_path, valid_media, stage):
    from types import SimpleNamespace
    from src.mvp.mumu_client import MuMuClient

    h = build_worker(monkeypatch, tmp_path, valid_media)
    manager = SimpleNamespace()
    calls = []

    def step(name, result=None):
        def call(*a, **kw):
            calls.append(name)
            if name == stage:
                h.controller.request_stop()
            return result
        return call

    manager.require_instance = step('instance', {})
    manager.launch_player = step('launch', True)
    manager.confirmed_serial = step('mapping', 'synthetic-device')

    def connect(*a, **kw):
        if kw['stop_event'].is_set():
            raise InterruptedError('cancelled')
        calls.append('connect')
        return 'synthetic-device'

    manager.connect_adb = connect
    manager.verify_serial = step('verify')
    manager.optimize_performance_for_recording = step('settings')
    manager.check_stop = MuMuClient.check_stop
    monkeypatch.setattr('src.worker.controller.MuMuClient', lambda **kw: manager)
    assert h.controller.run() == 0
    assert h.controller.stop_event.is_set()
    assert not h.launched and not h.adb_calls
    if stage == 'launch':
        assert calls == ['instance', 'launch']
