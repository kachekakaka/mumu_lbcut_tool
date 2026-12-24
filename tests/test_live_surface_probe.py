"""直播面板窗口探针：真实 MuMu Android 15 窗口转储，确认 BACK 只在面板持焦时发送。"""
from pathlib import Path
import time
from types import SimpleNamespace
import pytest

from src.worker.live_overlay import PANEL_WINDOW, classify_live_surface as classify_focus, parse_focus, parse_windows
from src.worker.navigator import WorkerNavigator

FIXTURES = Path(__file__).parent / 'fixtures'
OPEN = (FIXTURES / 'live_windows_panel_open.txt').read_text(encoding='utf8')
CLEAN = (FIXTURES / 'live_windows_clean.txt').read_text(encoding='utf8')
LIVE_APP = 'ActivityRecord{233513554 u0 com.ss.android.ugc.aweme/.live.LivePlayActivity t83}'


def displays(window_id, app=LIVE_APP, title='com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity'):
    focus = f"    displayId=0, name='{window_id} {title}'" if window_id else ''
    return f"  FocusedDisplayId: 0\r\n  FocusedApplications:\r\n    displayId=0, name='{app}', dispatchingTimeout=25000ms\r\n  FocusedWindows:\r\n{focus}\r\n"


def classify_live_surface(windows, snapshot):
    return classify_focus(windows, parse_focus(snapshot))


def test_parse_windows_reads_real_dump_fields():
    rows = {w.window_id: w for w in parse_windows(OPEN.replace('\n', '\r\n'))}
    panel, base = rows['121eb68'], rows['515af50']
    assert (panel.window_type, panel.activity_record, panel.visible, panel.frame) == \
        ('APPLICATION', '233513554', True, '[0,72][1080,1920]')
    assert base.window_type == 'BASE_APPLICATION' and base.package == 'com.ss.android.ugc.aweme'
    assert rows['9bb5284'].visible is False


def test_focused_panel_window_over_live_room_is_overlay():
    surface = classify_live_surface(OPEN, displays('121eb68'))
    assert surface.overlay == PANEL_WINDOW and surface.available
    assert surface.activity == 'com.ss.android.ugc.aweme.live.LivePlayActivity'
    assert 'type=APPLICATION' in surface.markers


def test_focus_on_live_base_window_is_clean_even_if_panel_listed():
    assert classify_live_surface(CLEAN, displays('515af50')) == \
        classify_live_surface(OPEN, displays('515af50'))
    surface = classify_live_surface(CLEAN, displays('515af50'))
    assert surface.overlay is None and surface.available


def test_unknown_focus_is_not_clean_and_not_overlay():
    for text in (displays(None), displays('c3454d3', title='StatusBar'), displays('deadbee')):
        surface = classify_live_surface(OPEN, text)
        assert surface.overlay is None and not surface.available
    # 焦点窗口属于另一个 Activity 记录时，BACK 去向不确定。
    other = displays('121eb68', app=LIVE_APP.replace('233513554', '111'))
    assert not classify_live_surface(OPEN, other).available
    assert not classify_live_surface('', displays('121eb68')).available


def test_non_live_focused_activity_is_reported():
    login = 'ActivityRecord{1 u0 com.ss.android.ugc.aweme/.account.business.login.DYLoginActivity t83}'
    surface = classify_live_surface(CLEAN, displays('abc', app=login,title='com.ss.android.ugc.aweme/.account.business.login.DYLoginActivity'))
    assert 'DYLoginActivity' in surface.activity and surface.overlay is None


class FakeAdb:
    def __init__(self, states):
        self.states, self.calls = list(states), []

    def run_adb(self, *args, **options):
        self.calls.append(args)
        if args == ('shell', 'dumpsys', 'input'):
            display, self.window = self.states[0]
            if len(self.states) > 1:
                self.states.pop(0)
            return SimpleNamespace(exit_code=0, stdout=display)
        assert args[:3] == ('shell','dumpsys','window') and args[-1] in ('121eb68','515af50')
        return SimpleNamespace(exit_code=0, stdout=self.window)


def navigator(states):
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.adb_client = FakeAdb(states)
    nav._navigation_sleep = lambda *args: True
    nav.keys = []
    nav._adb = lambda *args, **kw: nav.keys.append(args) or ''
    return nav


def test_inspect_uses_only_window_manager_dumps():
    nav = navigator([(displays('121eb68'), OPEN)])
    result = nav.inspect_live_surface()
    assert result['overlay'] == PANEL_WINDOW and result['ui_available']
    assert all('uiautomator' not in ' '.join(c) for c in nav.adb_client.calls)
    assert [call[-1] for call in nav.adb_client.calls] == ['input', '121eb68', 'input']


@pytest.mark.parametrize('component, title, expected', [
    ('com.ss.android.ugc.aweme/.main.MainActivity', 'com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.main.MainActivity', True),
    ('com.ss.android.ugc.aweme/.main.MainActivity', 'StatusBar', False),
    ('com.ss.android.ugc.aweme/.account.LoginActivity', 'com.ss.android.ugc.aweme/.account.LoginActivity', False),
    ('other.app/com.ss.android.ugc.aweme.main.MainActivity', 'other.app/com.ss.android.ugc.aweme.main.MainActivity', False),
])
def test_home_requires_douyin_owning_the_focused_home_window(component, title, expected):
    app = f'ActivityRecord{{1 u0 {component} t83}}'
    nav = navigator([(displays('abc', app=app, title=title), '')])
    assert nav.inspect_live_surface()['douyin_home'] is expected
    assert nav.adb_client.calls == [('shell', 'dumpsys', 'input')]
    assert nav.keys == []


def test_dismiss_sends_back_only_after_fresh_panel_focus_and_sees_it_gone():
    nav = navigator([(displays('121eb68'), OPEN)] * 2 + [(displays('515af50'), CLEAN)])
    assert nav.dismiss_live_overlay(time.monotonic() + 10, lambda: False, require_observed_clear=True)
    assert nav.keys == [('shell', 'input', 'keyevent', '4')]


def test_panel_closed_by_itself_gets_no_back():
    nav = navigator([(displays('515af50'), CLEAN)])
    assert nav.dismiss_live_overlay(time.monotonic() + 10, lambda: False, require_observed_clear=True)
    assert nav.keys == []


def test_panel_loses_focus_during_window_lookup():
    nav = navigator([(displays('121eb68'), OPEN), (displays('515af50'), CLEAN)])
    assert nav.dismiss_live_overlay(time.monotonic() + 3, lambda: False, require_observed_clear=True)
    assert nav.keys == []


def test_same_device_probes_share_deadline_and_reject_broad_selectors(monkeypatch, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from src.worker.adb_client import AdbDeviceClient

    fake_exe = tmp_path / 'adb.exe'
    fake_exe.touch()
    one = AdbDeviceClient('lb1', fake_exe)
    two = AdbDeviceClient('lb1', fake_exe)
    active, release = Event(), Event()
    calls = []
    def run(cmd, **kwargs):
        calls.append(cmd[3:])
        active.set()
        assert release.wait(3)
        return SimpleNamespace(exit_code=0)
    monkeypatch.setattr('src.worker.adb_client.run_command', run)
    with ThreadPoolExecutor(1) as pool:
        first = pool.submit(one.run_adb, 'shell','dumpsys','input', timeout=2)
        assert active.wait(2)
        try:
            with pytest.raises(TimeoutError):
                two.run_adb('shell','dumpsys','window','ab56', timeout=.02)
            for selector in ((), ('w',), ('a',), ('d',), ('displays',), ('windows',), ('visible',), ('-a','ab56')):
                with pytest.raises(ValueError):
                    two.run_adb('shell','dumpsys','window', *selector)
        finally:
            release.set()
        first.result(timeout=2)
    assert calls == [['shell','dumpsys','input']]


def test_unreadable_focus_never_sends_back_at_runtime():
    nav = navigator([(displays(None), OPEN)])
    assert not nav.dismiss_live_overlay(time.monotonic() + 3, lambda: False, require_observed_clear=True)
    assert nav.keys == []


def test_panel_that_survives_two_backs_is_failure():
    nav = navigator([(displays('121eb68'), OPEN)])
    assert not nav.dismiss_live_overlay(time.monotonic() + 10, lambda: False, require_observed_clear=True)
    assert len(nav.keys) == 2


@pytest.mark.parametrize('observations, reason', [
    ('??L', None), ('???L', None), ('??????L', None), ('?' * 15 + 'LL', None),
    ('OOL', 'runtime_left_live_page'), ('???LOOL', 'runtime_left_live_page'), ('?O?L', None),
])
def test_actual_surface_classification_controls_tail_and_recovery(monkeypatch, tmp_path, valid_media,
                                                                observations, reason):
    from src.worker.state_machine import WorkerState
    from test_worker_controller import tick_watchdog
    from worker_harness import build_worker, assert_paired, FakeStreamMonitor
    home = displays('515af50').replace('live.LivePlayActivity', 'main.MainActivity')
    states = {'?': ('', ''), 'L': (displays('515af50'), CLEAN),
              'O': (home, CLEAN.replace('live.LivePlayActivity', 'main.MainActivity'))}
    probe = navigator([states[name] for name in observations])
    from src.worker.continuous_session import SURFACE_INTERVAL
    total = int(SURFACE_INTERVAL) * len(observations) + 12
    holder = {}
    harness = build_worker(monkeypatch, tmp_path, valid_media, total=total, segment=total+1,
                           watchdog_factory=tick_watchdog(holder, lambda h: FakeStreamMonitor()))
    holder['h'] = harness
    normal = harness.navigator_type.inspect_live_surface
    checks = []
    samples = []
    original_sample = harness.navigator_type.capture_subject_sample

    def sample(nav):
        samples.append(harness.clock.monotonic())
        return original_sample(nav)

    def inspect(nav, **kwargs):
        if harness.controller.state_machine.state == WorkerState.RECORDING:
            pipe = harness.pipelines[-1]
            checks.append((harness.clock.monotonic(), pipe.epoch, pipe.monitor.seq))
            return probe.inspect_live_surface()
        return normal(nav, **kwargs)
    monkeypatch.setattr(harness.navigator_type, 'inspect_live_surface', inspect)
    monkeypatch.setattr(harness.navigator_type, 'capture_subject_sample', sample)
    assert harness.controller.run() == 0
    emitted = harness.events()
    assert len({e['job_id'] for e in emitted}) == 1
    assert [e['reason'] for e in emitted if e['event'] == 'stall_detected'] == ([reason] if reason else [])
    assert len(harness.pipelines) == (2 if reason else 1)
    assert not any(e['event'] == 'overlay_recovery' for e in emitted)
    beats = [e for e in emitted if e['event'] == 'heartbeat' and e['status'] == 'recording']
    pending = [e for e in beats if e['window_check_pending']]
    assert bool(pending) == ('???' in observations)
    if pending:
        assert all(e['room_identity_status'] == 'verified' and not e['wait_reason'] for e in pending)
        assert pending[-1]['segment_elapsed_sec'] > pending[0]['segment_elapsed_sec']
        assert any(e['event_seq'] > pending[-1]['event_seq'] and not e['window_check_pending'] for e in beats)
    if observations == '??????L':
        first, readable = checks[0], checks[6]
        assert readable[0] - first[0] >= 60
        assert first[1] == readable[1] == 1 and readable[2] > first[2]
    if observations.startswith('?' * 15):
        # 静止已超过两分钟，窗口重新可读后才允许启动三次截图复查。
        first_readable = checks[observations.index('L')][0]
        assert len(samples) == 3 and samples[0] >= first_readable
    terminals = assert_paired(emitted)
    assert terminals[-1]['event'] == 'segment_finished' and terminals[-1]['is_final']
    if reason is None:
        assert len(terminals) == 1


@pytest.mark.parametrize('windows, after_admission, stop_reason, expected_routes', [
    ('HH', 'H', None, 2),           # 确认在播，原任务重新进房
    ('HL', '', None, 1),            # 第二次已经回房，原采集继续
    ('H?HH', 'H', None, 2),         # 失读打断连续判定
    ('HOL', '', None, 1),           # 首页和其他应用各一次不能合并成两次
    ('OO', '', None, 2),            # 其他明确非直播页走常规间隔
    ('HH', '?', None, 1),           # 放行时窗口已不可读，随后自行回房
    ('HH', 'H?HH', None, 2),        # 旧采集退出很慢，再次核对时失读，要等新的两次首页
    ('HH', 'HL', None, 1),          # 旧采集退出期间已回房，核对身份后原地续录
    ('HH', 'L', None, 1),           # 等待在播结果时用户已回房，原采集继续
    ('HH', '', 'anchor_offline', 1),
    ('HH', '', 'manual_stop', 1),
])
def test_console_rechecks_home_before_reentering(monkeypatch, tmp_path, valid_media,
                                                windows, after_admission, stop_reason, expected_routes):
    from queue import Empty
    from src.worker.adb_client import AdbDeviceClient
    from src.worker.state_machine import WorkerState
    from worker_harness import build_worker, assert_paired

    h = build_worker(monkeypatch, tmp_path, valid_media, total=65, segment=90)
    c = h.controller
    c.config.job_id = c.run_id
    c.config.session_key = '本场直播'
    home = displays('515af50').replace('live.LivePlayActivity', 'main.MainActivity')
    other = 'other.app/.MainActivity'
    states = {'H': (home, ''), '?': ('', ''), 'L': (displays('515af50'), CLEAN),
              'O': (displays('abc', app=f'ActivityRecord{{1 u0 {other} t83}}', title=other), '')}
    normal = h.navigator_type.inspect_live_surface
    observed, after, routes, requests = [], [], [], []
    record_pages, waiting_pages = iter(windows), iter(after_admission)
    grant_pending = False

    def inspect(nav, **kwargs):
        nonlocal grant_pending
        if grant_pending and 'timeout_sec' not in kwargs:
            grant_pending = False
            key = next(waiting_pages)
            after.append((key, h.clock.now))
        elif len(h.pipelines) == 1 and c.state_machine.state == WorkerState.RECORDING:
            key = next(record_pages, 'L')
            observed.append((key, h.clock.now))
        else:
            return normal(nav, **kwargs)
        return navigator([states[key]]).inspect_live_surface()

    locate = c._locate_target_room
    def record_route(*, force_reset=False):
        assert all(p.stopped for p in h.pipelines)
        routes.append(c.target_room_id)
        return locate(force_reset=force_reset)

    class Replies:
        def get(self, timeout):
            nonlocal grant_pending
            token = [e['token'] for e in h.events() if e['event'] == 'adb_admission'][-1]
            requests.append(token)
            if h.pipelines:
                assert len(routes) == 1
                if windows == 'OO':
                    assert h.pipelines[0].stopped and token != requests[0]
                    return [c.config.job_id, c.config.session_key, token]
                if len(requests) <= 4:
                    assert len(h.pipelines) == 1 and h.pipelines[0].alive
                if len(requests) == 2:
                    # 迟到的开录放行不能替代本轮在播查询。
                    return [c.config.job_id, c.config.session_key, requests[0]]
                if len(requests) == 3:
                    # 场次暂时不明，调度器不发放行。
                    raise Empty
                if stop_reason:
                    c.request_stop(stop_reason)
                else:
                    grant_pending = True
            return [c.config.job_id, c.config.session_key, token]

    if len(after_admission) > 1:
        stop = h.pipeline_type.stop
        def slow_exit(pipe, *args, **kwargs):
            if pipe.epoch == 1:
                h.clock.sleep(3)
            return stop(pipe, *args, **kwargs)
        monkeypatch.setattr(h.pipeline_type, 'stop', slow_exit)
    monkeypatch.setattr(c, '_open_admission_channel', Replies)
    monkeypatch.setattr(AdbDeviceClient, 'is_device_ready', lambda self: True)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', inspect)
    monkeypatch.setattr(c, '_locate_target_room', record_route)
    assert c.run() == 0

    assert ''.join(page for page, _ in observed).startswith(windows)
    for (page, start), (_, end) in zip(observed[:len(windows)-1], observed[1:len(windows)]):
        if page == 'H':
            assert 1.5 <= end-start < 2
        else:
            assert end-start >= 9.9
    assert ''.join(page for page, _ in after) == after_admission
    if after_admission == 'H?HH':
        assert after[2][1] - after[1][1] >= 9.9
        assert after[3][1] - after[2][1] == pytest.approx(1.5)
    assert routes == [c.target_room_id] * expected_routes
    events = h.events()
    assert {e['job_id'] for e in events} == {c.config.job_id}
    assert not any(e['event'] == 'overlay_recovery' for e in events)
    terminals = assert_paired(events)
    assert terminals[-1]['event'] == 'segment_handed_off' and terminals[-1]['is_final']
    assert terminals[-1]['closed'] and not terminals[-1]['interruption_reason']
    if stop_reason:
        assert events[-1]['reason'] == stop_reason and len(h.pipelines) == 1
    else:
        assert len(h.pipelines) == (2 if after_admission == 'HL' else expected_routes)
        assert terminals[-1]['room_identity_status'] == 'verified'
    if after_admission or stop_reason:
        assert requests[0] != requests[1] == requests[2] == requests[3]
    elif windows == 'OO':
        assert len(set(requests)) == 2
    else:
        assert len(requests) == 1


def test_slow_and_stale_home_probes_cannot_shorten_confirmation():
    from concurrent.futures import Future
    from src.worker.continuous_session import ContinuousSession
    from worker_harness import FakeClock

    clock = FakeClock()
    home = {'activity': 'com.ss.android.ugc.aweme.main.MainActivity', 'douyin_home': True, 'ui_available': True}
    c = SimpleNamespace(current_generation_id=2, stop_requested=False, target_room_id='123',
                        config=SimpleNamespace(session_key='本场直播'),
                        _navigator=SimpleNamespace(inspect_live_surface=lambda **kw: home))
    session = ContinuousSession(c, 'serial', None, None, None, clock=clock.monotonic)
    with session.probes, session.identity_probes, session.pool:
        session.last_surface = clock.now
        for generation in (1, 2):
            session.surface_gen = generation
            session.surface_future = Future()
            clock.sleep(3)
            session.surface_future.set_result(home)
            session.poll_surface()
            assert session.home_admission is None and session.surface_future is None
        clock.sleep(1.4)
        session.poll_surface()
        assert session.surface_future is None
        clock.sleep(.11)
        session.poll_surface()
        assert session.surface_future.result(timeout=2) == home


def test_expired_identity_after_unreadable_home_recheck_waits_without_navigating(monkeypatch, tmp_path, valid_media):
    from queue import Queue
    from src.worker.adb_client import AdbDeviceClient
    from src.worker.runtime_identity import IdentityObservation
    from src.worker.state_machine import WorkerState
    from worker_harness import build_worker, assert_paired

    h = build_worker(monkeypatch, tmp_path, valid_media, total=130, segment=140)
    c = h.controller
    c.config.session_key = '本场直播'
    c._admission_replies = Queue()
    send = c.emitter.emit
    def admit(event, **kwargs):
        send(event, **kwargs)
        if event.event == 'adb_admission':
            c._admission_replies.put([c.config.job_id, c.config.session_key, event.token])
    monkeypatch.setattr(c.emitter, 'emit', admit)
    monkeypatch.setattr(AdbDeviceClient, 'is_device_ready', lambda self: True)
    surface = h.navigator_type.inspect_live_surface
    identity = h.navigator_type.inspect_live_identity
    seen_home = False
    waited = []
    def inspect(nav, **kwargs):
        nonlocal seen_home
        if 'timeout_sec' in kwargs:
            return surface(nav, **kwargs)
        if not seen_home:
            seen_home = True
            return {'activity': 'com.ss.android.ugc.aweme.main.MainActivity', 'douyin_home': True, 'ui_available': True}
        if c.state_machine.state == WorkerState.RECOVERING:
            assert all(p.stopped for p in h.pipelines)
            waited.append(h.clock.now)
            if len(waited) == 2:
                c.request_stop('anchor_offline')
        return {'activity': '', 'ui_available': False}

    def inspect_identity(nav, *args):
        if seen_home:
            return IdentityObservation(None, 'page_probe_unavailable', h.clock.now, h.clock.now, h.clock.time())
        return identity(nav, *args)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', inspect)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_identity', inspect_identity)
    assert c.run() == 0
    events = h.events()
    assert [e['reason'] for e in events if e['event'] == 'stall_detected'] == ['runtime_identity_unavailable']
    assert waited[1] - waited[0] >= 19.9
    assert len(h.pipelines) == 1
    assert len([e for e in events if e.get('action') == 'navigate']) == 1
    assert events[-1]['reason'] == 'anchor_offline'
    assert_paired(events)


def test_login_activity_takes_priority_over_left_live_page():
    from concurrent.futures import Future
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState, WorkerStateMachine
    from worker_harness import FakeClock

    clock = FakeClock()
    emitted = []
    recoveries = []
    login = {'activity': 'com.ss.android.ugc.aweme.login.LoginActivity', 'douyin_home': False, 'ui_available': True}
    c = SimpleNamespace(
        current_generation_id=1, stop_requested=False, target_room_id='123', _watchdog=None,
        config=SimpleNamespace(session_key='本场直播', stall_timeout_sec=10),
        state_machine=WorkerStateMachine(WorkerState.RECORDING),
        emitter=SimpleNamespace(emit=emitted.append),
        action_dispatcher=SimpleNamespace(post_action=lambda a: None),
        _navigator=SimpleNamespace(
            inspect_live_surface=lambda **kw: login,
            dismiss_login_prompt=lambda dl, stop: False,
            wait_live_picture=lambda *a, **kw: False,
        ),
    )
    session = ContinuousSession(c, 'serial', None, None, None, clock=clock.monotonic)
    session.sync = lambda **kw: None
    session.recover = lambda reason, relocate: recoveries.append((reason, relocate))
    with session.probes, session.identity_probes, session.pool:
        session.surface_gen = 1
        session.surface_future = Future()
        session.surface_future.set_result(login)
        session.poll_surface()
        assert recoveries == [('login_prompt_detected', True)]
        assert [(e.action, e.overlay_kind, e.success) for e in emitted if e.event == 'overlay_recovery'] == [
            ('detected', 'login_prompt', False),
            ('failed', 'login_prompt', False),
        ]


def test_account_expired_only_triggers_on_explicit_expired_activity_not_ordinary_login():
    """明确掉线页 LoginExpiredActivity 触发 account_expired；普通 DYLoginActivity 不误报掉线。"""
    from src.worker.navigator import WorkerNavigator

    expired_events = []
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._focus_revision = 0
    nav.capture_generation = 1
    nav.adb_client = SimpleNamespace(run_adb=None, on_account_expired=lambda: expired_events.append(True))

    ordinary_focus = displays(
        'abc',
        app='ActivityRecord{1 u0 com.ss.android.ugc.aweme/.account.business.login.DYLoginActivity t83}',
        title='com.ss.android.ugc.aweme/.account.business.login.DYLoginActivity',
    )
    nav.adb_client.run_adb = lambda *a, **kw: SimpleNamespace(exit_code=0, stdout=ordinary_focus, stderr='')
    obs_normal = nav.inspect_live_surface()
    assert 'DYLoginActivity' in obs_normal['activity']
    assert expired_events == []

    expired_focus = displays(
        'def',
        app='ActivityRecord{2 u0 com.ss.android.ugc.aweme/.account.LoginExpiredActivity t83}',
        title='com.ss.android.ugc.aweme/.account.LoginExpiredActivity',
    )
    nav.adb_client.run_adb = lambda *a, **kw: SimpleNamespace(exit_code=0, stdout=expired_focus, stderr='')
    obs_expired = nav.inspect_live_surface()
    assert obs_expired['activity'].endswith('.LoginExpiredActivity')
    assert expired_events == [True]


def _run_with_navigator_diagnostics(job_id, clock_value, action):
    import logging
    from src.worker.diagnostics import TaskDiagnostics

    lines = []
    diag = TaskDiagnostics(job_id, 0, clock=lambda: clock_value, wall=lambda: clock_value, sink=lines.append)
    nav_logger = logging.getLogger('src.worker.navigator')
    old_level = nav_logger.level
    nav_logger.setLevel(logging.INFO)
    nav_logger.addHandler(diag)
    try:
        result = action()
    finally:
        nav_logger.removeHandler(diag)
        nav_logger.setLevel(old_level)
        diag.finish_task()
    return result, lines


@pytest.mark.parametrize('case', ['popup_window', 'focus_none', 'page_changed'])
def test_identity_probe_logs_focus_warning_not_swallowed_by_info_summary(case):
    """同分钟内先有正常身份探针 INFO 后，再遇失焦/变化，独立 WARNING 须完整保留实际焦点现场。"""
    from src.worker.navigator import IDENTITY_SPLIT_1, IDENTITY_SPLIT_2

    live_focus = displays('515af50')
    popup_focus = displays('99aa11', title='PopupWindow:guest_guard')
    empty_focus = displays(None)
    other_app = 'ActivityRecord{999 u0 com.android.systemui/.RecentsActivity t99}'
    other_focus = displays('cc3322', app=other_app, title='com.android.systemui/.RecentsActivity')
    record_hex = format(233513554, 'x')
    valid_top = (
        'TASK 83 id=83\n'
        f'  ACTIVITY com.ss.android.ugc.aweme/.live.LivePlayActivity {record_hex} userId=0 displayId=0\n'
        '    mFragmentId=1\n'
        '    mState=7\n'
        '    mAdded=true mRemoving=false \n'
        '    mHidden=false mDetached=false \n'
        '    mArguments=Bundle[{live_backend_roomid=900, live.intent.extra.USER_ID=123, is_LiveRoomFragment=true}]\n'
    )
    ok_combo = f'{live_focus}{IDENTITY_SPLIT_1}{valid_top}{IDENTITY_SPLIT_2}{live_focus}'
    if case == 'popup_window':
        bad_combo = f'{popup_focus}{IDENTITY_SPLIT_1}{valid_top}{IDENTITY_SPLIT_2}{popup_focus}'
    elif case == 'focus_none':
        bad_combo = f'{empty_focus}{IDENTITY_SPLIT_1}{valid_top}{IDENTITY_SPLIT_2}{empty_focus}'
    else:
        bad_combo = f'{live_focus}{IDENTITY_SPLIT_1}{valid_top}{IDENTITY_SPLIT_2}{other_focus}'

    replies = iter([ok_combo, bad_combo])
    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.capture_generation = 7
    nav.adb_client = SimpleNamespace(run_adb=lambda *a, **kw: SimpleNamespace(exit_code=0, stdout=next(replies)))

    (obs_ok, obs_bad), lines = _run_with_navigator_diagnostics(
        'job1', 100.0,
        lambda: (nav.inspect_live_identity(time.monotonic() + 5), nav.inspect_live_identity(time.monotonic() + 5)),
    )

    assert obs_ok.reason == ''
    assert obs_bad.reason == ('page_changed' if case == 'page_changed' else 'page_probe_unavailable')
    warnings = [line for line in lines if '[WARNING]' in line]
    assert len(warnings) == 1, f'预期独立 WARNING 汇总行，实际输出: {lines}'
    warning_line = warnings[0]
    if case == 'popup_window':
        assert 'page_probe_unavailable' in warning_line
        assert 'com.ss.android.ugc.aweme/.live.LivePlayActivity' in warning_line
        assert 'PopupWindow:guest_guard' in warning_line
        assert 'owns_window=False' in warning_line
    elif case == 'focus_none':
        assert 'page_probe_unavailable' in warning_line
        assert 'focus=none' in warning_line
    else:
        assert 'page_changed' in warning_line
        assert 'com.android.systemui/.RecentsActivity' in warning_line


def test_surface_probe_logs_unavailable_focus_warning_not_swallowed_by_info_summary():
    """同分钟内先有正常页面探针 INFO 后，再遇窗口不可用，独立 WARNING 须保留实际焦点与 markers。"""
    nav = navigator([
        (displays('515af50'), CLEAN),
        (displays('121eb68', app=LIVE_APP.replace('233513554', '111')), OPEN),
    ])
    nav.capture_generation = 3

    (ok, bad), lines = _run_with_navigator_diagnostics(
        'job2', 200.0, lambda: (nav.inspect_live_surface(), nav.inspect_live_surface()),
    )

    assert ok['ui_available'] is True and bad['ui_available'] is False
    warnings = [line for line in lines if '[WARNING]' in line]
    assert len(warnings) == 1, f'预期独立 WARNING 汇总行，实际输出: {lines}'
    assert 'com.ss.android.ugc.aweme/.live.LivePlayActivity' in warnings[0]
    assert 'focus_record_mismatch' in warnings[0]


def test_surface_probe_5s_budget_and_deadline_handling(monkeypatch):
    """T110：默认/遮挡关闭均使用 5s 预算；无遮挡有效结果轻微超 deadline 不丢弃，有遮挡或焦点改版仍作废且日志一致。"""
    import src.worker.navigator as nav_mod

    now = [100.0]
    monkeypatch.setattr(nav_mod.time, 'monotonic', lambda: now[0])

    timeouts = []

    class TimedAdb:
        def __init__(self, display, window, *, bump_revision=False):
            self.display = display
            self.window = window
            self.bump_revision = bump_revision
            self.nav = None

        def run_adb(self, *args, **options):
            timeouts.append(options.get('timeout'))
            if args == ('shell', 'dumpsys', 'input'):
                now[0] += 1.8
                return SimpleNamespace(exit_code=0, stdout=self.display)
            now[0] += 3.35  # 合计 5.15s，轻微超过 5.0s deadline
            if self.bump_revision and self.nav is not None:
                self.nav._focus_revision = getattr(self.nav, '_focus_revision', 0) + 1
            return SimpleNamespace(exit_code=0, stdout=self.window)

    # 1. 无遮挡有效结果轻微超 5.0s deadline：保留有效结果且无 WARNING
    nav_clean = WorkerNavigator.__new__(WorkerNavigator)
    nav_clean._operation_deadline = None
    nav_clean.capture_generation = 2
    nav_clean.adb_client = TimedAdb(displays('515af50'), CLEAN)
    res_clean, clean_lines = _run_with_navigator_diagnostics('job_clean', 300.0, lambda: nav_clean.inspect_live_surface())
    assert timeouts[0] == pytest.approx(4.8)
    assert res_clean['ui_available'] is True and res_clean['overlay'] is None
    assert not any('[WARNING]' in line for line in clean_lines)
    assert any('可用=True' in line for line in clean_lines)

    # 2. 存在遮挡面板且超 deadline：严防误按 BACK，必须作废且 INFO/WARNING 口径一致
    now[0] = 200.0
    nav_overlay = WorkerNavigator.__new__(WorkerNavigator)
    nav_overlay._operation_deadline = None
    nav_overlay.capture_generation = 2
    nav_overlay.adb_client = TimedAdb(displays('121eb68'), OPEN)
    res_overlay, overlay_lines = _run_with_navigator_diagnostics('job_ov', 400.0, lambda: nav_overlay.inspect_live_surface())
    assert res_overlay['ui_available'] is False and res_overlay['overlay'] is None
    assert any('可用=False' in line for line in overlay_lines)
    assert not any('可用=True' in line for line in overlay_lines)
    assert any('[WARNING]' in line and '页面探针不可用' in line for line in overlay_lines)

    # 3. 探针期间焦点版本并发变化：即使无遮挡仍作废
    now[0] = 300.0
    nav_rev = WorkerNavigator.__new__(WorkerNavigator)
    nav_rev._operation_deadline = None
    nav_rev.capture_generation = 2
    adb_rev = TimedAdb(displays('515af50'), CLEAN, bump_revision=True)
    adb_rev.nav = nav_rev
    nav_rev.adb_client = adb_rev
    res_rev, rev_lines = _run_with_navigator_diagnostics('job_rev', 500.0, lambda: nav_rev.inspect_live_surface())
    assert res_rev['ui_available'] is False
    assert any('可用=False' in line for line in rev_lines)

    # 4. _dismiss_live_overlay 单次探针上限同步为 5s
    seen_dismiss_timeouts = []
    nav_dismiss = navigator([(displays('515af50'), CLEAN)])
    orig_inspect = nav_dismiss.inspect_live_surface
    def spy_inspect(timeout_sec=5.0):
        seen_dismiss_timeouts.append(timeout_sec)
        return orig_inspect(timeout_sec=timeout_sec)
    nav_dismiss.inspect_live_surface = spy_inspect
    now[0] = 400.0
    assert nav_dismiss.dismiss_live_overlay(418.0, lambda: False, require_observed_clear=True) is True
    assert seen_dismiss_timeouts == [5.0]


def test_parse_live_video_surface_handles_normal_stalled_mirrored_pk_and_empty():
    from src.worker.live_overlay import parse_live_video_surface

    normal_dump = """
  Layer [538] a3b1fbd SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#538
    visible reason= buffer=271420458270731 frame=1994 color{< 0, 0, 0, 1 >} contentDirty
  Layer [900] 1122334 SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#900 (mirrored)
    visible reason= buffer=999 frame=42 color{< 0, 0, 0, 1 >}
  Layer [296] ffe1234 com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity#296
    visible reason= buffer=123 frame=25895
"""
    assert parse_live_video_surface(normal_dump) == {'#538': 1994}

    pk_dump = """
  Layer [538] a3b1fbd SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#538
    visible reason= buffer=1 frame=496
  Layer [612] b4c2dce SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#612
    visible reason= buffer=2 frame=120
"""
    assert parse_live_video_surface(pk_dump) == {'#538': 496, '#612': 120}
    assert parse_live_video_surface('') == {}
    assert parse_live_video_surface('Layer [296] com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity#296\n  frame=5208') == {}

    # 目标 BLAST 层缺失 frame= 时，绝不能跨层串读相邻 mirrored 或 UI 弹幕层的 frame=
    bleed_dump = """
  Layer [538] a3b1fbd SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#538
    visible reason= buffer=0
  Layer [296] ffe1234 com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity#296
    visible reason= buffer=123 frame=25895
"""
    assert parse_live_video_surface(bleed_dump) == {}

    # 位于头行后第 4 行属性块内也能正常读取
    fourth_line_dump = """
  Layer [538] a3b1fbd SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#538
    visible reason=
    color{< 0, 0, 0, 1 >}
    buffer=271420458270731
    frame=777
"""
    assert parse_live_video_surface(fourth_line_dump) == {'#538': 777}


def test_inspect_live_surface_merges_video_surface_and_degrades_safely(tmp_path, monkeypatch):
    from src.worker.adb_client import AdbDeviceClient
    from src.worker.navigator import SURFACE_VIDEO_SPLIT

    sf_snippet = (
        "Layer [538] a3b1fbd SurfaceView[com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.live.LivePlayActivity](BLAST)#538\n"
        "  visible reason= buffer=271420458270731 frame=2042 color{< 0, 0, 0, 1 >}\n"
    )
    calls = []

    class CompositeAdb:
        def run_adb(self, *args, **options):
            calls.append(args)
            if args == ('shell', 'dumpsys', 'input'):
                return SimpleNamespace(exit_code=0, stdout=displays('515af50'))
            assert len(args) == 2 and args[0] == 'shell'
            assert 'dumpsys window 515af50' in args[1]
            assert SURFACE_VIDEO_SPLIT in args[1]
            assert 'SurfaceFlinger' in args[1]
            return SimpleNamespace(exit_code=0, stdout=f'{CLEAN}\n{SURFACE_VIDEO_SPLIT}\n{sf_snippet}')

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.capture_generation = 1
    nav.adb_client = CompositeAdb()
    result = nav.inspect_live_surface(include_video_surface=True)
    assert result['ui_available'] is True and result['overlay'] is None
    assert result['video_layers'] == {'#538': 2042}
    # 仍维持单轮 2 次 ADB 命令（input + 复合 window/SurfaceFlinger）
    assert len(calls) == 2

    # 复合探针归类为 surface_video_probe，受 _probe_lock 保护且拒绝宽泛窗口选择器
    fake_exe = tmp_path / 'adb.exe'
    fake_exe.touch()
    client = AdbDeviceClient('lb1', fake_exe)
    assert client._command_kind(calls[1]) == 'surface_video_probe'
    with pytest.raises(ValueError):
        client.run_adb('shell', f'dumpsys window windows; echo {SURFACE_VIDEO_SPLIT}; dumpsys SurfaceFlinger')

    # 默认 include_video_surface=False 时绝不额外执行 SurfaceFlinger（即使 capture_generation > 0）
    plain_calls = []

    class PlainAdb:
        def run_adb(self, *args, **options):
            plain_calls.append(args)
            if args == ('shell', 'dumpsys', 'input'):
                return SimpleNamespace(exit_code=0, stdout=displays('515af50'))
            return SimpleNamespace(exit_code=0, stdout=CLEAN)

    nav_plain = WorkerNavigator.__new__(WorkerNavigator)
    nav_plain._operation_deadline = None
    nav_plain.capture_generation = 2
    nav_plain.adb_client = PlainAdb()
    plain_res = nav_plain.inspect_live_surface()
    assert plain_res['ui_available'] is True and plain_res['video_layers'] is None
    assert plain_calls == [('shell', 'dumpsys', 'input'), ('shell', 'dumpsys', 'window', '515af50')]

    # 非直播页或缺失分隔符时静默降级，不报错且 video_layers 为 None
    home_app = 'ActivityRecord{1 u0 com.ss.android.ugc.aweme/.main.MainActivity t83}'
    home_calls = []

    class HomeAdb:
        def run_adb(self, *args, **options):
            home_calls.append(args)
            return SimpleNamespace(exit_code=0, stdout=displays('abc', app=home_app,
                title='com.ss.android.ugc.aweme/com.ss.android.ugc.aweme.main.MainActivity'))

    nav_home = WorkerNavigator.__new__(WorkerNavigator)
    nav_home._operation_deadline = None
    nav_home.capture_generation = 1
    nav_home.adb_client = HomeAdb()
    home_res = nav_home.inspect_live_surface(include_video_surface=True)
    assert home_res['douyin_home'] is True and home_res['video_layers'] is None
    assert len(home_calls) == 1


def test_capture_player_stall_diagnostics_is_bounded_and_swallows_errors():
    recorded = []
    huge_logcat = ('old_noise_line\n' * 1000) + '12-21 22:13:42 E MediaPlayer: final_root_cause'

    class DiagAdb:
        def run_adb(self, *args, **options):
            recorded.append((args, options.get('timeout')))
            return SimpleNamespace(
                exit_code=0,
                stdout=f'AUDIO_FLINGER_TRACK_ACTIVE\n__MUMU_DIAG_SPLIT__\n{huge_logcat}',
            )

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav._operation_deadline = None
    nav.capture_generation = 3
    nav.adb_client = DiagAdb()
    text = nav.capture_player_stall_diagnostics(timeout_sec=2.0)
    # 即使 logcat 超长，audio_flinger 摘要与 logcat 最新尾部都必须同时保留，且总长适配 4KB 日志行
    assert 'AUDIO_FLINGER_TRACK_ACTIVE' in text and 'final_root_cause' in text
    assert len(text) < 3800
    assert len(recorded) == 1 and recorded[0][1] <= 2.0

    class FailingAdb:
        def run_adb(self, *args, **options):
            raise TimeoutError('adb slow')

    nav.adb_client = FailingAdb()
    assert nav.capture_player_stall_diagnostics(timeout_sec=2.0) == ''

