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
    total = 10 * len(observations) + 12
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
