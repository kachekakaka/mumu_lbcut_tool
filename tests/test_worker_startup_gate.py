"""从 Controller 驱动启动门禁，媒体仍经过真实封口校验。"""
import pytest

from worker_harness import build_worker, assert_paired


@pytest.mark.parametrize('bad_probe,phase', [(1,'before_capture'),(2,'capture_starting'),(3,'before_recording')])
def test_late_login_returns_to_navigation_without_runtime_recovery(monkeypatch,tmp_path,valid_media,bad_probe,phase):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=1)
    calls=[]
    original=h.navigator_type.inspect_live_surface
    def surface(nav,**kw):
        calls.append(kw)
        result=original(nav,**kw)
        if len(calls)==bad_probe:result['activity']='com.ss.android.ugc.aweme.DYLoginActivity'
        return result
    monkeypatch.setattr(h.navigator_type,'inspect_live_surface',surface)
    start=h.pipeline_type.start
    def start_with_media(pipe):
        start(pipe)
        pipe.fragment_updates()  # 最终门禁拒绝时，已经写出的临时媒体也不能冒充正式切片。
    monkeypatch.setattr(h.pipeline_type,'start',start_with_media)
    assert h.controller.run()==0
    events=h.events()
    rejected=[e for e in events if e['event']=='capture_startup' and e['action']=='rejected']
    assert len(rejected)==1 and rejected[0]['phase']==phase
    assert rejected[0]['reason']=='login_prompt_detected' and 'DYLoginActivity' in rejected[0]['focus_activity']
    assert len([e for e in events if e['event']=='room_navigation' and e['action']=='target_ready'])==2
    assert not h.controller._recovery_times
    assert not any(e['event'] in ('stall_detected','stall_healed','segment_aborted') for e in events)
    assert all(e['event']=='segment_finished' for e in assert_paired(events))
    assert not events[-1]['had_segment_errors']
    accepted=[e for e in events if e['event']=='capture_session' and e['action']=='started']
    assert len(accepted)==1 and accepted[0]['capture_launch_at']>0 and accepted[0]['first_media_observed_at']>0
    assert all(p.stopped for p in h.pipelines)
    if bad_probe==3:
        assert list(h.pipelines[0].directory.glob('*.mp4'))
        assert all(str(h.pipelines[0].directory) not in e['file_path'] for e in events if e['event']=='segment_started')


def test_startup_rechecks_during_wait_not_only_at_entry(monkeypatch,tmp_path,valid_media):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=1)
    original=h.navigator_type.inspect_live_surface
    def surface(nav,**kw):
        result=original(nav,**kw)
        if h.pipelines and h.pipelines[-1].alive and h.pipelines[-1].epoch==1 and h.clock.monotonic()-h.pipelines[-1].begin>=.5:
            result['activity']='com.ss.android.ugc.aweme.DYLoginActivity'
        return result
    monkeypatch.setattr(h.navigator_type,'inspect_live_surface',surface)
    start=h.pipeline_type.start
    def slow_start(pipe):
        start(pipe)
        h.clock.sleep(.6)
        try:pipe.wait_hook()
        except BaseException:
            pipe.stop()
            raise
    monkeypatch.setattr(h.pipeline_type,'start',slow_start)
    assert h.controller.run()==0
    assert len(h.pipelines)==2 and all(p.stopped for p in h.pipelines)
    assert any(e['event']=='capture_startup' and e['action']=='rejected' and e['phase']=='capture_starting' for e in h.events())
    assert not h.controller._recovery_times


@pytest.mark.parametrize('observation,reason', [({},'surface_probe_unavailable'),
    ({'activity':'com.ss.android.ugc.aweme.DYLoginActivity','ui_available':True},'login_prompt_detected'),
    ({'activity':'com.ss.android.ugc.aweme.LivePlayActivity','ui_available':True,'overlay':'profile_card'},'startup_overlay_detected')])
def test_startup_gate_exhaustion_is_bounded_and_never_records(monkeypatch,tmp_path,valid_media,observation,reason):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=1)
    monkeypatch.setattr(h.navigator_type,'inspect_live_surface',lambda *a,**kw:observation)
    assert h.controller.run()==30
    assert h.controller._failure_reason=='startup_gate_exhausted: '+reason
    assert len([e for e in h.events() if e['event']=='capture_startup' and e['action']=='rejected'])==3
    assert not h.pipelines and not h.controller._recovery_times
    assert not any(e['event']=='segment_started' for e in h.events())


def test_stop_during_final_gate_discards_preparation_without_reopening(monkeypatch,tmp_path,valid_media):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=1)
    calls=[]
    original=h.navigator_type.inspect_live_surface
    def surface(nav,**kw):
        calls.append(1)
        if len(calls)==3:h.controller.request_stop()
        return original(nav,**kw)
    monkeypatch.setattr(h.navigator_type,'inspect_live_surface',surface)
    assert h.controller.run()==0
    assert len(h.pipelines)==1 and h.pipelines[0].stopped
    assert not any(e['event']=='segment_started' for e in h.events())
    assert any(e['event']=='capture_startup' and e['action']=='discarded' for e in h.events())


def test_identity_mismatch_after_startup_rejection_still_blocks(monkeypatch,tmp_path,valid_media):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=1)
    def surface(nav,**kw):
        from src.worker.room_locator import RoomEvidence
        monkeypatch.setattr(h.navigator_type,'observe_live_room',lambda *a,**kw:RoomEvidence(anchor_uid='456'))
        return {'activity':'com.ss.android.ugc.aweme.DYLoginActivity','ui_available':True}
    monkeypatch.setattr(h.navigator_type,'inspect_live_surface',surface)
    assert h.controller.run()==18
    assert not h.pipelines
    assert not any(e['event']=='segment_started' for e in h.events())


def test_capture_starting_unavailable_probe_does_not_abort_startup(monkeypatch, tmp_path, valid_media):
    """T110：capture_starting 遇单次探针不可用不杀采集，交给后续 before_recording 最终把关，且使用 5s 预算。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    calls = []
    original = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        calls.append(kw)
        if len(calls) == 2:
            return {'activity': '', 'ui_available': False}
        return original(nav, **kw)

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    assert h.controller.run() == 0
    assert all(kw.get('timeout_sec') == 5.0 for kw in calls[:3])
    events = h.events()
    assert len(h.pipelines) == 1
    assert any(
        e['event'] == 'capture_startup' and e['action'] == 'probe_unavailable' and e['phase'] == 'capture_starting'
        for e in events
    )
    assert not any(e['event'] == 'capture_startup' and e['action'] == 'rejected' for e in events)
    assert all(e['event'] == 'segment_finished' for e in assert_paired(events))


@pytest.mark.parametrize('phase, bad_call', [('before_capture', 1), ('before_recording', 3)])
def test_startup_gate_retries_once_on_unavailable_probe(monkeypatch, tmp_path, valid_media, phase, bad_call):
    """T110：before_capture / before_recording 首次探针不可用时自动复查 1 次，复查成功直接放行。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    calls = []
    original = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        calls.append(kw)
        if len(calls) == bad_call:
            return {'activity': '', 'ui_available': False}
        return original(nav, **kw)

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    assert h.controller.run() == 0
    events = h.events()
    assert len(h.pipelines) == 1
    assert len([e for e in events if e['event'] == 'room_navigation' and e['action'] == 'target_ready']) == 1
    assert not any(e['event'] == 'capture_startup' and e['action'] == 'rejected' for e in events)
    assert any(e['event'] == 'capture_startup' and e['action'] == 'checked' and e['phase'] == phase for e in events)


def test_startup_gate_stops_immediately_without_retry_when_stop_requested(monkeypatch, tmp_path, valid_media):
    """T110：首次探针不可用期间若收到停录请求，立刻中断，不再发起第 2 次探针。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    calls = []

    def surface(nav, **kw):
        calls.append(kw)
        h.controller.request_stop()
        return {'activity': '', 'ui_available': False}

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    assert h.controller.run() == 0
    assert len(calls) == 1
    assert not h.pipelines


@pytest.mark.parametrize('fail_times, expected_pipelines, expected_failures', [
    (1, 2, 0),  # 首次探针抖动 -> 自动复查成功，保住第 2 代健康续录
    (2, 3, 1),  # 连续 2 次均不可用 -> 保守判本轮恢复失败重来，第 3 代恢复成功
])
def test_after_recovery_observation_unavailable_retry_and_conservative_reject(
    monkeypatch, tmp_path, valid_media, fail_times, expected_pipelines, expected_failures
):
    """T110：after_recovery_observation 遇 1 次失读复查通过保住续录；连续 2 次失读仍保守拒绝重来。"""
    from queue import Queue
    from src.worker.adb_client import AdbDeviceClient
    from src.worker.continuous_pipeline import ContinuousPipeline
    from worker_harness import FakeStreamMonitor

    h = build_worker(monkeypatch, tmp_path, valid_media, total=40, segment=10)
    c = h.controller
    c.config.job_id = c.run_id
    c.config.session_key = '本场直播'
    c._admission_replies = Queue()
    monkeypatch.setattr(AdbDeviceClient, 'is_device_ready', lambda _: True)
    send = c.emitter.emit

    def admit(event, **fields):
        send(event, **fields)
        if event.event == 'adb_admission':
            c._admission_replies.put([c.config.job_id, c.config.session_key, event.token])

    monkeypatch.setattr(c.emitter, 'emit', admit)

    # 第 1 代录到一半模拟 scrcpy 异常退出触发原地恢复；第 2 代起走真实 observe_restart()
    orig_start = h.pipeline_type.start

    def patched_start(pipe):
        orig_start(pipe)
        if pipe.epoch == 1:
            pipe.crash_at = pipe.begin + 12.0
        else:
            pipe.started_at = pipe.begin
            pipe.monitor = FakeStreamMonitor()
            pipe.monitor.first_video_at = pipe.begin
            pipe.observe_restart = lambda deadline: ContinuousPipeline.observe_restart(
                pipe, deadline, h.clock.monotonic, h.clock.sleep
            )

    orig_recording = h.pipeline_type.is_recording

    def patched_recording(pipe):
        if getattr(pipe, 'crash_at', None) is not None and h.clock.monotonic() >= pipe.crash_at:
            pipe._end(1)
            pipe.crash_at = None
        return orig_recording(pipe)

    monkeypatch.setattr(h.pipeline_type, 'start', patched_start)
    monkeypatch.setattr(h.pipeline_type, 'is_recording', patched_recording)

    # 仅在第 2 代 after_recovery_observation 阶段注入指定次数的 surface_probe_unavailable
    remaining_fails = [fail_times]
    orig_surface = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        if len(h.pipelines) == 2 and getattr(h.pipelines[-1], 'observe_restart', None) and h.clock.monotonic() - h.pipelines[-1].begin >= 10:
            if remaining_fails[0] > 0:
                remaining_fails[0] -= 1
                return {'activity': '', 'ui_available': False}
        return orig_surface(nav, **kw)

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)

    assert c.run() == 0
    events = h.events()
    assert len(h.pipelines) == expected_pipelines
    rec_fails = [e for e in events if e['event'] == 'recovery_attempt_failed']
    assert len(rec_fails) == expected_failures
    if expected_failures:
        assert rec_fails[0]['reason'] == 'surface_probe_unavailable'
    healed = [e for e in events if e['event'] == 'stall_healed']
    assert len(healed) == 1 and healed[0]['action'] == 'capture_recovered'
    assert healed[0]['generation_id'] == expected_pipelines


@pytest.mark.parametrize('bad_probe,phase', [(1, 'before_capture'), (2, 'capture_starting'), (3, 'before_recording')])
def test_startup_login_dismissed_in_place_discards_temp_media_and_rechecks_identity(
    monkeypatch, tmp_path, valid_media, bad_probe, phase
):
    """T135：准备期遇登录页先丢弃脏临时媒体，原地关回直播页省去重导航，但仍强制复核身份。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    calls = []
    dismiss_calls = []
    identity_calls = []
    original_surface = h.navigator_type.inspect_live_surface
    original_identity = h.navigator_type.inspect_live_identity

    def surface(nav, **kw):
        calls.append(kw)
        result = original_surface(nav, **kw)
        if len(calls) == bad_probe:
            result['activity'] = 'com.ss.android.ugc.aweme.DYLoginActivity'
        return result

    def dismiss_login(nav, deadline, stop_requested):
        dismiss_calls.append(True)
        return True

    def spy_identity(nav, deadline, stop_requested=lambda: False):
        identity_calls.append(True)
        return original_identity(nav, deadline, stop_requested)

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    monkeypatch.setattr(h.navigator_type, 'dismiss_login_prompt', dismiss_login, raising=False)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_identity', spy_identity)
    start = h.pipeline_type.start

    def start_with_media(pipe):
        start(pipe)
        pipe.fragment_updates()

    monkeypatch.setattr(h.pipeline_type, 'start', start_with_media)
    assert h.controller.run() == 0
    events = h.events()
    rejected = [e for e in events if e['event'] == 'capture_startup' and e['action'] == 'rejected']
    assert len(rejected) == 1 and rejected[0]['phase'] == phase and rejected[0]['reason'] == 'login_prompt_detected'
    assert len(dismiss_calls) == 1
    # 原地关回直播页，省去第二次整套重新进房导航
    assert len([e for e in events if e['event'] == 'room_navigation' and e['action'] == 'target_ready']) == 1
    # 仍强制执行了新鲜只读身份复核，不允许沿用登录弹窗前的旧身份直接开录
    assert len(identity_calls) >= 2
    assert all(e['event'] == 'segment_finished' for e in assert_paired(events))
    if bad_probe == 3:
        assert list(h.pipelines[0].directory.glob('*.mp4'))
        assert all(str(h.pipelines[0].directory) not in e['file_path'] for e in events if e['event'] == 'segment_started')


def test_startup_login_dismissed_in_place_still_blocks_on_identity_mismatch(monkeypatch, tmp_path, valid_media):
    """T135：准备期原地关掉登录页后若回到了错误直播间，身份门禁必须仍以错房阻断。"""
    from src.worker.room_locator import RoomEvidence
    from src.worker.runtime_identity import IdentityObservation

    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    first_probe = [True]
    original_surface = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        res = original_surface(nav, **kw)
        if first_probe[0]:
            first_probe[0] = False
            res['activity'] = 'com.ss.android.ugc.aweme.DYLoginActivity'
        return res

    identity_calls = []

    def wrong_identity(nav, deadline, stop_requested=lambda: False):
        identity_calls.append(True)
        ev = RoomEvidence('7704666294802123554', '456', source='live_fragment_arguments', observed_at=h.clock.time())
        return IdentityObservation(ev, '', h.clock.monotonic(), h.clock.monotonic(), h.clock.time())

    def wrong_observe(nav, **kw):
        # 模拟关掉登录页后设备实际停在错误直播间，后续重定位取证同样读到错房 UID
        if not first_probe[0]:
            return RoomEvidence(room_id='7704666294802123554', anchor_uid='456', source='synthetic-device-observation')
        return RoomEvidence(room_id='7704666294802123554', anchor_uid='900001', source='synthetic-device-observation')

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    monkeypatch.setattr(h.navigator_type, 'dismiss_login_prompt', lambda nav, d, s: True, raising=False)
    monkeypatch.setattr(h.navigator_type, 'inspect_live_identity', wrong_identity)
    monkeypatch.setattr(h.navigator_type, 'observe_live_room', wrong_observe)
    assert h.controller.run() == 18
    assert len(identity_calls) >= 2
    assert not h.pipelines
    assert not any(e['event'] == 'segment_started' for e in h.events())


def test_startup_login_dismiss_failure_falls_back_to_navigation(monkeypatch, tmp_path, valid_media):
    """T135：准备期原地关闭登录页失败时，仍回退到完整重新进房导航并正常开录。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=1)
    calls = []
    dismiss_calls = []
    orig_surface = h.navigator_type.inspect_live_surface

    def surface(nav, **kw):
        calls.append(kw)
        res = orig_surface(nav, **kw)
        if len(calls) == 1:
            res['activity'] = 'com.ss.android.ugc.aweme.DYLoginActivity'
        return res

    monkeypatch.setattr(h.navigator_type, 'inspect_live_surface', surface)
    monkeypatch.setattr(
        h.navigator_type, 'dismiss_login_prompt',
        lambda nav, deadline, stop: dismiss_calls.append(True) or False,
    )
    assert h.controller.run() == 0
    events = h.events()
    assert dismiss_calls == [True]
    assert len([e for e in events if e['event'] == 'room_navigation' and e['action'] == 'target_ready']) == 2
    assert all(e['event'] == 'segment_finished' for e in assert_paired(events))
