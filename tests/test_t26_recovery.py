"""T26 隔离故障验收，使用真实放行、恢复、封口代码和独立任务目录。"""
import subprocess
from types import SimpleNamespace
from queue import Empty

import pytest

from src.mvp.room_resolver import RoomStatus
from src.worker.continuous_pipeline import ContinuousPipeline, RecoveryTimeout
from src.worker.continuous_session import ContinuousSession
from test_scheduler_integration import system, observe, pump
from worker_harness import FakeClock, build_worker, assert_paired


@pytest.mark.parametrize('case', ['有声无画', '晚到', '身份核对迟返', '无回报', '始终为零', '停写', '停帧', '分析不可用', '停止'])
def test_first_mux_progress_and_recovery_evidence(case):
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def media():
        if case == '始终为零':
            return 0
        if case == '无回报' or elapsed() < 2.5:
            return None
        return min(elapsed(), 4) if case == '停写' else elapsed()
    def view():
        frames = min(elapsed(), 4) if case == '停帧' else elapsed()
        return SimpleNamespace(available=case != '分析不可用' or elapsed() < 4,
                               frame_seq=1+int(frames*24))
    monitor = SimpleNamespace(first_video_at=None if case == '有声无画' else start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media,
                           is_recording=lambda: True, wait_hook=lambda: case != '停止' or elapsed() < 1)
    if case in ('晚到', '身份核对迟返'):
        if case == '身份核对迟返':
            clock.sleep(12)
        ContinuousPipeline.observe_restart(pipe, start+25, clock.monotonic, clock.sleep)
        assert elapsed() == (12.5 if case == '晚到' else 22)
    elif case == '停止':
        with pytest.raises(InterruptedError):
            ContinuousPipeline.observe_restart(pipe, start+25, clock.monotonic, clock.sleep)
        assert elapsed() == 1
    elif case == '有声无画':
        with pytest.raises(TimeoutError, match='首个视频帧'):
            ContinuousPipeline.observe_restart(pipe, start+5, clock.monotonic, clock.sleep)
    else:
        with pytest.raises(RecoveryTimeout) as error:
            ContinuousPipeline.observe_restart(pipe, start+25, clock.monotonic, clock.sleep)
        assert error.value.reason == {'停写':'file_progress_stalled','停帧':'video_frozen'}.get(case,'recovery_progress_unconfirmed')
        sample = error.value.progress
        assert (sample['frame_seq'],sample['mux_seconds']) == (view().frame_seq,media())
        assert sample['analyzer_available'] == view().available
        if case in ('无回报','始终为零'):
            assert elapsed() == 10 and sample['last_mux_seconds'] is None
        elif case == '停写':
            assert sample['last_mux_seconds'] > 0 and sample['since_mux_advance_sec'] > 6
            assert sample['since_frame_advance_sec'] == 0
        elif case == '停帧':
            assert sample['last_mux_seconds'] > 0 and sample['since_frame_advance_sec'] > 6
            assert sample['since_mux_advance_sec'] == 0
        else:
            assert sample['last_mux_seconds'] > 0 and sample['since_valid_sec'] > 6


def test_observe_restart_allows_keyframe_cluster_bursts_and_staggered_progress():
    """两路按 2.5~5 秒关键帧/MKV Cluster 节奏错峰刷新时，应稳定通过十秒观察而非误杀。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    # 视频每 2.5 秒成批解码，分装每 3.0 秒刷新一次（均超旧的 2 秒阈值且互相错峰）
    def media():
        t = elapsed()
        if t < 0.5:
            return 0.5
        return 0.5 + 3.0 * int(t // 3.0)
    def view():
        t = elapsed()
        return SimpleNamespace(available=True, frame_seq=1 + 60 * int(t // 2.5))
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media, is_recording=lambda: True, wait_hook=None)
    ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert 10 <= elapsed() <= 13


@pytest.mark.parametrize('stalled_side', ['停帧', '停写'])
def test_observe_restart_catches_late_stall_near_end_of_window(stalled_side):
    """观察期第 9 秒临门一脚才停滞时，不会在满 10 秒时漏放，而是等待停滞超限后判失败。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def media():
        t = elapsed()
        return min(t, 9.0) if stalled_side == '停写' else t
    def view():
        t = elapsed()
        frames = min(t, 9.0) if stalled_side == '停帧' else t
        return SimpleNamespace(available=True, frame_seq=1 + int(frames * 24))
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media, is_recording=lambda: True, wait_hook=None)
    with pytest.raises(RecoveryTimeout) as error:
        ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert error.value.reason == ('video_frozen' if stalled_side == '停帧' else 'file_progress_stalled')
    assert elapsed() > 15


def test_observe_restart_reports_unconfirmed_when_analyzer_unavailable_after_pause():
    """视频帧停滞尚未超限时分析器先不可用，超限时须归类为 recovery_progress_unconfirmed 而非误报 video_frozen。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def media():
        return 0.5 + elapsed()
    def view():
        t = elapsed()
        return SimpleNamespace(available=t < 4.0, frame_seq=1 + int(min(t, 3.0) * 24))
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media, is_recording=lambda: True, wait_hook=None)
    with pytest.raises(RecoveryTimeout) as error:
        ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert error.value.reason == 'recovery_progress_unconfirmed'
    assert error.value.progress['analyzer_available'] is False


@pytest.mark.parametrize('analyzer_available', [True, False])
def test_observe_restart_passes_with_mux_video_frames_even_if_analyzer_stalls_or_fails(analyzer_available):
    """首帧验真后，分析器停帧或失效但分装视频帧数与媒体时长持续推进，应通过恢复观察不误杀健康录像。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def media():
        return 0.5 + elapsed()
    def view():
        t = elapsed()
        return SimpleNamespace(
            available=True if analyzer_available else t < 3.0,
            frame_seq=1,
            mux_frame_count=1 + int(t * 30),
        )
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media, is_recording=lambda: True, wait_hook=None)
    ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert 10 <= elapsed() <= 11


@pytest.mark.parametrize('analyzer_available', [True, False])
def test_observe_restart_catches_video_frozen_when_both_analyzer_and_mux_frames_stop(analyzer_available):
    """分析器帧与分装器视频帧均停止增长、仅媒体时长推进（纯音频冻帧）时，仍须拦截并报 video_frozen。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def media():
        return 0.5 + elapsed()
    def view():
        t = elapsed()
        frozen_t = min(t, 3.0)
        return SimpleNamespace(
            available=True if analyzer_available else t < 3.0,
            frame_seq=1 + int(frozen_t * 2),
            mux_frame_count=1 + int(frozen_t * 30),
        )
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=media, is_recording=lambda: True, wait_hook=None)
    with pytest.raises(RecoveryTimeout) as error:
        ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert error.value.reason == 'video_frozen'
    assert error.value.progress['mux_frame_count'] == error.value.progress['last_mux_frame_count']
    assert error.value.progress['since_frame_advance_sec'] > 6


def test_observe_restart_still_requires_first_decoded_frame_even_with_mux_frames():
    """首帧仍由分析器解码验真：未收到首帧时，即使分装器已报正帧数与时长也须报 capture_first_media_timeout。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    view = lambda: SimpleNamespace(available=True, frame_seq=0, mux_frame_count=1 + int(elapsed() * 30))
    monitor = SimpleNamespace(first_video_at=None, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=lambda: 0.5 + elapsed(), is_recording=lambda: True, wait_hook=None)
    with pytest.raises(RecoveryTimeout) as error:
        ContinuousPipeline.observe_restart(pipe, start + 5, clock.monotonic, clock.sleep)
    assert error.value.reason == 'capture_first_media_timeout'


def test_observe_restart_refreshes_progress_on_late_first_positive_mux_frames():
    """基线由分析器先锁定（此时分装帧数尚未到），随后分析器停帧且分装首笔正帧数迟到时应刷新推进计时。"""
    clock = FakeClock()
    start = clock.now
    elapsed = lambda: clock.now - start
    def view():
        t = elapsed()
        if t < 5.0:
            mux = None
        elif t < 6.5:
            mux = 15
        else:
            mux = 15 + int((t - 6.0) * 30)
        return SimpleNamespace(available=True, frame_seq=1, mux_frame_count=mux)
    monitor = SimpleNamespace(first_video_at=start, view=view)
    pipe = SimpleNamespace(monitor=monitor, media_time=lambda: 0.5 + elapsed(), is_recording=lambda: True, wait_hook=None)
    ContinuousPipeline.observe_restart(pipe, start + 25, clock.monotonic, clock.sleep)
    assert 10 <= elapsed() <= 11


@pytest.mark.parametrize("outcome", ["首帧超时", "推进后停滞", "stop", "ended", "退出后停止", "退出后下播", "resume", "已离房"])
def test_stall_recovery_keeps_task(monkeypatch, tmp_path, valid_media, outcome):
    from src.worker.naming_lock import WorkerInstanceLock, LockAcquisitionError
    h = build_worker(monkeypatch, tmp_path, valid_media, total=7, segment=30)
    controller = h.controller
    releases = []
    release = WorkerInstanceLock.release
    def count_release(lock):
        releases.append(lock.vmindex)
        return release(lock)
    monkeypatch.setattr(WorkerInstanceLock, "release", count_release)
    rooms = []
    locate = controller._locate_target_room
    def record_location(*, force_reset=False):
        rooms.append(h.clock.now)
        return locate(force_reset=force_reset)
    monkeypatch.setattr(controller, "_locate_target_room", record_location)
    start = h.pipeline_type.start
    def open_capture(pipe):
        assert all(not other.alive for other in h.pipelines if other is not pipe)
        start(pipe)
        if pipe.verify_restart:
            clock = FakeClock()
            first = clock.now
            sample = SimpleNamespace(first_video_at=None if outcome == "首帧超时" else first)
            sample.view = lambda: SimpleNamespace(available=outcome != "首帧超时",
                frame_seq=int(4 * (min(3, clock.now-first) if outcome == "推进后停滞" else clock.now-first)))
            probe = SimpleNamespace(monitor=sample, is_recording=lambda: True,
                                    wait_hook=None, media_time=lambda: clock.now-first)
            ContinuousPipeline.observe_restart(probe, first+5, clock.monotonic, clock.sleep)
    monkeypatch.setattr(h.pipeline_type, "start", open_capture)
    end = h.pipeline_type.stop
    def stop(pipe, *args, **kw):
        if pipe.epoch == 1 and not pipe.stopped:
            class LateExit:
                code = None
                polls = 0
                def kill(self): pass
                def poll(self): return self.code
                def wait(self, timeout):
                    if timeout < .5:
                        raise subprocess.TimeoutExpired("测试采集", timeout)
                    if self.polls < 2:
                        with pytest.raises(LockAcquisitionError):
                            WorkerInstanceLock(controller.config.lock_dir, controller.config.vmindex).acquire()
                        assert pipe.rows and all(path.is_file() for path in pipe.rows.values())
                        self.polls += 1
                        h.clock.sleep(1)
                        raise subprocess.TimeoutExpired("测试采集", timeout)
                    if outcome in ("stop", "ended"):
                        controller.request_stop("manual_stop" if outcome=="stop" else "anchor_offline")
                    assert len(h.pipelines) == 1
                    self.code = 0
            ContinuousPipeline._wait_killed(pipe, LateExit(), 0)
            if outcome in ("退出后停止", "退出后下播"):
                controller.request_stop("manual_stop" if outcome == "退出后停止" else "anchor_offline")
        return end(pipe, *args, **kw)
    monkeypatch.setattr(h.pipeline_type, "stop", stop)
    sync = ContinuousSession.check_stream_quality
    def inject(session):
        sync(session)
        if session.epoch == 1 and session.clock()-session.started > 1:
            from src.worker.state_machine import ActionType, PipelineAction, MediaProgress
            session.on_live_page = outcome != "已离房"
            # 这里验证已复核的真停写，一级观察不再参与续录。
            dog = controller._watchdog
            dog.pipeline = session.pipe
            dog.segment_recycle_threshold_sec = 20
            dog.recheck = lambda action, now: MediaProgress(now, 1., 1., 1, 20., 20., 20.)
            for _ in range(2):
                controller.action_dispatcher.post_action(PipelineAction(
                    ActionType.RESTART_SEGMENT, controller.current_generation_id, "file_progress_stalled"))
    monkeypatch.setattr(ContinuousSession, "check_stream_quality", inject)
    code=controller.run()
    events=h.events()
    first_stall = next(e for e in events if e["event"]=="stall_detected")
    assert first_stall["action_level"]=="RESTART_SEGMENT"
    assert first_stall["stall_duration_sec"]==first_stall["byte_stall_sec"]==first_stall["media_stall_sec"]==20.
    waits = [e["wait_sec"] for e in events if e.get("wait_reason") == "正在等待旧采集退出"]
    assert waits[:3] == [0, 1, 2]
    assert releases == [controller.config.vmindex]
    assert len({e["job_id"] for e in events})==1
    assert_paired(events)
    if outcome in ("stop", "ended", "退出后停止", "退出后下播"):
        assert len(h.pipelines)==len(rooms)==1
        assert not any(e["event"]=="stall_healed" for e in events)
    else:
        assert code==0
        assert len(rooms)==(1 if outcome=="resume" else 2)
        assert sum(p.verify_restart for p in h.pipelines)==int(outcome != "已离房")
        assert len([e for e in events if e["event"]=="stall_healed"])==1
        assert any(e["event"]=="segment_finished" for e in events)


def test_static_comparison_requests_one_restart(monkeypatch, tmp_path, valid_media):
    import numpy as np
    from test_worker_controller import tick_watchdog
    from worker_harness import FakeStreamMonitor
    holder = {}
    h = build_worker(monkeypatch, tmp_path, valid_media, total=155, segment=60,
                     watchdog_factory=tick_watchdog(holder,lambda h: FakeStreamMonitor()))
    holder["h"] = h
    samples = []
    def sample(navigator):
        samples.append(h.clock.now)
        return np.full((144,144),40 * len(samples),dtype=np.float32)
    monkeypatch.setattr(h.navigator_type, "capture_subject_sample", sample)
    assert h.controller.run() == 0
    assert len(samples) == 3 and samples[0] >= 1120
    assert [e["reason"] for e in h.events() if e["event"]=="stall_detected"] == ["static_capture_mismatch"]
    assert sum(p.verify_restart for p in h.pipelines)==1


@pytest.mark.parametrize("race", ["stop", "ended", "new_wait", "unknown"])
def test_admission_orders(system, race):
    e=system
    e.child_options["record"]=False
    target=e.store.add_target("A", now=e.clock())
    observe(e, {"A": RoomStatus.LIVE})
    pump(e, lambda: bool(e.children))
    child=e.children[0]
    job=child.spec.job_id
    admitted=[]
    child.admit=lambda token: admitted.append(token) or True
    def ready(token):
        child.emit("adb_admission", session_key=child.spec.session_key, token=token)
        e.scheduler._collect()
        e.scheduler._check_admissions()
    ready("old")
    if race=="stop":
        e.store.request_stop(job, "manual_stop")
    elif race=="ended":
        observe(e, {"A":RoomStatus.ENDED})
        observe(e, {"A":RoomStatus.ENDED})
        e.scheduler._reconcile_targets()
    elif race=="new_wait":
        ready("new")
    else:
        observe(e, {"A":RoomStatus.UNKNOWN})
    e.scheduler._query_results()
    assert not admitted
    if race in ("new_wait","unknown"):
        observe(e, {"A":RoomStatus.LIVE})
        e.clock.advance(5)
        e.scheduler._check_admissions()
        e.scheduler._query_results()
        e.scheduler._query_results()
        assert admitted==(["new"] if race=="new_wait" else ["old"])
    assert len(e.store.rows("SELECT id FROM jobs"))==1


@pytest.mark.parametrize("stage", ["在线", "地址迟报", "端口迟通", "地址冲突", "掉线重连"])
def test_adb_wait_records_once(monkeypatch, tmp_path, valid_media, stage):
    from src.mvp.mumu_client import MuMuClient
    import src.worker.controller as cm
    h = build_worker(monkeypatch, tmp_path, valid_media, total=2)
    c = h.controller
    c.config.session_key = "本场"
    c.config.vmindex = 1
    manager = cm.MuMuClient()
    port = 16416
    serial = f"127.0.0.1:{port}"
    probes, connections, replies = [], [], []

    def players():
        probes.append(1)
        details = dict(index=1, adb_host_ip="127.0.0.1", adb_port=port, is_android_started=True)
        if len(probes) <= 2 and stage == "地址迟报":
            details["adb_port"] = None
        if len(probes) <= 2 and stage == "地址冲突":
            return {"1": details, "2": dict(details, index=2)}
        return {"1": details}

    manager.get_all_players = players
    manager.confirmed_serial = lambda i, **kw: MuMuClient.confirmed_serial(manager, i, **kw)
    manager.verify_serial = lambda i, s, **kw: MuMuClient.verify_serial(manager, i, s, **kw)
    monkeypatch.setattr(cm, "MuMuClient", lambda **kw: manager)

    def online(device):
        assert device.serial == serial
        return ((stage != "端口迟通" or len(connections) >= 2)
                and (stage != "掉线重连" or len(replies) != 1 or bool(connections)))

    def connect(device):
        connections.append(device.serial)
        return online(device)

    monkeypatch.setattr(cm.AdbDeviceClient, "is_device_ready", online)
    monkeypatch.setattr(cm.AdbDeviceClient, "ensure_connected", connect)
    monkeypatch.setattr(c.stop_event, "wait", h.clock.sleep)

    class Channel:
        def get(self, timeout):
            token = [e["token"] for e in h.events() if e["event"] == "adb_admission"][-1]
            replies.append(token)
            if stage == "掉线重连":
                if len(replies) == 1:
                    raise Empty
                if len(replies) == 2:
                    token = replies[0]
            return [c.config.job_id, c.config.session_key, token]

    monkeypatch.setattr(c, "_open_admission_channel", Channel)
    assert c.run() == 0
    events = h.events()
    waits = [e.get("wait_reason") for e in events]
    if stage in ("地址迟报", "地址冲突"):
        assert "等待 MuMu 报告 ADB 地址" in waits
    if stage in ("端口迟通", "掉线重连"):
        assert connections and "等待 ADB 连接" in waits
    else:
        assert not connections and "等待 ADB 连接" not in waits
    if stage == "掉线重连":
        assert len(replies) == 3 and replies[0] != replies[1] == replies[2]
    assert len(h.pipelines) == len({e["job_id"] for e in events}) == 1
    assert any(e["event"] == "segment_finished" for e in events)


@pytest.mark.parametrize("phase", ["地址", "连接", "场次"])
@pytest.mark.parametrize("reason", ["manual_stop", "anchor_offline"])
def test_cancel_each_adb_wait(monkeypatch, tmp_path, valid_media, phase, reason):
    import src.worker.controller as cm
    h = build_worker(monkeypatch, tmp_path, valid_media)
    c = h.controller
    c.config.session_key = "本场"
    manager = cm.MuMuClient()
    manager.check_stop = lambda event: None
    def serial(*args, **kw):
        if phase == "地址":
            raise ValueError("地址尚未报告")
        return "127.0.0.1:16416"
    manager.confirmed_serial = serial
    monkeypatch.setattr(cm, "MuMuClient", lambda **kw: manager)
    monkeypatch.setattr(cm.AdbDeviceClient, "is_device_ready", lambda self: phase != "连接")
    monkeypatch.setattr(cm.AdbDeviceClient, "ensure_connected", lambda self: False)
    monkeypatch.setattr(c.stop_event, "wait", lambda seconds: c.request_stop(reason))
    class Late:
        def get(self, timeout):
            c.request_stop(reason)
            return [c.config.job_id, c.config.session_key, h.events()[-2]["token"]]
    monkeypatch.setattr(c, "_open_admission_channel", Late)
    assert c.run() == 0
    assert not h.pipelines and not c._navigator
    assert h.events()[-1]["reason"] == reason
