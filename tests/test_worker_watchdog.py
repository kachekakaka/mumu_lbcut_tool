"""录像流画面采样与队列动作验证：后台不直接操作导航或管线，录制期不截图。"""
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock
from itertools import count

import pytest

from src.worker.watchdog import StallWatchdog
from src.worker.continuous_session import ContinuousSession
from src.worker.identity_verifier import IdentityStatus
from src.worker.state_machine import ActionType
from worker_harness import FakeStreamMonitor


def build_dog(generation_provider=lambda: 1):
    pipe = Mock()
    pipe.is_recording.return_value = True
    pipe.get_current_file_size_mb.return_value = 10.0
    # 默认媒体时间随采样推进；各用例独立控制文件大小、视频帧或页面。
    pipe.media_time.side_effect = count()
    pipe.monitor = FakeStreamMonitor()
    nav = Mock()
    nav.get_current_focus_activity.return_value = 'com.ss.android.ugc.aweme.LivePlayActivity'
    nav._capture_frame_array.side_effect = AssertionError('录制期间不得截图')
    actions = []
    dog = StallWatchdog(pipe, nav, 'room', stall_threshold_sec=2,
        segment_recycle_threshold_sec=4, fatal_threshold_sec=9,
        visual_probe_interval_sec=1, generation_provider=generation_provider,
        on_post_action=actions.append)
    return dog, pipe, nav, actions


def test_stalled_file_posts_refresh_without_background_navigation():
    dog, pipe, nav, actions = build_dog()
    for tick in range(5):
        pipe.monitor.set_value(50 + tick * 25)
        dog.check_once(float(tick))
    assert any(a.action_type == ActionType.IN_PLACE_HEAL for a in actions)
    assert all(a.generation_id == 1 for a in actions)
    nav.navigate_route.assert_not_called()
    pipe.stop_segment.assert_not_called()


def test_confirmed_freeze_detected_even_when_file_grows():
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.new_frames = False
    pipe.monitor.frozen_since = 0.
    for tick in range(7):
        pipe.get_current_file_size_mb.return_value = 1 + tick
        dog.check_once(float(tick))
    assert dog.snapshot().video_motion == 0
    assert dog.snapshot().video_frozen_sec >= 2
    assert dog.snapshot().file_stall_sec == 0
    assert dog.snapshot().picture_static_sec == 0
    assert any(a.action_type == ActionType.RESTART_SEGMENT and a.reason == 'video_frozen' for a in actions)
    nav._capture_frame_array.assert_not_called()


def test_static_picture_with_new_frames_is_timed_without_actions():
    dog, pipe, nav, actions = build_dog()
    for tick in range(200):
        pipe.get_current_file_size_mb.return_value = 1 + tick
        dog.check_once(float(tick))
    snap = dog.snapshot()
    assert snap.video_motion == 0 and snap.video_frozen_sec == 0
    assert snap.picture_static_sec >= 190
    assert actions == []
    pipe.monitor.set_value(200)
    dog.check_once(200.)
    assert dog.snapshot().picture_static_sec == 0 and dog.snapshot().video_motion > .003


def test_freeze_after_static_counts_from_confirmed_missing_frames():
    dog, pipe, nav, actions = build_dog()
    for tick in range(30):
        pipe.get_current_file_size_mb.return_value = 1 + tick
        dog.check_once(float(tick))
    assert dog.snapshot().picture_static_sec > 20 and actions == []
    interval = dog.snapshot().static_interval
    assert interval is not None
    pipe.monitor.new_frames = False
    pipe.monitor.frozen_since = 29.5
    for tick in range(30, 35):
        pipe.get_current_file_size_mb.return_value = 1 + tick
        dog.check_once(float(tick))
    assert dog.snapshot().picture_static_sec == 0
    assert [a.reason for a in actions] == ['video_frozen', 'video_frozen']
    assert dog.snapshot().static_interval == interval
    assert dog.snapshot().frozen_frame_seq == actions[-1].progress.frame_seq
    pipe.monitor.frozen_since = None
    pipe.monitor.new_frames = True
    pipe.monitor.set_value(225)
    dog.check_once(36.)
    assert dog.snapshot().static_interval is None and dog.snapshot().frozen_frame_seq is None
    dog.check_once(37.)
    assert dog.snapshot().static_interval != interval


def test_login_page_posts_fatal_without_direct_clicks():
    dog, pipe, nav, actions = build_dog()
    nav.get_current_focus_activity.return_value = 'com.ss.android.ugc.aweme.DYLoginActivity'
    for tick in (0., 1.):
        dog.check_focus_once()
        pipe.get_current_file_size_mb.return_value = 1 + tick
        dog.check_once(tick)
    assert [a.action_type for a in actions] == [ActionType.IN_PLACE_HEAL, ActionType.FATAL_STOP]
    assert actions[-1].reason == 'login_blocked'


def test_generation_changes_while_sampling_are_discarded():
    generation = [1]
    dog, pipe, nav, actions = build_dog(lambda: generation[0])
    original = pipe.monitor.view
    def view():
        generation[0] = 2
        return original()
    pipe.monitor.view = view
    dog.check_once(1.)
    assert dog.snapshot() is None
    assert actions == []
    nav.get_current_focus_activity.return_value = 'DYLoginActivity'
    dog.check_once(2.)
    dog.check_once(3.)
    assert dog.snapshot() is None
    assert actions == []


@pytest.mark.parametrize('new_capture', [False, True], ids=['current', 'retired'])
def test_delayed_third_probe_error_belongs_to_original_capture(new_capture):
    generation = [1]
    dog, pipe, _, actions = build_dog(lambda: generation[0])
    in_last_probe, release = Event(), Event()

    def fail_probe():
        if pipe.is_recording.call_count == 3:
            in_last_probe.set()
            assert release.wait(5)
        raise OSError('模拟采样失败')

    pipe.is_recording.side_effect = fail_probe
    dog.check_interval_sec = 0
    dog.start()
    try:
        assert in_last_probe.wait(5)
        if new_capture:
            generation[0] = 2
        release.set()
        dog._thread.join(5)
        assert not dog._thread.is_alive()
    finally:
        release.set()
        dog.stop()
    assert [(a.generation_id, a.action_type, a.reason) for a in actions] == (
        [] if new_capture else [(1, ActionType.FATAL_STOP, 'watchdog_probe_failed')]
    )


def test_visual_check_unavailable_never_stops_recording():
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.available = False
    for tick in range(120):
        pipe.get_current_file_size_mb.return_value = tick + 1
        dog.check_once(float(tick))
    assert dog.snapshot().video_motion is None
    assert actions == []


def test_missing_new_frames_is_left_to_stream_verification():
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.new_frames = False
    for tick in range(30):
        pipe.get_current_file_size_mb.return_value = tick + 1
        dog.check_once(float(tick))
    assert dog.snapshot().video_frozen_sec == 0
    assert actions == []


def test_confirmed_no_new_frames_counts_from_first_missing_frame():
    dog, pipe, nav, actions = build_dog()
    for tick in range(3):
        pipe.monitor.set_value(50 + tick * 40)
        pipe.get_current_file_size_mb.return_value = tick + 1
        dog.check_once(float(tick))
    pipe.monitor.new_frames = False
    pipe.monitor.frozen_since = 2.5
    pipe.get_current_file_size_mb.return_value = 10
    dog.check_once(3.)
    assert dog.snapshot().video_frozen_sec == .5
    for tick, size in ((5., 11), (7., 12)):
        pipe.get_current_file_size_mb.return_value = size
        dog.check_once(tick)
    assert [a.reason for a in actions] == ['video_frozen', 'video_frozen']
    assert [a.action_type for a in actions] == [ActionType.IN_PLACE_HEAL, ActionType.RESTART_SEGMENT]


def test_new_watchdog_restarts_freeze_timing_from_its_creation():
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.new_frames = False
    pipe.monitor.frozen_since = 2.0
    dog.check_once(20.)
    assert dog.snapshot().video_frozen_sec == 0
    pipe.get_current_file_size_mb.return_value = 11
    dog.check_once(21.)
    assert dog.snapshot().video_frozen_sec == 1


def test_first_thread_sample_precedes_interval_wait():
    import threading
    dog,pipe,nav,actions=build_dog()
    dog.check_interval_sec=60
    sampled=threading.Event()
    check=dog.check_once
    def sample():
        check()
        sampled.set()
    dog.check_once=sample
    dog.start()
    try:
        assert sampled.wait(1), '首轮采样不能等待常规轮询间隔'
    finally:
        dog.stop()
    nav.get_current_focus_activity.assert_not_called()


def test_white_gallery_loading_is_not_a_confirmed_login():
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.set_value(250)
    for tick in (0., 1.):
        pipe.get_current_file_size_mb.return_value = 10 + tick
        pipe.media_time.return_value = tick
        dog.check_once(tick)
    assert dog.snapshot().login_blocked is False
    assert not any(a.reason in ('login_prompt_detected', 'login_blocked') for a in actions)


def media_session(**thresholds):
    _, pipe, nav, actions = build_dog()
    pipe.media_time.side_effect = None
    pipe.media_time.return_value = 101.
    dog = StallWatchdog(pipe, nav, '1', generation_provider=lambda: 1,
                        on_post_action=actions.append, **thresholds)
    session = ContinuousSession.__new__(ContinuousSession)
    session.c = SimpleNamespace(_watchdog=dog, current_generation_id=1)
    session.pipe = pipe
    session.identity = SimpleNamespace(status=IdentityStatus.VERIFIED)
    session.on_live_page = True
    session.recover = Mock()
    session.clock = lambda: session.now
    dog.check_once(0.)
    return session, dog, pipe, actions


@pytest.mark.parametrize("stall,cutoff", [(10,20),(13,26)])
def test_cancelled_restart_rearms_at_bounded_deadline(stall,cutoff):
    session,dog,pipe,actions = media_session(stall_threshold_sec=stall)
    dog.check_once(stall)
    session.now = stall
    assert not session.handle_media_action(actions.pop())
    dog.check_once(cutoff)
    trigger = actions.pop()
    assert trigger.action_type == ActionType.RESTART_SEGMENT
    pipe.get_current_file_size_mb.return_value += 1
    session.now = cutoff
    assert not session.handle_media_action(trigger)
    for sec in (cutoff+2, cutoff+3.99, cutoff+4):
        assert not actions
        pipe.get_current_file_size_mb.return_value += .1
        dog.check_once(sec)
    session.now = cutoff+4
    assert session.handle_media_action(actions.pop())
    session.recover.assert_called_once()
    assert session.recover.call_args.kwargs["stall"] == dict(action_level="RESTART_SEGMENT",
        byte_stall_sec=0,media_stall_sec=cutoff+4,stall_duration_sec=cutoff+4)


@pytest.mark.parametrize("catch_up", [True,False])
def test_stale_action_does_not_split_and_next_outage_can_restart(catch_up,caplog):
    caplog.set_level('INFO',logger='src.worker.watchdog')
    session,dog,pipe,actions = media_session()
    dog.check_once(10.)
    dog.check_once(20.)
    trigger = actions.pop()
    actions.clear()
    session.now = 20.2
    pipe.get_current_file_size_mb.return_value = 35.523
    if not catch_up:
        pipe.media_time.return_value = 106.748
    assert not session.handle_media_action(trigger)
    assert dog.snapshot().confirming_progress
    for sec in (22.,24.,26.):
        pipe.get_current_file_size_mb.return_value += 1
        pipe.media_time.return_value += 1
        dog.check_once(sec)
    assert not actions and not session.recover.called
    assert not dog.snapshot().confirming_progress and caplog.text.count('采集进度恢复稳定')==1
    dog.check_once(36.)
    dog.check_once(46.)
    session.now = 46.
    assert session.handle_media_action(actions.pop())
    assert session.recover.call_args.kwargs["stall"]["stall_duration_sec"] == 20.


def test_pre_post_recheck_and_stall_recurrence_during_confirmation():
    session,dog,pipe,actions = media_session()
    # 第一次采样到投递之间就恢复，不能投出旧重启。仅推进一次就再停也必须重新报警。
    pipe.get_current_file_size_mb.side_effect = [10., 11.]
    pipe.media_time.side_effect = [101., 102.]
    dog.check_once(20.)
    assert not actions
    pipe.get_current_file_size_mb.side_effect = pipe.media_time.side_effect = None
    pipe.get_current_file_size_mb.return_value = 11.
    pipe.media_time.return_value = 102.
    dog.check_once(30.)
    dog.check_once(40.)
    assert [a.action_type for a in actions] == [ActionType.IN_PLACE_HEAL, ActionType.RESTART_SEGMENT]


@pytest.mark.parametrize("moving", ["bytes","media"])
def test_one_permanently_stalled_channel_restarts_at_twenty(moving):
    session,dog,pipe,actions = media_session()
    for sec in range(2,21,2):
        if moving == "bytes":
            pipe.get_current_file_size_mb.return_value += .01
        else:
            pipe.media_time.return_value += 1
        dog.check_once(sec)
    session.now = 20.
    assert len(actions) == 2 and session.handle_media_action(actions[-1])
    assert session.recover.call_args.kwargs["stall"]["stall_duration_sec"] == 20.


def test_slow_adb_never_holds_progress_lock_or_posts_retired_login():
    session,dog,pipe,actions = media_session()
    started,release = Event(),Event()
    def query():
        started.set()
        assert release.wait(4)
        return 'DYLoginActivity'
    dog.navigator.get_current_focus_activity.side_effect = query
    from threading import Thread
    thread = Thread(target=dog.check_focus_once)
    thread.start()
    try:
        assert started.wait(2)
        dog.check_once(10.)
        dog.check_once(20.)
        assert thread.is_alive() and len(actions)==2
        dog.stop()
    finally:
        release.set()
        thread.join(2)
    assert all(a.reason == 'file_progress_stalled' for a in actions)


def test_cancel_confirmed_freeze_if_frames_resumed():
    session,dog,pipe,actions = media_session()
    pipe.monitor.frozen_since = 0.
    pipe.monitor.new_frames = False
    pipe.media_time.return_value += 1
    pipe.get_current_file_size_mb.return_value += 1
    dog.check_once(16.)
    pipe.monitor.frozen_since = None
    pipe.monitor.new_frames = True
    session.now = 16.1
    assert not session.handle_media_action(actions.pop()) and not session.recover.called


def test_embedded_white_card_static_accumulates_even_when_outer_video_moves():
    """背后直播画面与弹幕持续变动时，居中静态白底卡片仍准确累加静止时长且零截屏、零动作。"""
    import numpy as np
    from src.worker.stream_monitor import FRAME_H, FRAME_W

    dog, pipe, nav, actions = build_dog()
    for tick in range(36):
        frame = np.full((FRAME_H, FRAME_W), 40 if tick % 2 == 0 else 160, dtype=np.uint8)
        frame[int(FRAME_H * 0.28):int(FRAME_H * 0.72), int(FRAME_W * 0.15):int(FRAME_W * 0.85)] = 245
        pipe.monitor.frame = frame
        pipe.get_current_file_size_mb.return_value = 10 + tick
        dog.check_once(float(tick))

    snap = dog.snapshot()
    assert snap.embedded_card_static_sec >= 30.0
    assert actions == []
    nav._capture_frame_array.assert_not_called()

    # 卡片消失后立即归零
    pipe.monitor.set_value(90)
    pipe.get_current_file_size_mb.return_value = 50
    dog.check_once(36.0)
    assert dog.snapshot().embedded_card_static_sec == 0.0


def test_embedded_white_card_ignores_dark_static_and_resets_on_freeze():
    """普通暗色静止画面与视频冻结均不计入居中白底卡片时长。"""
    dog, pipe, nav, actions = build_dog()
    pipe.monitor.set_value(80)
    for tick in range(40):
        pipe.get_current_file_size_mb.return_value = 10 + tick
        dog.check_once(float(tick))
    assert dog.snapshot().embedded_card_static_sec == 0.0

    pipe.monitor.set_value(245)
    for tick in range(40, 46):
        pipe.get_current_file_size_mb.return_value = 10 + tick
        dog.check_once(float(tick))
    assert dog.snapshot().embedded_card_static_sec >= 4.0

    pipe.monitor.new_frames = False
    pipe.monitor.frozen_since = 45.5
    pipe.get_current_file_size_mb.return_value = 60
    dog.check_once(46.0)
    assert dog.snapshot().embedded_card_static_sec == 0.0
