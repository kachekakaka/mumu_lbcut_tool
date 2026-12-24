"""T143 健康视频流下 ADB 瞬时超时豁免、单次复核清告警、静帧容忍与 screencap 熔断回归。"""
from __future__ import annotations

import io
import subprocess
from types import SimpleNamespace

import pytest

from src.worker.continuous_session import ContinuousSession
from src.worker.controller import WorkerConfig, WorkerController
from src.worker.events import WorkerEventEmitter
from src.worker.identity_verifier import IdentityStatus
from src.worker.navigator import WorkerNavigator
from src.worker.room_locator import LandingResult, RoomEvidence
from src.worker.runtime_identity import IdentityObservation, MAX_AGE, RuntimeIdentity
from worker_harness import assert_paired, build_worker

A, B, UID = "7722862315635706666", "7722862315635709999", "58295419229"


def _obs(at: float, room: str | None = A, uid: str = UID, reason: str = "") -> IdentityObservation:
    ev = RoomEvidence(room, uid, source="live_fragment_arguments", observed_at=10000 + at) if room else None
    return IdentityObservation(ev, reason if reason else ("" if room else "room_evidence_unavailable"), at, at + 0.1, 10000 + at)


def _verified_state() -> RuntimeIdentity:
    state = RuntimeIdentity(A, UID)
    state.adopt(LandingResult(True, "target_located", IdentityStatus.VERIFIED, _obs(0).evidence, 1, 0, 10000))
    return state


def test_healthy_stream_adb_timeout_exempt_no_abort_no_unconfirmed_and_single_match_clears(monkeypatch, tmp_path, valid_media):
    """连续 ADB 慢超时跨过 MAX_AGE 且伴随短暂 1～2 秒静帧，健康流不掐录、不贴待核对，单次清晰命中即清告警。"""
    h = build_worker(monkeypatch, tmp_path, valid_media, total=110, segment=10)
    original = h.navigator_type.inspect_live_identity
    timeout_count = [0]
    recovered_after = [False]

    def inspect(self, deadline, stop_requested=lambda: False):
        o = original(self, deadline, stop_requested)
        span = h.pipelines[0].span() if h.pipelines else 0.0
        # 20s～100s（连续 80s > MAX_AGE=75s）全返回纯 ADB 超时，100s 后恢复 1 次正常命中。
        if h.pipelines and len(h.pipelines) == 1 and 20.0 <= span < 100.0:
            timeout_count[0] += 1
            return IdentityObservation(None, "identity_probe_timeout", o.started, o.finished, o.wall_started)
        if timeout_count[0] > 0 and span >= 100.0:
            recovered_after[0] = True
        return o

    # 模拟偶发 2 秒静帧（低于 10s 真冻结阈值），验证不会击穿健康流保护。
    monkeypatch.setattr(
        ContinuousSession,
        "watchdog_snapshot",
        lambda self: SimpleNamespace(video_frozen_sec=2.0, file_stall_sec=0.5, picture_static_sec=0.0),
    )
    monkeypatch.setattr(h.navigator_type, "inspect_live_identity", inspect)

    assert h.controller.run() == 0
    events = h.events()
    assert_paired(events)
    assert timeout_count[0] >= 3 and recovered_after[0]
    assert len(h.pipelines) == 1
    assert not any(e["event"] == "stall_detected" for e in events)
    assert not any(e["event"] == "segment_aborted" for e in events)
    # 绝不因纯 ADB 超时给合格切片打 identity_unconfirmed，且每片交接/结束均保持 verified 非 stale。
    assert not any(e["event"] == "segment_quality_warning" and e["flag"] == "identity_unconfirmed" for e in events)
    handed_or_finished = [e for e in events if e["event"] in ("segment_started", "segment_finished", "segment_handed_off")]
    assert handed_or_finished
    assert all(e.get("room_identity_status") == "verified" and not e.get("room_identity_stale") for e in handed_or_finished)
    assert any(e["event"] == "room_identity_check" and e["action"] == "probe_timeout_exempt" for e in events)


def test_healthy_stream_with_real_freeze_breaks_exemption_and_recovers(tmp_path):
    """ADB 超时超期后一旦视频流真实冻结（>= 10s），豁免立即失效并触发恢复与风险标记。"""
    now = [MAX_AGE + 10.0]
    stream = io.StringIO()
    c = WorkerController(
        WorkerConfig(vmindex=999, target=A, target_kind="room_id", expected_anchor_uid=UID, output_dir=tmp_path),
        WorkerEventEmitter(stream),
    )
    c.target_room_id, c.target_uid = A, UID
    c.current_generation_id = 1
    c.runtime_identity = _verified_state()
    c._navigator = SimpleNamespace(
        inspect_live_identity=lambda *a, **kw: IdentityObservation(None, "identity_probe_timeout", now[0], now[0] + 0.1, 10000 + now[0])
    )
    s = ContinuousSession(c, "serial", "scrcpy", "adb", SimpleNamespace(), clock=lambda: now[0])
    s.epoch = 1
    s.epoch_accepted = True
    s.epoch_ended = False
    s.on_live_page = True
    s.pipe = SimpleNamespace(is_recording=lambda: True, media_time=lambda: now[0])
    snap = [SimpleNamespace(video_frozen_sec=2.0, file_stall_sec=0.0)]
    s.watchdog_snapshot = lambda: snap[0]
    recoveries = []
    s.recover = lambda reason, relocate: recoveries.append((reason, relocate))
    try:
        # 1. 先进入纯 ADB 超时豁免（2s 静帧仍属健康流 -> 豁免不掐录）。
        s.accept_identity(IdentityObservation(None, "identity_probe_timeout", 30.0, 35.0, 10030.0), 30.0)
        assert s.poll_identity() is False
        assert not recoveries
        assert not s.identity_risks.get(1)
        assert s.identity.status == IdentityStatus.VERIFIED

        # 2. 视频冻结涨到 12s（>= 10s 不健康）-> 立即破防触发恢复并标记身份风险。
        snap[0] = SimpleNamespace(video_frozen_sec=12.0, file_stall_sec=0.0)
        assert s.poll_identity() is True
        assert recoveries == [("runtime_identity_unavailable", True)]
        assert s.identity_risks.get(1)
        assert s.identity.status == IdentityStatus.UNCONFIRMED
    finally:
        s.identity_probes.shutdown()
        s.probes.shutdown()
        s.pool.shutdown()


def test_mismatch_during_adb_timeout_exemption_still_intercepts_strictly(tmp_path):
    """处于 ADB 超时豁免期间，只要非超时探针读到错房 MISMATCH，立即解除豁免并严格拦截。"""
    now = [40.0]
    c = WorkerController(
        WorkerConfig(vmindex=999, target=A, target_kind="room_id", expected_anchor_uid=UID, output_dir=tmp_path),
        WorkerEventEmitter(io.StringIO()),
    )
    c.target_room_id, c.target_uid = A, UID
    c.current_generation_id = 1
    c.runtime_identity = _verified_state()
    c._navigator = SimpleNamespace(
        inspect_live_identity=lambda *a, **kw: IdentityObservation(None, "identity_probe_timeout", now[0], now[0] + 0.1, 10000 + now[0])
    )
    s = ContinuousSession(c, "serial", "scrcpy", "adb", SimpleNamespace(), clock=lambda: now[0])
    s.epoch = 1
    s.epoch_accepted = True
    s.epoch_ended = False
    s.on_live_page = True
    s.pipe = SimpleNamespace(is_recording=lambda: True, media_time=lambda: now[0])
    s.watchdog_snapshot = lambda: SimpleNamespace(video_frozen_sec=0.0, file_stall_sec=0.0)
    try:
        s.accept_identity(IdentityObservation(None, "identity_probe_timeout", 30.0, 34.5, 10030.0), 30.0)
        assert s.identity.status == IdentityStatus.VERIFIED
        assert not s.identity_risks.get(1)

        # 非超时探针读到其他房间 B -> 立即标记失证与冲突，不再豁免。
        s.accept_identity(_obs(40.0, room=B, uid="999999"), 40.0)
        assert s.identity.status == IdentityStatus.UNCONFIRMED
        assert s.identity.conflict_since is not None
        assert s.identity_risks.get(1)
    finally:
        s.identity_probes.shutdown()
        s.probes.shutdown()
        s.pool.shutdown()


def test_non_transient_evidence_missing_is_not_exempted_and_needs_two_matches():
    """非超时原因（如 room_evidence_unavailable）不得享有健康流超时豁免，仍需连续 2 次确认恢复。"""
    state = _verified_state()
    assert state.accept(_obs(30.0, room=None, reason="room_evidence_unavailable"), healthy_stream=True) == "suspect"
    assert state.status == IdentityStatus.UNCONFIRMED
    assert state.accept(_obs(32.0, room=A), healthy_stream=True) == "sample"
    assert state.status == IdentityStatus.UNCONFIRMED
    assert state.accept(_obs(33.5, room=A), healthy_stream=True) == "recovered"
    assert state.status == IdentityStatus.VERIFIED


def test_navigator_screencap_timeout_streak_triggers_short_cooldown(monkeypatch, tmp_path):
    """连续两次 screencap 超时后触发短熔断，避免恢复期连环卡死数分钟。"""
    from src.worker import navigator as nav_mod

    nav = WorkerNavigator.__new__(WorkerNavigator)
    nav.adb_exe = tmp_path / "adb.exe"
    nav.adb_exe.touch()
    nav.serial = "127.0.0.1:16416"
    nav._operation_deadline = None
    nav._probe_metrics = {}
    nav._metrics_lock = __import__("threading").Lock()

    calls = [0]

    def slow_fail(*args, **kwargs):
        calls[0] += 1
        raise subprocess.TimeoutExpired(cmd="screencap", timeout=6.0)

    monkeypatch.setattr(nav_mod, "run_client", slow_fail)
    assert nav._capture_frame_array() is None
    assert nav._capture_frame_array() is None
    # 第 3 次处于熔断冷却窗内，应直接返回 None 而不再发起阻塞子进程。
    assert nav._capture_frame_array() is None
    assert calls[0] == 2


def test_first_adb_timeout_arriving_after_identity_deadline_stays_exempt_when_healthy(tmp_path):
    """健康流下首次 ADB 超时即便在 identity.deadline() 之后返回，仍保持 VERIFIED/非 stale 豁免，不转待核对。"""
    from concurrent.futures import Future

    now = [MAX_AGE + 12.0]
    c = WorkerController(
        WorkerConfig(vmindex=999, target=A, target_kind="room_id", expected_anchor_uid=UID, output_dir=tmp_path),
        WorkerEventEmitter(io.StringIO()),
    )
    c.target_room_id, c.target_uid = A, UID
    c.current_generation_id = 1
    c.runtime_identity = _verified_state()
    c._navigator = SimpleNamespace(
        inspect_live_identity=lambda *a, **kw: IdentityObservation(None, "identity_probe_timeout", now[0], now[0] + 0.1, 10000 + now[0])
    )
    s = ContinuousSession(c, "serial", "scrcpy", "adb", SimpleNamespace(), clock=lambda: now[0])
    s.epoch = 1
    s.epoch_accepted = True
    s.epoch_ended = False
    s.on_live_page = True
    s.pipe = SimpleNamespace(is_recording=lambda: True, media_time=lambda: now[0])
    s.watchdog_snapshot = lambda: SimpleNamespace(video_frozen_sec=1.0, file_stall_sec=0.0)
    recoveries = []
    s.recover = lambda reason, relocate: recoveries.append((reason, relocate))
    try:
        fut = Future()
        # 首次超时观察的 finished 落在 deadline() 之后（之前尚未进入 in_exempt）
        fut.set_result(IdentityObservation(None, "identity_probe_timeout", MAX_AGE + 7.0, MAX_AGE + 12.0, 10000 + MAX_AGE + 7.0))
        s.identity_token = 1
        s.identity_future = fut
        s.identity_request = (1, 1, MAX_AGE + 7.0, MAX_AGE + 6.9)

        assert s.poll_identity() is False
        assert not recoveries
        assert s.identity.status == IdentityStatus.VERIFIED
        assert s.identity.transient_issue_only is True
        assert s.identity.stale(now[0]) is False
        assert not s.identity_risks.get(1)
    finally:
        s.identity_probes.shutdown()
        s.probes.shutdown()
        s.pool.shutdown()
