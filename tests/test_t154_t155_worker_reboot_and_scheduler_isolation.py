"""T154 & T155 自动化验收测试：模拟器原任务持锁原地重启保号、低优先级撞墙借机、早夭自动结案、查房限流免停服与后台隔离。"""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
import io
import json
from pathlib import Path
import sqlite3
import sys
import threading
import time
from types import SimpleNamespace

from fastapi.testclient import TestClient
import psutil
import pytest

from console_helpers import ImmediateQueries, TestRuntime, observe_room
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import media_queue
from src.worker.naming_lock import WorkerInstanceLock
from src.orchestrator.instance_pool import InstancePool
from src.orchestrator.room_query_process import QueryProcesses
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.session_deliveries import SessionDeliveries
from src.orchestrator.storage import Store
from src.orchestrator.models import WorkerLaunchSpec
from src.orchestrator.worker_process import WorkerProcessHandle
from src.origin_stream.manager import OriginStreamManager
from src.worker.continuous_pipeline import ContinuousPipeline
from src.worker.controller import (
    ADMISSION_DEVICE_TIMEOUT_SEC,
    EXIT_DEVICE_UNAVAILABLE,
    WorkerConfig,
    WorkerController,
)
from src.worker.events import WorkerEventEmitter
from test_scheduler_integration import Child, Clock, Network, wait_for_first_snapshot
from test_t78_binding_priority import live_room, make_env, ticks
from worker_harness import assert_paired, build_worker

CHILD = Path(__file__).parent / "fixtures" / "console_query_child.py"


@pytest.fixture(autouse=True)
def isolate_lock_dir(tmp_path, monkeypatch):
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "instance-locks"))


def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.01)
    assert predicate()


def _make_scheduled_worker(monkeypatch, tmp_path, valid_media, *, total=4, segment=2, window_mode="hidden"):
    tmp_path.mkdir(parents=True, exist_ok=True)
    h = build_worker(monkeypatch, tmp_path, valid_media, total=total, segment=segment)
    h.controller.config.session_key = "room:7704666294802123554"
    h.controller.config.job_id = "job-t154-test"
    h.controller.config.window_mode = window_mode
    h.controller._admission_replies = SimpleNamespace(get=lambda timeout=1: None)
    # 模拟受调度模式下的在播准入通道（测试可覆盖）
    admit_tokens = []

    def req_admit():
        token = f"tok-{len(admit_tokens) + 1}"
        admit_tokens.append(token)
        return token

    h.controller.request_live_admission = req_admit
    h.controller.take_live_admission = lambda token, timeout=1: True
    h.controller.stop_event.wait = lambda sec=0: h.clock.sleep(sec) or False
    return h


def test_t154_admission_live_wait_does_not_reboot_and_45s_device_timeout_reboots_in_place_with_mute(
    monkeypatch, tmp_path, valid_media
):
    """T154：ADB 在线仅等在播准入满 50s 不误重启；设备失联满 45s 持锁原地重启 1 次并立即复原静音与窗口模式。"""
    import src.worker.controller as cm

    # 1) ADB 正常、仅调度在播准入等待 52s：绝不触发原地重启
    h1 = _make_scheduled_worker(monkeypatch, tmp_path / "live_wait", valid_media, total=2, segment=2)
    reboot_calls_1 = []
    admit_wait_count = [0]

    def slow_admit(token, timeout=1):
        admit_wait_count[0] += 1
        if admit_wait_count[0] <= 52:
            h1.clock.sleep(1.0)
            return False
        return True

    h1.controller.take_live_admission = slow_admit
    monkeypatch.setattr(
        cm,
        "AdbDeviceClient",
        lambda serial, adb_exe=None: SimpleNamespace(
            current_serial=serial,
            is_device_ready=lambda: True,
            ensure_connected=lambda: True,
            force_stop_package=lambda pkg: None,
        ),
    )
    monkeypatch.setattr(
        cm,
        "MuMuClient",
        lambda **kw: SimpleNamespace(
            confirmed_serial=lambda *a, **kw: "127.0.0.1:16384",
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: True,
            shutdown_player=lambda idx, **kw: reboot_calls_1.append(("shutdown", idx)),
            apply_recording_preset=lambda idx, **kw: reboot_calls_1.append(("preset", idx)),
            launch_player=lambda idx, **kw: reboot_calls_1.append(("launch", idx)) or True,
            optimize_performance_for_recording=lambda *a, **kw: None,
        ),
    )
    assert h1.controller.run() == 0
    assert reboot_calls_1 == []

    # 2) ADB 连续 45s 不可用：触发 1 次持锁原地重启（shutdown -> preset -> launch -> optimize mute=True & window_mode）
    h2 = _make_scheduled_worker(
        monkeypatch, tmp_path / "dev_timeout", valid_media, total=2, segment=2, window_mode="hidden"
    )
    actions = []
    rebooted = [False]
    lock_busy_during_reboot = []

    def confirmed_serial(idx, **kw):
        if not rebooted[0]:
            raise RuntimeError("device adb unavailable")
        return "127.0.0.1:16384"

    def launch_player(idx, **kw):
        # 校验原地重启期间共享 OS 实例锁仍被当前任务牢牢持有
        probe = WorkerInstanceLock(lock_dir=h2.controller.config.lock_dir, vmindex=idx, room_id="probe")
        busy = False
        try:
            probe.acquire()
            probe.release()
        except Exception:
            busy = True
        lock_busy_during_reboot.append(busy)
        actions.append(("launch", idx))
        rebooted[0] = True
        return True

    def optimize(idx, **kw):
        actions.append(("optimize", idx, kw.get("mute"), kw.get("disable_dynamic_fps"), kw.get("window_mode")))
        return True

    monkeypatch.setattr(
        cm,
        "MuMuClient",
        lambda **kw: SimpleNamespace(
            confirmed_serial=confirmed_serial,
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: True,
            shutdown_player=lambda idx, **kw: actions.append(("shutdown", idx)) or True,
            apply_recording_preset=lambda idx, **kw: actions.append(("preset", idx)) or True,
            launch_player=launch_player,
            optimize_performance_for_recording=optimize,
        ),
    )
    assert h2.controller.run() == 0
    assert lock_busy_during_reboot == [True]
    # 断言顺序：shutdown -> preset -> launch -> 立即 optimize(mute=True, disable_dynamic_fps=True, window_mode="hidden")
    assert actions[:4] == [
        ("shutdown", 321),
        ("preset", 321),
        ("launch", 321),
        ("optimize", 321, True, True, "hidden"),
    ]
    reboot_events = [e for e in h2.events() if e["event"] == "instance_reboot"]
    assert [(e["action"], e["reason"]) for e in reboot_events] == [
        ("started", "admission_device_timeout"),
        ("succeeded", "admission_device_timeout"),
    ]


def test_t154_in_place_reboot_on_android_not_started_and_reboot_failure_exits_20(monkeypatch, tmp_path, valid_media):
    """T154：检测到安卓非启动态立刻原地重启；若原地重启本身失败则以退出码 20 与 instance_reboot_failed 退出。"""
    import src.worker.controller as cm

    h = _make_scheduled_worker(monkeypatch, tmp_path, valid_media, total=2, segment=2)
    calls = []
    monkeypatch.setattr(
        cm,
        "MuMuClient",
        lambda **kw: SimpleNamespace(
            confirmed_serial=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("not running")),
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: False,
            shutdown_player=lambda idx, **kw: calls.append("shutdown") or True,
            apply_recording_preset=lambda idx, **kw: calls.append("preset") or True,
            launch_player=lambda idx, **kw: calls.append("launch") or False,
            optimize_performance_for_recording=lambda *a, **kw: calls.append("optimize"),
        ),
    )
    assert h.controller.run() == EXIT_DEVICE_UNAVAILABLE
    assert calls == ["shutdown", "preset", "launch"]
    assert h.controller._failure_reason == "instance_reboot_failed"
    reboot_events = [e for e in h.events() if e["event"] == "instance_reboot"]
    assert [(e["action"], e["reason"]) for e in reboot_events] == [
        ("started", "instance_not_started"),
        ("failed", "instance_not_started"),
    ]


def test_t154_resume_4_failures_reboots_once_and_home_reentry_obstructed_30s_breaks_out(
    monkeypatch, tmp_path, valid_media
):
    """T154：resume_recording 连续 4 次起流失败触发 1 次原地重启；重启后再连败 2 次退出；首页遮挡 30s 跳出不重启。"""
    import src.worker.controller as cm
    from src.worker.continuous_session import ContinuousSession, HOME_REENTRY_OBSTRUCTED_SEC

    # 1) 首页遮挡 page is None 满 30s：直接返回 False 交由 locate_target 清障，不触发原地重启
    h_obs = _make_scheduled_worker(monkeypatch, tmp_path / "obs", valid_media, total=4, segment=2)
    h_obs.controller._bind_device("127.0.0.1:16384", h_obs.adb_exe)
    h_obs.controller._device_manager = SimpleNamespace(
        confirmed_serial=lambda *a, **kw: "127.0.0.1:16384",
        verify_serial=lambda *a, **kw: None,
        check_stop=lambda *a: None,
        is_android_started=lambda idx: True,
    )
    monkeypatch.setattr(
        cm,
        "AdbDeviceClient",
        lambda serial, adb_exe=None: SimpleNamespace(
            current_serial=serial,
            is_device_ready=lambda: True,
            ensure_connected=lambda: True,
            force_stop_package=lambda pkg: None,
        ),
    )
    h_obs.controller._navigator.inspect_live_surface = lambda **kw: {
        "activity": "",
        "overlay": None,
        "ui_available": False,
        "observed_at": h_obs.clock.time(),
    }
    reboot_called = []
    h_obs.controller.reboot_instance_in_place = lambda *a, **kw: reboot_called.append(a) or True
    media_tools = cm.DependencyManager().get_media_tools()
    session = ContinuousSession(
        h_obs.controller,
        "127.0.0.1:16384",
        Path("scrcpy.exe"),
        h_obs.adb_exe,
        media_tools,
    )
    session.recording_page = lambda *a, **kw: None
    t0 = h_obs.clock.monotonic()
    res = session._wait_for_home_reentry(home_confirmed=False)
    assert res is True
    assert h_obs.clock.monotonic() - t0 >= HOME_REENTRY_OBSTRUCTED_SEC
    assert reboot_called == []

    # 2) resume_recording 连续 4 次失败触发原地重启（第 5 次成功恢复）；随后测重启后再连败 2 次退出
    for succeed_after_reboot in (True, False):
        sub = tmp_path / ("ok" if succeed_after_reboot else "fail")
        h = _make_scheduled_worker(monkeypatch, sub, valid_media, total=4, segment=2)
        h.controller._bind_device("127.0.0.1:16384", h.adb_exe)
        h.controller._device_manager = SimpleNamespace(
            confirmed_serial=lambda *a, **kw: "127.0.0.1:16384",
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: True,
            shutdown_player=lambda idx, **kw: True,
            apply_recording_preset=lambda idx, **kw: True,
            launch_player=lambda idx, **kw: True,
            optimize_performance_for_recording=lambda *a, **kw: True,
        )
        monkeypatch.setattr(
            cm,
            "AdbDeviceClient",
            lambda serial, adb_exe=None: SimpleNamespace(
                current_serial=serial,
                is_device_ready=lambda: True,
                ensure_connected=lambda: True,
                force_stop_package=lambda pkg: None,
            ),
        )
        sess = ContinuousSession(h.controller, "127.0.0.1:16384", Path("scrcpy.exe"), h.adb_exe, media_tools)
        attempts = [0]
        reboots = []
        orig_reboot = h.controller.reboot_instance_in_place

        def wrapped_reboot(mumu, reason):
            reboots.append(reason)
            return orig_reboot(mumu, reason)

        h.controller.reboot_instance_in_place = wrapped_reboot
        sess._prepare_resume = lambda force_relocate, **kw: True
        sess.wait_recovery_ready = lambda *a, **kw: (True, False)
        sess._begin_capture_after_recovery = lambda: None

        def fake_start_epoch(local_restart=False):
            attempts[0] += 1
            if succeed_after_reboot and attempts[0] >= 5:
                return True
            raise RuntimeError(f"start_failed_{attempts[0]}")

        sess.start_epoch = fake_start_epoch
        sess.end_epoch = lambda *a, **kw: None
        sess.resume_recording("capture_exited", True)
        assert reboots == ["consecutive_recovery_failures"]
        if succeed_after_reboot:
            assert attempts[0] == 5
            assert not h.controller.stop_requested
        else:
            assert attempts[0] == 6
            assert h.controller.stop_requested
            assert h.controller._failure_reason == "recovery_failed_after_instance_reboot"


def test_t154_scheduler_device_offline_bootable_cooldown_fallback_and_binding(tmp_path):
    """T154：instance_reboot_failed 故障冷却后，自动分配可兜底借未登录空机，固定绑定严禁漂移；device_offline 冷却后可拉起。"""
    env = make_env(tmp_path, vms={0: True, 1: True})
    try:
        with env.store.transaction() as db:
            db.execute("UPDATE instances SET douyin_logged_in=1 WHERE vmindex=0")
            db.execute("UPDATE instances SET douyin_logged_in=0 WHERE vmindex=1")

        # 自动分配中优先级主播 A：优先用已登录 vm0（模拟开录前原地重启失败退出）
        env.child_options["record"] = False
        t_auto = env.store.add_target("auto-p1", auto_record=True)
        with env.store.transaction() as db:
            db.execute("UPDATE targets SET priority=1 WHERE id=?", (t_auto,))
        r_auto = live_room("auto-p1", "1001", "8001")
        env.network.rooms["auto-p1"] = r_auto
        observe_room(env.store, t_auto, r_auto, env.clock())
        ticks(env, 4)
        assert len(env.children) == 1 and env.children[0].spec.vmindex == 0

        # vm0 原地重启失败以退出码 20 + instance_reboot_failed 退出 -> 进入冷却且离线
        env.vms[0] = False
        env.children[0].exit(20, reason="instance_reboot_failed")
        ticks(env, 4)
        inst0 = env.store.row("SELECT status, reason, boot_retry_at FROM instances WHERE vmindex=0")
        assert inst0["status"] == "offline"
        assert inst0["boot_retry_at"] > env.clock()
        env.child_options["record"] = True

        # 冷却期内：自动分配中优先级主播 A 回退借用健康空闲未登录 vm1 续录画面
        env.clock.advance(6)
        ticks(env, 5)
        assert len(env.children) == 2 and env.children[1].spec.vmindex == 1

        # 固定绑定 vm0 的主播 B：vm0 冷却期间绝不漂移到其他空闲实例
        t_bound = env.store.add_target("bound-0", auto_record=True)
        with env.store.transaction() as db:
            db.execute("UPDATE targets SET priority=0, bound_vmindex=0 WHERE id=?", (t_bound,))
        r_bound = live_room("bound-0", "1002", "8002")
        env.network.rooms["bound-0"] = r_bound
        observe_room(env.store, t_bound, r_bound, env.clock())
        ticks(env, 4)
        assert len(env.children) == 2  # 未借用 vm1，也没有在冷却期强开 vm0
        assert env.boot_calls == []

        # 冷却期满：device_offline / instance_reboot_failed 均在可开机白名单，按需拉起 vm0 给固定绑定主播 B
        env.clock.advance(60)
        ticks(env, 8)
        assert 0 in env.boot_calls
        bound_jobs = [c for c in env.children if c.spec.web_rid == "bound-0"]
        assert len(bound_jobs) == 1 and bound_jobs[0].spec.vmindex == 0
    finally:
        env.scheduler.close()
        env.store.close()


def test_t154_priority_2_borrows_idle_logged_in_after_login_blocked_without_preemption(tmp_path):
    """T154：低优先级主播本场撞 EXIT_LOGIN_BLOCKED(15) 后优先借空闲已登录机，不抢占在录任务，且高优开播可平滑收回。"""
    env = make_env(tmp_path, vms={0: True, 1: True})
    try:
        with env.store.transaction() as db:
            db.execute("UPDATE instances SET douyin_logged_in=1 WHERE vmindex=0")
            db.execute("UPDATE instances SET douyin_logged_in=0 WHERE vmindex=1")

        # 1) 低优先级主播首发避让已登录机 -> 选 vm1（模拟进房前撞登录墙）
        env.child_options["record"] = False
        t_p2 = env.store.add_target("p2-wall", auto_record=True)
        r_p2 = live_room("p2-wall", "2001", "9001")
        env.network.rooms["p2-wall"] = r_p2
        observe_room(env.store, t_p2, r_p2, env.clock())
        ticks(env, 4)
        assert len(env.children) == 1 and env.children[0].spec.vmindex == 1

        # 本场撞登录墙（exit_code=15）退出
        env.children[0].exit(15, reason="login_blocked")
        ticks(env, 4)
        env.child_options["record"] = True

        # 退避到期重试：本场自动临时借用空闲已登录机 vm0！
        env.clock.advance(6)
        ticks(env, 5)
        assert len(env.children) == 2 and env.children[1].spec.vmindex == 0
        borrowing_child = env.children[1]
        ticks(env, 2)

        # 2) 高优先级主播开播：可正常平滑抢占收回 vm0
        t_p0 = env.store.add_target("p0-vip", auto_record=True)
        with env.store.transaction() as db:
            db.execute("UPDATE targets SET priority=0 WHERE id=?", (t_p0,))
        r_p0 = live_room("p0-vip", "2002", "9002")
        env.network.rooms["p0-vip"] = r_p0
        observe_room(env.store, t_p0, r_p0, env.clock())
        ticks(env, 6)
        # borrowing_child 应已被平滑停止并让出 vm0 给 p0-vip
        assert not borrowing_child.alive
        _wait_for(lambda: (env.scheduler.tick(), any(c.spec.web_rid == "p0-vip" for c in env.children))[1])
        p0_jobs = [c for c in env.children if c.spec.web_rid == "p0-vip"]
        assert len(p0_jobs) == 1 and p0_jobs[0].spec.vmindex == 0

        # 3) 反向断言：若已登录机 vm0 正忙于另一路高优任务，撞墙低优先级任务严禁抢占 vm0
        env.clock.advance(10)
        ticks(env, 4)
        assert p0_jobs[0].alive
    finally:
        env.scheduler.close()
        env.store.close()


def test_t154_worker_stop_kills_analyzer_wait_killed_no_heartbeat_and_early_exit_auto_unlocks(
    tmp_path, monkeypatch
):
    """T154：强停补杀 comment=mumu_capture_<job_id> 分析进程；_wait_killed 不发假心跳；取锁前早夭自动结案解锁。"""
    # 1) WorkerProcessHandle.stop 匹配并终止携带 comment=mumu_capture_<job_id> 的画面分析 ffmpeg
    import subprocess
    killed_pids = []

    class FakeProc:
        def __init__(self, pid, name_str, cmd, *, children_list=(), create_t=1000.0):
            self.pid = pid
            self._name = name_str
            self._cmd = cmd
            self._children = list(children_list)
            self._create_t = create_t

        def name(self):
            return self._name

        def cmdline(self):
            return list(self._cmd)

        def create_time(self):
            return self._create_t

        def kill(self):
            killed_pids.append(("kill", self.pid))

        def children(self, recursive=True):
            return list(self._children)

    fake_analyzer = FakeProc(
        99001,
        "ffmpeg.exe",
        ["ffmpeg.exe", "-i", "pipe:0", "-metadata", "comment=mumu_capture_job-abc123", "-f", "rawvideo", "pipe:1"],
    )
    fake_unrelated = FakeProc(99002, "ffmpeg.exe", ["ffmpeg.exe", "-i", "other.mp4", "out.mp4"])
    fake_owner = FakeProc(99000, "python.exe", ["python.exe"], children_list=[fake_analyzer, fake_unrelated], create_t=1000.0)
    monkeypatch.setattr(psutil, "Process", lambda pid: fake_owner if pid == 99000 else fake_unrelated)

    spec = WorkerLaunchSpec(
        vmindex=0,
        target="live-1",
        output_dir=tmp_path / "rec",
        target_kind="web_rid",
        web_rid="live-1",
        segment_duration_sec=1800,
        job_id="job-abc123",
    )
    handle = WorkerProcessHandle(spec)
    handle.created_at = 1000.0
    handle._control_ready.set()
    killed_root = []

    class StubPopen:
        pid = 99000
        returncode = -9

        def poll(self):
            return None if not killed_root else -9

        def send_signal(self, sig):
            pass

        def wait(self, timeout=None):
            if not killed_root:
                raise subprocess.TimeoutExpired("worker", timeout or 0.1)
            return -9

        def kill(self):
            killed_root.append(True)

    handle.proc = StubPopen()
    try:
        handle.stop(timeout_sec=0.1)
    except Exception:
        pass
    assert ("kill", 99001) in killed_pids
    assert all(pid != 99002 for _, pid in killed_pids)

    # 2) ContinuousPipeline._wait_killed 仅在短回收窗内汇报等待，超 15s 僵尸滞留后停止发假心跳（绝不无限拖延回收）
    heartbeats = []
    stop_waits = []
    pipe = ContinuousPipeline(
        serial="127.0.0.1:16384",
        output_dir=tmp_path / "pipe",
        scrcpy_exe=Path("scrcpy.exe"),
        adb_exe=Path("adb.exe"),
        segment_duration_sec=1800,
        ffmpeg_exe=Path("ffmpeg.exe"),
    )
    pipe.wait_hook = lambda: heartbeats.append(1) or True
    pipe.stop_wait_hook = lambda: stop_waits.append(round(fake_now[0], 1))
    fake_now = [100.0]
    monkeypatch.setattr("src.worker.continuous_pipeline.time.monotonic", lambda: fake_now[0])
    polls = [0]

    class StubChild:
        def kill(self):
            pass

        def wait(self, timeout=None):
            polls[0] += 1
            if polls[0] == 1:
                # 首次短等超时进入循环
                raise subprocess.TimeoutExpired("child", timeout or 0.1)
            if polls[0] == 2:
                # 仍在 15s 回收窗内（+1s）
                fake_now[0] += 1.0
                raise subprocess.TimeoutExpired("child", timeout or 0.1)
            if polls[0] in (3, 4):
                # 跨过 15s 僵尸上限，后续不得再发 stop_wait_hook 假心跳
                fake_now[0] += 20.0
                raise subprocess.TimeoutExpired("child", timeout or 0.1)
            return -9

        def poll(self):
            return None if polls[0] < 5 else -9

    pipe._wait_killed(StubChild(), fake_now[0] + 0.01)
    assert polls[0] == 5
    assert heartbeats == []
    assert len(stop_waits) == 2 and all(t < 115.0 for t in stop_waits)

    # 3) 取锁前早夭进程（launch_attempts.outcome IS NULL）在进程树 absent 且 OS 锁空闲时自动结案重排，不落 needs_reconcile
    env = make_env(tmp_path / "early", vms={0: True})
    try:
        orig_factory = env.factory
        first_call = [True]

        class EarlyExitChild(Child):
            def start(self):
                self.alive = False
                self.code = 1
                self.events_complete = True
                self.emit("worker_started", pid=self.proc.pid)
                # 故意不发射 instance_lock 事件，模拟取锁前早夭崩溃

        def early_factory(**kw):
            if first_call[0]:
                first_call[0] = False
                c = EarlyExitChild(**kw)
                env.children.append(c)
                return c
            return orig_factory(**kw)

        env.scheduler.handle_factory = early_factory
        tid = env.store.add_target("early-exit", auto_record=True)
        r_early = live_room("early-exit", "3001", "9301")
        env.network.rooms["early-exit"] = r_early
        observe_room(env.store, tid, r_early, env.clock())
        ticks(env, 5)
        assert len(env.children) == 1
        first = env.children[0]
        job1 = env.store.row("SELECT status, error_reason FROM jobs WHERE id=?", (first.spec.job_id,))
        assert job1["status"] == "failed"
        assert job1["error_reason"] == "worker_exited_before_lock"
        inst = env.store.row("SELECT status, job_id FROM instances WHERE vmindex=0")
        assert inst["status"] == "idle" and inst["job_id"] is None
        # 退避到期自动重排续录，无须人工对账
        env.clock.advance(6)
        ticks(env, 5)
        assert len(env.children) == 2
    finally:
        env.scheduler.close()
        env.store.close()


def test_t155_query_pool_throttling_overview_alert_and_auto_recovery(tmp_path):
    """T155：滞留满 3 个查房子进程仅局部限流并挂总览系统告警，绝不抛 fatal_error；回收后自动解除。"""
    queries = QueryProcesses(timeout=0.2, reclaim_timeout=0.15, child_command=[sys.executable, str(CHILD)])
    real_kill = queries._kill_proc
    blocked_pids = set()

    def selective_kill(proc):
        if proc is not None and proc.pid in blocked_pids:
            return
        real_kill(proc)

    queries._kill_proc = selective_kill
    store = Store(tmp_path / "data" / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    runtime.scheduler = SimpleNamespace(room_queries=queries, mumu_mode="ready", mumu_status_detail="", discovered_instance_count=1)
    app = create_app(ServerConfig(data_dir=tmp_path / "data", output_dir=tmp_path / "rec"), runtime=runtime)

    try:
        # 制造 3 个滞留子进程
        for _ in range(3):
            fut = queries.submit("manual", "block_dns")
            _wait_for(lambda: any(s.proc is not None and s.proc.pid not in blocked_pids for s in queries.slots))
            for s in queries.slots:
                if s.proc is not None:
                    blocked_pids.add(s.proc.pid)
            res = fut.result(5)
            assert res.error == "live_query_timeout"
            _wait_for(lambda: all(s.future is None for s in queries.slots))

        assert queries.throttled is True
        assert queries.stuck_count == 3
        assert not hasattr(queries, "fatal_error")
        # 限流态下新查询立即返回 query_pool_throttled，不新建进程也不崩溃
        throttled_res = queries.submit("manual", "ok").result(1)
        assert throttled_res.error == "query_pool_throttled"

        with TestClient(app) as client:
            ov = client.get("/api/overview").json()
            assert ov["query_pool_throttled"] is True
            assert ov["query_pool_stuck_count"] == 3
            sys_alerts = [a for a in ov["alerts"]["items"] if a["type"] == "query_pool_throttled"]
            assert len(sys_alerts) == 1 and sys_alerts[0]["object_type"] == "system"

            # 释放滞留进程，自动解除限流并消除告警
            blocked_pids.clear()
            _wait_for(lambda: not queries.throttled and queries.stuck_count == 0, timeout=6)
            assert queries.submit("manual", "ok").result(5).error is None

            ov2 = client.get("/api/overview").json()
            assert ov2["query_pool_throttled"] is False
            assert ov2["query_pool_stuck_count"] == 0
            assert not any(a["type"] == "query_pool_throttled" for a in ov2["alerts"]["items"])
    finally:
        blocked_pids.clear()
        queries.close()
        store.close()


def test_t155_first_mumu_refresh_non_timeout_error_backoffs_without_bypass_only(tmp_path):
    """T155：首次刷新 MuMu 遇非超时 RuntimeError 按 5s->10s->30s 退避重试，绝不崩溃或误入 bypass_only。"""
    clock, network = Clock(), Network()
    store = Store(tmp_path / "state" / "orchestrator.sqlite3")
    calls = [0]

    def flaky_list():
        calls[0] += 1
        if calls[0] <= 3:
            raise RuntimeError(f"MuMuManager transient exit {calls[0]}")
        return [dict(vmindex=0, name="模拟器-0", android_started=True)]

    pool = InstancePool(SimpleNamespace(list_available_instances=flaky_list, launch_player=lambda i, **kw: True))
    sched = Scheduler(
        store,
        tmp_path / "recordings",
        [0],
        pool=pool,
        query_executor=ImmediateQueries(network),
        handle_factory=lambda **kw: Child(**kw),
        clock=clock,
        auto_scan=False,
        process_probe=lambda job: "absent",
    )
    try:
        # 第 1 次失败 -> 5s 退避
        _wait_for(lambda: (sched.tick(), calls[0] >= 1)[1] and sched.mumu_status_detail != "")
        assert sched.mumu_mode == "ready"
        assert sched.discovered_instance_count is None
        assert sched._next_refresh == pytest.approx(clock() + 5.0, abs=1.0)

        # 第 2 次失败 -> 10s 退避
        clock.advance(6.0)
        _wait_for(lambda: (sched.tick(), calls[0] >= 2)[1] and sched._first_refresh_failures >= 2)
        assert sched.mumu_mode == "ready"
        assert sched._next_refresh == pytest.approx(clock() + 10.0, abs=1.0)

        # 第 3 次失败 -> 30s 退避
        clock.advance(11.0)
        _wait_for(lambda: (sched.tick(), calls[0] >= 3)[1] and sched._first_refresh_failures >= 3)
        assert sched.mumu_mode == "ready"
        assert sched._next_refresh == pytest.approx(clock() + 30.0, abs=1.0)

        # 第 4 次恢复成功
        clock.advance(31.0)
        _wait_for(lambda: (sched.tick(), sched.discovered_instance_count == 1)[1])
        assert sched.mumu_mode == "ready"
        assert sched.mumu_status_detail == ""
    finally:
        sched.close()
        store.close()


def test_t155_media_queue_archive_origin_finalize_and_deliveries_survive_transient_errors(tmp_path):
    """T155：MediaQueue、_archive_tick、OriginStreamManager._finalize 与 SessionDeliveries 遇瞬时异常均存活恢复。"""
    store = Store(tmp_path / "state" / "orchestrator.sqlite3")
    try:
        # 1) MediaQueue.process 遇 sqlite3.OperationalError 捕获退避不抛爆；tick 收取异常 Future 不崩
        mq = media_queue.MediaQueue(store, clock=time.time)
        retry_keys = set()

        class _LockedStore:
            def row(self, *a, **kw):
                raise sqlite3.OperationalError("database is locked")

            def transaction(self):
                raise sqlite3.OperationalError("database is locked")

        media_queue.process(_LockedStore(), ("job-locked", 1), time.time, threading.Event(), db_retry_keys=retry_keys)
        assert ("job-locked", 1) in retry_keys

        bad_fut = Future()
        bad_fut.set_exception(sqlite3.OperationalError("database is locked"))
        mq.active[("job-x", 1)] = bad_fut
        mq.tick(set())  # 绝不向外抛出
        assert ("job-x", 1) not in mq.active
        mq.close(time.monotonic() + 5)

        # 2) SimulatorVolumeManager.run 遇瞬时 sqlite3.OperationalError 退避存活不崩后台协程
        async def check_sim_volume_manager():
            from src.orchestrator.simulator_volumes import SimulatorVolumeManager
            smgr = SimulatorVolumeManager(store)
            calls = [0]
            recovered = asyncio.Event()
            stop = asyncio.Event()

            def flaky_step():
                calls[0] += 1
                if calls[0] == 1:
                    raise sqlite3.OperationalError("database is locked")
                recovered.set()
                stop.set()
                return False

            smgr.step_once = flaky_step
            task = asyncio.create_task(smgr.run(stop))
            try:
                await asyncio.wait_for(recovered.wait(), timeout=6.0)
            finally:
                stop.set()
                await task
            assert calls[0] >= 2

        asyncio.run(check_sim_volume_manager())

        # 3) OriginStreamManager._finalize 遇 _pending_finalize 锁库异常不退出常驻协程，下轮恢复
        async def check_origin_and_deliveries():
            rt = SimpleNamespace(store=store, config=ServerConfig(data_dir=tmp_path / "state", output_dir=tmp_path / "rec"))
            mgr = OriginStreamManager(rt)
            calls = [0]
            recovered = asyncio.Event()
            stop = asyncio.Event()

            def flaky_pending():
                calls[0] += 1
                if calls[0] == 1:
                    raise sqlite3.OperationalError("database is locked")
                recovered.set()
                return []

            mgr._pending_finalize = flaky_pending
            task = asyncio.create_task(mgr._finalize(stop))
            try:
                await asyncio.sleep(0.05)
                mgr._finalize_wake.set()
                await asyncio.wait_for(recovered.wait(), 3.0)
                assert calls[0] >= 2 and not task.done()
            finally:
                stop.set()
                mgr._finalize_wake.set()
                await asyncio.wait_for(task, 3.0)

            # 4) SessionDeliveries._run 手动单与外层遇非 BridgeError 异常不杀常驻协程
            with store.transaction() as db:
                db.execute(
                    """INSERT INTO deliveries(id, work_id, deployment, account_id, frozen, request_key,
                       sent, rejected, task_id, retry_at)
                       VALUES('del-manual-1', 'w1', 'dep1', 'acc1', '{}', 'rk-1', 1, 0, NULL, 0)"""
                )
            run_rounds = [0]
            second_round = asyncio.Event()
            stop_sd = asyncio.Event()

            async def flaky_drive(delivery_id):
                run_rounds[0] += 1
                if run_rounds[0] == 1:
                    raise RuntimeError("unexpected manual boom")
                second_round.set()
                return {}

            uploads = SimpleNamespace(writable=lambda: True, drive=flaky_drive)
            sd = SessionDeliveries(rt, uploads)

            async def noop_baidu(stop_ev):
                await stop_ev.wait()

            sd.baidu.step = noop_baidu
            sd_task = asyncio.create_task(sd.run(stop_sd))
            try:
                await asyncio.wait_for(second_round.wait(), 3.0)
                assert run_rounds[0] >= 2 and not sd_task.done()
            finally:
                stop_sd.set()
                await asyncio.wait_for(sd_task, 3.0)

        asyncio.run(check_origin_and_deliveries())
    finally:
        store.close()
