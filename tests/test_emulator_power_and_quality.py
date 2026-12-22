"""第二批（T98 闲时自动关机 / T102 720P-1080P 清晰度配置）后端配置、调度与接口回归。"""
from contextlib import closing
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from src.worker.naming_lock import LockAcquisitionError, WorkerInstanceLock


def test_emulator_config_defaults_window_validation_and_partial_updates(tmp_path):
    from src.orchestrator.emulator_config import (
        CAPTURE_BITRATE_PRESETS,
        CAPTURE_FPS_PRESETS,
        CAPTURE_RESOLUTION_PRESETS,
        in_idle_shutdown_window,
        load_emulator_config,
        normalize_capture_bitrate,
        prune_target_capture_settings,
        resolve_capture_settings,
        set_target_capture_settings,
        update_default_capture_settings,
        update_idle_shutdown,
    )

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    cfg = load_emulator_config(data_dir)
    assert cfg.idle_shutdown_enabled is True
    assert cfg.idle_shutdown_start_hour == 3
    assert cfg.idle_shutdown_end_hour == 7
    assert cfg.idle_shutdown_idle_minutes == 30
    assert cfg.default_capture_resolution == "720p"
    assert cfg.default_capture_bitrate == "2M"
    assert cfg.default_capture_fps == 30
    assert cfg.target_capture_resolution == {}
    assert cfg.target_capture_bitrate == {}
    assert cfg.target_capture_fps == {}
    assert CAPTURE_RESOLUTION_PRESETS == {"720p": 1280, "1080p": 1920}
    assert CAPTURE_BITRATE_PRESETS == ("2M", "3M", "4M", "6M", "8M")
    assert CAPTURE_FPS_PRESETS == (30, 60)

    # 码率规范化：支持预设与自定义小数兆／K（范围 500K～20M）
    assert normalize_capture_bitrate("2m") == "2M"
    assert normalize_capture_bitrate("2.5M") == "2500K"
    assert normalize_capture_bitrate("1.5m") == "1500K"
    assert normalize_capture_bitrate("3000k") == "3M"
    assert normalize_capture_bitrate("500K") == "500K"
    assert normalize_capture_bitrate("20M") == "20M"

    # 普通区间、跨午夜区间与全天区间
    assert in_idle_shutdown_window(3, 3, 7) is True
    assert in_idle_shutdown_window(6, 3, 7) is True
    assert in_idle_shutdown_window(7, 3, 7) is False
    assert in_idle_shutdown_window(2, 3, 7) is False
    assert in_idle_shutdown_window(23, 23, 6) is True
    assert in_idle_shutdown_window(5, 23, 6) is True
    assert in_idle_shutdown_window(6, 23, 6) is False
    assert in_idle_shutdown_window(14, 23, 6) is False
    assert in_idle_shutdown_window(14, 4, 4) is True

    # 分段更新互不覆盖且缓存自动失效重读；分辨率/码率/帧率三项独立覆盖
    update_idle_shutdown(data_dir, enabled=False, start_hour=2, end_hour=6, idle_minutes=45)
    update_default_capture_settings(data_dir, resolution="1080p", bitrate="2.5M", max_fps=60)
    set_target_capture_settings(data_dir, "t1", resolution="720p", bitrate="3M")
    set_target_capture_settings(data_dir, "t2", bitrate="1500K", max_fps=24)

    reloaded = load_emulator_config(data_dir)
    assert reloaded.idle_shutdown_enabled is False
    assert (reloaded.idle_shutdown_start_hour, reloaded.idle_shutdown_end_hour, reloaded.idle_shutdown_idle_minutes) == (2, 6, 45)
    assert reloaded.default_capture_resolution == "1080p"
    assert reloaded.default_capture_bitrate == "2500K"
    assert reloaded.default_capture_fps == 60
    assert resolve_capture_settings(reloaded, "t1") == ("720p", 1280, "3M", 60)
    assert resolve_capture_settings(reloaded, "t2") == ("1080p", 1920, "1500K", 24)
    assert resolve_capture_settings(reloaded, "t3") == ("1080p", 1920, "2500K", 60)

    # 显式传 None 按项还原跟随全局；删主播清理全部三项覆盖
    set_target_capture_settings(data_dir, "t1", resolution=None)
    assert resolve_capture_settings(load_emulator_config(data_dir), "t1") == ("1080p", 1920, "3M", 60)
    set_target_capture_settings(data_dir, "t1", bitrate=None)
    prune_target_capture_settings(data_dir, "t2")
    cleaned = load_emulator_config(data_dir)
    assert cleaned.target_capture_resolution == {}
    assert cleaned.target_capture_bitrate == {}
    assert cleaned.target_capture_fps == {}
    assert cleaned.idle_shutdown_idle_minutes == 45

    # 已有旧版 emulator_config.json（仅含闲时关机与旧 default_capture_quality）：读盘保留闲时策略并启用新默认 720p/2M/30
    legacy_dir = tmp_path / "legacy_data"
    legacy_dir.mkdir()
    (legacy_dir / "emulator_config.json").write_text(
        json.dumps({
            "idle_shutdown_enabled": True,
            "idle_shutdown_start_hour": 1,
            "idle_shutdown_end_hour": 5,
            "idle_shutdown_idle_minutes": 20,
            "default_capture_quality": "1080p",
            "target_capture_quality": {"old": "720p"},
        }),
        encoding="utf-8",
    )
    legacy_cfg = load_emulator_config(legacy_dir)
    assert (legacy_cfg.idle_shutdown_start_hour, legacy_cfg.idle_shutdown_end_hour, legacy_cfg.idle_shutdown_idle_minutes) == (1, 5, 20)
    assert (legacy_cfg.default_capture_resolution, legacy_cfg.default_capture_bitrate, legacy_cfg.default_capture_fps) == ("720p", "2M", 30)

    # 非法参数校验
    with pytest.raises(ValueError):
        update_idle_shutdown(data_dir, enabled=True, start_hour=24, end_hour=7, idle_minutes=30)
    with pytest.raises(ValueError):
        update_idle_shutdown(data_dir, enabled=True, start_hour=3, end_hour=7, idle_minutes=4)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="4k", bitrate="2M", max_fps=30)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="720p", bitrate="499K", max_fps=30)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="720p", bitrate="21M", max_fps=30)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="720p", bitrate="2.1234M", max_fps=30)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="720p", bitrate="2M", max_fps=14)
    with pytest.raises(ValueError):
        update_default_capture_settings(data_dir, resolution="720p", bitrate="2M", max_fps=61)
    with pytest.raises(ValueError):
        set_target_capture_settings(data_dir, "t1", resolution="480p")
    with pytest.raises(ValueError):
        set_target_capture_settings(data_dir, "t1", bitrate="fast")
    with pytest.raises(ValueError):
        set_target_capture_settings(data_dir, "t1", max_fps=10)

    # 缓存容量有界（超过上限不无限增长）
    from src.orchestrator import emulator_config as ec_mod
    for i in range(ec_mod._CONFIG_CACHE_MAX + 10):
        d = tmp_path / f"dir_{i}"
        d.mkdir()
        load_emulator_config(d)
    assert len(ec_mod._CONFIG_CACHE) <= ec_mod._CONFIG_CACHE_MAX


def test_instance_pool_shutdown_holds_real_os_lock_and_skips_when_busy(tmp_path, monkeypatch):
    from src.orchestrator.instance_pool import InstancePool

    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    observed = {"locked_during_shutdown": False, "called": 0}

    class FakeMuMu:
        def shutdown_player(self, vmindex, *, stop_event=None):
            observed["called"] += 1
            probe = WorkerInstanceLock(vmindex=vmindex)
            try:
                probe.acquire(silent=True)
            except LockAcquisitionError:
                observed["locked_during_shutdown"] = True
            else:
                probe.release()
            return True

    pool = InstancePool(mumu_client=FakeMuMu())

    # 1. 外部已持有共享实例锁时，绝不发送关机命令。
    external = WorkerInstanceLock(vmindex=2)
    external.acquire(silent=True)
    try:
        assert pool.shutdown_instance(2) == (False, "lock_busy")
        assert observed["called"] == 0
    finally:
        external.release()

    # 2. 空闲无锁时，关机全过程必须持锁并在退出后释放锁。
    assert pool.shutdown_instance(2) == (True, "ok")
    assert observed["called"] == 1
    assert observed["locked_during_shutdown"] is True
    after = WorkerInstanceLock(vmindex=2)
    assert after.acquire(silent=True) is True
    after.release()


def _pump(sched, predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        sched.tick()
        if predicate():
            return
        time.sleep(0.01)
    sched.tick()
    assert predicate()


def test_scheduler_idle_shutdown_respects_window_duration_reboots_and_preserves_reason(tmp_path, monkeypatch):
    from console_helpers import ImmediateQueries
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.instance_pool import InstancePool
    from src.orchestrator.models import InstanceSlot, InstanceStatus
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.storage import Store

    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    now = [10_000.0]
    local_hour = [4]
    online = {1: True, 2: True}
    shutdown_calls = []
    boot_calls = []

    class FakeMuMu:
        def list_available_instances(self):
            return [
                {"vmindex": 1, "name": "VM1", "android_started": online[1], "raw_info": {}},
                {"vmindex": 2, "name": "VM2", "android_started": online[2], "raw_info": {}},
            ]

        def shutdown_player(self, vmindex, *, stop_event=None):
            shutdown_calls.append(vmindex)
            online[vmindex] = False
            return True

        def apply_recording_preset(self, vmindex, **kwargs):
            return True

        def launch_player(self, vmindex, *, stop_event=None):
            boot_calls.append(vmindex)
            online[vmindex] = True
            return True

    def fake_localtime(_ts=None):
        return time.struct_time((2026, 12, 19, local_hour[0], 15, 0, 5, 353, -1))

    class FakeResolver:
        def resolve(self, raw):
            return ResolvedRoom("100", RoomStatus.LIVE, room_id="7000100", anchor_uid="9000100", nickname="主播A")

    launched = []

    class FakeHandle:
        def __init__(self, spec, on_event=None):
            self.spec = spec
            self.on_event = on_event
            self.event_errors = []
            self.proc = SimpleNamespace(pid=43210)
            self.created_at = now[0]
            self.command = ["python", "-m", "src.worker.cli"]
            self.events_complete = True
            self.forced_stop = False
            self.delivery_closed = True
            self._alive = True

        def start(self):
            launched.append(self.spec)

        def is_alive(self):
            return self._alive

        def stop(self, timeout=60.0):
            self._alive = False

        def wait(self, timeout=10.0):
            return 0

        def poll_exit_code(self):
            return 0

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with closing(Store(data_dir / "orchestrator.sqlite3")) as store:
        sched = Scheduler(
            store, tmp_path / "out", instance_indices=[1],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(FakeResolver()),
            handle_factory=FakeHandle,
            clock=lambda: now[0],
            local_time_fn=fake_localtime,
            auto_scan=False,
        )
        try:
            # 等待首次实例探测完成（VM1 启用、VM2 未启用）
            _pump(sched, lambda: sched.discovered_instance_count == 2)
            assert store.row("SELECT status,enabled FROM instances WHERE vmindex=1") == {"status": "idle", "enabled": 1}
            assert store.row("SELECT status,enabled FROM instances WHERE vmindex=2") == {"status": "idle", "enabled": 0}

            # 1. 凌晨窗口内但仅空闲 25 分钟：未满 30 分钟不关机
            now[0] += 25 * 60
            sched.tick()
            assert shutdown_calls == []

            # 2. 切到白天窗口外（14:15）即便连续空闲超过 2 小时也绝不关机
            local_hour[0] = 14
            now[0] += 7200
            sched.tick()
            assert shutdown_calls == []

            # 3. 切回凌晨 04:15（推进时间越过节流间隔，此时已连续空闲远超 30 分钟）：仅关闭已启用的 VM1，绝不触碰未启用的 VM2
            local_hour[0] = 4
            now[0] += 10
            sched.tick()
            _pump(
                sched,
                lambda: store.row("SELECT status,reason FROM instances WHERE vmindex=1")
                == {"status": "offline", "reason": "idle_shutdown"},
            )
            assert shutdown_calls == [1]
            row1 = store.row("SELECT status,reason,boot_attempts FROM instances WHERE vmindex=1")
            assert row1 == {"status": "offline", "reason": "idle_shutdown", "boot_attempts": 0}
            assert store.row("SELECT status FROM instances WHERE vmindex=2")["status"] == "idle"

            # 4. 周期实例刷新看到 VM1 离线时，必须保留 idle_shutdown 原因不被覆盖为 android_not_started
            store.sync_instances([
                InstanceSlot(1, "VM1", InstanceStatus.OFFLINE),
                InstanceSlot(2, "VM2", InstanceStatus.IDLE),
            ], now[0] + 30)
            assert store.row("SELECT status,reason FROM instances WHERE vmindex=1") == {
                "status": "offline", "reason": "idle_shutdown",
            }

            # 5. 新开播任务到来时，idle_shutdown 实例必须可被按需自动开机并正常派发
            tid = store.add_target("https://live.douyin.com/100", auto_record=True, now=now[0] + 40)
            meta = store.begin_observation(tid, now[0] + 40)
            store.apply_observation(meta, FakeResolver().resolve("https://live.douyin.com/100"), 10)
            now[0] += 45
            _pump(sched, lambda: len(boot_calls) == 1 and len(launched) == 1)
            assert boot_calls == [1]
            assert len(launched) == 1 and launched[0].vmindex == 1
        finally:
            sched.close()


def test_scheduler_idle_shutdown_guards_lock_failure_cooldown_isolated_and_inflight_disable(tmp_path, monkeypatch):
    import uuid
    from fastapi.testclient import TestClient
    from console_helpers import ImmediateQueries, TestRuntime
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.instance_pool import InstancePool
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.server import ServerConfig, create_app
    from src.orchestrator.storage import Store

    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    now = [20_000.0]
    shutdown_mode = ["fail"]
    entered = threading.Event()
    release = threading.Event()
    calls = []

    class FakeMuMu:
        def list_available_instances(self):
            return [
                {"vmindex": 1, "name": "VM1", "android_started": True, "raw_info": {}},
                {"vmindex": 2, "name": "VM2", "android_started": True, "raw_info": {}},
            ]

        def shutdown_player(self, vmindex, *, stop_event=None):
            calls.append(vmindex)
            if shutdown_mode[0] == "block":
                entered.set()
                if stop_event is not None:
                    while not release.is_set() and not stop_event.is_set():
                        stop_event.wait(0.02)
                    if stop_event.is_set() and not release.is_set():
                        return False
                else:
                    release.wait(5)
                return True
            return False

    def at_4am(_ts=None):
        return time.struct_time((2026, 12, 19, 4, 0, 0, 5, 353, -1))

    class DummyResolver:
        def resolve(self, raw):
            return ResolvedRoom("200", RoomStatus.LIVE, room_id="7000200", anchor_uid="9000200", nickname="主播B")

    # 1. 隔离测试模式（经公开 daily_console 参数构造）绝不触发闲时关机
    iso_dir = tmp_path / "iso_data"
    iso_dir.mkdir()
    monkeypatch.setattr(
        "src.orchestrator.instance_priority.DailyObserver",
        lambda daily, vmindex, lock_dir=None: SimpleNamespace(
            vmindex=vmindex, poll=lambda force=False: "", client=SimpleNamespace(close=lambda: None)
        ),
    )
    with closing(Store(iso_dir / "orchestrator.sqlite3")) as iso_store:
        iso_sched = Scheduler(
            iso_store, tmp_path / "iso_out", instance_indices=[1],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(DummyResolver()),
            clock=lambda: now[0],
            local_time_fn=at_4am,
            auto_scan=False,
            daily_console="http://127.0.0.1:8000",
        )
        try:
            _pump(iso_sched, lambda: iso_sched.discovered_instance_count == 2)
            now[0] += 3600
            iso_sched.tick()
            assert calls == []
        finally:
            iso_sched.close()

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with closing(Store(data_dir / "orchestrator.sqlite3")) as store:
        sched = Scheduler(
            store, tmp_path / "out", instance_indices=[1],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(DummyResolver()),
            clock=lambda: now[0],
            local_time_fn=at_4am,
            auto_scan=False,
        )
        try:
            _pump(sched, lambda: sched.discovered_instance_count == 2)

            # 2. 存在挂在「已停用绑定实例 #2」上的非就绪 pending 任务时，不阻断空闲的 VM1 走闲时关机流程
            tid = store.add_target("https://live.douyin.com/200", auto_record=True, now=now[0])
            with store.transaction() as db:
                db.execute("UPDATE targets SET bound_vmindex=2 WHERE id=?", (tid,))
            meta = store.begin_observation(tid, now[0])
            store.apply_observation(meta, DummyResolver().resolve("https://live.douyin.com/200"), 10)
            now[0] += 3600

            # 3. 外部持真实实例锁时，不调用 shutdown_player 并施加冷却不刷屏
            ext = WorkerInstanceLock(vmindex=1)
            ext.acquire(silent=True)
            try:
                sched.tick()
                _pump(sched, lambda: not sched.is_shutting_down(1))
                assert calls == []
                assert store.row("SELECT status FROM instances WHERE vmindex=1")["status"] == "idle"
            finally:
                ext.release()

            # 冷却 30 分钟内不重复尝试
            now[0] += 600
            sched.tick()
            assert calls == []

            # 4. 冷却后关机命令失败：保持 idle 并再冷却 30 分钟，不报故障
            now[0] += 1300
            sched.tick()
            _pump(sched, lambda: len(calls) == 1 and not sched.is_shutting_down(1))
            assert store.row("SELECT status,reason FROM instances WHERE vmindex=1") == {"status": "idle", "reason": None}

            # 5. 在途关机期间，HTTP PATCH /api/instances/1 同步返回 409 instance_shutting_down
            shutdown_mode[0] = "block"
            now[0] += 1900
            sched.tick()
            assert entered.wait(3)
            assert sched.is_shutting_down(1) is True

            runtime = TestRuntime(store)
            runtime.scheduler = sched
            app = create_app(ServerConfig(data_dir, tmp_path / "out", [1], static_root=tmp_path / "web"), runtime)
            with TestClient(app) as client:
                resp = client.patch(
                    "/api/instances/1",
                    json={"enabled": False},
                    headers={"Idempotency-Key": str(uuid.uuid4())},
                )
                assert resp.status_code == 409, resp.text
                assert resp.json()["code"] == "instance_shutting_down"

            release.set()
            _pump(
                sched,
                lambda: store.row("SELECT status,reason FROM instances WHERE vmindex=1")
                == {"status": "offline", "reason": "idle_shutdown"},
            )
        finally:
            release.set()
            sched.close()

    # 6. 服务平滑退出 Scheduler.close() 时取消并等待在途闲时关机完成、释放真实 OS 锁
    close_dir = tmp_path / "close_data"
    close_dir.mkdir()
    entered.clear()
    release.clear()
    shutdown_mode[0] = "block"
    with closing(Store(close_dir / "orchestrator.sqlite3")) as close_store:
        close_sched = Scheduler(
            close_store, tmp_path / "close_out", instance_indices=[1],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(DummyResolver()),
            clock=lambda: now[0],
            local_time_fn=at_4am,
            auto_scan=False,
        )
        _pump(close_sched, lambda: close_sched.discovered_instance_count == 2)
        now[0] += 3600
        close_sched.tick()
        assert entered.wait(3)
        # 在途关机正持有真实 OS 锁
        probe = WorkerInstanceLock(vmindex=1)
        with pytest.raises(LockAcquisitionError):
            probe.acquire(silent=True)
        # 调用 close() 后必须通知停止、等待关机结束并释放 OS 锁
        close_sched.close(timeout_sec=5.0)
        assert probe.acquire(silent=True) is True
        probe.release()


def test_capture_quality_propagates_from_scheduler_to_worker_cli_and_scrcpy(tmp_path, monkeypatch):
    from console_helpers import ImmediateQueries
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.emulator_config import (
        load_emulator_config,
        set_target_capture_settings,
        update_default_capture_settings,
    )
    from src.orchestrator.instance_pool import InstancePool
    from src.orchestrator.models import WorkerLaunchSpec
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.storage import Store
    from src.orchestrator.worker_process import WorkerProcessHandle
    from src.worker.continuous_pipeline import ContinuousPipeline
    from src.worker.continuous_session import ContinuousSession
    from src.worker.state_machine import WorkerState

    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    now = [30_000.0]

    class FakeMuMu:
        def list_available_instances(self):
            return [
                {"vmindex": 1, "name": "VM1", "android_started": True, "raw_info": {}},
                {"vmindex": 2, "name": "VM2", "android_started": True, "raw_info": {}},
            ]

    class FakeResolver:
        def resolve(self, raw):
            rid = "7000001" if raw.endswith("101") else "7000002"
            uid = "9000001" if raw.endswith("101") else "9000002"
            return ResolvedRoom(raw[-3:], RoomStatus.LIVE, room_id=rid, anchor_uid=uid, nickname="主播")

    launched: list[WorkerLaunchSpec] = []
    stops: list[str] = []

    class FakeHandle:
        def __init__(self, spec, on_event=None):
            self.spec = spec
            self.on_event = on_event
            self.event_errors = []
            self.proc = SimpleNamespace(pid=54321)
            self.created_at = now[0]
            self.command = ["python", "-m", "src.worker.cli"]
            self.events_complete = True
            self.forced_stop = False
            self.delivery_closed = True
            self._alive = True

        def start(self):
            launched.append(self.spec)

        def is_alive(self):
            return self._alive

        def stop(self, timeout=60.0):
            stops.append(self.spec.job_id)
            self._alive = False

        def wait(self, timeout=10.0):
            return 0

        def poll_exit_code(self):
            return 0

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    with closing(Store(data_dir / "orchestrator.sqlite3")) as store:
        t1 = store.add_target("https://live.douyin.com/101", auto_record=True, now=now[0])
        t2 = store.add_target("https://live.douyin.com/102", auto_record=True, now=now[0])
        # t2 覆盖为 1080p / 2.5M(->2500K) / 24fps，t1 跟随全局默认 720p / 2M / 30fps
        set_target_capture_settings(data_dir, t2, resolution="1080p", bitrate="2.5M", max_fps=24)

        meta1 = store.begin_observation(t1, now[0])
        store.apply_observation(meta1, FakeResolver().resolve("https://live.douyin.com/101"), 10)
        meta2 = store.begin_observation(t2, now[0])
        store.apply_observation(meta2, FakeResolver().resolve("https://live.douyin.com/102"), 10)

        sched = Scheduler(
            store, tmp_path / "out", instance_indices=[1, 2],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(FakeResolver()),
            handle_factory=FakeHandle,
            clock=lambda: now[0],
            auto_scan=False,
        )
        try:
            _pump(sched, lambda: len(launched) == 2)
            by_room = {spec.target: spec for spec in launched}
            assert (by_room["7000001"].capture_max_size, by_room["7000001"].capture_bit_rate, by_room["7000001"].capture_max_fps) == (1280, "2M", 30)
            assert (by_room["7000002"].capture_max_size, by_room["7000002"].capture_bit_rate, by_room["7000002"].capture_max_fps) == (1920, "2500K", 24)

            # 运行期间修改全局默认录屏参数，绝不中断正在录制的任务
            update_default_capture_settings(data_dir, resolution="1080p", bitrate="6M", max_fps=60)
            now[0] += 5
            sched.tick()
            assert stops == []
            assert len(store.rows("SELECT id FROM jobs WHERE status='starting'")) == 2

            # 删除主播 t2 会自动清理 emulator_config.json 中的全部三项陈旧覆盖
            cmd_id = store.enqueue_command("remove", t2, now[0], payload={})
            sched.tick()
            assert store.row("SELECT status FROM commands WHERE id=?", (cmd_id,))["status"] == "succeeded"
            after_del = load_emulator_config(data_dir)
            assert t2 not in after_del.target_capture_resolution
            assert t2 not in after_del.target_capture_bitrate
            assert t2 not in after_del.target_capture_fps
        finally:
            sched.close()

    # WorkerProcessHandle.start() 正确拼接 --max-size 与 --bit-rate 参数
    captured_popen_cmd = []

    class DummyPopen:
        def __init__(self, cmd, **kwargs):
            captured_popen_cmd.extend(cmd)
            self.pid = 99999
            self.returncode = 0
            self.stdout = iter(())
            self.stderr = iter(())
            self.stdin = None

        def poll(self):
            return 0

        def wait(self, timeout=None):
            return 0

    monkeypatch.setattr("src.orchestrator.worker_process.subprocess.Popen", DummyPopen)
    spec = WorkerLaunchSpec(
        vmindex=1, target="7000002", output_dir=tmp_path / "wout",
        capture_max_size=1920, capture_bit_rate="2500K", capture_max_fps=24,
    )
    handle = WorkerProcessHandle(spec)
    handle.start()
    assert handle.wait(timeout=2) == 0
    assert "--max-size" in captured_popen_cmd and captured_popen_cmd[captured_popen_cmd.index("--max-size") + 1] == "1920"
    assert "--bit-rate" in captured_popen_cmd and captured_popen_cmd[captured_popen_cmd.index("--bit-rate") + 1] == "2500K"
    assert "--max-fps" in captured_popen_cmd and captured_popen_cmd[captured_popen_cmd.index("--max-fps") + 1] == "24"

    # ContinuousSession._start_prepared_epoch 将 WorkerConfig 清晰度参数透传到真实 ContinuousPipeline -> scrcpy 命令行
    factory_kwargs = {}

    class DummyBridge:
        def __init__(self, job_id=None):
            self.name = r"\\.\pipe\test_capture_quality"
            self.cancel = threading.Event()
            self.done = threading.Event()
            self.done.set()
            self.error = None
            self.bytes_forwarded = 0
        def start(self, sink, tap=None):
            pass
        def join(self, timeout=5):
            return True
        def close(self, timeout=5):
            return True

    class DummyMonitor:
        def __init__(self, *args, **kwargs):
            self.first_video_at = None
        def start(self):
            pass
        def feed(self, data):
            pass
        def stop(self):
            pass
        def close(self):
            pass

    class DummyMuxPopen:
        def __init__(self, *args, **kwargs):
            self.pid = 88888
            self.returncode = 0
            self.stdin = SimpleNamespace(close=lambda: None)
            self.stdout = SimpleNamespace(readline=lambda: b"", close=lambda: None)
        def poll(self):
            return 0
        def wait(self, timeout=None):
            return 0

    monkeypatch.setattr("src.worker.continuous_pipeline.NamedPipeBridge", DummyBridge)
    monkeypatch.setattr("src.worker.continuous_pipeline.StreamMonitor", DummyMonitor)
    monkeypatch.setattr("src.worker.continuous_pipeline.subprocess.Popen", DummyMuxPopen)

    def pipeline_factory(*args, **kwargs):
        factory_kwargs.update(kwargs)
        def stop_after_cmd(_pipe, _dir):
            raise InterruptedError("spy_stop_after_build")
        return ContinuousPipeline(*args, producer_factory=stop_after_cmd, **kwargs)

    fake_ctrl = SimpleNamespace(
        config=SimpleNamespace(
            segment_duration_sec=1800,
            total_duration_sec=0,
            capture_max_size=1920,
            capture_bit_rate="2500K",
            capture_max_fps=30,
            job_id=None,
            session_key=None,
            expected_anchor_uid="9000002",
            allow_unconfirmed_identity=False,
            stall_timeout_sec=10.0,
        ),
        task_output_dir=tmp_path / "task",
        stop_requested=False,
        target_room_id="7000002",
        target_uid="9000002",
        current_generation_id=0,
        action_dispatcher=SimpleNamespace(advance_generation=lambda: 1),
        _navigator=SimpleNamespace(begin_capture=lambda gen: None),
        _pipeline=None,
        _watchdog=None,
        _pipeline_wait_tick=lambda: True,
        wait_status=lambda _msg: None,
        state_machine=SimpleNamespace(state=WorkerState.STOPPED, transition_to=lambda _s: None),
        emitter=SimpleNamespace(emit=lambda *_a, **_k: None),
        _stop_watchdog=lambda: None,
        _fatal_error=False,
        _failure_reason="",
        _had_segment_errors=False,
        current_file_path=None,
    )
    fake_ctrl.task_output_dir.mkdir(parents=True)
    session = ContinuousSession(
        fake_ctrl, "127.0.0.1:16384",
        tmp_path / "scrcpy.exe", tmp_path / "adb.exe",
        SimpleNamespace(ffmpeg=tmp_path / "ffmpeg.exe"),
        pipeline_factory=pipeline_factory,
    )
    try:
        with pytest.raises(InterruptedError, match="spy_stop_after_build"):
            session._start_prepared_epoch()
        assert factory_kwargs["max_size"] == 1920
        assert factory_kwargs["bit_rate"] == "2500K"
        assert factory_kwargs["max_fps"] == 30
        assert "--max-size=1920" in session.pipe.command
        assert "--video-bit-rate=2500K" in session.pipe.command
        assert "--max-fps=30" in session.pipe.command
    finally:
        session.pipe = None
        session.close()


def test_http_api_idle_shutdown_and_capture_quality_permissions_and_targets(tmp_path):
    import uuid
    from fastapi.testclient import TestClient
    from console_helpers import TestRuntime
    from src.orchestrator.emulator_config import load_emulator_config
    from src.orchestrator.server import ServerConfig, create_app
    from src.orchestrator.storage import Store

    local_headers = {
        "Host": "127.0.0.1:8000",
        "Origin": "http://127.0.0.1:8000",
        "Sec-Fetch-Site": "same-origin",
    }
    lan_headers = {
        "Host": "192.168.1.10:8000",
        "Origin": "http://192.168.1.10:8000",
        "Sec-Fetch-Site": "same-origin",
    }

    data_dir = tmp_path / "state"
    out_dir = tmp_path / "out"
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    config = ServerConfig(data_dir, out_dir, [1], static_root=tmp_path / "web")
    app = create_app(config, runtime)

    def apply_cmd(cmd_id: str):
        with store.transaction() as db:
            cmd = store.row("SELECT * FROM commands WHERE id=?", (cmd_id,))
            db.execute("UPDATE commands SET status='running',started_at=10 WHERE id=?", (cmd_id,))
            store.complete_command(cmd_id, store.apply_control(cmd, 10), now=10)

    try:
        with TestClient(app, client=("127.0.0.1", 50000)) as local_client, \
             TestClient(app, client=("192.168.1.25", 50000)) as lan_client:
            # 1. GET /api/instances/idle-shutdown：本机与局域网均只读可见，local_editable 区分权限
            r_local = local_client.get("/api/instances/idle-shutdown", headers=local_headers)
            assert r_local.status_code == 200, r_local.text
            assert r_local.headers.get("cache-control") == "no-store"
            assert r_local.json() == {
                "enabled": True,
                "start_hour": 3,
                "end_hour": 7,
                "idle_minutes": 30,
                "local_editable": True,
                "isolated_test_disabled": False,
            }

            r_lan = lan_client.get("/api/instances/idle-shutdown", headers=lan_headers)
            assert r_lan.status_code == 200, r_lan.text
            assert r_lan.json()["local_editable"] is False

            # 2. PUT /api/local/instances/idle-shutdown：非本机或伪造请求头一律 403 local_only
            valid_body = {"enabled": True, "start_hour": 23, "end_hour": 6, "idle_minutes": 45}
            r_lan_put = lan_client.put("/api/local/instances/idle-shutdown", json=valid_body, headers=lan_headers)
            assert r_lan_put.status_code == 403 and r_lan_put.json()["code"] == "local_only"
            # 即使参数非法，非本机请求也应先被 403 拒绝而不是暴露参数校验
            r_lan_bad = lan_client.put("/api/local/instances/idle-shutdown", json={"enabled": "bad"}, headers=lan_headers)
            assert r_lan_bad.status_code == 403 and r_lan_bad.json()["code"] == "local_only"

            for spoofed in (
                {"Host": "evil.local:8000", "Origin": "http://127.0.0.1:8000", "Sec-Fetch-Site": "same-origin"},
                {"Host": "127.0.0.1:8000", "Origin": "http://evil.local", "Sec-Fetch-Site": "same-origin"},
                {"Host": "127.0.0.1:8000", "Origin": "http://127.0.0.1:8000", "Sec-Fetch-Site": "cross-site"},
                {**local_headers, "X-Forwarded-For": "127.0.0.1"},
            ):
                r_spoof = local_client.put("/api/local/instances/idle-shutdown", json=valid_body, headers=spoofed)
                assert r_spoof.status_code == 403 and r_spoof.json()["code"] == "local_only"

            # 本机非法参数 422
            for bad_body in (
                {"enabled": True, "start_hour": 24, "end_hour": 7, "idle_minutes": 30},
                {"enabled": True, "start_hour": -1, "end_hour": 7, "idle_minutes": 30},
                {"enabled": True, "start_hour": 3, "end_hour": 7, "idle_minutes": 4},
                {"enabled": True, "start_hour": 3, "end_hour": 7, "idle_minutes": 1441},
                {"enabled": "true", "start_hour": 3, "end_hour": 7, "idle_minutes": 30},
                {**valid_body, "extra": 1},
            ):
                r_bad = local_client.put("/api/local/instances/idle-shutdown", json=bad_body, headers=local_headers)
                assert r_bad.status_code == 422, bad_body

            # 本机合法保存
            r_save = local_client.put("/api/local/instances/idle-shutdown", json=valid_body, headers=local_headers)
            assert r_save.status_code == 200, r_save.text
            assert r_save.json() == {
                **valid_body,
                "local_editable": True,
                "isolated_test_disabled": False,
            }
            assert lan_client.get("/api/instances/idle-shutdown", headers=lan_headers).json()["start_hour"] == 23

            # 3. GET / PUT /api/simulator/capture-quality：本机与局域网均可读写（分辨率/码率/帧率独立可配）
            r_q_get = lan_client.get("/api/simulator/capture-quality", headers=lan_headers)
            assert r_q_get.status_code == 200
            assert r_q_get.json() == {
                "default_resolution": "720p",
                "default_bitrate": "2M",
                "default_max_fps": 30,
                "resolution_presets": {"720p": 1280, "1080p": 1920},
                "bitrate_presets": ["2M", "3M", "4M", "6M", "8M"],
                "fps_presets": [30, 60],
            }
            for bad_q in (
                {"default_resolution": "4k", "default_bitrate": "2M", "default_max_fps": 30},
                {"default_resolution": "720p", "default_bitrate": "100K", "default_max_fps": 30},
                {"default_resolution": "720p", "default_bitrate": "2M", "default_max_fps": 10},
                {"default_resolution": "720p", "default_bitrate": "2M", "default_max_fps": 65},
            ):
                assert lan_client.put("/api/simulator/capture-quality", json=bad_q, headers=lan_headers).status_code == 422

            r_q_put = lan_client.put(
                "/api/simulator/capture-quality",
                json={"default_resolution": "1080p", "default_bitrate": "2.5M", "default_max_fps": 45},
                headers=lan_headers,
            )
            assert r_q_put.status_code == 200, r_q_put.text
            assert r_q_put.json()["default_resolution"] == "1080p"
            assert r_q_put.json()["default_bitrate"] == "2500K"
            assert r_q_put.json()["default_max_fps"] == 45

            # 4. GET / PATCH / DELETE /api/targets 三项独立覆盖与显式 null 按项还原
            tid = store.add_target("https://live.douyin.com/777", auto_record=True, now=1)
            t_item = lan_client.get("/api/targets", headers=lan_headers).json()["items"][0]
            assert t_item["simulator_resolution_override"] is None
            assert t_item["effective_simulator_resolution"] == "1080p"
            assert t_item["simulator_bitrate_override"] is None
            assert t_item["effective_simulator_bitrate"] == "2500K"
            assert t_item["simulator_fps_override"] is None
            assert t_item["effective_simulator_fps"] == 45

            # 非法单主播覆盖 422
            for bad_patch in (
                {"simulator_resolution_override": "480p"},
                {"simulator_bitrate_override": "50M"},
                {"simulator_fps_override": 12},
            ):
                r_patch_bad = lan_client.patch(
                    f"/api/targets/{tid}",
                    json=bad_patch,
                    headers={**lan_headers, "Idempotency-Key": str(uuid.uuid4())},
                )
                assert r_patch_bad.status_code == 422

            # 单主播覆盖为 720p + 1.5M(->1500K) + 30fps（局域网允许）
            r_patch_set = lan_client.patch(
                f"/api/targets/{tid}",
                json={
                    "simulator_resolution_override": "720p",
                    "simulator_bitrate_override": "1.5M",
                    "simulator_fps_override": 30,
                },
                headers={**lan_headers, "Idempotency-Key": str(uuid.uuid4())},
            )
            assert r_patch_set.status_code == 202, r_patch_set.text
            apply_cmd(r_patch_set.json()["command_id"])
            t_after_set = lan_client.get("/api/targets", headers=lan_headers).json()["items"][0]
            assert t_after_set["simulator_resolution_override"] == "720p"
            assert t_after_set["effective_simulator_resolution"] == "720p"
            assert t_after_set["simulator_bitrate_override"] == "1500K"
            assert t_after_set["effective_simulator_bitrate"] == "1500K"
            assert t_after_set["simulator_fps_override"] == 30
            assert t_after_set["effective_simulator_fps"] == 30

            # 仅还原码率跟随全局，分辨率与帧率覆盖保持不变
            r_patch_null = lan_client.patch(
                f"/api/targets/{tid}",
                json={"simulator_bitrate_override": None},
                headers={**lan_headers, "Idempotency-Key": str(uuid.uuid4())},
            )
            assert r_patch_null.status_code == 202, r_patch_null.text
            apply_cmd(r_patch_null.json()["command_id"])
            t_after_null = lan_client.get("/api/targets", headers=lan_headers).json()["items"][0]
            assert t_after_null["simulator_resolution_override"] == "720p"
            assert t_after_null["simulator_bitrate_override"] is None
            assert t_after_null["effective_simulator_bitrate"] == "2500K"
            assert t_after_null["simulator_fps_override"] == 30

            # 删除主播，验证全部三项覆盖被自动清理
            assert load_emulator_config(data_dir).target_capture_resolution.get(tid) == "720p"
            assert load_emulator_config(data_dir).target_capture_fps.get(tid) == 30

            r_del = lan_client.delete(
                f"/api/targets/{tid}",
                headers={**lan_headers, "Idempotency-Key": str(uuid.uuid4())},
            )
            assert r_del.status_code == 202
            apply_cmd(r_del.json()["command_id"])
            after_del_cfg = load_emulator_config(data_dir)
            assert tid not in after_del_cfg.target_capture_resolution
            assert tid not in after_del_cfg.target_capture_bitrate
            assert tid not in after_del_cfg.target_capture_fps

            # 5. 隔离测试模式下 isolated_test_disabled 应为 True
            config.isolated_test = True
            r_iso = local_client.get("/api/instances/idle-shutdown", headers=local_headers)
            assert r_iso.status_code == 200 and r_iso.json()["isolated_test_disabled"] is True
    finally:
        store.close()
