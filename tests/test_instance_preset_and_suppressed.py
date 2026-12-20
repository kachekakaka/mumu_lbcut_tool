"""线 1（T105/T106 实例静默录播预设与 T108 下播后本场抑制提示）调度与接口回归测试。"""
from contextlib import closing
import threading
import time
from types import SimpleNamespace
import uuid

from fastapi.testclient import TestClient
import pytest

from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.instance_pool import InstancePool
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store
from console_helpers import ImmediateQueries, TestRuntime, observe_room


def _pump(sched: Scheduler, predicate, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        sched.tick()
        if predicate():
            return
        time.sleep(0.01)
    sched.tick()
    assert predicate()


def test_instance_pool_boot_runs_non_forced_preset_and_proceeds_on_preset_error():
    events = []

    class FakeMuMu:
        def __init__(self, *, preset_result=True, preset_exc=None):
            self.preset_result = preset_result
            self.preset_exc = preset_exc

        def apply_recording_preset(self, vmindex, **kwargs):
            events.append(("preset", vmindex, kwargs))
            if self.preset_exc is not None:
                raise self.preset_exc
            return self.preset_result

        def launch_player(self, vmindex, *, stop_event=None):
            events.append(("launch", vmindex))
            return True

    # 1. 正常开机前先静默保底预设（非强制窗口、离线态），再开机。
    pool_ok = InstancePool(mumu_client=FakeMuMu(preset_result=True))
    assert pool_ok.boot_instance(2, enabled_vmindices=[1, 2]) is True
    assert events[0][0] == "preset" and events[0][1] == 2
    assert events[0][2]["force_window_layout"] is False
    assert events[0][2]["is_running"] is False
    assert events[0][2]["enabled_vmindices"] == [1, 2]
    assert events[1] == ("launch", 2)

    # 2. 预设写入返回 False 或抛异常时只记告警，绝不挡住正常开机。
    events.clear()
    pool_fail = InstancePool(mumu_client=FakeMuMu(preset_result=False))
    assert pool_fail.boot_instance(2) is True
    assert [e[0] for e in events] == ["preset", "launch"]

    events.clear()
    pool_err = InstancePool(mumu_client=FakeMuMu(preset_exc=RuntimeError("setting timeout")))
    assert pool_err.boot_instance(2) is True
    assert [e[0] for e in events] == ["preset", "launch"]


def test_scheduler_preset_triggers_only_for_enabled_enable_and_boot_without_touching_disabled(tmp_path):
    now = [10_000.0]
    online = {1: False, 2: False, 3: False}
    preset_calls = []
    boot_calls = []
    launched = []

    class FakeMuMu:
        def list_available_instances(self):
            return [
                {"vmindex": 1, "name": "VM1", "android_started": online[1], "raw_info": {}},
                {"vmindex": 2, "name": "VM2", "android_started": online[2], "raw_info": {}},
                {"vmindex": 3, "name": "VM3-disabled", "android_started": online[3], "raw_info": {}},
            ]

        def apply_recording_preset(self, vmindex, **kwargs):
            preset_calls.append((vmindex, dict(kwargs)))
            # 模拟开机前预设偶发失败，验证绝不挡住开机录播。
            if not kwargs.get("force_window_layout"):
                return False
            return True

        def launch_player(self, vmindex, *, stop_event=None):
            boot_calls.append(vmindex)
            online[vmindex] = True
            return True

    class FakeResolver:
        def resolve(self, raw):
            return ResolvedRoom("100", RoomStatus.LIVE, room_id="7000100", anchor_uid="9000100", nickname="主播A")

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
            store,
            tmp_path / "out",
            instance_indices=[1],
            pool=InstancePool(mumu_client=FakeMuMu()),
            query_executor=ImmediateQueries(FakeResolver()),
            handle_factory=FakeHandle,
            clock=lambda: now[0],
            auto_scan=False,
        )
        try:
            _pump(sched, lambda: sched.discovered_instance_count == 3)
            # 初始发现期间，不应自动修改任何实例（尤其未启用的 2、3）。
            assert preset_calls == []

            # 1. 控制台勾选启用实例 2（0 -> 1）触发一次强制窗口布局初始化；未启用实例 3 绝不触碰。
            cmd_enable = store.enqueue_command("instance", "2", now[0], payload={"enabled": True})
            _pump(
                sched,
                lambda: store.row("SELECT status FROM commands WHERE id=?", (cmd_enable,))["status"] == "succeeded"
                and len(preset_calls) == 1,
            )
            vm, kw = preset_calls[0]
            assert vm == 2
            assert kw["force_window_layout"] is True
            assert kw["is_running"] is None
            assert kw["enabled_vmindices"] == [1, 2]

            # 2. 重复设置 enabled=True（1 -> 1）或仅切换已登录标记，以及停用实例 2（1 -> 0），都不再触发强制初始化。
            cmd_noop = store.enqueue_command("instance", "2", now[0] + 1, payload={"enabled": True, "douyin_logged_in": True})
            cmd_disable = store.enqueue_command("instance", "2", now[0] + 2, payload={"enabled": False})
            _pump(
                sched,
                lambda: store.row("SELECT status FROM commands WHERE id=?", (cmd_disable,))["status"] == "succeeded",
            )
            time.sleep(0.05)
            sched.tick()
            assert len(preset_calls) == 1

            # 3. 绑定主播开播触发已启用离线实例 1 按需开机：开机前执行非强制预设（即使返回 False 也照常开机并拉起 Worker）。
            tid = store.add_target("100", now=now[0])
            cmd_rec = store.enqueue_command("record", tid, now[0])
            _pump(sched, lambda: len(launched) == 1, timeout=4.0)
            assert boot_calls == [1]
            boot_presets = [c for c in preset_calls if c[0] == 1]
            assert len(boot_presets) == 1
            assert boot_presets[0][1]["force_window_layout"] is False
            assert boot_presets[0][1]["is_running"] is False
            assert boot_presets[0][1]["enabled_vmindices"] == [1]
            # 未启用实例 3 全程零触碰。
            assert all(c[0] != 3 for c in preset_calls)
        finally:
            sched.close()


def test_suppressed_hidden_when_ended_but_restored_on_same_room_reopen_and_cleared_on_new_room(tmp_path):
    now = [20_000.0]
    state_dir = tmp_path / "state"
    out_dir = tmp_path / "out"
    store = Store(state_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    config = ServerConfig(state_dir, out_dir, [1], static_root=tmp_path / "web")

    try:
        with TestClient(create_app(config, runtime)) as client:
            tid = store.add_target("100", now=now[0])
            live_same = ResolvedRoom("100", RoomStatus.LIVE, room_id="7000100", anchor_uid="9000100", nickname="主播A")
            observe_room(store, tid, live_same, now[0])
            session_key = store.row("SELECT session_key FROM targets WHERE id=?", (tid,))["session_key"]

            # 1. 先产生一次真实失败重试记录，再在播人工停止本场：展示 suppressed=True 且命中 has_notice=true。
            failed_job = store.create_pending(tid, now[0])
            assert failed_job is not None
            store.finish_job(failed_job, 1, now[0] + 5, True, "timeout")
            cmd_id = store.enqueue_command(
                "stop_target", tid, now[0] + 6, payload={"session_key": session_key}, request_id=str(uuid.uuid4())
            )
            with store.transaction() as db:
                cmd = store.row("SELECT * FROM commands WHERE id=?", (cmd_id,))
                db.execute("UPDATE commands SET status='running',started_at=? WHERE id=?", (now[0] + 6, cmd_id))
                store.complete_command(cmd_id, store.apply_control(cmd, now[0] + 6), now=now[0] + 6)

            items = client.get("/api/targets").json()["items"]
            assert len(items) == 1 and items[0]["suppressed"] is True
            noticed = client.get("/api/targets", params={"has_notice": "true"}).json()["items"]
            assert [r["id"] for r in noticed] == [tid]

            # 2. 主播确认下播（ended）：对外 suppressed 隐藏、has_notice 不再命中、总览不误报 retrying，但底层 suppressed_session 保留。
            ended = ResolvedRoom("100", RoomStatus.ENDED, room_id=None, anchor_uid="9000100", nickname="主播A")
            observe_room(store, tid, ended, now[0] + 10)
            observe_room(store, tid, ended, now[0] + 25)

            t_row = store.row("SELECT trusted_status, session_key, suppressed_session FROM targets WHERE id=?", (tid,))
            assert t_row["trusted_status"] == "ended"
            assert t_row["suppressed_session"] == session_key

            ended_items = client.get("/api/targets").json()["items"]
            assert ended_items[0]["trusted_status"] == "ended"
            assert ended_items[0]["suppressed"] is False
            assert ended_items[0]["is_retrying"] is False
            assert client.get("/api/targets", params={"has_notice": "true"}).json()["items"] == []
            overview = client.get("/api/overview").json()
            assert overview["alerts"]["items"] == []

            # 3. 同一 room_id 短断复播回到 live：suppressed 恢复为 True，且底层仍阻止自动开录。
            observe_room(store, tid, live_same, now[0] + 40)
            reopened_items = client.get("/api/targets").json()["items"]
            assert reopened_items[0]["trusted_status"] == "live"
            assert reopened_items[0]["suppressed"] is True
            assert [r["id"] for r in client.get("/api/targets", params={"has_notice": "true"}).json()["items"]] == [tid]
            assert store.create_pending(tid, now[0] + 40) is None

            # 4. 新 room_id 开播：suppressed_session 清空，suppressed=False，可自动建任务。
            live_new = ResolvedRoom("100", RoomStatus.LIVE, room_id="7000200", anchor_uid="9000100", nickname="主播A")
            observe_room(store, tid, live_new, now[0] + 60)
            new_items = client.get("/api/targets").json()["items"]
            assert new_items[0]["trusted_status"] == "live"
            assert new_items[0]["suppressed"] is False
            assert store.create_pending(tid, now[0] + 60) is not None
    finally:
        store.close()
