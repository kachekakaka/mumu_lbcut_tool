"""T113 无模拟器运行态（Bypass-Only Mode）高层接缝回归测试。"""
from pathlib import Path
from types import SimpleNamespace

import pytest


def _stub_no_system_mumu(monkeypatch):
    """屏蔽宿主机真实的注册表与常见默认路径，避免测试受本机 MuMu 安装影响。"""
    from src.mvp import config

    monkeypatch.setattr(config, "_MUMU_INSTALL_CACHE", None, raising=False)
    monkeypatch.setattr(config.winreg, "OpenKey", lambda *a, **kw: (_ for _ in ()).throw(OSError("no reg")))
    monkeypatch.setattr(config, "_COMMON_MUMU_PATHS", (), raising=False)


def test_detect_mumu_environment_three_states(tmp_path, monkeypatch):
    from src.mvp.config import detect_mumu_environment

    _stub_no_system_mumu(monkeypatch)
    monkeypatch.delenv("MUMU_HOME", raising=False)

    # 1. 未设 MUMU_HOME 且系统未探测到目录 -> not_installed
    env = detect_mumu_environment()
    assert env.status == "not_installed"
    assert env.install_dir is None
    assert env.manager_exe is None
    assert env.adb_exe is None

    # 2. 显式设置 MUMU_HOME 但目录不存在 -> invalid（严禁伪装成未安装）
    monkeypatch.setenv("MUMU_HOME", str(tmp_path / "missing_mumu"))
    env_missing = detect_mumu_environment()
    assert env_missing.status == "invalid"
    assert "MUMU_HOME" in env_missing.message

    # 3. 目录下缺少 MuMuManager.exe 或 adb.exe -> invalid
    partial = tmp_path / "partial_mumu"
    (partial / "nx_main").mkdir(parents=True)
    (partial / "nx_main" / "MuMuManager.exe").write_text("x", encoding="utf-8")
    monkeypatch.setenv("MUMU_HOME", str(partial))
    env_partial = detect_mumu_environment()
    assert env_partial.status == "invalid"
    assert "adb.exe" in env_partial.message

    # 4. 完整安装 -> ready
    (partial / "nx_main" / "adb.exe").write_text("x", encoding="utf-8")
    env_ready = detect_mumu_environment()
    assert env_ready.status == "ready"
    assert env_ready.install_dir == partial.resolve()
    assert env_ready.manager_exe == (partial / "nx_main" / "MuMuManager.exe").resolve()
    assert env_ready.adb_exe == (partial / "nx_main" / "adb.exe").resolve()


def test_launcher_check_tools_allows_bypass_only_and_rejects_invalid_mumu(tmp_path, monkeypatch, capsys):
    from scripts.portable import launcher
    from src.mvp import config
    from src.mvp.dep_manager import DependencyManager

    _stub_no_system_mumu(monkeypatch)
    monkeypatch.delenv("MUMU_HOME", raising=False)

    # 构造最小静态网页目录与桩媒体工具
    web = tmp_path / "web"
    (web / "assets").mkdir(parents=True)
    (web / "assets" / "app.js").write_text("console.log(1)", encoding="utf-8")
    (web / "index.html").write_text('<script src="/assets/app.js"></script>', encoding="utf-8")
    monkeypatch.setattr(launcher, "WEB", web)
    monkeypatch.setattr(DependencyManager, "get_media_tools", lambda self: SimpleNamespace(ffmpeg=Path("ffmpeg"), ffprobe=Path("ffprobe")))

    # 未安装 MuMu -> 不应抛错，且无需强检 scrcpy
    scrcpy_called = False
    def fail_scrcpy(self):
        nonlocal scrcpy_called
        scrcpy_called = True
        raise FileNotFoundError("no scrcpy")
    monkeypatch.setattr(DependencyManager, "require_scrcpy", fail_scrcpy)

    mode = launcher.check_tools()
    assert mode == "bypass_only"
    assert scrcpy_called is False
    out = capsys.readouterr().out
    assert "无模拟器" in out or "未检测到 MuMu" in out

    # 显式配错 MUMU_HOME -> 必须报错拦住
    monkeypatch.setenv("MUMU_HOME", str(tmp_path / "broken_mumu"))
    monkeypatch.setattr(config, "_MUMU_INSTALL_CACHE", None, raising=False)
    with pytest.raises(FileNotFoundError):
        launcher.check_tools()


def test_runtime_system_exposes_mumu_mode(tmp_path, monkeypatch):
    import time
    from console_helpers import ImmediateQueries
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.server import Runtime, ServerConfig
    from src.orchestrator.storage import Store

    _stub_no_system_mumu(monkeypatch)
    monkeypatch.delenv("MUMU_HOME", raising=False)

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    out_dir.mkdir()
    store = Store(data_dir / "orchestrator.sqlite3")
    scheduler = Scheduler(
        store,
        out_dir,
        query_executor=ImmediateQueries(type("R", (), {"resolve": lambda self, raw: ResolvedRoom(raw, RoomStatus.ENDED)})()),
        clock=lambda: 100.0,
        auto_scan=False,
    )
    try:
        for _ in range(50):
            scheduler.tick()
            if scheduler.discovered_instance_count is not None:
                break
            time.sleep(0.01)
        assert scheduler.mumu_mode == "bypass_only"
        assert scheduler.discovered_instance_count == 0
        rt = Runtime(ServerConfig(data_dir, out_dir, static_root=tmp_path / "web"))
        rt.store = store
        rt.scheduler = scheduler
        rt.state = "running"
        info = rt.system()
        assert info["mumu_mode"] == "bypass_only"
        assert "无模拟器" in info["mumu_status_detail"]
    finally:
        scheduler.close()
        store.close()


def test_bypass_only_api_defaults_legacy_skip_and_record_guard(tmp_path, monkeypatch):
    import uuid
    from fastapi.testclient import TestClient
    from console_helpers import ImmediateQueries, TestRuntime, observe_room
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.server import ServerConfig, create_app
    from src.orchestrator.storage import Store
    from src.origin_stream import ledger as origin_ledger

    _stub_no_system_mumu(monkeypatch)
    monkeypatch.delenv("MUMU_HOME", raising=False)

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    out_dir.mkdir()
    store = Store(data_dir / "orchestrator.sqlite3")
    legacy_sim_only = store.add_target("legacy_sim_only", auto_record=True, now=1.0)
    legacy_both = store.add_target("legacy_both", auto_record=True, now=2.0)
    origin_ledger.configure(store, legacy_both, enabled=True, min_tier=5, max_tier=5, now=2.0)

    class StubResolver:
        def resolve(self, raw):
            return ResolvedRoom(raw, RoomStatus.LIVE, room_id="88001", anchor_uid="99001", nickname=raw)

    now = [100.0]
    scheduler = Scheduler(
        store,
        out_dir,
        query_executor=ImmediateQueries(StubResolver()),
        clock=lambda: now[0],
        auto_scan=False,
    )

    class BypassTestRuntime(TestRuntime):
        def __init__(self, st, sched):
            super().__init__(st)
            self.scheduler = sched

        def system(self):
            return dict(
                scheduler_running=True,
                discovered_instance_count=self.scheduler.discovered_instance_count,
                service_state=self.state,
                mumu_mode=self.scheduler.mumu_mode,
                mumu_status_detail=self.scheduler.mumu_status_detail,
            )

    try:
        import time
        for _ in range(50):
            scheduler.tick()
            if scheduler.discovered_instance_count is not None:
                break
            time.sleep(0.01)
        assert scheduler.mumu_mode == "bypass_only"
        assert scheduler.discovered_instance_count == 0

        config = ServerConfig(data_dir, out_dir, static_root=tmp_path / "web")
        rt = BypassTestRuntime(store, scheduler)
        with TestClient(create_app(config, rt)) as client:
            sys_resp = client.get("/api/system").json()
            assert sys_resp["mumu_mode"] == "bypass_only"
            assert sys_resp["discovered_instance_count"] == 0

            ov_resp = client.get("/api/overview").json()
            assert ov_resp["mumu_mode"] == "bypass_only"
            assert ov_resp["alerts"]["total"] == 0

            # 新增主播：无模拟器环境下默认关闭模拟器、开启原始流
            add_resp = client.post(
                "/api/targets",
                json={"targets": ["new_bypass_anchor"]},
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            assert add_resp.status_code == 202
            cmd_id = add_resp.json()["command_id"]
            scheduler.tick()
            cmd = client.get(f"/api/commands/{cmd_id}").json()
            assert cmd["status"] == "succeeded"
            new_tid = cmd["result"]["items"][0]["target_id"]

            targets_map = {t["id"]: t for t in client.get("/api/targets").json()["items"]}
            assert targets_map[new_tid]["simulator_enabled"] is False
            assert targets_map[new_tid]["origin_stream_enabled"] is True
            # 既有老主播不被篡改库里开关
            assert targets_map[legacy_sim_only]["simulator_enabled"] is True
            assert targets_map[legacy_both]["simulator_enabled"] is True

            # 观测两个既有老主播开播：绝不产生模拟器 pending 任务；legacy_both 正常起原始流会话
            observe_room(store, legacy_sim_only, ResolvedRoom("legacy_sim_only", RoomStatus.LIVE, room_id="r1", anchor_uid="u1", nickname="甲"), 105.0)
            observe_room(store, legacy_both, ResolvedRoom("legacy_both", RoomStatus.LIVE, room_id="r2", anchor_uid="u2", nickname="乙"), 105.0)
            scheduler.tick()
            assert store.rows("SELECT * FROM jobs") == []
            assert store.row("SELECT * FROM origin_stream_sessions WHERE target_id=?", (legacy_both,)) is not None

            # 仅开模拟器的老主播点「立即开录」：明确拒收 mumu_not_installed
            rec_bad = client.post(
                f"/api/targets/{legacy_sim_only}/record",
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            assert rec_bad.status_code == 409
            assert rec_bad.json()["code"] == "mumu_not_installed"

            # 开着原始流的主播点「立即开录」：正常受理且不建模拟器任务
            rec_ok = client.post(
                f"/api/targets/{new_tid}/record",
                headers={"Idempotency-Key": str(uuid.uuid4())},
            )
            assert rec_ok.status_code == 202
            rec_cmd_id = rec_ok.json()["command_id"]
            scheduler.tick()
            scheduler.tick()
            rec_cmd = client.get(f"/api/commands/{rec_cmd_id}").json()
            assert rec_cmd["status"] == "succeeded"
            assert store.rows("SELECT * FROM jobs") == []
            assert store.row("SELECT * FROM origin_stream_sessions WHERE target_id=?", (new_tid,)) is not None
    finally:
        scheduler.close()
        store.close()


def test_scheduler_still_raises_on_invalid_mumu_home(tmp_path, monkeypatch):
    from console_helpers import ImmediateQueries
    from src.mvp.room_resolver import ResolvedRoom, RoomStatus
    from src.orchestrator.scheduler import Scheduler
    from src.orchestrator.storage import Store

    _stub_no_system_mumu(monkeypatch)
    monkeypatch.setenv("MUMU_HOME", str(tmp_path / "nonexistent_mumu"))

    store = Store(tmp_path / "data" / "orchestrator.sqlite3")
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    scheduler = Scheduler(
        store,
        out_dir,
        query_executor=ImmediateQueries(type("R", (), {"resolve": lambda self, raw: ResolvedRoom(raw, RoomStatus.ENDED)})()),
        clock=lambda: 100.0,
        auto_scan=False,
    )
    try:
        import time
        with pytest.raises(FileNotFoundError, match="MUMU_HOME"):
            # 收取异步首轮实例刷新异常
            for _ in range(50):
                scheduler.tick()
                time.sleep(0.01)
    finally:
        scheduler.close()
        store.close()
