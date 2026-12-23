"""便携包首次选择、重开、丢库与拒写目录的离线回归。"""
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
import psutil

from scripts.portable import launcher


def test_restore_only_lower_priorities_and_report_actual_result(monkeypatch, capsys):
    process = Mock()
    process.nice.side_effect = [psutil.BELOW_NORMAL_PRIORITY_CLASS, None, psutil.NORMAL_PRIORITY_CLASS]
    process.ionice.side_effect = [psutil.IOPRIO_LOW, psutil.AccessDenied(), psutil.IOPRIO_LOW]
    memory = Mock(side_effect=[2, None, 5])
    monkeypatch.setattr(psutil, "Process", lambda: process)
    monkeypatch.setattr(launcher, "_page_priority", memory)
    launcher.restore_console_priority()
    process.nice.assert_any_call(psutil.NORMAL_PRIORITY_CLASS)
    process.ionice.assert_any_call(psutil.IOPRIO_NORMAL)
    memory.assert_any_call(5)
    output = capsys.readouterr()
    assert "CPU=32" in output.out and "I/O=1" in output.out and "内存页=5" in output.out
    assert "I/O" in output.err


def test_already_normal_or_higher_priority_is_never_changed(monkeypatch):
    process = Mock()
    process.nice.return_value = psutil.ABOVE_NORMAL_PRIORITY_CLASS
    process.ionice.return_value = psutil.IOPRIO_NORMAL
    memory = Mock(return_value=5)
    monkeypatch.setattr(psutil, "Process", lambda: process)
    monkeypatch.setattr(launcher, "_page_priority", memory)
    launcher.restore_console_priority()
    for operation in (process.nice, process.ionice, memory):
        assert operation.called and all(not call.args for call in operation.call_args_list)


def test_combined_restores_priority_before_launching_new_children(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from src.orchestrator import cli

    steps = []
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    monkeypatch.setattr(launcher.sys, "argv", ["launcher.py", "start", "--combined"])
    monkeypatch.setattr(launcher, "check_tools", lambda: None)
    monkeypatch.setattr(launcher, "workspace_for", lambda *args: (tmp_path, tmp_path, tmp_path))
    monkeypatch.setattr(launcher, "restore_console_priority", lambda: steps.append("priority"))
    monkeypatch.setattr(launcher, "upload_session", lambda *args: nullcontext(steps.append("upload")))
    monkeypatch.setattr(cli, "main", lambda *args, **kw: steps.append("console") or 0)
    assert launcher.main() == 0
    assert steps == ["priority", "upload", "console"]


def test_cancel_then_reopen_from_another_bundle(tmp_path):
    home, recordings = tmp_path / "用户设置", tmp_path / "录 像"
    bundle, replacement, workspace = (tmp_path / name for name in ("便携包", "换包", "工 作区"))
    bundle.mkdir()
    replacement.mkdir()
    recordings.mkdir()
    with patch.object(launcher, "choose_workspace", return_value=None):
        assert launcher.workspace_for(bundle, home) is None
    assert not workspace.exists()
    assert not (bundle / "workspace.json").exists()
    with patch.object(launcher, "choose_workspace", return_value=workspace):
        chosen = launcher.workspace_for(bundle, home, recordings)
        assert chosen == launcher.workspace_for(replacement, home)
    assert chosen == (workspace / "runtime-console-unified", workspace / "upload-platform", recordings)
    pointer = replacement / "workspace.json"
    assert json.loads(pointer.read_text(encoding="utf-8")) == {"dataDirectory": str(workspace)}
    with patch.object(launcher, "choose_workspace", side_effect=AssertionError):
        assert launcher.workspace_for(replacement, home) == chosen


def test_existing_settings_never_replace_a_missing_database(tmp_path):
    home, bundle, workspace = (tmp_path / name for name in ("用户设置", "便携包", "工作区"))
    bundle.mkdir()
    with patch.object(launcher, "choose_workspace", return_value=workspace):
        data, _, _ = launcher.workspace_for(bundle, home)
    database = data / launcher.DB_NAME
    saved = database.with_suffix(".saved")
    database.rename(saved)
    with pytest.raises(FileNotFoundError, match="原调度数据库丢失"):
        launcher.workspace_for(bundle, home)
    assert saved.is_file() and not database.exists()


def test_denied_recordings_directory_reports_path_after_one_attempt(tmp_path):
    recordings = tmp_path / "只读录像盘"
    recordings.mkdir()
    with patch.object(Path, "open", side_effect=PermissionError) as create:
        with pytest.raises(OSError, match="无法在此目录写入") as failure:
            launcher.probe_directory(recordings, hardlink=True)
    create.assert_called_once_with("xb")
    assert str(recordings) in str(failure.value)


def test_offline_corrupt_and_overlapping_directories(tmp_path):
    home, bundle, workspace = (tmp_path / name for name in ("用户设置", "便携包", "工作区"))
    bundle.mkdir()
    with patch.object(launcher, "choose_workspace", return_value=bundle):
        with pytest.raises(ValueError, match="重叠"):
            launcher.workspace_for(bundle, home)
    with patch.object(launcher, "choose_workspace", return_value=workspace):
        _, _, recordings = launcher.workspace_for(bundle, home)
    recordings.rename(workspace / "已断开的录像")
    with pytest.raises(FileNotFoundError, match="录像目录不可用"):
        launcher.workspace_for(bundle, home)
    pointer = bundle / "workspace.json"
    pointer.write_text("{", encoding="utf-8")
    with pytest.raises(ValueError, match="workspace.json"):
        launcher.workspace_for(bundle, home)


@pytest.mark.parametrize(("status", "roles"), [
    ("started", ["server", "worker"]), ("reused", []), ("repaired", ["worker"]),
])
def test_combined_shutdown_owns_only_a_full_start(tmp_path, status, roles):
    settings = tmp_path / "settings.json"
    settings.write_text('{"recordings":"existing"}', encoding="utf-8")
    deployment = str(uuid4())
    started = dict(status=status, deployment_id=deployment, started_roles=roles, message="就绪")
    with patch.object(launcher, "upload_control", side_effect=[started, {"message": "已退出"}]) as control:
        with pytest.raises(RuntimeError, match="录播失败"):
            with launcher.upload_session(tmp_path, tmp_path, settings):
                assert json.loads(settings.read_text(encoding="utf-8")) == {
                    "recordings": "existing", "upload_deployment": deployment}
                raise RuntimeError("录播失败")
        assert control.call_args_list[0].args == ("start", tmp_path, tmp_path, None)
        if status == "started":
            assert control.call_args_list[1].args == ("stop", tmp_path, tmp_path, deployment)
        else:
            assert control.call_count == 1


def test_conflict_preserves_binding_and_allows_recording(tmp_path, capsys):
    settings = tmp_path / "settings.json"
    deployment = str(uuid4())
    settings.write_text(json.dumps({"upload_deployment": deployment}), encoding="utf-8")
    original = settings.read_bytes()
    with patch.object(launcher, "upload_control", side_effect=RuntimeError("其他工作区（退出码 4）")) as control:
        with launcher.upload_session(tmp_path, tmp_path, settings):
            assert settings.read_bytes() == original
        control.assert_called_once_with("start", tmp_path, tmp_path, deployment)
    assert "其他工作区" in capsys.readouterr().err


def test_retry_upload_through_console_keeps_scheduler_running(tmp_path):
    from fastapi.testclient import TestClient
    from src.orchestrator.server import Runtime, ServerConfig, create_app
    from upload_platform_fixture import Platform

    platform = Platform()
    data = tmp_path / "runtime"
    data.mkdir()
    settings = data / "settings.json"
    settings.write_text("{}", encoding="utf-8")
    started = dict(status="started", deployment_id=platform.deployment,
                   started_roles=["server", "worker"], message="上传后台已就绪")
    entered, release, ticking = Event(), Event(), Event()
    calls = []

    def control(action, bundle, upload, expected):
        calls.append((action, expected))
        if len(calls) == 1:
            raise RuntimeError("模拟首次写入 server.json 失败")
        if len(calls) == 2:
            entered.set()
            assert release.wait(10)
            return started
        return dict(started, status="reused", started_roles=[])

    with patch.object(launcher, "upload_control", side_effect=control):
        with launcher.upload_session(tmp_path, tmp_path / "upload", settings) as retry:
            config = ServerConfig(data, tmp_path / "recordings", retry_upload=retry)
            scheduler = Mock(discovered_instance_count=0)
            scheduler.tick.side_effect = ticking.set
            runtime = Runtime(config, scheduler_factory=Mock(return_value=scheduler))
            app = create_app(config, runtime, platform=platform.client)
            with TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 5111)) as client:
                thread = runtime.thread
                panel = "/api/uploads/panel?page=overview"
                path = "/api/uploads/retry"
                assert client.get(panel).json()["code"] == "binding"
                assert client.post(path, json={}, headers={"Origin": "http://unrelated.test"}).status_code == 403
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pending = pool.submit(client.post, path, json={})
                    try:
                        assert entered.wait(5)
                        ticking.clear()
                        assert ticking.wait(3)
                        assert client.get("/api/system").json()["scheduler_running"]
                        assert "正在启停" in client.post(path, json={}).json()["message"]
                    finally:
                        release.set()
                    assert pending.result().json()["message"] == started["message"]
                assert client.get(panel).json()["deployment"] == platform.deployment
                assert client.post(path, json={}).status_code == 200
                assert json.loads(settings.read_text(encoding="utf-8"))["upload_deployment"] == platform.deployment
                assert runtime.thread is thread and thread.is_alive()
        assert calls == [("start", None), ("start", None), ("start", platform.deployment), ("stop", platform.deployment)]


def test_launcher_start_and_check_blas_and_module_isolation(tmp_path):
    import os
    import subprocess
    import sys

    repo_root = str(Path(__file__).resolve().parents[1])
    base_env = dict(os.environ, PYTHONPATH=repo_root, OPENBLAS_NUM_THREADS="16", OMP_NUM_THREADS="16")

    start_script = """import json, os, sys
from pathlib import Path
from scripts.portable import launcher
from src.orchestrator import cli

root = Path(sys.argv[1])
os.environ["LOCALAPPDATA"] = str(root / "local")
os.environ["MUMU_LBCUT_INSTANCE_LOCK_DIR"] = str(root / "locks")
launcher.sys.argv = ["launcher.py", "start"]
launcher.check_tools = lambda: None
launcher.workspace_for = lambda *a: (root, root, root)
launcher.restore_console_priority = lambda: None
captured = {}
def fake_run(*a, **kw):
    captured["numpy_loaded"] = "numpy" in sys.modules
    captured["pil_image_loaded"] = "PIL.Image" in sys.modules
    captured["worker_cli_loaded"] = "src.worker.cli" in sys.modules
    captured["openblas"] = os.environ.get("OPENBLAS_NUM_THREADS")
    captured["omp"] = os.environ.get("OMP_NUM_THREADS")
    return 0
cli.main = fake_run
rc = launcher.main()
print(json.dumps(dict(rc=rc, **captured)))
"""
    start_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", start_script, str(tmp_path / "start")],
        cwd=repo_root, env=base_env, capture_output=True, text=True, timeout=20, check=True,
    )
    start_info = json.loads(start_proc.stdout.splitlines()[-1])
    assert start_info == {
        "rc": 0,
        "numpy_loaded": False,
        "pil_image_loaded": False,
        "worker_cli_loaded": False,
        "openblas": "1",
        "omp": "1",
    }

    missing_script = """import importlib.util, os, sys
from scripts.portable import launcher

launcher.sys.argv = ["launcher.py", "start"]
launcher.check_tools = lambda: None
orig = importlib.util.find_spec
importlib.util.find_spec = lambda name, *a, **kw: None if name == "numpy" else orig(name, *a, **kw)
raise SystemExit(launcher.main())
"""
    missing_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", missing_script],
        cwd=repo_root, env=base_env, capture_output=True, text=True, timeout=20,
    )
    assert missing_proc.returncode == 1
    assert "numpy" in missing_proc.stderr

    check_script = """import json, os, sys
from scripts.portable import launcher

launcher.sys.argv = ["launcher.py", "check"]
launcher.check_tools = lambda: None
launcher.check_origin_stream = lambda: None
rc = launcher.main()
print(json.dumps(dict(
    rc=rc,
    numpy_loaded="numpy" in sys.modules,
    pil_image_loaded="PIL.Image" in sys.modules,
    worker_cli_loaded="src.worker.cli" in sys.modules,
    openblas=os.environ.get("OPENBLAS_NUM_THREADS"),
    omp=os.environ.get("OMP_NUM_THREADS"),
)))
"""
    check_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", check_script],
        cwd=repo_root, env=base_env, capture_output=True, text=True, timeout=20, check=True,
    )
    check_info = json.loads(check_proc.stdout.splitlines()[-1])
    assert check_info == {
        "rc": 0,
        "numpy_loaded": True,
        "pil_image_loaded": True,
        "worker_cli_loaded": True,
        "openblas": "1",
        "omp": "1",
    }


def test_worker_and_orchestrator_entrypoints_pin_single_thread_blas(tmp_path, monkeypatch):
    import os
    import subprocess
    import sys
    from src.orchestrator.models import WorkerLaunchSpec
    from src.orchestrator.worker_process import WorkerProcessHandle

    repo_root = str(Path(__file__).resolve().parents[1])
    polluted_env = dict(os.environ, PYTHONPATH=repo_root, OPENBLAS_NUM_THREADS="16", OMP_NUM_THREADS="16")

    # 1. 直接导入 src.worker.cli 时，必须在导入 numpy 之前已锁定单线程 BLAS。
    worker_script = """import json, os
import src.worker.cli  # noqa: F401
print(json.dumps(dict(
    openblas=os.environ.get("OPENBLAS_NUM_THREADS"),
    omp=os.environ.get("OMP_NUM_THREADS"),
)))
"""
    worker_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", worker_script],
        cwd=repo_root, env=polluted_env, capture_output=True, text=True, timeout=20, check=True,
    )
    assert json.loads(worker_proc.stdout.splitlines()[-1]) == {"openblas": "1", "omp": "1"}

    # 2. 源码模式直接启动 src.orchestrator.cli run 时，同样锁定单线程 BLAS 且主进程不加载 numpy。
    orch_script = """import json, os, sys
from src.orchestrator import cli, server

captured = {}
def fake_run_server(cfg):
    captured["openblas"] = os.environ.get("OPENBLAS_NUM_THREADS")
    captured["omp"] = os.environ.get("OMP_NUM_THREADS")
    captured["numpy_loaded"] = "numpy" in sys.modules
    return 0
server.run_server = fake_run_server
rc = cli.main(["run", "--data-dir", sys.argv[1], "--output-dir", sys.argv[2]])
print(json.dumps(dict(rc=rc, **captured)))
"""
    orch_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", orch_script, str(tmp_path / "data"), str(tmp_path / "out")],
        cwd=repo_root, env=polluted_env, capture_output=True, text=True, timeout=20, check=True,
    )
    assert json.loads(orch_proc.stdout.splitlines()[-1]) == {
        "rc": 0, "openblas": "1", "omp": "1", "numpy_loaded": False,
    }

    # 3. WorkerProcessHandle 派发子进程时，强制注入单线程 BLAS 环境变量。
    monkeypatch.setenv("OPENBLAS_NUM_THREADS", "16")
    monkeypatch.setenv("OMP_NUM_THREADS", "16")
    seen_env = {}

    def fake_popen(cmd, **kw):
        seen_env.update(kw["env"])
        raise RuntimeError("stop-before-spawn")

    monkeypatch.setattr("src.orchestrator.worker_process.subprocess.Popen", fake_popen)
    spec = WorkerLaunchSpec(vmindex=2, target="12345", output_dir=tmp_path / "rec")
    with pytest.raises(RuntimeError, match="stop-before-spawn"):
        WorkerProcessHandle(spec).start()
    assert seen_env["OPENBLAS_NUM_THREADS"] == "1"
    assert seen_env["OMP_NUM_THREADS"] == "1"


@pytest.mark.parametrize("action", ["check", "start"])
def test_priority_restored_before_check_tools_on_both_start_and_check(tmp_path, monkeypatch, action):
    from contextlib import nullcontext
    from src.orchestrator import cli

    steps = []
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
    argv = ["launcher.py", action] + (["--combined"] if action == "start" else [])
    monkeypatch.setattr(launcher.sys, "argv", argv)
    monkeypatch.setattr(launcher, "restore_console_priority", lambda: steps.append("priority"))
    monkeypatch.setattr(launcher, "check_tools", lambda: steps.append("check_tools") or "ready")
    monkeypatch.setattr(launcher, "check_origin_stream", lambda: steps.append("self_check"))
    monkeypatch.setattr(launcher, "workspace_for", lambda *args: (tmp_path, tmp_path, tmp_path))
    monkeypatch.setattr(launcher, "upload_session", lambda *args: nullcontext(steps.append("upload")))
    monkeypatch.setattr(cli, "main", lambda *args, **kw: steps.append("console") or 0)
    assert launcher.main() == 0
    assert steps[:2] == ["priority", "check_tools"]


def test_upload_control_timeout_kills_hung_child_and_session_degrades_or_exits(tmp_path, monkeypatch, capsys):
    import inspect
    import subprocess
    import sys
    import time

    assert inspect.signature(launcher.upload_control).parameters["timeout"].default is None
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 200
    assert launcher.resolve_upload_control_timeout("stop", tmp_path) == 120

    manifest = tmp_path / "release.json"
    manifest.write_text(json.dumps({"control_start_timeout_sec": 150}), encoding="utf-8")
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 170
    assert launcher.resolve_upload_control_timeout("stop", tmp_path) == 120

    manifest.write_text(json.dumps({"control_start_timeout_sec": 180}), encoding="utf-8")
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 200

    # 超界值按安全区间 [30, 600] 钳制后 +20s；非法值或损坏 JSON 安全回退 200s。
    manifest.write_text(json.dumps({"control_start_timeout_sec": 5}), encoding="utf-8")
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 50
    manifest.write_text(json.dumps({"control_start_timeout_sec": 9999}), encoding="utf-8")
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 620
    for bad in (True, -10, 0, "180", None):
        manifest.write_text(json.dumps({"control_start_timeout_sec": bad}), encoding="utf-8")
        assert launcher.resolve_upload_control_timeout("start", tmp_path) == 200
    manifest.write_text("{broken json", encoding="utf-8")
    assert launcher.resolve_upload_control_timeout("start", tmp_path) == 200

    spawned = []
    real_popen = subprocess.Popen

    def spawn_sleeper(args, **kw):
        proc = real_popen([sys.executable, "-c", "import time; time.sleep(30)"],
                          stdin=kw.get("stdin"), stdout=kw.get("stdout"), stderr=kw.get("stderr"),
                          creationflags=kw.get("creationflags", 0))
        spawned.append(proc.pid)
        return proc

    monkeypatch.setattr(launcher.subprocess, "Popen", spawn_sleeper)
    t0 = time.monotonic()
    with pytest.raises(RuntimeError, match="启动超时"):
        launcher.upload_control("start", tmp_path, tmp_path / "upload", None, timeout=0.4)
    assert time.monotonic() - t0 < 5.0
    assert len(spawned) == 1 and not psutil.pid_exists(spawned[0])

    # upload_session 启动超时时自动跳过并继续提供补开回调；停止超时时告警并放行退出。
    settings = tmp_path / "settings.json"
    settings.write_text("{}", encoding="utf-8")
    deployment = str(uuid4())
    started = dict(status="started", deployment_id=deployment, started_roles=["server", "worker"], message="就绪")

    with patch.object(launcher, "upload_control", side_effect=RuntimeError("上传后台启动超时（超过 60 秒）")):
        with launcher.upload_session(tmp_path, tmp_path / "upload", settings) as retry:
            assert callable(retry)
    assert "启动超时" in capsys.readouterr().err

    with patch.object(launcher, "upload_control", side_effect=[started, RuntimeError("上传后台停止超时（超过 60 秒）")]):
        with launcher.upload_session(tmp_path, tmp_path / "upload", settings):
            pass
    err = capsys.readouterr().err
    assert "停止超时" in err and "残留" in err


def test_defer_console_stop_second_ctrl_c_aborts_hung_upload_control(tmp_path, monkeypatch, capsys):
    import signal
    import subprocess
    import sys
    import threading
    import time

    spawned = []
    real_popen = subprocess.Popen

    def spawn_sleeper(args, **kw):
        proc = real_popen([sys.executable, "-c", "import time; time.sleep(30)"],
                          stdin=kw.get("stdin"), stdout=kw.get("stdout"), stderr=kw.get("stderr"),
                          creationflags=kw.get("creationflags", 0))
        spawned.append(proc.pid)
        return proc

    monkeypatch.setattr(launcher.subprocess, "Popen", spawn_sleeper)
    t0 = time.monotonic()
    with launcher.defer_console_stop() as interrupted:
        handler = signal.getsignal(signal.SIGINT)

        def send_two_interrupts():
            time.sleep(0.15)
            handler(signal.SIGINT, None)
            time.sleep(0.15)
            handler(signal.SIGINT, None)

        trigger = threading.Thread(target=send_two_interrupts, daemon=True)
        trigger.start()
        with pytest.raises(KeyboardInterrupt):
            launcher.upload_control("stop", tmp_path, tmp_path / "upload", str(uuid4()), timeout=30)
        trigger.join(timeout=2)
    assert time.monotonic() - t0 < 5.0
    assert len(interrupted) == 2
    assert len(spawned) == 1 and not psutil.pid_exists(spawned[0])
    assert "再次按 Ctrl+C" in capsys.readouterr().err


def test_upload_control_strips_mumu_internal_env_and_cross_thread_double_ctrl_c_aborts(tmp_path, monkeypatch):
    import signal
    import subprocess
    import sys
    import threading
    import time

    monkeypatch.setenv("MUMU_LBCUT_VERIFIED_MEDIA_TOOLS", '{"ffmpeg":"x"}')
    monkeypatch.setenv("MUMU_LBCUT_RESOLVED_MUMU_DIR", r"D:\MuMu")
    seen_envs = []
    spawned = []
    started = threading.Event()
    real_popen = subprocess.Popen

    def spawn_sleeper(args, **kw):
        seen_envs.append(dict(kw.get("env") or {}))
        proc = real_popen([sys.executable, "-c", "import time; time.sleep(30)"],
                          stdin=kw.get("stdin"), stdout=kw.get("stdout"), stderr=kw.get("stderr"),
                          creationflags=kw.get("creationflags", 0))
        spawned.append(proc.pid)
        started.set()
        return proc

    monkeypatch.setattr(launcher.subprocess, "Popen", spawn_sleeper)
    errors = []

    def worker_start():
        try:
            launcher.upload_control("start", tmp_path, tmp_path / "upload", None, timeout=30)
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=worker_start, daemon=True)
    worker.start()
    assert started.wait(3)
    with launcher.defer_console_stop():
        handler = signal.getsignal(signal.SIGINT)
        handler(signal.SIGINT, None)
        handler(signal.SIGINT, None)
        worker.join(timeout=5)
    assert not worker.is_alive()
    assert len(errors) == 1 and isinstance(errors[0], KeyboardInterrupt)
    assert len(spawned) == 1 and not psutil.pid_exists(spawned[0])
    assert seen_envs and not any(k.upper().startswith("MUMU_LBCUT_") for k in seen_envs[0])
