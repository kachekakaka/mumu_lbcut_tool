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
