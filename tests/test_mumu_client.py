"""MuMuClient 模块单元测试（隔离宿主机真实 MuMu 安装路径）。"""
import ctypes
import os
from pathlib import Path
import subprocess
import threading
from unittest.mock import ANY, MagicMock, Mock, patch

import pytest
from src.mvp.mumu_client import MuMuClient


@pytest.fixture
def fake_client(tmp_path):
    nx_main = tmp_path / "nx_main"
    nx_main.mkdir(parents=True)
    manager = nx_main / "MuMuManager.exe"
    adb = nx_main / "adb.exe"
    manager.write_text("fake", encoding="utf-8")
    adb.write_text("fake", encoding="utf-8")
    return MuMuClient(manager_exe=manager, adb_exe=adb)


@pytest.mark.skipif(os.name != 'nt', reason='Windows HWND')
@pytest.mark.parametrize('valid, moved', [(False, False), (True, False), (True, True)])
def test_window_mode_observes_native_validation_and_layout_result(monkeypatch, caplog, valid, moved):
    client = MuMuClient.__new__(MuMuClient)
    client._run_manager = MagicMock(return_value='{"main_wnd":"0x00010002"}')
    user32 = MagicMock()
    user32.IsWindow.return_value = int(valid)
    user32.SetWindowPos.return_value = int(moved)
    monkeypatch.setattr(ctypes.windll, 'user32', user32)
    caplog.set_level('INFO')
    assert client.get_player_hwnd(2) == (0x10002 if valid else None)
    assert client.apply_window_display_mode(2, 'bottom') is moved
    assert user32.SetWindowPos.call_count == int(valid)
    assert ('置底请求已提交' in caplog.text) is moved
    if valid:
        flags = user32.SetWindowPos.call_args.args[-1]
        assert flags & 0x0010 and flags & 0x0002


def test_get_player_info_and_all_players(fake_client):
    with patch("src.mvp.mumu_client.run_client") as mock_run:
        mock_run.return_value = MagicMock(
            returncode=0,
            stdout='{"2": {"index": "2", "name": "lb1", "is_android_started": true}, "3": {"name": "lb2"}}',
            stderr="",
        )
        info = fake_client.get_player_info(2)
        assert info["name"] == "lb1" and info["is_android_started"] is True
        players = fake_client.get_all_players()
        assert "2" in players and "3" in players


def test_get_player_hwnd_posix(fake_client):
    with patch("src.mvp.mumu_client.run_client", return_value=MagicMock(
        returncode=0, stdout='{"2": {"main_wnd": "00010B5A"}}', stderr="",
    )), patch("os.name", "posix"):
        assert fake_client.get_player_hwnd(2) == int("00010B5A", 16)


def test_apply_window_display_mode(fake_client):
    with patch.object(fake_client, "show_player_window") as mock_show, \
         patch.object(fake_client, "move_player_offscreen") as mock_offscreen, \
         patch.object(fake_client, "send_player_to_bottom") as mock_bottom, \
         patch.object(fake_client, "hide_player_window") as mock_hide:
        fake_client.apply_window_display_mode(2, "foreground")
        mock_show.assert_called_with(2)
        fake_client.apply_window_display_mode(2, "bottom")
        mock_bottom.assert_called_with(2, pos_x=None, pos_y=None)
        fake_client.apply_window_display_mode(2, "bottom", pos_x=50, pos_y=50)
        mock_bottom.assert_called_with(2, pos_x=50, pos_y=50)
        fake_client.apply_window_display_mode(2, "offscreen", pos_x=-2000, pos_y=100)
        mock_offscreen.assert_called_with(2, pos_x=-2000, pos_y=100)
        fake_client.apply_window_display_mode(2, "hidden")
        mock_hide.assert_called_with(2)


def test_optimize_performance_window_modes_and_renderer(fake_client):
    with patch.object(fake_client, "_run_manager") as mock_manager, \
         patch.object(fake_client, "mute_player"), \
         patch.object(fake_client, "apply_window_display_mode") as mock_apply:
        fake_client.optimize_performance_for_recording(2, disable_dynamic_fps=False, window_mode="bottom")
        mock_manager.assert_called_once_with("setting", "-v", "2", "-k", "renderer_mode", "-val", "dx")
        mock_apply.assert_called_with(2, window_mode="bottom", pos_x=None, pos_y=None)

        fake_client.optimize_performance_for_recording(2, disable_dynamic_fps=False, window_mode="hidden")
        mock_apply.assert_called_with(2, window_mode="hidden", pos_x=None, pos_y=None)


def test_launch_retries_while_main_service_not_ready(fake_client):
    stop = MagicMock()
    stop.is_set.return_value = False
    stop.wait.return_value = False
    busy = '{"errcode": -503, "errmsg": "mainnx connect failed"}'
    with patch.object(fake_client, "ensure_main_process_running"), \
         patch.object(fake_client, "_run_manager", side_effect=[busy, busy, '{"errcode": 0}']) as manager, \
         patch.object(fake_client, "is_android_started", side_effect=[False, False, False, False, True]), \
         patch("src.mvp.mumu_client.time.sleep"):
        assert fake_client.launch_player(2, stop_event=stop) is True
    assert manager.call_count == 3
    manager.assert_called_with("control", "-v", "2", "launch", timeout=ANY)


def test_launch_gives_up_retrying_after_window(fake_client):
    busy = '{"errcode": -503, "errmsg": "mainnx connect failed"}'
    clock = iter(range(0, 10000, 10))
    stop = MagicMock()
    stop.is_set.return_value = False
    stop.wait.return_value = False
    with patch.object(fake_client, "ensure_main_process_running"), \
         patch.object(fake_client, "_run_manager", return_value=busy) as manager, \
         patch.object(fake_client, "is_android_started", return_value=False), \
         patch("src.mvp.mumu_client.time.sleep"), \
         patch("src.mvp.mumu_client.time.monotonic", side_effect=lambda: next(clock)):
        assert fake_client.launch_player(2, timeout_sec=30, stop_event=stop) is False
    assert manager.call_count <= 6


@pytest.mark.parametrize('output', ['', 'mainnx connect failed', '[]', '{"errcode":-503}', '{"bad":{"index":"bad"}}'])
def test_instance_discovery_rejects_invalid_snapshot(output, monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    monkeypatch.setattr(client, '_run_manager', lambda *args, **kwargs: output)
    with pytest.raises(ValueError):
        client.list_available_instances()


def test_discovery_distinguishes_empty_success_and_command_failure(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    client.manager_exe = Path('synthetic-manager.exe')
    monkeypatch.setattr('src.mvp.mumu_client.run_client', lambda *args, **kwargs: subprocess.CompletedProcess(args, 0, '{}', ''))
    assert client.list_available_instances() == []
    monkeypatch.setattr('src.mvp.mumu_client.run_client', lambda *args, **kwargs: subprocess.CompletedProcess(args, 1, '{}', 'failed'))
    with pytest.raises(RuntimeError, match='查询失败'):
        client.list_available_instances()


def test_strict_mapping_rejects_formula_fallback_and_duplicate(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    snapshot = {'2': {'index': 2, 'is_android_started': True, 'adb_host_ip': '127.0.0.1'}}
    monkeypatch.setattr(client, 'get_all_players', lambda: snapshot)
    with pytest.raises(ValueError):
        client.confirmed_serial(2)
    snapshot['2']['adb_port'] = 16448
    assert client.confirmed_serial(2) == '127.0.0.1:16448'
    snapshot['3'] = dict(snapshot['2'], index=3)
    with pytest.raises(ValueError, match='多个实例'):
        client.confirmed_serial(2)
    del snapshot['3']
    snapshot['2']['adb_port'] = 16449
    with pytest.raises(ValueError, match='变化'):
        client.verify_serial(2, '127.0.0.1:16448')


def test_connect_is_bounded_pinned_and_cancellable(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    client.adb_exe = Path('fake-adb.exe')
    calls = []
    def run(cmd, **kw):
        calls.append((cmd, kw['timeout']))
        return subprocess.CompletedProcess(cmd, 0, 'List of devices\nwrong-address device\n', '')
    monkeypatch.setattr('src.mvp.mumu_client.run_client', run)
    stop = Mock()
    stop.is_set.return_value = False
    stop.wait.return_value = False
    assert client.connect_adb(2, serial='confirmed', stop_event=stop) is None
    assert len(calls) == 10 and all(0 < timeout <= 5 for _, timeout in calls)
    assert all(cmd[-1] == 'confirmed' for cmd, _ in calls if cmd[1] == 'connect')
    stop.is_set.return_value = True
    with pytest.raises(InterruptedError):
        client.connect_adb(2, serial='confirmed', stop_event=stop)
    assert len(calls) == 10


def test_cold_manager_boot_requires_installed_instance_then_live_confirmation(tmp_path, monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    client.manager_exe = tmp_path / 'nx_main' / 'MuMuManager.exe'
    installed = tmp_path / 'vms' / 'MuMuPlayer-15.0-2' / 'configs'
    installed.mkdir(parents=True)
    (installed / 'vm_config.json').write_text('{}')
    snapshot = {'2': {'index': 2, 'is_android_started': False}}
    query = Mock(side_effect=[subprocess.TimeoutExpired('info', 5), snapshot])
    monkeypatch.setattr(client, 'get_all_players', query)
    boot = Mock(return_value=True)
    monkeypatch.setattr(client, 'ensure_main_process_running', boot)
    assert client.require_instance(2, prepare_main=True) == snapshot['2']
    assert boot.call_count == 1
    query.side_effect = subprocess.TimeoutExpired('info', 5)
    with pytest.raises(ValueError, match='配置'):
        client.require_instance(3, prepare_main=True)
    assert boot.call_count == 1
    with pytest.raises(subprocess.TimeoutExpired):
        client.require_instance(2)
    assert boot.call_count == 1


def test_launch_timeout_and_shutdown_cancel_are_bounded(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    client.manager_exe = Path('synthetic-manager.exe')
    monkeypatch.setattr(client, 'ensure_main_process_running', lambda **kwargs: True)
    timeouts = []
    def hung_command(args, **kwargs):
        timeouts.append(kwargs['timeout'])
        raise subprocess.TimeoutExpired(args, kwargs['timeout'])
    monkeypatch.setattr('src.mvp.mumu_client.run_client', hung_command)
    assert client.launch_player(1) is False
    assert len(timeouts) == 1 and 0 < timeouts[0] <= 10

    stop = threading.Event()
    stop.set()
    assert client.launch_player(1, stop_event=stop) is False
    assert len(timeouts) == 1


def test_launch_cancel_during_retry_does_not_send_another_command(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    stop = threading.Event()
    monkeypatch.setattr(client, 'ensure_main_process_running', lambda **kwargs: True)
    monkeypatch.setattr(client, 'is_android_started', lambda *args, **kwargs: False)
    commands = []
    def launch(*args, **kwargs):
        commands.append(args)
        stop.set()
        return '{"errcode":-503}'
    monkeypatch.setattr(client, '_run_manager', launch)
    assert client.launch_player(1, stop_event=stop) is False
    assert len(commands) == 1


def test_launch_request_timeout_checks_actual_android_state(monkeypatch):
    client = MuMuClient.__new__(MuMuClient)
    monkeypatch.setattr(client, 'ensure_main_process_running', lambda **kw: True)
    states = iter([False, True])
    monkeypatch.setattr(client, 'is_android_started', lambda *a, **kw: next(states))
    launch = MagicMock(side_effect=subprocess.TimeoutExpired('launch', 5))
    monkeypatch.setattr(client, '_run_manager', launch)
    assert client.launch_player(2)
    assert launch.call_count == 1


@pytest.mark.parametrize('accept_on,expected_elapsed', [(1, 85), (6, 120)])
def test_launch_uses_remaining_budget_for_overall_deadline(monkeypatch, accept_on, expected_elapsed):
    client = MuMuClient.__new__(MuMuClient)
    now = [0.0]
    monkeypatch.setattr('src.mvp.mumu_client.time.monotonic', lambda: now[0])
    def prepare(**kwargs):
        now[0] += 15
        return True
    monkeypatch.setattr(client, 'ensure_main_process_running', prepare)
    stop = MagicMock()
    stop.is_set.return_value = False
    def wait(seconds):
        now[0] += seconds
        return False
    stop.wait.side_effect = wait
    calls = []
    def online(*args, **kwargs):
        if not calls or len(calls) == accept_on:
            now[0] += kwargs['timeout']
        return False
    monkeypatch.setattr(client, 'is_android_started', online)
    def launch(*args, **kwargs):
        calls.append(kwargs['timeout'])
        now[0] += kwargs['timeout']
        return '{"errcode":0}' if len(calls) == accept_on else '{"errcode":-503}'
    monkeypatch.setattr(client, '_run_manager', launch)
    assert not client.launch_player(1, stop_event=stop)
    assert len(calls) == accept_on and all(0 < t <= 10 for t in calls)
    assert now[0] == expected_elapsed


def test_shutdown_player_waits_for_offline_handles_timeout_and_never_touches_main(fake_client):
    stop = threading.Event()
    infos = iter([
        {"is_android_started": True, "is_process_started": True},
        {"is_android_started": False, "is_process_started": True},
        {"is_android_started": False, "is_process_started": False},
    ])
    commands = []

    def run_mgr(*args, **kwargs):
        commands.append(args)
        return '{"errcode": 0}'

    with patch.object(fake_client, "get_player_info", side_effect=lambda *a, **kw: next(infos)), \
         patch.object(fake_client, "_run_manager", side_effect=run_mgr), \
         patch.object(stop, "wait", return_value=False):
        assert fake_client.shutdown_player(2, timeout_sec=10, stop_event=stop) is True
    assert commands == [("control", "-v", "2", "shutdown")]

    # 已处于完全离线状态时直接返回 True，不发多余关机命令。
    with patch.object(fake_client, "get_player_info", return_value={"is_android_started": False, "is_process_started": False}), \
         patch.object(fake_client, "_run_manager") as mgr:
        assert fake_client.shutdown_player(2, timeout_sec=10) is True
        mgr.assert_not_called()

    # 停服取消或关机接口报错均返回 False。
    stop.set()
    with patch.object(fake_client, "_run_manager") as mgr:
        assert fake_client.shutdown_player(2, timeout_sec=10, stop_event=stop) is False
        mgr.assert_not_called()

    with patch.object(fake_client, "get_player_info", return_value={"is_android_started": True, "is_process_started": True}), \
         patch.object(fake_client, "_run_manager", return_value='{"errcode": -1}'):
        assert fake_client.shutdown_player(2, timeout_sec=5) is False

    # 关机命令非零退出（check=True 抛 RuntimeError）返回 False。
    with patch.object(fake_client, "get_player_info", return_value={"is_android_started": True, "is_process_started": True}), \
         patch.object(fake_client, "_run_manager", side_effect=RuntimeError("exit 1")) as mgr:
        assert fake_client.shutdown_player(2, timeout_sec=5) is False
        assert mgr.call_args.kwargs.get("check") is True

    # get_player_info 返回空字典（解析失败或异常响应缺键）绝不可误判为已关机，超时应返回 False。
    now_mono = [100.0]

    def fake_wait(sec):
        now_mono[0] += sec
        return False

    stop_timeout = threading.Event()
    with patch("src.mvp.mumu_client.time.monotonic", side_effect=lambda: now_mono[0]), \
         patch.object(fake_client, "get_player_info", return_value={}), \
         patch.object(fake_client, "_run_manager", return_value='{"errcode": 0}'), \
         patch.object(stop_timeout, "wait", side_effect=fake_wait):
        assert fake_client.shutdown_player(2, timeout_sec=3.0, stop_event=stop_timeout) is False

    # 持续在线直至超限时返回 False。
    now_mono[0] = 200.0
    with patch("src.mvp.mumu_client.time.monotonic", side_effect=lambda: now_mono[0]), \
         patch.object(fake_client, "get_player_info", return_value={"is_android_started": True, "is_process_started": True}), \
         patch.object(fake_client, "_run_manager", return_value='{"errcode": 0}'), \
         patch.object(stop_timeout, "wait", side_effect=fake_wait):
        assert fake_client.shutdown_player(2, timeout_sec=3.0, stop_event=stop_timeout) is False
