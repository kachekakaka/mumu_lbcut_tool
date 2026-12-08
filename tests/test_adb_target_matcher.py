"""测试 ADB 严格精确匹配与命令计时统计（隔离宿主机真实 MuMu 安装路径）。"""
from unittest.mock import MagicMock, patch
import pytest

from src.worker.adb_client import AdbDeviceClient


@pytest.fixture
def fake_adb(tmp_path):
    exe = tmp_path / "adb.exe"
    exe.write_text("fake", encoding="utf-8")
    return exe


def test_connect_adb_strictly_rejects_other_devices(fake_adb):
    """目标设备离线、仅有其他在线设备时，不串绑到非目标设备。"""
    mock_devices_output = (
        "List of devices attached\n"
        "127.0.0.1:16480\tdevice\n"
    )
    client = AdbDeviceClient(serial="127.0.0.1:16448", adb_exe=fake_adb)

    with patch("src.worker.adb_client.run_command") as mock_run:
        mock_run.return_value = MagicMock(exit_code=0, stdout=mock_devices_output, stderr="")
        assert client.is_device_ready() is False
        assert client.ensure_connected(timeout=2.0) is False
        assert client.current_serial == "127.0.0.1:16448"


def test_adb_commands_always_include_serial(fake_adb):
    """所有由 AdbDeviceClient 发送的 adb 命令必须严格携带 -s <exact_serial>。"""
    client = AdbDeviceClient(serial="127.0.0.1:16384", adb_exe=fake_adb)

    with patch("src.worker.adb_client.run_command") as mock_run:
        mock_run.return_value = MagicMock(exit_code=0, stdout="device\n", stderr="")
        client.run_adb("shell", "getprop", "ro.build.version.release")

        call_args = mock_run.call_args[0][0]
        assert "-s" in call_args
        s_index = call_args.index("-s")
        assert call_args[s_index + 1] == "127.0.0.1:16384"


def test_adb_client_reports_command_timing_by_category_and_can_reset(fake_adb):
    client = AdbDeviceClient(serial="127.0.0.1:16448", adb_exe=fake_adb)
    with patch("src.worker.adb_client.run_command") as mock_run:
        mock_run.return_value = MagicMock(exit_code=0, stdout="ok", stderr="")
        client.run_adb("shell", "dumpsys", "activity", "activities")
        client.run_adb("shell", "input", "tap", "10", "20")
    snapshot = client.metrics_snapshot()
    assert snapshot["commands"]["activity_probe"]["count"] == 1
    assert snapshot["commands"]["tap"]["count"] == 1
    assert snapshot["commands"]["activity_probe"]["total_ms"] >= 0
    client.reset_metrics()
    assert client.metrics_snapshot() == {"commands": {}, "slow_commands": []}
