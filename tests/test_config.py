"""配置模块单元测试（隔离宿主机真实 MuMu 安装路径）。"""
from src.mvp.config import DEV_DIR, REPO_ROOT, TOOLS_DIR, get_adb_exe, get_mumu_manager_exe


def test_paths_relative_to_repo():
    assert REPO_ROOT.exists()
    assert (REPO_ROOT / "src").exists()
    assert DEV_DIR.name == "mumu_lbcut_tool_dev"
    assert TOOLS_DIR == DEV_DIR / "tools"


def test_mumu_executables_resolved_from_mumu_home(tmp_path, monkeypatch):
    nx_main = tmp_path / "nx_main"
    nx_main.mkdir(parents=True)
    fake_manager = nx_main / "MuMuManager.exe"
    fake_adb = nx_main / "adb.exe"
    fake_manager.write_text("fake", encoding="utf-8")
    fake_adb.write_text("fake", encoding="utf-8")
    monkeypatch.setenv("MUMU_HOME", str(tmp_path))

    assert get_mumu_manager_exe() == fake_manager.resolve()
    assert get_adb_exe() == fake_adb.resolve()
