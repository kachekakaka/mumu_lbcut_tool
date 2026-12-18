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


def test_get_mumu_install_path_caches_registry_lookup(monkeypatch, tmp_path):
    from src.mvp import config
    monkeypatch.delenv("MUMU_HOME", raising=False)
    calls = 0
    fake_dir = tmp_path / "mumu"
    fake_dir.mkdir()

    def fake_open_key(*args, **kwargs):
        nonlocal calls
        calls += 1
        raise OSError("no registry")

    monkeypatch.setattr(config.winreg, "OpenKey", fake_open_key)
    monkeypatch.setattr(config, "_MUMU_INSTALL_CACHE", None, raising=False)
    monkeypatch.setenv("MUMU_HOME", str(fake_dir))
    assert config.get_mumu_install_path() == fake_dir.resolve()
    monkeypatch.delenv("MUMU_HOME")
    config.get_mumu_install_path()
    config.get_mumu_install_path()
    assert calls <= 4  # 仅首次未命中环境变量时查询一次注册表（最多 4 个根键）
