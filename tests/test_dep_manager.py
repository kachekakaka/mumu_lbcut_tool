"""依赖管理模块单元测试。"""
import os
import subprocess
import sys
import time
import zipfile

import pytest
from src.mvp.dep_manager import DependencyManager
from src.mvp.config import SCRCPY_DIR


def test_adb_path_resolved_from_mumu_home(tmp_path, monkeypatch):
    nx_main = tmp_path / "nx_main"
    nx_main.mkdir(parents=True)
    fake_adb = nx_main / "adb.exe"
    fake_adb.write_text("fake", encoding="utf-8")
    monkeypatch.setenv("MUMU_HOME", str(tmp_path))

    manager = DependencyManager()
    assert manager.get_adb_path() == fake_adb.resolve()


def test_scrcpy_path_getter():
    manager = DependencyManager()
    assert manager.scrcpy_exe_path == SCRCPY_DIR / "scrcpy.exe"


INSTALLER = r'''
import os, sys, time
from pathlib import Path
from src.mvp.dep_manager import DependencyManager
root, mode = Path(sys.argv[1]), sys.argv[2]
manager = DependencyManager(root / 'scrcpy')
def archive():
    (root / ('download-' + str(os.getpid()))).touch()
    if mode == 'crash':
        os._exit(37)
    if mode == 'hold':
        until = time.monotonic() + 8
        while not (root / 'release').exists():
            if time.monotonic() > until:
                raise TimeoutError('安装锁测试未放行')
            time.sleep(.02)
    return (root / 'bundle.zip').as_uri()
manager._get_latest_win64_url = archive
assert manager.ensure_scrcpy() == manager.require_scrcpy()
'''


def write_bundle(root):
    with zipfile.ZipFile(root / 'bundle.zip', 'w') as archive:
        archive.writestr('package/scrcpy.exe', 'new-exe')
        archive.writestr('package/scrcpy-server', 'new-server')


@pytest.mark.parametrize('crash_first', [False, True])
def test_independent_installers_share_one_complete_bundle(tmp_path, crash_first):
    write_bundle(tmp_path)
    script = [sys.executable, '-c', INSTALLER, str(tmp_path)]
    first = subprocess.Popen([*script, 'crash' if crash_first else 'hold'])
    children = [first]
    try:
        until = time.monotonic() + 5
        while not list(tmp_path.glob('download-*')) and time.monotonic() < until:
            time.sleep(.02)
        assert len(list(tmp_path.glob('download-*'))) == 1
        if crash_first:
            assert first.wait(5) == 37
        second = subprocess.Popen([*script, 'join'])
        children.append(second)
        (tmp_path / 'release').touch()
        assert second.wait(10) == 0
        if not crash_first:
            assert first.wait(10) == 0
        assert len(list(tmp_path.glob('download-*'))) == (2 if crash_first else 1)
        manager = DependencyManager(tmp_path / 'scrcpy')
        assert manager.require_scrcpy().read_text() == 'new-exe'
        assert (manager.scrcpy_dir / 'scrcpy-server').read_text() == 'new-server'
    finally:
        (tmp_path / 'release').touch(exist_ok=True)
        for proc in children:
            if proc.poll() is None:
                proc.kill()
                proc.wait(5)


def test_scrcpy_requires_server_and_preserves_an_installation_in_use(tmp_path, monkeypatch):
    write_bundle(tmp_path)
    manager = DependencyManager(tmp_path / 'scrcpy')
    manager.scrcpy_dir.mkdir()
    manager.scrcpy_exe_path.write_text('existing')
    assert not manager.is_scrcpy_ready()
    download_calls = []
    monkeypatch.setattr(manager, '_get_latest_win64_url', lambda: download_calls.append(True) or (tmp_path / 'bundle.zip').as_uri())
    with pytest.raises(FileNotFoundError, match='scrcpy-server'):
        manager.require_scrcpy()
    assert not download_calls
    with pytest.raises(FileNotFoundError, match='scrcpy-server'):
        manager.ensure_scrcpy()
    server = manager.scrcpy_dir / 'scrcpy-server'
    server.write_text('original-server')
    monkeypatch.setattr('src.mvp.dep_manager.psutil.process_iter', lambda _attrs: [
        type('RunningScrcpy', (), {'pid': os.getpid(), 'info': {'exe': str(manager.scrcpy_exe_path)}})()
    ])
    with pytest.raises(PermissionError, match='正在使用'):
        manager.ensure_scrcpy(force_download=True)
    assert manager.require_scrcpy().read_text() == 'existing' and server.read_text() == 'original-server'


def test_media_tools_reused_across_child_process_and_invalidated_on_change(tmp_path):
    from pathlib import Path
    from src.mvp.dep_manager import MEDIA_TOOLS_ENV, export_verified_media_tools_env

    repo_root = str(Path(__file__).resolve().parents[1])
    parent_tools = DependencyManager().get_media_tools()
    exported = export_verified_media_tools_env()
    assert MEDIA_TOOLS_ENV in exported
    assert MEDIA_TOOLS_ENV not in os.environ

    # 1. 子进程继承内部只读环境变量后，指纹命中必须直接复用、零次调用 -version。
    hit_script = """import json
from src.mvp import dep_manager
def forbid(*a, **kw):
    raise AssertionError("不应重新执行 -version")
dep_manager.run_client = forbid
tools = dep_manager.DependencyManager().get_media_tools()
print(json.dumps({"ffmpeg": str(tools.ffmpeg), "ffprobe": str(tools.ffprobe)}))
"""
    hit_env = dict(os.environ, PYTHONPATH=repo_root, **exported)
    proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", hit_script],
        cwd=repo_root, env=hit_env, capture_output=True, text=True, timeout=20, check=True,
    )
    import json
    got = json.loads(proc.stdout.splitlines()[-1])
    assert got == {"ffmpeg": str(parent_tools.ffmpeg), "ffprobe": str(parent_tools.ffprobe)}

    # 2. 指纹不匹配或工具文件被替换时，子进程必须回退完整 -version 校验并使用 20 秒超时预算。
    fake_dir = tmp_path / "ffmpeg_bundle"
    (fake_dir / "bin").mkdir(parents=True)
    (fake_dir / "bin" / "ffmpeg.exe").write_bytes(b"v1")
    (fake_dir / "bin" / "ffprobe.exe").write_bytes(b"v1")
    stale_payload = json.dumps({
        "ffmpeg_dir": str(fake_dir.resolve()),
        "ffmpeg": str((fake_dir / "bin" / "ffmpeg.exe").resolve()),
        "ffprobe": str((fake_dir / "bin" / "ffprobe.exe").resolve()),
        "stamp": [1, 999, 1, 999],
    })
    miss_script = """import json, subprocess, sys
from pathlib import Path
from src.mvp import dep_manager
from src.mvp.config import FFMPEG_BUILD

seen_timeouts = []
def fake_run(cmd, *, timeout, **kw):
    seen_timeouts.append(timeout)
    name = Path(cmd[0]).stem
    out = f"{name} version {FFMPEG_BUILD} ok\\nbuilt with gcc\\nconfiguration: --enable-gpl\\n"
    return subprocess.CompletedProcess(cmd, 0, out, "")

dep_manager.run_client = fake_run
tools = dep_manager.DependencyManager(ffmpeg_dir=Path(sys.argv[1])).get_media_tools()
print(json.dumps({"timeouts": seen_timeouts, "ffmpeg": str(tools.ffmpeg)}))
"""
    miss_env = dict(os.environ, PYTHONPATH=repo_root, **{MEDIA_TOOLS_ENV: stale_payload})
    miss_proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", miss_script, str(fake_dir)],
        cwd=repo_root, env=miss_env, capture_output=True, text=True, timeout=20, check=True,
    )
    miss_info = json.loads(miss_proc.stdout.splitlines()[-1])
    assert miss_info["timeouts"] == [20, 20]
    assert Path(miss_info["ffmpeg"]) == (fake_dir / "bin" / "ffmpeg.exe").resolve()


def test_resolved_mumu_dir_env_reused_without_registry_scan_and_yields_to_mumu_home(tmp_path):
    import json
    from pathlib import Path
    from src.mvp.config import MUMU_RESOLVED_DIR_ENV, export_resolved_mumu_dir_env, detect_mumu_environment

    repo_root = str(Path(__file__).resolve().parents[1])
    fake_mumu = tmp_path / "MuMuPlayer"
    (fake_mumu / "nx_main").mkdir(parents=True)
    (fake_mumu / "nx_main" / "MuMuManager.exe").write_bytes(b"mgr")
    (fake_mumu / "nx_main" / "adb.exe").write_bytes(b"adb")

    # 1. 未设 MUMU_HOME 时命中内部只读目录变量，零注册表扫描直接 ready。
    child_script = """import json, winreg
from src.mvp import config
def forbid(*a, **kw):
    raise AssertionError("不应扫描 Windows 注册表")
winreg.OpenKey = forbid
env = config.detect_mumu_environment()
print(json.dumps({"status": env.status, "install_dir": str(env.install_dir) if env.install_dir else None}))
"""
    base_env = {k: v for k, v in os.environ.items() if k.upper() != "MUMU_HOME"}
    base_env["PYTHONPATH"] = repo_root
    base_env[MUMU_RESOLVED_DIR_ENV] = str(fake_mumu)
    hit = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", child_script],
        cwd=repo_root, env=base_env, capture_output=True, text=True, timeout=20, check=True,
    )
    assert json.loads(hit.stdout.splitlines()[-1]) == {
        "status": "ready",
        "install_dir": str(fake_mumu.resolve()),
    }

    # 2. 用户显式配置了无效 MUMU_HOME 时，必须优先报错 invalid，不能被内部变量掩盖。
    override_env = dict(base_env, MUMU_HOME=str(tmp_path / "missing_mumu"))
    invalid = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", child_script],
        cwd=repo_root, env=override_env, capture_output=True, text=True, timeout=20, check=True,
    )
    assert json.loads(invalid.stdout.splitlines()[-1])["status"] == "invalid"

    # 3. 导出函数仅在已就绪时导出，且不污染当前 os.environ。
    exported = export_resolved_mumu_dir_env(fake_mumu)
    assert exported == {MUMU_RESOLVED_DIR_ENV: str(fake_mumu.resolve())}
    assert MUMU_RESOLVED_DIR_ENV not in os.environ


def test_worker_handle_propagates_verified_tools_and_mumu_env(tmp_path, monkeypatch):
    from src.mvp.config import MUMU_RESOLVED_DIR_ENV
    from src.mvp.dep_manager import MEDIA_TOOLS_ENV
    from src.orchestrator.models import WorkerLaunchSpec
    from src.orchestrator.worker_process import WorkerProcessHandle

    fake_mumu = tmp_path / "MuMuPlayer"
    (fake_mumu / "nx_main").mkdir(parents=True)
    (fake_mumu / "nx_main" / "MuMuManager.exe").write_bytes(b"mgr")
    (fake_mumu / "nx_main" / "adb.exe").write_bytes(b"adb")

    DependencyManager().get_media_tools()
    monkeypatch.setenv("MUMU_HOME", str(fake_mumu))
    seen_env = {}

    def fake_popen(cmd, **kw):
        seen_env.update(kw["env"])
        raise RuntimeError("stop-before-spawn")

    monkeypatch.setattr("src.orchestrator.worker_process.subprocess.Popen", fake_popen)
    spec = WorkerLaunchSpec(vmindex=1, target="12345", output_dir=tmp_path / "rec")
    with pytest.raises(RuntimeError, match="stop-before-spawn"):
        WorkerProcessHandle(spec).start()
    assert MEDIA_TOOLS_ENV in seen_env
    assert seen_env.get(MUMU_RESOLVED_DIR_ENV) == str(fake_mumu.resolve())
    assert MEDIA_TOOLS_ENV not in os.environ
    assert MUMU_RESOLVED_DIR_ENV not in os.environ


def test_launcher_check_runs_media_version_only_once_across_self_check(tmp_path):
    import json
    from pathlib import Path

    repo_root = str(Path(__file__).resolve().parents[1])
    # 在隔离进程里运行 check_tools 后的 --self-check：验证父进程 publish 后，子进程不再重复调用 -version。
    script = """import json, os, sys
from pathlib import Path
from src.mvp import dep_manager
from src.origin_stream import finalizer_process

calls = []
orig_run_client = dep_manager.run_client
def counting_run_client(cmd, **kw):
    if cmd and Path(cmd[0]).stem.lower() in ("ffmpeg", "ffprobe") and "-version" in cmd:
        calls.append(Path(cmd[0]).name.lower())
    return orig_run_client(cmd, **kw)

dep_manager.run_client = counting_run_client
dep_manager._MEDIA_TOOLS_CACHE.clear()
os.environ.pop(dep_manager.MEDIA_TOOLS_ENV, None)
dep_manager.DependencyManager().get_media_tools()
dep_manager.publish_verified_media_tools_env()

# 让 --self-check 子进程通过 sitecustomize / inline 包裹拦截 run_client：一旦重跑 -version 立即失败。
child_code = '''import sys
from src.mvp import dep_manager
def forbid(*a, **kw):
    raise AssertionError("self-check 不应重复调用 -version")
dep_manager.run_client = forbid
from src.origin_stream import finalizer_process
sys.argv = ["finalizer_process", "--self-check"]
sys.exit(finalizer_process._main())
'''
os.environ["MUMU_ORIGIN_LOCK_DIR"] = sys.argv[1]
res = finalizer_process.run_process(
    "--self-check",
    command=[sys.executable, "-B", "-X", "utf8", "-c", child_code],
    idle=45,
    hard=60,
)
print(json.dumps({"parent_calls": calls, "video": res["video"], "audio": res["audio"]}))
"""
    proc = subprocess.run(
        [sys.executable, "-B", "-X", "utf8", "-c", script, str(tmp_path)],
        cwd=repo_root, env=dict(os.environ, PYTHONPATH=repo_root),
        capture_output=True, text=True, timeout=60, check=True,
    )
    info = json.loads(proc.stdout.splitlines()[-1])
    assert info["parent_calls"] == ["ffmpeg.exe", "ffprobe.exe"]
    assert info["video"] == 5 and info["audio"] > 0
