"""MVP 核心配置与路径解析模块。"""
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
import os
import winreg

# 仓库根目录
REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# 仓外工作目录（遵循 README.md 约定）
DEV_DIR = REPO_ROOT.parent / "mumu_lbcut_tool_dev"
TOOLS_DIR = DEV_DIR / "tools"
SCRCPY_DIR = (TOOLS_DIR / "scrcpy").resolve()
FFMPEG_BUILD = "9.0.2-full_build-www.gyan.dev"
FFMPEG_DIR = (TOOLS_DIR / "ffmpeg-9.0.2-full_build").resolve()

_COMMON_MUMU_PATHS = (
    Path(r"D:\soft\MuMuPlayer"),
    Path(r"C:\Program Files\Netease\MuMuPlayer-12.0"),
    Path(r"C:\Program Files\MuMuPlayer"),
)
MUMU_RESOLVED_DIR_ENV = "MUMU_LBCUT_RESOLVED_MUMU_DIR"
_MUMU_INSTALL_CACHE: tuple[str | None, str | None, Path | None] | None = None


@dataclass(frozen=True)
class MumuEnvironment:
    """本机 MuMu 模拟器环境三态探测结果（严格区分未安装与安装损坏／路径配错）。"""
    status: Literal["ready", "not_installed", "invalid"]
    install_dir: Path | None
    manager_exe: Path | None
    adb_exe: Path | None
    message: str


def _is_valid_mumu_dir(path: Path) -> bool:
    return (
        path.is_dir()
        and (path / "nx_main" / "MuMuManager.exe").is_file()
        and (path / "nx_main" / "adb.exe").is_file()
    )


def export_resolved_mumu_dir_env(install_dir: Path | None = None) -> dict[str, str]:
    """导出父进程已确认的 MuMu 安装目录供子进程免扫注册表复用，不修改系统或当前进程环境。"""
    candidate: Path | None = None
    if install_dir is not None:
        candidate = Path(install_dir)
    else:
        env_raw = (os.environ.get("MUMU_HOME") or "").strip()
        if env_raw:
            candidate = Path(env_raw)
        elif _MUMU_INSTALL_CACHE is not None and _MUMU_INSTALL_CACHE[2] is not None:
            candidate = _MUMU_INSTALL_CACHE[2]
        else:
            hint_raw = (os.environ.get(MUMU_RESOLVED_DIR_ENV) or "").strip()
            if hint_raw:
                candidate = Path(hint_raw)
    if candidate is not None and _is_valid_mumu_dir(candidate):
        return {MUMU_RESOLVED_DIR_ENV: str(candidate.resolve())}
    return {}


def publish_resolved_mumu_dir_env(install_dir: Path | None = None) -> None:
    """将已确认的 MuMu 安装目录写入当前进程内部只读环境变量，供后续子进程继承。"""
    exported = export_resolved_mumu_dir_env(install_dir)
    if exported:
        os.environ.update(exported)


def get_mumu_install_path() -> Path | None:
    """自动获取或探测 MuMu 模拟器安装路径，保证返回绝对路径。"""
    global _MUMU_INSTALL_CACHE
    env_path = (os.environ.get("MUMU_HOME") or "").strip() or None
    resolved_hint = (os.environ.get(MUMU_RESOLVED_DIR_ENV) or "").strip() or None
    if _MUMU_INSTALL_CACHE is not None and _MUMU_INSTALL_CACHE[:2] == (env_path, resolved_hint):
        cached = _MUMU_INSTALL_CACHE[2]
        if cached is None or cached.exists():
            return cached

    # 1. 优先读取环境变量（若显式设置了无效路径，不再静默回退到内部透传或系统探测）
    if env_path:
        if Path(env_path).is_dir():
            resolved = Path(env_path).resolve()
            _MUMU_INSTALL_CACHE = (env_path, resolved_hint, resolved)
            return resolved
        _MUMU_INSTALL_CACHE = (env_path, resolved_hint, None)
        return None

    # 2. 复用父进程通过内部只读环境变量透传的已核验目录，避免子进程重扫注册表
    if resolved_hint:
        hint_dir = Path(resolved_hint)
        if _is_valid_mumu_dir(hint_dir):
            resolved = hint_dir.resolve()
            _MUMU_INSTALL_CACHE = (env_path, resolved_hint, resolved)
            return resolved

    # 3. 查询 Windows 注册表
    reg_keys = [
        r"SOFTWARE\Microsoft\Windows\CurrentVersion\Uninstall",
        r"SOFTWARE\WOW6432Node\Microsoft\Windows\CurrentVersion\Uninstall",
    ]
    for root in (winreg.HKEY_LOCAL_MACHINE, winreg.HKEY_CURRENT_USER):
        for sub_key in reg_keys:
            try:
                with winreg.OpenKey(root, sub_key) as key:
                    for i in range(winreg.QueryInfoKey(key)[0]):
                        try:
                            sub_name = winreg.EnumKey(key, i)
                            with winreg.OpenKey(key, sub_name) as app_key:
                                display_name, _ = winreg.QueryValueEx(app_key, "DisplayName")
                                if "mumu" in str(display_name).lower():
                                    install_loc, _ = winreg.QueryValueEx(app_key, "InstallLocation")
                                    if install_loc and Path(install_loc).exists():
                                        resolved = Path(install_loc).resolve()
                                        _MUMU_INSTALL_CACHE = (env_path, resolved_hint, resolved)
                                        return resolved
                        except OSError:
                            continue
            except OSError:
                continue

    # 4. 常见默认路径兜底
    for path in _COMMON_MUMU_PATHS:
        if path.exists():
            resolved = path.resolve()
            _MUMU_INSTALL_CACHE = (env_path, resolved_hint, resolved)
            return resolved

    _MUMU_INSTALL_CACHE = (env_path, resolved_hint, None)
    return None


def detect_mumu_environment() -> MumuEnvironment:
    """区分 MuMu 就绪、未安装（无模拟器运行态）与安装损坏／MUMU_HOME 错配三态。"""
    env_raw = (os.environ.get("MUMU_HOME") or "").strip()
    if env_raw:
        env_dir = Path(env_raw)
        if not env_dir.is_dir():
            return MumuEnvironment(
                status="invalid",
                install_dir=None,
                manager_exe=None,
                adb_exe=None,
                message=f"MUMU_HOME 指向的 MuMu 安装目录不存在：{env_raw}",
            )
        install = env_dir.resolve()
    else:
        install = get_mumu_install_path()
        if not install:
            return MumuEnvironment(
                status="not_installed",
                install_dir=None,
                manager_exe=None,
                adb_exe=None,
                message="未检测到 MuMu 模拟器，当前以无模拟器运行态运行（仅支持原始流、伴随采集与上传平台）。",
            )

    manager = install / "nx_main" / "MuMuManager.exe"
    adb = install / "nx_main" / "adb.exe"
    missing = [p for p in (manager, adb) if not p.is_file()]
    if missing:
        return MumuEnvironment(
            status="invalid",
            install_dir=install,
            manager_exe=manager.resolve() if manager.is_file() else None,
            adb_exe=adb.resolve() if adb.is_file() else None,
            message=f"缺少 MuMu 文件 {missing[0]}",
        )
    return MumuEnvironment(
        status="ready",
        install_dir=install,
        manager_exe=manager.resolve(),
        adb_exe=adb.resolve(),
        message="",
    )


def get_mumu_manager_exe() -> Path | None:
    """获取 MuMuManager.exe 绝对路径。"""
    mumu_dir = get_mumu_install_path()
    if not mumu_dir:
        return None
    candidate = mumu_dir / "nx_main" / "MuMuManager.exe"
    if candidate.exists():
        return candidate.resolve()
    return None


def get_adb_exe() -> Path | None:
    """优先获取 MuMu 自带的 adb.exe 绝对路径，避免版本冲突。"""
    mumu_dir = get_mumu_install_path()
    if mumu_dir:
        candidate = mumu_dir / "nx_main" / "adb.exe"
        if candidate.exists():
            return candidate.resolve()
    return None
