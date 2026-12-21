"""Windows 便携录播控制台的启动和自检入口。"""
import argparse
from contextlib import closing, contextmanager, nullcontext
import ctypes
from ctypes import wintypes
from importlib import import_module
import importlib.util
import json
import os
from pathlib import Path
import re
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import uuid


BUNDLE = Path(__file__).resolve().parent
WEB = BUNDLE / "app" / "web" / "dist"
DB_NAME = "orchestrator.sqlite3"


def _page_priority(value=None):
    # ProcessMemoryPriority 作用于当前进程的内存页，普通优先级为 5。
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    process = ctypes.c_void_p(-1)
    priority = wintypes.DWORD(value or 0)
    operation = kernel.GetProcessInformation if value is None else kernel.SetProcessInformation
    if not operation(process, 0, ctypes.byref(priority), ctypes.sizeof(priority)):
        raise ctypes.WinError(ctypes.get_last_error())
    return priority.value


def restore_console_priority():
    """计划任务可能让控制台数秒得不到调度。仅尝试恢复本进程的低优先级，失败仍可录制。"""
    import psutil

    process = psutil.Process()
    actual = []
    for name, operation, low, normal in (
        ("CPU", process.nice, (psutil.IDLE_PRIORITY_CLASS, psutil.BELOW_NORMAL_PRIORITY_CLASS),
         psutil.NORMAL_PRIORITY_CLASS),
        ("I/O", process.ionice, (psutil.IOPRIO_VERYLOW, psutil.IOPRIO_LOW), psutil.IOPRIO_NORMAL),
        ("内存页", _page_priority, (1, 2, 3, 4), 5),
    ):
        try:
            value = operation()
            if value in low:
                try:
                    operation(normal)
                except (OSError, psutil.Error) as exc:
                    print(f"{name} 优先级调整失败：{exc}", file=sys.stderr)
                value = operation()
                if value in low:
                    print(f"{name} 仍为低优先级，请检查计划任务设置。", file=sys.stderr)
            actual.append(f"{name}={int(value)}")
        except (OSError, AttributeError, psutil.Error) as exc:
            print(f"无法核实 {name} 优先级：{exc}", file=sys.stderr)
    print("控制台实际优先级 " + "，".join(actual), flush=True)


def choose_directory(title):
    """用 Windows 自带的文件夹选择器，返回用户选定的已有目录。"""
    class BrowseInfo(ctypes.Structure):
        _fields_ = [("hwndOwner", wintypes.HWND), ("pidlRoot", ctypes.c_void_p),
                    ("pszDisplayName", wintypes.LPWSTR), ("lpszTitle", wintypes.LPCWSTR),
                    ("ulFlags", wintypes.UINT), ("lpfn", ctypes.c_void_p),
                    ("lParam", wintypes.LPARAM), ("iImage", ctypes.c_int)]

    ole = ctypes.OleDLL("ole32")
    shell = ctypes.WinDLL("shell32")
    shell.SHBrowseForFolderW.argtypes = [ctypes.POINTER(BrowseInfo)]
    shell.SHBrowseForFolderW.restype = ctypes.c_void_p
    shell.SHGetPathFromIDListEx.argtypes = [ctypes.c_void_p, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD]
    free = ctypes.WinDLL("ole32").CoTaskMemFree
    free.argtypes = [ctypes.c_void_p]
    ole.OleInitialize(None)
    try:
        display = ctypes.create_unicode_buffer(260)
        info = BrowseInfo(pszDisplayName=ctypes.cast(display, wintypes.LPWSTR),
                          lpszTitle=title,
                          ulFlags=0x01 | 0x40 | 0x10)
        item = shell.SHBrowseForFolderW(ctypes.byref(info))
        if not item:
            return None
        try:
            path = ctypes.create_unicode_buffer(32768)
            if not shell.SHGetPathFromIDListEx(item, path, len(path), 0):
                raise ValueError("请选择磁盘上的文件夹")
            return Path(path.value)
        finally:
            free(item)
    finally:
        ctypes.WinDLL("ole32").OleUninitialize()


def check_tools():
    from src.mvp.config import detect_mumu_environment
    from src.mvp.dep_manager import DependencyManager
    env = detect_mumu_environment()
    if env.status == "invalid":
        raise FileNotFoundError(env.message)
    dep = DependencyManager()
    if env.status == "ready":
        scrcpy = dep.require_scrcpy()
        version = subprocess.run([str(scrcpy), "--version"], cwd=scrcpy.parent, timeout=10,
                                 capture_output=True, encoding="utf-8", errors="replace")
        if version.returncode or not re.match(r"scrcpy 5\.0\.1(?:\s|$)", version.stdout):
            raise ValueError(f"请重新解压完整的 scrcpy 5.0.1 及配套 DLL：{scrcpy}")
    else:
        print(env.message, flush=True)
    dep.get_media_tools()
    index = WEB / "index.html"
    if not index.is_file():
        raise FileNotFoundError(f"缺少控制台网页 {index}")
    assets = re.findall(r'(?:src|href)="(/?assets/[^"]+)"', index.read_text(encoding="utf-8"))
    if not assets:
        raise ValueError(f"网页入口缺少构建资源：{index}")
    for asset in assets:
        file = WEB / asset.lstrip("/")
        if not file.is_file():
            raise FileNotFoundError(f"缺少网页资源 {file}")
    return "ready" if env.status == "ready" else "bypass_only"


def check_origin_stream():
    from src.origin_stream.finalizer_process import ProcessFailure, run_process

    try:
        result = run_process("--self-check", idle=45, hard=60)
    except ProcessFailure as exc:
        raise RuntimeError(f"原始流子进程自检失败：{exc.code} {exc.detail}") from exc
    lock = (BUNDLE / "requirements-win311.lock").read_text(encoding="utf-8").splitlines()
    packages = (BUNDLE / "python/Lib/site-packages").resolve()
    if (not result["isolated"] or not Path(result["location"]).resolve().is_relative_to(packages)
            or f'av=={result["version"]}' not in lock):
        raise ValueError("请使用随包嵌入式 Python 和锁定的 PyAV 运行自检")
    if "av" in sys.modules:
        raise RuntimeError("主控进程意外加载 PyAV")
    print(f'PyAV {result["version"]} 独立子进程无损封装回读通过，'
          f'视频 {result["video"]} 包，音频 {result["audio"]} 包，主控未加载 PyAV。')


def atomic_settings(path, value):
    temporary = path.with_name("." + path.name + "-" + uuid.uuid4().hex)
    try:
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except OSError as exc:
        raise OSError(f"无法保存设置 {path}：{exc}") from exc
    finally:
        temporary.unlink(missing_ok=True)


def absolute_directory(path):
    value = Path(path)
    if not value.is_absolute() or value.drive.startswith("\\\\") or value.resolve() != value:
        raise ValueError(f"请选择直接指向本地目录的绝对路径：{path}")
    return value


def overlaps(path, *others):
    return any(path.is_relative_to(other) or other.is_relative_to(path) for other in others)


def probe_directory(path, *, hardlink=False):
    source = path / (".mumu-write-" + uuid.uuid4().hex)
    target = source.with_suffix(".link")
    created = linked = False
    try:
        with source.open("xb") as stream:
            created = True
            stream.write(b"\0")
        if hardlink:
            os.link(source, target)
            linked = True
            try:
                os.link(source, target)
            except FileExistsError:
                pass
            else:
                raise OSError("此卷无法保证无覆盖归档")
    except OSError as exc:
        raise OSError(f"无法在此目录写入或无覆盖归档 {path}：{exc}") from exc
    finally:
        if linked:
            target.unlink()
        if created:
            source.unlink()


def read_settings(path):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(value, dict):
            raise ValueError("需要 JSON 对象")
        return value
    except (ValueError, OSError) as exc:
        raise ValueError(f"请恢复原设置文件 {path}：{exc}") from exc


def choose_workspace(default):
    answer = ctypes.WinDLL("user32").MessageBoxW(
        None, f"使用默认工作目录？\n{default}\n\n是：使用默认目录\n否：选择其他目录",
        "MuMu 工作目录", 0x23)
    if answer == 6:
        return default
    if answer == 7:
        return choose_directory("选择 MuMu 工作目录")
    return None


def workspace_for(bundle, home, recordings_override=None):
    from src.orchestrator.storage import SCHEMA_VERSION, Store
    pointer = bundle / "workspace.json"
    if pointer.is_symlink():
        raise ValueError(f"工作目录指针必须在启动器旁：{pointer}")
    saved_pointer = pointer.exists()
    default = bundle.parent / "mumu_lbcut_tool_dev"
    if saved_pointer:
        saved = read_settings(pointer)
        if set(saved) != {"dataDirectory"} or not isinstance(saved["dataDirectory"], str):
            raise ValueError(f"工作目录指针损坏，请恢复 {pointer}")
        try:
            workspace = absolute_directory(saved["dataDirectory"])
        except ValueError as exc:
            raise ValueError(f"工作目录指针损坏 {pointer}：{exc}") from exc
        if not workspace.is_dir():
            raise FileNotFoundError(f"原工作目录不可用，请连接原磁盘：{workspace}")
    else:
        workspace = choose_workspace(default)
        if workspace is None:
            return None
        workspace = absolute_directory(workspace)
        probe_directory(bundle)
    if overlaps(workspace, bundle, home):
        raise ValueError(f"工作目录和程序或本机启动锁目录重叠：{workspace}")
    data = absolute_directory(workspace / "runtime-console-unified")
    upload = absolute_directory(workspace / "upload-platform")
    settings = data / "settings.json"
    db = data / DB_NAME
    existing = saved_pointer or data.exists()
    if existing and (settings.resolve() != settings or db.resolve() != db):
        raise ValueError(f"原调度设置或数据库指向其他位置：{settings}，{db}")
    values = read_settings(settings) if existing else {}
    if existing:
        if not isinstance(values.get("recordings"), str):
            raise ValueError(f"原设置缺少录像路径，请恢复 {settings}")
        if not db.is_file() or not db.stat().st_size:
            raise FileNotFoundError(f"原调度数据库丢失，请恢复 {db}")
        try:
            with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
                version = conn.execute("PRAGMA user_version").fetchone()[0]
                tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if version != SCHEMA_VERSION or not {"jobs", "targets", "segments"}.issubset(tables):
                raise ValueError(f"要求 v{SCHEMA_VERSION} 的调度数据库")
        except (ValueError, sqlite3.Error) as exc:
            raise ValueError(f"原调度数据库不可用 {db}：{exc}") from exc
    path = absolute_directory(recordings_override or values.get("recordings") or workspace / "recordings")
    if overlaps(path, bundle, data, upload, home):
        raise ValueError(f"录像根与程序、录播或上传数据目录重叠：{path}")
    workspace.mkdir(parents=True, exist_ok=True)
    if path == workspace / "recordings" and not existing:
        path.mkdir(exist_ok=True)
    if not path.is_dir():
        raise FileNotFoundError(f"录像目录不可用，请连接磁盘或检查设置：{path}")
    probe_directory(workspace)
    probe_directory(path, hardlink=True)
    if not existing:
        # 设置与首个数据库一同就位，保留已存在的数据目录。
        with tempfile.TemporaryDirectory(dir=workspace) as tmp:
            stage = Path(tmp) / "data"
            Store(stage / DB_NAME).close()
            atomic_settings(stage / "settings.json", {"recordings": str(path)})
            stage.rename(data)
    else:
        probe_directory(data)
        if str(path) != values["recordings"]:
            atomic_settings(settings, {**values, "recordings": str(path)})
    if not saved_pointer:
        atomic_settings(pointer, {"dataDirectory": str(workspace)})
    return data, upload, path


def upload_control(action, bundle, data, expected):
    args = [str(bundle / "runtime/python.exe"), "-B", "-X", "utf8", "-m",
            "upload_platform.portable_control", action, "--bundle", str(bundle), "--data-dir", str(data)]
    if expected is not None:
        args += ["--expected-deployment", expected]
    env = {key: value for key, value in os.environ.items() if not key.upper().startswith("PYTHON")}
    proc = subprocess.run(args, cwd=bundle, env=env, creationflags=subprocess.CREATE_NO_WINDOW,
                          stdin=subprocess.DEVNULL, capture_output=True, encoding="utf-8")
    try:
        result = json.loads(proc.stdout)
    except ValueError as exc:
        raise RuntimeError(f"上传后台未返回 JSON（退出码 {proc.returncode}）：{proc.stderr.strip()}") from exc
    if not isinstance(result, dict) or result.get("version") != 1:
        raise ValueError("无法识别上传后台的命令回执")
    if proc.returncode or result.get("ok") is not True:
        log = result.get("control_log") or result.get("log_dir")
        raise RuntimeError(f"{result.get('message') or '上传命令失败'}（退出码 {proc.returncode}）"
                           + (f"\n命令日志：{log}" if log else ""))
    deployment = result.get("deployment_id")
    if (not isinstance(deployment, str) or str(uuid.UUID(deployment, version=4)) != deployment
            or (expected is not None and expected != deployment) or Path(result.get("data_dir") or "") != data):
        raise ValueError("上传后台回执与当前工作区或部署编号不符")
    statuses = ("started", "reused", "repaired") if action == "start" else ("stopped", "already_stopped")
    if result.get("status") not in statuses:
        raise ValueError("无法确认上传后台的启停状态")
    return result


@contextmanager
def defer_console_stop():
    """让无窗口子进程完成启停和回执交接，再处理终端退出请求。"""
    requested = []
    previous = {}
    try:
        for sig in (signal.SIGINT, signal.SIGBREAK):
            previous[sig] = signal.signal(sig, lambda signum, frame: requested.append(signum))
        yield requested
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


@contextmanager
def upload_session(bundle, data, settings):
    lock = threading.Lock()
    closing = False
    first_deployment = None
    owned = None

    def start():
        nonlocal first_deployment, owned
        if not lock.acquire(blocking=False):
            raise RuntimeError("上传后台正在启停，请稍后重试")
        try:
            if closing:
                raise RuntimeError("整合包正在退出")
            values = read_settings(settings)
            expected = values.get("upload_deployment")
            if expected is not None and (not isinstance(expected, str) or str(uuid.UUID(expected, version=4)) != expected):
                raise ValueError(f"上传部署编号损坏，请恢复 {settings}")
            if first_deployment and expected is not None and expected != first_deployment:
                raise ValueError(f"工作区上传绑定已变更，请核对 {settings}")
            result = upload_control("start", bundle, data, expected or first_deployment)
            deployment = result["deployment_id"]
            if first_deployment is None:
                if result["status"] == "started":
                    if sorted(result.get("started_roles", [])) != ["server", "worker"]:
                        raise ValueError("上传后台回执未确认本次启动了两个进程")
                    owned = deployment
                first_deployment = deployment
            if expected is None:
                atomic_settings(settings, {**values, "upload_deployment": deployment})
            return result["message"]
        finally:
            lock.release()

    try:
        with defer_console_stop() as interrupted:
            try:
                print(start(), flush=True)
            except (OSError, RuntimeError, ValueError, TypeError) as exc:
                print(f"上传平台暂不可用：{exc}", file=sys.stderr, flush=True)
        if interrupted:
            raise KeyboardInterrupt
        yield start
    finally:
        with defer_console_stop(), lock:
            closing = True
            if owned is not None:
                print("正在等待本次启动的上传后台收尾…", flush=True)
                result = upload_control("stop", bundle, data, owned)
                print(result["message"], flush=True)


def main():
    parser = argparse.ArgumentParser(description="MuMu 便携录播")
    parser.add_argument("action", choices=("check", "start"))
    parser.add_argument("--combined", action="store_true")
    parser.add_argument("--recordings-dir", type=Path, help="专用录像根，需要已存在的绝对路径")
    parser.add_argument("--segment-duration", type=int, default=1800, help="每片秒数，默认 1800")
    args = parser.parse_args()
    if args.segment_duration < 1:
        parser.error("每片秒数必须为正数")
    try:
        # 固定单线程 BLAS/OpenMP，避免主控自检或后续子进程导入 NumPy 时预分配大块提交内存。
        os.environ["OPENBLAS_NUM_THREADS"] = "1"
        os.environ["OMP_NUM_THREADS"] = "1"
        # 生产独立进程进入前未加载 numpy；记录初态以兼容同进程单测夹具，同时拦截 start 路径新增导入。
        had_numpy = "numpy" in sys.modules
        mumu_mode = check_tools()
        from src.orchestrator.cli import main as run
        from src.orchestrator.scheduler import HostLease
        from src.orchestrator import server
        for module in ("src.orchestrator.room_query_process", "httpx", "yaml"):
            import_module(module)
        worker_modules = ("src.worker.cli", "numpy", "PIL.Image")
        if args.action == "check":
            for module in worker_modules:
                import_module(module)
            check_origin_stream()
            if mumu_mode == "bypass_only":
                print(f"环境自检通过（无模拟器运行态）。控制台 {server.SERVICE_VERSION}，原始流、伴随采集、媒体工具和网页就绪。")
            else:
                print(f"环境自检通过。控制台 {server.SERVICE_VERSION}，采集工具和网页就绪。")
            return 0
        for module in worker_modules:
            if importlib.util.find_spec(module) is None:
                raise ModuleNotFoundError(f"缺少依赖模块：{module}")
        if not had_numpy and "numpy" in sys.modules:
            raise RuntimeError("主控进程意外加载 numpy")
        home = Path(os.environ["LOCALAPPDATA"]).resolve() / "MuMuLBCut"
        bundle = BUNDLE.parent if args.combined or (
            BUNDLE.name == "录播" and (BUNDLE.parent / "启动MuMu.cmd").is_file()) else BUNDLE
        if overlaps(home, bundle):
            raise ValueError(f"本机启动锁目录与解压目录重叠，请另选解压位置：{home}")
        with closing(HostLease(home / "portable.lock")):
            workspace = workspace_for(bundle, home, args.recordings_dir)
            if workspace is None:
                print("已取消选择工作目录。")
                return 0
            data, upload, output = workspace
            # 新子进程会继承计划任务的降权，须在首次启动上传后台前恢复自身。
            restore_console_priority()
            session = upload_session(bundle / "上传", upload, data / "settings.json") if args.combined else nullcontext()
            with session as retry_upload:
                os.environ["MUMU_LBCUT_INSTANCE_LOCK_DIR"] = str(home / "instance-locks")
                print(f"录像目录 {output}\n运行数据 {data}\n"
                      "控制台 http://127.0.0.1:8000/\n按 Ctrl+C 平滑停止，等待尾片保存。", flush=True)
                return run(["run", "--data-dir", str(data), "--output-dir", str(output),
                            "--static-root", str(WEB), "--open-browser", "--require-local-tools",
                            "--segment-duration", str(args.segment_duration)], retry_upload=retry_upload)
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, RuntimeError, KeyError, ImportError, subprocess.SubprocessError) as exc:
        print(f"运行或收尾失败：{exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
