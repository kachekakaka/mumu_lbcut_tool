"""低优先级独立收尾子进程及其生命周期。子进程不持有数据库。"""
from contextlib import ExitStack, contextmanager
import ctypes
import json
import logging
import os
from pathlib import Path
import queue
import subprocess
import sys
import threading
import time

import psutil

from src.mvp.windows_job import WindowsJob, close_process_handle
from .space import error_code, format_exception_detail, sanitize_error_detail

logger = logging.getLogger(__name__)
PROBE_OPTIONS = {"probesize": str(4 * 1024 * 1024), "analyzeduration": "3000000"}
STDERR_TAIL_BYTES = 4096


def _lower_priority():
    if os.name == "nt":
        api = ctypes.WinDLL("kernel32", use_last_error=True)
        api.GetCurrentProcess.restype = ctypes.c_void_p
        api.SetPriorityClass.argtypes = [ctypes.c_void_p, ctypes.c_uint]
        if not api.SetPriorityClass(api.GetCurrentProcess(), subprocess.BELOW_NORMAL_PRIORITY_CLASS):
            raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.nice(10)


@contextmanager
def global_lock(waiting=None):
    override = os.environ.get("MUMU_ORIGIN_LOCK_DIR")
    directory = Path(override) if override else Path(os.environ["LOCALAPPDATA"]) / "MuMuLBCut"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "origin-finalizer.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt
            import errno
            heartbeat = time.monotonic() + 10
            while True:
                try:
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EAGAIN):
                        raise
                    if waiting and time.monotonic() >= heartbeat:
                        waiting()
                        heartbeat = time.monotonic() + 10
                    time.sleep(.2)
        else:
            import fcntl
            fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _send(**data):
    print(json.dumps(data, ensure_ascii=True, separators=(",", ":")), flush=True)


def _self_check(av, tools):
    """用随包工具合成短双轨样本，核实内存开流、无损封装和回读的每个包。"""
    from io import BytesIO

    sample = subprocess.run([
        tools.ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "color=s=64x64:r=5:d=1",
        "-f", "lavfi", "-i", "sine=duration=1", "-threads", "1", "-c:v", "libx264",
        "-bf", "0", "-c:a", "aac", "-f", "flv", "pipe:1",
    ], capture_output=True, check=True, timeout=15).stdout
    before = {"video": [], "audio": []}
    after = {"video": [], "audio": []}
    output = BytesIO()
    with av.open(BytesIO(sample)) as source, av.open(output, "w", format="mp4") as dest:
        streams = {s.type: dest.add_stream(template=s) for s in source.streams}
        for packet in source.demux():
            if packet.size:
                kind = packet.stream.type
                before[kind].append(bytes(packet))
                packet.stream = streams[kind]
                dest.mux(packet)
    output.seek(0)
    with av.open(output) as check:
        for packet in check.demux():
            if packet.size:
                after[packet.stream.type].append(bytes(packet))
    if not all(before.values()) or before != after:
        raise ValueError("自检双轨包不一致")
    return dict(version=av.__version__, video=len(after["video"]), audio=len(after["audio"]),
                isolated=bool(sys.flags.isolated), location=av.__file__)


def execute(manifest):
    _lower_priority()
    _send(stage="waiting")
    with global_lock(lambda: _send(stage="waiting")), ExitStack() as stack:
        _send(stage="locked")
        import av
        from src.mvp.dep_manager import DependencyManager
        from . import timeline
        from .segments import source_guard
        if manifest is None:
            return _self_check(av, DependencyManager().get_media_tools())
        data = json.loads(manifest.read_bytes())
        last = time.monotonic()

        def pulse(stage=None):
            nonlocal last
            now = time.monotonic()
            if stage or now - last >= 10:
                _send(stage=stage or "packets")
                last = now

        paths = []
        for entry in data["sources"]:
            path = Path(entry["path"])
            stack.enter_context(source_guard(path, entry["identity"]))
            paths.append(path)
        if data.get("probe"):
            results = []
            for path in paths:
                pulse("probe")
                try:
                    with av.open(str(path), container_options=PROBE_OPTIONS) as source:
                        results.append(dict(signature=timeline.signature(source)))
                except Exception as exc:
                    results.append(dict(error=error_code(exc), detail=format_exception_detail(exc)))
            return dict(signatures=results)
        tools = DependencyManager().get_media_tools()
        if data.get("kind") == "simulator":
            return timeline.finalize_simulator(av, tools, paths, manifest.parent, pulse)
        return timeline.finalize(av, tools, paths, manifest.parent, pulse)


def _main():
    # 主控先纳入 Job，再通过管道放行，消除早于 assign 派生孙进程的窗口。
    if sys.stdin.buffer.readline(8) != b"go\n":
        return 2
    try:
        result = execute(None if sys.argv[1] == "--self-check" else Path(sys.argv[1]))
        _send(result=result)
        return 0
    except Exception as exc:
        from src.orchestrator.upload_platform import BridgeError
        code = "raw_identity_invalid" if isinstance(exc, BridgeError) else error_code(exc)
        _send(error=code, detail=format_exception_detail(exc))
        return 1


class ProcessFailure(Exception):
    def __init__(self, code, detail=""):
        self.code, self.detail = code, detail
        super().__init__(code)


def _summarize_stderr(tail_bytes, *, limit=220):
    if not tail_bytes:
        return ""
    lines = [line.strip() for line in tail_bytes.decode("utf-8", "replace").splitlines() if line.strip()]
    if not lines:
        return ""
    last = sanitize_error_detail(lines[-1], limit=limit)
    if len(lines) >= 2 and len(last) < limit // 2:
        prev = sanitize_error_detail(lines[-2], limit=max(24, limit - len(last) - 4))
        if prev:
            return sanitize_error_detail(f"{prev} | {last}", limit=limit)
    return last


def run_process(manifest, *, progress=None, check_cancel=None, idle=300, hard=1800, command=None, cwd=None):
    """在收尾线程调用。只在确认 Job 整棵进程树已退出后交还工作目录。"""
    cmd = command or [sys.executable, "-B", "-X", "utf8", "-m", "src.origin_stream.finalizer_process", str(manifest)]
    job = WindowsJob()
    proc = None
    assigned = False
    messages = queue.Queue()
    stderr_tail = bytearray()
    stderr_lock = threading.Lock()
    start = last = time.monotonic()
    reader = None
    stderr_reader = None

    def receive():
        try:
            for line in proc.stdout:
                messages.put(line)
        finally:
            messages.put(None)

    def receive_stderr():
        read_chunk = getattr(proc.stderr, "read1", proc.stderr.read)
        try:
            while True:
                chunk = read_chunk(1024)
                if not chunk:
                    break
                with stderr_lock:
                    stderr_tail.extend(chunk)
                    if len(stderr_tail) > STDERR_TAIL_BYTES:
                        del stderr_tail[:-STDERR_TAIL_BYTES]
        except OSError:
            pass

    def stderr_summary(wait_reader=False):
        if wait_reader and stderr_reader is not None:
            stderr_reader.join(timeout=1)
        with stderr_lock:
            raw = bytes(stderr_tail)
        return _summarize_stderr(raw)

    try:
        from src.mvp.dep_manager import export_verified_media_tools_env
        env = dict(os.environ)
        env.update(export_verified_media_tools_env())
        proc = subprocess.Popen(cmd, cwd=cwd or Path(__file__).resolve().parents[2], env=env,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
        job.assign(proc)
        assigned = True
        reader = threading.Thread(target=receive, daemon=True)
        stderr_reader = threading.Thread(target=receive_stderr, daemon=True)
        reader.start()
        stderr_reader.start()
        proc.stdin.write(b"go\n")
        proc.stdin.close()
        response = {}
        waiting = False
        while True:
            now = time.monotonic()
            if check_cancel:
                check_cancel()
            if waiting and now - last >= max(30, idle):
                raise ProcessFailure("io_error", "队列等待心跳超时")
            if not waiting and (now - start >= hard or now - last >= idle):
                summary = stderr_summary()
                if summary:
                    logger.warning("原始流收尾子进程超时强杀 stderr=%s", summary)
                raise ProcessFailure("timeout_killed", summary)
            try:
                line = messages.get(timeout=.1)
            except queue.Empty:
                continue
            if line is None:
                break
            response = json.loads(line)
            if "stage" in response:
                last = time.monotonic()
                waiting = response["stage"] == "waiting"
                if response["stage"] == "locked":
                    start = last
                if progress:
                    progress(response["stage"])
        if "error" in response:
            detail = sanitize_error_detail(response.get("detail", ""))
            summary = stderr_summary(wait_reader=True)
            if summary:
                logger.warning("原始流收尾子进程失败 code=%s detail=%s stderr=%s", response["error"], detail, summary)
            raise ProcessFailure(response["error"], detail or summary)
        rc = proc.wait(timeout=5)
        if rc or "result" not in response:
            summary = stderr_summary(wait_reader=True)
            if summary:
                logger.warning("原始流收尾子进程异常退出 rc=%s stderr=%s", rc, summary)
            detail = sanitize_error_detail(f"exit={rc}: {summary}" if summary else f"exit={rc}")
            raise ProcessFailure("finalizer_error", detail)
        return response["result"]
    finally:
        try:
            if proc is not None:
                if assigned and job.handle:
                    # Job 活跃计数归零与系统移除进程记录存在短暂间隔，回收后再交还目录。
                    tree = []
                    if proc.poll() is None:
                        try:
                            parent = psutil.Process(proc.pid)
                            tree = [parent, *parent.children(recursive=True)]
                        except psutil.NoSuchProcess:
                            pass
                    job.terminate_and_wait(timeout=5)
                    deadline = time.monotonic() + 5
                    while any(p.is_running() for p in tree):
                        if time.monotonic() >= deadline:
                            raise TimeoutError("收尾进程树回收未确认")
                        time.sleep(.02)
                elif proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=5)
                if reader:
                    reader.join(timeout=2)
                if stderr_reader:
                    stderr_reader.join(timeout=2)
                proc.stdin.close()
                proc.stdout.close()
                proc.stderr.close()
                close_process_handle(proc)
        finally:
            job.close()


if __name__ == "__main__":
    sys.exit(_main())
