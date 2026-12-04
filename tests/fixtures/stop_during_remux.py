"""私有 Windows 控制台内发送真正的 Worker 停止信号。"""
from pathlib import Path
import signal
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from src.orchestrator.models import WorkerLaunchSpec
from src.orchestrator.worker_process import WorkerProcessHandle
from src.worker import segment_verifier


def save_in_worker(root, probe):
    signal.signal(signal.SIGBREAK, lambda *_: (root / "收到停止").touch())
    original = segment_verifier.run_command

    def real_time_remux(cmd, **kwargs):
        if "-end" in cmd:
            # 限制输入读取速度，保证投递信号时真实 FFmpeg 正在整理原片。
            index = cmd.index("-end")
            cmd = [*cmd[:index], "-re", *cmd[index:]]
        return original(cmd, **kwargs)

    segment_verifier.run_command = real_time_remux
    ok, _, media = segment_verifier.finalize_segment(
        root / "raw.mp4", root / "saved.mp4", probe, allow_short_tail=True, fragmented=True)
    assert ok, media.reject_reason
    assert (root / "收到停止").exists()


def send_stop(root, probe):
    handle = WorkerProcessHandle(WorkerLaunchSpec(1, "test", root))
    worker = subprocess.Popen([sys.executable, "-B", "-X", "utf8", __file__, "save", str(root), str(probe)],
                              creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    handle.proc = worker
    try:
        deadline = time.monotonic() + 10
        while not any(p.stat().st_size > 0 for p in root.glob("*.remux.tmp")):
            assert worker.poll() is None and time.monotonic() < deadline, "未观察到 FFmpeg 写入临时成片"
            time.sleep(.03)
        handle._control_ready.set()
        handle.request_stop()
        assert worker.wait(timeout=25) == 0
    finally:
        if worker.poll() is None:
            worker.kill()
        worker.wait(timeout=5)


if __name__ == "__main__":
    action, folder, ffprobe = sys.argv[1:]
    (save_in_worker if action == "save" else send_stop)(Path(folder), Path(ffprobe))
