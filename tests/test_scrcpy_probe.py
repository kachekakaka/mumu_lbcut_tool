"""测试子进程日志管道防背压排空器。"""
import subprocess
import sys

from src.worker.scrcpy_probe import PipelineLogDrainer


def test_pipeline_log_drainer_prevents_pipe_buffer_deadlock():
    """日志排空器能够快速排空子进程的高频大量标准输出，杜绝管道 64KB 缓冲区死锁。"""
    code = """
import sys
for _ in range(5000):
    sys.stdout.write("scrcpy log line sample data padding 1234567890\\n")
    sys.stderr.write("scrcpy err line sample data padding 1234567890\\n")
sys.stdout.flush()
sys.stderr.flush()
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
    )

    collected_logs = []
    drainer = PipelineLogDrainer(proc, on_log_line=collected_logs.append)
    drainer.start()

    proc.wait(timeout=3.0)
    drainer.join(timeout=2.0)

    assert proc.returncode == 0
    assert len(collected_logs) >= 5000
