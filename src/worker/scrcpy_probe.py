"""子进程管道防背压日志排空器。"""
import subprocess
import threading
from typing import Callable


class PipelineLogDrainer:
    """针对子进程 stdout/stderr 管道的非阻塞日志排空器。

    持续从子进程标准输出与错误流中读取数据，杜绝因管道缓冲区满（默认 64KB 背压）
    导致子进程录像及音视频编码管线发生不可自愈的死锁卡死。
    """

    def __init__(
        self,
        process: subprocess.Popen,
        on_log_line: Callable[[str], None] | None = None,
    ):
        self.process = process
        self.on_log_line = on_log_line
        self._threads: list[threading.Thread] = []
        self._stop_event = threading.Event()

    def start(self) -> None:
        """启动排空线程。"""
        if self.process.stdout:
            t_out = threading.Thread(
                target=self._drain_stream,
                args=(self.process.stdout, "stdout"),
                daemon=True,
                name="scrcpy-stdout-drainer"
            )
            t_out.start()
            self._threads.append(t_out)

        if self.process.stderr:
            t_err = threading.Thread(
                target=self._drain_stream,
                args=(self.process.stderr, "stderr"),
                daemon=True,
                name="scrcpy-stderr-drainer"
            )
            t_err.start()
            self._threads.append(t_err)

    def _drain_stream(self, stream, stream_name: str) -> None:
        try:
            for line in iter(stream.readline, ""):
                if not line:
                    break
                stripped = line.rstrip("\r\n")
                if self.on_log_line:
                    try:
                        self.on_log_line(stripped)
                    except Exception:
                        pass
        except Exception:
            pass
        finally:
            try:
                stream.close()
            except Exception:
                pass

    def join(self, timeout: float | None = 2.0) -> None:
        """等待排空线程结束。"""
        for t in self._threads:
            t.join(timeout=timeout)
