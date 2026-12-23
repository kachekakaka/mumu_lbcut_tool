"""统一外部命令超时执行器。

提供防挂死硬超时强杀能力。
"""
from dataclasses import dataclass
from contextvars import ContextVar
import logging
import os
from pathlib import Path
import signal
import subprocess
import time
import sys

import psutil
from src.mvp.command import decode_output, read_windows_output, run_client
from src.mvp.windows_job import WindowsJob, close_process_handle

logger = logging.getLogger("WorkerExecutor")

# 仅后台文件线程设置，避免影响共享 ADB 客户端和独立命令行。
media_cancel = ContextVar("media_cancel", default=None)
media_owner = ContextVar("media_owner", default=None)


@dataclass
class CommandResult:
    """命令执行结果封装。"""
    exit_code: int
    stdout: str
    stderr: str
    duration: float


class CommandTimeoutError(TimeoutError):
    """命令执行硬超时异常。"""
    def __init__(self, cmd: list[str], timeout: float, stdout: str = "", stderr: str = ""):
        self.cmd = cmd
        self.timeout = timeout
        self.stdout = stdout
        self.stderr = stderr
        super().__init__(f"命令执行超时 (时限 {timeout}s): {' '.join(cmd)}")


def run_command(
    cmd: list[str],
    timeout: float | None = None,
    check: bool = False,
    cwd: Path | str | None = None,
    env: dict[str, str] | None = None,
    kill_tree_on_timeout: bool = True,
    *,
    isolate_console: bool = False,
) -> CommandResult:
    """带硬超时保护的外部命令执行函数。

    参数:
        cmd: 命令行参数列表
        timeout: 硬超时秒数（若为 None 则无超时）
        check: 退出码非 0 时是否抛出 subprocess.CalledProcessError
        cwd: 执行工作目录
        env: 自定义环境变量字典
        kill_tree_on_timeout: 一般命令清理进程树；只读 ADB 客户端可仅终止本次客户端，避免额外树扫描延长探针期限
        isolate_console: Windows 收尾命令独立于 Worker 的控制台停止信号，仍由原 Job 管理

    异常:
        CommandTimeoutError: 当执行时长超过 timeout 时强杀子进程树并抛出
        subprocess.CalledProcessError: 当 check=True 且 exit_code != 0 时抛出
    """
    start_mono = time.monotonic()

    # 统一环境变量
    merged_env = os.environ.copy()
    if env:
        merged_env.update(env)

    proc = None
    born = None
    cancel = media_cancel.get() if isolate_console else None
    if cancel is not None and cancel.is_set():
        raise InterruptedError("主控正在关停")
    owned_job = WindowsJob() if kill_tree_on_timeout and os.name == "nt" else None
    try:
        if not kill_tree_on_timeout and timeout is not None:
            result = run_client(cmd, timeout=timeout, cwd=cwd, env=merged_env)
            stdout_data, stderr_data, exit_code = result.stdout, result.stderr, result.returncode
        else:
            # CREATE_SUSPENDED：在首条应用程序指令执行前建立归属。
            flags = 0x00000004 if owned_job else 0
            if isolate_console and os.name == "nt":
                flags |= subprocess.CREATE_NO_WINDOW
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, bufsize=0,
                cwd=cwd, env=merged_env, creationflags=flags,
                start_new_session=kill_tree_on_timeout and os.name != "nt")
            if owned_job:
                owned_job.assign(proc)
                born = psutil.Process(proc.pid).create_time()
                if isolate_console and media_owner.get():
                    media_owner.get()(proc.pid, born)
                psutil.Process(proc.pid).resume()
            out, err = read_windows_output(proc, timeout, cancel) if os.name == "nt" else proc.communicate(timeout=timeout)
            stdout_data, stderr_data, exit_code = decode_output(out), decode_output(err), proc.returncode
        if check and exit_code != 0:
            raise subprocess.CalledProcessError(
                returncode=exit_code,
                cmd=cmd,
                output=stdout_data,
                stderr=stderr_data
            )

        return CommandResult(
            exit_code=exit_code,
            stdout=stdout_data,
            stderr=stderr_data,
            duration=time.monotonic() - start_mono,
        )

    except subprocess.TimeoutExpired as exc:
        logger.warning("外部命令超时（%.3f 秒）：%s", timeout, " ".join(cmd))
        if proc and kill_tree_on_timeout and os.name != "nt":
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        failure = CommandTimeoutError(
            cmd=cmd,
            timeout=timeout or 0.0,
            stdout=decode_output(exc.output),
            stderr=decode_output(exc.stderr)
        )
        failure.timed_out_at = time.time()
        raise failure from exc
    finally:
        primary = sys.exc_info()[1]
        cleanup_errors = []
        try:
            if owned_job:
                try:
                    owned_job.terminate_and_wait()
                except Exception as exc:
                    cleanup_errors.append(str(exc))
                finally:
                    owned_job.close()
        finally:
            if proc:
                try:
                    if proc.poll() is None:
                        proc.kill()
                    proc.wait(timeout=5.0)
                except Exception as exc:
                    cleanup_errors.append(str(exc))
                finally:
                    proc.stdout.close()
                    proc.stderr.close()
                    close_process_handle(proc)
        if primary is not None or cleanup_errors:
            error = primary if primary is not None else OSError("外部命令回收异常")
            error.reap = dict(pid=proc.pid if proc else None, created=born, at=time.time(),
                              exited=not proc or proc.returncode is not None, errors=cleanup_errors)
            if primary is None:
                raise error
