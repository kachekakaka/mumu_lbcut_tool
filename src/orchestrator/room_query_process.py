"""有界外网查询进程。阻塞 IPC 只在自有线程中执行，独立监控负责期限、局部隔离与回收。"""
from concurrent.futures import Future
from dataclasses import asdict, dataclass
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import threading
import time

from src.mvp.room_resolver import ResolvedRoom, RoomResolver, RoomStatus
from src.mvp.windows_job import WindowsJob, close_process_handle
from src.origin_stream.quality import response_bytes
from src.origin_stream.space import sanitize_error_detail

logger = logging.getLogger(__name__)

MAX_MESSAGE = 65536
IDLE_TIMEOUT = 300.0
IDLE_CLOSE_GRACE = 0.2
RECLAIM_TIMEOUT = 15.0
MAX_STUCK_RECLAIMS = 3
STDERR_TAIL_BYTES = 4096
STUCK_RETRY_KILL_INTERVAL = 1.0
CAPACITY = {"scan": 2, "verify": 1, "manual": 2, "login": 1, "title": 2}


@dataclass
class QueryResult:
    room: ResolvedRoom
    error: str | None = None


class _StderrTail:
    """持续排空子进程 stderr 并仅保留尾部有界字节，防止匿名管道写满阻塞或内存增长。"""

    def __init__(self, stream):
        self._stream = stream
        self._buf = bytearray()
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._drain, name="room-query-stderr", daemon=True)
        self._thread.start()

    def _drain(self):
        stream = self._stream
        if stream is None:
            return
        read = getattr(stream, "read1", stream.read)
        try:
            while True:
                chunk = read(1024)
                if not chunk:
                    break
                with self._lock:
                    self._buf.extend(chunk)
                    if len(self._buf) > STDERR_TAIL_BYTES:
                        del self._buf[:-STDERR_TAIL_BYTES]
        except (OSError, RuntimeError, ValueError):
            pass
        finally:
            try:
                stream.close()
            except (OSError, RuntimeError, ValueError):
                pass

    def join(self, timeout=0.1):
        self._thread.join(timeout=timeout)

    def summary(self, limit=240) -> str:
        with self._lock:
            raw = bytes(self._buf)
        if not raw:
            return ""
        text = raw.decode("utf-8", "replace")
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        if not lines:
            return ""
        last = sanitize_error_detail(lines[-1], limit=limit)
        if len(lines) >= 2 and len(last) + 3 < limit:
            prev = sanitize_error_detail(lines[-2], limit=limit - len(last) - 3)
            if prev:
                return f"{prev} | {last}"
        return last


class _Attempt:
    def __init__(self, source, raw, future, deadline):
        self.source = source
        self.raw = raw
        self.future = future
        self.deadline = deadline
        self.expired_at = None
        self.proc = None
        self.thread = None
        self.detached = False


class Slot:
    def __init__(self, source):
        self.source = source
        self.active: _Attempt | None = None

    @property
    def proc(self):
        return self.active.proc if self.active else None

    @property
    def thread(self):
        return self.active.thread if self.active else None

    @property
    def future(self):
        return self.active.future if self.active else None


class _StuckReclaim:
    def __init__(self, source, proc, thread, *, attempt=None):
        self.source = source
        self.proc = proc
        self.thread = thread
        self.pid = proc.pid if proc is not None else None
        self.attempt = attempt
        self.last_kill_at = time.monotonic()


class QueryProcesses:
    def __init__(self, timeout=30.0, reclaim_timeout=RECLAIM_TIMEOUT, child_command=None, idle_timeout=IDLE_TIMEOUT):
        self.timeout, self.reclaim_timeout, self.idle_timeout = timeout, reclaim_timeout, idle_timeout
        self.command = child_command or [sys.executable, "-B", "-m", "src.orchestrator.room_query_process"]
        self.job = WindowsJob()
        self.slots = [Slot(source) for source, count in CAPACITY.items() for _ in range(count)]
        # 跨用途共享空闲进程栈：尾部存放最近刚用过的健康子进程（MRU/LIFO 借用）。
        self.idle_procs = []
        # 超出回收预算的滞留子进程队列：与槽位解耦后台清理，达上限才触发熔断。
        self._stuck_reclaims: list[_StuckReclaim] = []
        self._stderr_tails: dict[int, _StderrTail] = {}
        # 仅驻留父进程内存的游客 ttwid 缓存（绝不落盘、不写日志、不进接口）。
        self._cached_ttwid: str | None = None
        self.lock = threading.RLock()
        self.closing = threading.Event()
        self.close_lock = threading.Lock()
        self.close_deadline = None
        self._throttled_since: float | None = None
        self._job_assign_error_logged: bool = False
        self.monitor = threading.Thread(target=self._monitor, name="room-query-monitor", daemon=True)
        self.monitor.start()

    @property
    def stuck_count(self) -> int:
        with self.lock:
            return len(self._stuck_reclaims)

    @property
    def throttled(self) -> bool:
        with self.lock:
            return len(self._stuck_reclaims) >= MAX_STUCK_RECLAIMS

    def throttle_status(self) -> dict:
        with self.lock:
            count = len(self._stuck_reclaims)
            return {
                "throttled": count >= MAX_STUCK_RECLAIMS,
                "stuck_count": count,
                "max_stuck": MAX_STUCK_RECLAIMS,
                "since": self._throttled_since,
            }

    def available(self, source):
        with self.lock:
            return (
                not self.closing.is_set()
                and len(self._stuck_reclaims) < MAX_STUCK_RECLAIMS
                and any(s.source == source and s.active is None for s in self.slots)
            )

    def submit(self, source, raw):
        with self.lock:
            if self.closing.is_set():
                return None
            if len(self._stuck_reclaims) >= MAX_STUCK_RECLAIMS:
                future = Future()
                future.set_result(QueryResult(ResolvedRoom(raw, RoomStatus.UNKNOWN), "query_pool_throttled"))
                return future
            slot = next((s for s in self.slots if s.source == source and s.active is None), None)
            if slot is None:
                return None
            future = Future()
            attempt = _Attempt(source, raw, future, time.monotonic() + self.timeout)
            slot.active = attempt
            attempt.thread = threading.Thread(
                target=self._exchange, args=(slot, attempt, raw), name="room-query-ipc", daemon=True)
            attempt.thread.start()
            return future

    @staticmethod
    def _kill_proc(proc):
        if proc is not None and proc.poll() is None:
            try:
                proc.kill()
            except OSError:
                if proc.poll() is None:
                    raise

    def _kill(self, target):
        self._kill_proc(target.proc)

    def _borrow_proc(self, attempt):
        dead = []
        with self.lock:
            if attempt.expired_at is not None or attempt.detached or self.closing.is_set():
                return dead
            while self.idle_procs:
                proc, _ = self.idle_procs.pop()
                if proc.poll() is None:
                    attempt.proc = proc
                    return dead
                dead.append(proc)
        return dead

    def _finalize_proc_handles(self, proc):
        with self.lock:
            if getattr(proc, "_mumu_reaped", False):
                return
            setattr(proc, "_mumu_reaped", True)
            tail = self._stderr_tails.pop(id(proc), None)
        if tail is not None:
            tail.join(timeout=0.05)
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except (OSError, RuntimeError, ValueError):
                    pass
        try:
            close_process_handle(proc)
        except (OSError, ValueError):
            pass

    def _detach_stuck_locked(self, *, slot=None, attempt=None, source="idle", proc=None, thread=None):
        """将超预算未退出的进程摘入滞留队列并立刻释放槽位；按状态切换严格去重告警。"""
        if attempt is not None:
            if attempt.detached:
                # 兜底补齐：若先在 Popen 完成前以 proc=None 摘离，此处补绑后续创建的真实子进程句柄。
                real_proc = proc if proc is not None else attempt.proc
                if real_proc is not None:
                    for stuck in self._stuck_reclaims:
                        if stuck.attempt is attempt and stuck.proc is None:
                            stuck.proc = real_proc
                            stuck.pid = real_proc.pid
                            break
                return
            attempt.detached = True
            if slot is not None and slot.active is attempt:
                slot.active = None
            if not attempt.future.done():
                attempt.future.set_result(
                    QueryResult(ResolvedRoom(attempt.raw, RoomStatus.UNKNOWN), "live_query_timeout"))
            proc = proc if proc is not None else attempt.proc
            thread = thread if thread is not None else attempt.thread
        elif proc is not None and any(s.proc is proc for s in self._stuck_reclaims):
            return
        entry = _StuckReclaim(source, proc, thread, attempt=attempt)
        self._stuck_reclaims.append(entry)
        count = len(self._stuck_reclaims)
        logger.warning("查房子进程回收超时，已摘离后台滞留队列并释放槽位（用途=%s，pid=%s，滞留=%d/%d）",
                       source, entry.pid, count, MAX_STUCK_RECLAIMS)
        if count >= MAX_STUCK_RECLAIMS and self._throttled_since is None:
            self._throttled_since = time.time()
            logger.error("查房子进程滞留未回收达到上限（%d/%d），暂停派生新查房并等待自动回收（在录任务不受影响）",
                         count, MAX_STUCK_RECLAIMS)

    def _reap_idle_proc(self, proc):
        with self.lock:
            deadline = self.close_deadline or (time.monotonic() + self.reclaim_timeout)
        if proc.poll() is None:
            if not self.closing.is_set():
                try:
                    proc.stdin.close()
                except OSError:
                    pass
                grace_until = min(deadline, time.monotonic() + IDLE_CLOSE_GRACE)
                while proc.poll() is None and time.monotonic() < grace_until:
                    if self.closing.wait(min(0.02, max(0.0, grace_until - time.monotonic()))):
                        break
            if proc.poll() is None:
                self._kill_proc(proc)
        with self.lock:
            deadline = self.close_deadline or deadline
        self._reap(proc, deadline)

    def _reap_idle_procs(self, procs):
        for proc in procs:
            try:
                self._reap_idle_proc(proc)
            except Exception:
                with self.lock:
                    if not self.closing.is_set():
                        self._detach_stuck_locked(source="idle", proc=proc)

    def _exchange(self, slot, attempt, raw):
        result = QueryResult(ResolvedRoom(raw, RoomStatus.UNKNOWN), "live_query_failed")
        broken = False
        failure_note = None
        try:
            self._reap_idle_procs(self._borrow_proc(attempt))
            if attempt.proc is None:
                with self.lock:
                    if attempt.expired_at is not None or attempt.detached or self.closing.is_set():
                        raise RuntimeError("查询已取消")
                    if len(self._stuck_reclaims) >= MAX_STUCK_RECLAIMS:
                        result = QueryResult(ResolvedRoom(raw, RoomStatus.UNKNOWN), "query_pool_throttled")
                        return
                proc = subprocess.Popen(self.command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE, cwd=Path(__file__).resolve().parents[2],
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
                tail = _StderrTail(proc.stderr)
                with self.lock:
                    self._stderr_tails[id(proc)] = tail
                    attempt.proc = proc
                    if attempt.detached:
                        for stuck in self._stuck_reclaims:
                            if stuck.attempt is attempt and stuck.proc is None:
                                stuck.proc = proc
                                stuck.pid = proc.pid
                                break
                    try:
                        self.job.assign(proc)
                    except Exception as exc:
                        if not self._job_assign_error_logged:
                            self._job_assign_error_logged = True
                            logger.error("查询进程 Job Object 关联失败（局部隔离不中断主服务）: %s", exc)
                        raise
            with self.lock:
                if attempt.expired_at is not None or attempt.detached or self.closing.is_set():
                    raise RuntimeError("查询已取消")
                cached_ttwid = self._cached_ttwid
            payload = {"raw": raw}
            if cached_ttwid:
                payload["ttwid"] = cached_ttwid
            data = json.dumps(payload, ensure_ascii=False).encode("utf-8") + b"\n"
            if len(data) > MAX_MESSAGE:
                raise ValueError("查询参数超过上限")
            attempt.proc.stdin.write(data)
            attempt.proc.stdin.flush()
            line = attempt.proc.stdout.readline(MAX_MESSAGE + 1)
            received = time.monotonic()
            if len(line) > MAX_MESSAGE or not line.endswith(b"\n"):
                raise ValueError("查询响应不完整或超过上限")
            response = json.loads(line)
            room = response["room"]
            room["status"] = RoomStatus(room["status"])
            returned_ttwid = response.get("ttwid")
            if isinstance(returned_ttwid, str) and returned_ttwid:
                with self.lock:
                    self._cached_ttwid = returned_ttwid
            detail = response.get("detail")
            if response.get("error") and isinstance(detail, str) and detail:
                logger.warning("查房请求失败（用途=%s，原因=%s）", attempt.source, sanitize_error_detail(detail))
            result = QueryResult(ResolvedRoom(**room), response.get("error"))
            with self.lock:
                if received >= attempt.deadline:
                    attempt.expired_at = attempt.expired_at or received
        except Exception as exc:
            broken = True
            failure_note = sanitize_error_detail(f"{type(exc).__name__}: {exc}")
        finally:
            stderr_summary = ""
            with self.lock:
                discard = broken or attempt.expired_at is not None or attempt.detached or self.closing.is_set()
                proc = attempt.proc
                if proc is not None and not discard:
                    # 健康空闲进程退回跨用途共享池尾部（MRU 复用），与原槽位解耦。
                    attempt.proc = None
                    self.idle_procs.append((proc, time.monotonic()))
                    proc = None
                deadline = self.close_deadline or (time.monotonic() + self.reclaim_timeout)
            if proc is not None:
                with self.lock:
                    tail = self._stderr_tails.get(id(proc))
                try:
                    self._kill(attempt)
                    self._reap(proc, deadline)
                except Exception:
                    with self.lock:
                        if not self.closing.is_set():
                            self._detach_stuck_locked(
                                slot=slot, attempt=attempt, source=attempt.source, proc=proc, thread=attempt.thread)
                else:
                    if broken and attempt.expired_at is None and not self.closing.is_set() and tail is not None:
                        tail.join(timeout=0.1)
                        stderr_summary = tail.summary()
                    with self.lock:
                        attempt.proc = None
            if broken and attempt.expired_at is None and not self.closing.is_set():
                if stderr_summary:
                    logger.warning("查房子进程异常退出（用途=%s，原因=%s，stderr=%s）",
                                   attempt.source, failure_note or "ipc_failed", stderr_summary)
                elif failure_note:
                    logger.warning("查房子进程异常（用途=%s，原因=%s）", attempt.source, failure_note)
            with self.lock:
                if not attempt.future.done():
                    if attempt.expired_at is not None:
                        result = QueryResult(ResolvedRoom(raw, RoomStatus.UNKNOWN), "live_query_timeout")
                    elif self.closing.is_set():
                        result = QueryResult(ResolvedRoom(raw, RoomStatus.UNKNOWN), "service_interrupted")
                    attempt.future.set_result(result)
            # 未摘离的槽位由监控线程在本线程确实退出后归还；已摘离槽位早已立即归还。

    def _monitor(self):
        while not self.closing.wait(.02):
            now = time.monotonic()
            to_reap = []
            retry_kills = []
            recovered = []
            with self.lock:
                for slot in self.slots:
                    attempt = slot.active
                    if attempt is None:
                        continue
                    if not attempt.thread.is_alive():
                        attempt.thread.join()
                        slot.active = None
                        continue
                    if now >= attempt.deadline:
                        attempt.expired_at = attempt.expired_at or now
                        try:
                            self._kill(attempt)
                        except OSError:
                            pass
                        if now - attempt.expired_at > self.reclaim_timeout:
                            self._detach_stuck_locked(
                                slot=slot, attempt=attempt, source=attempt.source,
                                proc=attempt.proc, thread=attempt.thread)
                if self._stuck_reclaims:
                    still_stuck = []
                    for stuck in self._stuck_reclaims:
                        proc_live = stuck.proc is not None and stuck.proc.poll() is None
                        if proc_live and now - stuck.last_kill_at >= STUCK_RETRY_KILL_INTERVAL:
                            stuck.last_kill_at = now
                            retry_kills.append(stuck.proc)
                        thread_alive = stuck.thread is not None and stuck.thread.is_alive()
                        if not proc_live and not thread_alive:
                            recovered.append(stuck)
                        else:
                            still_stuck.append(stuck)
                    self._stuck_reclaims = still_stuck
                if self.idle_procs:
                    kept = []
                    for proc, idle_since in self.idle_procs:
                        if proc.poll() is not None or now - idle_since >= self.idle_timeout:
                            to_reap.append(proc)
                        else:
                            kept.append((proc, idle_since))
                    self.idle_procs = kept
            # 在锁外补发滞留清理、回收已退出滞留项及超时空闲进程，避免阻塞新查询。
            for proc in retry_kills:
                try:
                    self._kill_proc(proc)
                except OSError:
                    pass
            for stuck in recovered:
                if stuck.thread is not None:
                    stuck.thread.join()
                if stuck.proc is not None:
                    self._finalize_proc_handles(stuck.proc)
                with self.lock:
                    remaining = len(self._stuck_reclaims)
                    lifted = self._throttled_since is not None and remaining < MAX_STUCK_RECLAIMS
                    if lifted:
                        self._throttled_since = None
                logger.info("滞留查房子进程已恢复回收（用途=%s，pid=%s，剩余滞留=%d）",
                            stuck.source, stuck.pid, remaining)
                if lifted:
                    logger.info("查房子进程滞留数降至 %d/%d，自动解除限流并恢复查房派发",
                                remaining, MAX_STUCK_RECLAIMS)
            self._reap_idle_procs(to_reap)

    def _reap(self, proc, deadline):
        proc.wait(timeout=max(0, deadline - time.monotonic()))
        self._finalize_proc_handles(proc)

    def close(self):
        with self.close_lock:
            if self.closing.is_set():
                return
            deadline = time.monotonic() + self.reclaim_timeout
            errors = []
            idle_to_reap = []
            stuck_to_reap = []
            try:
                with self.lock:
                    self.close_deadline = deadline
                    self.closing.set()
                    for slot in self.slots:
                        attempt = slot.active
                        if attempt is not None:
                            try:
                                self._kill(attempt)
                            except Exception as exc:
                                errors.append(f"通知 {slot.source} 查询终止失败: {exc}")
                    idle_to_reap = [proc for proc, _ in self.idle_procs]
                    self.idle_procs.clear()
                    for proc in idle_to_reap:
                        try:
                            self._kill_proc(proc)
                        except Exception as exc:
                            errors.append(f"通知空闲查询进程终止失败: {exc}")
                    stuck_to_reap = list(self._stuck_reclaims)
                    self._stuck_reclaims.clear()
                    for stuck in stuck_to_reap:
                        try:
                            self._kill_proc(stuck.proc)
                        except Exception as exc:
                            errors.append(f"通知滞留 {stuck.source} 查询终止失败: {exc}")
                for slot in self.slots:
                    with self.lock:
                        attempt = slot.active
                        thread = attempt.thread if attempt else None
                    if thread:
                        thread.join(max(0, deadline - time.monotonic()))
                        if thread.is_alive():
                            errors.append(f"{slot.source} 查询 IPC 线程超过共用回收预算")
                            with self.lock:
                                if attempt and not attempt.future.done():
                                    attempt.future.set_result(QueryResult(
                                        ResolvedRoom(attempt.raw, RoomStatus.UNKNOWN), "service_interrupted"))
                            continue
                    with self.lock:
                        attempt = slot.active
                        proc = attempt.proc if attempt else None
                        slot.active = None
                    if proc is not None:
                        try:
                            self._reap(proc, deadline)
                        except Exception as exc:
                            errors.append(f"{slot.source} 空闲查询进程回收失败: {exc}")
                        else:
                            if attempt is not None:
                                attempt.proc = None
                for stuck in stuck_to_reap:
                    if stuck.thread is not None:
                        stuck.thread.join(max(0, deadline - time.monotonic()))
                        if stuck.thread.is_alive():
                            errors.append(f"滞留 {stuck.source} 查询 IPC 线程超过共用回收预算")
                            continue
                    if stuck.proc is not None and not getattr(stuck.proc, "_mumu_reaped", False):
                        try:
                            self._reap(stuck.proc, deadline)
                        except Exception as exc:
                            errors.append(f"滞留 {stuck.source} 查询进程回收失败: {exc}")
                for proc in idle_to_reap:
                    try:
                        self._reap(proc, deadline)
                    except Exception as exc:
                        errors.append(f"共享池空闲查询进程回收失败: {exc}")
                self.monitor.join(max(0, deadline - time.monotonic()))
                if self.monitor.is_alive():
                    errors.append("查询监控线程超过共用回收预算")
            finally:
                self.job.close()
            if errors:
                raise RuntimeError("；".join(errors))


def child_main():
    resolver = RoomResolver()
    while True:
        line = sys.stdin.buffer.readline(MAX_MESSAGE + 1)
        if not line:
            return
        if len(line) > MAX_MESSAGE or not line.endswith(b"\n"):
            return
        req = json.loads(line)
        raw = req["raw"]
        resolver.seed_ttwid(req.get("ttwid"))
        error = None
        detail = None
        try:
            room = resolver.resolve(raw)
        except Exception as exc:
            room, error = ResolvedRoom(raw, RoomStatus.UNKNOWN), "live_query_failed"
            detail = sanitize_error_detail(f"{type(exc).__name__}: {exc}")
        payload = asdict(room)
        payload["status"] = room.status.value
        body = dict(room=payload, error=error)
        if detail:
            body["detail"] = detail
        ttwid = resolver.current_ttwid()
        if ttwid:
            body["ttwid"] = ttwid
        data = response_bytes(body)
        if len(data) > MAX_MESSAGE:
            return
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()


if __name__ == "__main__":
    child_main()
