"""单机最小调度器：持久化核对、FIFO、异步扫描、在播期间退避重试、实例同步与开机、重启对账。"""
from collections import deque
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
from pathlib import Path
import queue
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import uuid

import psutil
from . import recording_archive, recording_tail, instance_priority, session_ledger
from src.mvp.mumu_client import resolve_prelaunch_reboot_thresholds
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.emulator_config import (
    in_idle_shutdown_window,
    load_emulator_config,
    resolve_capture_settings,
)
from src.orchestrator.instance_pool import InstancePool
from src.orchestrator.models import WorkerLaunchSpec
from src.orchestrator.room_scanner import ObservationDispatcher
from src.orchestrator.room_query_process import QueryProcesses
from src.orchestrator.storage import (
    BOOTABLE_OFFLINE_REASONS,
    NEEDS_FIX,
    Store,
    ControlError,
    identity_admission,
    validate_worker_event,
)
from src.worker.room_locator import valid_identity_id
from src.orchestrator.worker_process import WorkerProcessHandle

logger = logging.getLogger(__name__)

# 旧主控遗留的 Worker 写 stdout 失败后会自行封口退出（心跳间隔 3 秒）；超过此时限才转人工对账。
OLD_WORKER_EXIT_WAIT_SEC = 120.0
OLD_WORKER_PROBE_INTERVAL_SEC = 2.0
INSTANCE_STARTUP_RETRY_SEC = 5.0
INSTANCE_STARTUP_BACKOFF = (5.0, 10.0, 30.0)
LOGIN_CHECK_WINDOW_SEC = 120.0
LOGIN_REASONS = {"login_prompt_detected", "login_blocked"}
PREFLIGHT_PROBE_REASONS = frozenset({"picture_probe_unavailable", "page_probe_unavailable"})
EVENT_BATCH_SIZE = 200
LOCK_PROBE_COOLDOWN_SEC = 1.5
IDLE_SHUTDOWN_CHECK_INTERVAL_SEC = 5.0


class HostLease:
    """操作系统持有的主控锁，进程退出自动释放；锁文件不删除以免换 inode 竞态。"""
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.file = path.open("a+b")
        self.file.seek(0, 2)
        if self.file.tell() == 0:
            self.file.write(b"0")
            self.file.flush()
        self.file.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.file.close()
            raise RuntimeError("此数据目录已经有调度器运行")

    def close(self):
        if self.file.closed:
            return
        self.file.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(self.file.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(self.file.fileno(), fcntl.LOCK_UN)
        self.file.close()


def _checking_file(proc, cmd, registrations):
    """只有登记的同一进程、同一输入和受限输出可以排除，分装器不能借用验片身份。"""
    for row in registrations:
        owner = json.loads(row["process"])
        born = proc.info.get("create_time")
        if (born is None or not owner.get("created") or proc.info["pid"] != owner.get("pid")
                or abs(born-owner["created"]) > .001):
            continue
        paths = {p for p in (row["source"],row["work"]) if p}
        if proc.info["name"].casefold().startswith("ffprobe"):
            return cmd[-1].removeprefix("subfile:") in paths and "-show_entries" in cmd and "-o" not in cmd
        if cmd.count("-i") != 1 or cmd.index("-i")+1 >= len(cmd):
            return False
        source = cmd[cmd.index("-i")+1].removeprefix("subfile:")
        return (source in paths and (cmd[-1] == row["work"] and source == row["source"]
                or cmd[-3:] == ["-f","null","-"]) and "segment" not in cmd
                and not any("mumu_capture_" in arg for arg in cmd))
    return False


def snapshot_processes() -> list:
    """采集当前进程快照供同轮巡检多个任务复用，避免逐任务重复枚举系统进程表。"""
    return list(psutil.process_iter(["pid", "name", "cmdline", "create_time"], ad_value=None))


def inspect_job_process(job: dict, *, procs=None) -> str:
    """只核验归属，不接管或终止任何未知进程。返回 alive/absent/unknown。"""
    pid, born = job.get("pid"), job.get("process_created")
    key, journal = job["id"], job.get("event_log_path")

    def belongs(cmd):
        if not journal or not any(a == "-m" and b == "src.worker.cli" for a, b in zip(cmd, cmd[1:])):
            return False
        flags = dict(zip(cmd, cmd[1:]))
        return (flags.get("--job-id") == key and flags.get("--vmindex") == str(job["vmindex"])
                and os.path.normcase(flags.get("--event-log", "")) == os.path.normcase(journal))

    uncertain = False
    dead_pid = False
    if pid:
        try:
            p = psutil.Process(pid)
            if born is None or abs(p.create_time() - born) < .01:
                if belongs(p.cmdline()):
                    return "alive"
                uncertain = born is not None
        except psutil.NoSuchProcess:
            dead_pid = True
        except psutil.AccessDenied:
            uncertain = True
    # 覆盖启动后、持久化 PID 前主控崩溃的窗口，以及遗留 scrcpy 子进程。
    launch_at = job.get("launch_intent_at")
    python_name = Path(sys.executable).name.casefold()
    proc_iter = procs() if callable(procs) else (procs if procs is not None else psutil.process_iter(["pid", "name", "cmdline", "create_time"], ad_value=None))
    for proc in proc_iter:
        try:
            if dead_pid and proc.info.get("pid") == pid:
                # 实查该 PID 已退出，跳过同轮早期快照里的过时条目避免误判存活。
                p_created = proc.info.get("create_time")
                if born is None or p_created is None or abs(p_created - born) < .01:
                    continue
            cmd = proc.info.get("cmdline")
            name = (proc.info.get("name") or "").casefold()
            if cmd is None:
                created = proc.info.get("create_time")
                if journal and name == python_name and launch_at is not None and (
                    created is None or abs(created - launch_at) <= 2
                ):
                    uncertain = True
                continue
            if belongs(cmd):
                return "alive"
            if name.startswith("scrcpy") and any(
                arg.startswith("--record=" + r"\\.\pipe\mumu_capture_" + key + "_") for arg in cmd
            ):
                return "alive"
            if name.startswith(("ffmpeg", "ffprobe")) and any(
                key in Path(arg).parts or arg == f"comment=mumu_capture_{key}"
                for arg in cmd[1:] if not arg.startswith("-")
            ):
                if _checking_file(proc, cmd, job.get("checks", ())):
                    continue
                return "alive"
        except psutil.Error:
            continue
    return "unknown" if uncertain else "absent"


class Scheduler:
    def __init__(self, store: Store, output_dir: Path, instance_indices: list[int] | None = None,
                 pool=None, query_executor=None, handle_factory=WorkerProcessHandle,
                 clock=time.time, process_probe=inspect_job_process,
                 scan_interval_sec: float = 30.0,
                 ended_interval_sec: float = 10.0, auto_scan: bool = True,
                 segment_duration_sec: int = 1800, navigation_timeout_sec: float = 300.0,
                 require_local_tools: bool = False, daily_console=None, daily_lock_dir=None,
                 local_time_fn=time.localtime,
                 prelaunch_reboot_memory_bytes: int | None = None,
                 prelaunch_reboot_uptime_sec: float | None = None):
        from src.worker.room_locator import validate_navigation_timeout
        validate_navigation_timeout(navigation_timeout_sec)
        self.navigation_timeout = navigation_timeout_sec
        self.require_local_tools = require_local_tools
        if instance_indices is not None and any(i < 0 for i in instance_indices):
            raise ValueError("实例索引不能为负数")
        self.store, self.clock, self.local_time_fn = store, clock, local_time_fn
        self.output_dir = Path(output_dir).resolve()
        self.store.recording_root = self.output_dir
        self.preset = set(instance_indices) if instance_indices is not None else None
        self.scan_interval = max(.1, scan_interval_sec)
        self.store.scan_interval = self.scan_interval
        self.ended_interval = ended_interval_sec
        self.auto_scan, self.segment_duration = auto_scan, segment_duration_sec
        self.pool = pool or InstancePool()
        self.handle_factory = handle_factory
        self.process_probe = self._inspect_process if process_probe is inspect_job_process else process_probe
        self._lease = HostLease(store.path.with_suffix(".host.lock"))
        self.boot_id = uuid.uuid4().hex
        self.observer = None
        self.test_ended = False
        self.test_ready = True
        pool_cap = max(8, len(self.preset or ()))
        self._queries = ThreadPoolExecutor(max_workers=2 * pool_cap + 2, thread_name_prefix="scheduler-query")
        self._stoppers = ThreadPoolExecutor(max_workers=pool_cap, thread_name_prefix="scheduler-stop")
        self._events: queue.Queue = queue.Queue(maxsize=8192)
        self._event_buffer: deque = deque()
        self._handles, self._closing, self._verifying = {}, {}, {}
        self._replays = {}
        self._media_repairs = {}
        self._archive_future = None
        from .media_queue import MediaQueue
        self._checks = MediaQueue(store, clock)
        self._archive_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="archive")
        self._media_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="interrupted-mp4")
        self._replay_contexts = {}
        self._scan_requested = []
        self._next_scan = 0.0
        self._refresh_future, self._refresh_started = None, 0.0
        self.discovered_instance_count: int | None = None
        self.mumu_mode: str = "ready"
        self.mumu_status_detail: str = ""
        self._first_refresh_failures: int = 0
        self._next_refresh = 0.0
        self._force_refresh = False
        self._boots = {}
        self._shutdowns = {}
        self._preset_inits = {}
        self._idle_since: dict[int, float] = {}
        self._shutdown_retry_at: dict[int, float] = {}
        self._vm_preflight_probe_failures: dict[int, int] = {}
        default_mem_bytes, default_uptime_sec = resolve_prelaunch_reboot_thresholds()
        self._prelaunch_reboot_memory_bytes = (
            default_mem_bytes if prelaunch_reboot_memory_bytes is None else int(prelaunch_reboot_memory_bytes)
        )
        self._prelaunch_reboot_uptime_sec = (
            default_uptime_sec if prelaunch_reboot_uptime_sec is None else float(prelaunch_reboot_uptime_sec)
        )
        self._next_idle_check = 0.0
        self._needs_idle_instance = False
        self._boot_stop = threading.Event()
        self.store.is_shutting_down = self.is_shutting_down
        self._preempt_claims = {}
        self._lock_busy_until: dict[int, float] = {}
        self._demanded_locks: set[tuple[str, int]] = set()
        self._waiting_exit = {}
        self._login_checks = {}
        self._admissions = {}
        self._title_queries = {}
        self._next_waiting_probe = 0.0
        self._next_recheck = clock() + 5
        self._next_title_check = 0.0
        self._tick_procs = None
        self._tick_procs_active = False
        self._shutdown = False
        self._closed = False
        self.room_queries = None
        try:
            self.store.interrupt_commands(self.clock())
            previous = store.row("SELECT * FROM isolated_test")
            if previous:
                self.test_ended = previous["ended"] is not None
                if not self.test_ended and (not daily_console or self.preset != {previous["vmindex"]}
                                           or previous["daily"] != daily_console):
                    raise ValueError("隔离测试目录只能按原日常控制台和实例续办")
            if daily_console and not self.test_ended:
                vmindex, = self.preset
                self.observer = instance_priority.DailyObserver(daily_console, vmindex, daily_lock_dir)
                self.test_ready = False
                with store.transaction() as db:
                    db.execute("INSERT OR IGNORE INTO isolated_test VALUES(1,?,?,?,?,NULL,NULL)",
                               (daily_console,vmindex,str(daily_lock_dir or ""),clock()))
            self.room_queries = query_executor or QueryProcesses()
            self.observations = ObservationDispatcher(store, self.room_queries, clock)
            with self.store.transaction() as db:
                # 已派发的历史请求不能变成重启后的又一次开录查询。
                db.execute("""UPDATE recording_sessions SET title_step=CASE
                    WHEN title_step='fallback_query' THEN 'done' ELSE 'opening_done' END
                    WHERE title_step IN ('opening_wait','opening_query','fallback_query')""")
            self.reconcile()
            if not self.test_ended:
                self._start_instance_refresh()
        except BaseException:
            try:
                if self.room_queries:
                    self.room_queries.close()
            finally:
                self._queries.shutdown(wait=False, cancel_futures=True)
                self._stoppers.shutdown(wait=False, cancel_futures=True)
                self._media_pool.shutdown(wait=False, cancel_futures=True)
                self._checks.close(time.monotonic())
                self._archive_pool.shutdown(wait=False, cancel_futures=True)
                self._lease.close()
            raise

    def _yield_test(self, reason):
        if not self.observer or self.test_ended:
            return
        now = self.clock()
        with self.store.transaction() as db:
            db.execute("UPDATE isolated_test SET ended=?,reason=? WHERE ended IS NULL", (now, reason))
            # 结束的是本轮隔离录制。保留长期自动设置，同时撤销本场意图和伴随采集。
            db.execute("""UPDATE targets SET suppressed_session=session_key,record_session_key=NULL,
                control_revision=control_revision+1,updated_at=? WHERE session_key IS NOT NULL""", (now,))
            jobs = list(db.execute("SELECT id FROM jobs WHERE status IN ('pending','starting','running','stopping')"))
            for job, in jobs:
                self.store.request_stop(job, "test_yielded", now=now)
            # 即使没有活跃 Worker，也可能在等旧片复验或下一次派发。
            sessions = list(db.execute("""SELECT target_id,session_key FROM recording_sessions
                WHERE status IN ('recording','waiting_archive') AND arrangement_id IS NULL
                UNION SELECT target_id,session_key FROM origin_stream_sessions WHERE state IN ('recording','queued')"""))
            for target, session in sessions:
                self.store.origin_cache.clear(target)
                session_ledger.close_session(db, target, session, "test_yielded", now=now)
        self.test_ended = True
        self.test_ready = False
        self._boot_stop.set()
        self._verifying.clear()
        self._admissions.clear()
        self._login_checks.clear()
        for job, in jobs:
            if job in self._handles:
                self._stop_job(job, "test_yielded")
        logger.info("隔离测试结束，继续文件收尾：%s", reason)

    def _daily_ready(self, force=False):
        if self.test_ended:
            return False
        if self.observer:
            reason = self.observer.poll(force)
            if reason:
                self._yield_test(reason)
            elif reason == "":
                self.test_ready = True
            elif self.observer.failed:
                self.test_ready = False
        return self.test_ready

    def _apply_event_side_effects(self, job_id: str, event: dict):
        kind = event["event"]
        if kind == "segment_started":
            self._next_title_check = 0.0
            if owner := self.store.row("SELECT vmindex FROM jobs WHERE id=?", (job_id,)):
                if owner["vmindex"] is not None:
                    self._vm_preflight_probe_failures.pop(int(owner["vmindex"]), None)
        if kind == "instance_reboot" and event.get("action") == "succeeded":
            vm_ev = event.get("vmindex")
            if vm_ev is not None:
                self._vm_preflight_probe_failures.pop(int(vm_ev), None)
        if kind == "instance_lock" and self.observer:
            self._daily_ready(force=True)
        if kind in ("worker_failed", "worker_stopped") and event.get("reason") == "recording_write_failed":
            self._admissions.pop(job_id, None)
            self.store.request_stop(job_id, "recording_write_failed", now=self.clock())
        if kind == "stall_detected" and event.get("reason") in recording_tail.TAIL_STALL_REASONS:
            if owner := self.store.row("SELECT target_id FROM jobs WHERE id=?", (job_id,)):
                if owner["target_id"] not in self._scan_requested:
                    self._scan_requested.append(owner["target_id"])
        if kind == "adb_admission" and job_id in self._handles:
            handle = self._handles[job_id]
            token = event.get("token")
            if token and event.get("session_key") == handle.spec.session_key:
                self._admissions[job_id] = (token, self.clock())
        login_notice = (kind == "stall_detected" or
                        (kind == "capture_startup" and event.get("action") == "rejected"))
        if login_notice and event.get("reason") in LOGIN_REASONS:
            # 同一次恢复重复通知不延长窗口，也不产生无界查询队列。
            self._login_checks.setdefault(job_id, (self.clock(), self.clock() + LOGIN_CHECK_WINDOW_SEC, uuid.uuid4().hex))
        elif (kind in ("stall_healed", "worker_stopped") or
              (kind == "capture_session" and event.get("action") == "started")):
            self._login_checks.pop(job_id, None)

    def _drain_events(self):
        processed = 0
        while processed < 2000:
            batch: list[tuple] = []
            sentinel = None
            while processed + len(batch) < 2000 and len(batch) < EVENT_BATCH_SIZE:
                if self._event_buffer:
                    item = self._event_buffer.popleft()
                else:
                    try:
                        item = self._events.get_nowait()
                    except queue.Empty:
                        break
                if isinstance(item[1], str):
                    sentinel = item
                    break
                batch.append(item)
            if batch:
                valid_items: list[tuple[str, dict, int | None]] = []
                for job_id, event, *attempt in batch:
                    try:
                        validate_worker_event(job_id, event)
                    except ValueError as exc:
                        logger.warning("任务 %s 收到无效 Worker 事件：%s", job_id, exc)
                        continue
                    valid_items.append((job_id, event, attempt[0] if attempt else None))
                accepted: list[tuple[str, dict]] = []
                if valid_items:
                    now = self.clock()
                    try:
                        with self.store.transaction() as db:
                            for job_id, event, att in valid_items:
                                if instance_priority.record_in_tx(db, self.store, job_id, event, now, attempt=att):
                                    accepted.append((job_id, event))
                    except BaseException:
                        # 数据库失败时保留整批尚未提交的事件与紧随其后的退出哨兵，不静默丢弃。
                        if sentinel is not None:
                            self._event_buffer.appendleft(sentinel)
                        for raw in reversed(batch):
                            self._event_buffer.appendleft(raw)
                        raise
                processed += len(batch)
                for job_id, event in accepted:
                    self._apply_event_side_effects(job_id, event)
            if sentinel is not None:
                job_id, event, *_ = sentinel
                try:
                    if event:
                        self._replays[job_id] = 0
                        self._replay_contexts[job_id] = event
                    else:
                        job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
                        if job["recording_root"] and self.process_probe(job) != "absent":
                            self.store.mark_waiting_exit(job_id, self.clock(), quarantine=True,
                                reason="worker_recording_process_still_present")
                            self._forget_worker(job_id)
                            self._check_old_worker(self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,)))
                        else:
                            self._finish_recording(job_id, self._handles[job_id].poll_exit_code(), "")
                except BaseException:
                    self._event_buffer.appendleft(sentinel)
                    raise
                processed += 1
            elif not batch:
                break

    def _collect(self):
        self._drain_events()
        for job_id, (future, code, context) in list(self._media_repairs.items()):
            if future.done():
                self._finish_recording(job_id, code, context, future)
        for job_id, context in list(self._replay_contexts.items()):
            if job_id in self._media_repairs:
                continue
            job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
            if self.process_probe(job) == "absent":
                self._finish_orphan(job, self._handles[job_id].poll_exit_code(), context)
            else:
                self.store.mark_waiting_exit(job_id, self.clock(), quarantine=True,
                                             reason="worker_recording_process_still_present")
                self._forget_worker(job_id)
        for job_id, future in list(self._closing.items()):
            if future is None or not future.done():
                continue
            handle = self._handles[job_id]
            reason = ""
            try:
                future.result()
                complete = handle.events_complete
            except Exception as exc:
                reason = f"event_collection_incomplete: {exc}"
                complete = False
            if handle.is_alive() or (not complete and not getattr(handle, "delivery_closed", True)):
                self.store.mark_waiting_exit(job_id, self.clock(), quarantine=True,
                    reason=reason or "worker_delivery_still_open")
                self._closing[job_id] = self._stoppers.submit(handle.stop, 60.0)
                continue
            if handle.forced_stop or not complete:
                reason = reason or ("worker_forced_stop" if handle.forced_stop else "worker_delivery_incomplete")
            try:
                self._events.put_nowait((job_id, reason))
            except queue.Full:
                continue
            self._closing[job_id] = None
        for job_id, handle in list(self._handles.items()):
            if job_id in self._closing:
                continue
            if handle.event_errors:
                self.store.request_stop(job_id, "event_receiver_failed", now=self.clock())
                self._closing[job_id] = self._stoppers.submit(handle.stop, 60.0)
            elif not handle.is_alive():
                self._closing[job_id] = self._stoppers.submit(handle.wait, 10.0)

    def _forget_worker(self, job_id):
        self._admissions.pop(job_id, None)
        job = self.store.row("SELECT exit_code FROM jobs WHERE id=?", (job_id,))
        if job and job["exit_code"] == 20:
            self._force_refresh = True
        self._closing.pop(job_id, None)
        self._handles.pop(job_id, None)
        self._replays.pop(job_id, None)
        self._replay_contexts.pop(job_id, None)

    def _stop_job(self, job_id: str, reason: str):
        self._admissions.pop(job_id, None)
        self.store.request_stop(job_id, reason, now=self.clock())
        if job_id in self._handles and job_id not in self._closing:
            self._closing[job_id] = self._stoppers.submit(self._handles[job_id].stop, 60.0)

    def _identity_reason(self, target):
        return identity_admission(target, self.clock(), max(60, self.scan_interval * 2))

    def _pending_needs_refresh(self, target_id):
        job = self.store.active_job(target_id)
        target = self.store.row('SELECT * FROM targets WHERE id=?', (target_id,))
        return bool(job and job['status'] == 'pending' and not job['pid'] and target
                    and self._identity_reason(target))

    def _commands(self):
        for command in self.store.rows("SELECT * FROM commands WHERE status='pending' ORDER BY created_at,id LIMIT 30"):
            if self._shutdown:
                break
            kind, subject = command["kind"], command["subject"]
            preset_init_args = None
            try:
                with self.store.transaction() as db:
                    db.execute("UPDATE commands SET status='running',started_at=? WHERE id=?", (self.clock(), command["id"]))
                    if kind == "record":
                        if self.test_ended:
                            raise ControlError("test_ended", "本轮隔离测试已让位，只续办文件")
                        self.store.validate_subject(kind, subject)
                        result = self.store.existing_record(subject)
                        if result is None or self._pending_needs_refresh(subject):
                            target = self.store.row("SELECT * FROM targets WHERE id=?", (subject,))
                            if not self.observations.dispatch("manual", target, command["id"]):
                                if getattr(self.room_queries, "throttled", False):
                                    raise ControlError("query_pool_throttled", "查房子进程滞留限流中，已暂停新查房等待自动回收")
                                raise ControlError("query_busy", "手动查询繁忙，请稍后重试")
                            continue
                    else:
                        was_enabled = bool(
                            kind == "instance"
                            and (
                                db.execute("SELECT enabled FROM instances WHERE vmindex=?", (int(subject),)).fetchone()
                                or {"enabled": 0}
                            )["enabled"]
                        )
                        result = self.store.apply_control(command, self.clock())
                        if kind == "instance":
                            enabled_vms = self.store.instance_preset_init_targets(
                                db, int(subject), was_enabled=was_enabled, result=result
                            )
                            if enabled_vms is not None:
                                preset_init_args = (int(subject), enabled_vms)
                    self.store.complete_command(command["id"], result, now=self.clock())
            except ControlError as exc:
                self.store.complete_command(command["id"], error_code=exc.code, message=str(exc), now=self.clock())
            if preset_init_args is not None:
                self._schedule_preset_init(*preset_init_args)

    def _query_results(self):
        for source, meta, subject, result in self.observations.collect():
            if self.test_ended:
                if source == "manual":
                    self.store.complete_command(subject, error_code="test_ended", message="隔离测试已让位")
                continue
            if source == "verify" and isinstance(subject, tuple):
                self._admission_result(meta, *subject, result)
                continue
            if source == "verify":
                self._verifying.pop(subject, None)
            if source == "manual":
                self._manual_result(meta, subject, result)
                continue
            if source == "login":
                self._login_result(meta, subject[0], subject[1], result)
                continue
            with self.store.transaction():
                job = self.store.row("SELECT * FROM jobs WHERE id=?", (subject,)) if source == "verify" else None
                if source == "verify" and (self._shutdown or not job or job["status"] != "starting" or job["event_log_path"]
                                           or job["session_key"] != meta["session_key"]):
                    continue
                accepted = self.store.apply_observation(meta, result.room, self.ended_interval)
            if source != "verify" or not accepted:
                continue
            target = self.store.row("SELECT * FROM targets WHERE id=?", (meta["target_id"],))
            if not target["enabled"] or target["session_key"] != job["session_key"]:
                self.store.request_stop(subject, "live_session_changed", now=self.clock())
            elif result.room.status != RoomStatus.LIVE:
                self.store.defer_start(subject, self.clock(), "prelaunch_not_confirmed_live")
            else:
                self._launch(job, target, result.room, meta["observed_at"])

    def _check_admissions(self):
        if self.test_ended or not self.test_ready:
            return
        for job_id, (token, due) in list(self._admissions.items()):
            if self.clock() < due:
                continue
            target = self.store.row("""SELECT t.* FROM targets t JOIN jobs j ON j.target_id=t.id
                WHERE j.id=? AND j.status IN ('starting','running') AND j.stop_reason IS NULL
                AND j.session_key=t.session_key AND t.enabled=1""", (job_id,))
            if not target or job_id not in self._handles:
                self._admissions.pop(job_id, None)
            else:
                self.observations.dispatch("verify", target, (job_id, token))

    def _admission_result(self, meta, job_id, token, result):
        waiting = self._admissions.get(job_id)
        if not waiting or token != waiting[0] or self._shutdown or not self._daily_ready(force=True):
            return
        self._admissions[job_id] = (token, self.clock() + max(1, self.ended_interval))
        handle = self._handles.get(job_id)
        with self.store.transaction():
            job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
            if not handle or not job or job["status"] not in ("starting", "running") or job["stop_reason"]:
                return
            if not self.store.apply_observation(meta, result.room, self.ended_interval):
                return
            target = self.store.row("SELECT * FROM targets WHERE id=?", (job["target_id"],))
            slot = self.store.row("SELECT job_id FROM instances WHERE vmindex=?", (job["vmindex"],))
            if (result.error or result.room.status != RoomStatus.LIVE or not slot or slot["job_id"] != job_id
                    or not target["enabled"] or target["session_key"] != job["session_key"]
                    or self._identity_reason(target) or result.room.room_id != job["room_id"]
                    or result.room.anchor_uid != handle.spec.expected_anchor_uid):
                return
        if handle.admit(token):
            self._admissions.pop(job_id, None)

    def _session_titles(self):
        now = self.clock()
        progressed = False
        for key, (step, future, deadline) in list(self._title_queries.items()):
            if not future.done() and now < deadline:
                continue
            progressed = True
            del self._title_queries[key]
            room = None
            if future.done():
                try:
                    result = future.result()
                    room = result.room if not result.error and now < deadline else None
                except Exception:
                    logger.warning("本场标题查询失败", exc_info=True)
            title = room.title.strip() if room and isinstance(room.title, str) else ""
            with self.store.transaction() as db:
                name = room.nickname.strip() if room and isinstance(room.nickname,str) else ""
                if (name and room.anchor_uid and (room.nickname_owner_uid or room.anchor_uid) == room.anchor_uid
                        and room.status in (RoomStatus.LIVE,RoomStatus.ENDED)):
                    if db.execute("""UPDATE recording_sessions SET nickname=? WHERE target_id=? AND session_key=?
                            AND anchor_uid=? AND trim(COALESCE(nickname,''))='' AND title_step=?
                            AND arrangement_id IS NULL""", (name,*key,room.anchor_uid,step)).rowcount:
                        db.execute("INSERT OR REPLACE INTO session_names VALUES(?,?,'同 UID 补查')", key)
                if title and room.status in (RoomStatus.LIVE, RoomStatus.ENDED):
                    db.execute("""UPDATE recording_sessions SET title=?,title_observed_at=?,
                        title_step=CASE WHEN trim(COALESCE(nickname,''))='' AND title_step='opening_query'
                            THEN 'opening_done' ELSE 'done' END
                        WHERE target_id=? AND session_key=? AND room_id=? AND anchor_uid=? AND title IS NULL
                          AND arrangement_id IS NULL
                          AND title_step=? AND status IN ('recording','waiting_merge','checking','only_record','review')
                          AND EXISTS (SELECT 1 FROM targets WHERE id=? AND session_key=?)""",
                               (title, now, *key, room.room_id, room.anchor_uid, step, *key))
                db.execute("""UPDATE recording_sessions SET title_step=? WHERE target_id=? AND session_key=?
                    AND title_step=?""", ("opening_done" if step == "opening_query" else "done", *key, step))

        # 降频至 1 Hz 巡检库内待补查标题；已发起的异步结果回收推进状态时立刻顺推下一阶段。
        if not progressed and now < self._next_title_check:
            return
        self._next_title_check = now + 1.0
        if self.store.row("""SELECT 1 FROM recording_sessions
                WHERE title_step<>'done'
                  AND ((title_step IN ('opening_wait','fallback_wait') AND title_deadline<=?)
                       OR (status IN ('checking','only_record','review') AND title_step='opening_done'))
                LIMIT 1""", (now,)):
            with self.store.transaction() as db:
                db.execute("""UPDATE recording_sessions SET title_step='opening_done'
                    WHERE title_step<>'done' AND title_step='opening_wait' AND title_deadline<=?""", (now,))
                db.execute("""UPDATE recording_sessions SET title_step='fallback_wait',title_deadline=?
                    WHERE title_step<>'done' AND status IN ('checking','only_record','review') AND title_step='opening_done'""", (now + 30,))
                db.execute("""UPDATE recording_sessions SET title_step='done'
                    WHERE title_step<>'done' AND title_step='fallback_wait' AND title_deadline<=?""", (now,))
        for row in self.store.rows("""SELECT target_id,session_key,web_rid,title_step,title_deadline FROM recording_sessions
            WHERE title_step<>'done' AND title_step IN ('opening_wait','fallback_wait') ORDER BY title_step DESC,started_at LIMIT 20"""):
            if not self.room_queries.available("title"):
                break
            key = row["target_id"], row["session_key"]
            step = row["title_step"].replace("_wait", "_query")
            with self.store.transaction() as db:
                db.execute("UPDATE recording_sessions SET title_step=? WHERE target_id=? AND session_key=?", (step, *key))
            future = self.room_queries.submit("title", row["web_rid"])
            if future is not None:
                self._title_queries[key] = step, future, row["title_deadline"]
            else:
                with self.store.transaction() as db:
                    db.execute("UPDATE recording_sessions SET title_step=? WHERE target_id=? AND session_key=?",
                               ("opening_done" if step == "opening_query" else "done", *key))

    def _login_result(self, meta, job_id, token, result):
        check = self._login_checks.get(job_id)
        job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
        if not check or token != check[2] or self.clock() >= check[1] or not job or job["status"] not in ("starting", "running"):
            return
        with self.store.transaction():
            accepted = self.store.apply_observation(meta, result.room, self.ended_interval)
            target = self.store.row("SELECT * FROM targets WHERE id=?", (meta["target_id"],))
            reason = ("observation_superseded" if not accepted else
                      "anchor_offline" if target["trusted_status"] == "ended" else
                      "anchor_ended_unconfirmed" if result.room.status == RoomStatus.ENDED else
                      (self._identity_reason(target) or "anchor_live") if result.room.status == RoomStatus.LIVE else "live_status_unknown")
            self.store.record_event(job_id, dict(event="login_status_checked", event_id=uuid.uuid4().hex,
                timestamp=self.clock(), reason=reason, observed_status=result.room.status.value,
                accepted=accepted, query_error=result.error), self.clock())
        if accepted and target["trusted_status"] == "ended":
            self._login_checks.pop(job_id, None)
        else:
            self._login_checks[job_id] = (self.clock() + max(1.0, self.ended_interval), check[1], token)

    def _check_login_status(self):
        """登录页不是下播证据；复用有序观测，以专用槽位及时核对。"""
        now = self.clock()
        for job_id, (due, deadline, token) in list(self._login_checks.items()):
            job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
            target = self.store.row("SELECT * FROM targets WHERE id=?", (job["target_id"],)) if job else None
            if (now >= deadline or not job or job["status"] not in ("starting", "running")
                    or not target or not target["enabled"] or target["session_key"] != job["session_key"]
                    or target["trusted_status"] == "ended"):
                self._login_checks.pop(job_id, None)
                continue
            if now >= due:
                self.observations.dispatch("login", target, (job_id, token))

    def _manual_result(self, meta, command_id, result):
        try:
            with self.store.transaction() as db:
                cmd = self.store.row("SELECT * FROM commands WHERE id=?", (command_id,))
                if not cmd or cmd["status"] != "running":
                    return
                t = self.store.row("SELECT * FROM targets WHERE id=?", (meta["target_id"],))
                existing = self.store.existing_record(t["id"]) if t and t["enabled"] else None
                if existing and self.store.active_job(t["id"])["session_key"] == t["session_key"] and not self._pending_needs_refresh(t['id']):
                    self.store.complete_command(command_id, existing, now=self.clock())
                    return
                if not t or not t["enabled"] or t["control_revision"] != meta["revision"] or t["session_key"] != meta["session_key"]:
                    raise ControlError("target_changed", "主播控制状态已变化，请刷新后重试")
                if not self.store.apply_observation(meta, result.room, self.ended_interval):
                    raise ControlError("target_changed", "已有更新的开播观测，请重试")
                # 查询失败仍可保存有序 UNKNOWN/ENDED 观测，但不改变原有控制标记。
                error = result.error or ("target_not_live" if result.room.status == RoomStatus.ENDED else "live_status_unknown" if result.room.status != RoomStatus.LIVE else None)
                if error:
                    self.store.complete_command(command_id, error_code=error, message={"target_not_live":"主播当前未开播", "live_query_timeout":"开播查询超时", "live_status_unknown":"暂时无法确认开播"}.get(error, "开播查询失败"), now=self.clock())
                    return
                t = self.store.row("SELECT * FROM targets WHERE id=?", (t["id"],))
                if not t["enabled"]:
                    self.store.complete_command(command_id, error_code="target_changed", message="解析结果与已有监控目标重复", now=self.clock())
                    return
                active = self.store.active_job(t['id'])
                if active and active['session_key'] != t['session_key']:
                    self._stop_job(active['id'], 'live_session_changed')
                    self.store.complete_command(command_id, error_code='live_session_changed',
                        message='已换场，旧任务正在结束，请重新查询开录', now=self.clock())
                    return
                admission = self._identity_reason(t)
                if admission:
                    if active and active['status'] == 'pending':
                        db.execute('UPDATE jobs SET error_reason=? WHERE id=?', (admission, active['id']))
                    self.store.complete_command(command_id, error_code=admission,
                        message=('主播在播，但身份标识未齐，等待重新查询后开录' if admission == 'target_identity_incomplete'
                                 else '身份信息已过期，等待重新查询后开录'), now=self.clock())
                    return
                sim_on, origin_on, comp_on = self.store._channel_flags(db, t["id"], t)
                if not (sim_on or origin_on or comp_on):
                    self.store.complete_command(command_id, error_code="no_capture_channel_enabled",
                        message="请至少开启模拟器录制、原始流录制或伴随采集中的一项后再开录", now=self.clock())
                    return
                if self.is_bypass_only() and not (origin_on or comp_on):
                    self.store.complete_command(command_id, error_code="mumu_not_installed",
                        message="本机未安装 MuMu，请先开启原始流或伴随采集后再开录", now=self.clock())
                    return
                db.execute("UPDATE targets SET record_session_key=session_key,suppressed_session=NULL,note=CASE WHEN note LIKE ? THEN NULL ELSE note END,attempts=0,retry_at=0,updated_at=?,control_revision=control_revision+1 WHERE id=?", (NEEDS_FIX + "%", self.clock(), t["id"]))
                self.store._accept_recording(db, t["id"], self.clock(), origin_request=True)
                if active and active["status"] == "pending":
                    job_id = active["id"]
                    db.execute("UPDATE job_control_versions SET revision=(SELECT control_revision FROM targets WHERE id=?) WHERE job_id=?",
                               (t["id"], job_id))
                else:
                    job_id = None
            if not active and t["simulator_enabled"] and not self.is_bypass_only():
                job_id = self.store.create_pending(t["id"], self.clock())
            self.store.complete_command(command_id, dict(target_id=t["id"], job_id=job_id,
                outcome="queued" if job_id else "waiting"), now=self.clock())
        except ControlError as exc:
            self.store.complete_command(command_id, error_code=exc.code, message=str(exc), now=self.clock())

    def _scan(self):
        if self._shutdown:
            return
        now = self.clock()
        if self.auto_scan and not self._scan_requested and now >= self._next_scan and not self._shutdown:
            self._scan_requested = [t["id"] for t in self.store.rows("SELECT id FROM targets WHERE enabled=1 ORDER BY created_at,id")]
            self._next_scan = now + self.scan_interval
        for target_id in self.store.origin_cache.take_requests():
            if target_id not in self._scan_requested and not any(k[1] == target_id for k in self.observations.pending):
                self._scan_requested.append(target_id)
        for target_id in list(self._scan_requested):
            target = self.store.row("SELECT * FROM targets WHERE id=? AND enabled=1", (target_id,))
            if ("login", target_id) in self.observations.pending or ("verify", target_id) in self.observations.pending:
                # 本轮已由优先复核接手，避免紧随其后的周期查询使优先结果过期。
                self._scan_requested.remove(target_id)
                continue
            if not target or self.observations.dispatch("scan", target):
                self._scan_requested.remove(target_id)
            elif not self.room_queries.available("scan"):
                break

    def _collect_instance_futures(self, futures: dict, finish_fn, label: str):
        for vmindex, future in list(futures.items()):
            if not future.done():
                continue
            futures.pop(vmindex)
            try:
                ok = bool(future.result())
            except Exception:
                logger.exception("实例 %s %s异常", vmindex, label)
                ok = False
            finish_fn(vmindex, ok, self.clock())

    def _start_instance_refresh(self):
        self._refresh_started = self.clock()
        self._refresh_future = self._queries.submit(self.pool.refresh)
        self._force_refresh = False
        self._next_refresh = self._refresh_started + self.scan_interval

    def is_bypass_only(self) -> bool:
        return self.mumu_mode == "bypass_only"

    def _finish_boot_instance(self, vmindex: int, ok: bool, now: float):
        if ok:
            self._vm_preflight_probe_failures.pop(int(vmindex), None)
        self.store.finish_boot(vmindex, ok, now)

    def _instances(self):
        """收取实例刷新和自动开机结果，按需刷新掉线实例状态。"""
        from .instance_pool import MumuConfigInvalidError, MumuNotInstalledError
        if self._refresh_future and self._refresh_future.done():
            first = self.discovered_instance_count is None
            try:
                slots = self._refresh_future.result()
            except MumuConfigInvalidError:
                if first:
                    raise
                logger.exception("MUMU_HOME 配置无效，保留原状态")
            except MumuNotInstalledError as exc:
                self._first_refresh_failures = 0
                self.mumu_mode = "bypass_only"
                self.mumu_status_detail = str(exc)
                self.store.bypass_only = True
                self.store.sync_instances([], self.clock() if first else self._refresh_started,
                                          preset=self.preset if first else None, clear_booting=first,
                                          skip_vms=self._shutdowns)
                self.discovered_instance_count = 0
                if first:
                    logger.info("进入无模拟器运行态：%s", exc)
            except subprocess.TimeoutExpired:
                if first:
                    self._next_refresh = self.clock() + INSTANCE_STARTUP_RETRY_SEC
                    self.mumu_status_detail = f"MuMu 实例查询超时，将于 {int(INSTANCE_STARTUP_RETRY_SEC)} 秒后重试探测"
                logger.warning("MuMu 实例查询超时，保留已有实例记录")
            except Exception as exc:
                if first:
                    self._first_refresh_failures += 1
                    delay = INSTANCE_STARTUP_BACKOFF[min(self._first_refresh_failures - 1, len(INSTANCE_STARTUP_BACKOFF) - 1)]
                    self._next_refresh = self.clock() + delay
                    self.mumu_status_detail = f"MuMu 实例探测暂失败（{type(exc).__name__}），将于 {int(delay)} 秒后重试"
                    logger.warning("首次刷新 MuMu 实例列表失败（第 %d 次，%ds 后重试，不切无模拟器态）: %s",
                                   self._first_refresh_failures, int(delay), exc)
                else:
                    logger.exception("实例查询失败，保留原状态")
            else:
                self._first_refresh_failures = 0
                self.mumu_mode = "ready"
                self.mumu_status_detail = ""
                self.store.bypass_only = False
                self.store.sync_instances(slots, self.clock() if first else self._refresh_started,
                                          preset=self.preset if first else None, clear_booting=first,
                                          skip_vms=self._shutdowns)
                self.discovered_instance_count = len(slots)
            self._refresh_future = None
        self._collect_instance_futures(self._boots, self._finish_boot_instance, "自动开机")
        self._collect_idle_shutdowns()
        self._collect_preset_inits()
        if self._shutdown or self.test_ended or self._refresh_future is not None:
            return
        if self.is_bypass_only() and not self._force_refresh:
            return
        due = self.clock() >= self._next_refresh
        if self.discovered_instance_count is not None:
            due = self._force_refresh or (self.auto_scan and due)
        if due:
            self._start_instance_refresh()

    def is_shutting_down(self, vmindex: int) -> bool:
        return vmindex in self._shutdowns

    def _run_preset_init(self, vmindex: int, enabled_vms: list[int]) -> bool:
        """后台执行启用初始化前二次复核实例仍已启用且未进入开机/关机/录制态，避免竞态。"""
        if (
            self._boot_stop.is_set()
            or vmindex in self._boots
            or vmindex in self._shutdowns
            or not self.store.can_init_instance_preset(vmindex)
        ):
            return False
        return self.pool.prepare_recording_preset(
            vmindex,
            enabled_vmindices=enabled_vms,
            force_window_layout=True,
            is_running=None,
            stop_event=self._boot_stop,
        )

    def _schedule_preset_init(self, vmindex: int, enabled_vms: list[int]) -> None:
        if (
            self._shutdown
            or self.test_ended
            or vmindex in self._boots
            or vmindex in self._shutdowns
            or vmindex in self._preset_inits
        ):
            return
        self._preset_inits[vmindex] = self._queries.submit(self._run_preset_init, vmindex, enabled_vms)

    def _collect_preset_inits(self) -> None:
        for vmindex, future in list(self._preset_inits.items()):
            if not future.done():
                continue
            self._preset_inits.pop(vmindex, None)
            if future.cancelled():
                continue
            try:
                future.result()
            except Exception:
                logger.warning("后台写入实例 %s 静默录播预设异常（不影响后续录播）", vmindex, exc_info=True)

    def _collect_idle_shutdowns(self):
        now = self.clock()
        for vmindex, future in list(self._shutdowns.items()):
            if not future.done():
                continue
            self._shutdowns.pop(vmindex)
            self._next_idle_check = 0.0
            try:
                ok, reason = future.result()
                ok, reason = bool(ok), str(reason)
            except Exception:
                logger.exception("实例 %s 闲时自动关机异常", vmindex)
                ok, reason = False, "shutdown_failed"
            if ok:
                self._idle_since.pop(vmindex, None)
                self._shutdown_retry_at.pop(vmindex, None)
                self._vm_preflight_probe_failures.pop(int(vmindex), None)
                self.store.finish_idle_shutdown(vmindex, now)
                logger.info("实例 %s 已完成闲时自动关机", vmindex)
            elif reason != "cancelled":
                self._shutdown_retry_at[vmindex] = now + 1800.0
                if reason == "lock_busy":
                    self._idle_since.pop(vmindex, None)

    def _idle_shutdown(self):
        """在凌晨闲时窗口内，对连续空闲达阈值的已启用实例串行执行持锁关机。"""
        if self.discovered_instance_count is None or self.is_bypass_only():
            return
        now = self.clock()
        if now < self._next_idle_check:
            return
        self._next_idle_check = now + IDLE_SHUTDOWN_CHECK_INTERVAL_SEC
        rows = self.store.rows("SELECT vmindex,enabled,status,job_id FROM instances ORDER BY vmindex")
        active_vms = {
            int(r["vmindex"])
            for r in self.store.rows(
                "SELECT DISTINCT vmindex FROM jobs WHERE vmindex IS NOT NULL AND status IN ('starting','running','stopping','needs_reconcile')"
            )
        }
        eligible_vms: list[int] = []
        seen_vms: set[int] = set()
        for row in rows:
            vm = int(row["vmindex"])
            seen_vms.add(vm)
            is_clean_idle = (
                bool(row["enabled"])
                and row["status"] == "idle"
                and not row["job_id"]
                and vm not in active_vms
                and vm not in self._boots
                and vm not in self._shutdowns
                and vm not in self._preset_inits
                and vm not in self._preempt_claims
            )
            if is_clean_idle:
                self._idle_since.setdefault(vm, now)
                eligible_vms.append(vm)
            else:
                self._idle_since.pop(vm, None)
        for vm in list(self._idle_since):
            if vm not in seen_vms:
                self._idle_since.pop(vm, None)
        for vm in list(self._shutdown_retry_at):
            if vm not in seen_vms:
                self._shutdown_retry_at.pop(vm, None)
        if (
            self._shutdown
            or self.test_ended
            or self.observer is not None
            or self._boots
            or self._shutdowns
            or self._needs_idle_instance
            or not eligible_vms
            or not hasattr(self.pool, "shutdown_instance")
        ):
            return
        cfg = load_emulator_config(self.store.path.parent)
        if not cfg.idle_shutdown_enabled:
            return
        local_hour = self.local_time_fn(now).tm_hour
        if not in_idle_shutdown_window(local_hour, cfg.idle_shutdown_start_hour, cfg.idle_shutdown_end_hour):
            return
        idle_sec = cfg.idle_shutdown_idle_minutes * 60
        for vm in eligible_vms:
            if now < self._shutdown_retry_at.get(vm, 0.0):
                continue
            if now - self._idle_since.get(vm, now) >= idle_sec:
                self._shutdowns[vm] = self._queries.submit(self.pool.shutdown_instance, vm, self._boot_stop)
                return

    def _reconcile_targets(self):
        now = self.clock()
        for target in self.store.rows("""WITH candidates AS (
                SELECT id FROM targets WHERE enabled=1
                UNION ALL
                SELECT t.id FROM jobs active JOIN targets t ON t.id=active.target_id
                    WHERE active.status IN ('pending','starting','running','stopping','needs_reconcile')
                      AND t.enabled=0
            )
            SELECT t.*,j.id AS active_id,j.status AS active_status,
            j.session_key AS active_session,j.room_id AS active_room,j.stop_reason AS active_stop
            FROM candidates c JOIN targets t ON t.id=c.id
            LEFT JOIN jobs j ON j.target_id=t.id
                AND j.status IN ('pending','starting','running','stopping','needs_reconcile')
            ORDER BY t.created_at,t.rowid"""):
            active = target["active_id"]
            if active:
                if target["active_status"] == "needs_reconcile":
                    continue
                if target["active_status"] == "stopping":
                    if active in self._handles and active not in self._closing:
                        self._stop_job(active, target["active_stop"] or "manual_stop")
                elif not target["enabled"]:
                    self._stop_job(active, "target_removed")
                elif target["trusted_status"] == "ended":
                    self._stop_job(active, "anchor_offline")
                elif (target["session_key"] != target["active_session"] or
                      (target["room_id"] and target["active_room"] and target["room_id"] != target["active_room"])):
                    self._stop_job(active, "live_session_changed")
                elif not target["simulator_enabled"]:
                    self._stop_job(active, "simulator_disabled")
                continue
            if self._shutdown or self.test_ended or not target["enabled"]:
                continue
            ready = (target["trusted_status"] == "live" and target["observed_status"] == "live"
                     and not self.is_bypass_only()
                     and bool(target["simulator_enabled"])
                     and self._identity_reason(target) is None
                     and (target["auto_record"] or (target["record_session_key"] and target["record_session_key"] == target["session_key"]))
                     and not (target["suppressed_session"] and target["suppressed_session"] == target["session_key"])
                     and not (target["note"] or "").startswith(NEEDS_FIX) and now >= target["retry_at"])
            if ready:
                self.store.create_pending(target["id"], now)

    def _set_pending_reason(self, job: dict, reason: str | None):
        if job.get("error_reason") == reason:
            return
        with self.store.transaction() as db:
            db.execute("UPDATE jobs SET error_reason=? WHERE id=? AND status='pending' AND error_reason IS NOT ?",
                       (reason, job["id"], reason))
        job["error_reason"] = reason

    def _claim_and_verify(self, job: dict, target: dict, vmindex: int, now: float) -> bool:
        if not self.store.claim(job["id"], vmindex, now):
            return False
        self._idle_since.pop(vmindex, None)
        self._demanded_locks = {pair for pair in self._demanded_locks if pair[0] != job["id"]}
        if self.observations.dispatch("verify", target, job["id"]):
            self._verifying[job["id"]] = True
        return True

    def _initiate_preempt(self, victim_job_id: str, victim_vm: int, waiter_job_id: str, now: float):
        self._preempt_claims[victim_vm] = (waiter_job_id, now + 90.0)
        self._stop_job(victim_job_id, "preempted")

    @staticmethod
    def _login_pref_rank(logged_in, high: bool) -> int:
        return (0 if logged_in else 1) if high else (1 if logged_in else 0)

    def _recent_session_login_blocked(self, target_id: str, session_key: str | None) -> bool:
        """查询当前主播同场次最近一次非抢占已结束任务是否命中登录强阻断（退出码 15 或 login_blocked）。"""
        if not session_key:
            return False
        row = self.store.row(
            """SELECT exit_code, error_reason FROM jobs
               WHERE target_id=? AND session_key=? AND ended_at IS NOT NULL
                 AND COALESCE(stop_reason, '') <> 'preempted'
               ORDER BY ended_at DESC, rowid DESC LIMIT 1""",
            (target_id, session_key),
        )
        return bool(row and (row["exit_code"] == 15 or row["error_reason"] == "login_blocked"))

    def _lock_busy(self, vm: int, job: dict, now: float, unavailable: set[int]) -> bool | None:
        if self.observer and vm != self.observer.vmindex:
            return True
        if vm in unavailable:
            return True
        job_id = job["id"]
        mono_now = time.monotonic()
        if not self.observer and mono_now < self._lock_busy_until.get(vm, 0.0):
            occupied = True
        else:
            try:
                occupied = instance_priority.busy(vm)
            except (OSError, ValueError):
                if self.observer:
                    self._yield_test("无法核对共享实例锁")
                    return None
                return False
            if occupied:
                if not self.observer:
                    self._lock_busy_until[vm] = mono_now + LOCK_PROBE_COOLDOWN_SEC
            else:
                self._lock_busy_until.pop(vm, None)
        if not occupied:
            return False
        if self.observer:
            self._yield_test("共享实例已被其他进程占用")
            return None
        unavailable.add(vm)
        if (job_id, vm) not in self._demanded_locks or job.get("error_reason") != "instance_busy":
            instance_priority.demand(self.store, job_id, vm, now)
            self._demanded_locks.add((job_id, vm))
            job["error_reason"] = "instance_busy"
        return True

    def _first_available(self, items, vm_of, job: dict, now: float, unavailable: set[int]):
        """按既定顺序找第一台未被共享锁占用的候选，命中即停，避免误向无关实例写抢占需求。"""
        for item in items:
            busy_res = self._lock_busy(vm_of(item), job, now, unavailable)
            if busy_res is None:
                return None, True
            if not busy_res:
                return item, False
        return None, False

    def _dispatch_bound(self, job: dict, target: dict, bound_vm: int, priority: int, now: float, ctx: dict) -> bool:
        """处理绑定固定实例的任务；返回 False 表示本轮需立即中止（如隔离测试让位）。"""
        job_id = job["id"]
        slot = ctx["inst_map"].get(bound_vm)
        if not slot or slot["reason"] == "not_discovered":
            self._set_pending_reason(job, "bound_instance_not_found")
            return True
        if slot["status"] == "reconcile":
            self._set_pending_reason(job, "bound_instance_reconcile")
            return True
        if not slot["enabled"]:
            self._set_pending_reason(job, "bound_instance_disabled")
            return True
        if (
            bound_vm in ctx["claimed_vms"]
            or bound_vm in self._preempt_claims
            or bound_vm in self._shutdowns
            or bound_vm in self._preset_inits
        ):
            self._set_pending_reason(job, "bound_instance_busy")
            return True
        if slot["status"] == "idle" and not slot["job_id"]:
            busy_res = self._lock_busy(bound_vm, job, now, ctx["unavailable"])
            if busy_res is None:
                return False
            if not busy_res and self._claim_and_verify(job, target, bound_vm, now):
                ctx["claimed_vms"].add(bound_vm)
            return True
        if slot["status"] == "booting":
            self._set_pending_reason(job, None)
            return True
        if slot["status"] == "offline" and not slot["job_id"]:
            if ctx["bootable"](bound_vm):
                busy_res = self._lock_busy(bound_vm, job, now, ctx["unavailable"])
                if busy_res is None:
                    return False
                if not busy_res:
                    self._set_pending_reason(job, None)
                    ctx["queue_boot"](bound_vm)
            else:
                # 处于开机失败冷却或外部占用等待中，不误报为绑定实例被他任务占用。
                self._set_pending_reason(job, None)
            return True
        occ = ctx["active_by_vm"].get(bound_vm)
        if occ and occ["status"] in ("starting", "running"):
            occ_is_owner = occ["bound_vmindex"] is not None and int(occ["bound_vmindex"]) == bound_vm
            if not occ_is_owner or priority < int(occ["priority"]):
                self._initiate_preempt(occ["id"], bound_vm, job_id, now)
                return True
        self._set_pending_reason(job, "bound_instance_busy")
        return True

    def _dispatch_auto(self, job: dict, target: dict, priority: int, now: float, ctx: dict) -> bool:
        """处理未绑定实例的自动分配任务；返回 False 表示本轮需立即中止。"""
        job_id = job["id"]
        high = priority in (0, 1)
        login_blocked_borrow = (
            priority == 2 and self._recent_session_login_blocked(job["target_id"], job["session_key"])
        )
        want_logged = high or login_blocked_borrow
        inst_map = ctx["inst_map"]
        bound_vms = ctx["bound_vms"]
        pending_bound_vms = ctx["pending_bound_vms"]
        claimed_vms = ctx["claimed_vms"]
        unavailable = ctx["unavailable"]
        bootable = ctx["bootable"]
        find_victim = ctx["find_victim"]

        idle_pool = [
            slot for vm, slot in inst_map.items()
            if slot["enabled"]
            and slot["status"] == "idle"
            and not slot["job_id"]
            and slot["boot_retry_at"] <= now
            and vm not in claimed_vms
            and vm not in pending_bound_vms
            and vm not in self._preempt_claims
            and vm not in self._shutdowns
            and vm not in self._preset_inits
            and (not self.observer or vm == self.observer.vmindex)
        ]
        idle_pool.sort(
            key=lambda s: (
                self._login_pref_rank(s["douyin_logged_in"], want_logged),
                1 if int(s["vmindex"]) in bound_vms else 0,
                int(s["vmindex"]),
            )
        )

        # 对称偏好选机：高／中优先级优先已登录机，低优先级平时优先未登录机；
        # 低优先级本场命中登录强阻断后临时允许借用空闲／可开机已登录机，但绝不触发抢占。
        pref_idle = [s for s in idle_pool if bool(s["douyin_logged_in"]) == want_logged]
        best_pref, aborted = self._first_available(pref_idle, lambda s: int(s["vmindex"]), job, now, unavailable)
        if aborted:
            return False
        if best_pref is not None:
            chosen = int(best_pref["vmindex"])
            if self._claim_and_verify(job, target, chosen, now):
                claimed_vms.add(chosen)
            return True
        pref_booting = any(
            bool(inst_map[vm]["douyin_logged_in"]) == want_logged and vm not in pending_bound_vms
            for vm in ctx["booting_vms"]
        )
        pref_offline = sorted(
            [
                vm for vm, slot in inst_map.items()
                if bool(slot["douyin_logged_in"]) == want_logged and bootable(vm) and vm not in pending_bound_vms
            ],
            key=lambda vm: (1 if vm in bound_vms else 0, inst_map[vm]["boot_attempts"], vm),
        )
        best_pref_off, aborted = self._first_available(pref_offline, lambda vm: vm, job, now, unavailable)
        if aborted:
            return False
        if pref_booting or best_pref_off is not None:
            if best_pref_off is not None:
                ctx["queue_boot"](best_pref_off)
            return True
        if high and (victim := find_victim(priority, logged_in_only=True, high_pref=True)):
            self._initiate_preempt(victim["id"], int(victim["vmindex"]), job_id, now)
            return True
        idle_pool = [s for s in idle_pool if bool(s["douyin_logged_in"]) != want_logged]

        best_idle, aborted = self._first_available(idle_pool, lambda s: int(s["vmindex"]), job, now, unavailable)
        if aborted:
            return False
        if best_idle is not None:
            chosen = int(best_idle["vmindex"])
            if self._claim_and_verify(job, target, chosen, now):
                claimed_vms.add(chosen)
            return True

        # 无空闲可用实例时，有正在开机或可开机实例则先按需开机，不打断在录场次。
        auto_booting = any(vm not in pending_bound_vms for vm in ctx["booting_vms"])
        offline_pool = sorted(
            [vm for vm in inst_map if bootable(vm) and vm not in pending_bound_vms],
            key=lambda vm: (
                self._login_pref_rank(inst_map[vm]["douyin_logged_in"], want_logged),
                1 if vm in bound_vms else 0,
                inst_map[vm]["boot_attempts"],
                vm,
            ),
        )
        best_offline, aborted = self._first_available(offline_pool, lambda vm: vm, job, now, unavailable)
        if aborted:
            return False
        if auto_booting or best_offline is not None:
            if best_offline is not None:
                ctx["queue_boot"](best_offline)
            return True

        # 全忙（无空机、无可开机且无正在开机实例），高优先级平滑抢占更低优先级非绑定任务。
        if priority < 2:
            if victim := find_victim(priority, logged_in_only=False, high_pref=high):
                self._initiate_preempt(victim["id"], int(victim["vmindex"]), job_id, now)
        return True

    def _dispatch(self):
        now = self.clock()
        for job in self.store.rows("SELECT * FROM jobs WHERE status='stopping' AND pid IS NULL AND event_log_path IS NULL"):
            if job["id"] not in self._handles and job["id"] not in self._waiting_exit and job["id"] not in self._replays:
                self._verifying.pop(job["id"], None)
                self.store.finish_job(job["id"], 0, now, True, "cancelled_before_launch")
        if self._shutdown or self.test_ended or not self.test_ready or self.discovered_instance_count is None:
            return
        # 被新观测淘汰的启动复核留在 starting，下轮重新获取有界查询槽位。
        for job in self.store.rows("SELECT * FROM jobs WHERE status='starting' AND pid IS NULL AND event_log_path IS NULL ORDER BY created_at,rowid"):
            if job["id"] not in self._verifying and job["id"] not in self._handles:
                target = self.store.row("SELECT * FROM targets WHERE id=?", (job["target_id"],))
                reason = self._identity_reason(target)
                if reason in {'target_identity_incomplete', 'target_identity_stale'}:
                    self.store.defer_start(job['id'], now, reason)
                    continue
                if self.observations.dispatch("verify", target, job["id"]):
                    self._verifying[job["id"]] = True

        # 热路径先查 pending，空闲时直接早退，避免每 0.1s 无谓扫描实例与活跃任务表。
        pending_rows = self.store.rows(
            """SELECT j.*, t.raw AS t_raw, t.priority, t.bound_vmindex, t.retry_at, t.enabled AS t_enabled,
                      t.observed_status, t.observed_at, t.room_id AS t_room_id, t.anchor_uid AS t_anchor_uid,
                      t.session_key AS t_session_key, t.simulator_enabled
               FROM jobs j JOIN targets t ON t.id=j.target_id
               WHERE j.status='pending'
               ORDER BY t.priority ASC, j.created_at ASC, j.rowid ASC"""
        )
        if not pending_rows:
            self._needs_idle_instance = False
            self._preempt_claims.clear()
            self._demanded_locks.clear()
            return

        ready_pending = []
        for row in pending_rows:
            if not row["t_enabled"] or not row["simulator_enabled"] or row["t_session_key"] != row["session_key"]:
                continue
            target_view = dict(
                observed_status=row["observed_status"],
                observed_at=row["observed_at"],
                room_id=row["t_room_id"],
                anchor_uid=row["t_anchor_uid"],
            )
            reason = self._identity_reason(target_view)
            if reason:
                self._set_pending_reason(row, reason)
                continue
            if now < row["retry_at"]:
                continue
            ready_pending.append(row)

        pending_ids = {r["id"] for r in pending_rows}
        if self._demanded_locks:
            self._demanded_locks = {pair for pair in self._demanded_locks if pair[0] in pending_ids}
        if not ready_pending:
            self._needs_idle_instance = False
            for vm, (waiter_id, expires_at) in list(self._preempt_claims.items()):
                if now >= expires_at or waiter_id not in pending_ids:
                    self._preempt_claims.pop(vm, None)
            return

        all_instances = self.store.rows("SELECT * FROM instances ORDER BY vmindex")
        inst_map = {int(r["vmindex"]): r for r in all_instances}
        bound_vms = {
            int(r["bound_vmindex"])
            for r in self.store.rows("SELECT DISTINCT bound_vmindex FROM targets WHERE enabled=1 AND bound_vmindex IS NOT NULL")
        }
        active_by_vm = {
            int(row["vmindex"]): row
            for row in self.store.rows(
                """SELECT j.*, t.priority, t.bound_vmindex, i.douyin_logged_in
                   FROM jobs j JOIN targets t ON t.id=j.target_id
                   LEFT JOIN instances i ON i.vmindex=j.vmindex
                   WHERE j.vmindex IS NOT NULL AND j.status IN ('starting','running','stopping','needs_reconcile')"""
            )
        }

        # 清理失效或已完成释放的抢占过渡预留。
        for vm, (waiter_id, expires_at) in list(self._preempt_claims.items()):
            occ = active_by_vm.get(vm)
            if now >= expires_at or waiter_id not in pending_ids or not occ or occ["status"] != "stopping":
                self._preempt_claims.pop(vm, None)

        pending_bound_vms = {int(r["bound_vmindex"]) for r in ready_pending if r["bound_vmindex"] is not None}
        claimed_vms: set[int] = set()
        unavailable: set[int] = set()
        boot_candidates: list[int] = []
        booting_vms = {vm for vm, slot in inst_map.items() if slot["enabled"] and slot["status"] == "booting"}

        def bootable_slot(vm: int) -> bool:
            slot = inst_map.get(vm)
            return bool(
                slot
                and slot["enabled"]
                and slot["status"] == "offline"
                and not slot["job_id"]
                and slot["boot_retry_at"] <= now
                and slot["reason"] in BOOTABLE_OFFLINE_REASONS
                and vm not in unavailable
                and vm not in self._shutdowns
                and vm not in self._preset_inits
                and (not self.observer or vm == self.observer.vmindex)
            )

        def queue_boot(vm: int):
            if vm not in boot_candidates:
                boot_candidates.append(vm)

        def find_victim(priority: int, *, logged_in_only: bool = False, high_pref: bool = False) -> dict | None:
            candidates = [
                occ for vm, occ in active_by_vm.items()
                if vm not in self._preempt_claims
                and vm not in claimed_vms
                and vm not in pending_bound_vms
                and inst_map.get(vm, {}).get("enabled")
                and (not logged_in_only or inst_map.get(vm, {}).get("douyin_logged_in"))
                and occ["status"] in ("starting", "running")
                and not (occ["bound_vmindex"] is not None and int(occ["bound_vmindex"]) == vm)
                and priority < int(occ["priority"])
            ]
            if not candidates:
                return None
            return min(
                candidates,
                key=lambda r: (
                    -int(r["priority"]),                                   # 优先抢最低优先级（低先于中）
                    0 if int(r["vmindex"]) in bound_vms else 1,            # 同级优先让临时借用别家绑定机者退位
                    0 if (high_pref and r["douyin_logged_in"]) else 1,     # 高等优先抢已登录机
                    -(r["started_at"] if r["started_at"] is not None else r["created_at"]),  # 最晚开录先让位
                    int(r["vmindex"]),
                ),
            )

        ctx = dict(
            inst_map=inst_map,
            bound_vms=bound_vms,
            active_by_vm=active_by_vm,
            pending_bound_vms=pending_bound_vms,
            claimed_vms=claimed_vms,
            unavailable=unavailable,
            booting_vms=booting_vms,
            bootable=bootable_slot,
            queue_boot=queue_boot,
            find_victim=find_victim,
        )

        for job in ready_pending:
            job_id = job["id"]
            if any(waiter == job_id for waiter, _ in self._preempt_claims.values()):
                continue
            target = dict(id=job["target_id"], raw=job["t_raw"])
            priority = int(job["priority"])
            bound_vm = job["bound_vmindex"]
            ok = (
                self._dispatch_bound(job, target, int(bound_vm), priority, now, ctx)
                if bound_vm is not None
                else self._dispatch_auto(job, target, priority, now, ctx)
            )
            if not ok:
                return
        # 仅当存在真正能使用空闲/可开机槽位的就绪 pending 任务时才阻断闲时关机（排除因绑定停用/失联/对账卡住的待派发项）。
        self._needs_idle_instance = any(
            job.get("error_reason") not in ("bound_instance_not_found", "bound_instance_disabled", "bound_instance_reconcile")
            for job in ready_pending
        )

        if not self._boots and not self._shutdowns and boot_candidates:
            vmindex = self.store.claim_boot(now, unavailable=unavailable, preferred_vms=boot_candidates)
            if vmindex is not None:
                self._idle_since.pop(vmindex, None)
                if self.observer and (vmindex != self.observer.vmindex or not self._daily_ready(force=True)):
                    self.store.finish_boot(vmindex, False, now, cancelled=True)
                    return
                enabled_vms = [int(r["vmindex"]) for r in all_instances if r["enabled"]]
                self._boots[vmindex] = self._queries.submit(
                    self.pool.boot_instance, vmindex, self._boot_stop, enabled_vmindices=enabled_vms
                )

    def _prelaunch_reboot_decision(self, job: dict) -> tuple[str, bool]:
        """T167：判断本次启动是否需要在换新主播前持锁原地洗内存，或标记为连续准入探针重试。"""
        vm = int(job["vmindex"])
        preflight_probe_retry = self._vm_preflight_probe_failures.get(vm, 0) >= 1
        prelaunch_reason = ""
        prev = self.store.row(
            """SELECT target_id FROM jobs
               WHERE vmindex=? AND id<>? AND (pid IS NOT NULL OR event_log_path IS NOT NULL)
               ORDER BY COALESCE(ended_at, started_at, created_at) DESC, rowid DESC
               LIMIT 1""",
            (vm, job["id"]),
        )
        if prev is not None and prev["target_id"] != job["target_id"]:
            getter = getattr(self.pool, "get_instance_metrics", None)
            metrics = None
            if callable(getter):
                try:
                    metrics = getter(vm)
                except Exception:
                    metrics = None
            if metrics is not None:
                rss = int(getattr(metrics, "rss_bytes", 0) or 0)
                created = float(getattr(metrics, "create_time", 0.0) or 0.0)
                uptime = max(0.0, self.clock() - created) if created > 0 else 0.0
                if self._prelaunch_reboot_memory_bytes > 0 and rss >= self._prelaunch_reboot_memory_bytes:
                    prelaunch_reason = "switch_streamer_high_memory"
                    logger.info(
                        "实例 %s 切换新主播前物理内存达 %.2f GiB（阈值 %.2f GiB），排期持锁原地重启洗内存",
                        vm, rss / (1024 ** 3), self._prelaunch_reboot_memory_bytes / (1024 ** 3),
                    )
                elif self._prelaunch_reboot_uptime_sec > 0 and uptime >= self._prelaunch_reboot_uptime_sec:
                    prelaunch_reason = "switch_streamer_long_uptime"
                    logger.info(
                        "实例 %s 切换新主播前已连续运行 %.2f 小时（阈值 %.2f 小时），排期持锁原地重启洗内存",
                        vm, uptime / 3600.0, self._prelaunch_reboot_uptime_sec / 3600.0,
                    )
        return prelaunch_reason, preflight_probe_retry

    def _launch(self, job: dict, target: dict, room: ResolvedRoom, observed_at=None):
        if self._shutdown or not self._daily_ready(force=True):
            return
        job_id = job["id"]
        reason = self._identity_reason(target)
        if not valid_identity_id(room.room_id) or not valid_identity_id(room.anchor_uid):
            reason = 'target_identity_incomplete'
        if reason:
            self.store.defer_start(job_id, self.clock(), reason)
            return
        attempt = self.store.row("SELECT COALESCE(MAX(attempt),0)+1 n FROM launch_attempts WHERE job_id=?",
                                 (job_id,))["n"]
        journal = self.store.path.parent / "events" / f"{job_id}-{attempt:04d}.ndjson"
        key = (job["target_id"], job["session_key"])
        saved = self.store.row("""SELECT COALESCE(
            (SELECT recording_root FROM recording_sessions WHERE target_id=? AND session_key=?),
            (SELECT recording_root FROM jobs WHERE target_id=? AND session_key=? AND recording_root IS NOT NULL
             ORDER BY created_at,rowid LIMIT 1)) AS root""", (*key, *key))["root"]
        if not saved:
            bound = self.store.row("""SELECT recording_root FROM recording_sessions
                WHERE target_id=? AND room_id=? AND anchor_uid=? AND recording_root IS NOT NULL
                ORDER BY started_at LIMIT 1""", (job["target_id"], room.room_id, room.anchor_uid))
            saved = bound and bound["recording_root"]
        root = Path(saved) if saved else self.output_dir
        staging = root / "_录制中"
        try:
            if not recording_archive.stable(staging) or (saved and not root.is_dir()):
                raise OSError(f"原录像根不可用：{root}")
            staging.mkdir(parents=not saved, exist_ok=True)
            if saved:
                with tempfile.TemporaryFile(dir=staging) as probe:
                    probe.write(b"1")
                    probe.flush()
        except OSError as exc:
            self.store.defer_start(job_id, self.clock(), f"无法创建录像暂存目录 {staging}：{exc}")
            return
        _, capture_max_size, capture_bit_rate, capture_max_fps = resolve_capture_settings(
            load_emulator_config(self.store.path.parent), job["target_id"]
        )
        prelaunch_reboot_reason, preflight_probe_retry = self._prelaunch_reboot_decision(job)
        spec = WorkerLaunchSpec(vmindex=job["vmindex"], target=room.room_id,
            output_dir=staging / job_id, target_kind="room_id",
            web_rid=room.web_rid, expected_anchor_uid=getattr(room, "anchor_uid", None),
            allow_unconfirmed_identity=bool(target["allow_unconfirmed"]), job_id=job_id,
            event_log_path=journal, log_path=journal.with_suffix(".log"), segment_duration_sec=self.segment_duration,
            navigation_timeout_sec=self.navigation_timeout, require_local_tools=self.require_local_tools,
            session_key=job["session_key"], capture_max_size=capture_max_size,
            capture_bit_rate=capture_bit_rate, capture_max_fps=capture_max_fps,
            audio_only_room=bool(getattr(room, "is_audio_only", False)),
            prelaunch_reboot_reason=prelaunch_reboot_reason,
            preflight_probe_retry=preflight_probe_retry)
        # 先保存启动意图和产物关联，覆盖 Popen 后写 PID 前的异常窗口。
        with self.store.transaction() as db:
            saved = db.execute("""UPDATE jobs SET room_id=?,event_log_path=?,launch_intent_at=?,recording_root=?
                WHERE id=? AND status='starting' AND event_log_path IS NULL""",
                               (room.room_id, str(journal), self.clock(), str(root), job_id))
            if not saved.rowcount:
                return
            admission = [room.room_id, room.anchor_uid, room.nickname, room.web_rid,
                         self.clock() if observed_at is None else observed_at]
            db.execute("""INSERT INTO launch_attempts(job_id,attempt,vmindex,journal,admission,started)
                       VALUES(?,?,?,?,?,?)""", (job_id,attempt,job["vmindex"],str(journal),json.dumps(admission),self.clock()))
        handle = self.handle_factory(spec=spec, on_event=lambda event: self._events.put_nowait((job_id, event, attempt)))
        self._handles[job_id] = handle
        try:
            handle.start()
        except Exception as exc:
            logger.exception("Worker 启动失败")
            if handle.is_alive():
                raise
            else:
                self._handles.pop(job_id, None)
                # 启动失败计入失败次数，使退避间隔逐次加长。
                with self.store.transaction() as db:
                    db.execute("UPDATE launch_attempts SET ended=?,reason=? WHERE job_id=? AND attempt=?",
                               (self.clock(), str(exc), job_id, attempt))
                    db.execute("UPDATE targets SET attempts=attempts+1 WHERE id=?", (target["id"],))
                self.store.finish_job(job_id, 30, self.clock(), True, f"launch_failed: {exc}")
        else:
            # 写 PID 失败必须进入服务的存储故障收尾，句柄仍归本主控。
            self.store.mark_launched(job_id, handle, str(journal), self.clock())

    def _lazy_tick_procs(self):
        if self._tick_procs_active:
            if self._tick_procs is None:
                self._tick_procs = snapshot_processes()
            return self._tick_procs
        return snapshot_processes()

    def _inspect_process(self, job):
        checks = self.store.rows("""SELECT process,source,work FROM segment_checks
            WHERE job_id=? AND process IS NOT NULL AND run_id=?""", (job["id"],job["worker_run_id"]))
        status = inspect_job_process(dict(job,checks=checks), procs=self._lazy_tick_procs)
        if status == "absent" and job["vmindex"] is not None and job["status"] != "archive_failed":
            launch = self.store.row("SELECT outcome FROM launch_attempts WHERE job_id=? AND ended IS NULL",
                                    (job["id"],))
            if launch and launch["outcome"] == "acquired":
                try:
                    if instance_priority.busy(job["vmindex"]):
                        return "unknown"
                except OSError:
                    return "unknown"
        return status

    def _postpone_job(self, job_id, reason, journal_size=None):
        now = self.clock()
        with self.store.transaction() as db:
            db.execute("""INSERT INTO job_rechecks VALUES(?,?,?,1,?,?) ON CONFLICT(job_id) DO UPDATE SET
                attempts=attempts+1,due=?+MIN(300,10*(1<<MIN(attempts,5))),reason=excluded.reason,
                journal_size=excluded.journal_size""", (job_id,now,now+10,reason,journal_size,now))

    def _retry_jobs(self):
        now = self.clock()
        if now < self._next_recheck:
            return
        self._next_recheck = now+5
        for job in self.store.rows("""SELECT j.id,j.vmindex,j.event_log_path,j.error_reason,r.journal_size
                FROM jobs j LEFT JOIN job_rechecks r ON j.id=r.job_id
                WHERE j.status IN ('needs_reconcile','archive_failed') AND COALESCE(r.due,0)<=?
                ORDER BY COALESCE(r.due,0),j.rowid LIMIT 4""", (now,)):
            key = job["id"]
            if key in self._handles or key in self._replays or key in self._media_repairs:
                continue
            if job["journal_size"] is not None:
                try:
                    size = Path(job["event_log_path"]).stat().st_size
                except (OSError,TypeError):
                    size = -1
                lock_released = False
                if size == job["journal_size"] and job["error_reason"] == "instance_lock_unconfirmed" and job["vmindex"] is not None:
                    try:
                        lock_released = not instance_priority.busy(job["vmindex"])
                    except (OSError, ValueError):
                        lock_released = False
                if size == job["journal_size"] and not lock_released:
                    self._postpone_job(key, "等待取锁日志补齐", size)
                    continue
            self.reconcile(key)

    def reconcile(self, selected_job: str | None = None):
        own_scope = not self._tick_procs_active
        if own_scope:
            self._tick_procs_active = True
            self._tick_procs = None
        try:
            sql = "SELECT * FROM jobs WHERE status IN ('starting','running','stopping','needs_reconcile','archive_failed')"
            params = ()
            if selected_job:
                sql += " AND id=?"
                params = (selected_job,)
            for job in self.store.rows(sql, params):
                job_id = job["id"]
                if job_id in self._handles or job_id in self._verifying or job_id in self._replays or job_id in self._media_repairs:
                    continue
                if job["status"] == "archive_failed":
                    retry = self.store.row("SELECT * FROM job_archive_retries WHERE job_id=?", (job_id,))
                    if retry and self.process_probe(job) == "absent":
                        self._finish_recording(job_id, retry["process_code"], retry["context"])
                    else:
                        self._postpone_job(job_id, "等待原任务文件处理者退出或补齐归档依据")
                    continue
                if not job["event_log_path"] and not job["pid"] and job["status"] in ("starting", "stopping"):
                    self.store.finish_job(job_id, 0, self.clock(), True, "cancelled_before_launch")
                    continue
                self._check_old_worker(job)
        finally:
            if own_scope:
                self._tick_procs_active = False
                self._tick_procs = None

    def _check_old_worker(self, job):
        job_id, now = job["id"], self.clock()
        status = self.process_probe(job)
        deadline = job["old_worker_deadline"]
        if status == "absent":
            self._waiting_exit.pop(job_id, None)
            self.store.mark_waiting_exit(job_id, now, reason="replaying_worker_events")
            self._replays[job_id] = 0
        elif status == "alive" and (deadline is None or now < deadline):
            self._waiting_exit[job_id] = deadline if deadline is not None else now + OLD_WORKER_EXIT_WAIT_SEC
            if job["error_reason"] != "waiting_old_worker_exit":
                self.store.mark_waiting_exit(job_id, now, deadline=self._waiting_exit[job_id])
        else:
            self._waiting_exit.pop(job_id, None)
            reason = "old_worker_did_not_exit" if status == "alive" else "unowned_process_requires_reconciliation"
            if job["error_reason"] != reason:
                self.store.mark_waiting_exit(job_id, now, reason=reason, quarantine=True)
            self._postpone_job(job_id, reason)

    def _watch_old_workers(self):
        now = self.clock()
        if not self._waiting_exit or now < self._next_waiting_probe:
            return
        self._next_waiting_probe = now + OLD_WORKER_PROBE_INTERVAL_SEC
        for job_id in list(self._waiting_exit):
            job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
            if not job or job["status"] != "stopping":
                self._waiting_exit.pop(job_id)
                continue
            self._check_old_worker(job)

    def _finish_orphan(self, job, process_code=None, context=""):
        """每轮有界补账。坏行按物理行跳过，提交后才推进读取位置。"""
        job_id = job["id"]
        if job_id in self._media_repairs:
            return
        offset = self._replays.get(job_id, 0)
        path = Path(job["event_log_path"]) if job["event_log_path"] else None
        try:
            if path is None:
                raise FileNotFoundError
            with path.open("rb") as stream:
                stream.seek(offset)
                lines_read = 0
                eof = False
                while lines_read < 1000:
                    batch_events: list[dict] = []
                    batch_offset = offset
                    while lines_read < 1000 and len(batch_events) < EVENT_BATCH_SIZE:
                        line = stream.readline()
                        if not line:
                            eof = True
                            break
                        lines_read += 1
                        try:
                            if not line.endswith(b"\n"):
                                raise ValueError("残行")
                            event = json.loads(line.decode("utf-8"))
                            validate_worker_event(job_id, event)
                        except ValueError as exc:
                            logger.warning("任务 %s 日志字节 %s 无效：%s", job_id, batch_offset, exc)
                        else:
                            batch_events.append(event)
                        batch_offset = stream.tell()
                    if batch_events:
                        now = self.clock()
                        with self.store.transaction() as db:
                            for event in batch_events:
                                instance_priority.record_in_tx(db, self.store, job_id, event, now, replay=True)
                    if batch_offset != offset:
                        self._replays[job_id] = offset = batch_offset
                    if eof:
                        break
                if not eof:
                    return
        except FileNotFoundError:
            logger.warning("任务 %s 事件日志缺失：%s", job_id, path)
            context = "事件日志缺失" + (f"；{context}" if context else "")
        except OSError as exc:
            logger.warning("任务 %s 事件日志暂不可读：%s", job_id, exc)
            self.store.mark_waiting_exit(job_id, self.clock(), quarantine=True, reason="事件日志暂不可读")
            self._postpone_job(job_id, str(exc))
            self._forget_worker(job_id)
            return
        if job["recording_root"] and self.process_probe(job) != "absent":
            self._replays.pop(job_id, None)
            self._check_old_worker(job)
            return
        self._finish_recording(job_id, process_code, context)

    def _finish_recording(self, job_id, code, context, media_future=None):
        job = self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,))
        process_absent = self.process_probe(job) == "absent"
        result = instance_priority.finish(
            self.store, job_id, self.clock(), code, bool(self.observer), process_absent=process_absent
        )
        if result:
            if result == "unknown":
                try:
                    size = Path(job["event_log_path"]).stat().st_size
                except (OSError,TypeError):
                    size = -1
                self._postpone_job(job_id, "等待取锁日志补齐", size)
            self._forget_worker(job_id)
            if result == "busy" and self.observer:
                self._yield_test("共享实例取锁竞争失败")
            return
        try:
            if media_future is not None:
                media_future.result()
            elif job["recording_root"] and (job["status"] == "archive_failed" or
                    context or not self.store.row("SELECT 1 FROM segment_checks WHERE job_id=?", (job_id,)) or
                    self.store.row("SELECT 1 FROM segments WHERE job_id=? AND status='started'", (job_id,))):
                # 已确认进程退出。异常抢救只占文件工作，不再保留实例预留。
                needs_recovery = self.store.row("SELECT 1 FROM segments WHERE job_id=? AND status='started'", (job_id,))
                if (job["status"] != "archive_failed" and self.process_probe(job) == "absent"
                        and (needs_recovery or context)):
                    self.store.defer_archive(job_id, self.clock(), code, context, "等待遗留原片对账")
                    if self._shutdown:
                        self._forget_worker(job_id)
                        return
                if not self._shutdown and (job["status"] == "archive_failed" or not code or needs_recovery or context or
                        self.store.row("SELECT 1 FROM events WHERE job_id=? AND kind='capture_session'", (job_id,))):
                    self._media_repairs[job_id] = (self._media_pool.submit(
                        self._recover_files, job_id, self.clock()), code, context)
                    return
            self.store.finish_worker(job_id, self.clock(), code, context)
            finished = self.store.row(
                "SELECT vmindex, exit_code, error_reason, worker_reason FROM jobs WHERE id=?", (job_id,)
            )
            if finished and finished["vmindex"] is not None:
                vm = int(finished["vmindex"])
                if finished["exit_code"] == 16 and (
                    finished["error_reason"] in PREFLIGHT_PROBE_REASONS
                    or finished["worker_reason"] in PREFLIGHT_PROBE_REASONS
                ):
                    self._vm_preflight_probe_failures[vm] = self._vm_preflight_probe_failures.get(vm, 0) + 1
                else:
                    self._vm_preflight_probe_failures.pop(vm, None)
            self._next_title_check = 0.0
        except sqlite3.Error:
            raise  # 存储故障仍由主控保护事务和事件日志。
        except Exception as exc:
            logger.exception("任务 %s 归档失败", job_id)
            if self.process_probe(job) == "absent":
                self.store.defer_archive(job_id, self.clock(), code, context, str(exc) or type(exc).__name__)
                self._postpone_job(job_id, str(exc))
            elif job["status"] != "archive_failed":
                self.store.mark_waiting_exit(job_id, self.clock(), quarantine=True,
                                             reason=f"归档失败，录制进程退出待核对：{exc}")
        self._media_repairs.pop(job_id, None)
        self._forget_worker(job_id)

    def _recover_files(self, job_id, now):
        from src.worker.executor import media_cancel
        token = media_cancel.set(self._checks.cancel)
        try:
            recording_archive.recover_recording(self.store, job_id, now)
        finally:
            media_cancel.reset(token)

    def diagnostic_control(self, job_id, **options):
        handle = self._handles.get(job_id)
        if handle and not self._shutdown and job_id not in self._closing:
            return handle.diagnostic_control(**options)
        return None

    def _archive_tick(self):
        if self._shutdown:
            return
        self._checks.tick(self._handles.keys() - self._replays.keys())
        if self._archive_future is not None:
            if not self._archive_future.done():
                return
            future = self._archive_future
            self._archive_future = None
            try:
                missing = future.result()
            except Exception:
                logger.exception("后台切片归档任务异常（已局部隔离，下轮重试）")
                missing = ()
            for job_id in missing:
                job = self.store.row("SELECT status,stop_reason FROM jobs WHERE id=?", (job_id,))
                if job and job["status"] in ("starting", "running") and not job["stop_reason"]:
                    self._stop_job(job_id, "recording_root_unavailable")
        if self.store.row("""SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
            LEFT JOIN archive_file_errors f USING(job_id,segment_index)
            WHERE s.archive_state IN ('preparing','pending','published','review_preparing','review_pending','review_published')
            AND (f.retry_at IS NULL OR f.retry_at<=?)
            AND (s.archive_state IN ('preparing','review_preparing') OR
                 EXISTS (SELECT 1 FROM segment_checks c WHERE c.job_id=s.job_id
                     AND c.segment_index=s.segment_index AND c.phase='reviewing') OR
                 (s.status<>'aborted' AND s.archive_state IN ('pending','published')) OR j.status IN
            ('finished','finished_with_warnings','failed','cancelled')) LIMIT 1""", (time.time(),)):
            self._archive_future = self._archive_pool.submit(
                recording_archive.publish, self.store, scheduled=True, clock=self.clock
            )

    def tick(self):
        self._tick_procs_active = True
        self._tick_procs = None
        try:
            if not self._shutdown:
                self._daily_ready()
            self._collect()
            self._archive_tick()
            if self._shutdown:
                return
            self._commands()
            self._query_results()
            self._check_admissions()
            if not self.test_ended:
                self._check_login_status()
            for job in self.store.rows("SELECT id FROM jobs WHERE reconcile_requested=1"):
                self.reconcile(job["id"])
                with self.store.transaction() as db:
                    db.execute("UPDATE jobs SET reconcile_requested=0 WHERE id=?", (job["id"],))
            if not self.test_ended:
                self._scan()
            self._instances()
            self._watch_old_workers()
            self._retry_jobs()
            for job_id in list(self._replays):
                if job_id not in self._handles:
                    self._finish_orphan(self.store.row("SELECT * FROM jobs WHERE id=?", (job_id,)))
            self._reconcile_targets()
            self._dispatch()
            self._idle_shutdown()
            # _collect 阶段进程状态可能刚发生变化，重置本轮快照避免复用早期进程表。
            self._tick_procs = None
            self._collect()
            if not self.test_ended:
                self._session_titles()
        finally:
            self._tick_procs_active = False
            self._tick_procs = None

    def close(self, timeout_sec: float = 70.0, *, preserve_ledger=False):
        """即使存储故障也先收尾本主控的子进程，不碰其他任务。"""
        if self._closed:
            return
        self._shutdown = True
        deadline = time.monotonic() + timeout_sec
        self._checks.cancel.set()
        self._boot_stop.set()
        shutdown_errors = []
        query_cleanup = ThreadPoolExecutor(max_workers=1, thread_name_prefix="query-cleanup")
        query_closed = query_cleanup.submit(self.room_queries.close)
        unlaunched = []
        if not preserve_ledger:
            try:
                self.store.interrupt_commands(self.clock())
                unlaunched = [j["id"] for j in self.store.rows("""SELECT id FROM jobs
                    WHERE status='starting' AND pid IS NULL AND event_log_path IS NULL""")
                    if j["id"] not in self._handles]
            except Exception as exc:
                shutdown_errors.append(str(exc))
        self._verifying.clear()
        for job_id in unlaunched:
            try:
                self.store.request_stop(job_id, "scheduler_shutdown", now=self.clock())
                self.store.finish_job(job_id, 0, self.clock(), True, "cancelled_before_launch")
            except Exception as exc:
                shutdown_errors.append(str(exc))
        for job_id in list(self._handles):
            if preserve_ledger:
                if job_id not in self._closing:
                    self._closing[job_id] = self._stoppers.submit(self._handles[job_id].stop, 60.0)
                continue
            try:
                self._stop_job(job_id, "scheduler_shutdown")
            except Exception as exc:
                shutdown_errors.append(str(exc))
                if job_id not in self._closing:
                    self._closing[job_id] = self._stoppers.submit(self._handles[job_id].stop, 60.0)
        try:
            while (self._closing or (self._media_repairs and not preserve_ledger)) and time.monotonic() < deadline:
                if not preserve_ledger:
                    try:
                        self._collect()
                    except Exception as exc:
                        shutdown_errors.append(str(exc))
                        preserve_ledger = True
                if preserve_ledger:
                    # 日志由子进程和独立读线程写，存储异常后由下一任主控补账。
                    for job_id, future in list(self._closing.items()):
                        if future is not None and not future.done():
                            continue
                        try:
                            if future is not None:
                                future.result()
                        except Exception as exc:
                            shutdown_errors.append(str(exc))
                        if not self._handles[job_id].is_alive():
                            self._closing.pop(job_id)
                            self._handles.pop(job_id)
                time.sleep(.05)
            if self._closing or self._handles:
                shutdown_errors.append("shutdown_incomplete: 存在未收齐或未退出的任务，需对账")
                for job_id in () if preserve_ledger else self._handles:
                    try:
                        self.store.finish_job(job_id, 30, self.clock(), False,
                                              "shutdown_incomplete", hold_instance=True)
                    except Exception:
                        pass
            if not preserve_ledger:
                try:
                    if self._archive_future is not None:
                        self._archive_future.result(timeout=max(0, deadline-time.monotonic()))
                except Exception as exc:
                    shutdown_errors.append(str(exc))
        finally:
            try:
                query_closed.result(timeout=max(0, min(6, deadline-time.monotonic())))
            except Exception as exc:
                shutdown_errors.append(str(exc))
            query_cleanup.shutdown(wait=False)
            # 开机命令有硬超时，重试等待可取消；在释放主控锁之前等其彻底停止发命令。
            for vmindex, future in list(self._boots.items()):
                future.cancel()
                try:
                    ok = False if future.cancelled() else bool(future.result(timeout=max(0, deadline-time.monotonic())))
                except Exception:
                    logger.exception("停服收取实例 %s 开机结果失败", vmindex)
                    ok = False
                if not preserve_ledger:
                    try:
                        self.store.finish_boot(vmindex, ok, self.clock(), cancelled=True)
                    except Exception as exc:
                        shutdown_errors.append(str(exc))
                self._boots.pop(vmindex)
            for vmindex, future in list(self._shutdowns.items()):
                future.cancel()
                try:
                    if future.cancelled():
                        ok = False
                    else:
                        ok, _ = future.result(timeout=max(0, deadline-time.monotonic()))
                        ok = bool(ok)
                except Exception:
                    logger.exception("停服收取实例 %s 闲时关机结果失败", vmindex)
                    ok = False
                if not preserve_ledger and ok:
                    try:
                        self.store.finish_idle_shutdown(vmindex, self.clock())
                    except Exception as exc:
                        shutdown_errors.append(str(exc))
                self._shutdowns.pop(vmindex)
            for vmindex, future in list(self._preset_inits.items()):
                future.cancel()
                try:
                    if not future.cancelled():
                        future.result(timeout=max(0, deadline - time.monotonic()))
                except Exception:
                    logger.warning("停服回收实例 %s 静默预设任务异常", vmindex, exc_info=True)
                self._preset_inits.pop(vmindex, None)
            self.store.is_shutting_down = lambda _vm: False
            self._queries.shutdown(wait=False, cancel_futures=True)
            self._checks.close(deadline)
            self._archive_pool.shutdown(wait=False, cancel_futures=True)
            self._media_pool.shutdown(wait=False, cancel_futures=True)
            self._stoppers.shutdown(wait=False, cancel_futures=True)
            self._lease.close()
            self._closed = True
            if self.observer:
                self.observer.client.close()
        if shutdown_errors:
            raise RuntimeError("调度收尾存在异常，日志与状态保留: " + "; ".join(dict.fromkeys(shutdown_errors)))
