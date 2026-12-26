"""录播 Worker 顶层状态机与生命周期控制器。"""
from dataclasses import dataclass
from pathlib import Path
import logging
import json
import os
import sys
import time
import uuid
import threading
import subprocess
from queue import Empty, Queue
from collections import deque

from src.mvp.dep_manager import DependencyManager
from src.mvp.mumu_client import (
    MuMuClient,
    query_instance_process_metrics,
    resolve_prelaunch_reboot_thresholds,
)
from src.worker.events import (
    WorkerEventEmitter,
    WorkerStartedEvent, InstanceLockEvent,
    HeartbeatEvent, AdmissionEvent,
    LoginBlockedEvent, InstanceRebootEvent,
    WorkerStoppedEvent, WorkerFailedEvent, RoomNavigationEvent,
)
from src.worker.state_machine import WorkerState, WorkerStateMachine, GenerationActionDispatcher
from src.worker.navigator import WorkerNavigator, DOUYIN_PACKAGE
from src.worker.adb_client import AdbDeviceClient
from src.worker import diagnostics
from src.worker.resolver import clean_room_target
from src.worker.naming_lock import WorkerInstanceLock, LockAcquisitionError
from src.worker.identity_verifier import IdentityStatus
from src.worker.room_locator import locate_target, validate_navigation_timeout, validate_expected_identity
from src.worker.watchdog import StallWatchdog

logger = logging.getLogger(__name__)

# 规范退出码常量
EXIT_SUCCESS = 0
EXIT_TARGET_INVALID = 9
EXIT_PREFLIGHT_STALL = 16
EXIT_NAVIGATION_FAILED = 17
EXIT_LOGIN_BLOCKED = 15           # 登录页或弹窗强阻断
EXIT_ROOM_MISMATCH = 18           # 确诊错房或身份未确认阻断
EXIT_DEVICE_UNAVAILABLE = 20      # 设备离线或未就绪
EXIT_INSTANCE_BUSY = 21
EXIT_LOCK_ERROR = 22
EXIT_RECORDING_FAILED = 30        # 录制崩溃或产物校验失败无法自愈
ADMISSION_DEVICE_TIMEOUT_SEC = 45.0
PREFLIGHT_PROBE_REASONS = frozenset({"picture_probe_unavailable", "page_probe_unavailable"})


@dataclass
class WorkerConfig:
    vmindex: int
    target: str
    output_dir: Path
    segment_duration_sec: int = 1800  # 默认 30 分钟切片；音画同步效果需实测
    total_duration_sec: int = 0       # 0 表示持续录制直到停止信号或下播
    heartbeat_interval_sec: float = 3.0
    stall_timeout_sec: float = 10.0
    allow_unconfirmed_identity: bool = False
    lock_dir: Path | None = None
    background_mode: bool = False      # 兼容旧开关：为 True 时映射为 hidden
    window_mode: str = "foreground"    # 窗口呈现模式: "foreground" | "bottom" | "offscreen" | "hidden"
    window_pos_x: int | None = None    # 窗口 X 坐标 (可选，用于 offscreen 边缘放置或自定义摆放)
    window_pos_y: int | None = None    # 窗口 Y 坐标 (可选，用于 offscreen 边缘放置或自定义摆放)

    target_kind: str = "auto"
    web_rid: str | None = None
    expected_anchor_uid: str | None = None
    job_id: str | None = None
    navigation_timeout_sec: float = 300.0  # 从目标定位到开录就绪的总时限
    event_log_path: Path | None = None     # 事件 stdout 断开（主控已退出）后改写到此日志
    require_local_tools: bool = False
    session_key: str | None = None
    capture_max_size: int = 1280
    capture_bit_rate: str = "2M"
    capture_max_fps: int = 30
    audio_only_room: bool = False
    prelaunch_reboot_reason: str = ""
    preflight_probe_retry: bool = False


class WorkerController:
    """单路录制的任务级生命周期：目标定位、持续采集会话、恢复预算与优雅退出。

    录制期的切片、恢复和事件由 ContinuousSession 负责；本类持有它共享的状态：
    状态机、代际动作分发、事件发送器、导航器、恢复预算和任务目录。
    """

    def __init__(self, config: WorkerConfig, emitter: WorkerEventEmitter | None = None):
        validate_navigation_timeout(config.navigation_timeout_sec)
        validate_expected_identity(config.target, config.target_kind, config.expected_anchor_uid,
                                   config.allow_unconfirmed_identity)
        self.config = config
        self.emitter = emitter or WorkerEventEmitter(stream=sys.stdout, fallback_path=config.event_log_path)
        self.emitter.on_stream_lost = lambda: self.request_stop("event_stream_lost")
        self.stop_requested = False
        self.stop_event = threading.Event()
        self._device_manager = None
        self._stop_reason = ""
        self._fatal_error = False
        self._exit_code = 0               # 录制期确认的专用退出码（如设备离线 20）
        self._login_blocked = False
        self._last_segment_failed = False

        # 权威任务级目录隔离 (原子排他)
        self.run_id = f"run_{int(time.time())}_{uuid.uuid4().hex}"
        self.task_output_dir = self.config.output_dir.resolve() / self.run_id
        self.emitter.set_context(run_id=self.run_id, job_id=self.config.job_id or self.run_id)
        self._failure_reason = ""
        self._had_segment_errors = False
        self._recovery_times = deque()
        self._highest_segment_index = 0
        self._task_start_mono = time.monotonic()
        self._last_wait_heartbeat = 0.0
        self._resources_stopped = False
        self._wait_reason = ""
        self._admission_replies = None
        self._wait_since = 0.0
        self._in_place_rebooted = False
        self._instance_reboot_count = 0

        # 当前采集会话同步过来的切片位置
        self.current_segment_index: int = 0
        self.current_generation_id: int = 0
        self.current_file_path: Path | None = None

        # 组件实例
        self._pipeline = None
        self._watchdog: StallWatchdog | None = None
        self._navigator: WorkerNavigator | None = None
        self._cleanup_device: AdbDeviceClient | None = None
        self.state_machine = WorkerStateMachine(initial_state=WorkerState.PREFLIGHT)
        self.action_dispatcher = GenerationActionDispatcher()

        # 身份状态
        self.identity_status: IdentityStatus = IdentityStatus.UNCONFIRMED
        self.runtime_identity = None
        self.target_room_id: str = ""
        self.target_uid: str = ""

    def request_stop(self, reason: str = "stop_requested"):
        """外部中断信号触发平稳停止，立即推进状态机。"""
        if not self.stop_requested:
            self._stop_reason = reason
        self.stop_requested = True
        self.stop_event.set()
        if self.state_machine.state in {WorkerState.RECORDING, WorkerState.RECOVERING}:
            try:
                self.state_machine.transition_to(WorkerState.STOPPING)
            except Exception:
                pass

    def run(self) -> int:
        """运行并发射任务级终态；不把预检失败伪报为登录问题。"""
        code = EXIT_RECORDING_FAILED
        try:
            code = self._run_inner()
        except InterruptedError:
            code = self._exit_code or (EXIT_RECORDING_FAILED if self._fatal_error or not self.stop_requested else EXIT_SUCCESS)
            self._failure_reason = self._failure_reason or (self._stop_reason if self.stop_requested else 'startup_interrupted')
        except Exception as exc:
            logger.exception("Worker 未处理异常")
            self._fatal_error = True
            self._failure_reason = self._failure_reason or f"worker_exception: {exc}"
            self.request_stop()
        if self.state_machine.state not in {WorkerState.STOPPING, WorkerState.STOPPED}:
            self.state_machine.transition_to(WorkerState.STOPPING)
        if self.state_machine.state == WorkerState.STOPPING:
            self.state_machine.transition_to(WorkerState.STOPPED)
        if code:
            self.emitter.emit(WorkerFailedEvent(exit_code=code, reason=self._failure_reason or "worker_failed"))
        if diagnostics.current:
            diagnostics.current.finish_task()
        self.emitter.emit(WorkerStoppedEvent(exit_code=code,
            reason=self._failure_reason or (f"worker_exit_{code}" if code else
                                           self._stop_reason if self.stop_requested else "completed"),
            had_segment_errors=self._had_segment_errors))
        close = getattr(self.emitter, "close", None)
        if close:
            close()
        return code

    def _run_inner(self) -> int:
        """主执行流程，返回进程退出码。"""
        if self.config.session_key and self._admission_replies is None:
            self._admission_replies = self._open_admission_channel()
        self.emitter.emit(WorkerStartedEvent(
            vmindex=self.config.vmindex,
            target=self.config.target,
            pid=os.getpid()
        ))
        logger.info("Worker 录制参数: max_size=%s, bit_rate=%s, max_fps=%s",
                    self.config.capture_max_size, self.config.capture_bit_rate, self.config.capture_max_fps)

        if self.stop_requested:
            return EXIT_SUCCESS
        # 离线清洗目标直播间标识 (ADR-0011 契约：纯本地正则，零外网延迟)
        try:
            web_rid = clean_room_target(self.config.target)
        except ValueError as e:
            logger.error(f"直播间输入格式无效，无法解析: {e}")
            sys.stderr.write(f"[目标非法阻断] {e}\n")
            return EXIT_TARGET_INVALID

        self.target_room_id = web_rid
        # room_id/web_rid 不是主播 UID。稳定标识必须由上层单独传入。
        self.target_uid = self.config.expected_anchor_uid

        # 实例独占锁防并发抢占 (统一 VM 锁作用域，持有至全流程结束)
        try:
            instance_lock = WorkerInstanceLock(lock_dir=self.config.lock_dir, vmindex=self.config.vmindex,
                                               room_id=web_rid)
            instance_lock.acquire()
        except (LockAcquisitionError, OSError, ValueError) as e:
            logger.error(str(e))
            busy = isinstance(e, LockAcquisitionError)
            self._failure_reason = "instance_busy" if busy else "instance_lock_error"
            if self.config.session_key:
                self.emitter.emit(InstanceLockEvent(vmindex=self.config.vmindex,
                    result="busy" if busy else "error", reason=self._failure_reason))
                return EXIT_INSTANCE_BUSY if busy else EXIT_LOCK_ERROR
            return EXIT_DEVICE_UNAVAILABLE  # 独立命令行沿用原退出约定，具体原因仍记入事件。

        try:
            if self.config.session_key:
                self.emitter.emit(InstanceLockEvent(vmindex=self.config.vmindex, result="acquired"))
            self.task_output_dir.mkdir(parents=True, exist_ok=False)

            dep_mgr = DependencyManager()
            media_tools = dep_mgr.get_media_tools()
            scrcpy_exe = dep_mgr.require_scrcpy() if self.config.require_local_tools else dep_mgr.ensure_scrcpy()
            adb_exe = dep_mgr.get_adb_path()

            mumu = MuMuClient(adb_exe=adb_exe)
            self._device_manager = mumu
            if self.config.session_key and self.config.prelaunch_reboot_reason:
                # T167：换新主播前高内存／长开机时长持锁原地洗内存（不消耗运行期故障原地重启额度）。
                if not self.reboot_instance_in_place(
                    mumu, self.config.prelaunch_reboot_reason, consume_fault_budget=False
                ):
                    if self.stop_requested:
                        return EXIT_SUCCESS
                    self._failure_reason = "instance_reboot_failed"
                    return EXIT_DEVICE_UNAVAILABLE
            if self.config.session_key:
                serial = self._wait_for_admission(mumu, adb_exe)
            else:
                mumu.require_instance(self.config.vmindex, stop_event=self.stop_event, prepare_main=True)
                if not mumu.launch_player(self.config.vmindex, stop_event=self.stop_event):
                    return EXIT_SUCCESS if self.stop_requested else EXIT_DEVICE_UNAVAILABLE
                if self.stop_requested:
                    return EXIT_SUCCESS
                serial = mumu.confirmed_serial(self.config.vmindex, stop_event=self.stop_event)
                serial = mumu.connect_adb(self.config.vmindex, serial=serial, stop_event=self.stop_event)
            if self.stop_requested:
                return EXIT_SUCCESS
            if not serial:
                logger.error("建立 ADB 连接失败！")
                return EXIT_DEVICE_UNAVAILABLE
            if not self.config.session_key:
                mumu.verify_serial(self.config.vmindex, serial, stop_event=self.stop_event)

            # 录播底层调优：拦截 Windows 声卡外放静音 + 禁用后台动态降频 + 灵活窗口模式 (foreground/bottom/offscreen/hidden)
            self._apply_recording_environment(mumu)

            mumu.check_stop(self.stop_event)
            try:
                mumu.verify_serial(self.config.vmindex, serial, stop_event=self.stop_event)
            except (ValueError, RuntimeError, subprocess.TimeoutExpired):
                if not self.config.session_key:
                    raise
                serial = self._wait_for_admission(mumu, adb_exe)
            self._bind_device(serial, adb_exe)
            mumu.check_stop(self.stop_event)
            landing = self._locate_target_room()
            if (
                not self.stop_requested
                and not landing.success
                and self.config.session_key
                and landing.reason in PREFLIGHT_PROBE_REASONS
                and not self._in_place_rebooted
            ):
                # T167：连续第 2 次开录准入探针超时（或首次命中时实例内存已达高水位），立即持锁原地重启自愈。
                should_reboot = bool(self.config.preflight_probe_retry)
                if not should_reboot:
                    mem_threshold, _ = resolve_prelaunch_reboot_thresholds()
                    metrics = query_instance_process_metrics(self.config.vmindex)
                    if metrics is not None and metrics.rss_bytes >= mem_threshold:
                        should_reboot = True
                if should_reboot:
                    reboot_reason = f"preflight_{landing.reason}"
                    if not self.reboot_instance_in_place(mumu, reboot_reason):
                        if self.stop_requested:
                            return EXIT_SUCCESS
                        self._failure_reason = "instance_reboot_failed"
                        return EXIT_DEVICE_UNAVAILABLE
                    serial = self._wait_for_admission(mumu, adb_exe)
                    if self.stop_requested:
                        return EXIT_SUCCESS
                    self._apply_recording_environment(mumu)
                    mumu.check_stop(self.stop_event)
                    try:
                        mumu.verify_serial(self.config.vmindex, serial, stop_event=self.stop_event)
                    except (ValueError, RuntimeError, subprocess.TimeoutExpired):
                        serial = self._wait_for_admission(mumu, adb_exe)
                    self._bind_device(serial, adb_exe)
                    mumu.check_stop(self.stop_event)
                    landing = self._locate_target_room(force_reset=True)
            if self.stop_requested:
                return EXIT_SUCCESS
            if not landing.success:
                return self._landing_exit_code(landing.reason)

            from src.worker.continuous_session import ContinuousSession
            return ContinuousSession(self, serial, scrcpy_exe, adb_exe, media_tools).run()
        finally:
            self._cleanup(instance_lock)

    def _bind_device(self, serial, adb_exe):
        self._cleanup_device = AdbDeviceClient(serial, adb_exe=adb_exe)
        self._navigator = WorkerNavigator(serial=serial, adb_exe=adb_exe)
        if hasattr(self._navigator, "observe_account_expiry"):
            self._navigator.observe_account_expiry(self._account_expired)
        self._navigator.configure_target(self.config.target_kind, self.config.web_rid)

    def _account_expired(self):
        if getattr(self, "_account_warned", False):
            return
        self._account_warned = True
        self.emitter.emit(LoginBlockedEvent(event="account_expired", reason="emulator_account_expired",
                                           vmindex=self.config.vmindex))

    def _consume_recovery_budget(self, on_poll=None) -> bool:
        """仅独立 Worker 延用有限恢复，受调度任务每次重新核实条件。"""
        if self.stop_requested or self.config.session_key:
            return not self.stop_requested
        now = time.monotonic()
        while self._recovery_times and now >= self._recovery_times[0] + 300:
            self._recovery_times.popleft()
        if len(self._recovery_times) >= 2:
            self._failure_reason = "recovery_budget_exhausted"
            self._fatal_error = True
            self.request_stop()
            return False
        self._recovery_times.append(now)
        return True

    def wait_status(self, reason, detail=""):
        now = time.monotonic()
        if self._wait_reason != reason:
            self._wait_since = now
            self._last_wait_heartbeat = 0
        self._wait_reason = reason
        if now - self._last_wait_heartbeat >= self.config.heartbeat_interval_sec:
            self.emitter.emit(HeartbeatEvent(status=self.state_machine.state.value.lower(),
                elapsed_sec=int(now-self._task_start_mono),
                wait_reason=reason, wait_sec=int(now-self._wait_since), wait_detail=detail))
            self._last_wait_heartbeat = now

    def _open_admission_channel(self):
        replies = Queue()
        def read_replies():
            try:
                # 使用独立文件对象，解释器退出时不占用 sys.stdin 的缓冲锁。
                with os.fdopen(os.dup(sys.stdin.fileno()), encoding="utf8") as stream:
                    for line in stream:
                        self._control_line(line, replies)
            finally:
                self.request_stop("admission_channel_closed")
        threading.Thread(target=read_replies, daemon=True, name="admission-reader").start()
        return replies

    def _control_line(self, line, replies):
        try:
            msg = json.loads(line)
        except ValueError:
            return
        if isinstance(msg, list):
            if len(msg) == 3 and msg[:2] == [self.config.job_id, self.config.session_key]:
                replies.put(msg)
            return
        if not isinstance(msg, dict) or msg.get('control') != 'diagnostics':
            return
        diag = diagnostics.current
        if (not diag or self.stop_requested or msg.get('job_id') != self.config.job_id
                or msg.get('run_id') != self.run_id or not isinstance(msg.get('request_id'), str)):
            return
        if 'enabled' in msg:
            if type(msg['enabled']) is not bool or type(msg.get('revision')) is not int:
                return
            state = diag.configure(msg['enabled'], msg['revision'])
        else:
            state = diag.state()
        self.emitter.control_reply(dict(control='diagnostics', job_id=self.config.job_id,
            run_id=self.run_id, request_id=msg['request_id'], **state))

    def request_live_admission(self):
        if self._admission_replies is None:
            self._admission_replies = self._open_admission_channel()
        token = uuid.uuid4().hex
        self.emitter.emit(AdmissionEvent(session_key=self.config.session_key, token=token))
        return token

    def take_live_admission(self, token, timeout=0):
        try:
            reply = self._admission_replies.get(timeout=timeout)
        except Empty:
            return False
        return reply == [self.config.job_id, self.config.session_key, token]

    def _effective_window_mode(self) -> str:
        eff_mode = self.config.window_mode
        if self.config.background_mode and eff_mode == "foreground":
            eff_mode = "hidden"
        return eff_mode

    def _apply_recording_environment(self, mumu) -> None:
        """统一应用外放静音、禁用动态降频及窗口置底／隐藏模式，防止冷启或原地重启后弹窗出声。"""
        if not mumu or not hasattr(mumu, "optimize_performance_for_recording"):
            return
        eff_mode = self._effective_window_mode()
        try:
            displayed = mumu.optimize_performance_for_recording(
                self.config.vmindex,
                mute=True,
                disable_dynamic_fps=True,
                window_mode=eff_mode,
                pos_x=self.config.window_pos_x,
                pos_y=self.config.window_pos_y,
                stop_event=self.stop_event,
            )
            if displayed is False:
                logger.warning("实例 %s 未能应用窗口显示模式 %s", self.config.vmindex, eff_mode)
        except InterruptedError:
            raise
        except Exception as exc:
            logger.warning("设置模拟器录播环境调优异常 (不影响录制): %s", exc)

    def _check_android_not_started(self, mumu) -> bool:
        """仅当 MuMu 管理接口明确返回安卓未启动时返回 True；通信超时或替身未实现时返回 False。"""
        check = getattr(mumu, "is_android_started", None)
        if not callable(check):
            return False
        try:
            return check(self.config.vmindex) is False
        except Exception:
            return False

    def reboot_instance_in_place(self, mumu, reason: str, *, consume_fault_budget: bool = True) -> bool:
        """受调度任务持共享实例锁原地重启当前 MuMu 实例 1 次，保住该实例抖音登录态并恢复静默窗口模式。"""
        if not self.config.session_key or not mumu or self.stop_requested:
            return False
        if consume_fault_budget:
            self._in_place_rebooted = True
        self._instance_reboot_count += 1
        vmindex = self.config.vmindex
        logger.warning("实例 %s 触发原任务持锁原地重启保号（reason=%s）", vmindex, reason)
        self.emitter.emit(InstanceRebootEvent(
            vmindex=vmindex,
            action="started",
            reason=reason,
            generation_id=self.current_generation_id,
        ))
        self.wait_status("正在原地重启模拟器保号", reason)
        try:
            shutdown_fn = getattr(mumu, "shutdown_player", None)
            if callable(shutdown_fn):
                shutdown_fn(vmindex, stop_event=self.stop_event)
            if self.stop_requested:
                return False
            apply_preset = getattr(mumu, "apply_recording_preset", None)
            if callable(apply_preset):
                try:
                    apply_preset(vmindex, force_window_layout=False, is_running=False, stop_event=self.stop_event)
                except InterruptedError:
                    raise
                except Exception as exc:
                    logger.warning("实例 %s 原地重启前写入静默预设异常（继续启动）: %s", vmindex, exc)
            if self.stop_requested:
                return False
            launched = bool(mumu.launch_player(vmindex, stop_event=self.stop_event))
            if not launched or self.stop_requested:
                if not self.stop_requested:
                    self.emitter.emit(InstanceRebootEvent(
                        vmindex=vmindex,
                        action="failed",
                        reason=reason,
                        generation_id=self.current_generation_id,
                    ))
                return False
            # 夜间静默底线：launch_player 成功后第一步立即恢复外放静音与置底／隐藏窗口模式。
            self._apply_recording_environment(mumu)
            if self.stop_requested:
                return False
            self.emitter.emit(InstanceRebootEvent(
                vmindex=vmindex,
                action="succeeded",
                reason=reason,
                generation_id=self.current_generation_id,
            ))
            logger.info("实例 %s 原地重启保号启动成功，已重新应用静音与窗口模式", vmindex)
            return True
        except InterruptedError:
            raise
        except Exception as exc:
            logger.warning("实例 %s 原地重启保号异常: %s", vmindex, exc)
            self.emitter.emit(InstanceRebootEvent(
                vmindex=vmindex,
                action="failed",
                reason=f"{reason}: {exc}",
                generation_id=self.current_generation_id,
            ))
            return False

    def _fail_device_unavailable(self, reason: str) -> None:
        self._failure_reason = reason
        self._exit_code = EXIT_DEVICE_UNAVAILABLE
        self._fatal_error = True
        self.request_stop(reason)
        raise InterruptedError(reason)

    def _wait_for_admission(self, mumu, adb_exe, *, on_poll=None):
        token = ""
        bound = None
        device_unready_since: float | None = None
        while not self.stop_requested:
            if on_poll:
                on_poll()
            phase = "等待 MuMu 报告 ADB 地址"
            try:
                serial = mumu.confirmed_serial(self.config.vmindex, stop_event=self.stop_event)
                device = AdbDeviceClient(serial, adb_exe=adb_exe)
                if bound != serial:
                    token = ""
                    bound = serial
                phase = "等待 ADB 连接"
                if not device.is_device_ready():
                    token = ""
                    self.wait_status(phase, serial)
                    phase = "等待 MuMu 报告 ADB 地址"
                    mumu.verify_serial(self.config.vmindex, serial, stop_event=self.stop_event)
                    phase = "等待 ADB 连接"
                    if not device.ensure_connected():
                        raise RuntimeError(f"{serial} 尚未在线")
                # ADB 已在线且设备就绪：此后等待调度侧复核开播准入回执，不计入设备失联超时。
                device_unready_since = None
                if not token:
                    token = self.request_live_admission()
                self.wait_status("等待确认本场直播")
                if self.take_live_admission(token, timeout=1):
                    phase = "等待 MuMu 报告 ADB 地址"
                    mumu.verify_serial(self.config.vmindex, serial, stop_event=self.stop_event)
                    if device.is_device_ready() and not self.stop_requested:
                        self.wait_status("")
                        return serial
                    token = ""
            except InterruptedError:
                raise
            except (ValueError, RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
                token = ""
                now = time.monotonic()
                if device_unready_since is None:
                    device_unready_since = now
                self.wait_status(phase, str(exc))
                if self.config.session_key:
                    android_stopped = self._check_android_not_started(mumu)
                    timed_out = (now - device_unready_since) >= ADMISSION_DEVICE_TIMEOUT_SEC
                    if android_stopped or timed_out:
                        trigger_reason = "instance_not_started" if android_stopped else "admission_device_timeout"
                        if not self._in_place_rebooted:
                            if not self.reboot_instance_in_place(mumu, trigger_reason):
                                if self.stop_requested:
                                    raise InterruptedError("开录等待已停止")
                                self._fail_device_unavailable("instance_reboot_failed")
                            device_unready_since = None
                            bound = None
                            continue
                        self._fail_device_unavailable("instance_reboot_failed")
                self.stop_event.wait(2)
        raise InterruptedError("开录等待已停止")

    def _pipeline_wait_tick(self) -> bool:
        """管线短轮询期间仍响应停止、输出真实状态，不运行新的切片动作。"""
        now = time.monotonic()
        if self.runtime_identity:
            self.emitter.set_context(**self.runtime_identity.context(now))
        if now - self._last_wait_heartbeat >= self.config.heartbeat_interval_sec:
            self.emitter.emit(HeartbeatEvent(elapsed_sec=int(now - self._task_start_mono),
                status=self.state_machine.state.value.lower(), fps=None,
                room_identity_status=self.identity_status.value.lower()))
            self._last_wait_heartbeat = now
        return not self.stop_requested

    def _locate_target_room(self, *, force_reset: bool = False):
        self.identity_status = IdentityStatus.UNCONFIRMED
        if self.runtime_identity:
            self.runtime_identity.status = IdentityStatus.UNCONFIRMED
            self.runtime_identity.source = 'unavailable'
            self.runtime_identity.evidence_at = 0.0
            self.runtime_identity.reason = 'identity_relocating'
        self.emitter.set_context(room_identity_status='unconfirmed',
                                 room_evidence_source='unavailable', room_evidence_at=0.0)
        navigation_started = time.monotonic()
        current_phase = ''
        if self._navigator and callable(getattr(type(self._navigator), "reset_metrics", None)):
            self._navigator.reset_metrics()
        def report(**step):
            nonlocal current_phase
            current_phase = step.get('phase', current_phase)
            elapsed = time.monotonic() - navigation_started
            evidence = step.get('evidence')
            self.emitter.emit(RoomNavigationEvent(attempt=step.get('attempt', 0),
                action=step.get('action', ''), route=step.get('route', ''), reason=step.get('reason', ''),
                observed_room_id=evidence.room_id if evidence else None,
                observed_anchor_uid=evidence.anchor_uid if evidence else None,
                evidence_source=evidence.source if evidence else 'unavailable',
                evidence_observed_at=evidence.observed_at if evidence else 0.0,
                phase=current_phase, elapsed_sec=step.get('elapsed_sec', round(elapsed, 3)),
                remaining_sec=step.get('remaining_sec', round(max(0.0, self.config.navigation_timeout_sec-elapsed), 3)),
                stage_budget_sec=step.get('stage_budget_sec', 0.0)))
        result = locate_target(self._navigator, self.target_room_id,
            target_kind=self.config.target_kind, web_rid=self.config.web_rid,
            anchor_uid=self.target_uid, timeout_sec=self.config.navigation_timeout_sec, max_attempts=3,
            stop_requested=lambda: not self._pipeline_wait_tick(), on_step=report,
            allow_unconfirmed=self.config.allow_unconfirmed_identity,
            force_reset_first=force_reset)
        if result.success:
            from src.worker.runtime_identity import RuntimeIdentity
            if self.runtime_identity is None:
                self.runtime_identity = RuntimeIdentity(self.target_room_id, self.target_uid,
                                                       self.config.allow_unconfirmed_identity)
            self.runtime_identity.adopt(result)
        if self._navigator and callable(getattr(type(self._navigator), "metrics_snapshot", None)):
            logger.info("NAVIGATION_PERF %s", json.dumps(
                self._navigator.metrics_snapshot(), ensure_ascii=False, sort_keys=True))
        self.identity_status = result.status
        self.emitter.set_context(room_identity_status=result.status.value.lower())
        if result.success:
            self._failure_reason = ''
            evidence = result.evidence
            self.emitter.set_context(room_evidence_source=evidence.source if evidence else 'unavailable',
                                     room_evidence_at=evidence.observed_at if evidence else 0.0)
            report(attempt=result.attempts, action='target_ready', reason=result.reason, evidence=evidence)
        else:
            self._failure_reason = '' if result.reason == 'cancelled' and self.stop_requested else result.reason
            report(attempt=result.attempts, action='navigation_exhausted', reason=result.reason,
                   evidence=result.evidence)
        return result

    def _landing_exit_code(self, reason):
        if reason == 'login_blocked':
            self._login_blocked = True
            self.emitter.emit(LoginBlockedEvent(reason='auth_required', vmindex=self.config.vmindex))
            return EXIT_LOGIN_BLOCKED
        if reason == 'device_unavailable':
            return EXIT_DEVICE_UNAVAILABLE
        if reason in ('id_mismatch', 'room_evidence_unavailable', 'identity_unstable', 'identity_conflict_unresolved'):
            return EXIT_ROOM_MISMATCH
        if reason in ('render_timeout', 'picture_probe_unavailable', 'overlay_not_recovered', 'page_probe_unavailable'):
            return EXIT_PREFLIGHT_STALL
        return EXIT_NAVIGATION_FAILED

    def force_stop_douyin(self, *, verify_serial: bool = False, reason: str = "") -> None:
        """强制关闭模拟器内抖音进程；失败仅记告警，不阻断后续恢复或收尾。"""
        if not self._cleanup_device:
            return
        try:
            if verify_serial and self._device_manager:
                self._device_manager.verify_serial(self.config.vmindex, self._cleanup_device.current_serial)
            self._cleanup_device.force_stop_package(DOUYIN_PACKAGE)
        except Exception as exc:
            prefix = f"（{reason}）" if reason else ""
            logger.warning("实例 %s 关闭抖音失败%s，serial=%s: %s; stdout=%s; stderr=%s",
                           self.config.vmindex, prefix, self._cleanup_device.current_serial, exc,
                           getattr(exc, "stdout", ""), getattr(exc, "stderr", ""))

    def _cleanup(self, instance_lock):
        """依次停止资源、尝试关闭抖音、归还实例锁；不让关闭错误覆盖采集终态。"""
        if self._resources_stopped:
            return
        original_error = sys.exc_info()[1]
        errors = []

        def cleanup_step(label, action):
            try:
                action()
            except Exception as exc:
                errors.append(exc)
                logger.exception("Worker 收尾失败（%s）", label)

        try:
            if self._watchdog:
                cleanup_step("停止看门狗", self._watchdog.stop)
            if self.state_machine.state != WorkerState.STOPPED:
                cleanup_step("进入停止状态", lambda: self.state_machine.transition_to(WorkerState.STOPPING))
            if self._pipeline:
                cleanup_step("停止采集管线", self._pipeline.teardown)
        finally:
            try:
                # 关闭抖音失败允许复用实例；保留原任务退出码及完整错误详情。
                self.force_stop_douyin(verify_serial=True)
            finally:
                self._resources_stopped = True
                try:
                    if instance_lock:
                        cleanup_step("释放实例锁", instance_lock.release)
                finally:
                    if self.state_machine.state == WorkerState.STOPPING:
                        cleanup_step("结束停止状态", lambda: self.state_machine.transition_to(WorkerState.STOPPED))
        if errors and original_error is None:
            raise errors[0]
