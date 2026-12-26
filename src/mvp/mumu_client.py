"""MuMu 模拟器管理与命令行客户端。"""
import ctypes
from dataclasses import dataclass
from pathlib import Path
import json
import logging
import os
import subprocess
import tempfile
import time
import re
import threading
from typing import Callable, Iterable, NamedTuple

import psutil

from src.mvp.config import get_mumu_manager_exe, get_adb_exe
from src.mvp.command import run_client
from src.temp_cleanup import discard_temp

logger = logging.getLogger(__name__)

LAUNCH_RETRY_WINDOW_SEC = 45
LAUNCH_RETRY_INTERVAL_SEC = 3
MANAGER_TIMEOUT_SEC = 5
LAUNCH_BUDGET_SEC = 120
CONNECT_BUDGET_SEC = 20
SETTINGS_BUDGET_SEC = 45
PRESET_TIMEOUT_SEC = 12.0

# MuMu 录播统一基础预设：外放静音、防降帧、30 帧性能优先配中档 GPU（省约 1/3 宿主机 CPU）、DX 稳定、720×1280 竖屏(custom 720×1280@320，与默认 720P 录播 1:1 对齐且避免 phone.N 随显示器分辨率漂移)与窗口防呆。
_MUTE_SETTINGS: tuple[tuple[str, str], ...] = (
    ("system_volume_close", "true"),
)
_PERF_SETTINGS: tuple[tuple[str, str], ...] = (
    ("dynamic_adjust_frame_rate", "false"),
    ("dynamic_low_frame_rate_limit", "30"),
    ("max_frame_rate", "30"),
    ("renderer_strategy", "perf"),
    ("gpu_mode", "middle"),
)
_DISPLAY_WINDOW_SETTINGS: tuple[tuple[str, str], ...] = (
    ("renderer_mode", "dx"),
    ("resolution_width.custom", "720"),
    ("resolution_height.custom", "1280"),
    ("resolution_dpi.custom", "320"),
    ("resolution_mode", "custom"),
    ("window_auto_rotate", "false"),
    ("window_size_fixed", "false"),
    ("window_save_rect", "true"),
)
RECORDING_BASE_SETTINGS: tuple[tuple[str, str], ...] = (
    *_MUTE_SETTINGS,
    *_PERF_SETTINGS,
    *_DISPLAY_WINDOW_SETTINGS,
)
_WINDOW_FRAME_W = 8
_WINDOW_FRAME_H = 44
_WINDOW_MIN_W = 200
_WINDOW_MIN_H = 360

# T167：场间换新主播按高内存／长开机时长主动洗内存默认阈值（5.0 GiB 物理内存 / 连续运行 4 小时）。
PRELAUNCH_REBOOT_MEMORY_BYTES = int(5.0 * 1024 * 1024 * 1024)
PRELAUNCH_REBOOT_UPTIME_SEC = 4.0 * 3600.0
_MUMU_DEVICE_PROCESS_NAMES = ("mumunxdevice.exe", "mumuvmmheadless.exe")


@dataclass(frozen=True)
class InstanceProcessMetrics:
    """宿主机层零 ADB 开销观测到的模拟器实例主进程指标。"""

    pid: int
    rss_bytes: int
    create_time: float


def resolve_prelaunch_reboot_thresholds() -> tuple[int, float]:
    """返回换新主播前高内存／长开机时长原地重启阈值（默认 5.0 GiB / 4 小时）。"""
    mem_bytes = PRELAUNCH_REBOOT_MEMORY_BYTES
    uptime_sec = PRELAUNCH_REBOOT_UPTIME_SEC
    raw_mib = os.environ.get("MUMU_PRELAUNCH_REBOOT_MEM_MIB", "").strip()
    if raw_mib:
        try:
            mib = float(raw_mib)
            if mib > 0:
                mem_bytes = int(mib * 1024 * 1024)
        except ValueError:
            pass
    raw_uptime = os.environ.get("MUMU_PRELAUNCH_REBOOT_UPTIME_SEC", "").strip()
    if raw_uptime:
        try:
            sec = float(raw_uptime)
            if sec > 0:
                uptime_sec = sec
        except ValueError:
            pass
    return mem_bytes, uptime_sec


def _cmdline_matches_vmindex(cmdline: list[str] | None, vmindex: int) -> bool:
    if not cmdline:
        return False
    idx_str = str(int(vmindex))
    pattern = re.compile(rf"(?:^|[\\/])MuMuPlayer-[0-9.]+-{re.escape(idx_str)}(?:$|[\\/])", re.IGNORECASE)
    for i, arg in enumerate(cmdline):
        if not isinstance(arg, str):
            continue
        if pattern.search(arg):
            return True
        low = arg.lower()
        if low in ("-v", "--vmindex") and i + 1 < len(cmdline) and str(cmdline[i + 1]).strip() == idx_str:
            return True
        if low in (f"-v={idx_str}", f"--vmindex={idx_str}"):
            return True
    return False


def query_instance_process_metrics(vmindex: int) -> InstanceProcessMetrics | None:
    """毫秒级从宿主机进程表查询指定 MuMu 实例的物理内存与启动时间；查不到或失败静默返回 None。"""
    if vmindex < 0:
        return None
    best: tuple[int, InstanceProcessMetrics] | None = None
    try:
        for proc in psutil.process_iter(["pid", "name"]):
            name = (proc.info.get("name") or "").lower()
            if name not in _MUMU_DEVICE_PROCESS_NAMES:
                continue
            try:
                cmd = proc.cmdline()
                if not _cmdline_matches_vmindex(cmd, vmindex):
                    continue
                mem = proc.memory_info()
                created = float(proc.create_time())
                rss = int(mem.rss)
            except (psutil.Error, OSError, ValueError, TypeError):
                continue
            priority = 1 if name == "mumunxdevice.exe" else 0
            metric = InstanceProcessMetrics(pid=int(proc.info["pid"]), rss_bytes=rss, create_time=created)
            if best is None or (priority, metric.rss_bytes) > (best[0], best[1].rss_bytes):
                best = (priority, metric)
    except Exception:
        return None
    return best[1] if best is not None else None


class WorkArea(NamedTuple):
    """主屏可用工作区逻辑像素坐标。"""

    left: int
    top: int
    width: int
    height: int


_DEFAULT_WORK_AREA = WorkArea(0, 0, 1920, 1040)


def _normalize_work_area(raw: WorkArea | tuple[int, int, int, int]) -> WorkArea:
    if isinstance(raw, WorkArea):
        return raw
    left, top, width, height = raw
    return WorkArea(int(left), int(top), int(width), int(height))


def _get_primary_work_area() -> WorkArea:
    """返回主屏可用工作区，采用逻辑像素坐标系。"""
    if os.name == "nt":
        try:
            import ctypes.wintypes as wt

            rect = wt.RECT()
            if ctypes.windll.user32.SystemParametersInfoW(0x0030, 0, ctypes.byref(rect), 0):
                w = int(rect.right - rect.left)
                h = int(rect.bottom - rect.top)
                if w >= 640 and h >= 480:
                    return WorkArea(int(rect.left), int(rect.top), w, h)
        except Exception:
            logger.debug("读取主屏工作区失败，回退默认工作区", exc_info=True)
    return _DEFAULT_WORK_AREA


def _parse_int_field(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if text and re.fullmatch(r"-?\d+", text):
            return int(text)
    return None


def _is_vertical_window_compliant(rect: object, work_area: WorkArea) -> bool:
    """仅核验窗口尺寸是否合规（竖屏、非极小、不超主屏可用宽高）；不因用户拖至副屏或角落判异常。"""
    if not isinstance(rect, dict):
        return False
    w = _parse_int_field(rect.get("width"))
    h = _parse_int_field(rect.get("height"))
    if w is None or h is None:
        return False
    return _WINDOW_MIN_W <= w < h and h >= _WINDOW_MIN_H and w <= work_area.width and h <= work_area.height


def _compute_vertical_window_rect(
    vmindex: int,
    enabled_vmindices: Iterable[int] | None,
    work_area: WorkArea,
) -> WorkArea:
    """按主屏工作区计算合规 9:16 竖屏窗口尺寸与多开错位并排坐标。"""
    max_h = max(_WINDOW_MIN_H, min(work_area.height, work_area.height - 24))
    target_h = min(max_h, max(_WINDOW_MIN_H, int(work_area.height * 0.90)))
    content_h = max(160, target_h - _WINDOW_FRAME_H)
    content_w = round(content_h * 9 / 16)
    target_w = content_w + _WINDOW_FRAME_W
    max_w = max(_WINDOW_MIN_W, min(work_area.width, work_area.width - 24))
    if target_w > max_w:
        target_w = max_w
        content_w = max(90, target_w - _WINDOW_FRAME_W)
        target_h = min(work_area.height, round(content_w * 16 / 9) + _WINDOW_FRAME_H)
    # 偶数对齐，严格确保不越界且维持竖屏。
    target_w = max(_WINDOW_MIN_W, min(work_area.width, target_w - (target_w % 2)))
    target_h = max(_WINDOW_MIN_H, min(work_area.height, target_h - (target_h % 2)))
    if target_w >= target_h:
        target_w = max(_WINDOW_MIN_W, target_h - 2)

    ordered = sorted({int(i) for i in (enabled_vmindices or (vmindex,))})
    if vmindex not in ordered:
        ordered = sorted({*ordered, int(vmindex)})
    rank = ordered.index(int(vmindex))
    count = len(ordered)

    margin_x = min(24, max(0, (work_area.width - target_w) // 2))
    gap = 16
    base_top = work_area.top + max(0, min(work_area.height - target_h, (work_area.height - target_h) // 2))
    if count <= 1:
        left = work_area.left + margin_x
        top = base_top
    elif count * target_w + (count - 1) * gap + 2 * margin_x <= work_area.width:
        left = work_area.left + margin_x + rank * (target_w + gap)
        top = base_top
    else:
        span_x = max(0, work_area.width - 2 * margin_x - target_w)
        step_x = span_x // (count - 1) if count > 1 else 0
        left = work_area.left + margin_x + rank * step_x
        slack_y = max(0, work_area.height - target_h)
        step_y = min(24, slack_y // max(1, count - 1)) if slack_y > 0 else 0
        top = work_area.top + min(slack_y, rank * step_y)

    left = max(work_area.left, min(work_area.left + work_area.width - target_w, left))
    top = max(work_area.top, min(work_area.top + work_area.height - target_h, top))
    return WorkArea(int(left), int(top), int(target_w), int(target_h))


class MuMuClient:
    """封装 MuMuManager.exe 的生命周期与控制接口。"""

    def __init__(self, manager_exe: Path | None = None, adb_exe: Path | None = None):
        manager = manager_exe or get_mumu_manager_exe()
        adb = adb_exe or get_adb_exe()
        if not manager or not Path(manager).exists():
            raise FileNotFoundError(f"未找到 MuMuManager.exe: {manager}")
        if not adb or not Path(adb).exists():
            raise FileNotFoundError(f"未找到 adb.exe: {adb}")
        self.manager_exe = Path(manager).resolve()
        self.adb_exe = Path(adb).resolve()

    def _run_manager(self, *args: str, timeout: float = MANAGER_TIMEOUT_SEC, check: bool = False) -> str:
        """执行 MuMuManager 命令并返回 stdout。"""
        cmd = [str(self.manager_exe), *args]
        res = run_client(cmd, timeout=timeout, cwd=self.manager_exe.parent)
        if res.returncode != 0:
            logger.warning(f"MuMuManager 执行返回码 {res.returncode}: {res.stderr.strip() or res.stdout.strip()}")
            if check:
                raise RuntimeError(f"MuMuManager 查询失败 ({res.returncode}): {res.stderr.strip() or res.stdout.strip()}")
        return res.stdout.strip()

    def get_all_players(self) -> dict[str, dict]:
        """获取所有实例信息字典。"""
        out = self._run_manager("info", "-v", "all", check=True)
        try:
            data = json.loads(out)
        except json.JSONDecodeError as exc:
            raise ValueError(f"解析 MuMuManager info 失败: {out}") from exc
        if not isinstance(data, dict) or any(not isinstance(v, dict) for v in data.values()):
            raise ValueError(f"MuMuManager info 不是实例集合: {out}")
        return data

    def list_available_instances(self) -> list[dict]:
        """获取所有可用模拟器实例列表（供调度平台初始化实例池使用）。

        返回格式规范：
        [
            {
                "vmindex": 2,
                "name": "lb1",
                "is_running": False,
                "android_version": "15.0",
                "adb_host": "127.0.0.1",
                "adb_port": 16448
            }, ...
        ]
        """
        all_info = self.get_all_players()
        instances = []
        for key, val in all_info.items():
            try:
                idx = int(val.get("index", key))
            except (ValueError, TypeError) as exc:
                raise ValueError(f"MuMuManager 实例编号无效: {key}") from exc
            if idx < 0:
                raise ValueError(f"MuMuManager 实例编号不能为负数: {idx}")
            is_running = bool(val.get("is_android_started", False) or val.get("is_process_started", False))
            instances.append({
                "vmindex": idx,
                "name": val.get("name", f"player_{idx}"),
                "is_running": is_running,
                "android_started": bool(val.get("is_android_started", False)),
                "android_version": val.get("android_version", "12.0"),
                "adb_host": val.get("adb_host_ip", "127.0.0.1"),
                "adb_port": val.get("adb_port"),
                "raw_info": val,
            })
        instances.sort(key=lambda x: x["vmindex"])
        return instances

    def get_player_info(self, vmindex: int, *, timeout: float = MANAGER_TIMEOUT_SEC) -> dict:
        """获取单个实例信息字典。"""
        out = self._run_manager("info", "-v", str(vmindex), timeout=timeout, check=True)
        try:
            data = json.loads(out)
            # 有时返回以 str(vmindex) 为 key，有时直接是对象
            if str(vmindex) in data:
                return data[str(vmindex)]
            return data
        except json.JSONDecodeError:
            logger.error(f"解析实例 {vmindex} 信息失败: {out}")
            return {}

    @staticmethod
    def check_stop(stop_event=None):
        if stop_event is not None and stop_event.is_set():
            raise InterruptedError('操作已取消')

    def require_instance(self, vmindex: int, *, stop_event=None, prepare_main=False) -> dict:
        self.check_stop(stop_event)
        if vmindex < 0:
            raise ValueError('实例索引必须非负')
        try:
            players = self.get_all_players()
        except (subprocess.TimeoutExpired, RuntimeError):
            if not prepare_main:
                raise
            # 冷启动时管理服务可能尚不可查询。安装目录仅证明实例配置存在，绝不用来猜端口。
            vms = self.manager_exe.parent.parent / 'vms'
            installed = [p for p in vms.glob('MuMuPlayer-*')
                         if re.fullmatch(r'MuMuPlayer-[0-9.]+-' + str(vmindex), p.name)
                         and (p/'configs'/'vm_config.json').is_file()]
            if len(installed) != 1:
                raise ValueError(f'冷启动前无法确认实例 {vmindex} 的本地配置')
            self.check_stop(stop_event)
            if not self.ensure_main_process_running(stop_event=stop_event):
                self.check_stop(stop_event)
                raise RuntimeError('管理主程序未就绪')
            players = self.get_all_players()
        self.check_stop(stop_event)
        info = players.get(str(vmindex))
        if not isinstance(info, dict) or int(info.get('index', vmindex)) != vmindex:
            raise ValueError(f'管理信息不能确认实例 {vmindex}')
        return info

    def confirmed_serial(self, vmindex: int, *, stop_event=None) -> str:
        self.check_stop(stop_event)
        players = self.get_all_players()
        self.check_stop(stop_event)
        info = players.get(str(vmindex))
        if not isinstance(info, dict) or int(info.get('index', vmindex)) != vmindex:
            raise ValueError(f'管理信息不能确认实例 {vmindex}')
        host, port = info.get('adb_host_ip'), info.get('adb_port')
        if not info.get('is_android_started') or not host or isinstance(port, bool):
            raise ValueError('实例未就绪或缺少可信 ADB 映射')
        if not str(port).isdigit() or not 1 <= int(port) <= 65535:
            raise ValueError('管理信息缺少有效 ADB 端口')
        serial = f'{host}:{int(port)}'
        for key, other in players.items():
            if key != str(vmindex) and other.get('adb_host_ip') == host and str(other.get('adb_port')) == str(port):
                raise ValueError('多个实例指向同一 ADB 地址')
        return serial

    def verify_serial(self, vmindex, serial, *, stop_event=None):
        if self.confirmed_serial(vmindex, stop_event=stop_event) != serial:
            raise ValueError('实例 ADB 映射已变化，拒绝继续操作')

    def is_android_started(self, vmindex: int, *, timeout: float = MANAGER_TIMEOUT_SEC) -> bool:
        """检查 Android 系统是否已完全启动。"""
        info = self.get_player_info(vmindex, timeout=timeout)
        return bool(info.get("is_android_started", False))

    def ensure_main_process_running(self, *, stop_event=None, timeout_sec: float = 15) -> bool:
        """确保 MuMu 主程序 (MuMuNxMain.exe) 处于运行状态。"""
        # 检查进程
        stop_event = stop_event or threading.Event()
        if stop_event.is_set():
            return False
        deadline = time.monotonic() + timeout_sec
        main_exe = (self.manager_exe.parent / "MuMuNxMain.exe").resolve()
        if not main_exe.exists():
            return True

        res = run_client(
            ["tasklist", "/fi", "IMAGENAME eq MuMuNxMain.exe"],
            timeout=min(MANAGER_TIMEOUT_SEC, timeout_sec),
        )
        stdout_text = res.stdout or ""
        if "MuMuNxMain.exe" not in stdout_text:
            if stop_event.is_set() or time.monotonic() >= deadline:
                return False
            logger.info("MuMu 主程序未启动，正在独立拉起主程序...")
            creationflags = 0
            if os.name == "nt":
                creationflags = subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
            subprocess.Popen(
                [str(main_exe), "--from-shortcut"],
                cwd=str(self.manager_exe.parent),
                creationflags=creationflags,
                close_fds=True,
            )
            if stop_event.wait(min(5, max(0, deadline - time.monotonic()))):
                return False
        return not stop_event.is_set()

    def launch_player(self, vmindex: int, timeout_sec: int = 60, *, stop_event=None) -> bool:
        """有界启动：主程序准备 15 秒、受理重试 45 秒、Android 就绪默认 60 秒；停服不关机。"""
        stop_event = stop_event or threading.Event()
        deadline = time.monotonic() + 15 + LAUNCH_RETRY_WINDOW_SEC + timeout_sec

        def remaining(until=deadline):
            if stop_event.is_set():
                raise InterruptedError("开机被停服中断")
            budget = min(deadline, until) - time.monotonic()
            if budget <= 0:
                raise TimeoutError("开机超过截止时间")
            return min(MANAGER_TIMEOUT_SEC, budget)

        def pause(seconds, until=deadline):
            remaining(until)
            if stop_event.wait(min(seconds, max(0, min(deadline, until) - time.monotonic()))):
                raise InterruptedError("开机被停服中断")

        try:
            remaining()
            if not self.ensure_main_process_running(stop_event=stop_event, timeout_sec=min(15, deadline-time.monotonic())):
                return False
            if self.is_android_started(vmindex, timeout=remaining()):
                return True
            logger.info("正在启动 MuMu 实例 %s...", vmindex)
            retry_until = min(deadline, time.monotonic() + LAUNCH_RETRY_WINDOW_SEC)
            while True:
                try:
                    output = self._run_manager("control", "-v", str(vmindex), "launch", timeout=remaining(retry_until))
                except subprocess.TimeoutExpired:
                    # 客户端超时不代表 MuMu 撤销了已受理的请求；先核对实际状态。
                    if self.is_android_started(vmindex, timeout=remaining()):
                        return True
                    output = ''
                if self._manager_errcode(output) == 0:
                    break
                pause(LAUNCH_RETRY_INTERVAL_SEC, retry_until)
                if self.is_android_started(vmindex, timeout=remaining(retry_until)):
                    return True
            ready_until = min(deadline, time.monotonic() + timeout_sec)
            while True:
                pause(3, ready_until)
                if self.is_android_started(vmindex, timeout=remaining(ready_until)):
                    return True
        except (InterruptedError, TimeoutError, subprocess.TimeoutExpired, OSError, ValueError, RuntimeError) as exc:
            logger.warning("实例 %s 开机未完成: %s", vmindex, exc)
            return False

    @staticmethod
    def _manager_errcode(output: str) -> int:
        """读取 MuMuManager JSON 输出中的 errcode；无此字段视为成功。"""
        try:
            data = json.loads(output)
        except json.JSONDecodeError:
            return 0
        try:
            return int(data.get("errcode", 0)) if isinstance(data, dict) else 0
        except (TypeError, ValueError):
            return 0

    def shutdown_player(self, vmindex: int, timeout_sec: float = 30.0, *, stop_event=None) -> bool:
        """有界关闭指定安卓实例并轮询确认离线；绝不关闭 MuMuNxMain 主程序。"""
        stop_event = stop_event or threading.Event()
        deadline = time.monotonic() + max(1.0, float(timeout_sec))

        def remaining():
            if stop_event.is_set():
                raise InterruptedError("关机被停服中断")
            budget = deadline - time.monotonic()
            if budget <= 0:
                raise TimeoutError("关机确认超时")
            return min(MANAGER_TIMEOUT_SEC, budget)

        def is_stopped(info: object) -> bool:
            return (
                isinstance(info, dict)
                and info.get("is_android_started") is False
                and info.get("is_process_started") is False
            )

        try:
            if is_stopped(self.get_player_info(vmindex, timeout=remaining())):
                return True
            logger.info("正在关闭 MuMu 实例 %s...", vmindex)
            output = self._run_manager("control", "-v", str(vmindex), "shutdown", timeout=remaining(), check=True)
            if self._manager_errcode(output) != 0:
                logger.warning("关闭 MuMu 实例 %s 返回失败: %s", vmindex, output)
                return False
            while True:
                info = self.get_player_info(vmindex, timeout=remaining())
                if is_stopped(info):
                    return True
                wait_sec = min(1.5, max(0.0, deadline - time.monotonic()))
                if wait_sec <= 0:
                    return False
                if stop_event.wait(wait_sec):
                    return False
        except (InterruptedError, TimeoutError, subprocess.TimeoutExpired, OSError, ValueError, RuntimeError) as exc:
            logger.warning("实例 %s 关机未完成: %s", vmindex, exc)
            return False

    def mute_player(self, vmindex: int, mute: bool = True) -> bool:
        """设置模拟器自身声卡外放静音（拦截外放声音，不影响 Android 内部音频流捕获）。"""
        val = "true" if mute else "false"
        logger.info(f"设置实例 {vmindex} 系统外放静音: {val}")
        res = self._run_manager("setting", "-v", str(vmindex), "-k", "system_volume_close", "-val", val)
        return '"system_volume_close"' in res or "system_volume_close" in res

    def show_player_window(self, vmindex: int) -> bool:
        """显示模拟器前台窗口，确保 DWM 渲染交换链维持满帧率。"""
        self._run_manager("control", "-v", str(vmindex), "show_window")
        return True

    def hide_player_window(self, vmindex: int) -> bool:
        """隐藏模拟器窗口，实现完全后台静默运行。"""
        self._run_manager("control", "-v", str(vmindex), "hide_window")
        return True

    def get_player_hwnd(self, vmindex: int) -> int | None:
        """获取指定模拟器实例的主窗口句柄 (HWND)。"""
        out = self._run_manager("info", "-v", str(vmindex))
        try:
            data = json.loads(out)
            if str(vmindex) in data:
                data = data[str(vmindex)]
            main_wnd_str = data.get("main_wnd")
            if main_wnd_str:
                hwnd = int(main_wnd_str, 16)
                if os.name == "nt":
                    import ctypes
                    if not ctypes.windll.user32.IsWindow(ctypes.c_void_p(hwnd)):
                        return None
                return hwnd or None
        except Exception as e:
            logger.debug(f"获取实例 {vmindex} 窗口句柄失败: {e}")
        return None

    def layout_player_window(
        self,
        vmindex: int,
        pos_x: int,
        pos_y: int,
        size_w: int | None = None,
        size_h: int | None = None,
    ) -> bool:
        """设置模拟器窗口的位置与尺寸。"""
        cmd = ["control", "-v", str(vmindex), "layout_window", "--pos_x", str(pos_x), "--pos_y", str(pos_y)]
        if size_w is not None:
            cmd.extend(["--size_w", str(size_w)])
        if size_h is not None:
            cmd.extend(["--size_h", str(size_h)])
        if os.name == "nt":
            hwnd = self.get_player_hwnd(vmindex)
            if not hwnd:
                logger.warning("实例 %s 的窗口布局失败，窗口句柄无效", vmindex)
                return False
            import ctypes
            flags = 0x0004 | 0x0010 | 0x4000  # NOZORDER | NOACTIVATE | ASYNCWINDOWPOS
            if size_w is None or size_h is None:
                flags |= 0x0001  # NOSIZE
            ok = ctypes.windll.user32.SetWindowPos(
                ctypes.c_void_p(hwnd), None, pos_x, pos_y, size_w or 0, size_h or 0, flags)
            logger.log(logging.INFO if ok else logging.WARNING, "实例 %s 的窗口布局%s",
                       vmindex, "请求已提交" if ok else "失败")
            return bool(ok)
        self._run_manager(*cmd)
        return True

    def send_player_to_bottom(
        self,
        vmindex: int,
        pos_x: int | None = None,
        pos_y: int | None = None,
    ) -> bool:
        """将模拟器窗口放置在所有其他应用窗口的最底层 (HWND_BOTTOM)，且不抢占前台焦点。

        参数:
        - vmindex: 实例索引
        - pos_x: 可选指定 X 坐标（若指定则同步平移窗口，若为 None 则保持当前坐标）
        - pos_y: 可选指定 Y 坐标

        效果：
        1. 保持窗口显示 (Show) 状态，确保 Windows DWM 分配满帧率渲染视口；
        2. 沉入所有普通窗口下方，不遮挡用户的日常办公/网页操作，也不抢占键盘鼠标焦点；
        3. 可根据调度平台需要指定桌面位置坐标（如安全复位到可视区域）。
        """
        if not self.show_player_window(vmindex):
            return False
        logger.info("已显示实例 %s 窗口", vmindex)

        if os.name == "nt":
            hwnd = self.get_player_hwnd(vmindex)
            if hwnd:
                import ctypes
                HWND_BOTTOM = 1
                SWP_NOSIZE = 0x0001
                SWP_NOACTIVATE = 0x0010
                SWP_ASYNCWINDOWPOS = 0x4000
                flags = SWP_NOSIZE | SWP_NOACTIVATE | SWP_ASYNCWINDOWPOS
                if pos_x is None and pos_y is None:
                    flags |= 0x0002  # SWP_NOMOVE
                tx = pos_x or 0
                ty = pos_y or 0
                ok = ctypes.windll.user32.SetWindowPos(
                    ctypes.c_void_p(hwnd),
                    ctypes.c_void_p(HWND_BOTTOM),
                    tx,
                    ty,
                    0,
                    0,
                    flags,
                )
                if ok:
                    logger.info("实例 %s 的窗口置底请求已提交", vmindex)
                    return True
            logger.warning("实例 %s 的窗口置底失败", vmindex)
            return False
        return self.layout_player_window(vmindex, pos_x or 0, pos_y or 0) if pos_x is not None or pos_y is not None else True

    def move_player_offscreen(
        self,
        vmindex: int,
        pos_x: int | None = None,
        pos_y: int | None = None,
    ) -> bool:
        """将模拟器窗口移出主屏幕工作区边缘（屏幕外位置），保持 DWM 视口激活但不在屏幕上可见。

        默认坐标为 (-3200, 0)，确保移出绝大多数常见主副屏幕可视区域。
        """
        if not self.show_player_window(vmindex):
            return False
        target_x = pos_x if pos_x is not None else -3200
        target_y = pos_y if pos_y is not None else 0
        logger.info(f"正在将实例 {vmindex} 窗口移出主工作区边缘至坐标 ({target_x}, {target_y})...")
        return self.layout_player_window(vmindex, pos_x=target_x, pos_y=target_y)

    def apply_window_display_mode(
        self,
        vmindex: int,
        window_mode: str = "foreground",
        pos_x: int | None = None,
        pos_y: int | None = None,
    ) -> bool:
        """统一应用窗口显示模式：
        - 'foreground': 正常前台展示；
        - 'bottom': 放置在其他应用窗口底层且不抢焦点；
        - 'offscreen': 移出主工作区边缘（支持自定义 pos_x, pos_y）；
        - 'hidden' / 'background': 完全后台隐藏静默（帧率受限）。
        """
        mode = window_mode.lower().strip()
        if mode in ("hidden", "background"):
            return self.hide_player_window(vmindex)
        elif mode == "bottom":
            return self.send_player_to_bottom(vmindex, pos_x=pos_x, pos_y=pos_y)
        elif mode in ("offscreen", "edge"):
            return self.move_player_offscreen(vmindex, pos_x=pos_x, pos_y=pos_y)
        else:
            return self.show_player_window(vmindex)

    def optimize_performance_for_recording(
        self,
        vmindex: int,
        mute: bool = True,
        disable_dynamic_fps: bool = True,
        window_mode: str = "foreground",
        pos_x: int | None = None,
        pos_y: int | None = None,
        stop_event=None,
    ) -> bool:
        """为录播环境执行模拟器底层调优：
        1. 统一应用录播基础预设（外放静音、禁用省电降频、30 帧、性能优先、gpu_mode=middle、DX 稳定、720×1280 竖屏与窗口防呆）；
        2. 绝不覆写用户已摆放的桌面窗口坐标文件，仅按 window_mode 控制前台/置底/屏外/隐藏显示。
        """
        self.check_stop(stop_event)
        pairs: list[tuple[str, str]] = []
        if mute:
            pairs.extend(_MUTE_SETTINGS)
        if disable_dynamic_fps:
            logger.info(f"设置实例 {vmindex} 录播性能预设: dynamic_adjust_frame_rate = false, max_frame_rate = 30, gpu_mode = middle")
            pairs.extend(_PERF_SETTINGS)
        # 复用统一基础录播参数（DX 稳定渲染、720×1280 竖屏与窗口防呆），下次开机完全生效。
        pairs.extend(_DISPLAY_WINDOW_SETTINGS)
        try:
            self._apply_settings_batch(vmindex, pairs, timeout=SETTINGS_BUDGET_SEC, stop_event=stop_event)
        except InterruptedError:
            raise
        except Exception as exc:
            logger.warning("实例 %s 写入录播调优参数异常（不影响继续录制）: %s", vmindex, exc)

        self.check_stop(stop_event)
        displayed = self.apply_window_display_mode(vmindex, window_mode=window_mode, pos_x=pos_x, pos_y=pos_y)
        self.check_stop(stop_event)
        return displayed

    def _customer_config_path(self, vmindex: int) -> Path | None:
        vms = self.manager_exe.parent.parent / "vms"
        if not vms.is_dir():
            return None
        matches = [
            p / "configs" / "customer_config.json"
            for p in vms.glob("MuMuPlayer-*")
            if re.fullmatch(r"MuMuPlayer-[0-9.]+-" + str(vmindex), p.name)
            and (p / "configs" / "customer_config.json").is_file()
        ]
        return matches[0] if len(matches) == 1 else None

    def _apply_settings_batch(
        self,
        vmindex: int,
        pairs: Iterable[tuple[str, str]],
        *,
        timeout: float = PRESET_TIMEOUT_SEC,
        stop_event=None,
    ) -> bool:
        items = list(pairs)
        if not items:
            return True
        deadline = time.monotonic() + max(1.0, float(timeout))

        def remaining() -> float:
            self.check_stop(stop_event)
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError("录播预设写入超时")
            return min(MANAGER_TIMEOUT_SEC, left)

        batch_args: list[str] = ["setting", "-v", str(vmindex)]
        for k, v in items:
            batch_args.extend(["-k", k, "-val", v])
        try:
            out = self._run_manager(*batch_args, timeout=remaining(), check=True)
            if self._manager_errcode(out) == 0:
                return True
        except (InterruptedError, TimeoutError, subprocess.TimeoutExpired):
            raise
        except Exception as exc:
            logger.debug("实例 %s 批量设置失败，尝试逐键写入: %s", vmindex, exc)

        all_ok = True
        for k, v in items:
            try:
                out = self._run_manager("setting", "-v", str(vmindex), "-k", k, "-val", v, timeout=remaining(), check=True)
                if self._manager_errcode(out) != 0:
                    all_ok = False
            except (InterruptedError, TimeoutError, subprocess.TimeoutExpired):
                raise
            except Exception as exc:
                logger.warning("实例 %s 写入设置 %s=%s 失败: %s", vmindex, k, v, exc)
                all_ok = False
        return all_ok

    def _sync_offline_window_rect(
        self,
        vmindex: int,
        *,
        enabled_vmindices: Iterable[int] | None,
        force: bool,
        work_area: WorkArea,
    ) -> bool:
        cfg_path = self._customer_config_path(vmindex)
        if cfg_path is None:
            return True
        try:
            raw = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            logger.warning("读取实例 %s 窗口配置失败: %s", vmindex, exc)
            return False
        if not isinstance(raw, dict):
            return False
        setting = raw.setdefault("setting", {})
        if not isinstance(setting, dict):
            return False
        player = setting.setdefault("player", {})
        if not isinstance(player, dict):
            return False
        existing = player.get("window_vertical")
        if not force and _is_vertical_window_compliant(existing, work_area):
            return True
        rect = _compute_vertical_window_rect(vmindex, enabled_vmindices, work_area)
        player["window_vertical"] = {
            "height": str(rect.height),
            "left": str(rect.left),
            "monitor": "0",
            "top": str(rect.top),
            "width": str(rect.width),
        }
        tmp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=cfg_path.parent,
                prefix=f".{cfg_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as fp:
                tmp_path = Path(fp.name)
                json.dump(raw, fp, ensure_ascii=False, indent=2)
                fp.flush()
                os.fsync(fp.fileno())
            os.replace(tmp_path, cfg_path)
            tmp_path = None
            return True
        except OSError as exc:
            logger.warning("写入实例 %s 竖屏窗口尺寸失败: %s", vmindex, exc)
            return False
        finally:
            if tmp_path is not None:
                discard_temp(tmp_path)

    def apply_recording_preset(
        self,
        vmindex: int,
        *,
        enabled_vmindices: Iterable[int] | None = None,
        force_window_layout: bool = False,
        is_running: bool | None = None,
        stop_event=None,
        timeout_sec: float = PRESET_TIMEOUT_SEC,
        work_area_provider: Callable[[], WorkArea | tuple[int, int, int, int]] | None = None,
    ) -> bool:
        """静默写入已启用实例的统一录播预设；失败仅记告警返回 False，绝不阻断开机与录播。"""
        try:
            self.check_stop(stop_event)
            settings_ok = self._apply_settings_batch(
                vmindex, RECORDING_BASE_SETTINGS, timeout=timeout_sec, stop_event=stop_event
            )
            self.check_stop(stop_event)
            if is_running is None:
                info = self.get_player_info(vmindex, timeout=min(MANAGER_TIMEOUT_SEC, timeout_sec))
                # 仅在明确确认进程与安卓均未启动时按离线写窗口配置，缺键或运行中均不触碰窗口文件。
                confirmed_offline = (
                    isinstance(info, dict)
                    and info.get("is_android_started") is False
                    and info.get("is_process_started") is False
                )
            else:
                confirmed_offline = not is_running
            if confirmed_offline:
                work_area = _normalize_work_area((work_area_provider or _get_primary_work_area)())
                window_ok = self._sync_offline_window_rect(
                    vmindex,
                    enabled_vmindices=enabled_vmindices,
                    force=force_window_layout,
                    work_area=work_area,
                )
            else:
                window_ok = True
            return bool(settings_ok and window_ok)
        except (InterruptedError, TimeoutError, subprocess.TimeoutExpired, OSError, ValueError, RuntimeError) as exc:
            logger.warning("实例 %s 写入静默录播预设未完成（不影响开机录播）: %s", vmindex, exc)
            return False

    def get_adb_serial(self, vmindex: int) -> str:
        """只接受管理查询确认的地址，不计算默认端口。"""
        return self.confirmed_serial(vmindex)

    def connect_adb(self, vmindex: int, *, serial: str, stop_event=None,
                    timeout_sec: float = CONNECT_BUDGET_SEC) -> str | None:
        """连接已确认的地址；全部重试共享同一个截止时间。"""
        stop_event = stop_event or threading.Event()
        deadline = time.monotonic() + timeout_sec
        def remaining(limit):
            self.check_stop(stop_event)
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError('ADB 连接预算耗尽')
            return min(limit, left)
        for attempt in range(5):
            run_client([str(self.adb_exe), 'connect', serial], timeout=remaining(5), cwd=self.adb_exe.parent)
            res = run_client([str(self.adb_exe), 'devices'], timeout=remaining(3), cwd=self.adb_exe.parent)
            self.check_stop(stop_event)
            if res.returncode == 0 and any(line.split()[:2] == [serial, 'device'] for line in res.stdout.splitlines()):
                return serial
            if attempt < 4:
                stop_event.wait(remaining(1.5))
        return None
