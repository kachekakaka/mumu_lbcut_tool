"""模拟器实例池：查询实例在线状态、按需拉起实例开机与持锁闲时关机。

实例的分配与占用只记录在调度数据库；本模块不持有占用状态。
"""
import logging

from src.mvp.config import detect_mumu_environment
from src.mvp.mumu_client import InstanceProcessMetrics, MuMuClient, query_instance_process_metrics
from src.orchestrator.models import InstanceSlot, InstanceStatus
from src.worker.naming_lock import LockAcquisitionError, WorkerInstanceLock

logger = logging.getLogger(__name__)


class MumuNotInstalledError(FileNotFoundError):
    """本机未配置 MUMU_HOME 且未检测到 MuMu 安装目录时抛出，供调度器合法进入无模拟器运行态。"""


class MumuConfigInvalidError(FileNotFoundError):
    """用户显式配置的 MUMU_HOME 路径无效时抛出，启动阶段应明确拦住而非静默重试。"""


class InstancePool:
    """MuMu 实例查询、按需开机与闲时安全关机；应用收尾归 Worker 所有。"""

    def __init__(self, mumu_client: MuMuClient | None = None) -> None:
        self._mumu = mumu_client

    @property
    def mumu(self) -> MuMuClient:
        if self._mumu is None:
            env = detect_mumu_environment()
            if env.status == "not_installed":
                raise MumuNotInstalledError(env.message)
            if env.status == "invalid":
                raise MumuConfigInvalidError(env.message)
            self._mumu = MuMuClient(env.manager_exe, env.adb_exe)
        return self._mumu

    def refresh(self) -> list[InstanceSlot]:
        """扫描全部实例；Android 未启动的实例报告为离线。查询失败时抛出，由调用方保留原状态。"""
        slots = []
        for inst in self.mumu.list_available_instances():
            started = bool(inst.get("android_started"))
            slots.append(InstanceSlot(vmindex=inst["vmindex"], name=inst.get("name", f"player_{inst['vmindex']}"),
                                      status=InstanceStatus.IDLE if started else InstanceStatus.OFFLINE,
                                      raw_info=inst.get("raw_info", {})))
        return slots

    def get_instance_metrics(self, vmindex: int) -> InstanceProcessMetrics | None:
        """零 ADB 开销查询指定实例宿主机进程的物理内存与开机时间戳；失败静默返回 None。"""
        return query_instance_process_metrics(vmindex)

    def prepare_recording_preset(
        self,
        vmindex: int,
        *,
        enabled_vmindices: list[int] | None = None,
        force_window_layout: bool = False,
        is_running: bool | None = None,
        stop_event=None,
    ) -> bool:
        """为已启用实例静默写入录播预设；失败仅记告警返回 False，绝不阻断开机与录播。"""
        try:
            return bool(
                self.mumu.apply_recording_preset(
                    vmindex,
                    enabled_vmindices=enabled_vmindices,
                    force_window_layout=force_window_layout,
                    is_running=is_running,
                    stop_event=stop_event,
                )
            )
        except Exception as exc:
            logger.warning("实例 %s 写入静默录播预设异常（不影响开机录播）: %s", vmindex, exc)
            return False

    def boot_instance(self, vmindex: int, stop_event=None, *, enabled_vmindices: list[int] | None = None) -> bool:
        """按需启动指定 MuMu 实例并等待 Android 就绪；离线开机前先静默保底写入录播预设。"""
        self.prepare_recording_preset(
            vmindex,
            enabled_vmindices=enabled_vmindices,
            force_window_layout=False,
            is_running=False,
            stop_event=stop_event,
        )
        if stop_event is not None and stop_event.is_set():
            return False
        try:
            ok = bool(self.mumu.launch_player(vmindex, stop_event=stop_event))
        except Exception as exc:
            logger.warning("实例 %s 自动开机异常: %s", vmindex, exc)
            return False
        if not ok:
            logger.warning("实例 %s 自动开机失败", vmindex)
        return ok

    def shutdown_instance(self, vmindex: int, stop_event=None) -> tuple[bool, str]:
        """先独占共享实例 OS 锁再关机，防止误关隔离测试或外部 Worker 正在使用的实例。"""
        if stop_event is not None and stop_event.is_set():
            return False, "cancelled"
        lock = WorkerInstanceLock(vmindex=vmindex)
        try:
            lock.acquire(silent=True)
        except LockAcquisitionError:
            logger.info("实例 %s 已被外部实例锁占用，跳过闲时自动关机", vmindex)
            return False, "lock_busy"
        except Exception as exc:
            logger.warning("实例 %s 获取共享锁异常，跳过闲时自动关机: %s", vmindex, exc)
            return False, "lock_error"
        try:
            if stop_event is not None and stop_event.is_set():
                return False, "cancelled"
            ok = bool(self.mumu.shutdown_player(vmindex, stop_event=stop_event))
            if ok:
                return True, "ok"
            if stop_event is not None and stop_event.is_set():
                return False, "cancelled"
            logger.warning("实例 %s 闲时自动关机未确认离线", vmindex)
            return False, "shutdown_failed"
        except Exception as exc:
            logger.warning("实例 %s 闲时自动关机异常: %s", vmindex, exc)
            return False, "shutdown_failed"
        finally:
            lock.release()
