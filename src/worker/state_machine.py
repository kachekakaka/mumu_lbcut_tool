"""Worker 单写者生命周期状态机与代际动作队列 (Ticket 05)。"""
from enum import Enum
from dataclasses import dataclass
import logging
import threading
import time

logger = logging.getLogger("WorkerStateMachine")


class WorkerState(str, Enum):
    """Worker 五阶段核心生命周期状态。"""
    PREFLIGHT = "PREFLIGHT"
    RECORDING = "RECORDING"
    RECOVERING = "RECOVERING"
    STOPPING = "STOPPING"
    STOPPED = "STOPPED"


class ActionType(str, Enum):
    """看门狗与后台检测投递给主线程的动作意图。"""
    IN_PLACE_HEAL = "IN_PLACE_HEAL"
    RESTART_SEGMENT = "RESTART_SEGMENT"
    FATAL_STOP = "FATAL_STOP"


@dataclass(frozen=True)
class MediaProgress:
    sampled_at: float
    size_mb: float
    media_sec: float | None
    frame_seq: int | None
    byte_stall_sec: float
    media_stall_sec: float
    frozen_sec: float


@dataclass
class PipelineAction:
    """管线控制动作意图，必须携带快照代际 ID。"""
    action_type: ActionType
    generation_id: int
    reason: str
    created_at: float = 0.0
    progress: MediaProgress | None = None

    def __post_init__(self):
        if not self.created_at:
            self.created_at = time.time()


class InvalidStateTransitionError(RuntimeError):
    """状态机非法迁移异常。"""
    pass


class WorkerStateMachine:
    """严格有向状态机。

    合法迁移图：
    - PREFLIGHT  -> RECORDING, STOPPING
    - RECORDING  -> RECOVERING, STOPPING
    - RECOVERING -> RECORDING, STOPPING
    - STOPPING   -> STOPPED
    - STOPPED    -> (终态，禁止任何迁出)
    重复请求当前状态为幂等空操作；所有结束路径必须先进入 STOPPING。
    """

    ALLOWED_TRANSITIONS = {
        WorkerState.PREFLIGHT: {WorkerState.RECORDING, WorkerState.STOPPING},
        WorkerState.RECORDING: {WorkerState.RECOVERING, WorkerState.STOPPING},
        WorkerState.RECOVERING: {WorkerState.RECORDING, WorkerState.STOPPING},
        WorkerState.STOPPING: {WorkerState.STOPPED},
        WorkerState.STOPPED: set(),  # 终态无迁出
    }

    def __init__(self, initial_state: WorkerState = WorkerState.PREFLIGHT):
        self._state = initial_state

    @property
    def state(self) -> WorkerState:
        return self._state

    def transition_to(self, new_state: WorkerState) -> None:
        """执行状态迁移，校验合法性。"""
        if new_state == self._state:
            return

        allowed = self.ALLOWED_TRANSITIONS.get(self._state, set())
        if new_state not in allowed:
            raise InvalidStateTransitionError(
                f"非法状态跃迁: 无法从 {self._state.value} 直接迁入 {new_state.value}。"
            )

        logger.info(f"Worker 状态机迁移: {self._state.value} -> {new_state.value}")
        self._state = new_state


class GenerationActionDispatcher:
    """每轮采集按优先级各保留一条请求，只有主线程能换轮和取件。"""

    _PRIORITY = (ActionType.FATAL_STOP, ActionType.RESTART_SEGMENT, ActionType.IN_PLACE_HEAL)

    def __init__(self):
        self._lock = threading.Lock()
        self._generation_id = 0
        self._pending: dict[ActionType, PipelineAction] = {}

    def advance_generation(self) -> int:
        with self._lock:
            self._generation_id += 1
            self._pending.clear()
            return self._generation_id

    def post_action(self, action: PipelineAction) -> None:
        """同级保留第一次上报的原因和时间，投递无需等待空位。"""
        with self._lock:
            if action.generation_id == self._generation_id and action.action_type in self._PRIORITY:
                self._pending.setdefault(action.action_type, action)

    def drain_actions(self) -> list[PipelineAction]:
        with self._lock:
            actions = [self._pending[kind] for kind in self._PRIORITY if kind in self._pending]
            self._pending.clear()
            return actions
