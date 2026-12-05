"""测试管线单写者架构、代际队列与严格状态机 (Ticket 05)。"""
from threading import Thread
from unittest.mock import MagicMock
from weakref import ref
import pytest

from src.worker.state_machine import (
    WorkerState,
    WorkerStateMachine,
    InvalidStateTransitionError,
    GenerationActionDispatcher,
    PipelineAction,
    ActionType,
)
from src.worker.events import (
    WorkerEventEmitter,
    SegmentStartedEvent,
    SegmentFinishedEvent,
    SegmentAbortedEvent,
)


def test_state_machine_valid_transitions():
    """状态机允许合法迁移：PREFLIGHT -> RECORDING -> RECOVERING -> RECORDING -> STOPPING -> STOPPED。"""
    sm = WorkerStateMachine()
    assert sm.state == WorkerState.PREFLIGHT

    sm.transition_to(WorkerState.RECORDING)
    assert sm.state == WorkerState.RECORDING

    sm.transition_to(WorkerState.RECOVERING)
    assert sm.state == WorkerState.RECOVERING

    sm.transition_to(WorkerState.RECORDING)
    assert sm.state == WorkerState.RECORDING

    sm.transition_to(WorkerState.STOPPING)
    assert sm.state == WorkerState.STOPPING

    sm.transition_to(WorkerState.STOPPED)
    assert sm.state == WorkerState.STOPPED


@pytest.mark.parametrize('source', list(WorkerState))
@pytest.mark.parametrize('target', list(WorkerState))
def test_state_machine_transition_contract(source, target):
    """独立按 ADR 0008 核对全部状态对，不从实现的允许表推导预期。"""
    permitted = {
        ('PREFLIGHT', 'RECORDING'), ('PREFLIGHT', 'STOPPING'),
        ('RECORDING', 'RECOVERING'), ('RECORDING', 'STOPPING'),
        ('RECOVERING', 'RECORDING'), ('RECOVERING', 'STOPPING'),
        ('STOPPING', 'STOPPED'),
    }
    sm = WorkerStateMachine(source)
    if source == target or (source.value, target.value) in permitted:
        sm.transition_to(target)
        assert sm.state == target
    else:
        with pytest.raises(InvalidStateTransitionError):
            sm.transition_to(target)
        assert sm.state == source


def test_generation_action_queue_discards_stale_actions():
    """换轮清空待处理请求，提前或迟到的告警都不能占用新一轮的位置。"""
    dispatcher = GenerationActionDispatcher()
    first = dispatcher.advance_generation()
    stale_action = PipelineAction(ActionType.FATAL_STOP, first, '旧轮告警')
    dispatcher.post_action(stale_action)
    dispatcher.post_action(PipelineAction(ActionType.RESTART_SEGMENT, first + 1, '提前到达'))
    second = dispatcher.advance_generation()
    assert second == first + 1
    dispatcher.post_action(stale_action)
    valid_action = PipelineAction(ActionType.IN_PLACE_HEAL, second, '当前轮告警')
    dispatcher.post_action(valid_action)
    assert dispatcher.drain_actions() == [valid_action]


def test_action_burst_is_bounded_before_main_thread_drains():
    dispatcher = GenerationActionDispatcher()
    references = []

    def post(kind, number):
        action = PipelineAction(kind, 0, f'测试告警 {number}', created_at=number)
        references.append(ref(action))
        dispatcher.post_action(action)

    def burst():
        for number in range(1, 10_001):
            post(ActionType.IN_PLACE_HEAL, number)
        post(ActionType.RESTART_SEGMENT, 10_001)
        post(ActionType.FATAL_STOP, 10_002)
        post(ActionType.FATAL_STOP, 10_003)
        post(ActionType.IN_PLACE_HEAL, 10_004)

    producer = Thread(target=burst, daemon=True)
    producer.start()
    producer.join(5)
    assert not producer.is_alive(), '主线程尚未取件时，后台也应能投递完整批次'
    # 弱引用不会替队列持有对象，直接检查取件前实际还存着多少条。
    assert sum(item() is not None for item in references) == 3
    actions = dispatcher.drain_actions()
    assert [(a.action_type, a.reason, a.created_at) for a in actions] == [
        (ActionType.FATAL_STOP, '测试告警 10002', 10_002),
        (ActionType.RESTART_SEGMENT, '测试告警 10001', 10_001),
        (ActionType.IN_PLACE_HEAL, '测试告警 1', 1),
    ]
    assert dispatcher.drain_actions() == []
    post(ActionType.IN_PLACE_HEAL, 10_005)
    assert [a.created_at for a in dispatcher.drain_actions()] == [10_005]


def test_event_lifecycle_contract_segment_aborted_pairing():
    """事件完整性契约：每个 segment_started 必须有且仅有一个终态事件 (finished 或 aborted)。"""
    mock_stream = MagicMock()
    emitter = WorkerEventEmitter(stream=mock_stream)

    # 模拟启动切片
    emitter.emit(SegmentStartedEvent(segment_index=1, file_path="seg_1.mp4"))
    # 模拟异常中止
    emitter.emit(SegmentAbortedEvent(segment_index=1, file_path="seg_1.mp4", reason="process_killed"))

    calls = mock_stream.write.call_args_list
    assert len(calls) == 2
    assert "segment_started" in calls[0][0][0]
    assert "segment_aborted" in calls[1][0][0]
    assert "process_killed" in calls[1][0][0]
