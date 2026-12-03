"""恢复次数只受 5 分钟滚动窗口约束，不设整场上限。"""
import io
from types import SimpleNamespace

from src.worker.controller import WorkerController, WorkerConfig
from src.worker.events import WorkerEventEmitter


def make_controller(tmp_path):
    return WorkerController(WorkerConfig(0, '123', tmp_path, target_kind='room_id', expected_anchor_uid='456',
                                         session_key='本场'), WorkerEventEmitter(io.StringIO()))


def test_stop_interrupts_cooldown(tmp_path,monkeypatch):
    ctrl = make_controller(tmp_path)
    assert ctrl._consume_recovery_budget()
    assert ctrl._consume_recovery_budget()
    monkeypatch.setattr(ctrl.stop_event,'wait',lambda _:ctrl.request_stop())
    assert not ctrl._consume_recovery_budget()
    assert ctrl._wait_reason == '恢复过于频繁，正在冷却' and not ctrl._fatal_error
    assert ctrl.stop_requested


def test_no_session_wide_limit_across_windows(tmp_path, monkeypatch):
    ctrl = make_controller(tmp_path)
    value = [1000.0]
    import time
    monkeypatch.setattr('src.worker.controller.time', SimpleNamespace(monotonic=lambda:value[0],
        time=lambda:1800000000+value[0],strftime=time.strftime,localtime=time.localtime))
    monkeypatch.setattr(ctrl.stop_event,'wait',lambda seconds:value.__setitem__(0,value[0]+seconds))
    for _ in range(10):
        value[0] += 301
        assert ctrl._consume_recovery_budget()
    assert not ctrl._fatal_error and not ctrl.stop_requested
    value[0] += 10
    assert ctrl._consume_recovery_budget()
    value[0] += 10
    before=value[0]
    assert ctrl._consume_recovery_budget()
    assert value[0]-before==280 and not ctrl._fatal_error and not ctrl.stop_requested
