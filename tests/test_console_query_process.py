"""真实 Windows 子进程、独立期限、容量隔离与回收验收。"""
from pathlib import Path
import sys
import threading
import time

import psutil
import pytest
from src.orchestrator.room_query_process import CAPACITY, QueryProcesses

CHILD = Path(__file__).parent / 'fixtures' / 'console_query_child.py'


def wait_for(predicate, timeout=5):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.01)
    assert predicate()


def test_process_reuse_capacity_isolation_and_shared_shutdown():
    assert CAPACITY["scan"] == 2
    queries = QueryProcesses(timeout=30, child_command=[sys.executable, str(CHILD)])
    pids = []
    try:
        first = queries.submit('manual', 'ok').result(5)
        wait_for(lambda: all(s.future is None for s in queries.slots))
        second = queries.submit('scan', 'ok').result(5)
        wait_for(lambda: all(s.future is None for s in queries.slots))
        third = queries.submit('verify', 'ok').result(5)
        pid1, seq1 = first.room.room_id.split(':')
        pid2, seq2 = second.room.room_id.split(':')
        pid3, seq3 = third.room.room_id.split(':')
        # 跨用途复用同一个空闲查询子进程，避免为不同来源各自常驻进程。
        assert pid1 == pid2 == pid3 and (seq1, seq2, seq3) == ('1', '2', '3')
        wait_for(lambda: all(s.future is None for s in queries.slots))
        futures = [queries.submit('manual', 'block_dns') for _ in range(CAPACITY['manual'])]
        assert queries.submit('manual', 'ok') is None
        futures += [queries.submit('scan', 'block_response') for _ in range(CAPACITY['scan'])]
        assert queries.submit('scan', 'ok') is None
        futures += [queries.submit('verify', 'block_lock')]
        assert queries.submit('verify', 'ok') is None
        # 扫描、启动和手动槽位全满时，登录复核仍能独立派发。
        futures += [queries.submit('login', 'block_response')]
        assert queries.submit('login', 'ok') is None
        futures += [queries.submit('title', 'block_response') for _ in range(CAPACITY['title'])]
        assert queries.submit('title', 'ok') is None
        wait_for(lambda: all(s.proc for s in queries.slots))
        pids = [s.proc.pid for s in queries.slots]
        started = time.monotonic()
        queries.close()
        assert time.monotonic() - started < 5.5
        assert all(f.done() for f in futures)
        assert not any(psutil.pid_exists(pid) for pid in pids)
        assert not any(t.name == 'room-query-ipc' for t in threading.enumerate())
    finally:
        if not queries.closing.is_set():
            queries.close()


@pytest.mark.parametrize('phase', ['dns', 'partial'], ids=['无响应', '半条响应'])
def test_blocking_phase_deadline_reclaims_before_reuse(phase):
    queries = QueryProcesses(timeout=.7, child_command=[sys.executable, str(CHILD)])
    try:
        started = time.monotonic()
        future = queries.submit('manual', 'block_' + phase)
        wait_for(lambda: any(s.proc for s in queries.slots))
        pid = next(s.proc.pid for s in queries.slots if s.proc)
        result = future.result(6)
        assert result.error == 'live_query_timeout'
        assert time.monotonic() - started < 5.7
        wait_for(lambda: all(s.future is None for s in queries.slots))
        assert not psutil.pid_exists(pid)
        assert queries.submit('manual', 'ok').result(5).error is None
        assert not queries.fatal_error
    finally:
        queries.close()


@pytest.mark.parametrize('raw', ['oversize', 'exit'])
def test_bad_ipc_discards_channel(raw):
    queries = QueryProcesses(child_command=[sys.executable, str(CHILD)])
    try:
        assert queries.submit('manual', raw).result(5).error == 'live_query_failed'
        wait_for(lambda: all(s.future is None for s in queries.slots))
        assert queries.submit('manual', 'ok').result(5).error is None
    finally:
        queries.close()


def test_repeated_timeouts_keep_process_and_thread_count_bounded():
    queries = QueryProcesses(timeout=.4, child_command=[sys.executable, str(CHILD)])
    try:
        for _ in range(5):
            future = queries.submit('manual', 'block_dns')
            assert future.result(6).error == 'live_query_timeout'
            wait_for(lambda: all(s.future is None for s in queries.slots))
            assert not any(s.proc for s in queries.slots)
            assert not any(t.name == 'room-query-ipc' for t in threading.enumerate())
    finally:
        queries.close()


def test_reclaim_failure_reports_fatal_without_returning_slot():
    queries = QueryProcesses(timeout=.3, reclaim_timeout=.2, child_command=[sys.executable, str(CHILD)])
    kill = queries._kill
    queries._kill = lambda slot: None
    try:
        future = queries.submit('verify', 'block_dns')
        wait_for(lambda: queries.fatal_error, 3)
        assert not future.done()
        assert not queries.available('verify')
    finally:
        queries._kill = kill
        queries.reclaim_timeout = 5
        with pytest.raises(RuntimeError, match='回收预算'):
            queries.close()


def test_close_waits_for_active_ipc_to_return_its_process(monkeypatch):
    queries = QueryProcesses(reclaim_timeout=.3, child_command=[sys.executable, str(CHILD)])
    future = queries.submit('verify', 'block_dns')
    wait_for(lambda: any(s.proc for s in queries.slots))
    original = queries._reap
    entered, release = threading.Event(), threading.Event()
    captured = []
    slot = next(s for s in queries.slots if s.proc)
    pid = slot.proc.pid
    def delayed(proc, deadline):
        entered.set()
        assert release.wait(3)
        original(proc, deadline)
    monkeypatch.setattr(queries, '_reap', delayed)
    def close():
        try:
            queries.close()
        except Exception as exc:
            captured.append(exc)
    closer = threading.Thread(target=close)
    closer.start()
    try:
        assert entered.wait(2)
        closer.join(2)
        assert not closer.is_alive()
        assert len(captured) == 1 and 'IPC' in str(captured[0])
        assert future.result(1).error == 'service_interrupted'
        assert queries.job.handle is None
        queries.close()
    finally:
        release.set()
        slot.thread.join(2)
    assert slot.proc is None and not psutil.pid_exists(pid)


def test_mru_reuses_hot_process_reclaims_cold_burst_and_drops_to_zero():
    queries = QueryProcesses(timeout=30, idle_timeout=0.6, child_command=[sys.executable, str(CHILD)])
    try:
        # 突发并发 3 路查询，强制拉起 3 个独立子进程并全部正常归还共享空闲池。
        burst = [
            queries.submit('scan', 'sleep_0.2'),
            queries.submit('scan', 'sleep_0.2'),
            queries.submit('verify', 'sleep_0.2'),
        ]
        burst_pids = {int(f.result(5).room.room_id.split(':')[0]) for f in burst}
        assert len(burst_pids) == 3
        wait_for(lambda: all(s.future is None for s in queries.slots))

        # 持续以单路高频跨用途复用尾部最热进程超过 idle_timeout，其余 2 个冷进程须自动回收。
        hot_pids = set()
        for idx in range(7):
            src = 'scan' if idx % 2 == 0 else 'title'
            res = queries.submit(src, 'ok').result(5)
            assert res.error is None
            hot_pids.add(int(res.room.room_id.split(':')[0]))
            wait_for(lambda: all(s.future is None for s in queries.slots))
            time.sleep(0.12)
        assert len(hot_pids) == 1
        hot_pid = next(iter(hot_pids))
        cold_pids = burst_pids - hot_pids
        wait_for(lambda: all(not psutil.pid_exists(pid) for pid in cold_pids), timeout=3)
        assert psutil.pid_exists(hot_pid)

        # 全部静默超过 idle_timeout 后，最后一个热进程也应自动归零回收。
        wait_for(lambda: not psutil.pid_exists(hot_pid), timeout=3)

        # 归零后再次查询应无缝拉起新进程成功返回。
        reborn = queries.submit('manual', 'ok').result(5)
        assert reborn.error is None
        reborn_pid = int(reborn.room.room_id.split(':')[0])
        assert reborn_pid != hot_pid and psutil.pid_exists(reborn_pid)
        assert not queries.fatal_error
    finally:
        queries.close()


def test_dead_idle_process_is_discarded_transparently():
    queries = QueryProcesses(timeout=30, idle_timeout=30, child_command=[sys.executable, str(CHILD)])
    try:
        first = queries.submit('scan', 'ok').result(5)
        pid1 = int(first.room.room_id.split(':')[0])
        wait_for(lambda: all(s.future is None for s in queries.slots))

        # 外部意外杀掉空闲池中的子进程后，下一笔查询不得报错，须清理死句柄并透明新建进程。
        proc = psutil.Process(pid1)
        proc.kill()
        proc.wait(3)

        second = queries.submit('verify', 'ok').result(5)
        assert second.error is None
        pid2 = int(second.room.room_id.split(':')[0])
        assert pid2 != pid1 and psutil.pid_exists(pid2)
        assert not queries.fatal_error
    finally:
        queries.close()


def test_close_reaps_both_active_and_idle_pool_processes():
    queries = QueryProcesses(timeout=30, idle_timeout=30, child_command=[sys.executable, str(CHILD)])
    try:
        burst = [queries.submit('scan', 'sleep_0.15'), queries.submit('verify', 'sleep_0.15')]
        pids = {int(f.result(5).room.room_id.split(':')[0]) for f in burst}
        assert len(pids) == 2
        wait_for(lambda: all(s.future is None for s in queries.slots))

        # 仅借出其中 1 个作为在途阻塞查询，另 1 个留在共享空闲池中。
        active = queries.submit('manual', 'block_dns')
        wait_for(lambda: any(s.proc for s in queries.slots))
        started = time.monotonic()
        queries.close()
        assert time.monotonic() - started < 5.5
        assert active.result(1).error == 'service_interrupted'
        assert all(not psutil.pid_exists(pid) for pid in pids)
        assert not any(t.name == 'room-query-ipc' for t in threading.enumerate())
    finally:
        if not queries.closing.is_set():
            queries.close()
