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
        assert not queries.throttled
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


def test_single_reclaim_timeout_detaches_recovers_slot_and_deduplicates_warnings(caplog):
    import inspect
    assert inspect.signature(QueryProcesses.__init__).parameters["reclaim_timeout"].default == 15.0

    queries = QueryProcesses(timeout=.25, reclaim_timeout=.2, child_command=[sys.executable, str(CHILD)])
    real_kill = queries._kill_proc
    blocked_pids = set()

    def selective_kill(proc):
        if proc is not None and proc.pid in blocked_pids:
            return
        real_kill(proc)

    queries._kill_proc = selective_kill
    try:
        with caplog.at_level("INFO", logger="src.orchestrator.room_query_process"):
            f1 = queries.submit('verify', 'block_dns')
            wait_for(lambda: any(s.proc for s in queries.slots))
            stuck_pid = next(s.proc.pid for s in queries.slots if s.proc)
            blocked_pids.add(stuck_pid)

            # 单个查房子进程回收超时后：不触发限流、Future 立即超时返回、单槽位 verify 秒恢复接单。
            assert f1.result(3).error == 'live_query_timeout'
            assert not queries.throttled
            wait_for(lambda: queries.available('verify'), timeout=2)
            fresh = queries.submit('verify', 'ok').result(5)
            assert fresh.error is None
            assert int(fresh.room.room_id.split(':')[0]) != stuck_pid

            # 在监控 20ms 高频循环期间等待一段窗口，滞留告警只记录 1 次，绝不刷屏。
            time.sleep(0.25)
            stuck_warns = [r for r in caplog.records if r.levelname == "WARNING" and "滞留" in r.getMessage()]
            assert len(stuck_warns) == 1

            # 解除强杀阻断后，滞留进程自动回收出队并记录 1 条恢复日志。
            blocked_pids.clear()
            wait_for(lambda: not psutil.pid_exists(stuck_pid), timeout=5)
            wait_for(lambda: any("恢复回收" in r.getMessage() for r in caplog.records), timeout=5)
            assert not queries.throttled
    finally:
        blocked_pids.clear()
        queries.reclaim_timeout = 5
        queries.close()


def test_three_concurrent_stuck_reclaims_throttle_locally_and_auto_recover(caplog):
    queries = QueryProcesses(timeout=.2, reclaim_timeout=.15, child_command=[sys.executable, str(CHILD)])
    real_kill = queries._kill_proc
    blocked_pids = set()
    block_all = [True]

    def controlled_kill(proc):
        if proc is None:
            return
        if block_all[0] or proc.pid in blocked_pids:
            return
        real_kill(proc)

    queries._kill_proc = controlled_kill
    try:
        with caplog.at_level("INFO", logger="src.orchestrator.room_query_process"):
            for source in ('verify', 'login', 'manual'):
                res = queries.submit(source, 'block_dns').result(3)
                assert res.error == 'live_query_timeout'
            wait_for(lambda: queries.throttled, timeout=3)
            assert not hasattr(queries, 'fatal_error')
            assert queries.stuck_count == 3
            assert not queries.available('scan')
            # 限流态直接 submit 立即快速返回 query_pool_throttled 且绝不新派生子进程。
            throttled_res = queries.submit('scan', 'ok').result(1)
            assert throttled_res.error == 'query_pool_throttled'
            assert queries.stuck_count == 3
            time.sleep(0.15)
            throttle_errs = [r for r in caplog.records if r.levelname == "ERROR" and "上限" in r.getMessage()]
            assert len(throttle_errs) == 1

            # 仅放行 1 个滞留进程恢复回收：滞留数降至 2 (<3) 即自动解除限流并恢复查房。
            stuck_pids = [s.pid for s in queries._stuck_reclaims if s.pid is not None]
            assert len(stuck_pids) == 3
            blocked_pids.update(stuck_pids[1:])
            block_all[0] = False
            wait_for(lambda: not queries.throttled, timeout=5)
            assert queries.stuck_count == 2
            assert queries.available('scan')
            assert any("自动解除限流" in r.getMessage() for r in caplog.records)
            ok_res = queries.submit('scan', 'ok').result(5)
            assert ok_res.error is None
    finally:
        block_all[0] = False
        blocked_pids.clear()
        queries._kill_proc = real_kill
        queries.reclaim_timeout = 5
        queries.close()


def test_stderr_diagnostics_sanitized_and_in_memory_ttwid_reused_across_respawns(caplog):
    queries = QueryProcesses(timeout=30, idle_timeout=0.35, child_command=[sys.executable, str(CHILD)])
    try:
        with caplog.at_level("WARNING", logger="src.orchestrator.room_query_process"):
            # 1. 子进程崩溃写入敏感 stderr：日志保留脱敏线索但绝不泄露 URL、ttwid 或本机路径。
            bad = queries.submit('manual', 'stderr_exit').result(5)
            assert bad.error == 'live_query_failed'
            wait_for(lambda: any("boom" in r.getMessage() for r in caplog.records), timeout=3)
            assert "SECRET_TTWID_999" not in caplog.text
            assert "https://live.douyin.com" not in caplog.text
            assert r"C:\Users\demo" not in caplog.text

            # 2. 首次产生 ttwid -> 等空闲子进程过期退出 -> 拉起新子进程自动复用父进程内存 ttwid。
            first = queries.submit('scan', 'ttwid_echo').result(5)
            assert first.error is None
            assert first.room.room_id.startswith('reused:0:')
            pid1 = int(first.room.room_id.split(':')[-1])
            wait_for(lambda: not psutil.pid_exists(pid1), timeout=3)

            second = queries.submit('verify', 'ttwid_echo').result(5)
            assert second.error is None
            assert second.room.room_id.startswith('reused:1:')
            pid2 = int(second.room.room_id.split(':')[-1])
            assert pid2 != pid1

            # 3. 子进程刷新 ttwid 后父进程内存中更新并传递给下一个重建子进程，且全程不落日志、不进 ResolvedRoom。
            refreshed = queries.submit('scan', 'ttwid_refresh').result(5)
            assert refreshed.error is None
            pid_ref = int(refreshed.room.room_id.split(':')[-1])
            wait_for(lambda: not psutil.pid_exists(pid_ref), timeout=3)
            after_refresh = queries.submit('verify', 'ttwid_echo').result(5)
            assert after_refresh.error is None
            assert after_refresh.room.room_id.startswith('reused:refreshed:')
            assert "TTWID_TOKEN_" not in caplog.text
            assert "REFRESHED_TTWID_" not in caplog.text
            assert "TTWID_TOKEN_" not in repr(second.room)
    finally:
        queries.close()


def test_job_object_assign_failure_isolates_error_and_logs_once(caplog):
    queries = QueryProcesses(timeout=10, reclaim_timeout=2, child_command=[sys.executable, str(CHILD)])
    queries.job.assign = lambda proc: (_ for _ in ()).throw(OSError("job assign denied"))
    try:
        with caplog.at_level("ERROR", logger="src.orchestrator.room_query_process"):
            res = queries.submit('manual', 'ok').result(5)
            assert res.error == 'live_query_failed'
            res2 = queries.submit('manual', 'ok').result(5)
            assert res2.error == 'live_query_failed'
            assert not hasattr(queries, 'fatal_error')
            errs = [r for r in caplog.records if r.levelname == "ERROR" and "Job Object" in r.getMessage()]
            assert len(errs) == 1
    finally:
        queries.close()


def test_room_resolver_seeded_ttwid_auto_refreshes_on_empty_body_and_sanitizer_strips_pipe_ttwid(monkeypatch):
    from types import SimpleNamespace
    from src.mvp import room_resolver as rr
    from src.origin_stream.space import sanitize_error_detail

    # 1. 带竖线和 JSON 引号的 ttwid/Cookie 必须被完整脱敏。
    sample = (
        r'{"ttwid": "1|PIPE_SECRET|9"} ttwid="1|QUOTED_SECRET|8" '
        r'Cookie: a=1; ttwid=1|COOKIE_PIPE|7 | C:\Users\demo\ffmpeg.exe'
    )
    cleaned = sanitize_error_detail(sample)
    for secret in ("PIPE_SECRET", "QUOTED_SECRET", "COOKIE_PIPE", r"C:\Users\demo"):
        assert secret not in cleaned
    assert "ffmpeg.exe" in cleaned

    # 2. RoomResolver 复用已注入的 ttwid；空正文时自动重新注册刷新。
    used_ttwids = []
    monkeypatch.setattr(rr, "register_guest_ttwid", lambda timeout=8: "FRESH_TTWID_2")

    def fake_enter(self, web_rid, ttwid):
        used_ttwids.append(ttwid)
        if ttwid == "SEEDED_STALE_1":
            return SimpleNamespace(content=b"", status_code=200, json=lambda: {})
        return SimpleNamespace(
            content=b'{"status_code": 0, "data": {"data": [{"status": 2, "id_str": "999", "title": "hi"}]}}',
            status_code=200,
            json=lambda: {"status_code": 0, "data": {"data": [{"status": 2, "id_str": "999", "title": "hi"}]}},
        )

    monkeypatch.setattr(rr.RoomResolver, "_enter", fake_enter)
    resolver = rr.RoomResolver()
    resolver.seed_ttwid("SEEDED_STALE_1")
    room = resolver.resolve("12345")
    assert used_ttwids == ["SEEDED_STALE_1", "FRESH_TTWID_2"]
    assert resolver.current_ttwid() == "FRESH_TTWID_2"
    assert room.status == rr.RoomStatus.LIVE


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
        assert not queries.throttled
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
        assert not queries.throttled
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
