"""任务诊断不干预录制、控制与事件回放的边界。"""
import errno
import io
import json
import logging
import os
from queue import Queue
import subprocess
import sys
import threading
import time

import pytest

from src.worker import diagnostics
from src.worker.adb_client import AdbDeviceClient
from src.worker.controller import WorkerConfig, WorkerController
from src.worker.events import WorkerEventEmitter, WorkerStoppedEvent
from src.mvp.dep_manager import DependencyManager
from worker_harness import build_worker, assert_paired


def error(diag, message):
    diag.handle(logging.LogRecord('test', logging.ERROR, __file__, 1, message, (), None))


@pytest.mark.parametrize('stop_at', [59, 60, 61, 120])
def test_completed_window_and_inflight_are_independent(stop_at):
    now, lines = [0], []
    diag = diagnostics.TaskDiagnostics('j', 1, clock=lambda: now[0], wall=lambda: now[0], sink=lines.append)
    slow = diag.begin('lb1', '焦点', 'displays')
    now[0] = stop_at - 1
    fast = diag.begin('lb1', '焦点', 'displays')
    diag.finish(fast, 'ok', 3)
    error(diag, '确认断连')
    now[0] = stop_at
    diag.finish(slow, 'timeout', stop_at * 1000)
    diag.identity('suspect', 100, stop_at)
    diag.finish_task()
    output = ''.join(lines)
    assert f'进行中 id={slow} ' in output and f'id={fast} ' in output
    assert output.count('"timeout": 1') == output.count('"ok": 1') == 1
    assert output.count('"suspect": 1') == 1
    assert output.count('查询开始') == output.count('查询结束') == 0


@pytest.mark.parametrize('mode', ['none', 'exempt_timeout', 'warning_loss'])
def test_minute_stop_and_identity_survive_replay(monkeypatch, tmp_path, valid_media, mode):
    from src.orchestrator.queries import Queries
    from src.orchestrator.storage import Store
    from src.worker.runtime_identity import IdentityObservation
    from test_console_api import seed
    store = Store(tmp_path / 'trial.sqlite3')
    _, job = seed(store)
    h = build_worker(monkeypatch, tmp_path, valid_media, total=80, segment=15)
    h.controller.config.job_id = job
    h.controller.emitter.set_context(job_id=job)
    diag = diagnostics.TaskDiagnostics(job, 1, clock=h.clock.monotonic, wall=h.clock.time, sink=lambda _: None)
    monkeypatch.setattr(diagnostics, 'current', diag)
    original = h.navigator_type.inspect_live_identity
    delivered = []
    def probe(nav, *args):
        o = original(nav, *args)
        if mode != 'none' and h.pipelines and h.pipelines[0].span() > 12 and not delivered:
            delivered.append(True)
            reason = 'identity_probe_timeout' if mode == 'exempt_timeout' else 'room_evidence_unavailable'
            return IdentityObservation(None, reason, o.started, o.finished, o.wall_started)
        return o
    monkeypatch.setattr(h.navigator_type, 'inspect_live_identity', probe)
    deadline = diag.deadline
    h.clock.on_sleep = lambda now: h.controller.request_stop() if now >= deadline else None
    try:
        assert h.controller.run() == 0
        events = h.events()
        assert_paired(events)
        assert [e['event_seq'] for e in events] == list(range(1, len(events)+1))
        assert [e['event'] for e in events].count('worker_stopped') == 1
        assert events[-1]['event'] == 'worker_stopped'
        confirmations = [e for e in events if e['event'] == 'room_identity_check'
                         and e['action'] in ('confirmed', 'recovered')]
        # 合成定位证据先进入开录复核，首次可靠确认在此场景以 recovered 报告。
        assert len(confirmations) == 1 + int(mode != 'none')
        if mode == 'exempt_timeout':
            assert any(e['event'] == 'room_identity_check' and e['action'] == 'probe_timeout_exempt' for e in events)
        elif mode == 'warning_loss':
            assert any(e['event'] == 'room_identity_check' and e['action'] == 'suspect' for e in events)
        for event in events:
            store.record_event(job, event, event['timestamp'])
            if event['event'] == 'room_identity_check' and event.get('accepted'):
                page = Queries(store).job(job)
                assert page['room_identity_checked_at'] == event['room_identity_checked_at']
                assert page['room_identity_confirmed_at'] == event['room_identity_confirmed_at']
        store.finish_worker(job, time.time(), 0)
        before = Queries(store).job(job)
        expected_status = 'finished_with_warnings' if mode == 'warning_loss' else 'finished'
        assert before['status'] == expected_status
        for event in events:
            store.record_event(job, event, time.time(), replay=True)
        assert Queries(store).job(job) == before
    finally:
        diag.finish_task()
        store.close()


@pytest.mark.parametrize('code', [errno.ENOSPC, errno.EACCES])
def test_failed_output_visible_without_changing_business_exit(monkeypatch, tmp_path, valid_media, code):
    def unavailable(line):
        raise OSError(code, os.strerror(code))
    h = build_worker(monkeypatch, tmp_path, valid_media)
    diag = diagnostics.TaskDiagnostics('j', 1, sink=unavailable)
    monkeypatch.setattr(diagnostics, 'current', diag)
    error(diag, '测试磁盘故障')
    assert h.controller.run() == 0
    events = h.events()
    assert_paired(events)
    assert events[-1]['diagnostics']['dropped']['error'] == 1
    assert any(e.get('diagnostics', {}).get('problem') for e in events if e['event'] == 'heartbeat')


def test_blocked_output_preserves_query_deadline_stop_and_media(monkeypatch, tmp_path, valid_media):
    entered, release = threading.Event(), threading.Event()
    def blocked(line):
        entered.set()
        release.wait(20)
    h = build_worker(monkeypatch, tmp_path, valid_media, total=70, segment=12)
    diag = diagnostics.TaskDiagnostics('j', 1, sink=blocked)
    monkeypatch.setattr(diagnostics, 'current', diag)
    error(diag, '开始模拟慢盘')
    try:
        assert entered.wait(1)
        client = AdbDeviceClient('lb1', h.adb_exe)
        diag.configure(True, 1)
        started = time.monotonic()
        for _ in range(diag.CAPACITY):
            client.run_adb('shell', 'dumpsys', 'input', timeout=5)
        assert time.monotonic() - started < 5
        error(diag, '诊断仍可入队')
        assert diag.state()['dropped']['detail'] > 0
        stopped_at = []
        def stop(now):
            if h.pipelines and h.pipelines[0].span() >= 22 and not stopped_at:
                stopped_at.append(time.monotonic())
                h.controller.request_stop()
        h.clock.on_sleep = stop
        assert h.controller.run() == 0
        assert time.monotonic() - stopped_at[0] < diag.CLOSE_TIMEOUT + 5
        events = h.events()
        assert any(e.get('room_identity_checked_at') for e in events if e['event'] == 'heartbeat')
        assert events[-1]['event'] == 'worker_stopped' and events[-1]['diagnostics']['problem']
        assert [e['event_seq'] for e in events] == list(range(1, len(events)+1))
        for clip in assert_paired(events):
            subprocess.run([str(DependencyManager().get_media_tools().ffmpeg), '-nostdin', '-v', 'error',
                            '-xerror', '-i', clip['file_path'], '-f', 'null', '-'], check=True, timeout=20)
    finally:
        release.set()
        diag.finish_task()
        diag.thread.join(2)


def test_control_reader_accepts_next_line_and_only_eof_stops(monkeypatch, tmp_path):
    import src.worker.controller as cm
    cfg = WorkerConfig(vmindex=1, target='123', target_kind='room_id', expected_anchor_uid='12',
                       job_id='j', session_key='s', output_dir=tmp_path)
    stream = io.StringIO()
    c = WorkerController(cfg, WorkerEventEmitter(stream))
    diag = diagnostics.TaskDiagnostics('j', 1, sink=lambda _: None)
    monkeypatch.setattr(diagnostics, 'current', diag)
    r, w = os.pipe()
    with os.fdopen(r, encoding='utf8') as reader, os.fdopen(w, 'w', encoding='utf8') as writer:
        monkeypatch.setattr(cm.sys, 'stdin', reader)
        replies = c._open_admission_channel()
        msg = dict(control='diagnostics', job_id='j', run_id=c.run_id, request_id='a', enabled=True, revision=1)
        for obj in ('{bad', 'null', '{"control":"unknown"}', json.dumps(dict(msg, job_id='another')),
                    json.dumps(msg), json.dumps(msg), json.dumps(dict(msg, enabled=False, revision=2)),
                    json.dumps(msg), '["j","s","token"]'):
            writer.write(obj+'\n')
        writer.flush()
        assert replies.get(timeout=2) == ['j', 's', 'token'] and replies.empty()
        assert not c.stop_requested and not diag.state()['enabled']
        received = [json.loads(s) for s in stream.getvalue().splitlines()]
        assert [m['enabled'] for m in received] == [True, True, False, False]
        c.emitter.emit(WorkerStoppedEvent())
        c._control_line(json.dumps(msg), Queue())
        assert json.loads(stream.getvalue().splitlines()[-1])['event_seq'] == 1
        writer.close()
        assert c.stop_event.wait(2) and c._stop_reason == 'admission_channel_closed'
    diag.finish_task()


def test_two_workers_do_not_accept_each_others_replies_or_stale_replies(tmp_path):
    from types import SimpleNamespace
    from src.orchestrator.models import WorkerLaunchSpec
    from src.orchestrator.worker_process import WorkerProcessHandle
    handles = []
    for job in ('one', 'two'):
        handle = WorkerProcessHandle(WorkerLaunchSpec(1, '123', tmp_path, job_id=job, session_key='s'))
        incoming, outgoing = Queue(), Queue()
        handle.proc = SimpleNamespace(stdin=SimpleNamespace(write=outgoing.put, flush=lambda: None),
                                      stdout=iter(incoming.get, None), poll=lambda: None)
        reader = threading.Thread(target=handle._drain_stdout, daemon=True)
        reader.start()
        incoming.put(json.dumps(dict(event='worker_started', run_id='run-'+job)))
        assert handle._control_ready.wait(1)
        handles.append((handle, incoming, outgoing, reader))
    a, inbound, outbound, _ = handles[0]
    b, other_in, other_out, _ = handles[1]
    def answer(msg, enabled, revision):
        return json.dumps(dict(msg, enabled=enabled, revision=revision, problem='', dropped={}))
    from concurrent.futures import ThreadPoolExecutor
    try:
        with ThreadPoolExecutor(2) as pool:
            lost = pool.submit(a.diagnostic_control, run_id='run-one', enabled=True, revision=1)
            old = json.loads(outbound.get(timeout=1))
            assert lost.result(timeout=3) is None
            check = pool.submit(a.diagnostic_control)
            other = pool.submit(b.diagnostic_control)
            msg = json.loads(outbound.get(timeout=1))
            msg_b = json.loads(other_out.get(timeout=1))
            inbound.put(answer(old, False, 0))
            inbound.put(answer(dict(msg, run_id='run-two'), False, 0))
            other_in.put(answer(msg, True, 1))
            other_in.put(answer(msg_b, False, 0))
            inbound.put(answer(msg, True, 1))
            assert check.result(timeout=2)['enabled'] and not other.result(timeout=2)['enabled']
            assert a.diagnostic_control(run_id='run-two', enabled=False, revision=2) is None
            assert outbound.empty() and other_out.empty()
    finally:
        for handle, stream, _, thread in handles:
            stream.put(None)
            thread.join(2)
            assert not thread.is_alive() and not handle.event_errors


def test_errors_overtake_details_and_window_counts_survive_overflow():
    entered, release = threading.Event(), threading.Event()
    lines = []
    def pause_first(line):
        if not lines:
            entered.set()
            release.wait(5)
        lines.append(line)
    diag = diagnostics.TaskDiagnostics('j', 1, sink=pause_first)
    diag.configure(True, 1)
    pending = diag.begin('lb1', '活动', 'live')
    try:
        assert entered.wait(1)
        for i in range(300):
            key = diag.begin('lb1', '焦点', 'displays')
            diag.finish(key, 'timeout' if i in (100, 101, 102) else 'ok', i)
        error(diag, '明确的设备断连')
        assert diag.state()['dropped']['history'] == 300 - diag.HISTORY
        assert diag.state()['dropped']['detail'] > 0
        diag.finish(pending, 'timeout', 700)
    finally:
        release.set()
        diag.finish_task()
    assert '[ERROR]' in lines[1] and '明确的设备断连' in lines[1]
    report, = [line for line in lines if '分钟汇总 焦点' in line]
    counts = json.loads(report.split('分钟汇总 焦点 ')[1].split(' job=')[0])
    assert (counts['ok'], counts['timeout'], counts['max_ms']) == (297, 3, 299)
    assert counts['first_issue_at'] <= counts['last_issue_at'] <= counts['recovered_at']


def test_forced_process_exit_keeps_flushed_error_and_journal(tmp_path):
    log, journal = tmp_path / 'worker.log', tmp_path / 'events.ndjson'
    script = """
import logging, sys, time
from src.worker.diagnostics import TaskDiagnostics
from src.worker.events import WorkerEventEmitter, SegmentFinishedEvent
d = TaskDiagnostics('isolated', 1, sys.argv[1])
with open(sys.argv[2], 'w', encoding='utf8') as stream:
    WorkerEventEmitter(stream).emit(SegmentFinishedEvent(segment_index=1))
logging.getLogger().addHandler(d)
logging.warning('本分钟未汇总')
logging.error('确认采集异常')
time.sleep(30)
"""
    proc = subprocess.Popen([sys.executable, '-B', '-X', 'utf8', '-c', script, str(log), str(journal)],
                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        until = time.monotonic() + 5
        while time.monotonic() < until:
            if log.exists() and '确认采集异常' in log.read_text(encoding='utf8'):
                break
            time.sleep(.02)
    finally:
        proc.kill()
        proc.wait(timeout=5)
    output = log.read_text(encoding='utf8')
    assert '确认采集异常' in output and '本分钟未汇总' not in output
    assert json.loads(journal.read_text(encoding='utf8'))['event'] == 'segment_finished'


def test_real_process_exits_when_parent_stops_draining_diagnostic_pipe():
    script = """
import json
from src.worker.diagnostics import TaskDiagnostics
d = TaskDiagnostics('pipe', 1)
d.configure(True, 1)
for i in range(1800):
    token = d.begin('lb1', '焦点', 'x' * 150)
    d.finish(token, 'ok', 2)
d.finish_task()
print(json.dumps(d.state()))
"""
    # 故意不消费 stderr，复现操作系统管道写满后的真实退出。
    with subprocess.Popen([sys.executable, '-B', '-X', 'utf8', '-c', script], stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
        try:
            assert proc.wait(timeout=6) == 0
        finally:
            if proc.poll() is None:
                proc.kill()
        state = json.loads(proc.stdout.read())
        assert state['dropped']['detail'] > 0 and '超时' in state['problem']
