"""独立进程真的抢锁。调度器仍使用正式的 SQLite、确认、事件和归档路径。"""
from contextlib import contextmanager, ExitStack
import json
from pathlib import Path
import shutil
import subprocess
import sys
import time

import pytest

from src.mvp.room_resolver import RoomStatus
from src.orchestrator import instance_priority, recording_archive
from src.orchestrator.scheduler import Scheduler
from src.worker.naming_lock import WorkerInstanceLock, LockAcquisitionError
from console_helpers import DeferredQueries, ImmediateQueries
from test_scheduler_integration import system, new_scheduler, observe, pump, Child, wait_for_first_snapshot
from src.orchestrator.room_query_process import QueryResult


@contextmanager
def independent_lock(vm=1):
    proc = subprocess.Popen([sys.executable,"-u","-c",
        "from src.worker.naming_lock import WorkerInstanceLock; import sys; "
        "lock=WorkerInstanceLock(vmindex=int(sys.argv[1])); lock.acquire(); print('ready'); "
        "sys.stdin.readline(); lock.release()", str(vm)], stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    try:
        assert proc.stdout.readline().strip() == b"ready"
        yield proc
    finally:
        proc.communicate(b"release\n",timeout=8)
        assert proc.poll() is not None


def one_device(e, monkeypatch):
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR",str(e.tmp/"locks"))
    e.vms.pop(2)
    with e.store.transaction() as db:
        db.execute("UPDATE instances SET enabled=0 WHERE vmindex=2")
    e.store.add_target("A", now=e.clock())
    observe(e, {"A": RoomStatus.LIVE})


def test_three_races_then_one_real_archive(system, monkeypatch, valid_media):
    e = system
    one_device(e, monkeypatch)
    e.store.add_target("B", now=e.clock())
    observe(e,{"B":RoomStatus.LIVE})
    locks = ExitStack()
    history = []
    def emit(child,kind,**fields):
        child.seq += 1
        event = dict(event=kind,job_id=child.spec.job_id,run_id=child.run_id,event_id=f"{child.run_id}:{child.seq}",
                     event_seq=child.seq,timestamp=e.clock(),**fields)
        with child.spec.event_log_path.open("a",encoding="utf8") as f:
            f.write(json.dumps(event)+"\n")
        child.on_event(event)
        history.append(event)
    def start(child):
        spec = child.spec
        spec.event_log_path.parent.mkdir(exist_ok=True)
        spec.event_log_path.touch(exist_ok=False)
        child.run_id = f"run_{len(e.children)}_{spec.job_id}"
        child.emit("worker_started",pid=child.proc.pid)
        child.lock = WorkerInstanceLock(vmindex=1)
        if len(e.children)<=3:
            locks.enter_context(independent_lock())
            with pytest.raises(LockAcquisitionError):
                child.lock.acquire()
            child.emit("instance_lock",vmindex=1,result="busy",reason="instance_busy")
            child.emit("worker_failed",exit_code=21,reason="instance_busy")
            child.emit("worker_stopped",exit_code=21,reason="instance_busy")
            child.code,child.events_complete = 21,True
            return
        child.lock.acquire()
        child.alive = True
        child.emit("instance_lock",vmindex=1,result="acquired")
        directory = spec.output_dir/child.run_id/("capture_"+"1"*32)
        directory.mkdir(parents=True)
        marker = dict(job_id=spec.job_id,run_id=child.run_id,room_id=spec.target,anchor_uid=spec.expected_anchor_uid,
                      directory=str(directory),pattern="part_%06d.mp4",start_index=1,generation=1,registered_at=e.clock()-1)
        (directory/"capture.json").write_text(json.dumps(marker),encoding="utf8")
        (directory/"capture.verified").write_text(str(e.clock()),encoding="ascii")
        child.file = directory/"part_000001.mp4"
        shutil.copyfile(valid_media,child.file)
        child.fields = dict(segment_index=1,generation_id=1,file_path=str(child.file),
                            room_identity_status="verified",playback_started_at=e.clock())
        child.emit("segment_started",**child.fields)
    monkeypatch.setattr(Child,"start",start)
    monkeypatch.setattr(Child,"emit",emit)
    try:
        first = None
        for attempt in range(1,4):
            pump(e, lambda: len(e.children)==attempt and e.store.row(
                "SELECT 1 FROM launch_attempts WHERE attempt=? AND outcome='busy' AND ended IS NOT NULL",(attempt,)))
            rows = e.store.rows("SELECT id,created_at,status FROM jobs ORDER BY created_at,rowid")
            assert len(rows)==2 and [r["status"] for r in rows] == ["pending","pending"]
            if not first:
                first = rows
            assert rows==first
            for _ in range(4):
                e.scheduler.tick()
            assert not e.store.rows("SELECT * FROM recording_admissions")
            assert len(e.children) == attempt and not e.store.rows("SELECT * FROM events")
            assert not e.store.rows("SELECT id FROM targets WHERE attempts>0 OR retry_at>?",(e.clock(),))
            e.clock.advance(1)
            locks.close()
        pump(e,lambda: e.store.row("SELECT * FROM jobs WHERE status='running'"))
        last = e.children[-1]
        job = first[0]["id"]
        assert len(e.children)==4 and last.spec.job_id==job
        e.children[0].on_event(history[3])
        e.scheduler.tick()
        assert e.store.row("SELECT * FROM instances WHERE vmindex=1")["job_id"]==job
        assert e.store.row("SELECT COUNT(*) n FROM recording_admissions")["n"]==1
        assert e.store.row("SELECT worker_run_id FROM jobs WHERE id=?",(job,))["worker_run_id"]==last.run_id
        e.store.request_stop(first[1]["id"],"manual_stop")
        e.store.request_stop(job,"manual_stop")
        last.emit("segment_handed_off",**last.fields,closed=True,is_final=True,
                  start_identity={"room_identity_status":"verified"}, source_identity=recording_archive.identity(last.file))
        last.lock.release()
        last.emit("worker_stopped",exit_code=0,reason="manual_stop")
        last.events_complete,last.alive = True,False
        pump(e,lambda:e.store.row("SELECT 1 FROM jobs WHERE id=? AND status='finished'",(job,)))
        deadline=time.monotonic()+12
        while time.monotonic()<deadline:
            e.scheduler.tick()
            if e.store.row("SELECT 1 FROM segments WHERE archive_state='archived'"):
                break
            time.sleep(.04)
        assert Path(e.store.row("SELECT file_path FROM segments")["file_path"]).is_file()
        attempts=e.store.rows("SELECT * FROM launch_attempts ORDER BY attempt")
        assert [r["outcome"] for r in attempts]==["busy"]*3+["acquired"]
        assert len({r["journal"] for r in attempts}) == 4
        assert all(Path(r["journal"]).stat().st_size>0 for r in attempts)
        from src.orchestrator.queries import Queries
        for a in attempts:
            Path(a["journal"]).with_suffix(".log").write_text(f"启动尝试 {a['attempt']}", encoding="utf8")
        assert Queries(e.store).log(job)["text"] == "启动尝试 4"
        timing=e.store.row("SELECT * FROM instance_waits WHERE job_id=?",(job,))
        assert timing["first_media"]-timing["requested"] == 3
    finally:
        locks.close()
        for c in e.children:
            if hasattr(c,"lock"):
                c.lock.release()


@pytest.mark.parametrize("cancel",[True,False])
def test_wait_restart_cancel_and_holder_exit(system, monkeypatch,cancel):
    e=system
    one_device(e,monkeypatch)
    with independent_lock() as owner:
        pump(e,lambda:e.store.row("SELECT * FROM instance_demand"))
        job=e.store.row("SELECT * FROM jobs")
        assert job["status"]=="pending" and not e.children
        e.scheduler.close()
        e.scheduler=new_scheduler(e)
        for _ in range(3):
            e.scheduler.tick()
        assert not e.children and e.store.row("SELECT status FROM jobs")["status"] == "pending"
        if cancel:
            e.store.request_stop(job["id"],"manual_stop")
        owner.kill()
        owner.wait(5)
    if not cancel:
        pump(e,lambda:len(e.children)==1)
        assert e.children[0].spec.job_id==job["id"]
    else:
        for _ in range(4):
            e.scheduler.tick()
        assert not e.children
    assert not e.store.rows("SELECT * FROM instance_demand")


@pytest.mark.parametrize("phase",["pending","running","disconnected"])
def test_yield_before_and_after_start_is_durable(system,monkeypatch,phase):
    from types import SimpleNamespace
    from src.companion.manager import CompanionManager
    e=system
    one_device(e,monkeypatch)
    e.scheduler.close()
    queries = DeferredQueries() if phase=="pending" else ImmediateQueries(e.network)
    def isolated():
        scheduler=Scheduler(e.store,e.tmp/"recordings",[1],pool=e.pool,query_executor=queries,
            handle_factory=e.factory,clock=e.clock,auto_scan=False,process_probe=lambda job:"absent",
            daily_console="http://127.0.0.1:18001")
        if not scheduler.test_ended:
            wait_for_first_snapshot(scheduler)
        return scheduler
    e.scheduler=isolated()
    observer=e.scheduler.observer
    monkeypatch.setattr(observer,"inspect",lambda:"")
    pump(e,lambda:bool(queries.calls) if phase=="pending" else bool(e.children))
    manager=CompanionManager(SimpleNamespace(store=e.store,config=SimpleNamespace(
        data_dir=e.store.path.parent, output_dir=e.tmp/"recordings")))
    with e.store.transaction() as db:
        db.execute("INSERT OR REPLACE INTO companion_settings(target_id,enabled,updated_at) SELECT id,1,? FROM targets",
                   (e.clock(),))
    assert manager._discover_active_targets()
    if phase=="disconnected":
        def failed():
            raise OSError("日常失联")
        monkeypatch.setattr(observer,"inspect",failed)
        for i in range(2):
            assert not e.scheduler._daily_ready(force=True) and not e.scheduler.test_ended
    else:
        monkeypatch.setattr(observer,"inspect",lambda:"日常正在等待实例")
    assert not e.scheduler._daily_ready(force=True)
    if phase=="pending":
        queries.calls[-1][-1].set_result(QueryResult(e.network.rooms["A"]))
    pump(e,lambda:not e.store.rows("SELECT id FROM jobs WHERE status IN ('starting','pending','running','stopping')"))
    assert e.scheduler.test_ended and e.store.row("SELECT * FROM isolated_test")["ended"]
    target=e.store.row("SELECT * FROM targets")
    assert target["auto_record"] and target["suppressed_session"] == target["session_key"]
    assert not target["record_session_key"]
    if phase != "pending":
        session=e.store.row("SELECT * FROM recording_sessions")
        assert session["close_reason"]=="test_yielded"
        assert session["status"]!="recording"
        assert not target["retry_at"]
    e.scheduler.close()
    e.scheduler=isolated()
    assert e.scheduler.test_ended
    for _ in range(5):
        e.scheduler.tick()
    assert len(e.children)==(0 if phase=="pending" else 1)
    assert not e.store.rows("SELECT * FROM jobs WHERE status='pending'")
    assert not e.store.rows("SELECT * FROM recording_sessions WHERE status='recording'")
    assert not e.store.rows("SELECT * FROM deliveries")
    assert e.scheduler._refresh_future is None
    assert not manager._discover_active_targets()
