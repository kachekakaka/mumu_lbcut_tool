"""第 3 批（T85/T86/T91/T89/T96）核心回归测试：v11 库结构、写锁减负、批提交、排队节流、多通道按场任务与空闲降频。"""
from __future__ import annotations

import asyncio
from contextlib import closing
import json
import logging
from pathlib import Path
import sqlite3
import threading
import time
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from src.companion.manager import CompanionManager
from src.mvp.room_resolver import ResolvedRoom, RoomResolver, RoomStatus
from src.orchestrator import instance_priority, media_queue, recording_archive, segment_checks, segment_uploads, session_ledger
from src.orchestrator.api import install_api
from src.orchestrator.queries import Queries
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.server import Runtime, ServerConfig
from src.orchestrator.storage import SCHEMA_VERSION, Store
from src.origin_stream import ledger as origin_ledger, space as origin_space, volumes as origin_volumes
from src.origin_stream.manager import OriginStreamManager
from src.worker.naming_lock import WorkerInstanceLock


def _make_runtime_app(tmp_path: Path):
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    store.recording_root = out_dir
    cfg = ServerConfig(data_dir=data_dir, output_dir=out_dir)

    class _StubRuntime:
        def __init__(self):
            self.store = store
            self.config = cfg
            self.scheduler = SimpleNamespace(discovered_instance_count=2, boot_id="boot-1")
            self.state = "running"
            self.last_tick_at = time.time()
            self.thread = SimpleNamespace(is_alive=lambda: True)

        def system(self):
            return Runtime.system(self)

        def submit(self, kind, subject, payload, key):
            return store.enqueue_command(kind, subject, payload=payload, request_id=key)

        def frontend_available(self):
            return True

    rt = _StubRuntime()
    app = FastAPI()
    app.state.runtime = rt
    install_api(app, rt)
    return store, out_dir, TestClient(app)


def test_v11_schema_rejects_v10_and_index_plans(tmp_path):
    assert SCHEMA_VERSION == 13
    old = tmp_path / "v12.sqlite3"
    with sqlite3.connect(old) as raw:
        raw.executescript("CREATE TABLE legacy(id INT); PRAGMA user_version=12;")
    with pytest.raises(ValueError, match="拒绝覆盖或自动迁移"):
        Store(old)

    with closing(Store(tmp_path / "v13.sqlite3")) as store:
        assert store.row("PRAGMA user_version")["user_version"] == 13
        now = 1_797_600_000.0
        checks = {
            "events_job_recent_filtered": (
                "SELECT * FROM events WHERE job_id=? AND kind<>'heartbeat' AND kind NOT LIKE 'segment_%' ORDER BY received_at DESC,seq DESC LIMIT 50",
                ("j1",),
                lambda d: "events_job_recent" in d and "TEMP B-TREE" not in d,
            ),
            "events_clip_handed_off": (
                "SELECT payload FROM events WHERE job_id=? AND kind='segment_handed_off' AND json_extract(payload,'$.segment_index')=?",
                ("j1", 1),
                lambda d: "events_clip" in d,
            ),
            "jobs_created_desc": (
                "SELECT id FROM jobs ORDER BY created_at DESC,id DESC LIMIT 50",
                (),
                lambda d: "jobs_created_id" in d and "TEMP B-TREE" not in d,
            ),
            "checks_due_partial": (
                "SELECT job_id,segment_index FROM segment_checks WHERE phase IN ('ready','retry') AND due IS NOT NULL AND due<=?",
                (now,),
                lambda d: "checks_due" in d,
            ),
            "recording_sessions_arrangement": (
                "SELECT target_id FROM recording_sessions WHERE arrangement_id=?",
                ("arr-1",),
                lambda d: "recording_sessions_arrangement" in d,
            ),
            "recording_sessions_root_dir": (
                "SELECT recording_directory FROM recording_sessions WHERE recording_root=? AND recording_directory IS NOT NULL",
                ("D:/rec",),
                lambda d: "recording_sessions_root_dir" in d,
            ),
            "deliveries_auto_session": (
                "SELECT id FROM deliveries WHERE auto_target=? AND auto_session=?",
                ("t1", "room:1"),
                lambda d: "deliveries_auto_session" in d,
            ),
            "posting_decisions_room": (
                "SELECT session_index,reason FROM posting_decisions WHERE anchor_uid=? AND room_id=? ORDER BY session_index",
                ("u1", "r1"),
                lambda d: "posting_decisions_room" in d and "TEMP B-TREE" not in d,
            ),
            "origin_sessions_started": (
                "SELECT target_id,session_key FROM origin_stream_sessions ORDER BY started_at DESC,target_id,session_key LIMIT 50",
                (),
                lambda d: "origin_sessions_started" in d,
            ),
            "companion_sessions_state_updated": (
                "SELECT target_id,session_key FROM companion_sessions WHERE state='collecting' ORDER BY updated_at DESC",
                (),
                lambda d: "companion_sessions_state_updated" in d,
            ),
        }
        with store.read_snapshot() as db:
            for name, (sql, params, pred) in checks.items():
                plan = " | ".join(r["detail"] for r in db.execute("EXPLAIN QUERY PLAN " + sql, params))
                assert pred(plan), f"{name} 未命中预期索引: {plan}"


def test_finish_worker_cleans_heartbeats_only_when_complete_and_not_failed(tmp_path):
    with closing(Store(tmp_path / "hb.sqlite3")) as store:
        now = 1_797_600_000.0
        tid = store.add_target("https://live.douyin.com/10001", now=now)
        with store.transaction() as db:
            db.execute(
                "UPDATE targets SET room_id='100',anchor_uid='200',session_key='room:100',trusted_status='live',observed_status='live',observed_at=? WHERE id=?",
                (now, tid),
            )

        def seed_job(jid: str, run_id: str, exit_code: int, include_stop: bool):
            with store.transaction() as db:
                db.execute(
                    "INSERT INTO jobs(id,target_id,session_key,room_id,status,worker_run_id,created_at,started_at) VALUES(?,?,?,?,'running',?,?,?)",
                    (jid, tid, "room:100", "100", run_id, now, now),
                )
            store.record_event(jid, dict(event="worker_started", event_id="e1", event_seq=1, job_id=jid, run_id=run_id, timestamp=now), now)
            store.record_event(jid, dict(event="heartbeat", event_id="e2", event_seq=2, job_id=jid, run_id=run_id, timestamp=now + 3, fps=30, elapsed_sec=3), now + 3)
            store.record_event(jid, dict(event="heartbeat", event_id="e3", event_seq=3, job_id=jid, run_id=run_id, timestamp=now + 6, fps=30, elapsed_sec=6), now + 6)
            store.record_event(jid, dict(event="segment_started", event_id="e4", event_seq=4, job_id=jid, run_id=run_id, segment_index=1, file_path="p1.mp4", timestamp=now + 1), now + 1)
            store.record_event(jid, dict(event="segment_finished", event_id="e5", event_seq=5, job_id=jid, run_id=run_id, segment_index=1, file_path="p1.mp4", duration_sec=10, file_size_mb=5, is_final=True, timestamp=now + 10), now + 10)
            if include_stop:
                store.record_event(jid, dict(event="worker_stopped", event_id="e6", event_seq=6, job_id=jid, run_id=run_id, exit_code=exit_code, reason="completed" if exit_code == 0 else "capture_failed", timestamp=now + 11), now + 11)

        # 1) 正常收齐终结任务：历史 heartbeat 清理，业务事件保留
        seed_job("j_ok", "r_ok", 0, True)
        assert len(store.rows("SELECT seq FROM events WHERE job_id='j_ok' AND kind='heartbeat'")) == 2
        store.finish_worker("j_ok", now + 12, process_code=0)
        assert store.row("SELECT status,collection_complete FROM jobs WHERE id='j_ok'") == dict(status="finished", collection_complete=1)
        assert len(store.rows("SELECT seq FROM events WHERE job_id='j_ok' AND kind='heartbeat'")) == 0
        assert len(store.rows("SELECT seq FROM events WHERE job_id='j_ok' AND kind<>'heartbeat'")) == 4

        # 2) 失败任务（即使事件序号连续）：保留 heartbeat 排障
        seed_job("j_fail", "r_fail", 30, True)
        store.finish_worker("j_fail", now + 12, process_code=30)
        assert store.row("SELECT status,collection_complete FROM jobs WHERE id='j_fail'") == dict(status="failed", collection_complete=1)
        assert len(store.rows("SELECT seq FROM events WHERE job_id='j_fail' AND kind='heartbeat'")) == 2

        # 3) 事件未收齐任务（缺 worker_stopped）：保留 heartbeat 排障
        seed_job("j_inc", "r_inc", 0, False)
        store.finish_worker("j_inc", now + 12, process_code=0)
        assert store.row("SELECT status,collection_complete FROM jobs WHERE id='j_inc'") == dict(status="failed", collection_complete=0)
        assert len(store.rows("SELECT seq FROM events WHERE job_id='j_inc' AND kind='heartbeat'")) == 2


def test_non_tx_reads_use_read_snapshot_without_blocking_writer(tmp_path):
    with closing(Store(tmp_path / "ro.sqlite3")) as store:
        tid = store.add_target("https://live.douyin.com/10002", now=100.0)
        entered = threading.Event()
        release = threading.Event()
        read_result: dict = {}

        def hold_writer():
            with store.transaction() as db:
                db.execute("UPDATE targets SET nickname='未提交昵称' WHERE id=?", (tid,))
                entered.set()
                release.wait(timeout=3.0)

        t = threading.Thread(target=hold_writer)
        t.start()
        assert entered.wait(timeout=2.0)
        try:
            start = time.monotonic()
            row = store.row("SELECT id, nickname FROM targets WHERE id=?", (tid,))
            elapsed = time.monotonic() - start
            read_result["row"] = row
            read_result["elapsed"] = elapsed
        finally:
            release.set()
            t.join(timeout=3.0)

        assert read_result["elapsed"] < 0.5
        assert read_result["row"]["id"] == tid
        # 写事务尚未提交，只读快照读到提交前旧值
        assert read_result["row"]["nickname"] is None
        # 写事务提交后立即可见
        assert store.row("SELECT nickname FROM targets WHERE id=?", (tid,))["nickname"] == "未提交昵称"


def test_media_queue_sets_due_null_after_terminal_cleanup(tmp_path):
    with closing(Store(tmp_path / "mq.sqlite3")) as store:
        rec = tmp_path / "rec"
        sdir = rec / "主播" / "场次"
        sdir.mkdir(parents=True)
        run_id = "run_1_" + "a" * 32
        cap_id = "capture_" + "b" * 32
        raw = rec / "_录制中" / "j1" / run_id / cap_id / "part_000001.mp4"
        raw.parent.mkdir(parents=True)
        arch = sdir / "001.mp4"
        arch.write_bytes(b"mp4-content")
        arch_id = recording_archive.identity(arch)
        raw.write_bytes(b"raw-content")
        raw_id = recording_archive.identity(raw)
        marker = dict(job_id="j1", run_id=run_id, room_id="700", anchor_uid="800", directory=str(raw.parent), pattern="part_%06d.mp4", start_index=1, generation=1, registered_at=100.0)
        (raw.parent / "capture.json").write_text(json.dumps(marker), encoding="utf-8")

        tid = store.add_target("https://live.douyin.com/700", now=100.0)
        with store.transaction() as db:
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,worker_run_id,recording_root,created_at) VALUES('j1',?,'room:700','700','finished',?,?,100)", (tid, run_id, str(rec)))
            db.execute("INSERT INTO recording_admissions VALUES('j1','700','800','主播','700',100)")
            db.execute("INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,recording_root,recording_directory) VALUES(?,'room:700','j1',100,'700','800','主播','700',?,?)", (tid, str(rec), str(sdir)))
            db.execute("INSERT INTO segments(job_id,segment_index,session_index,started,status,file_path,raw_path,terminal_path,archive_state,archive_path,archive_identity,created_at,updated_at) VALUES('j1',1,1,1,'finished',?,?,?,'archived',?,?,100,100)", (str(arch), str(raw), str(raw), str(arch), json.dumps(arch_id)))
            db.execute(
                """INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,handoff,phase,verdict,due,created,attempt,version,publish_path)
                   VALUES('j1',1,?,1,'automatic',?,?,'{}','archived','finished',0,100,1,1,?)""",
                (run_id, str(raw), json.dumps(raw_id), str(arch)),
            )

        row = store.row(segment_checks.ROW, ("j1", 1))
        assert media_queue.cleanup(store, row, 200.0) is True
        after = store.row("SELECT due, cleanup_at FROM segment_checks WHERE job_id='j1' AND segment_index=1")
        assert after["cleanup_at"] == 200.0
        assert after["due"] is None


def test_origin_reserve_calls_disk_usage_outside_write_transaction(tmp_path, monkeypatch):
    with closing(Store(tmp_path / "ov.sqlite3")) as store:
        rec = tmp_path / "rec"
        sdir = rec / "主播" / "场次"
        sdir.mkdir(parents=True)
        store.recording_root = rec
        tid = store.add_target("https://live.douyin.com/901", now=100.0)
        with store.transaction() as db:
            db.execute("INSERT INTO recording_sessions(target_id,session_key,started_at,room_id,anchor_uid,nickname,web_rid,recording_root,recording_directory) VALUES(?,'room:901',100,'901','u901','主播','901',?,?)", (tid, str(rec), str(sdir)))
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,directory,started_at,updated_at) VALUES(?,'room:901',?,'%s','901','u901','901',1,5,5,'recording',?,100,100)" % str(rec).replace("'", "''"), (tid, "a" * 32, str(sdir)))
            db.execute("INSERT INTO origin_stream_segments(target_id,session_key,run_seq,part_seq,epoch,raw_path,file_identity,size_bytes,protocol,has_media,state,started_at) VALUES(?,'room:901',1,1,1,'p.flv','[1,2,1024,3]',1024,'flv',1,'ready',100)", (tid,))

        in_tx_when_called = []
        orig_disk_usage = origin_space.shutil.disk_usage

        def spy_disk_usage(path):
            in_tx_when_called.append(store.db.in_transaction)
            return SimpleNamespace(free=50 * 1024**3)

        monkeypatch.setattr(origin_space.shutil, "disk_usage", spy_disk_usage)
        src = store.rows("SELECT * FROM origin_stream_segments WHERE target_id=?", (tid,))
        origin_volumes.reserve(store, (tid, "room:901"), src)
        assert in_tx_when_called == [False]
        assert orig_disk_usage is not None


def test_segment_upload_draft_and_confirm_io_outside_write_transaction(tmp_path, monkeypatch):
    with closing(Store(tmp_path / "up.sqlite3")) as store:
        rec = tmp_path / "rec"
        sdir = rec / "主播" / "场次"
        sdir.mkdir(parents=True)
        mp4 = sdir / "001.mp4"
        mp4.write_bytes(b"0" * 128)
        mp4_id = recording_archive.identity(mp4)
        tid = store.add_target("https://live.douyin.com/902", now=100.0)
        with store.transaction() as db:
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,recording_root,created_at) VALUES('j902',?,'room:902','902','finished',?,100)", (tid, str(rec)))
            db.execute("INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,recording_root,recording_directory) VALUES(?,'room:902','j902',100,'902','u902','主播','902',?,?)", (tid, str(rec), str(sdir)))
            db.execute("INSERT INTO segments(job_id,segment_index,session_index,volume_index,started,status,file_path,archive_state,archive_path,archive_identity,started_at,ended_at,duration_sec,file_size_mb,created_at,updated_at) VALUES('j902',1,1,1,1,'finished',?,'published',?,?,100,200,100.0,1.0,100,200)", (str(mp4), str(mp4), json.dumps(mp4_id)))
            db.execute(
                """INSERT INTO simulator_volumes(
                    target_id,session_key,volume_index,recording_root,anchor_uid,room_id,batch_seq,kind,
                    file_name,file_path,file_identity,size_bytes,duration_sec,has_audio,
                    source_manifest,source_count,quality_flags_json,state,sources_cleaned,published_at,created_at,updated_at)
                   VALUES(?,'room:902',1,?,'u902','902',1,'normal','001.mp4',?,?,128,100.0,1,'[]',1,'[]','published',1,200,100,200)""",
                (tid, str(rec), str(mp4), json.dumps(mp4_id)),
            )

        rt = SimpleNamespace(store=store, state="running", config=SimpleNamespace(data_dir=tmp_path, output_dir=rec))
        uploads = segment_uploads.SegmentUploads(rt, core=None, output_dir=rec)
        tx_states = []
        orig_save = segment_uploads.save_manifest
        orig_clip = uploads.asset_clip

        def spy_save(*a, **kw):
            tx_states.append(("save_manifest", store.db.in_transaction))
            return orig_save(*a, **kw)

        def spy_clip(*a, **kw):
            tx_states.append(("clip", store.db.in_transaction))
            return orig_clip(*a, **kw)

        monkeypatch.setattr(segment_uploads, "save_manifest", spy_save)
        monkeypatch.setattr(uploads, "asset_clip", spy_clip)

        part = (tid, "room:902", 1)
        clip = orig_clip("simulator", part)
        ticket = uploads.begin_preview("simulator", part, "dep-1")
        frozen = {
            "recording_root": str(rec),
            "asset_root": str(sdir),
            "clips": [clip],
            "account": {"id": "acc1", "remote_user_id": "mid1"},
            "parameters": {"title": "测试", "description": "", "tags": ["回放"], "source": "转载", "copyright": 2, "publish_mode": "self_only", "category_id": 21},
        }
        work_id, path, rev, _ = uploads.draft("simulator", part, "dep-1", frozen, None, ticket)
        preview = {
            "asset_kind": "simulator",
            "part": part,
            "deployment": "dep-1",
            "work_id": work_id,
            "path": path,
            "version": rev,
            "frozen": frozen,
            "revise": None,
            "request": {"preview_id": "p1"},
        }
        orig_check_ver = uploads.check_version

        def spy_check_ver(*a, **kw):
            tx_states.append(("check_version", store.db.in_transaction))
            return orig_check_ver(*a, **kw)

        record_id, created = uploads.store.confirm(preview, spy_clip, spy_check_ver, lambda: uploads.require_current(ticket))
        assert created is True and record_id
        assert tx_states and all(in_tx is False for _, in_tx in tx_states)


def test_scheduler_pending_reason_skips_empty_tx_and_throttles_lock_probe(tmp_path, monkeypatch, caplog):
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    data_dir.mkdir()
    out_dir.mkdir()
    now = [1_797_600_000.0]

    class _FakePool:
        def refresh(self):
            return [
                SimpleNamespace(vmindex=0, name="vm0", status="idle", reason=None),
                SimpleNamespace(vmindex=1, name="vm1", status="idle", reason=None),
            ]

    class _FakeQueries:
        def available(self, source):
            return True

        def submit(self, source, raw):
            return None

        def close(self):
            pass

    store = Store(data_dir / "state.sqlite3")
    sched = Scheduler(store, out_dir, instance_indices=[1], pool=_FakePool(), query_executor=_FakeQueries(), clock=lambda: now[0], auto_scan=False)
    try:
        # 同步实例：vm0 未启用，vm1 已启用空闲
        store.sync_instances(_FakePool().refresh(), now[0], preset={1}, clear_booting=True)
        sched.discovered_instance_count = 2
        t_disabled = store.add_target("https://live.douyin.com/501", now=now[0])
        t_busy = store.add_target("https://live.douyin.com/502", now=now[0])
        with store.transaction() as db:
            db.execute("UPDATE targets SET bound_vmindex=0,trusted_status='live',observed_status='live',observed_at=?,confirmed_at=?,room_id='501',anchor_uid='501001',session_key='room:501',record_session_key='room:501' WHERE id=?", (now[0], now[0], t_disabled))
            db.execute("UPDATE targets SET trusted_status='live',observed_status='live',observed_at=?,confirmed_at=?,room_id='502',anchor_uid='502002',session_key='room:502',record_session_key='room:502' WHERE id=?", (now[0], now[0], t_busy))
        assert store.create_pending(t_disabled, now[0]) is not None
        assert store.create_pending(t_busy, now[0]) is not None

        # 外部进程模拟占住 vm1 锁
        orig_busy = instance_priority.busy
        busy_calls = []
        monkeypatch.setattr(instance_priority, "busy", lambda vm: (busy_calls.append(vm), True)[1])

        tx_count = [0]
        orig_tx = store.transaction

        def counted_tx():
            tx_count[0] += 1
            return orig_tx()

        monkeypatch.setattr(store, "transaction", counted_tx)

        # 第 1 轮：设置 bound_instance_disabled + 探测 vm1 锁 + 写 demand
        sched._dispatch()
        first_tx = tx_count[0]
        assert first_tx >= 2
        assert busy_calls == [1]

        # 紧接着 1.5s 冷却期内再跑 10 轮：零写事务、零重复探测锁
        tx_count[0] = 0
        for _ in range(10):
            sched._dispatch()
        assert tx_count[0] == 0
        assert busy_calls == [1]

        # 恢复真实 instance_priority.busy，验证 WorkerInstanceLock 探活不刷 INFO 锁日志
        monkeypatch.setattr(instance_priority, "busy", orig_busy)
        monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "locks"))
        with caplog.at_level(logging.INFO, logger="src.worker.naming_lock"):
            assert instance_priority.busy(99) is False
        assert not any("获取实例 OS 锁" in rec.message for rec in caplog.records)
        with caplog.at_level(logging.INFO, logger="src.worker.naming_lock"):
            lock = WorkerInstanceLock(vmindex=99)
            lock.acquire()
            lock.release()
        assert any("获取实例 OS 锁" in rec.message for rec in caplog.records)
    finally:
        sched.close()
        store.close()


def test_scheduler_event_drain_and_replay_commit_in_batches(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    data_dir.mkdir()
    out_dir.mkdir()
    now = 1_797_600_000.0
    store = Store(data_dir / "state.sqlite3")
    sched = Scheduler(store, out_dir, instance_indices=[], pool=SimpleNamespace(refresh=lambda: []), query_executor=SimpleNamespace(available=lambda s: False, submit=lambda s, r: None, close=lambda: None), clock=lambda: now, auto_scan=False)
    try:
        tid = store.add_target("https://live.douyin.com/601", now=now)
        with store.transaction() as db:
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,worker_run_id,created_at) VALUES('j_batch',?,'room:601','601','running','r1',?)", (tid, now))

        tx_count = [0]
        orig_tx = store.transaction

        def counted_tx():
            tx_count[0] += 1
            return orig_tx()

        monkeypatch.setattr(store, "transaction", counted_tx)

        # 1) 在线批提交：30 条事件应单次事务提交
        for seq in range(1, 31):
            sched._events.put_nowait(("j_batch", dict(event="heartbeat", event_id=f"hb-{seq}", event_seq=seq, job_id="j_batch", run_id="r1", timestamp=now + seq, elapsed_sec=seq, fps=30)))
        sched._drain_events()
        assert tx_count[0] == 1
        assert store.row("SELECT COUNT(*) n FROM events WHERE job_id='j_batch'")["n"] == 30

        # 2) 崩溃回放批提交：40 条有效日志行 + 1 条坏行，单事务提交并推进偏移
        journal = tmp_path / "replay.ndjson"
        lines = []
        for seq in range(31, 71):
            lines.append(json.dumps(dict(event="heartbeat", event_id=f"hb-{seq}", event_seq=seq, job_id="j_batch", run_id="r1", timestamp=now + seq, elapsed_sec=seq, fps=30)) + "\n")
        lines.insert(10, "not-valid-json\n")
        journal.write_text("".join(lines), encoding="utf-8")
        with store.transaction() as db:
            db.execute("UPDATE jobs SET event_log_path=? WHERE id='j_batch'", (str(journal),))
        monkeypatch.setattr(sched, "_finish_recording", lambda *a, **kw: None)
        monkeypatch.setattr(sched, "process_probe", lambda job: "absent")
        tx_count[0] = 0
        sched._replays["j_batch"] = 0
        sched._finish_orphan(store.row("SELECT * FROM jobs WHERE id='j_batch'"))
        assert tx_count[0] == 1
        assert store.row("SELECT COUNT(*) n FROM events WHERE job_id='j_batch'")["n"] == 70
        assert sched._replays["j_batch"] == journal.stat().st_size
    finally:
        sched.close()
        store.close()


def test_tasks_api_unifies_channels_per_session_and_preserves_jobs_api(tmp_path):
    store, out_dir, client = _make_runtime_app(tmp_path)
    try:
        now = 1_797_600_000.0
        t1 = store.add_target("https://live.douyin.com/11", now=now - 500)
        t2 = store.add_target("https://live.douyin.com/22", now=now - 400)
        t3 = store.add_target("https://live.douyin.com/33", now=now - 300)
        t4 = store.add_target("https://live.douyin.com/44", now=now - 200)
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname='三路主播',trusted_status='live',room_id='r1',anchor_uid='u1',session_key='room:r1',record_session_key='room:r1' WHERE id=?", (t1,))
            db.execute("UPDATE targets SET nickname='纯原始流主播',trusted_status='live',room_id='r2',anchor_uid='u2',session_key='room:r2',record_session_key='room:r2' WHERE id=?", (t2,))
            db.execute("UPDATE targets SET nickname='纯伴随主播',trusted_status='live',room_id='r3',anchor_uid='u3',session_key='room:r3',record_session_key='room:r3' WHERE id=?", (t3,))
            db.execute("UPDATE targets SET nickname='历史告警主播',trusted_status='ended',room_id='r4',anchor_uid='u4',session_key='room:r4',record_session_key='room:r4' WHERE id=?", (t4,))

            # 场次 1（进行中，三路全开 + 2 次模拟器尝试）
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,vmindex,created_at,started_at,ended_at,exit_code,error_reason) VALUES('j1_old',?,'room:r1','r1','failed',0,?,?,?,30,'capture_failed')", (t1, now - 300, now - 290, now - 200))
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,vmindex,created_at,started_at) VALUES('j1_now',?,'room:r1','r1','running',1,?,?)", (t1, now - 180, now - 170))
            db.execute("INSERT INTO segments(job_id,segment_index,started,status,created_at,started_at,updated_at) VALUES('j1_old',1,1,'aborted',?,?,?)", (now - 280, now - 280, now - 210))
            db.execute("INSERT INTO segments(job_id,segment_index,started,status,created_at,started_at,updated_at) VALUES('j1_now',1,1,'finished',?,?,?)", (now - 160, now - 160, now - 60))
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,actual_tier,actual_label,actual_resolution,state,started_at,updated_at) VALUES(?,'room:r1','s1',?,'r1','u1','11',1,4,5,5,'原画','1080p','recording',?,?)", (t1, str(out_dir), now - 295, now - 5))
            db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,message_count,started_at,updated_at) VALUES(?,'room:r1','r1','u1','collecting',128,?,?)", (t1, now - 290, now - 5))

            # 场次 2（进行中，纯原始流：会话已 finished 但有卷 sources_cleanup_retry 仍在清理重试中）
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,actual_label,state,started_at,updated_at) VALUES(?,'room:r2','s2',?,'r2','u2','22',1,5,5,'原画','finished',?,?)", (t2, str(out_dir), now - 250, now - 10))
            db.execute("INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,error_code,retry_at) VALUES(?,'room:r2',1,?,'u2','r2',1,'001.mp4','p1.mp4','[]',1,'published',0,'w1',100,'sources_cleanup_retry',?)", (t2, str(out_dir), now + 60))

            # 场次 3（进行中，纯伴随：限流告警）
            db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,message_count,last_error_code,started_at,updated_at) VALUES(?,'room:r3','r3','u3','rate_limited',12,'rate_limited',?,?)", (t3, now - 150, now - 2))

            # 场次 4（历史，纯原始流：含失败卷 + 清理异常告警）
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,permanent_error_code,started_at,updated_at) VALUES(?,'room:r4','s4',?,'r4','u4','44',1,5,5,'finished','timeout_killed',?,?)", (t4, str(out_dir), now - 800, now - 700))
            db.execute("INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,error_code,error_detail,io_attempts) VALUES(?,'room:r4',1,?,'u4','r4',1,'001.mp4','p4.mp4','[]',1,'failed',0,'w4',100,'timeout_killed','合卷超时',2)", (t4, str(out_dir)))

        # 1) 进行中列表：3 个不同主播各占 1 行（不拆成多行）
        res = client.get("/api/tasks?active=true")
        assert res.status_code == 200
        active_items = res.json()["items"]
        assert len(active_items) == 3
        by_tid = {item["target_id"]: item for item in active_items}
        assert by_tid[t1]["simulator"]["attempt_count"] == 2
        assert by_tid[t1]["simulator"]["latest_job"]["id"] == "j1_now"
        assert by_tid[t1]["simulator"]["finished_segment_count"] == 1
        assert by_tid[t1]["simulator"]["aborted_segment_count"] == 1
        assert by_tid[t1]["origin"]["state"] == "recording"
        assert by_tid[t1]["companion"]["message_count"] == 128
        assert by_tid[t1]["can_stop"] is True

        assert by_tid[t2]["simulator"] is None
        assert by_tid[t2]["origin"]["cleanup_retry_volumes"] == 1
        assert by_tid[t3]["simulator"] is None
        assert by_tid[t3]["companion"]["state"] == "rate_limited"
        assert by_tid[t3]["has_issue"] is True

        # 2) 按通道与异常筛选
        only_origin = client.get("/api/tasks?active=true&channel=origin").json()["items"]
        assert {i["target_id"] for i in only_origin} == {t1, t2}
        hist_issues = client.get("/api/tasks?active=false&has_issue=true").json()["items"]
        assert len(hist_issues) == 1 and hist_issues[0]["target_id"] == t4
        assert hist_issues[0]["can_stop"] is False
        assert hist_issues[0]["origin"]["failed_volumes"] == 1

        # 3) 通过旧链接 job_id 反查场次详情，自动返回 2 次尝试与 focus_job_id
        detail = client.get("/api/tasks/detail?job_id=j1_old").json()
        assert detail["target_id"] == t1 and detail["session_key"] == "room:r1"
        assert detail["focus_job_id"] == "j1_old"
        assert len(detail["simulator_jobs"]) == 2
        assert detail["origin_detail"] is not None and detail["companion_detail"] is not None

        # 4) 原始流失败详情包含分卷表与错误码
        d4 = client.get(f"/api/tasks/detail?target_id={t4}&session_key=room:r4").json()
        assert len(d4["origin_detail"]["volumes"]) == 1
        assert d4["origin_detail"]["volumes"][0]["error_code"] == "timeout_killed"

        # 5) 原有 /api/jobs 保持只返模拟器录制任务，不混入纯原始流和伴随
        jobs_active = client.get("/api/jobs?active=true").json()["items"]
        assert [j["id"] for j in jobs_active] == ["j1_now"]

        # 6) 总览告警包含 session_key 供直达任务详情
        alerts = client.get("/api/overview").json()["alerts"]["items"]
        orig_alert = next(a for a in alerts if a["object_type"] == "origin_volume")
        assert orig_alert["target_id"] == t4 and orig_alert["session_key"] == "room:r4"
        comp_alert = next(a for a in alerts if a["type"] == "companion_rate_limited")
        assert comp_alert["target_id"] == t3 and comp_alert["session_key"] == "room:r3"
    finally:
        store.close()


def test_segment_groups_summary_mode_system_credential_and_target_companion_state(tmp_path):
    store, out_dir, client = _make_runtime_app(tmp_path)
    try:
        now = 1_797_600_000.0
        tid = store.add_target("https://live.douyin.com/88", now=now)
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname='切片测试',room_id='88',anchor_uid='u88',session_key='room:88',trusted_status='live' WHERE id=?", (tid,))
            db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,started_at,updated_at) VALUES(?,'room:88','88','u88','collecting',?,?)", (tid, now, now))
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at,started_at) VALUES('j88',?,'room:88','88','finished',?,?)", (tid, now - 100, now - 90))
            db.execute("INSERT INTO segments(job_id,segment_index,started,status,risk_json,created_at,started_at,updated_at) VALUES('j88',1,1,'finished','[]',?,?,?)", (now - 80, now - 80, now - 50))
            db.execute("""INSERT INTO segments(job_id,segment_index,started,status,risk_json,created_at,started_at,updated_at)
                          VALUES('j88',2,1,'aborted','[{"flag":"low_frame_rate"}]',?,?,?)""", (now - 40, now - 40, now - 10))

        sys_info = client.get("/api/system").json()
        assert sys_info["companion_credential_state"] in ("unconfigured", "valid", "invalid")

        targets = client.get("/api/targets").json()["items"]
        assert targets[0]["companion_state"] == "collecting"

        # 轻摘要模式：返回准确统计且 segments 为空
        summary_res = client.get("/api/segment-groups?include_segments=false").json()
        assert len(summary_res["items"]) == 1
        g = summary_res["items"][0]
        assert g["segment_count"] == 2
        assert g["finished_count"] == 1
        assert g["aborted_count"] == 1
        assert g["has_quality_flags"] is True
        assert g["segments"] == []

        # 默认兼容模式仍返回完整明细
        full_res = client.get("/api/segment-groups").json()
        assert len(full_res["items"][0]["segments"]) == 2
    finally:
        store.close()


def test_idle_polling_backs_off_to_5s_wakes_immediately_and_batch_resolve_removed(tmp_path):
    assert not hasattr(RoomResolver, "batch_resolve")
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "out"
    data_dir.mkdir()
    out_dir.mkdir()
    with closing(Store(data_dir / "state.sqlite3")) as store:
        rt = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir))
        comp = CompanionManager(rt)
        orig = OriginStreamManager(rt)
        assert comp.idle_poll_interval_sec == 5.0
        assert orig.idle_poll_interval_sec == 5.0

        async def _verify():
            # 验证全站 0 路空闲时识别空闲并可通过 store.notify_wake() 即时唤醒
            stop = asyncio.Event()
            sync_times: list[float] = []
            orig_sync = orig.sync

            async def wrapped_sync():
                await orig_sync()
                sync_times.append(time.monotonic())

            orig.sync = wrapped_sync
            task = asyncio.create_task(orig.run(stop))
            try:
                # 等首轮同步进入空闲
                for _ in range(50):
                    if len(sync_times) >= 1:
                        break
                    await asyncio.sleep(0.02)
                assert len(sync_times) == 1
                assert orig._last_sync_idle is True
                # 触发唤醒应在远小于 5 秒内跑出第 2 轮
                t0 = time.monotonic()
                store.notify_wake()
                for _ in range(50):
                    if len(sync_times) >= 2:
                        break
                    await asyncio.sleep(0.02)
                assert len(sync_times) >= 2
                assert sync_times[1] - t0 < 1.0
            finally:
                stop.set()
                await task

            await comp.sync_once()
            assert comp._last_sync_idle is True

        asyncio.run(_verify())


def test_nan_quality_event_safe_and_segment_upload_store_checks_state(tmp_path):
    """验证 events_clip 不被非标准 NaN 质量告警破坏，且 mark_sent/assert_clip_unchanged_in_db 严守库内一致性。"""
    from src.orchestrator.segment_upload_store import BridgeError, DeliveryStore

    with closing(Store(tmp_path / "edge.sqlite3")) as store:
        tid = store.add_target("https://live.douyin.com/990", now=100.0)
        with store.transaction() as db:
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at) VALUES('j9','%s','room:990','990','running',100)" % tid)
        # 写入带 NaN 的质量告警事件不会因 events_clip 表达式索引触发 malformed JSON
        store.record_event(
            "j9",
            dict(event="segment_quality_warning", event_id="nan-1", segment_index=1, timestamp=100, flag="future_flag", suspected_start_time=float("nan")),
            101.0,
        )
        assert store.row("SELECT count(*) c FROM events WHERE job_id='j9' AND event_id='nan-1'")["c"] == 1

        # mark_sent 对已停止投递应直接返回 False，不提前调用 current_clip 误抛 segment_changed
        dstore = DeliveryStore(SimpleNamespace(store=store))
        with store.transaction() as db:
            db.execute(
                """INSERT INTO deliveries(id,deployment,account_id,work_id,request_key,frozen,stopped)
                   VALUES('d1','dep1','acc1','w1','req1',?,1)""",
                (json.dumps({"clips": [{"job_id": "j9", "segment_index": 1}]}),),
            )
        row = store.row("SELECT * FROM deliveries WHERE id='d1'")
        called = []
        assert dstore.mark_sent(row, lambda j, idx: (called.append((j, idx)), {})[1]) is False
        assert called == []

        # assert_simulator_unchanged_in_db 在 simulator_volumes 处于非 published 态时拒绝
        rec = tmp_path / "rec"
        sdir = rec / "主播" / "场次"
        sdir.mkdir(parents=True)
        arch = sdir / "001.mp4"
        arch.write_bytes(b"mp4-data")
        ident = recording_archive.identity(arch)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',recording_root=? WHERE id='j9'", (str(rec),))
            db.execute("INSERT INTO recording_admissions VALUES('j9','990','9901','主播','990',100)")
            db.execute("INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,recording_root,recording_directory) VALUES(?,'room:990','j9',100,'990','9901','主播','990',?,?)", (tid, str(rec), str(sdir)))
            db.execute(
                """INSERT INTO simulator_volumes(
                    target_id,session_key,volume_index,recording_root,anchor_uid,room_id,batch_seq,kind,
                    file_name,file_path,file_identity,size_bytes,duration_sec,has_audio,
                    source_manifest,source_count,quality_flags_json,state,sources_cleaned,created_at,updated_at)
                   VALUES(?,'room:990',1,?,'9901','990',1,'normal','001.mp4',?,?,8,60.0,1,'[]',1,'[]','preparing',0,100,160)""",
                (tid, str(rec), str(arch), json.dumps(ident)),
            )
        expected_clip = {
            "recording_root": str(rec),
            "asset_root": str(sdir),
            "volume_index": 1,
            "file": {"path": str(arch), "device": ident[0], "file_id": ident[1], "size": ident[2], "mtime_ns": ident[3]},
            "quality_flags": [],
        }
        with pytest.raises(BridgeError) as exc_info:
            with store.transaction() as db:
                dstore.assert_simulator_unchanged_in_db(db, tid, "room:990", 1, expected_clip)
        assert exc_info.value.code == "segment_changed"


def test_tasks_api_manual_stop_origin_not_treated_as_issue(tmp_path):
    """T97：手动停录写入 stopped_by_user 时保留底层值，但任务聚合不判为异常且不混入仅看异常。"""
    store, out_dir, client = _make_runtime_app(tmp_path)
    try:
        now = 1_797_600_000.0
        t_three = store.add_target("https://live.douyin.com/971", now=now - 500)
        t_pure = store.add_target("https://live.douyin.com/972", now=now - 400)
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname='三路手停',trusted_status='live',room_id='r971',anchor_uid='u971',session_key='room:r971',suppressed_session='room:r971' WHERE id=?", (t_three,))
            db.execute("UPDATE targets SET nickname='纯原始流零卷手停',trusted_status='live',room_id='r972',anchor_uid='u972',session_key='room:r972',suppressed_session='room:r972' WHERE id=?", (t_pure,))
            # 场次 1：三路手停（已发 1 卷，origin permanent_error_code='stopped_by_user'）
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at,started_at,ended_at,exit_code,stop_reason) VALUES('j971',?,'room:r971','r971','finished',?,?,?,0,'manual_stop')", (t_three, now - 300, now - 290, now - 100))
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,actual_label,state,permanent_error_code,permanent_error_detail,last_error_code,started_at,updated_at) VALUES(?,'room:r971','s971',?,'r971','u971','971',1,2,3,'超清','finished','stopped_by_user','stopped_by_user','stopped_by_user',?,?)", (t_three, str(out_dir), now - 300, now - 90))
            db.execute("INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,published_at) VALUES(?,'room:r971',1,?,'u971','r971',1,'001.mp4','p971.mp4','[]',1,'published',1,'w971',100,?)", (t_three, str(out_dir), now - 90))
            db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,message_count,started_at,updated_at) VALUES(?,'room:r971','r971','u971','stopped',50,?,?)", (t_three, now - 295, now - 95))
            # 场次 2：纯原始流零卷手停
            db.execute("INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,actual_label,state,permanent_error_code,permanent_error_detail,last_error_code,started_at,updated_at) VALUES(?,'room:r972','s972',?,'r972','u972','972',1,2,3,'超清','finished','stopped_by_user','stopped_by_user','stopped_by_user',?,?)", (t_pure, str(out_dir), now - 200, now - 80))

        # 仅看异常不应包含这两场
        issues = client.get("/api/tasks?active=false&has_issue=true").json()["items"]
        assert issues == []

        # 仅看正常应包含这两场，且整体状态 finished、无 issue_summary，同时保留底层 stopped_by_user 供百度核对
        normal = client.get("/api/tasks?active=false&has_issue=false").json()["items"]
        assert len(normal) == 2
        by_tid = {x["target_id"]: x for x in normal}
        for tid in (t_three, t_pure):
            row = by_tid[tid]
            assert row["has_issue"] is False
            assert row["overall_status"] == "finished"
            assert row["issue_summary"] is None
            assert row["origin"]["permanent_error"]["code"] == "stopped_by_user"

        det = client.get(f"/api/tasks/detail?target_id={t_pure}&session_key=room:r972").json()
        assert det["has_issue"] is False
        assert det["overall_status"] == "finished"
        assert det["issue_summary"] is None
        assert det["origin_detail"]["permanent_error"]["code"] == "stopped_by_user"
    finally:
        store.close()

