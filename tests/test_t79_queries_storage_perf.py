"""T79 Step 2 (P0 + Storage/Loop) 行为与性能契约测试。"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path
import threading
import time

import pytest

from src.companion.config import CompanionConfig, save_companion_config
from src.companion.credentials import CREDENTIAL_FILENAME, CredentialStore
from src.orchestrator import media_queue, scheduler, segment_checks
from src.orchestrator.queries import Queries
from src.orchestrator.storage import ControlError, Store
from src.origin_stream.manager import OriginStreamManager


def _seed_archived_and_held(tmp_path: Path):
    data_dir = tmp_path / "data"
    rec_root = tmp_path / "recordings"
    data_dir.mkdir(parents=True, exist_ok=True)
    rec_root.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "state.db")
    store.recording_root = rec_root
    now = 1_795_200_000.0
    tid = store.add_target("https://live.douyin.com/10001", auto_record=True, now=now)
    s_dir = rec_root / "主播甲" / "2026-12-18_0001_70001"
    s_dir.mkdir(parents=True, exist_ok=True)
    raw1 = rec_root / "_录制中" / "job1" / "part_000001.mp4"
    raw2 = rec_root / "_录制中" / "job1" / "part_000002.mp4"
    arch1 = s_dir / "001.mp4"
    raw1.parent.mkdir(parents=True, exist_ok=True)
    arch1.write_bytes(b"mp4-1")
    with store.transaction() as db:
        db.execute(
            "UPDATE targets SET nickname='主播甲',room_id='70001',anchor_uid='80001',session_key='room:70001',trusted_status='ended' WHERE id=?",
            (tid,),
        )
        db.execute(
            """INSERT INTO jobs(id,target_id,session_key,room_id,vmindex,status,worker_run_id,stop_reason,exit_code,
               collection_complete,recording_root,created_at,started_at,ended_at)
               VALUES('job1',?,'room:70001','70001',0,'finished','run1','anchor_offline',0,1,?,?,?,?)""",
            (tid, str(rec_root), now - 1000, now - 990, now - 100),
        )
        db.execute(
            "INSERT INTO recording_admissions VALUES('job1','70001','80001','主播甲','10001',?)",
            (now - 1000,),
        )
        db.execute(
            """INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,
               nickname,web_rid,title,title_step,close_reason,status,recording_root,recording_directory)
               VALUES(?,'room:70001','job1',?,'70001','80001','主播甲','10001','标题','done','anchor_offline','only_record',?,?)""",
            (tid, now - 1000, str(rec_root), str(s_dir)),
        )
        # 切片 1：已归档
        h1 = {
            "event": "segment_handed_off",
            "event_id": "e-h1",
            "event_seq": 10,
            "job_id": "job1",
            "run_id": "run1",
            "generation_id": 1,
            "segment_index": 1,
            "file_path": str(raw1),
            "source_identity": [1, 2, 3, 4],
            "start_identity": {"room_identity_status": "verified"},
            "closed": True,
            "room_identity_status": "verified",
            "timestamp": now - 500,
        }
        s1 = {
            "event": "segment_started",
            "event_id": "e-s1",
            "event_seq": 1,
            "job_id": "job1",
            "run_id": "run1",
            "generation_id": 1,
            "segment_index": 1,
            "file_path": str(raw1),
            "room_identity_status": "verified",
            "timestamp": now - 900,
        }
        db.execute("INSERT INTO events(job_id,event_id,kind,payload,received_at) VALUES('job1','s1','segment_started',?,?)", (json.dumps(s1), now - 900))
        db.execute("INSERT INTO events(job_id,event_id,kind,payload,received_at) VALUES('job1','h1','segment_handed_off',?,?)", (json.dumps(h1), now - 500))
        db.execute(
            """INSERT INTO segments(job_id,segment_index,session_index,started,status,file_path,raw_path,terminal_path,
               archive_state,archive_path,archive_identity,started_at,ended_at,duration_sec,file_size_mb,is_final,
               risk_json,created_at,updated_at)
               VALUES('job1',1,1,1,'finished',?,?,?,'archived',?,'[1,2,3,4]',?,?,400.0,80.0,0,'[]',?,?)""",
            (str(arch1), str(raw1), str(raw1), str(arch1), now - 900, now - 500, now - 900, now - 500),
        )
        db.execute(
            """INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,handoff,
               phase,verdict,publish_path,decoded,created,attempt,version)
               VALUES('job1',1,'run1',1,'automatic',?,'[1,2,3,4]',?,'archived','finished',?,?,?,1,1)""",
            (str(raw1), json.dumps(h1), str(arch1), json.dumps({"identity": [1, 2, 3, 4], "duration": 400.0, "has_audio": True}), now - 500),
        )
        # 切片 2：held 历史待核对（原片 rev2 不存在，用于验证列表不扫盘、详情和点击重验才查盘）
        rev2 = s_dir / "待核对" / "002-待核对.mp4"
        h2 = dict(h1, event_id="e-h2", event_seq=20, segment_index=2, file_path=str(raw2), source_identity=[1, 9, 9, 9])
        db.execute(
            """INSERT INTO segments(job_id,segment_index,session_index,volume_index,started,status,file_path,raw_path,terminal_path,
               archive_state,archive_path,archive_identity,started_at,ended_at,duration_sec,file_size_mb,is_final,
               risk_json,created_at,updated_at)
               VALUES('job1',2,2,2,1,'aborted',NULL,?,?,'review_saved',?,'[1,9,9,9]',?,?,100.0,20.0,1,'[]',?,?)""",
            (str(raw2), str(raw2), str(rev2), now - 400, now - 300, now - 400, now - 300),
        )
        db.execute(
            """INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,handoff,
               phase,verdict,decoded,created,attempt,version)
               VALUES('job1',2,'run1',1,'automatic',?,'[1,9,9,9]',?,'held','aborted',NULL,?,1,1)""",
            (str(raw2), json.dumps(h2), now - 300),
        )
        db.execute("INSERT INTO check_history VALUES('job1',2,1,'{}',?)", (now - 300,))
    return store, now, tid


def test_hot_query_plans_use_indexes(tmp_path):
    store = Store(tmp_path / "state.db")
    now = 1_795_200_000.0
    try:
        checks = {
            "origin_volumes_count": (
                "SELECT count(*) FROM origin_stream_volumes WHERE target_id=? AND session_key=? AND state='published'",
                ("t1", "room:1"),
                lambda d: "USING" in d and "origin_due" not in d,
            ),
            "segments_recent_24h": (
                "SELECT job_id,segment_index FROM segments WHERE updated_at>=?",
                (now - 86400,),
                lambda d: "SCAN segments" not in d,
            ),
            "segments_today_finished": (
                "SELECT count(*) FROM segments WHERE status='finished' AND ended_at>=? AND ended_at<?",
                (now - 86400, now),
                lambda d: "SCAN segments" not in d,
            ),
            "events_recent_50": (
                "SELECT * FROM events WHERE job_id=? AND kind<>'heartbeat' AND kind NOT LIKE 'segment_%' ORDER BY received_at DESC,seq DESC LIMIT 50",
                ("j1",),
                lambda d: "TEMP B-TREE" not in d and "events_job_recent" in d,
            ),
            "jobs_reconcile_requested": (
                "SELECT id FROM jobs WHERE reconcile_requested=1",
                (),
                lambda d: "jobs_reconcile_pending" in d,
            ),
            "jobs_pending_dispatch": (
                "SELECT id FROM jobs WHERE status='pending' ORDER BY created_at,rowid",
                (),
                lambda d: "TEMP B-TREE" not in d and "USING" in d,
            ),
            "sessions_title_step_check": (
                """SELECT 1 FROM recording_sessions
                   WHERE title_step<>'done'
                     AND ((title_step IN ('opening_wait','fallback_wait') AND title_deadline<=?)
                          OR (status IN ('checking','only_record','review') AND title_step='opening_done'))
                   LIMIT 1""",
                (now,),
                lambda d: "recording_sessions_title" in d and "SCAN recording_sessions\n" not in d,
            ),
            "sessions_title_step_pick": (
                """SELECT target_id,session_key,web_rid,title_step,title_deadline FROM recording_sessions
                   WHERE title_step<>'done' AND title_step IN ('opening_wait','fallback_wait')
                   ORDER BY title_step DESC,started_at LIMIT 20""",
                (),
                lambda d: "recording_sessions_title" in d,
            ),
            "sessions_deliver_poll": (
                """SELECT s.*,COALESCE(v.version,0) check_version
                   FROM recording_sessions s LEFT JOIN session_checks v USING(target_id,session_key)
                   LEFT JOIN deliveries d ON d.id=s.arrangement_id
                   WHERE s.status IN ('pending','checking','review')
                     AND (s.status='pending' OR (s.status='checking' AND s.title_step='done')
                          OR (s.status='review' AND (d.task_id IS NOT NULL OR (d.sent=1 AND d.rejected=0))))
                     AND s.retry_at<=? ORDER BY s.retry_at,s.started_at LIMIT 4""",
                (now,),
                lambda d: "recording_sessions_deliver" in d,
            ),
            "jobs_by_target_room": (
                "SELECT id FROM jobs WHERE target_id=? AND room_id=?",
                ("t1", "1"),
                lambda d: "jobs_target_room" in d or "room_id=?" in d,
            ),
            "sessions_by_target_room": (
                "SELECT session_key FROM recording_sessions WHERE target_id=? AND room_id=?",
                ("t1", "1"),
                lambda d: "room_id=?" in d,
            ),
            "deliveries_manual_poll": (
                "SELECT id FROM deliveries WHERE auto_target IS NULL AND sent=1 AND rejected=0 AND task_id IS NULL AND retry_at<=? ORDER BY retry_at LIMIT 4",
                (now,),
                lambda d: "TEMP B-TREE" not in d and "deliveries_manual_due" in d,
            ),
            "instances_login_expired_t78": (
                "SELECT vmindex,name FROM instances WHERE login_expired_at IS NOT NULL",
                (),
                lambda d: "instances_login_expired" in d,
            ),
            "targets_bound_vms_t78": (
                "SELECT DISTINCT bound_vmindex FROM targets WHERE enabled=1 AND bound_vmindex IS NOT NULL",
                (),
                lambda d: "TEMP B-TREE" not in d and "targets_bound_enabled" in d,
            ),
        }
        with store.read_snapshot() as db:
            for name, (sql, params, pred) in checks.items():
                details = " | ".join(r["detail"] for r in db.execute("EXPLAIN QUERY PLAN " + sql, params))
                assert pred(details), f"{name} 查询计划未命中预期索引：{details}"
    finally:
        store.close()


def test_store_read_snapshot_reuses_connection_pragmas_and_caches_merge_grace(tmp_path, monkeypatch):
    store = Store(tmp_path / "state.db")
    try:
        assert store.db.execute("PRAGMA cache_size").fetchone()[0] == -16384
        assert store.db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 2000

        with store.read_snapshot() as db1:
            id1 = id(db1)
            assert db1.execute("PRAGMA query_only").fetchone()[0] == 1
        with store.read_snapshot() as db2:
            id2 = id(db2)
        assert id1 == id2

        # 跨线程各自复用自己的只读连接；即使常驻工作线程仍存活，Store.close() 也能安全跨线程关闭并截断 WAL
        other_ids = []
        worker_ready = threading.Event()
        worker_release = threading.Event()
        worker_holder = []

        def worker():
            with store.read_snapshot() as db_t1:
                other_ids.append(id(db_t1))
            with store.read_snapshot() as db_t2:
                other_ids.append(id(db_t2))
            worker_holder.append(store._readers_local.holder)
            worker_ready.set()
            worker_release.wait(5.0)

        th = threading.Thread(target=worker, daemon=True)
        th.start()
        assert worker_ready.wait(3.0)
        assert other_ids[0] == other_ids[1] and other_ids[0] != id1

        # 退出 read_snapshot 后释放读事务，写入与 close() 截断 WAL 均无锁冲突
        store.add_target("https://live.douyin.com/99901", now=100.0)

        # merge_grace_sec 按配置文件变更缓存，且瞬时读取 OSError 不得写缓存
        reads = 0
        orig_read_text = Path.read_text
        fail_once = [False]

        def counted_read_text(self, *args, **kwargs):
            nonlocal reads
            if self.name == "companion_config.json":
                reads += 1
                if fail_once[0]:
                    fail_once[0] = False
                    raise PermissionError("模拟瞬时占用")
            return orig_read_text(self, *args, **kwargs)

        monkeypatch.setattr(Path, "read_text", counted_read_text)
        assert store.merge_grace_sec() == 300
        assert store.merge_grace_sec() == 300
        assert reads == 0  # 文件不存在时直接缓存默认值
        save_companion_config(tmp_path, CompanionConfig(merge_grace_sec=120))
        fail_once[0] = True
        assert store.merge_grace_sec() == 300  # 瞬时失败返回默认值且不缓存
        assert store.merge_grace_sec() == 120  # 下次重新读出真值并缓存
        assert store.merge_grace_sec() == 120
        assert reads == 2
    finally:
        store.close()
        worker_release.set()
        th.join(timeout=3.0)
    # 主线程关闭时，存活工作线程里的只读连接已被真正关闭，WAL 已被截断（0 字节或不存在）
    assert worker_holder and worker_holder[0].conn is None
    wal = tmp_path / "state.db-wal"
    assert not wal.exists() or wal.stat().st_size == 0


def test_segment_list_skips_disk_and_archived_proof_while_detail_and_recheck_verify_disk(tmp_path, monkeypatch):
    store, now, _ = _seed_archived_and_held(tmp_path)
    try:
        avail_calls = 0
        proof_calls = 0
        orig_avail = media_queue.available
        orig_proof = segment_checks.proof_error

        def count_avail(row):
            nonlocal avail_calls
            avail_calls += 1
            return orig_avail(row)

        def count_proof(db, row, **kwargs):
            nonlocal proof_calls
            proof_calls += 1
            return orig_proof(db, row, **kwargs)

        monkeypatch.setattr(media_queue, "available", count_avail)
        monkeypatch.setattr(segment_checks, "proof_error", count_proof)

        q = Queries(store, clock=lambda: now)
        # 1) 列表接口与分组列表接口：0 次扫盘、0 次重算已归档 proof_error
        flat = q.listing("segments", {}, limit=20)
        grouped = q.listing("segment-groups", {}, limit=20)
        assert flat["total"] == 2 and len(grouped["items"][0]["segments"]) == 2
        assert avail_calls == 0 and proof_calls == 0
        seg2_list = next(s for s in flat["items"] if s["segment_index"] == 2)
        assert "recheck" in seg2_list["verification"]["actions"]

        # 2) 单片详情接口：按需实时查盘与核对证据
        detail1 = q.segment("job1", 1)
        detail2 = q.segment("job1", 2)
        assert proof_calls >= 1 and avail_calls >= 1
        assert detail1["verification"]["session_eligible"] is True
        assert detail2["verification"]["unavailable"]

        # 3) 点击重新校验命令：实时查盘并拦截缺失原片
        with pytest.raises(ControlError) as exc:
            store.enqueue_command("recheck", "job1", now=now, payload={"segment_index": 2, "version": 1})
        assert exc.value.code == "source_unavailable"
    finally:
        store.close()


def test_overview_dedicated_sql_and_credential_status_cache(tmp_path, monkeypatch):
    store, now, tid = _seed_archived_and_held(tmp_path)
    try:
        cred_path = tmp_path / "data" / CREDENTIAL_FILENAME
        cred_path.write_text(json.dumps({"mode": "pasted", "state": "invalid", "last_error": "expired", "verified_at": now - 10}), encoding="utf-8")
        with store.transaction() as db:
            db.execute("INSERT INTO instances(vmindex,name,status,enabled,login_expired_at,login_expired_reason,updated_at) VALUES(2,'二号机','idle',1,?,'emulator_account_expired',?)", (now - 5, now))
            db.execute("INSERT INTO archive_file_errors VALUES('job1',1,'磁盘忙',?)", (now - 20,))

        orig_read = CredentialStore._read_raw_checked
        reads = 0
        fail_once = [False]

        def count_read(self):
            nonlocal reads
            reads += 1
            if fail_once[0]:
                fail_once[0] = False
                return None, True
            return orig_read(self)

        monkeypatch.setattr(CredentialStore, "_read_raw_checked", count_read)

        q = Queries(store, clock=lambda: now)
        # 瞬时读取失败不写缓存，下次立刻恢复读出真实凭据
        fail_once[0] = True
        assert q.overview(limit=50)["companion_credential_state"] == "unconfigured"
        ov1 = q.overview(limit=50)
        ov2 = q.overview(limit=50)
        assert reads == 2
        types = {a["type"] for a in ov1["alerts"]["items"]}
        assert {"archive_failed", "segment_aborted", "companion_credential_invalid", "instance_login_expired"} <= types
        assert ov1["alerts"]["total"] == ov2["alerts"]["total"]

        # 文件内容更新后自动失效缓存
        time.sleep(0.02)
        cred_path.write_text(json.dumps({"mode": "pasted", "state": "valid", "verified_at": now}), encoding="utf-8")
        ov3 = q.overview(limit=50)
        assert reads == 3 and ov3["companion_credential_state"] == "valid"
    finally:
        store.close()


def test_inspect_job_process_reuses_snapshot_and_origin_manager_offloads_store(tmp_path, monkeypatch):
    # 1) inspect_job_process 传入同轮进程快照后不再重复调用 psutil.process_iter
    iter_calls = 0
    def fail_iter(*args, **kwargs):
        nonlocal iter_calls
        iter_calls += 1
        return []
    monkeypatch.setattr(scheduler.psutil, "process_iter", fail_iter)
    snapshot = scheduler.snapshot_processes()
    assert iter_calls == 1
    assert scheduler.inspect_job_process({"id": "j1", "vmindex": 0}, procs=snapshot) == "absent"
    assert scheduler.inspect_job_process({"id": "j2", "vmindex": 1}, procs=snapshot) == "absent"
    assert iter_calls == 1

    # 2) Scheduler._session_titles() 1 Hz 节流（1 秒内多次 tick 只查 1 次库）
    store_t = Store(tmp_path / "title.db")
    try:
        clock_now = [1000.0]
        sched = scheduler.Scheduler(store_t, tmp_path / "out", instance_indices=[0], auto_scan=False, clock=lambda: clock_now[0])
        title_queries = 0
        orig_row = store_t.row

        def count_title_row(sql, params=()):
            nonlocal title_queries
            if "recording_sessions" in sql and "title_step" in sql:
                title_queries += 1
            return orig_row(sql, params)

        monkeypatch.setattr(store_t, "row", count_title_row)
        for _ in range(5):
            sched._session_titles()
            clock_now[0] += 0.1
        assert title_queries == 1
        clock_now[0] += 1.0
        sched._session_titles()
        assert title_queries == 2
        sched.close()
    finally:
        store_t.close()

    # 3) OriginStreamManager.sync() 在后台线程执行 store.rows，不阻塞主事件循环线程
    store = Store(tmp_path / "state.db")
    try:
        call_threads = []
        orig_rows = store.rows
        def track_rows(*args, **kwargs):
            call_threads.append(threading.get_ident())
            return orig_rows(*args, **kwargs)
        monkeypatch.setattr(store, "rows", track_rows)
        runtime = type("R", (), {"store": store})()
        manager = OriginStreamManager(runtime)
        main_tid = threading.get_ident()
        asyncio.run(manager.sync())
        assert call_threads and all(t != main_tid for t in call_threads)
    finally:
        store.close()
