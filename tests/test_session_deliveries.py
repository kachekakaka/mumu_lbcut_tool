"""整场交付的标题、台账、排他和恢复。Core 网络回包可以受控。"""

import asyncio
from contextlib import asynccontextmanager, closing
from datetime import datetime
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import httpx
import pytest
import yaml

from console_helpers import DeferredQueries, observe_room
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.room_query_process import QueryResult
from src.orchestrator.scheduler import Scheduler
from src.orchestrator import recording_archive, recording_review, session_ledger
from src.orchestrator.segment_uploads import SegmentUploads
from src.orchestrator.session_deliveries import SessionDeliveries
from src.orchestrator.storage import Store
from upload_platform_fixture import ACCOUNT, DEPLOYMENT, Platform


STARTED = datetime.fromisoformat("2026-11-20T20:09:00+08:00").timestamp()
BINDING = {"deployment": DEPLOYMENT, "category_id": 171,
           "account": ACCOUNT}
FIELDS = {"title": "测试主播｜2026-11-20 20:09｜直播回放", "description": "", "tags": ["直播回放", "测试主播"],
          "category_id": 171, "copyright": 2, "source": "转载", "publish_mode": "self_only"}


def room(title=None, number="1200"):
    return ResolvedRoom("live-a", RoomStatus.LIVE, number, title, "测试主播", "9001")


def add_job(store, target, observed, now):
    observe_room(store, target, observed, now)
    job_id = store.create_pending(target, now)
    with store.transaction() as db:
        db.execute("UPDATE jobs SET status='starting' WHERE id=?", (job_id,))
        db.execute("INSERT INTO recording_admissions VALUES (?,?,?,?,?,?)",
                   (job_id, observed.room_id, observed.anchor_uid, observed.nickname, observed.web_rid, now))
    return job_id


def emit(store, job, kind, stamp, **fields):
    seq = store.row("SELECT COUNT(*) AS n FROM events WHERE job_id=?", (job,))["n"] + 1
    row = store.row("SELECT recording_root FROM jobs WHERE id=?", (job,))
    event = dict(event=kind, job_id=job, run_id=f"run_1_{job}" if row["recording_root"] else job,
                 event_seq=seq, event_id=f"{job}:{seq}",
                 timestamp=stamp, **fields)
    store.record_event(job, event, stamp)
    return event


def start_clip(store, job, index, path, stamp, identity="verified"):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.write_bytes(b"synthetic clip")
    return emit(store, job, "segment_started", stamp, segment_index=index,
                file_path=str(path), room_identity_status=identity)


def finish_clip(store, job, index, path, stamp, identity="verified"):
    emit(store, job, "segment_finished", stamp, segment_index=index, file_path=str(path),
         room_identity_status=identity, duration_sec=2, is_final=index == 1)


def finish_worker(store, job, stamp, code=0):
    emit(store, job, "worker_stopped", stamp, exit_code=code)
    store.finish_worker(job, stamp, code)


def capture(store, job, root, start_index=1, first_media=STARTED):
    root.mkdir(exist_ok=True)
    room_id, anchor_uid = store.row("SELECT room_id,anchor_uid FROM recording_admissions WHERE job_id=?", (job,)).values()
    run = f"run_1_{job}"
    with store.transaction() as db:
        db.execute("UPDATE jobs SET recording_root=?,room_id=? WHERE id=?", (str(root), room_id, job))
    directory = root / "_录制中" / job / run / f"capture_{start_index:032x}"
    directory.mkdir(parents=True)
    (directory / "capture.json").write_text(json.dumps({
        "job_id": job, "run_id": run, "room_id": room_id, "anchor_uid": anchor_uid,
        "directory": str(directory), "pattern": "part_%06d.mp4", "start_index": start_index,
        "generation": start_index, "registered_at": first_media - 1,
    }), encoding="utf-8")
    (directory / "capture.verified").write_text(str(first_media), encoding="ascii")
    return directory


def binding_settings(data):
    (data / "settings.json").write_text(json.dumps({"upload_deployment": DEPLOYMENT}), encoding="utf-8")


def current(store, target):
    return store.row("SELECT * FROM recording_sessions WHERE target_id=? ORDER BY started_at DESC LIMIT 1", (target,))


def publish_volumes(store, now=None, *, clean_sources=True):
    """T169 合成测试辅助：按 1 段 1 卷发布合成测试片到正式目录与 simulator_volumes，触发场次收尾。"""
    ts = STARTED + 20 if now is None else now
    touched = {}
    rows = store.rows(
        """SELECT s.*, j.target_id, j.session_key, j.recording_root, j.room_id, j.worker_run_id,
                  j.status AS job_status, j.stop_reason AS job_stop_reason,
                  a.anchor_uid, a.nickname, a.web_rid
           FROM segments s
           JOIN jobs j ON j.id=s.job_id
           LEFT JOIN recording_admissions a ON a.job_id=j.id
           WHERE j.recording_root IS NOT NULL
             AND (s.status IN ('finished','aborted')
                  OR (s.status='started' AND j.status IN ('finished','finished_with_warnings','failed')))
             AND COALESCE(s.archive_state,'') NOT IN ('published','review_saved','review')
           ORDER BY COALESCE(s.session_index, s.segment_index), j.rowid, s.segment_index"""
    )
    for row in rows:
        key = (row["target_id"], row["session_key"])
        sess = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
        created_reason = None
        if not sess:
            raw_p = Path(row["terminal_path"] or row["raw_path"] or "")
            verified_file = raw_p.parent / "capture.verified"
            first_media = float(verified_file.read_text(encoding="ascii").strip()) if verified_file.is_file() else ts
            created_reason = row["job_stop_reason"]
            with store.transaction() as db:
                db.execute(
                    """INSERT OR IGNORE INTO recording_sessions(
                       target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,
                       title_step,status,recording_root)
                       VALUES(?,?,?,?,?,?,?,?,'done','waiting_archive',?)""",
                    (*key, row["job_id"], first_media, row["room_id"], row["anchor_uid"],
                     row["nickname"], row["web_rid"], row["recording_root"]),
                )
        touched.setdefault(key, created_reason)
        with store.transaction() as db:
            vol_idx = recording_archive.number(db, row["job_id"], row["segment_index"])
        job_row = store.row("SELECT * FROM jobs WHERE id=?", (row["job_id"],))
        session_dir = recording_archive.directory_for(store, job_row)
        raw_str = row["terminal_path"] or row["raw_path"]
        raw = Path(raw_str) if raw_str else None
        risks = json.loads(row["risk_json"] or "[]")
        bad_risk = any(r.get("flag") in ("identity_mismatch", "identity_unconfirmed") for r in risks)
        unfinished = row["status"] == "started"
        missing = (raw is None) or (not raw.is_file())
        broken = (not missing) and raw.read_bytes() == b"broken"
        is_review = bool(unfinished or row["status"] == "aborted" or bad_risk or missing or broken)
        if missing:
            with store.transaction() as db:
                db.execute(
                    "UPDATE segments SET archive_state='review',reason='原片缺失',file_path=NULL,updated_at=? WHERE job_id=? AND segment_index=?",
                    (ts, row["job_id"], row["segment_index"]),
                )
            continue
        if is_review:
            dst = recording_review.destination(session_dir, vol_idx)
            dst.parent.mkdir(parents=True, exist_ok=True)
            if not dst.exists():
                os.link(raw, dst)
            info = recording_archive.identity(dst)
            if broken:
                reason = "原片损坏"
            elif unfinished:
                reason = "未正常封口"
            elif any(r.get("flag") == "identity_mismatch" for r in risks):
                reason = "确认录错房"
            elif row["reason"] == "runtime_left_live_page":
                reason = "离开直播页，画面身份未核实"
            elif any(r.get("flag") == "identity_unconfirmed" for r in risks):
                reason = "身份未核实"
            else:
                reason = row["reason"] or "原片待核对"
            manifest = [dict(
                job_id=row["job_id"], segment_index=row["segment_index"],
                started_at=row["started_at"], duration_sec=row["duration_sec"] or 2.0,
                media_offset=0.0, reason=reason,
            )]
            with store.transaction() as db:
                db.execute(
                    """INSERT OR REPLACE INTO simulator_volumes(
                       target_id,session_key,volume_index,room_id,anchor_uid,recording_root,
                       kind,state,file_name,file_path,file_identity,size_bytes,duration_sec,
                       has_audio,source_count,contains_interrupted,degraded_from_merge,
                       source_manifest,quality_flags_json,sources_cleaned,created_at,updated_at,published_at)
                       VALUES(?,?,?,?,?,?,'review','review_saved',?,?,?,?,?,1,1,0,0,?,'[]',1,?,?,?)""",
                    (*key, vol_idx, row["room_id"], row["anchor_uid"], row["recording_root"],
                     dst.name, str(dst), json.dumps(info), info[2], row["duration_sec"] or 2.0,
                     json.dumps(manifest, ensure_ascii=False), ts, ts, ts),
                )
                db.execute(
                    """UPDATE segments SET status='aborted',is_final=0,volume_index=?,archive_state='review_saved',
                       archive_path=?,archive_identity=?,file_path=NULL,reason=?,updated_at=?
                       WHERE job_id=? AND segment_index=?""",
                    (vol_idx, str(dst), json.dumps(info), reason, ts, row["job_id"], row["segment_index"]),
                )
            if clean_sources and raw.exists() and raw != dst and raw.samefile(dst):
                raw.unlink()
            recording_review.write_summary(
                store,
                dict(recording_root=row["recording_root"], anchor_uid=row["anchor_uid"], room_id=row["room_id"],
                     job_id=row["job_id"], segment_index=row["segment_index"], session_index=vol_idx,
                     archive_path=str(dst), risk_json=row["risk_json"], phase="held"),
                session_dir,
            )
            continue
        dst = session_dir / f"{vol_idx:03d}.mp4"
        if not dst.exists():
            os.link(raw, dst)
        info = recording_archive.identity(dst)
        manifest = [dict(
            job_id=row["job_id"], segment_index=row["segment_index"],
            started_at=row["started_at"], duration_sec=row["duration_sec"] or 2.0,
            playable_duration_sec=row["duration_sec"] or 2.0,
            written_duration_sec=row["duration_sec"] or 2.0,
            media_offset=0.0,
        )]
        with store.transaction() as db:
            db.execute(
                """INSERT OR REPLACE INTO simulator_volumes(
                   target_id,session_key,volume_index,room_id,anchor_uid,recording_root,
                   kind,state,file_name,file_path,file_identity,size_bytes,duration_sec,
                   has_audio,source_count,contains_interrupted,degraded_from_merge,
                   source_manifest,quality_flags_json,sources_cleaned,created_at,updated_at,published_at)
                   VALUES(?,?,?,?,?,?,'normal','published',?,?,?,?,?,1,1,0,0,?,'[]',?,?,?,?)""",
                (*key, vol_idx, row["room_id"], row["anchor_uid"], row["recording_root"],
                 dst.name, str(dst), json.dumps(info), info[2], row["duration_sec"] or 2.0,
                 json.dumps(manifest, ensure_ascii=False), int(clean_sources), ts, ts, ts),
            )
            db.execute(
                """UPDATE segments SET volume_index=?,archive_state='published',file_path=?,
                   archive_path=?,archive_identity=?,updated_at=?
                   WHERE job_id=? AND segment_index=?""",
                (vol_idx, str(dst), str(dst), json.dumps(info), ts, row["job_id"], row["segment_index"]),
            )
            db.execute(
                "INSERT OR IGNORE INTO archive_times VALUES(?,?,?)",
                (row["job_id"], row["segment_index"], ts),
            )
        if clean_sources and raw.exists() and raw != dst and raw.samefile(dst):
            raw.unlink()
    if clean_sources:
        uncleaned = store.rows("SELECT * FROM simulator_volumes WHERE state='published' AND sources_cleaned=0")
        for vol in uncleaned:
            key = (vol["target_id"], vol["session_key"])
            touched.setdefault(key, None)
            for p in json.loads(vol["source_manifest"] or "[]"):
                seg = store.row("SELECT raw_path,terminal_path FROM segments WHERE job_id=? AND segment_index=?",
                                (p["job_id"], p["segment_index"]))
                if seg and seg["terminal_path"]:
                    rp = Path(seg["terminal_path"])
                    if rp.exists():
                        rp.unlink()
            with store.transaction() as db:
                db.execute(
                    "UPDATE simulator_volumes SET sources_cleaned=1,updated_at=? WHERE target_id=? AND session_key=? AND volume_index=?",
                    (ts, *key, vol["volume_index"]),
                )
    with store.transaction() as db:
        for key, close_reason in touched.items():
            session_ledger.invalidate_check(db, key)
            session_ledger.close_session(db, *key, close_reason, now=ts, merge_grace_sec=store.merge_grace_sec(), new_archive=True)


def test_opening_title_is_frozen_and_replay_and_reused_rooms_stay_separate(tmp_path):
    store = Store(tmp_path / "schedule.sqlite3")
    queries = DeferredQueries()
    scheduler = Scheduler(store, tmp_path, pool=SimpleNamespace(refresh=lambda: []), auto_scan=False,
                          query_executor=queries, clock=lambda: STARTED)
    try:
        target = store.add_target("live-a")
        a = add_job(store, target, room("复核时标题"), STARTED - 1)
        event = start_clip(store, a, 1, tmp_path / "a.mp4", STARTED)
        scheduler._session_titles()
        assert [(kind, raw) for kind, raw, _ in queries.calls] == [("title", "live-a")]
        queries.calls[-1][2].set_result(QueryResult(room("首片开录标题")))
        scheduler._session_titles()
        store.record_event(a, event, STARTED + 4, replay=True)
        assert current(store, target)["title"] == "首片开录标题"
        assert current(store, target)["started_at"] == STARTED
        finish_clip(store, a, 1, tmp_path / "a.mp4", STARTED + 5)
        finish_worker(store, a, STARTED + 6, code=20)
        assert current(store, target)["status"] == "recording"
        assert current(store, target)["close_reason"] is None
        # 同一房间内换实例的开录沿用本场资料。
        b = add_job(store, target, room("已改题"), STARTED + 7)
        start_clip(store, b, 1, tmp_path / "b.mp4", STARTED + 8)
        scheduler._session_titles()
        assert len(queries.calls) == 1
        finish_clip(store, b, 1, tmp_path / "b.mp4", STARTED + 9)
        finish_worker(store, b, STARTED + 10)
        old = current(store, target)["session_key"]
        observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED), STARTED + 11)
        observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED), STARTED + 13)
        assert current(store, target)["status"] == "only_record"
        # ADR 0025：同 room_id 未交单复播沿用原场次与已冻结标题；换新 room_id 才建立独立新场次。
        c = add_job(store, target, room(), STARTED + 14)
        start_clip(store, c, 1, tmp_path / "c.mp4", STARTED + 15)
        assert current(store, target)["session_key"] == old
        assert current(store, target)["title"] == "首片开录标题"
        finish_clip(store, c, 1, tmp_path / "c.mp4", STARTED + 16)
        finish_worker(store, c, STARTED + 17)
        observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED), STARTED + 18)
        observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED), STARTED + 30)
        d = add_job(store, target, room(number="1300"), STARTED + 31)
        start_clip(store, d, 1, tmp_path / "d.mp4", STARTED + 32)
        assert current(store, target)["session_key"] != old
        assert current(store, target)["title"] is None
    finally:
        scheduler.close()
        store.close()


@pytest.mark.parametrize("result, expected", [
    (QueryResult(room(" 收尾的标题 ")), "收尾的标题"),
    (QueryResult(room("另一场标题", "1300")), None),
    (QueryResult(room(" ")), None),
    (QueryResult(ResolvedRoom("live-a", RoomStatus.ENDED)), None),
])
def test_missing_title_falls_back_only_after_manual_close(tmp_path, result, expected):
    store = Store(tmp_path / "schedule.sqlite3")
    queries = DeferredQueries()
    stamp = [STARTED]
    scheduler = Scheduler(store, tmp_path, pool=SimpleNamespace(refresh=lambda: []), auto_scan=False,
                          query_executor=queries, clock=lambda: stamp[0])
    try:
        target = store.add_target("live-a")
        job = add_job(store, target, room(), STARTED - 1)
        path = tmp_path / "a.mp4"
        start_clip(store, job, 1, path, STARTED)
        scheduler._session_titles()
        store.request_stop(job, "manual_stop")
        finish_clip(store, job, 1, path, STARTED + 1)
        finish_worker(store, job, STARTED + 2)
        scheduler._session_titles()
        assert len(queries.calls) == 1
        stamp[0] += 31
        scheduler._session_titles()
        assert len(queries.calls) == 2
        queries.calls[-1][2].set_result(result)
        scheduler._session_titles()
        queries.calls[0][2].set_result(QueryResult(room("迟到的开录标题")))
        scheduler._session_titles()
        assert current(store, target)["title"] == expected
        assert store.row("SELECT trusted_status FROM targets WHERE id=?", (target,))["trusted_status"] == "live"
        assert len(queries.calls) == 2
    finally:
        scheduler.close()
        store.close()


@pytest.fixture
def delivery(tmp_path):
    store = Store(tmp_path / "schedule.sqlite3")
    target = store.add_target("live-a")
    store.save_posting_settings(target, True, BINDING)
    root = tmp_path / "recordings"
    platform = Platform()
    binding_settings(store.path.parent)

    def services(*, ledger=store, **options):
        runtime = SimpleNamespace(store=ledger, state="running", config=SimpleNamespace(data_dir=ledger.path.parent))
        uploads = SegmentUploads(runtime, platform.client, root)
        return uploads, SessionDeliveries(runtime, uploads,
                                         verify_media=lambda path: SimpleNamespace(is_valid=path.read_bytes() != b"broken",
                                                                                   reject_reason="损坏"), **options)

    yield store, target, root, platform, services
    store.close()


def close_recording(store, target, root, *, multipart=False, flag=None, identity="verified", broken=False,
                    unfinished=False, defer_archive=False):
    a = add_job(store, target, room(), STARTED - 1)
    directory = capture(store, a, root)
    path = directory / "part_000001.mp4"
    start_clip(store, a, 1, path, STARTED, identity)
    if flag:
        emit(store, a, "segment_quality_warning", STARTED, segment_index=1, flag=flag)
    if broken:
        path.write_bytes(b"broken")
    if not unfinished:
        finish_clip(store, a, 1, path, STARTED + 2, identity)
    if multipart:
        second = directory / "part_000002.mp4"
        start_clip(store, a, 2, second, STARTED + 2)
        finish_clip(store, a, 2, second, STARTED + 4)
        finish_worker(store, a, STARTED + 5, code=20)
        assert current(store, target)["status"] == "recording"
        b = add_job(store, target, room(), STARTED + 6)
        last = capture(store, b, root, first_media=STARTED + 7) / "part_000001.mp4"
        start_clip(store, b, 1, last, STARTED + 7)
        finish_clip(store, b, 1, last, STARTED + 9)
    else:
        b = a
    store.request_stop(b, "manual_stop")
    assert current(store, target)["status"] == "recording"
    finish_worker(store, b, STARTED + 10)
    if not defer_archive:
        publish_volumes(store, now=STARTED + 11)
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?", (target,))
    return a, b


@pytest.mark.parametrize("mode,expected,source", [
    ("lookup", "补查昵称", "同 UID 补查"), ("history", "测试主播", "同 UID 历史昵称"),
    ("missing", "9001", "主播 UID"), ("other", "9001", "主播 UID")])
def test_frozen_name_does_not_follow_other_anchor(delivery, mode, expected, source):
    store, target, root, platform, services = delivery
    queries = DeferredQueries()
    scheduler = Scheduler(store, root, pool=SimpleNamespace(refresh=lambda: []), auto_scan=False,
                          query_executor=queries, clock=lambda: STARTED+5)
    try:
        job = add_job(store, target, room(), STARTED-1)
        path = capture(store, job, root)/"part_000001.mp4"
        with store.transaction() as db:
            db.execute("UPDATE recording_admissions SET nickname=NULL WHERE job_id=?", (job,))
            if mode != "history":
                db.execute("DELETE FROM target_nickname_owners WHERE target_id=?", (target,))
        start_clip(store, job, 1, path, STARTED)
        finish_clip(store, job, 1, path, STARTED+2)
        store.request_stop(job, "manual_stop")
        finish_worker(store, job, STARTED+4)
        publish_volumes(store, now=STARTED+5)
        for attempt in range(2):
            scheduler._session_titles()
            future = queries.calls[-1][-1]
            assert not future.done()
            same = mode=="lookup" and attempt==1
            observed = ResolvedRoom("live-a", RoomStatus.LIVE, "1200", None, "补查昵称" if same else
                                    "其他主播" if mode=="other" else None, "9901" if mode=="other" else "9001")
            future.set_result(QueryResult(observed))
        scheduler._session_titles()
        _, service = services()
        asyncio.run(service.deliver(current(store, target)))
        original = store.row("SELECT frozen FROM deliveries")["frozen"]
        frozen = json.loads(original)
        assert frozen["nickname_source"] == source
        assert frozen["parameters"]["title"] == expected+"｜2026-11-20 20:09｜直播回放"
        assert frozen["parameters"]["tags"] == ["直播回放", expected]
        with store.transaction() as db:
            db.execute("UPDATE recording_admissions SET nickname='后来改名'")
        asyncio.run(service.deliver(current(store, target)))
        assert store.row("SELECT frozen FROM deliveries")["frozen"]==original and len(platform.tasks)==1
    finally:
        scheduler.close()


def test_retry_last_probe_reuses_nine_across_restart(delivery):
    store, target, root, platform, services = delivery
    job = add_job(store, target, room(), STARTED - 1)
    directory = capture(store, job, root)
    for i in range(1, 11):
        path = directory / f"part_{i:06d}.mp4"
        start_clip(store, job, i, path, STARTED + i*2)
        finish_clip(store, job, i, path, STARTED + i*2 + 2)
    store.request_stop(job, "manual_stop")
    finish_worker(store, job, STARTED + 23)
    publish_volumes(store, now=STARTED + 24)
    calls = []
    for n, delay in enumerate((0, 300, 350)):
        with closing(Store(store.path)) as ledger:
            uploads, service = services(ledger=ledger, clock=lambda: STARTED+100+delay)
            orig_sim = uploads.session_simulator_volume
            def flaky_vol(tid, skey, vol_idx, _orig=orig_sim):
                calls.append(f"{vol_idx:03d}.mp4")
                if vol_idx == 10 and n < 2:
                    raise TimeoutError("末片探测暂时超时")
                return _orig(tid, skey, vol_idx)
            uploads.session_simulator_volume = flaky_vol
            asyncio.run(service.deliver(current(ledger, target)))
            status = current(ledger, target)
            if n < 2:
                assert status["status"] == "checking" and status["retry_at"] > STARTED+100+delay
                assert ("5 分钟" in status["problem"]) == bool(n)
                assert not platform.tasks
            else:
                assert status["status"] == "pending", status
                asyncio.run(service.deliver(status))
    assert calls[-1] == "010.mp4" and calls.count("010.mp4") == 4
    assert len(platform.tasks) == 1
    failure = store.row("SELECT * FROM session_failures")
    assert failure["first_at"] == STARTED+100 and failure["recovered"] and failure["attempts"] == 2


@pytest.mark.parametrize("temporary", [False, True])
def test_four_blocked_sessions_leave_room_for_fifth(delivery, temporary):
    store, first, root, platform, services = delivery
    targets = [first]
    for i in range(1, 5):
        target = store.add_target(f"live-{i}")
        store.save_posting_settings(target, True, BINDING)
        targets.append(target)
    for i, target in enumerate(targets):
        stamp = STARTED + 10*i
        observed = ResolvedRoom("live-a" if i == 0 else f"live-{i}", RoomStatus.LIVE,
                                str(1200+i), None, "测试主播", str(9001+i))
        job = add_job(store, target, observed, stamp-1)
        path = capture(store, job, root, first_media=stamp) / "part_000001.mp4"
        start_clip(store, job, 1, path, stamp)
        finish_clip(store, job, 1, path, stamp+2)
        store.request_stop(job, "manual_stop")
        finish_worker(store, job, stamp+3)
        publish_volumes(store, now=stamp+4)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?", (target,))
            if not temporary and i < 4:
                db.execute("UPDATE posting_settings SET binding=? WHERE target_id=?",
                           (json.dumps(dict(BINDING, category_id=99)), target))
    uploads, service = services(clock=lambda: STARTED+500)
    orig_sim = uploads.session_simulator_volume
    def flaky_vol(tid, skey, vol_idx):
        if temporary and skey != "room:1204":
            raise TimeoutError("归档盘暂时不可用")
        return orig_sim(tid, skey, vol_idx)
    uploads.session_simulator_volume = flaky_vol
    batches = []
    class Turns:
        def is_set(self):
            return len(batches) >= 3
        async def wait(self):
            batches.append([current(store, target)["status"] for target in targets])
    asyncio.run(service.run(Turns()))
    assert batches[0] == (["checking" if temporary else "review"]*4 + ["checking"])
    assert [row[-1] for row in batches] == ["checking", "pending", "delivered"], batches
    assert len(platform.tasks) == 1
    for target in targets[:4]:
        row = current(store, target)
        if temporary:
            assert row["retry_at"] > STARTED+500 and "自动重试" in row["problem"]
        else:
            assert "原账号" in row["problem"]


@pytest.mark.parametrize("change",["retry","stop","account","replace","late_risk"])
def test_probe_timeout_rechecks_whole_session_before_freeze(delivery,change):
    store, target, root, platform, services = delivery
    a, b = close_recording(store,target,root,multipart=True)
    uploads, service = services(clock=lambda:STARTED+100)
    paths = [Path(r["file_path"]) for r in store.rows("SELECT * FROM simulator_volumes ORDER BY volume_index")]
    identities = [recording_archive.identity(p) for p in paths]
    orig_sim = uploads.session_simulator_volume
    uploads.session_simulator_volume = lambda tid, skey, v: (_ for _ in ()).throw(TimeoutError("媒体信息探测超时"))
    stale=current(store,target)
    assert not service.prepare(stale)
    item=current(store,target)
    assert item["status"]=="checking" and item["retry_at"]==STARTED+115
    assert not store.rows("SELECT * FROM deliveries")
    if change=="stop":
        store.save_posting_settings(target,False)
    if change=="account":
        store.save_posting_settings(target,True,BINDING | {"account":BINDING["account"] | {"id":"另一个账号"}})
    def inspect(tid, skey, vol_idx):
        if vol_idx == 3 and change == "replace":
            paths[0].rename(paths[0].with_suffix(".old"))
            paths[0].write_bytes(b"other")
        if vol_idx == 3 and change == "late_risk":
            emit(store,a,"segment_quality_warning",STARTED+122,segment_index=1,flag="identity_mismatch")
        return orig_sim(tid, skey, vol_idx)
    uploads.session_simulator_volume = inspect
    service.clock=lambda:STARTED+116
    if change=="retry":
        assert service.prepare(item)
        assert len(store.rows("SELECT * FROM deliveries"))==1
        assert len(store.rows("SELECT * FROM delivery_assets"))==3
        assert identities == [recording_archive.identity(p) for p in paths]
    elif change=="replace":
        # prepare() 去掉原地二次循环后，探测期间替换首片仍由发单前 preflight 拦截，绝不提交平台
        async def deliver_replaced():
            await service.deliver(stale)
            await service.deliver(current(store, target))
        asyncio.run(deliver_replaced())
        assert current(store, target)["status"] == "review"
        assert "已被替换" in (current(store, target)["problem"] or "")
        assert not platform.tasks
    else:
        assert not service.prepare(stale)
        assert not store.rows("SELECT * FROM deliveries")


@pytest.mark.parametrize("terminal", ["segment_aborted", "segment_finished"])
def test_room_switch_review_preserves_clip_and_blocks_posting(delivery, terminal):
    from src.orchestrator.queries import Queries
    from src.orchestrator.upload_platform import BridgeError

    store, target, root, platform, services = delivery
    job = add_job(store, target, room(), STARTED)
    directory = capture(store, job, root)
    for i in range(1, 15):
        path = directory / f"part_{i:06d}.mp4"
        start_clip(store, job, i, path, STARTED+i)
        finish_clip(store, job, i, path, STARTED+i+1)
    raw = directory / 'part_000015.mp4'
    raw.write_bytes(b'015: live room followed by home feed')
    before = recording_archive.identity(raw)
    fields = dict(segment_index=15, file_path=str(raw), generation_id=1)
    emit(store, job, 'segment_started', STARTED+15, **fields, room_identity_status='verified')
    emit(store, job, 'segment_quality_warning', STARTED+90, segment_index=15, generation_id=1,
         flag='identity_unconfirmed', position_kind='media', offset_sec=70.733)
    emit(store, job, terminal, STARTED+109, **fields, reason='runtime_left_live_page',
         duration_sec=93.7195, decoded_file=before, room_identity_status='unconfirmed')
    last = directory / 'part_000016.mp4'
    start_clip(store, job, 16, last, STARTED+122)
    finish_clip(store, job, 16, last, STARTED+126)
    assert raw.is_file()
    store.request_stop(job, "manual_stop")
    finish_worker(store, job, STARTED+130)
    publish_volumes(store, now=STARTED+131)
    session = current(store, target)
    folder = Path(session['recording_directory'])
    saved = folder/'待核对/015-待核对.mp4'
    assert recording_archive.identity(saved) == before and not raw.exists()
    assert not (folder/'015.mp4').exists() and (folder/'016.mp4').is_file()
    text = (folder/'待核对说明.txt').read_text('utf8')
    assert '第 015 片' in text and '离开直播页' in text and '01:10.733' in text
    assert '待核对/015-待核对.mp4' in text
    query = Queries(store, clock=lambda: STARTED+130)
    assert query.job(job)['finished_segment_count'] == 15
    assert query.overview()['today_finished_segments'] == 15
    assert query.listing('segments',dict(job_id=job,status='finished'))['total'] == 15
    assert [r['segment_index'] for r in query.listing('segments',dict(job_id=job,status='aborted'))['items']] == [15]
    assert query.segment(job,15)['status'] == 'aborted'
    assert query.segment(job,15)['file_path'] == str(saved)
    assert session['status'] == 'review' and session['arrangement_id'] is None
    uploads, service = services()
    with pytest.raises(BridgeError):
        uploads.current_simulator_volume(target, session['session_key'], 15)

    class OnePoll:
        done = False
        def is_set(self):
            return self.done
        async def wait(self):
            self.done = True

    asyncio.run(service.run(OnePoll()))
    assert not store.rows("SELECT id FROM deliveries") and not platform.tasks
    assert not (folder/'upload.yaml').exists()


@pytest.mark.parametrize('posting,missing,late', [(True, False, False), (True, True, True),
                                                (False, False, True), (False, True, False)])
def test_live_room_change_closes_old_session_independently(delivery, posting, missing, late):
    store, target, root, platform, services = delivery
    if not posting:
        store.save_posting_settings(target, False)
    scheduler = Scheduler(store, root, auto_scan=False, pool=SimpleNamespace(refresh=lambda: []),
                          query_executor=DeferredQueries(), process_probe=lambda _: 'absent')
    try:
        old = add_job(store, target, room(), STARTED-1)
        source = capture(store, old, root)/'part_000001.mp4'
        source.write_bytes(b'old')
        def session(job):
            return store.row("""SELECT s.* FROM recording_sessions s JOIN jobs j
                ON j.target_id=s.target_id AND j.session_key=s.session_key WHERE j.id=?""", (job,))
        if not late:
            start_clip(store, old, 1, source, STARTED)
        observe_room(store, target, room(number='1300'), STARTED+5)
        scheduler._reconcile_targets()
        assert store.row('SELECT status,stop_reason FROM jobs WHERE id=?', (old,)) == {
            'status':'stopping', 'stop_reason':'live_session_changed'}
        if late:
            assert session(old) is None
            packet = dict(event='segment_started', event_seq=1, event_id=old+':1', job_id=old, run_id='run_1_'+old,
                          timestamp=STARTED, segment_index=1, file_path=str(source), room_identity_status='verified')
            for _ in range(2):
                store.record_event(old, packet, STARTED+6, replay=True)
        assert session(old)['close_reason'] == 'live_session_changed'
        finish_clip(store, old, 1, source, STARTED+7)
        if missing:
            source.unlink()
        finish_worker(store, old, STARTED+8)
        assert session(old)['status'] in ('waiting_archive', 'merging')
        new = add_job(store, target, room(number='1300'), STARTED+10)
        other = capture(store, new, root, first_media=STARTED+11)/'part_000001.mp4'
        start_clip(store, new, 1, other, STARTED+11)
        finish_clip(store, new, 1, other, STARTED+13)
        publish_volumes(store, now=STARTED+14)
        prior = session(old)
        assert prior['status'] == ('review' if posting or missing else 'only_record')
        if posting:
            assert '未确认旧场下播' in prior['problem']
        if missing:
            assert '缺失' in prior['problem']
        assert prior['arrangement_id'] is None and not platform.tasks
        assert session(new)['status'] == 'recording' and session(new)['close_reason'] is None
        for stamp in (STARTED+20, STARTED+31):
            observe_room(store, target, ResolvedRoom('live-a', RoomStatus.ENDED, '1300'), stamp)
        scheduler._reconcile_targets()
        finish_worker(store, new, STARTED+32)
        assert session(new)['close_reason'] == 'anchor_offline'
        assert session(new)['status'] == ('waiting_merge' if posting else 'only_record')
        if posting:
            _, service = services(clock=lambda: STARTED + 400)
            service.advance_merge_windows()
            assert session(new)['status'] == 'checking'
            for _ in range(2):
                asyncio.run(service.deliver(session(new)))
            assert session(new)['status'] == 'delivered' and len(platform.tasks) == 1
        assert session(old) == prior
        assert [recording_archive.location(store, job, 1)['session_index'] for job in (old,new)] == [1,1]
    finally:
        scheduler.close()


def test_room_switch_waits_for_old_archive_retry_without_claiming_new_session(delivery):
    store, target, root, platform, _ = delivery
    old = add_job(store, target, room(), STARTED-1)
    source = capture(store, old, root)/'part_000001.mp4'
    start_clip(store, old, 1, source, STARTED)
    finish_clip(store, old, 1, source, STARTED+1)
    emit(store, old, 'worker_stopped', STARTED+2, exit_code=0)
    store.defer_archive(old, STARTED+3, 0, '', '暂时无法整理原盘')
    observe_room(store, target, room(number='1300'), STARTED+4)
    assert current(store, target)['status'] == 'waiting_archive'
    new = add_job(store, target, room(number='1300'), STARTED+5)
    assert new != old
    store.finish_worker(old, STARTED+6, 0)
    publish_volumes(store, now=STARTED+7)
    assert current(store, target)['status'] == 'review'
    assert '未确认旧场下播' in current(store, target)['problem'] and not platform.tasks
    assert store.row('SELECT status FROM jobs WHERE id=?', (new,))['status'] == 'starting'


@pytest.mark.parametrize('reason', ['manual_stop','anchor_offline'])
def test_switch_preserves_an_existing_close_reason(delivery, reason):
    store, target, root, _, _ = delivery
    old = add_job(store, target, room(), STARTED-1)
    source = capture(store, old, root)/'part_000001.mp4'
    start_clip(store, old, 1, source, STARTED)
    finish_clip(store, old, 1, source, STARTED+1)
    if reason == 'anchor_offline':
        for stamp in (STARTED+2, STARTED+13):
            observe_room(store, target, ResolvedRoom('live-a', RoomStatus.ENDED, '1200'), stamp)
    else:
        store.request_stop(old, reason)
    observe_room(store, target, room(number='1300'), STARTED+14)
    finish_worker(store, old, STARTED+15)
    publish_volumes(store, now=STARTED+16)
    prior = current(store, target)
    assert prior['close_reason'] == reason and prior['status'] == 'checking'


def test_late_opening_keeps_both_disk_failure_and_session_switch(delivery):
    store, target, root, _, _ = delivery
    old = add_job(store, target, room(), STARTED-1)
    source = capture(store, old, root)/'part_000001.mp4'
    store.request_stop(old, 'recording_root_unavailable')
    observe_room(store, target, room(number='1300'), STARTED+3)
    start_clip(store, old, 1, source, STARTED)
    assert store.row('SELECT stop_reason FROM jobs WHERE id=?',(old,))['stop_reason'] == 'recording_root_unavailable'
    assert current(store, target)['close_reason'] == 'live_session_changed'
    assert not store.rows('SELECT * FROM job_session_endings')


def test_terminal_without_opening_can_create_and_close_session_after_worker_exit(delivery):
    store, target, root, _, _ = delivery
    old = add_job(store, target, room(), STARTED-1)
    source = capture(store, old, root)/'part_000001.mp4'
    source.write_bytes(b'media')
    finish_clip(store, old, 1, source, STARTED+1)
    store.request_stop(old, 'manual_stop')
    finish_worker(store, old, STARTED+2)
    assert current(store, target) is None
    publish_volumes(store, now=STARTED+3)
    closed = current(store, target)
    assert closed['status'] == 'review' and '缺少有效开录时间' in closed['problem']
    assert closed['started_at'] == STARTED and Path(recording_archive.location(store, old, 1)['file_path']).is_file()


@pytest.mark.parametrize("reopen", [False, True], ids=["same-run", "reopen"])
@pytest.mark.parametrize("archive_state", ["pending", "published"])
def test_closing_waits_for_last_archive_before_automatic_submission(delivery, monkeypatch, reopen, archive_state):
    store, target, root, core, services = delivery
    _, job = close_recording(store, target, root, multipart=True, defer_archive=True)

    def last_clip(ledger):
        return ledger.row("SELECT * FROM segments WHERE job_id=? AND segment_index=1", (job,))

    raw = Path(last_clip(store)["terminal_path"])

    @asynccontextmanager
    async def background(ledger):
        uploads, service = services(ledger=ledger)
        stop = asyncio.Event()
        loop = asyncio.create_task(service.run(stop))
        try:
            yield uploads
        finally:
            stop.set()
            await loop

    async def verify_delivery(ledger, uploads):
        publish_volumes(ledger, now=STARTED+20, clean_sources=True)
        assert last_clip(ledger)["archive_state"] == "published" and not raw.exists()
        assert current(ledger, target)["status"] == "checking"
        async with asyncio.timeout(8):
            while current(ledger, target)["status"] != "delivered":
                await asyncio.sleep(.02)
        arrangement = current(ledger, target)["arrangement_id"]
        saved = uploads.store.get(arrangement)
        manifest = yaml.safe_load(Path(saved["manifest_path"]).read_bytes())
        assert [v["path"] for v in manifest["assets"]["videos"]] == ["001.mp4", "002.mp4", "003.mp4"]
        assert manifest["upload_units"][0]["videos"] == ["p1", "p2", "p3"]
        for _ in range(2):
            publish_volumes(ledger, now=STARTED+21, clean_sources=True)
            assert (await uploads.drive(arrangement, replay=True))["task_id"] == saved["task_id"]
        assert current(ledger, target)["arrangement_id"] == arrangement
        assert len(core.tasks) == 1
        _, receipt = next(iter(core.tasks.values()))
        assert receipt["task_ids"] == [saved["task_id"]]
        assert sum(method == "POST" for method, *_ in core.trace) == 1

    async def scenario():
        async with background(store) as uploads:
            if archive_state == "published":
                publish_volumes(store, now=STARTED+15, clean_sources=False)
                assert Path(last_clip(store)["file_path"]).samefile(raw)
                assert store.row("SELECT sources_cleaned FROM simulator_volumes WHERE volume_index=3")["sources_cleaned"] == 0
            await asyncio.sleep(.6)
            waiting = current(store, target)
            assert waiting["status"] in ("waiting_archive", "merging") and waiting["binding"], waiting
            assert waiting["arrangement_id"] is None
            assert not list(root.rglob("upload.yaml")) and not core.tasks
            if not reopen:
                await verify_delivery(store, uploads)
        if reopen:
            store.close()
            with closing(Store(store.path)) as ledger:
                async with background(ledger) as uploads:
                    await verify_delivery(ledger, uploads)

    asyncio.run(scenario())


@pytest.mark.parametrize("multipart", [False, True])
def test_order_only_includes_session_and_overlay_keeps_parts(delivery, multipart):
    store, target, root, core, services = delivery
    a, b = close_recording(store, target, root, multipart=multipart, flag="overlay_panel")
    neighbor = root / "neighbor" / "000001.mp4"
    neighbor.parent.mkdir()
    neighbor.write_bytes(b"adjacent stream")

    async def scenario():
        uploads, service = services()
        await service.deliver(current(store, target))
        await service.deliver(current(store, target))
        session = current(store, target)
        assert session["status"] == "delivered"
        row = uploads.store.get(session["arrangement_id"])
        assert row["task_id"]
        path = Path(row["manifest_path"])
        assert path == Path(session["recording_directory"]) / "upload.yaml"
        manifest = yaml.safe_load(path.read_bytes())
        paths = ["001.mp4", "002.mp4", "003.mp4"] if multipart else ["001.mp4"]
        assert [video["path"] for video in manifest["assets"]["videos"]] == paths
        assert manifest["upload_units"][0]["mode"] == ("multipart" if multipart else "independent")
        assert manifest["work"]["title"] == "测试主播｜2026-11-20 20:09｜直播回放"
        skey = session["session_key"]
        vols = [(target, skey, i) for i in (range(1, 4) if multipart else [1])]
        records = uploads.store.for_simulator_volumes(vols)
        assert {item["task_id"] for item in records} == {row["task_id"]}
        assert len(records) == len(vols)
        assert all((path.parent / name).is_file() for name in paths)
        assert neighbor.read_bytes() == b"adjacent stream"
        assert len(core.tasks) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("clip, reason", [
    ({"unfinished": True}, "未正常封口"),
    ({"flag": "identity_mismatch"}, "录错房"),
    ({"identity": "unconfirmed"}, "身份未核实"),
    ({"broken": True}, "损坏"),
])
def test_bad_clip_keeps_original_and_never_creates_arrangement(delivery, clip, reason):
    store, target, root, core, services = delivery
    close_recording(store, target, root, **clip)
    _, service = services()
    if current(store, target)["status"] == "checking":
        asyncio.run(service.deliver(current(store, target)))
    session = current(store, target)
    assert session["status"] == "review" and reason in session["problem"]
    assert not core.trace and len(list(root.rglob("*.mp4"))) == 1


@pytest.mark.parametrize("when", ["before_creation", "before_send", "in_flight"])
def test_disabling_posting_stops_sends_and_tracks_in_flight_order(delivery, when):
    store, target, root, core, services = delivery
    a, _ = close_recording(store, target, root, multipart=when == "in_flight")

    async def disable(request=None):
        store.save_posting_settings(target, False)
        if when == "in_flight":
            raise httpx.ReadError("提交回包中断", request=request)

    async def scenario():
        uploads, service = services()
        if when == "before_creation":
            await disable()
            assert current(store, target)["status"] == "only_record"
            assert current(store, target)["arrangement_id"] is None
        else:
            await service.deliver(current(store, target))
            if when == "before_send":
                await disable()
            else:
                core.after_accept = disable
        if current(store, target)["status"] == "pending":
            await service.deliver(current(store, target))
        uploads, service = services()
        if current(store, target)["status"] == "pending":
            await service.deliver(current(store, target))
        saved = current(store, target)
        if when == "in_flight":
            assert saved["status"] == "delivered"
            assert len(core.tasks) == 1 and any(step[0] == "GET" for step in core.trace)
        else:
            assert saved["status"] == ("review" if when == "before_send" else "only_record") and not core.tasks
            if when == "before_creation":
                assert saved["arrangement_id"] is None and not list(root.rglob("upload.yaml"))
            if when == "before_send":
                assert saved["problem"] == "原单已取消，未发出，请人工核对"
            else:
                assert (await uploads.context(target, saved["session_key"], 1))["accounts"]
        assert sum(step[0] == "POST" for step in core.trace) == int(when == "in_flight")
        store.save_posting_settings(target, True, BINDING)
        assert current(store, target)["status"] == ("checking" if when == "before_creation" else saved["status"])
        if when == "before_send":
            assert uploads.store.get(saved["arrangement_id"])["stopped"]
            assert len(core.tasks) == 0

    asyncio.run(scenario())


@pytest.mark.parametrize("replace", [True, False])
def test_switch_during_media_check_rejects_late_result(delivery, replace):
    store, target, root, core, services = delivery
    close_recording(store, target, root)
    uploads, service = services()
    old = current(store, target)
    preview = store.posting_preview(target)
    other = BINDING | {"account": ACCOUNT | {"id": "B"}} if replace else BINDING
    orig_sim = uploads.session_simulator_volume
    def change(tid, skey, vol_idx):
        store.save_posting_settings(target, False)
        store.save_posting_settings(target, True, other)
        return orig_sim(tid, skey, vol_idx)
    uploads.session_simulator_volume = change
    asyncio.run(service.deliver(old))
    assert not store.rows("SELECT * FROM deliveries")
    assert json.loads(current(store, target)["binding"]) == (other | {"media_source": "simulator"})
    observe_room(store, target, room(number="1300"), STARTED+500)
    from src.orchestrator.storage import ControlError
    with pytest.raises(ControlError, match="重新确认"):
        store.save_posting_settings(target, True, other, preview=preview)


def test_manual_confirm_after_session_freeze_links_original_task(delivery):
    store, target, root, core, services = delivery
    a, _ = close_recording(store, target, root)

    async def scenario():
        uploads, service = services()
        skey = current(store, target)["session_key"]
        preview = await uploads.preview(target, skey, 1, DEPLOYMENT, ACCOUNT, FIELDS)
        await service.deliver(current(store, target))
        await service.deliver(current(store, target))
        session = current(store, target)
        assert session["status"] == "delivered"
        manual = await uploads.confirm(preview["ticket"], True)
        assert manual["task_id"] == uploads.store.get(session["arrangement_id"])["task_id"]
        assert len([step for step in core.trace if step[0] == "POST"]) == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("disable", [False, True])
def test_missing_submit_only_queries_original_request(delivery, disable):
    store, target, root, core, services = delivery
    close_recording(store, target, root, multipart=True)

    async def scenario():
        uploads, service = services()
        await service.deliver(current(store, target))
        async def fail_before_accept(request):
            raise httpx.ConnectError("未知提交结果", request=request)

        core.on_submit = fail_before_accept
        await service.deliver(current(store, target))
        assert not core.tasks
        if disable:
            store.save_posting_settings(target, False)
        core.on_submit = None
        uploads, service = services()
        await service.deliver(current(store, target))
        assert any(step[0] == "GET" for step in core.trace)
        replays = [step for step in core.trace if step[0] == "POST"]
        saved = current(store, target)
        assert len(replays) == 1 and not core.tasks
        assert "暂未查到原任务" in saved["problem"] and saved["status"] == "review"

    asyncio.run(scenario())


def test_automatic_delivery_finds_concurrent_identical_manual_order(delivery):
    store, target, root, core, services = delivery
    a, _ = close_recording(store, target, root)

    async def scenario():
        uploads, service = services()
        skey = current(store, target)["session_key"]
        dialog = await uploads.preview(target, skey, 1, DEPLOYMENT, ACCOUNT, FIELDS)
        started, release = asyncio.Event(), asyncio.Event()

        async def block_receipt(request):
            started.set()
            await release.wait()

        core.after_accept = block_receipt
        manual = asyncio.create_task(uploads.confirm(dialog["ticket"], True))
        try:
            await asyncio.wait_for(started.wait(), 5)
            await service.deliver(current(store, target))
            saved = current(store, target)
            assert saved["status"] == "pending" and saved["arrangement_id"]
        finally:
            release.set()
        manual_result = await manual
        await service.deliver(current(store, target))
        saved = current(store, target)
        assert manual_result["task_id"] == uploads.store.get(saved["arrangement_id"])["task_id"]
        assert len(core.tasks) == 1 and len([step for step in core.trace if step[0] == "POST"]) == 1

    asyncio.run(scenario())


@pytest.mark.skipif(os.name != "nt", reason="验证 Windows 共享冲突")
@pytest.mark.parametrize("locked", ["before_freeze", "last_clip", "manifest"])
def test_exclusive_file_holder_defers_only_current_step(delivery, locked):
    store, target, root, platform, services = delivery
    close_recording(store, target, root, multipart=True)
    _, service = services()
    last = Path(store.row("SELECT file_path FROM segments WHERE session_index=3")["file_path"])
    original = None
    if locked != "before_freeze":
        asyncio.run(service.deliver(current(store,target)))
        original = store.row("SELECT * FROM deliveries")
        assert original and not original["sent"] and not original["rejected"]
    path = Path(original["manifest_path"]) if locked == "manifest" else last
    program = """
import ctypes,sys
from ctypes import wintypes as w
open_file=ctypes.WinDLL("kernel32",use_last_error=True).CreateFileW
open_file.argtypes=[w.LPCWSTR,w.DWORD,w.DWORD,w.LPVOID,w.DWORD,w.DWORD,w.HANDLE]
open_file.restype=w.HANDLE
handle=open_file(sys.argv[1],0x80000000,0,None,3,0,None)
if handle==w.HANDLE(-1).value:
    raise ctypes.WinError(ctypes.get_last_error())
print("locked",flush=True)
sys.stdin.readline()
"""
    with subprocess.Popen([sys.executable, "-B","-c",program,str(path)],stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE) as holder:
        try:
            assert holder.stdout.readline().strip()==b"locked"
            with pytest.raises(PermissionError):
                path.read_bytes()
            asyncio.run(service.deliver(current(store,target)))
            stalled=current(store,target)
            assert "自动重试" in stalled["problem"] and stalled["retry_at"]>0, stalled
            assert stalled["status"]==("pending" if original else "checking")
            assert not store.rows("SELECT * FROM deliveries WHERE sent OR rejected") and not platform.tasks
        finally:
            holder.communicate(b"release\n",timeout=8)
    with closing(Store(store.path)) as ledger:
        _, restored=services(ledger=ledger,clock=lambda:stalled["retry_at"]+1)
        for _ in range(1 if original else 2):
            asyncio.run(restored.deliver(current(ledger,target)))
        final=ledger.row("SELECT * FROM deliveries")
        assert current(ledger,target)["status"]=="delivered" and len(platform.tasks)==1
        assert len(ledger.rows("SELECT * FROM deliveries"))==1
        if original:
            assert all(original[k]==final[k] for k in ("work_id","request_key","frozen","config_version"))


@pytest.mark.parametrize("file_written", [False, True])
def test_frozen_manifest_resumes_with_original_work_and_colon_session(delivery, monkeypatch, file_written):
    store, target, root, platform, services = delivery
    close_recording(store, target, root, multipart=True)
    session = current(store, target)
    assert ":" in session["session_key"]
    platform.available = False

    class Interrupted(BaseException):
        pass

    async def scenario():
        uploads, service = services()
        await service.deliver(session)
        assert current(store,target)["status"] == "checking"
        assert not store.rows("SELECT * FROM deliveries") and not list(root.rglob("upload.yaml"))
        platform.available = True
        with monkeypatch.context() as patch:
            if file_written:
                patch.setattr(uploads.store, "save_session_manifest", lambda *_: interrupt())
            else:
                patch.setattr(service, "write_manifest", lambda *_: interrupt())
            with pytest.raises(Interrupted):
                await service.deliver(session)
        saved = current(store, target)
        original = uploads.store.get(saved["arrangement_id"])
        platform.available = False
        path = Path(saved["recording_directory"]) / "upload.yaml"
        assert path.is_file() == file_written
        content = path.read_bytes() if file_written else None
        uploads, service = services()
        await service.deliver(saved)
        await service.deliver(current(store, target))
        record = uploads.store.get(saved["arrangement_id"])
        assert record["work_id"] == original["work_id"]
        assert str(path) == record["manifest_path"]
        assert content is None or path.read_bytes() == content
        assert current(store, target)["status"] == "pending" and not platform.tasks

    def interrupt():
        raise Interrupted

    asyncio.run(scenario())


def test_partial_overlap_points_to_conflicting_clip(delivery):
    store, target, root, platform, services = delivery
    a, _ = close_recording(store, target, root, multipart=True)

    async def scenario():
        uploads, service = services()
        skey = current(store, target)["session_key"]
        preview = await uploads.preview(target, skey, 1, DEPLOYMENT, ACCOUNT, FIELDS)
        result = await uploads.confirm(preview["ticket"], True)
        assert result["task_id"]
        await service.deliver(current(store, target))
        saved = current(store, target)
        assert saved["status"] == "review"
        assert "模拟器第 1 卷" in saved["problem"]
        assert len(platform.tasks) == 1

    asyncio.run(scenario())


def test_prepare_checks_each_clip_once_without_redundant_second_pass(delivery, monkeypatch):
    store, target, root, platform, services = delivery
    close_recording(store, target, root, multipart=True)
    uploads, service = services()
    calls = []
    original = uploads.session_simulator_volume

    def counted(tid, skey, vol_idx):
        calls.append((tid, skey, vol_idx))
        return original(tid, skey, vol_idx)

    monkeypatch.setattr(uploads, "session_simulator_volume", counted)

    async def scenario():
        await service.deliver(current(store, target))
        assert len(calls) == 3
        await service.deliver(current(store, target))

    asyncio.run(scenario())
    assert current(store, target)["status"] == "delivered" and len(platform.tasks) == 1


def test_session_submission_sets_assets_verified(delivery):
    store, target, root, platform, services = delivery
    close_recording(store, target, root)
    _, service = services()

    async def scenario():
        # 新生成整场自动投稿请求携带 assets_verified=True，且不改写 upload.yaml 内容
        await service.deliver(current(store, target))
        await service.deliver(current(store, target))
        posts = [item for item in platform.trace if item[0] == "POST"]
        assert len(posts) == 1
        _, _, body = posts[0]
        assert body["assets_verified"] is True
        manifest = yaml.safe_load(Path(body["manifest_path"]).read_bytes())
        assert "assets_verified" not in manifest
        assert current(store, target)["status"] == "delivered"

    asyncio.run(scenario())


def test_session_submission_replays_legacy_request_without_assets_verified(delivery):
    store, target, root, platform, services = delivery
    close_recording(store, target, root)
    uploads, service = services()

    async def replay_legacy():
        # 先准备冻结清单，再模拟升级前已落库的不含 assets_verified 的旧请求
        await service.deliver(current(store, target))
        session = current(store, target)
        row = uploads.store.get(session["arrangement_id"])
        legacy_request = json.loads(row["request"])
        legacy_request.pop("assets_verified", None)
        with store.transaction() as db:
            db.execute("UPDATE deliveries SET request=? WHERE id=?",
                       (json.dumps(legacy_request, ensure_ascii=False), row["id"]))
        # 平台侧已按原旧请求落单，重放同 Idempotency-Key 时保持原请求体不触发 409
        platform.tasks[row["request_key"]] = (
            legacy_request,
            {"work_id": row["work_id"], "task_ids": ["00000000-0000-4000-8000-000000000001"],
             "status": "accepted", "config_version": row["config_version"]},
        )
        await service.deliver(current(store, target))
        posts = [item for item in platform.trace if item[0] == "POST"]
        assert len(posts) == 1
        assert "assets_verified" not in posts[0][2]
        assert current(store, target)["status"] == "delivered"

    asyncio.run(replay_legacy())


def test_frozen_session_prefills_description_with_room_title(tmp_path):
    """整场自动投稿冻结参数时，简介默认带入本场直播间标题，无标题时留空。"""
    from src.orchestrator.session_deliveries import frozen_session

    store = Store(tmp_path / "schedule.sqlite3")
    try:
        target = store.add_target("live-a")
        with store.read_snapshot() as db:
            with_title = frozen_session(
                db,
                {
                    "target_id": target,
                    "session_key": "room:1200",
                    "anchor_uid": "9001",
                    "nickname": "测试主播",
                    "title": "  今晚唱歌聊会天  ",
                    "started_at": STARTED,
                    "recording_root": str(tmp_path),
                    "recording_directory": str(tmp_path / "rec"),
                },
                BINDING,
                [],
                {},
            )
            no_title = frozen_session(
                db,
                {
                    "target_id": target,
                    "session_key": "room:1201",
                    "anchor_uid": "9001",
                    "nickname": "测试主播",
                    "title": None,
                    "started_at": STARTED,
                    "recording_root": str(tmp_path),
                    "recording_directory": str(tmp_path / "rec2"),
                },
                BINDING,
                [],
                {},
            )
        assert with_title["parameters"]["description"] == "今晚唱歌聊会天"
        assert "今晚唱歌聊会天" in with_title["parameters"]["title"]
        assert no_title["parameters"]["description"] == ""
    finally:
        store.close()

