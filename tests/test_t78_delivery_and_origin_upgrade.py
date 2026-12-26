"""T78 高阶回归：抢占续录的 B 站与百度网盘交付核对、原始流纯游客化与录中自动升档。"""
import asyncio
from dataclasses import replace
from pathlib import Path
import shutil
import time

import httpx
import pytest

from console_helpers import observe_room
from src.companion.account_gate import AccountGate
from src.companion.credentials import CredentialStore
from src.mvp.room_resolver import RoomStatus
from src.orchestrator import baidu_ledger as cloud, recording_archive, session_ledger
from src.origin_stream import ledger as origin_ledger
from src.origin_stream.manager import OriginStreamManager
from src.origin_stream.recorder import MediaHTTP, Recorder
from test_baidu_deliveries import BIND, advance, case
from test_media_queue import step
from test_origin_stream_finalizer import media
from test_session_deliveries import STARTED, add_job, capture, emit, finish_worker, room


def _record_one_clean_clip(c, valid_media, *, stop_reason, stamp, end_room=False):
    """通过真实交接、验片与归档产出 1 片正式成片，然后平滑退出任务。"""
    job_id = add_job(c.store, c.target, room(), stamp)
    path = capture(c.store, job_id, c.root, first_media=stamp + 2) / "part_000001.mp4"
    shutil.copyfile(valid_media, path)
    fields = dict(
        segment_index=1,
        file_path=str(path),
        generation_id=1,
        room_identity_status="verified",
        playback_started_at=stamp + 2,
    )
    emit(c.store, job_id, "segment_started", stamp + 2, **fields)
    emit(
        c.store,
        job_id,
        "segment_handed_off",
        stamp + 3,
        **fields,
        start_identity={"room_identity_status": "verified"},
        closed=True,
        source_identity=recording_archive.identity(path),
        is_final=True,
    )
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason=? WHERE id=?", (stop_reason, job_id))
    if end_room:
        for t in (stamp + 10, stamp + 20):
            assert observe_room(c.store, c.target, replace(room(), status=RoomStatus.ENDED), t)
    finish_worker(c.store, job_id, stamp + 21)
    for delta in (22, 24, 25):
        step(c.store, job_id, 1, stamp + delta)
    if end_room:
        from src.orchestrator import simulator_volumes
        mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: stamp + 26)
        while mgr.step_once():
            pass
    return job_id


@pytest.mark.asyncio
async def test_preempted_resumed_to_natural_end_auto_delivers(case, valid_media):
    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.store.save_posting_settings(c.target, True, {"account_id": "acc1", "tid": 17})
    cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=False, include_companion=False))
    assert observe_room(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    # job1 正常录 1 片后被抢占平滑封口退出
    _record_one_clean_clip(c, valid_media, stop_reason="preempted", stamp=STARTED + 1)

    # job2 换机续录 1 片后自然下播
    _record_one_clean_clip(c, valid_media, stop_reason="anchor_offline", stamp=STARTED + 40, end_room=True)

    # B 站自动投稿核对无问题，进入 checking；同参数两段自动合卷为 1 卷（source_count=2）
    session = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    assert session["status"] == "checking", session
    with c.store.read_snapshot() as db:
        clips, problem = session_ledger.gather_evidence(db, session, posting=True)
        assert problem is None and len(clips) == 1 and clips[0]["source_count"] == 2
        b_clips, b_problem = session_ledger.gather_evidence(db, session, posting=False)
        assert b_problem is None and len(b_clips) == 1 and b_clips[0]["source_count"] == 2

    # 百度网盘也正常自动准备并派发上传
    c.now = (c.row()["due"] or STARTED + 70) + 1
    await advance(c, "prepared")
    await advance(c, "tracking")


@pytest.mark.asyncio
async def test_preempted_without_resume_goes_to_review(case, valid_media):
    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.store.save_posting_settings(c.target, True, {"account_id": "acc1", "tid": 17})
    cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=False, include_companion=False))
    assert observe_room(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    # job1 录完 1 片后被抢占停录，随后一直没排到机子直到自然下播
    _record_one_clean_clip(c, valid_media, stop_reason="preempted", stamp=STARTED + 1)
    # 排队的后继任务直到自然下播都未启动，被下播取消
    pending_job = c.store.create_pending(c.target, STARTED + 30)
    assert pending_job
    c.store.request_stop(pending_job, "anchor_offline")
    for stamp in (STARTED + 50, STARTED + 60):
        assert observe_room(c.store, c.target, replace(room(), status=RoomStatus.ENDED), stamp)
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: STARTED + 61)
    while mgr.step_once():
        pass

    session = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    assert session["status"] == "review", session
    assert "未续录至自然下播" in (session["problem"] or "")

    c.now = (c.row()["due"] or STARTED + 60) + 1
    await advance(c, "review")
    assert "未续录至自然下播" in (c.row()["reason"] or "")


def test_origin_stream_removes_credential_borrowing_api():
    assert not hasattr(AccountGate, "http_get_stream_enter")
    assert not hasattr(CredentialStore, "peek_active_readonly")


@pytest.mark.asyncio
async def test_origin_stream_mid_recording_upgrade_and_cooldown(case, media, monkeypatch):
    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(c.root))
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=0 WHERE id=?", (c.target,))
    origin_ledger.configure(c.store, c.target, enabled=True, min_tier=4, max_tier=5, now=STARTED)

    flv_bytes = (media / "base.flv").read_bytes()
    low_cand = dict(protocol="flv", tier=3, resolution="720p", url="https://cdn.invalid/low.flv")
    high_fail = dict(protocol="flv", tier=5, resolution="origin", url="https://cdn.invalid/origin_fail.flv")
    high_ok = dict(protocol="flv", tier=4, resolution="1080p", url="https://cdn.invalid/1080p.flv")

    # 1) 起播游客只返回 720P（低于下限，按宁滥勿缺保底先录）
    now_wall = time.time()
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=[low_cand]), now_wall)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    clock = [100.0]
    requested_urls = []
    upgrade_triggered = False
    upgraded_to_1080 = asyncio.Event()
    high_fail_hits = 0

    # 把完整 FLV 重复扩展到超过 aiter_raw(128 KiB) 的块缓冲，确保流不断开也能立刻送达 Recorder
    tail_probe = flv_bytes[13:]  # FLV 9 字节头 + 4 字节 prev_tag_size 之后的纯 tag 字节
    repeat = max(1, (140 * 1024) // max(1, len(tail_probe)) + 1)
    first_chunk = flv_bytes + tail_probe * repeat
    next_chunk = tail_probe * repeat

    class ChunkedStream(httpx.AsyncByteStream):
        def __init__(self, url):
            self.url = url

        async def __aiter__(self):
            nonlocal upgrade_triggered
            yield first_chunk
            clock[0] += 12.0
            if self.url.endswith("low.flv") and not upgrade_triggered:
                upgrade_triggered = True
                # 常规免费游客查房刷出了 5 档（故意 404 测冷却）和 4 档（正常可拉）
                observe_room(
                    c.store,
                    c.target,
                    replace(room(), stream_candidates=[high_fail, high_ok, low_cand]),
                    time.time() + 1,
                )
                yield next_chunk
                await asyncio.Future()
            if self.url.endswith("1080p.flv"):
                # 持续产出媒体，验证 120 秒冷却期内不会再去撞失败的 5 档
                for idx in range(3):
                    clock[0] += 15.0
                    observe_room(
                        c.store,
                        c.target,
                        replace(room(), stream_candidates=[high_fail, high_ok, low_cand]),
                        time.time() + 2 + idx,
                    )
                    yield next_chunk
                    await asyncio.sleep(0.02)
                upgraded_to_1080.set()
                await asyncio.Future()

    async def handler(request):
        nonlocal high_fail_hits
        url = str(request.url)
        requested_urls.append(url)
        assert "Cookie" not in request.headers
        if url.endswith("origin_fail.flv"):
            high_fail_hits += 1
            return httpx.Response(404)
        return httpx.Response(200, stream=ChunkedStream(url))

    async def fake_sleep(sec):
        clock[0] += sec
        await asyncio.sleep(0)

    def build_recorder(store, session, live_fn, refresh_fn, bind_fn, defer_fn, *, peek=None):
        http = MediaHTTP()
        http.transport = httpx.MockTransport(handler)
        return Recorder(
            store,
            session,
            live_fn,
            refresh_fn,
            bind_fn,
            defer_fn,
            peek=peek,
            http=http,
            sleep=fake_sleep,
            clock=lambda: clock[0],
            upgrade_check_sec=1.0,
            upgrade_stable_sec=5.0,
            upgrade_cooldown_sec=120.0,
        )

    manager = OriginStreamManager(c.runtime, recorder=build_recorder)
    task = asyncio.create_task(manager.run(c.stop))
    try:
        await asyncio.wait_for(upgraded_to_1080.wait(), 15)
        await asyncio.sleep(0.1)
        sess = c.store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)
        assert sess["actual_tier"] == 4
        assert sess["reconnect_count"] == 0
        # 5 档尝试一次失败后进入 120 秒冷却，后续多次查房刷出也不会重复撞击
        assert high_fail_hits == 1
        assert requested_urls[:3] == [low_cand["url"], high_fail["url"], high_ok["url"]]
        # 旧 720P 源段已被正常平滑封口（state='ready' 或已入卷），无 failed
        parts = c.store.rows("SELECT state,run_seq FROM origin_stream_segments WHERE target_id=? AND session_key=? ORDER BY run_seq", key)
        assert len(parts) >= 2 and all(p["state"] != "failed" for p in parts)
    finally:
        c.stop.set()
        await asyncio.wait_for(task, 15)


def test_preempt_empty_cancel_crashed_preempt_and_prior_round_unresumed(case, valid_media):
    """覆盖抢占交付的 3 个审查边界：未起进程空取消放行、异常退出拦截、多轮前轮抢占未续拦截。"""
    from src.orchestrator import baidu_evidence
    from src.orchestrator.upload_platform import BridgeError

    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.store.save_posting_settings(c.target, True, {"account_id": "acc1", "tid": 17})
    cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=False, include_companion=False))
    assert observe_room(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    # 1) 启动前就被抢占取消的空任务（EMPTY_CANCEL）不误拦同轮正常续录
    with c.store.transaction() as db:
        db.execute(
            """INSERT INTO jobs(id,target_id,session_key,room_id,status,stop_reason,created_at,ended_at)
               VALUES('j-empty',?,?,'1200','cancelled','preempted',?,?)""",
            (c.target, key[1], STARTED + 1, STARTED + 2),
        )
    j_ok = _record_one_clean_clip(c, valid_media, stop_reason="anchor_offline", stamp=STARTED + 10, end_room=True)
    sess = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    with c.store.read_snapshot() as db:
        clips_bili, prob_bili = session_ledger.gather_evidence(db, sess, posting=True)
    assert prob_bili is None and len(clips_bili) == 1
    assert len(baidu_evidence.inspect(c.store, c.row(), STARTED + 50)["videos"]) == 1

    # 2) 前轮抢占未续录 -> 自然下播 -> 同 room 复播后轮自然下播：B 站与网盘均须转人工核对
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='preempted' WHERE id=?", (j_ok,))
        session_ledger.reopen(db, key, STARTED + 80, scan=30)
    assert observe_room(c.store, c.target, room(), STARTED + 81)
    _record_one_clean_clip(c, valid_media, stop_reason="anchor_offline", stamp=STARTED + 85, end_room=True)
    sess2 = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    with c.store.read_snapshot() as db:
        _, prob_bili2 = session_ledger.gather_evidence(db, sess2, posting=True)
    assert prob_bili2 and "未续录至自然下播" in prob_bili2
    with pytest.raises(BridgeError, match="未续录至自然下播"):
        baidu_evidence.inspect(c.store, c.row(), STARTED + 130)

    # 3) B 站也须拦截 exit_code!=0 的异常退出抢占任务
    with c.store.transaction() as db:
        db.execute("DELETE FROM session_reopens WHERE target_id=? AND session_key=?", key)
        db.execute("UPDATE jobs SET exit_code=1 WHERE id=?", (j_ok,))
    with c.store.read_snapshot() as db:
        _, prob_crash = session_ledger.gather_evidence(db, sess2, posting=True)
    assert prob_crash and "抢占或换机停录异常退出" in prob_crash


@pytest.mark.asyncio
async def test_origin_stream_upgrade_on_tier_raise_and_clean_stop_on_session_close(case, media, monkeypatch):
    """用户录中调高期望区间立即触发升档；会话关闭时 peek 返回 None 平滑退出且不增加重连计数。"""
    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(c.root))
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=0 WHERE id=?", (c.target,))
    origin_ledger.configure(c.store, c.target, enabled=True, min_tier=3, max_tier=3, now=STARTED)

    cand3 = dict(tier=3, protocol="flv", url="https://cdn.example/t3.flv", resolution="1280x720")
    cand4 = dict(tier=4, protocol="flv", url="https://cdn.example/t4.flv", resolution="1920x1080")
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=[cand4, cand3]), time.time())
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    flv_bytes = (media / "base.flv").read_bytes()
    tail_probe = flv_bytes[13:]
    repeat = max(1, (140 * 1024) // max(1, len(tail_probe)) + 1)
    first_chunk = flv_bytes + tail_probe * repeat
    next_chunk = tail_probe * repeat

    clock = [1000.0]
    saw_t4 = asyncio.Event()
    raised = False

    class ChunkedStream(httpx.AsyncByteStream):
        def __init__(self, url):
            self.url = url

        async def __aiter__(self):
            nonlocal raised
            yield first_chunk
            clock[0] += 12.0
            if self.url.endswith("t3.flv") and not raised:
                raised = True
                # 不更新查房缓存时间，仅调高区间至 4~5，应通过 peek_candidates 同步配置并触发升档
                with c.store.transaction() as db:
                    db.execute("UPDATE origin_stream_settings SET min_tier=4, max_tier=5 WHERE target_id=?", (c.target,))
                yield next_chunk
                await asyncio.Future()
            if self.url.endswith("t4.flv"):
                saw_t4.set()
                # 关闭原始流会话，验证 peek_candidates 返回 None 后平滑退出且 reconnect_count=0
                with c.store.transaction() as db:
                    db.execute("UPDATE origin_stream_sessions SET state='finalizing' WHERE target_id=? AND session_key=?", key)
                clock[0] += 12.0
                yield next_chunk
                await asyncio.Future()

    async def handler(request):
        return httpx.Response(200, stream=ChunkedStream(str(request.url)))

    def build_recorder(store, session, live_fn, refresh_fn, bind_fn, defer_fn, *, peek=None):
        http = MediaHTTP()
        http.transport = httpx.MockTransport(handler)
        return Recorder(
            store, session, live_fn, refresh_fn, bind_fn, defer_fn,
            peek=peek, http=http, clock=lambda: clock[0],
            upgrade_check_sec=1.0, upgrade_stable_sec=5.0,
        )

    manager = OriginStreamManager(c.runtime, recorder=build_recorder)
    manager.finalization = type("F", (), {"defer": staticmethod(lambda root: asyncio.sleep(0))})()
    sess_row = c.store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)
    await asyncio.wait_for(manager._record(sess_row), 10)
    assert saw_t4.is_set()
    final = c.store.row("SELECT actual_tier, reconnect_count FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)
    assert final["actual_tier"] == 4 and final["reconnect_count"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", ["with_clip", "zero_clip_started", "empty_cancel_before_launch"])
async def test_t159_scheduler_shutdown_resumed_to_natural_end_auto_delivers(case, valid_media, shape):
    """T159：主控优雅关闭／重启（3 种形态）后同场续录至自然下播，B 站与百度网盘双端自动交付。"""
    from types import SimpleNamespace
    from src.orchestrator.segment_uploads import SegmentUploads
    from src.orchestrator.session_deliveries import SessionDeliveries
    from test_session_deliveries import BINDING
    from upload_platform_fixture import Platform

    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.store.save_posting_settings(c.target, True, BINDING)
    cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=False, include_companion=False))
    assert observe_room(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    if shape == "with_clip":
        _record_one_clean_clip(c, valid_media, stop_reason="scheduler_shutdown", stamp=STARTED + 1)
        expected_sources = 2
        expect_shutdown_note = True
    elif shape == "zero_clip_started":
        # 已启动进程但未出片即遇主控优雅关闭，退出码 0 正常结束。
        with c.store.transaction() as db:
            db.execute(
                """INSERT INTO jobs(id,target_id,session_key,room_id,status,stop_reason,exit_code,
                   pid,event_log_path,collection_complete,created_at,started_at,ended_at)
                   VALUES('j-shutdown-zero',?,?,'1200','finished','scheduler_shutdown',0,
                   4321,'worker.ndjson',1,?,?,?)""",
                (c.target, key[1], STARTED + 1, STARTED + 2, STARTED + 15),
            )
        expected_sources = 1
        expect_shutdown_note = True
    else:
        # 启动前即因主控停服取消的空任务（cancelled_before_launch -> EMPTY_CANCEL）。
        with c.store.transaction() as db:
            db.execute(
                """INSERT INTO jobs(id,target_id,session_key,room_id,status,stop_reason,exit_code,
                   error_reason,collection_complete,created_at,ended_at)
                   VALUES('j-shutdown-empty',?,?,'1200','cancelled','scheduler_shutdown',0,
                   'cancelled_before_launch',1,?,?)""",
                (c.target, key[1], STARTED + 1, STARTED + 2),
            )
        expected_sources = 1
        expect_shutdown_note = False

    # 重启后同场续录 1 片并自然下播
    _record_one_clean_clip(c, valid_media, stop_reason="anchor_offline", stamp=STARTED + 40, end_room=True)

    session = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    assert session["status"] == "checking", session
    with c.store.read_snapshot() as db:
        clips, problem = session_ledger.gather_evidence(db, session, posting=True)
        assert problem is None and len(clips) == 1 and sum(x["source_count"] for x in clips) == expected_sources
        b_clips, b_problem = session_ledger.gather_evidence(db, session, posting=False)
        assert b_problem is None and len(b_clips) == 1 and sum(x["source_count"] for x in b_clips) == expected_sources

    # B 站自动投稿完整跑通至 delivered（第 1 步冻结并写清单 -> pending，第 2 步派发平台 -> delivered）
    with c.store.transaction() as db:
        db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=? AND session_key=?", key)
    bili_platform = Platform()
    bili_runtime = SimpleNamespace(store=c.store, state="running", config=SimpleNamespace(data_dir=c.store.path.parent))
    bili_uploads = SegmentUploads(bili_runtime, bili_platform.client, c.root)
    bili_service = SessionDeliveries(
        bili_runtime,
        bili_uploads,
        verify_media=lambda _p: SimpleNamespace(is_valid=True, reject_reason=None),
    )
    await bili_service.deliver(c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key))
    await bili_service.deliver(c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key))
    delivered_session = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    assert delivered_session["status"] == "delivered" and len(bili_platform.tasks) == 1

    # 百度网盘自动直传完整跑通至 succeeded，且真实录制期重启续录附温和提示
    c.now = (c.row()["due"] or STARTED + 70) + 1
    await advance(c, "prepared")
    await advance(c, "tracking")
    c.now += 35
    done_row = await advance(c, "succeeded")
    if expect_shutdown_note:
        assert "模拟器录制期间主控曾关闭或重启，已同场续录" in (done_row["backup_warning"] or "")
    else:
        assert done_row["backup_warning"] is None


@pytest.mark.asyncio
async def test_t159_scheduler_shutdown_without_resume_reopen_and_crash_go_to_review(case, valid_media):
    """T159：主控关闭后未续录至自然下播、前轮停在主控关闭复播及异常退出时，双端均转整场待核对。"""
    from src.orchestrator import baidu_evidence
    from src.orchestrator.upload_platform import BridgeError
    from test_session_deliveries import BINDING

    c = case
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.store.save_posting_settings(c.target, True, BINDING)
    cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=False, include_companion=False))
    assert observe_room(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM targets WHERE id=?", (c.target,))["session_key"]

    # 1) job1 因主控关闭退出后直到自然下播都未续录 -> B 站与百度网盘双端转 review
    j1 = _record_one_clean_clip(c, valid_media, stop_reason="scheduler_shutdown", stamp=STARTED + 1)
    for stamp in (STARTED + 50, STARTED + 60):
        assert observe_room(c.store, c.target, replace(room(), status=RoomStatus.ENDED), stamp)
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: STARTED + 61)
    while mgr.step_once():
        pass

    session = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    assert session["status"] == "review", session
    assert "未续录至自然下播" in (session["problem"] or "")

    c.now = (c.row()["due"] or STARTED + 60) + 1
    await advance(c, "review")
    assert "未续录至自然下播" in (c.row()["reason"] or "")

    # 2) 短断复播：前轮停在 scheduler_shutdown，后轮自然下播 -> B 站与百度网盘仍拦截转 review
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_deliveries SET phase='recording',reason=NULL WHERE target_id=? AND session_key=?", key)
        session_ledger.reopen(db, key, STARTED + 80, scan=30)
    assert observe_room(c.store, c.target, room(), STARTED + 81)
    _record_one_clean_clip(c, valid_media, stop_reason="anchor_offline", stamp=STARTED + 85, end_room=True)
    sess2 = c.store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    with c.store.read_snapshot() as db:
        _, prob_bili = session_ledger.gather_evidence(db, sess2, posting=True)
    assert prob_bili and "未续录至自然下播" in prob_bili
    with pytest.raises(BridgeError, match="未续录至自然下播"):
        baidu_evidence.inspect(c.store, c.row(), STARTED + 130)

    # 3) 主控关闭停录异常退出（exit_code != 0）-> 明确报主控关闭停录异常退出
    with c.store.transaction() as db:
        db.execute("DELETE FROM session_reopens WHERE target_id=? AND session_key=?", key)
        db.execute("UPDATE jobs SET exit_code=1 WHERE id=?", (j1,))
    with c.store.read_snapshot() as db:
        _, prob_crash = session_ledger.gather_evidence(db, sess2, posting=True)
    assert prob_crash and "主控关闭停录异常退出" in prob_crash

