"""按调度器实际的接纳顺序，核对复播、让位、换房和单次发单保护。"""
import asyncio

import pytest

from console_helpers import observe_room
from test_baidu_deliveries import case, advance, seal_archive
from test_origin_stream_delivery import (setup_case, add_raw, publish, origin, configure, add_sim, finish_sim,
                                         live, end, media)
from test_session_deliveries import STARTED, room, current, finish_worker
from src.companion.manager import CompanionManager, _SessionRunner
from src.companion import rank_health
from src.orchestrator import baidu_evidence, baidu_ledger as cloud, session_ledger
from src.orchestrator.upload_platform import BridgeError
from src.origin_stream.finalization import Finalization
from src.origin_stream.manager import OriginStreamManager


@pytest.mark.parametrize("reason", ["manual_stop", "live_session_changed", "test_yielded", "target_removed"])
def test_earlier_stop_survives_late_natural_end(case, reason):
    c = case
    setup_case(c, auto=reason == "manual_stop")
    key = c.key
    if reason == "manual_stop":
        job = c.store.create_pending(c.target, STARTED+1)
        c.store.request_stop(job, reason)
        # 停止本场统停全部通道（含原始流），并建立本场抑制
        assert origin(c)["state"] == "finalizing" and origin(c)["last_error_code"] == "stopped_by_user"
        live(c, STARTED+4)
        assert not c.store.row("SELECT * FROM session_reopens")
    elif reason == "live_session_changed":
        assert observe_room(c.store, c.target, room(number="1201"), STARTED+10)
        assert c.store.row("SELECT count(*) n FROM origin_stream_sessions")["n"] == 2
        assert c.store.row("SELECT state FROM origin_stream_sessions WHERE room_id='1201'")["state"] == "recording"
    elif reason == "target_removed":
        with c.store.transaction():
            c.store.apply_control(dict(kind="remove", subject=c.target, payload_json="{}"), STARTED+10)
        assert not c.store.row("SELECT enabled FROM targets")["enabled"]
    else:
        with c.store.transaction() as db:
            db.execute("INSERT INTO isolated_test(id,ended) VALUES(1,?)", (STARTED+10,))
            session_ledger.close_session(db, *key, reason, now=STARTED+10)
    with c.store.transaction() as db:
        session_ledger.close_session(db, *key, "anchor_offline", now=STARTED+60)
    assert c.store.row("SELECT close_reason FROM recording_sessions WHERE target_id=? AND session_key=?", key)["close_reason"] == reason
    assert not c.store.row("SELECT * FROM session_end_times")
    assert origin(c)["state"] == "finalizing"
    before = c.row()
    assert before["phase"] == "review"
    if reason == "manual_stop":
        end(c)
        live(c, STARTED+100)
        # 同场手动停止后保持本场抑制，不因复播自动重开
        assert not c.store.row("SELECT * FROM session_reopens")
        # 人工重新发起本场录制时可重开，但早前的 manual_stop 复核结论不被覆盖
        with c.store.transaction() as db:
            db.execute("UPDATE targets SET suppressed_session=NULL, record_session_key=session_key WHERE id=?", (c.target,))
        assert c.store.create_pending(c.target, STARTED+101)
        assert c.store.row("SELECT reopened_count FROM session_reopens")["reopened_count"] == 1
        assert c.row()["phase"] == "review" and c.row()["reason"] == before["reason"]


@pytest.mark.parametrize("phase", ["waiting", "cancelled", "paused", "closed", "tracking"])
def test_reopen_once_and_preserve_non_active(case, phase, media, monkeypatch):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    end(c)
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_deliveries SET phase=?,request_key=?", (phase, "fixed" if phase == "tracking" else None))
        db.execute("UPDATE origin_stream_sessions SET permanent_error_code='forced_cut_no_entry'")
    before = c.row()
    for offset in (100, 101):
        live(c, STARTED+offset)
        assert not c.store.create_pending(c.target, STARTED+offset)
    assert not c.store.row("SELECT * FROM session_end_times")
    assert origin(c)["epoch"] == 2 and origin(c)["permanent_error_code"] == "forced_cut_no_entry"
    assert c.store.row("SELECT reopened_count FROM session_reopens")["reopened_count"] == 1
    c.manager._finish(c.key, 1)
    assert origin(c)["state"] == "recording"
    if phase == "waiting":
        h = c.store.row("SELECT * FROM baidu_reopen_history")
        assert h["seq"] == 1 and h["origin_epoch"] == 1 and h["job_id"] is None
        assert c.row()["phase"] == "recording" and c.row()["due"] is None and c.row()["version"] > before["version"]
    elif phase == "tracking":
        assert c.row()["request_key"] == "fixed" and c.row()["notice"] == cloud.RESUMED
    else:
        assert c.row() == before


def test_origin_only_split_does_not_request_simulator(case, valid_media):
    c = case
    setup_case(c, auto=True)
    add_sim(c, valid_media)
    finish_sim(c)
    previous = c.key
    with c.store.transaction() as db:
        db.execute("""INSERT INTO deliveries(id,work_id,deployment,account_id,frozen,request_key)
                      VALUES('order','work','deployment','a','{}','key')""")
        db.execute("UPDATE recording_sessions SET arrangement_id='order'")
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=0,record_session_key=NULL")
    live(c, STARTED+100)
    assert c.key != previous and c.key[1].startswith("room:1200:")
    assert c.store.row("SELECT * FROM baidu_split")["session_key"] == c.key[1]
    assert not c.store.create_pending(c.target, STARTED+101)
    assert len(c.store.rows("SELECT 1 FROM baidu_deliveries WHERE phase='review'")) == 2
    assert origin(c)["state"] == "recording"


@pytest.mark.asyncio
@pytest.mark.parametrize("first_sim,last_sim,problem", [
    (False, True, None), (True, False, None), (False, False, None), (True, True, None),
    (False, True, "unselected"), (True, False, "unselected"), (False, True, "failed"), (True, False, "failed"),
])
async def test_rounds_from_real_archives(case, valid_media, media, monkeypatch, first_sim, last_sim, problem):
    c = case
    setup_case(c, companion=True, auto=first_sim, include=problem != "unselected")
    if first_sim:
        add_sim(c, valid_media)
    add_raw(c, media, monkeypatch)
    if first_sim:
        finish_sim(c)
    else:
        end(c)
    await publish(c)
    seal_archive(c, False)
    assert rank_health.snapshot(c.store, c.runner.spec)["natural"]
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=?,record_session_key=NULL", (int(last_sim),))
        db.execute("UPDATE companion_observations SET confirmed=?", (STARTED+61,))
    stamp = STARTED+100
    live(c, stamp)
    hist = c.store.row("SELECT * FROM baidu_reopen_history")
    assert hist["origin_epoch"] == 1 and hist["job_id"] == (c.job if first_sim else None)
    manager = CompanionManager(c.runtime, clock=lambda: stamp+1)
    runner = _SessionRunner(manager, c.runner.spec, resumed_gap=(stamp-34, "session_reopened"))
    runner._persist_summary()
    if last_sim:
        add_sim(c, valid_media, stamp)
    assert c.store.row("SELECT reopened_count FROM session_reopens")["reopened_count"] == 1
    assert len(c.store.rows("SELECT * FROM baidu_reopen_history")) == 1
    add_raw(c, media, monkeypatch, stamp+2)
    if last_sim:
        finish_sim(c, stamp)
    else:
        end(c, stamp+60)
    await publish(c)
    manager.clock = lambda: stamp+66
    runner.state = "finished"
    runner.natural_end = True
    runner._persist_summary(stamp+66)
    if problem:
        if problem == "failed":
            with c.store.transaction() as db:
                db.execute("UPDATE origin_stream_segments SET state='failed' WHERE epoch=?", (2 if first_sim else 1,))
        row = await advance(c, "review")
        assert ("源段覆盖" if problem == "failed" else "起录或排队依据") in row["reason"]
        assert not c.sim.posts
        return
    proof = baidu_evidence.inspect(c.store, c.row(), c.now)
    assert len(proof["videos"]) == int(first_sim) + int(last_sim)
    assert set(proof["origin"]) == {"001.mp4", "002.mp4"}
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_reopen_history SET previous_at=previous_at+1")
    with pytest.raises(BridgeError, match="复播起止"):
        baidu_evidence.inspect(c.store, c.row(), c.now)
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_reopen_history SET previous_at=previous_at-1")
    await advance(c, "prepared")
    await advance(c, "tracking")
    c.now += 30
    await advance(c, "succeeded")


@pytest.mark.asyncio
async def test_reopen_while_old_writer_seals_and_pending_volume_publishes(case, monkeypatch, media):
    c = case
    setup_case(c)
    done, ready = asyncio.Event(), asyncio.Event()
    class Blocking:
        def __init__(self, *args, **kwargs):
            pass
        async def run(self):
            ready.set()
            try:
                await asyncio.Future()
            finally:
                await done.wait()
    m = OriginStreamManager(c.runtime, recorder=Blocking)
    m.finalization = Finalization(c.store)
    await m.sync()
    await asyncio.wait_for(ready.wait(), 10)
    old = m.writers[c.key][1]
    try:
        add_raw(c, media, monkeypatch)
        end(c)
        live(c, STARTED+100)
        await m.sync()
        assert m.writers[c.key] == (1, old) and origin(c)["writer_epoch"] == 1 and origin(c)["epoch"] == 2
        done.set()
        await asyncio.gather(old, return_exceptions=True)
        assert origin(c)["writer_epoch"] is None
        assert await m.finalization.step(c.key, False)
        m._finish(c.key, 1)
        assert origin(c)["state"] == "recording"
        assert c.store.row("SELECT state FROM origin_stream_volumes")["state"] == "published"
    finally:
        done.set()
        if not old.done():
            old.cancel()
            await asyncio.gather(old, return_exceptions=True)


def test_configure_splits_frozen_key_without_reviving_prior(case, valid_media):
    c = case
    setup_case(c, auto=True)
    add_sim(c, valid_media)
    finish_sim(c)
    configure(c, False, now=STARTED+61)
    with c.store.transaction() as db:
        db.execute("""INSERT INTO deliveries(id,work_id,deployment,account_id,frozen,request_key)
                      VALUES('order','work','deployment','a','{}','key')""")
        db.execute("UPDATE recording_sessions SET arrangement_id='order'")
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=0,record_session_key=NULL")
    old = origin(c)
    live(c, STARTED+100)
    configure(c, True, 4, 5, STARTED+101)
    assert origin(c) == old
    target = c.store.row("SELECT * FROM targets")
    assert target["session_key"] != c.key[1]
    assert not c.store.create_pending(c.target, STARTED+102)
    c.key = c.target, target["session_key"]
    row = origin(c)
    assert (row["state"], row["epoch"], row["target_min_tier"], row["target_max_tier"]) == ("recording", 1, 4, 5)


@pytest.mark.parametrize("blocked", ["test_yielded", "needs_fix", "stale"])
def test_configure_never_revives_rejected_session(case, blocked):
    c = case
    setup_case(c)
    configure(c, False, now=STARTED+1)
    with c.store.transaction() as db:
        if blocked == "test_yielded":
            db.execute("INSERT INTO isolated_test(id,ended) VALUES(1,?)", (STARTED+2,))
            session_ledger.close_session(db, *c.key, blocked, now=STARTED+2)
        elif blocked == "needs_fix":
            db.execute("UPDATE targets SET note='needs_fix: rejected'")
    old = origin(c)
    configure(c, True, 4, 5, STARTED + (120 if blocked == "stale" else 3))
    assert origin(c) == old
    assert not c.store.row("SELECT * FROM session_reopens")
    live(c, STARTED+121)
    if blocked == "stale":
        assert origin(c)["state"] == "recording" and origin(c)["epoch"] == 2
    else:
        assert origin(c) == old


def test_explicit_simulator_resume_keeps_running_origin(case, valid_media):
    c = case
    setup_case(c, auto=True)
    add_sim(c, valid_media)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_sessions SET writer_epoch=epoch")
    c.store.request_stop(c.job, "manual_stop")
    finish_worker(c.store, c.job, STARTED+30)
    assert current(c.store, c.target)["close_reason"] == "manual_stop"
    assert origin(c)["state"] == "finalizing"
    prior = c.row()
    assert prior["phase"] == "review"
    live(c, STARTED+40)
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET record_session_key=session_key,suppressed_session=NULL")
        assert c.store._accept_recording(db, c.target, STARTED+41, origin_request=True) == c.key[1]
    assert c.store.create_pending(c.target, STARTED+42)
    row = current(c.store, c.target)
    assert row["status"] == "recording" and row["close_reason"] is None
    assert c.row()["phase"] == "review" and c.row()["reason"] == prior["reason"]
    assert origin(c)["state"] == "recording" and origin(c)["epoch"] == 2
    assert c.store.row("SELECT reopened_count FROM session_reopens")["reopened_count"] == 1


def test_late_enable_after_natural_reopen(case, media, monkeypatch):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    end(c)
    configure(c, False, now=STARTED+61)
    live(c, STARTED+100)
    assert c.row()["phase"] == "waiting" and c.store.row("SELECT * FROM session_end_times")
    configure(c, True, now=STARTED+101)
    live(c, STARTED+102)
    assert current(c.store, c.target)["close_reason"] is None
    assert not c.store.row("SELECT * FROM session_end_times")
    assert c.row()["phase"] == "recording" and c.row()["due"] is None
    assert origin(c)["epoch"] == 2 and origin(c)["state"] == "recording"
    assert c.store.rows("SELECT seq,origin_epoch FROM baidu_reopen_history") == [dict(seq=1, origin_epoch=1)]
    assert c.store.row("SELECT reopened_count FROM session_reopens")["reopened_count"] == 1
