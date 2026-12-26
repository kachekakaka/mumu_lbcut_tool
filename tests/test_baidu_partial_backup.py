"""隔离媒体和本地假平台。核对哪些文件确实进单，哪些只作为本场的证据。"""
from contextlib import closing
import json
from pathlib import Path
import shutil
from types import SimpleNamespace
from uuid import uuid4

import pytest
import yaml

from console_helpers import observe_room
from test_baidu_deliveries import case, record, advance, local, BIND, seal_archive
from test_media_queue import step
from test_origin_stream_delivery import setup_case, add_raw, end, publish, live, origin, configure
from test_origin_stream_finalizer import media
from test_session_deliveries import STARTED, add_job, capture, emit, finish_worker, room
from src.orchestrator import baidu_evidence as evidence, baidu_ledger as ledger, baidu_snapshots as snapshots
from src.orchestrator import recording_archive, session_ledger
from src.orchestrator.storage import Store
from src.orchestrator.upload_platform import BridgeError
from src.origin_stream import segments, volumes, space, recorder


def round_clips(c, valid_media, stamp, kinds, length=60):
    job = add_job(c.store, c.target, room(), stamp)
    directory = capture(c.store, job, c.root, first_media=stamp+2)
    for i, kind in enumerate(kinds, 1):
        path = directory / f"part_{i:06d}.mp4"
        if kind == "bad":
            path.write_bytes(b"truncated original")
        else:
            shutil.copyfile(valid_media, path)
        fields = dict(segment_index=i, file_path=str(path), generation_id=1, room_identity_status="verified",
                      playback_started_at=stamp+2*i)
        emit(c.store, job, "segment_started", stamp+2*i, **fields)
        emit(c.store, job, "segment_handed_off", stamp+2*i+1, **fields, start_identity={"room_identity_status":"verified"},
             interruption_reason="video_frozen" if kind == "aborted" else None,
             closed=True, source_identity=recording_archive.identity(path), is_final=i == len(kinds))
    c.key = c.target, c.store.row("SELECT session_key FROM jobs WHERE id=?", (job,))["session_key"]
    ended = stamp + length
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
        session_ledger.close_session(db, *c.key, "anchor_offline", now=ended, merge_grace_sec=0)
    finish_worker(c.store, job, ended+1)
    for i, kind in enumerate(kinds, 1):
        step(c.store, job, i, ended+2)
        step(c.store, job, i, ended+3)
        row = step(c.store, job, i, ended+5)
        assert row["phase"] == ("held" if kind == "bad" else "staged")
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: ended+6)
    while mgr.step_once():
        pass
    c.folder = Path(c.store.row("SELECT recording_directory FROM recording_sessions WHERE target_id=? AND session_key=?", c.key)["recording_directory"])
    c.now = ended+10
    return job


def manifest_names(row):
    data = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    unit, = data["upload_units"]
    assert unit["mode"] == "file_set" and unit["targets"][0]["options"]["conflict_policy"] == "fail"
    return [f["relative_path"] for f in unit["files"]]


@pytest.mark.asyncio
async def test_three_clips_held_middle_and_aborted_are_not_renumbered(case, valid_media):
    c = case
    ledger.save_settings(c.store, c.target, 0, dict(BIND, include_companion=True))
    round_clips(c, valid_media, STARTED, ["good", "bad", "aborted"])
    seal_archive(c, False)
    with c.store.read_snapshot() as db:
        session = db.execute("SELECT * FROM recording_sessions").fetchone()
        assert session_ledger.gather_evidence(db, session)[1]
    row = await advance(c, "prepared")
    assert manifest_names(row)[:2] == ["001.mp4", "003-中断.mp4"]
    assert len(manifest_names(row)) == 10 and not row["notice"]
    assert "模拟器缺 002" in row["backup_warning"] and "中断片" in row["backup_warning"]
    await advance(c, "tracking")
    c.now += 30
    success = await advance(c, "succeeded")
    assert success["backup_warning"] == row["backup_warning"] and len(c.sim.posts) == 1
    async with local(c) as client:
        data = (await client.get(c.route, params={"review": 1})).json()["items"][0]["baidu"]
        assert data["backup_warning"] == row["backup_warning"] and data["batch_id"] and "proof" not in data


@pytest.mark.parametrize("problem", ["replaced", "unknown", "history", "manual", "foreign", "event", "exit", "empty"])
def test_bad_clip_needs_specific_failure_and_original_identity(case, valid_media, problem):
    c = case
    ledger.save_settings(c.store, c.target, 0, dict(BIND, include_companion=False))
    round_clips(c, valid_media, STARTED, ["bad"] if problem == "empty" else ["bad", "good"])
    with c.store.transaction() as db:
        if problem == "replaced":
            (c.folder / "待核对" / "001-待核对.mp4").write_bytes(b"other")
        elif problem == "unknown":
            db.execute("UPDATE segment_checks SET last_error=json_remove(last_error,'$.media_step') WHERE segment_index=1")
        elif problem == "history":
            db.execute("DELETE FROM check_history WHERE segment_index=1")
        elif problem == "manual":
            db.execute("UPDATE segment_checks SET origin='manual' WHERE segment_index=1")
        elif problem == "foreign":
            (c.folder / "001.mp4").write_bytes(b"other")
        elif problem == "event":
            db.execute("DELETE FROM events WHERE kind='segment_handed_off'")
        elif problem == "exit":
            db.execute("UPDATE jobs SET exit_code=1")
    with pytest.raises(BridgeError) as error:
        evidence.inspect(c.store, c.row(), c.now)
    assert error.value.code == "baidu_review" and not c.sim.posts


def queued_round(c, stamp):
    assert observe_room(c.store, c.target, room(), stamp)
    job = c.store.create_pending(c.target, stamp+1)
    assert job
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET status='cancelled',stop_reason='anchor_offline',ended_at=? WHERE id=?",
                   (stamp+6, job))
        session_ledger.close_session(db, *c.key, "anchor_offline", now=stamp+5, merge_grace_sec=0)
    c.now = stamp+10
    return job


@pytest.mark.asyncio
@pytest.mark.parametrize("bad,middle", [(True, False), (True, True), (False, False), (False, True)])
async def test_long_first_round_and_short_round_without_usable_media(case, valid_media, bad, middle):
    c = case
    ledger.save_settings(c.store, c.target, 0, dict(BIND, include_companion=False))
    round_clips(c, valid_media, STARTED, ["good"], length=7200)
    stamp = STARTED+7250
    if bad:
        round_clips(c, valid_media, stamp, ["bad"], length=5)
    else:
        queued_round(c, stamp)
    if middle:
        round_clips(c, valid_media, stamp+30, ["good"])
    with closing(Store(c.store.path)) as restarted:
        proof = evidence.inspect(restarted, c.row(), c.now)
    assert "第 2 轮无可用录像" in proof["backup_warning"]
    assert (proof["gate"]["rounds"][1]["start"] is None) == (not bad)
    row = await advance(c, "prepared")
    names = ["001.mp4"]
    if middle:
        names.append("003.mp4" if bad else "002.mp4")
    assert manifest_names(row) == names
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.parametrize("problem", ["no_control", "room", "bare", "time", "uid", "missing", "other_job"])
def test_reopened_queue_is_never_proved_by_cancellation_alone(case, valid_media, problem):
    c = case
    record(c, valid_media)
    job = queued_round(c, STARTED+100)
    with c.store.transaction() as db:
        if problem == "no_control":
            db.execute("DELETE FROM job_control_versions WHERE job_id=?", (job,))
        elif problem == "room":
            db.execute("UPDATE jobs SET room_id='other' WHERE id=?", (job,))
        elif problem == "bare":
            db.execute("UPDATE jobs SET stop_reason=NULL WHERE id=?", (job,))
        elif problem == "time":
            db.execute("UPDATE jobs SET created_at=ended_at+1 WHERE id=?", (job,))
        elif problem == "uid":
            db.execute("UPDATE baidu_reopen_history SET anchor_uid='other'")
        elif problem == "missing":
            db.execute("DELETE FROM baidu_reopen_history")
        else:
            db.execute("UPDATE baidu_reopen_history SET job_id=?", (job,))
    with pytest.raises(BridgeError):
        evidence.inspect(c.store, c.row(), c.now)
    assert not c.sim.posts


def update_meta(c, **fields):
    path = c.archive / "meta.json"
    meta = json.loads(path.read_bytes()) | fields
    path.write_text(json.dumps(meta), encoding="utf8")
    with c.store.transaction() as db:
        db.execute("UPDATE companion_sessions SET gap_count=?,state=?", (len(meta["gaps"]), meta["state"]))
    return meta


@pytest.mark.asyncio
@pytest.mark.parametrize("kind,expected", [
    ("recovered", "1.677 秒"), ("tail", "末段未重连"), ("unknown", "末段未重连"),
    ("manual_disabled", "仅停伴随"), ("credential_invalid", "凭据失效"),
    ("thousand_timeout", "千钻榜"), ("audience34_parse_failed", "34 榜"), ("network_error", "已恢复")])
async def test_sealed_capture_gaps_keep_all_available_files(case, valid_media, kind, expected):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    meta = update_meta(c, started_at=STARTED)
    if kind in ("recovered", "tail", "unknown"):
        gap = dict(reason="ws_disconnected", started_at=STARTED+50,
                   ended_at={"tail": STARTED+60, "recovered": STARTED+51.677, "unknown": None}[kind],
                   recovered=kind == "recovered")
        update_meta(c, gaps=[gap])
    elif kind in ("manual_disabled", "credential_invalid"):
        state = "stopped" if kind == "manual_disabled" else "finished"
        update_meta(c, ended_at=STARTED+20, state=state, capture_end_reason=kind)
        with c.store.transaction() as db:
            db.execute("UPDATE companion_sessions SET updated_at=?,last_error_code=?",
                       (STARTED+20, None if state == "stopped" else kind))
            if state == "stopped":
                db.execute("UPDATE companion_settings SET enabled=0,updated_at=?", (STARTED+19,))
    else:
        rank = "audience34" if kind.startswith("audience34") else "thousand"
        health = dict(failures=1, at=STARTED+59)
        if kind != "network_error":
            health["error"] = kind
        meta["rank_health"][rank] = health
        update_meta(c, rank_health=meta["rank_health"])
    row = await advance(c, "prepared")
    assert expected in row["backup_warning"] and not row["notice"]
    assert len(manifest_names(row)) == 9
    manifest_path = Path(json.loads(row["request"])["manifest_path"])
    assert not (manifest_path.parent / "伴随数据").exists()
    manifest = yaml.safe_load(manifest_path.read_bytes())
    direct_paths = {item["path"] for item in manifest["assets"]["files"]}
    for name in json.loads(row["proof"])["files"]:
        assert f"伴随数据/{name}" in direct_paths and (c.archive / name).is_file()
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", ["missing", "unsealed", "corrupt", "pending", "confirmed"])
async def test_archive_local_fault_excludes_entire_set_with_independent_warning(case, valid_media, problem):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    if problem == "missing":
        (c.archive / "messages.jsonl").unlink()
    elif problem == "unsealed":
        update_meta(c, visitors_sealed=False)
    elif problem == "corrupt":
        (c.archive / "meta.json").write_bytes(b"{")
    elif problem == "pending":
        update_meta(c, rank_health={"thousand": {"pending": {}}, "audience34": {}})
    else:
        with c.store.transaction() as db:
            db.execute("INSERT INTO companion_refresh VALUES(?,'1200',9,?)", (c.target, c.now+100))
            db.execute("""INSERT INTO companion_repair_faults(target_id,room_id,session_key,kind,reason,version)
                VALUES(?,'1200',?,'confirmed','messages_corrupt',9)""", c.key)
    row = await advance(c, "prepared")
    assert "整套伴随未备份" in row["backup_warning"] and manifest_names(row) == ["001.mp4"]
    assert not (Path(json.loads(row["request"])["manifest_path"]).parent / "伴随数据").exists()
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("problem", ["generation", "uid", "foreign", "restart", "yield", "playlist",
                                     "time", "no_recovery", "identity_fault", "no_cover"])
async def test_conflicting_companion_blocks_when_selected_and_is_skipped_when_unselected(case, valid_media, problem):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    if problem == "generation":
        update_meta(c, visitor_generation=uuid4().hex)
    elif problem == "uid":
        update_meta(c, anchor_uid="other")
    elif problem == "foreign":
        update_meta(c, room_id="other")
    elif problem in ("restart", "yield"):
        update_meta(c, state="stopped", capture_end_reason="scheduler_shutdown" if problem == "restart" else "test_yielded")
    elif problem == "playlist":
        playlist = update_meta(c)["segments"]
        playlist[0]["file_name"] = "002.mp4"
        update_meta(c, segments=playlist)
    elif problem == "time":
        update_meta(c, gaps=[dict(started_at=STARTED+10, ended_at=STARTED, reason="network_error", recovered=True)])
    elif problem == "no_recovery":
        update_meta(c, gaps=[dict(started_at=STARTED, ended_at=STARTED+1, reason="ws_disconnected")])
    elif problem == "no_cover":
        update_meta(c, gaps=[dict(started_at=STARTED, ended_at=STARTED+1, reason="session_reopened")])
    else:
        with c.store.transaction() as db:
            db.execute("INSERT INTO companion_refresh VALUES(?,'1200',7,?)", (c.target, c.now+100))
            db.execute("""INSERT INTO companion_repair_faults(target_id,room_id,session_key,kind,reason,version)
                VALUES(?,'1200',?,'confirmed','owner_mismatch',7)""", c.key)
    await advance(c, "review")
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_unselected_companion_is_fully_isolated_including_writer_refresh_and_reopen(case, valid_media):
    c = case
    record(c, valid_media, include=False, capture_data=True)
    # 制造一轮同房自然复播 + 活跃伴随写者 + 补导队列 + 损坏的伴随摘要与归属冲突
    with c.store.transaction() as db:
        session_ledger.reopen(db, c.key, c.now + 10)
    round_clips(c, valid_media, c.now + 12, ["ok"])
    c.cloud.companion = SimpleNamespace(_runners={c.key: SimpleNamespace(task=None)})
    with c.store.transaction() as db:
        db.execute("INSERT OR REPLACE INTO companion_refresh VALUES(?,'1200',7,?)", (c.target, c.now + 120))
        db.execute("""INSERT OR REPLACE INTO companion_repair_faults(target_id,room_id,session_key,kind,reason,version)
            VALUES(?,'1200',?,'confirmed','owner_mismatch',7)""", c.key)
    update_meta(c, anchor_uid="other", room_id="other",
                gaps=[dict(started_at=STARTED + 10, ended_at=STARTED, reason="ws_disconnected")])

    prepared = await advance(c, "prepared")
    assert not prepared["backup_warning"]
    assert manifest_names(prepared) == ["001.mp4", "002.mp4"]
    # 伴随封口、刷新及异步补写 baidu_reopen_history.resumed_at 均不撤销或阻断未勾选伴随的已准备单
    with c.store.transaction() as db:
        ledger.sealed(db, c.runner.spec, uuid4().hex)
        ledger.refreshed(db, c.key)
        db.execute("UPDATE baidu_reopen_history SET resumed_at=? WHERE target_id=? AND session_key=?",
                   (c.now, *c.key))
    assert c.row()["phase"] == "prepared" and c.row()["work_id"] == prepared["work_id"]
    tracking = await advance(c, "tracking")
    # 发单后再触发伴随封口/刷新也不给纯视频原单加变更提醒
    with c.store.transaction() as db:
        ledger.sealed(db, c.runner.spec, uuid4().hex)
        ledger.refreshed(db, c.key)
    assert c.row()["notice"] is None and tracking["batch_id"] == c.sim.accepted["batch_id"]
    c.now += 30
    done = await advance(c, "succeeded")
    assert not done["backup_warning"] and len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_companion_retry_until_ready_and_revoke_before_sending(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    with c.store.transaction() as db:
        db.execute("INSERT INTO companion_refresh VALUES(?,'1200',7,?)", (c.target, c.now+120))
    assert (await advance(c, "waiting"))["due"] == c.now+120
    c.now += 120
    with c.store.transaction() as db:
        db.execute("DELETE FROM companion_refresh")
    update_meta(c, visitor_incomplete=True)
    old = await advance(c, "prepared")
    assert old["backup_warning"]
    with c.store.transaction() as db:
        ledger.refreshed(db, c.key)
    assert not c.row()["proof"] and not c.row()["backup_warning"]
    assert c.store.row("SELECT cleanup_at FROM baidu_snapshots")["cleanup_at"] == 0
    await advance(c, "waiting")
    update_meta(c, visitor_incomplete=False)
    assert not (await advance(c, "prepared"))["backup_warning"]
    ledger.save_settings(c.store, c.target, 1, None)
    await advance(c, "cancelled")
    assert not c.sim.posts


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["media_invalid", "timeout_killed", "io_retry_exhausted", "probe_retry_exhausted",
                                   "missing_entry_on_crash", "truncated_on_crash", "forced_cut_no_entry", "hls"])
async def test_origin_selected_failures_leave_sources_and_keep_original_volume_number(case, media, monkeypatch, fault):
    c = case
    setup_case(c)
    bad = add_raw(c, media, monkeypatch)
    part = c.store.row("SELECT * FROM origin_stream_segments")
    pk = *c.key, part["run_seq"], part["part_seq"]
    failed_volume = fault in ("media_invalid", "timeout_killed", "io_retry_exhausted")
    if failed_volume:
        reserved = volumes.reserve(c.store, c.key, [part])
        if fault == "io_retry_exhausted":
            with c.store.transaction() as db:
                db.execute("UPDATE origin_stream_volumes SET io_attempts=?", (len(space.IO_DELAYS),))
            volumes._mark(c.store, reserved, "io_error")
        elif fault == "timeout_killed":
            with c.store.transaction() as db:
                db.execute("UPDATE origin_stream_volumes SET io_attempts=?", (space.TIMEOUT_MAX_RETRIES,))
            volumes._mark(c.store, reserved, fault)
        else:
            volumes._mark(c.store, reserved, fault)
    elif fault == "probe_retry_exhausted":
        with c.store.transaction() as db:
            db.execute("UPDATE origin_stream_segments SET probe_attempts=?", (len(space.IO_DELAYS),))
        segments._failed(c.store, pk, fault, cause="timeout_killed")
    elif fault == "forced_cut_no_entry":
        with c.store.transaction() as db:
            db.execute("UPDATE origin_stream_segments SET forced_cut_no_entry=1")
            segments.fault(db, c.key, fault)
    elif fault == "hls":
        # 漏片计数在登记时写入，独立检查 HLS 源段与总数。保留 FLV 好卷供备份。
        from src.origin_stream.flv_segmenter import Block
        writer = segments.SegmentWriter(c.store, origin(c), "hls")
        writer.write(Block(b"bad-ts", True, missed=3))
        writer.close()
        with c.store.transaction() as db:
            db.execute("UPDATE origin_stream_segments SET started_at=?,ended_at=? WHERE protocol='hls'",
                       (STARTED+3, STARTED+4))
        segments._failed(c.store, writer.pk, "media_invalid")
    else:
        segments._failed(c.store, pk, fault)
    if fault not in ("forced_cut_no_entry", "hls"):
        add_raw(c, media, monkeypatch, STARTED+5)
    end(c)
    good = await publish(c)
    with closing(Store(c.store.path)) as restarted:
        proof = evidence.inspect(restarted, c.row(), c.now)
    row = await advance(c, "prepared")
    assert row["backup_warning"] == proof["backup_warning"] and not row["notice"]
    if fault == "hls":
        assert "HLS 漏 3 片" in row["backup_warning"]
    elif fault == "forced_cut_no_entry":
        assert "强切" in row["backup_warning"]
    else:
        assert fault in row["backup_warning"] and bad.is_file()
    assert manifest_names(row) == ["原始流/002.mp4" if failed_volume else "原始流/001.mp4"]
    assert good.is_file()
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_published_origin_with_conflicting_evidence_never_sends(case, media, monkeypatch):
    c = case
    setup_case(c)
    bad = add_raw(c, media, monkeypatch)
    part = c.store.row("SELECT * FROM origin_stream_segments")
    reserved = volumes.reserve(c.store, c.key, [part])
    volumes._mark(c.store, reserved, "media_invalid")
    add_raw(c, media, monkeypatch, STARTED+5)
    end(c)
    path = await publish(c)
    assert evidence.inspect(c.store, c.row(), c.now)["origin"]
    for sql in ("UPDATE origin_stream_volumes SET error_code='payload_mismatch' WHERE volume_index=1",
                "UPDATE origin_stream_volumes SET error_code='io_retry_exhausted',error_detail='source_missing' WHERE volume_index=1",
                "UPDATE origin_stream_volumes SET source_manifest='[]' WHERE volume_index=2",
                "UPDATE origin_stream_volumes SET verification='{}' WHERE volume_index=2",
                "UPDATE origin_stream_volumes SET error_code='sources_cleanup_anomaly' WHERE volume_index=2",
                "UPDATE origin_stream_volumes SET room_id='other' WHERE volume_index=2",
                "UPDATE origin_stream_sessions SET permanent_error_code='foreign_file_conflict'",
                "UPDATE origin_stream_segments SET state='failed' WHERE volume_index=2"):
        with c.store.transaction() as db:
            db.execute("SAVEPOINT invalid")
            db.execute(sql)
            with pytest.raises(BridgeError):
                evidence.gate(db, c.row(), c.now)
            db.execute("ROLLBACK TO invalid")
            db.execute("RELEASE invalid")
    foreign = path.with_name("001.mp4")
    foreign.write_bytes(b"foreign")
    with pytest.raises(BridgeError, match="异物"):
        evidence.inspect(c.store, c.row(), c.now)
    foreign.unlink()
    bad.write_bytes(b"replaced")
    await advance(c, "review")
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_baidu_accepts_sanitized_detail_suffix_on_whitelist_and_reviews_finalizer_error(case, media, monkeypatch):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    part = c.store.row("SELECT * FROM origin_stream_segments")
    reserved = volumes.reserve(c.store, c.key, [part])
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_volumes SET io_attempts=?", (len(space.IO_DELAYS),))
    volumes._mark(c.store, reserved, "io_error", "PermissionError(errno=13): busy")
    add_raw(c, media, monkeypatch, STARTED + 5)
    end(c)
    await publish(c)
    # 1. io_retry_exhausted 带脱敏详情后缀时仍匹配白名单，照常备份其余合格卷。
    proof = evidence.inspect(c.store, c.row(), c.now)
    assert set(proof["origin"]) == {"002.mp4"}

    # 2. 未知 finalizer_error 重试耗尽后绝不进入白名单，必须转 review。
    with c.store.transaction() as db:
        db.execute("SAVEPOINT bad_fin")
        db.execute(
            "UPDATE origin_stream_volumes SET error_code='finalizer_error',io_attempts=2,error_detail='RuntimeError: x' WHERE volume_index=1"
        )
        db.execute("UPDATE origin_stream_sessions SET permanent_error_code='finalizer_error'")
        with pytest.raises(BridgeError):
            evidence.gate(db, c.row(), c.now)
        db.execute("ROLLBACK TO bad_fin")
        db.execute("RELEASE bad_fin")

    # 3. 探测阶段 probe_retry_exhausted:timeout_killed 带脱敏后缀允许放行，而 finalizer_error 必须拦截。
    seg_raw = add_raw(c, media, monkeypatch, STARTED + 10)
    extra_part = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(seg_raw),))
    with c.store.transaction() as db:
        db.execute("SAVEPOINT probe_ok")
        db.execute(
            "UPDATE origin_stream_segments SET state='failed',probe_attempts=?,error_detail=? WHERE raw_path=?",
            (len(space.IO_DELAYS), "probe_retry_exhausted:timeout_killed: TimeoutExpired(20s)", str(seg_raw)),
        )
        db.execute("UPDATE origin_stream_sessions SET permanent_error_code='probe_retry_exhausted'")
        assert evidence.gate(db, c.row(), c.now)["origin"]
        db.execute("ROLLBACK TO probe_ok")
        db.execute("RELEASE probe_ok")

        db.execute("SAVEPOINT probe_bad")
        db.execute(
            "UPDATE origin_stream_segments SET state='failed',probe_attempts=2,error_detail=? WHERE raw_path=?",
            ("probe_retry_exhausted:finalizer_error: RuntimeError: boom", str(seg_raw)),
        )
        db.execute("UPDATE origin_stream_sessions SET permanent_error_code='probe_retry_exhausted'")
        with pytest.raises(BridgeError):
            evidence.gate(db, c.row(), c.now)
        db.execute("ROLLBACK TO probe_bad")
        db.execute("RELEASE probe_bad")


@pytest.mark.asyncio
async def test_disk_stop_after_media_error_seals_only_current_epoch(case, media, monkeypatch):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_segments SET forced_cut_no_entry=1")
        segments.fault(db, c.key, "forced_cut_no_entry")
    old = origin(c)
    async def low(*args):
        return False
    monkeypatch.setattr(recorder, "can_record", low)
    async def stop():
        client = recorder.Recorder(c.store, old, lambda: True, None, None, None)
        await client.run()
    await stop()
    live(c, STARTED+15)
    assert origin(c)["state"] == "finalizing" and origin(c)["disk_stopped"] and origin(c)["epoch"] == 1
    assert origin(c)["permanent_error_code"] == "forced_cut_no_entry"
    end(c)
    await publish(c)
    row = await advance(c, "prepared")
    assert "低盘" in row["backup_warning"] and "强切" in row["backup_warning"]
    live(c, STARTED+100)
    assert origin(c)["epoch"] == 2 and origin(c)["disk_stopped"]
    await stop()
    assert origin(c)["state"] == "recording" and c.row()["phase"] == "recording"
    assert not c.row()["backup_warning"] and not c.sim.posts


@pytest.mark.parametrize("phase", ["recording", "sending", "closed", "paused", "cancelled"])
def test_selected_manual_stop_not_hidden_by_first_fault(case, phase):
    c = case
    setup_case(c)
    with c.store.transaction() as db:
        segments.fault(db, c.key, "media_invalid")
        db.execute("UPDATE baidu_deliveries SET phase=?,request_key=?", (phase, "fixed" if phase == "sending" else None))
    before = c.row()
    configure(c, False, now=STARTED+10)
    assert origin(c)["permanent_error_code"] == "media_invalid"
    if phase == "recording":
        assert c.row()["phase"] == "review" and "手动停拉" in c.row()["reason"]
    elif phase == "sending":
        assert c.row()["request_key"] == "fixed" and "手动停拉" in c.row()["notice"]
    else:
        assert c.row() == before


@pytest.mark.asyncio
async def test_floor_is_subtracted_once_and_video_rechecked_at_commit(case, valid_media, monkeypatch):
    c = case
    record(c, valid_media)
    monkeypatch.setattr(space, "available", lambda *_: space.FLOOR+99)
    snapshots.check_space(c.store, c.root, 99)
    with pytest.raises(BridgeError, match="空间"):
        snapshots.check_space(c.store, c.root, 100)
    monkeypatch.setattr(space, "available", lambda *_: space.FLOOR-1)
    await advance(c, "waiting")
    assert not (c.folder / "网盘交付").exists()
    monkeypatch.setattr(space, "available", lambda *_: space.FLOOR+100000)
    c.now += 30
    await advance(c, "prepared")
    # 超出 30 秒短窗复用后进入发单，须重新执行 snapshots.verify 拦截磁盘视频篡改
    c.now += 31
    original = snapshots.verify
    def replaced(*args):
        (c.folder / "001.mp4").write_bytes(b"changed after inspect")
        original(*args)
    monkeypatch.setattr(snapshots, "verify", replaced)
    assert "模拟器成片已变化" in (await advance(c, "review"))["reason"]
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_mixed_bad_clip_and_volume_with_playlist(case, media, valid_media, monkeypatch):
    c = case
    setup_case(c, companion=True, auto=True)
    bad = add_raw(c, media, monkeypatch)
    pk = volumes.reserve(c.store, c.key, [c.store.row("SELECT * FROM origin_stream_segments")])
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_volumes SET io_attempts=?", (space.TIMEOUT_MAX_RETRIES,))
    volumes._mark(c.store, pk, "timeout_killed")
    add_raw(c, media, monkeypatch, STARTED+6)
    round_clips(c, valid_media, STARTED, ["good", "bad", "good"])
    await publish(c)
    seal_archive(c, False)
    row = await advance(c, "prepared")
    names = manifest_names(row)
    assert [n for n in names if n.endswith(".mp4")] == ["001.mp4", "003.mp4", "原始流/002.mp4"]
    assert len(names) == 11 and "模拟器缺 002" in row["backup_warning"] and "原始流缺 001" in row["backup_warning"]
    assert bad.exists() and (c.folder / "待核对" / "002-待核对.mp4").is_file()
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1 and len(c.sim.status["directory_operations"]) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("middle", [True, False])
async def test_origin_round_with_only_a_retained_bad_part(case, media, monkeypatch, middle):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    end(c, STARTED+7200)
    await publish(c)
    live(c, STARTED+7250)
    path = add_raw(c, media, monkeypatch, STARTED+7251)
    part = c.store.row("SELECT * FROM origin_stream_segments WHERE epoch=2")
    segments._failed(c.store, (*c.key, part["run_seq"], part["part_seq"]), "media_invalid")
    end(c, STARTED+7265)
    c.manager._finish(c.key, 2)
    if middle:
        live(c, STARTED+7290)
        add_raw(c, media, monkeypatch, STARTED+7292)
        end(c, STARTED+7350)
        await publish(c)
    prepared = await advance(c, "prepared")
    assert "第 2 轮无可用录像" in prepared["backup_warning"] and path.exists()
    names = ["原始流/001.mp4", "原始流/002.mp4"] if middle else ["原始流/001.mp4"]
    assert manifest_names(prepared) == names
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_segments SET epoch=1 WHERE epoch=2")
    await advance(c, "review")
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_manual_end_then_uncovered_round_refreshes_playlist_without_inventing_gaps(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    update_meta(c, state="stopped", started_at=STARTED, ended_at=STARTED+30, capture_end_reason="manual_disabled")
    with c.store.transaction() as db:
        db.execute("UPDATE companion_settings SET enabled=0,updated_at=?", (STARTED+29,))
        db.execute("UPDATE companion_sessions SET updated_at=?", (STARTED+30,))
    round_clips(c, valid_media, STARTED+100, ["good"])
    h = c.store.row("SELECT * FROM baidu_reopen_history")
    assert h["previous_at"] is None and h["resumed_at"] is None and not h["finished"]
    c.runner.manager.clock = lambda: c.now
    c.runner.manager._refresh_archives(set())
    meta = json.loads((c.archive / "meta.json").read_bytes())
    assert len(meta["segments"]) == 2 and not meta["gaps"] and meta["ended_at"] == STARTED+30
    row = await advance(c, "prepared")
    assert "仅停伴随" in row["backup_warning"] and len(manifest_names(row)) == 10
    await advance(c, "tracking")


@pytest.mark.asyncio
async def test_gap_between_real_reopens_cannot_replace_boundary(case, valid_media):
    from src.companion.manager import CompanionManager, _SessionRunner
    c = case
    record(c, valid_media, include=True, capture_data=True)
    for seq in (1, 2):
        stamp = STARTED+seq*100
        with c.store.transaction() as db:
            db.execute("INSERT OR REPLACE INTO companion_observations VALUES(?,?,?,'1200','9001',?,?,?,?,?)",
                       (c.target, seq, c.key[1], stamp-60, stamp-50, stamp-39, 0, 10))
            session_ledger.reopen(db, c.key, stamp)
        manager = CompanionManager(c.runtime, clock=lambda: stamp+1)
        runner = _SessionRunner(manager, c.runner.spec, resumed_gap=(stamp-34, "session_reopened"))
        runner._persist_summary()
        round_clips(c, valid_media, stamp, ["good"])
        if seq == 1:
            runner.writer.record_gap(stamp+11, stamp+12.677, "ws_disconnected", True)
            runner.last_error_code = "network_error"
        manager.clock = lambda: stamp+66
        runner.natural_end = True
        runner.state = "finished"
        runner._persist_summary(stamp+66)
    row = await advance(c, "prepared")
    assert "1.677 秒" in row["backup_warning"] and len(manifest_names(row)) == 11
    gaps = update_meta(c)["gaps"]
    gaps[0].update(reason="ws_disconnected", recovered=True)
    update_meta(c, gaps=gaps)
    assert "复播" in (await advance(c, "review"))["reason"]
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_no_media_in_first_round_has_no_implicit_epoch(case):
    c = case
    setup_case(c)
    end(c)
    live(c, STARTED+100)
    assert c.row()["phase"] == "review"
    assert not c.store.row("SELECT * FROM baidu_reopen_history")


@pytest.mark.asyncio
async def test_pending_probe_is_not_a_gap_and_keeps_retry_deadline(case, media, monkeypatch):
    c = case
    setup_case(c)
    add_raw(c, media, monkeypatch)
    end(c)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_segments SET probe_retry_at=?,error_detail='io_error'", (c.now+90,))
    assert (await advance(c, "waiting"))["due"] == c.now+90
    assert not c.sim.posts and not c.row()["backup_warning"]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["none", "refreshed", "revoked", "reopened"])
async def test_warning_does_not_unlock_or_block_frozen_replay(case, valid_media, change):
    c = case
    record(c, valid_media, include=True)
    prepared = await advance(c, "prepared")
    assert prepared["backup_warning"] and not prepared["notice"]
    c.sim.disconnected = "before"
    sent = await advance(c, "sending")
    c.sim.disconnected = None
    if change == "refreshed":
        with c.store.transaction() as db:
            ledger.refreshed(db, c.key)
    elif change == "revoked":
        ledger.save_settings(c.store, c.target, 1, None)
    elif change == "reopened":
        with c.store.transaction() as db:
            session_ledger.reopen(db, c.key, c.now+1)
    c.now = sent["due"]
    row = await advance(c, "tracking" if change == "none" else "review")
    assert all(row[k] == sent[k] for k in ("request", "request_key", "work_id", "proof", "backup_warning"))
    if change == "none":
        assert not row["notice"] and len(c.sim.posts) == 2 and c.sim.posts[0] == c.sim.posts[1]
    else:
        assert row["notice"] and len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_restored_verified_companion_before_send_rebuilds_once(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    source = c.archive / "messages.jsonl"
    held = c.archive / "offline"
    source.rename(held)
    old = await advance(c, "prepared")
    assert "整套伴随未备份" in old["backup_warning"]
    held.rename(source)
    fresh = await advance(c, "waiting")
    assert not fresh["work_id"] and not fresh["proof"] and not fresh["backup_warning"]
    assert c.store.row("SELECT cleanup_at FROM baidu_snapshots")["cleanup_at"] == 0
    await advance(c, "waiting")
    row = await advance(c, "prepared")
    assert row["work_id"] != old["work_id"] and len(manifest_names(row)) == 9
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_early_pause_bridges_only_its_real_manual_resume_interval(case, valid_media):
    c = case
    record(c, valid_media, capture_data=True, include=True)
    update_meta(c, started_at=STARTED, state="stopped", capture_end_reason="manual_disabled", ended_at=STARTED+40)
    with c.store.transaction() as db:
        db.execute("UPDATE companion_sessions SET state='stopped',updated_at=?", (STARTED+40,))
        db.execute("UPDATE companion_settings SET enabled=0,updated_at=?", (STARTED+39,))
    round_clips(c, valid_media, STARTED+100, ["good"])
    with c.store.transaction() as db:
        db.execute("UPDATE companion_settings SET enabled=1,updated_at=?", (STARTED+110,))
    c.runner.manager.clock = lambda: c.now
    c.runner.manager._refresh_archives(set())
    pause = dict(started_at=STARTED+40, ended_at=STARTED+110, reason="manual_resumed")
    update_meta(c, state="finished", capture_end_reason="anchor_offline", ended_at=STARTED+165, gaps=[pause])
    with c.store.transaction() as db:
        db.execute("UPDATE companion_sessions SET updated_at=?", (STARTED+165,))
    row = await advance(c, "prepared")
    assert "停采后恢复" in row["backup_warning"]
    update_meta(c, gaps=[dict(pause, reason="host_restart")])
    with pytest.raises(BridgeError, match="复播"):
        evidence.inspect(c.store, c.row(), c.now)
    assert not c.sim.posts
