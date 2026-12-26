"""真实媒体、SQLite、受控时钟下的后台复验与交付。"""
from contextlib import closing, contextmanager
import os
import sys
import json
from pathlib import Path
import shutil
import subprocess
import threading
import time
import uuid

import pytest
import psutil

from src.orchestrator import media_queue, recording_archive, segment_checks, session_ledger, playback, simulator_volumes
from src.orchestrator.storage import Store, ControlError
from src.worker import segment_verifier as media
from src.worker.executor import CommandTimeoutError
from test_session_deliveries import add_job, capture, emit, room, current, finish_worker, publish_volumes, STARTED, BINDING


def _consolidate(store, now=STARTED + 200):
    mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: now)
    while mgr.step_once():
        pass


def _make_review_saved(store, tmp_path, valid_media, *, n=1, sealed=True, grace=0):
    """T169：通过真实交接 + 验坏/转待核对 + 收尾合卷占位生成已落盘 review_saved 待核对原片。"""
    target = store.add_target("live-a")
    store.save_posting_settings(target, True, BINDING)
    job = add_job(store, target, room(), STARTED)
    directory = capture(store, job, tmp_path / "录像")
    for i in range(1, n + 1):
        path = directory / f"part_{i:06d}.mp4"
        shutil.copyfile(valid_media, path)
        fields = dict(segment_index=i, file_path=str(path), generation_id=1, room_identity_status="verified",
                      playback_started_at=STARTED + 2 * i)
        emit(store, job, "segment_started", STARTED + i * 2, **fields)
        event = emit(store, job, "segment_handed_off", STARTED + i * 2 + 1, **fields,
                     start_identity={"room_identity_status": "verified"}, closed=sealed,
                     source_identity=recording_archive.identity(path), is_final=(i == n))
        store.record_event(job, event, STARTED + 60, replay=True)
        # 人工转待核对落入 staged_review，再由收尾合卷生成占位待核对卷
        key = store.enqueue_command("mark-review", job, payload={"version": 1, "segment_index": i})
        with store.transaction():
            cmd = store.row("SELECT * FROM commands WHERE id=?", (key,))
            store.complete_command(key, store.apply_control(cmd, STARTED + 61))
        step(store, job, i, STARTED + 62)
    with store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
        session_ledger.close_session(db, target, current(store, target)["session_key"], "anchor_offline",
                                     now=STARTED + 65, merge_grace_sec=grace)
    finish_worker(store, job, STARTED + 66)
    _consolidate(store, now=STARTED + 90)
    return target, job, directory


def sample(store, tmp_path, valid_media, n=1, historical=False, sealed=True, grace=300):
    target = store.add_target("live-a")
    store.save_posting_settings(target, True, BINDING)
    job = add_job(store, target, room(), STARTED)
    directory = capture(store, job, tmp_path / "录像")
    for i in range(1, n+1):
        path = directory / f"part_{i:06d}.mp4"
        shutil.copyfile(valid_media, path)
        fields = dict(segment_index=i, file_path=str(path), generation_id=1, room_identity_status="verified",
                      playback_started_at=STARTED + 2*i)
        emit(store, job, "segment_started", STARTED+i*2, **fields)
        if historical:
            emit(store, job, "segment_aborted", STARTED+i*2+1, **fields, closed=sealed,
                 reason="validation_failed: timeout")
        else:
            event = emit(store, job, "segment_handed_off", STARTED+i*2+1, **fields,
                         start_identity={"room_identity_status":"verified"}, closed=True,
                         source_identity=recording_archive.identity(path), is_final=i == n)
            store.record_event(job, event, STARTED+60, replay=True)
    with store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
        session_ledger.close_session(db, target, current(store, target)["session_key"], "anchor_offline",
                                     now=STARTED+60, merge_grace_sec=grace)
    finish_worker(store, job, STARTED+61)
    return target, job, directory


def step(store, job, idx, now):
    media_queue.process(store, (job,idx), lambda: now, threading.Event())
    return store.row(segment_checks.ROW, (job,idx))


def apply(store, job, op, version, rid=None):
    payload = dict(version=version, segment_index=1)
    key = store.enqueue_command(op, job, payload=payload, request_id=rid)
    with store.transaction():
        cmd = store.row("SELECT * FROM commands WHERE id=?", (key,))
        if cmd["status"] == "pending":
            store.complete_command(key, store.apply_control(cmd, STARTED+120))
    return key


@pytest.mark.parametrize("grace", [0, 300, 600])
def test_late_archive_controls_grace_and_playback(tmp_path, valid_media, grace):
    db = tmp_path / "ledger.db"
    with closing(Store(db)) as store:
        target, job, directory = sample(store, tmp_path, valid_media, 2, grace=grace)
        assert current(store, target)["status"] == "waiting_archive"
        assert recording_archive.recover_unfinished(store, job, STARTED+61) is None
        for idx, when in ((2, 180), (1, 540)):
            assert step(store, job, idx, STARTED+61)["phase"] == "validated"
            assert step(store, job, idx, STARTED+when)["phase"] == "staged"
            step(store, job, idx, STARTED+when+1)
            if idx == 2:
                assert current(store, target)["status"] == "waiting_archive"
        # 录中暂存保留在 _录制中，不提前拆散发布
        assert len(list(directory.glob("part_*.mp4"))) == 2
        session = current(store, target)
        assert session["status"] == ("waiting_merge" if grace else "merging"), session
        if grace:
            with store.transaction() as db_tx:
                session_ledger.promote_merge_window(db_tx, target, session["session_key"], now=STARTED+540+grace+1)
        _consolidate(store, now=STARTED+540+grace+2)
        assert not list(directory.glob("part_*.mp4"))
        session = current(store, target)
        assert session["status"] == "checking", session
        with store.read_snapshot() as conn:
            clips, issue = session_ledger.gather_evidence(conn, session)
            assert not issue and len(clips) == 1 and clips[0]["source_count"] == 2
            actual = playback.room_segments(conn, target, "1200", "9001")
            assert len(actual) == 1 and [s[0] for s in actual[0]["spans"]] == [STARTED+2, STARTED+4]
    with closing(Store(db)) as store:
        assert store.row("SELECT COUNT(*) n FROM segment_checks")["n"] == 2


@pytest.mark.parametrize("registered", [True, False])
def test_handoff_replay_and_mixed_unfinished_capture(tmp_path, valid_media, registered):
    """一片交接日志已落盘，另一片没有终态。重放只能补交前者，抢救只能领取后者。"""
    state = tmp_path / "state.db"
    with closing(Store(state)) as store:
        target = store.add_target("live-a")
        job = add_job(store, target, room(), STARTED)
        directory = capture(store, job, tmp_path / "录像")
        marker = directory / "capture.json"
        marker.write_text(json.dumps(dict(json.loads(marker.read_text("utf8")),
                                         media_format="fragmented_mp4")), "utf8")
        paths = [directory / f"part_{i:06d}.mp4" for i in (1, 2)]
        for i, path in enumerate(paths, 1):
            shutil.copyfile(valid_media, path)
            emit(store, job, "segment_started", STARTED+i, generation_id=1, segment_index=i,
                 file_path=str(path), room_identity_status="verified")
        event = dict(event="segment_handed_off", event_id=f"{job}:3", event_seq=3, job_id=job,
                     run_id=f"run_1_{job}", generation_id=1, segment_index=1, timestamp=STARTED+3,
                     closed=True, file_path=str(paths[0]), room_identity_status="verified",
                     start_identity={"room_identity_status":"verified"}, source_identity=recording_archive.identity(paths[0]))
        journal = tmp_path / "handoff.ndjson"
        journal.write_text(json.dumps(event)+"\n", encoding="utf8")
        if registered:
            store.record_event(job, event, STARTED+3)
    with closing(Store(state)) as store:
        for _ in range(2):
            store.record_event(job, json.loads(journal.read_text("utf8")), STARTED+5, replay=True)
        assert store.row("SELECT COUNT(*) n FROM segment_checks")["n"] == 1
        pending = recording_archive.recover_unfinished(store, job, STARTED+7)
        assert list(pending) == [paths[1]]
        recording_archive.prepare_interrupted_files(store, job, STARTED+8, pending)
        recording_archive.recover_unfinished(store, job, STARTED+8)
        assert store.row("SELECT status FROM segments WHERE segment_index=2")["status"] == "aborted"
        assert step(store, job, 1, STARTED+9)["phase"] == "validated"
        assert step(store, job, 1, STARTED+10)["phase"] == "staged"
        assert not recording_archive.recover_unfinished(store, job, STARTED+11)
        assert [r["attempt"] for r in store.rows("SELECT attempt FROM segment_checks")] == [1,1]


def test_unsealed_salvage_retries_after_restart_without_inventing_handoff(tmp_path, valid_media, monkeypatch):
    state = tmp_path / "rescue.db"
    with closing(Store(state)) as store:
        target = store.add_target("live-a")
        store.save_posting_settings(target, True, BINDING)
        job = add_job(store, target, room(), STARTED)
        directory = capture(store, job, tmp_path / "录像")
        marker = directory / "capture.json"
        marker.write_text(json.dumps(dict(json.loads(marker.read_text("utf8")), media_format="fragmented_mp4")), "utf8")
        path = directory / "part_000001.mp4"
        shutil.copyfile(valid_media,path)
        before = recording_archive.identity(path)
        emit(store, job, "segment_started", STARTED+1, generation_id=1, segment_index=1,
             file_path=str(path), room_identity_status="verified")
        def fail(*args, **kwargs):
            raise TimeoutError("抢救时探测超时")
        with monkeypatch.context() as mp:
            mp.setattr(media, "prepare_staged_mp4", fail)
            with pytest.raises(OSError):
                recording_archive.recover_recording(store, job, STARTED+2)
        row = store.row(segment_checks.ROW, (job,1))
        assert row["origin"] == "salvage" and row["phase"] == "retry" and row["attempt"] == 1
        assert recording_archive.identity(path) == before
    with closing(Store(state)) as store:
        recording_archive.recover_recording(store, job, STARTED+90)
        recording_archive.recover_recording(store, job, STARTED+91)
        row = store.row(segment_checks.ROW, (job,1))
        # 抢救副本可暂存并收尾为中断片，不能据此证明有正常封口或允许交付。
        assert row["origin"] == "salvage" and row["attempt"] == 2 and row["phase"] == "validated", row
        assert row["decoded"] and recording_archive.identity(path) == before
        store.request_stop(job, "manual_stop")
        finish_worker(store, job, STARTED+92)
        assert step(store,job,1,STARTED+93)["phase"]=="staged"
        _consolidate(store, now=STARTED+94)
        kept = store.row(segment_checks.ROW, (job,1))
        assert kept["status"]=="aborted" and Path(kept["archive_path"]).name=="001-中断.mp4"
        assert current(store,target)["status"]=="review" and "封口" in current(store,target)["problem"]
        with store.read_snapshot() as db:
            assert segment_checks.proof_error(db, kept, archived=True)=="缺少唯一开片和封口记录"
        assert not store.rows("SELECT * FROM events WHERE kind='segment_handed_off'")
        assert not store.rows("SELECT * FROM deliveries")


def test_busy_destination_preserves_both_files_and_retries_same_number(tmp_path,valid_media):
    state = tmp_path/"name.db"
    with closing(Store(state)) as store:
        target,job,directory=sample(store,tmp_path,valid_media,n=2,grace=0)
        for idx in (1, 2):
            assert step(store,job,idx,STARTED+90)["phase"]=="validated"
            assert step(store,job,idx,STARTED+91)["phase"]=="staged"
        row = store.row(segment_checks.ROW, (job,1))
        original = Path(row["source"])
        occupied = recording_archive.directory_for(store,row)/"001.mp4"
        occupied.write_bytes(b"existing")
        _consolidate(store, now=STARTED+95)
        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND volume_index=1", (target,))
        assert vol["state"] == "retry_io" and vol["error_code"] == "foreign_file_conflict"
        assert occupied.read_bytes() == b"existing" and original.is_file()
    with closing(Store(state)) as store:
        retained = occupied.with_suffix(".kept")
        occupied.rename(retained)
        retry_at = store.row("SELECT retry_at FROM simulator_volumes WHERE target_id=? AND volume_index=1", (target,))["retry_at"]
        _consolidate(store, now=(retry_at or STARTED + 400) + 1)
        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND volume_index=1", (target,))
        assert vol["state"] == "published" and vol["sources_cleaned"] == 1
        assert occupied.is_file() and retained.read_bytes() == b"existing"
        assert current(store,target)["status"] == "checking"


@pytest.mark.parametrize("early_check", [False, True])
@pytest.mark.parametrize("resumed", [False, True])
def test_handoff_tail_uses_capture_time_in_either_order(tmp_path, valid_media, early_check, resumed):
    with closing(Store(tmp_path / "state.db")) as store:
        target = store.add_target("live-a")
        job = add_job(store, target, room(), STARTED)
        path = capture(store, job, tmp_path / "录像") / "part_000001.mp4"
        shutil.copyfile(valid_media, path)
        fields = dict(generation_id=1, segment_index=1, file_path=str(path), room_identity_status="verified")
        emit(store, job, "segment_started", STARTED+1, **fields)
        if early_check:
            emit(store, job, "segment_quality_warning", STARTED+7, generation_id=1, segment_index=1,
                 flag="static_picture", suspected_start_time=STARTED+2, continued=False, static_interval=1)
        emit(store, job, "segment_quality_warning", STARTED+9, generation_id=1, segment_index=1,
             flag="terminal_stall", suspected_start_time=STARTED+8, static_interval=1)
        emit(store, job, "segment_handed_off", STARTED+10, **fields, closed=True,
             interruption_reason="video_frozen", source_identity=recording_archive.identity(path),
             start_identity={"room_identity_status":"verified"},
             tail=dict(reason="video_frozen", last_media_at=STARTED+8, last_media_mono=108,
                       static_interval=1, frozen_frame_seq=321, closed_frame_seq=321))
        if early_check:
            assert step(store, job, 1, STARTED+11)["phase"] == "validated"
        if resumed:
            emit(store, job, "stall_healed", STARTED+12, generation_id=2, first_segment_index=2,
                 interrupted_indices=[1], room_identity_status="verified")
        with store.transaction() as db:
            db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
            db.execute("INSERT INTO tail_room_checks VALUES(?,?,?,?,?)",
                       (job, STARTED, STARTED+13, STARTED+15, 115))
        finish_worker(store, job, STARTED+16)
        def status():
            return store.row("SELECT status FROM jobs WHERE id=?", (job,))["status"]
        assert status() == "finished_with_warnings"
        if not early_check:
            assert step(store, job, 1, STARTED+480)["phase"] == "validated"
        final = step(store, job, 1, STARTED+481)
        assert final["phase"] == "staged"
        assert final["status"] == ("aborted" if resumed else "finished")
        assert bool(store.row("SELECT is_final FROM segments")["is_final"]) == (not resumed)
        assert final["attempt"] == 1
        assert status() == ("finished_with_warnings" if resumed else "finished")
        original = json.loads(final["risk_json"])
        assert len(original) == (2 if early_check else 1)
        assert final["effective_count"] == (len(original) if resumed else 0)
        if not resumed:
            from src.orchestrator import queries, quality_decisions
            assert not quality_decisions.effective(final)
            with store.read_snapshot() as db:
                row = db.execute(queries.SEGMENT_SQL + " WHERE s.job_id=?", (job,)).fetchone()
                assert not queries.segment_object(row, db)["quality_flags"]
            # 自然尾片已消警后，迟到的媒体问题、待核对及复核通过均须双向更新。
            def recalculate(**values):
                assignments = ",".join(k + "=?" for k in values)
                with store.transaction() as db:
                    db.execute(f"UPDATE segment_checks SET {assignments} WHERE job_id=?",
                               (*values.values(), job))
                    quality_decisions.recompute(db, job, 1)
                return status()

            for issue in ({"warnings": ["decode"]}, {"audio_action": "repaired"}):
                assert recalculate(decoded=json.dumps(issue)) == "finished_with_warnings"
                assert recalculate(decoded=final["decoded"]) == "finished"
            assert recalculate(phase="held") == "finished_with_warnings"
            assert recalculate(phase="staged") == "finished"
            warning = emit(store, job, "segment_quality_warning", STARTED+500, generation_id=1,
                           segment_index=1, flag="low_frame_rate", suspected_start_time=STARTED+5)
            store.record_event(job, warning, STARTED+501, replay=True)
            assert status() == "finished_with_warnings"
            row = store.row(segment_checks.ROW, (job, 1))
            assert [r["flag"] for r in quality_decisions.effective(row)] == ["low_frame_rate"]
            assert row["last_effective"] == STARTED+500
            assert json.loads(row["risk_json"])[:-1] == original


def test_six_pieces_second_stuck(tmp_path, valid_media, monkeypatch):
    with closing(Store(tmp_path/"db")) as store:
        target, job, directory = sample(store, tmp_path, valid_media, 6)
        gate = threading.Event()
        prepare = media.prepare_staged_mp4
        def blocked(path, **kw):
            if Path(path).name == "part_000002.mp4":
                assert gate.wait(30)
            return prepare(path, **kw)
        monkeypatch.setattr(media, "prepare_staged_mp4", blocked)
        queue = media_queue.MediaQueue(store, time.time)
        try:
            deadline = time.monotonic()+25
            while time.monotonic()<deadline:
                queue.tick(set())
                if store.row("SELECT count(*) n FROM segments WHERE archive_state='staged'")["n"] == 5:
                    break
                time.sleep(.03)
            assert store.row("SELECT phase FROM segment_checks WHERE segment_index=2")["phase"] == "running"
            assert store.row("SELECT archive_state FROM segments WHERE segment_index=6")["archive_state"] == "staged"
            assert current(store, target)["status"] == "waiting_archive"
        finally:
            gate.set()
            queue.close(time.monotonic()+5)


@pytest.mark.parametrize("sealed", [True, False])
def test_historical_review_keeps_original(tmp_path, valid_media, media_tools, sealed):
    with closing(Store(tmp_path/"db")) as store:
        target, job, directory = _make_review_saved(store, tmp_path, valid_media, sealed=sealed)
        row0 = store.row(segment_checks.ROW, (job, 1))
        original = Path(row0["archive_path"])
        assert not (directory/"part_000001.mp4").exists()
        original_id = recording_archive.identity(original)
        ver = row0["version"]
        rid = str(uuid.uuid4())
        assert apply(store, job, "recheck", ver, rid) == apply(store, job, "recheck", ver, rid)
        with pytest.raises(ControlError):
            apply(store, job, "recheck", ver)
        step(store, job, 1, STARTED+120)
        row = step(store, job, 1, STARTED+125)
        assert original.read_bytes() == valid_media.read_bytes() and recording_archive.identity(original)==original_id
        assert store.row("SELECT COUNT(*) n FROM segments")["n"] == 1
        assert row["phase"] == "archived"
        step(store, job, 1, STARTED+126)
        assert "已无待核对片" in (Path(row["recording_directory"])/"待核对说明.txt").read_text(encoding="utf8")
        expected_name = "001.mp4" if sealed else "001-中断.mp4"
        assert Path(row["file_path"]).name == expected_name
        subprocess.run([media_tools.ffmpeg,"-v","error","-xerror","-i",row["file_path"],
                        "-map","0:v:0","-map","0:a:0","-f","null","-"],timeout=15,check=True)
        assert "人工决定" in current(store, target)["problem"]
        assert not store.rows("SELECT * FROM deliveries")


def test_review_room_shows_identity_risk_once_and_keeps_other_causes(tmp_path, valid_media):
    """实机第 1 片曾短暂失证。保存原件和定位检查会给出同一原因。"""
    with closing(Store(tmp_path / "db")) as store:
        target, job, _ = sample(store, tmp_path, valid_media, grace=0)
        emit(store, job, "segment_quality_warning", STARTED + 62,
             segment_index=1, flag="identity_unconfirmed", offset_sec=1.0)
        assert step(store, job, 1, STARTED + 63)["phase"] == "review"
        assert step(store, job, 1, STARTED + 64)["phase"] == "held"
        _consolidate(store, now=STARTED + 65)
        row = store.row(segment_checks.ROW, (job, 1))
        assert row["archive_state"] == "review_saved" and row["phase"] == "held"
        assert not store.rows("SELECT * FROM deliveries")

        def reason():
            with store.read_snapshot() as db:
                clip, = playback.room_segments(db, target, "1200", "9001")
            assert clip["segment_kind"] == "review" and clip["started_at"] is None
            return clip["position_unavailable_reason"]

        assert reason() == "画面身份未确认"
        with store.read_snapshot() as db:
            _, problem = session_ledger.gather_evidence(db, current(store, target))
        assert f"任务 {job} 第 1 片 待核对（画面身份未确认）" in problem
        original = Path(row["archive_path"])
        original.rename(original.with_suffix(".moved"))
        assert reason() == "画面身份未确认，文件缺失"


def test_timeout_recovery_and_mark_review_no_double_work(tmp_path, valid_media, monkeypatch):
    with closing(Store(tmp_path/"db")) as store:
        target, job, directory = sample(store, tmp_path, valid_media, grace=0)
        def slow(cmd, **kw):
            raise CommandTimeoutError(cmd, kw["timeout"])
        monkeypatch.setattr(media, "run_command", slow)
        row = step(store,job,1,STARTED+120)
        assert row["phase"] == "retry" and json.loads(row["first_error"])["kind"] == "timeout"
        root = tmp_path/"录像"
        root.rename(tmp_path/"离线")
        apply(store,job,"mark-review",1)
        assert step(store,job,1,STARTED+121)["phase"] == "review"
        (tmp_path/"离线").rename(root)
        assert step(store,job,1,STARTED+135)["phase"] == "held"
        _consolidate(store, now=STARTED+136)
        row = store.row(segment_checks.ROW, (job,1))
        assert row["archive_state"] == "review_saved" and row["attempt"] == 1
        assert Path(row["archive_path"]).read_bytes() == valid_media.read_bytes()
        assert not store.rows("SELECT * FROM deliveries")


@contextmanager
def holder(path):
    # Windows 的普通文件读句柄未共享 DELETE，退出前确实不能移除文件。
    proc = subprocess.Popen([sys.executable, "-u", "-c",
        "import sys; f=open(sys.argv[1],'rb'); print('ready'); sys.stdin.readline()", str(path)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE)
    try:
        assert proc.stdout.readline().strip() == b"ready"
        yield proc
    finally:
        proc.communicate(b"done\n",timeout=5)
        assert proc.returncode == 0


@pytest.mark.skipif(os.name != "nt", reason="Windows 文件占用语义")
def test_timeout_reaping_then_windows_sharing_violation(tmp_path, valid_media, media_tools, monkeypatch):
    # 使用断电残尾 fMP4 触发独占工作副本创建，覆盖回收超时 + Windows 共享锁延后清理全链路。
    frag = tmp_path / "truncated.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-y", "-stream_loop", "2", "-i", valid_media,
                    "-c", "copy", "-movflags", "+empty_moov+frag_keyframe", frag], check=True, timeout=15)
    raw_bytes = frag.read_bytes()
    frag.write_bytes(raw_bytes[:raw_bytes.rindex(b"mdat") + 12])
    with closing(Store(tmp_path/"db")) as store:
        _, job, directory = sample(store, tmp_path, frag)
        with store.transaction() as db:
            db.execute("UPDATE events SET payload=json_set(payload,'$.closed',json('false')) WHERE job_id=? AND kind='segment_handed_off'", (job,))
            db.execute("UPDATE segment_checks SET verdict='aborted',handoff=json_set(handoff,'$.closed',json('false')) WHERE job_id=?", (job,))
        original = directory/"part_000001.mp4"
        with holder(original) as owner:
            def hung(cmd, **kw):
                assert kw["timeout"] == media.PROBE_TIMEOUT == 45.0
                error = CommandTimeoutError(cmd,kw["timeout"])
                error.reap = dict(pid=owner.pid, created=psutil.Process(owner.pid).create_time(),
                                  exited=False,errors=["模拟回收超时"])
                raise error
            with monkeypatch.context() as m:
                m.setattr(media, "run_command", hung)
                row = step(store,job,1,STARTED+110)
            work = Path(row["work"])
            assert work.exists() and row["phase"] == "retry"
            assert step(store,job,1,STARTED+117)["attempt"] == 1
        with holder(work):
            row = step(store,job,1,STARTED+125)
            first = json.loads(row["first_error"])
            assert first["stage"] == "媒体信息探测" and first["kind"] == "timeout"
            assert not first["reap"]["exited"] and first["reap"]["errors"]
            assert json.loads(row["cleanup_error"])["code"] == 32
            assert json.loads(row["work_id"])[2] == work.stat().st_size
            assert original.read_bytes() == frag.read_bytes() and row["attempt"] == 1
        row = step(store,job,1,STARTED+141)
        assert row["attempt"] == 2 and row["phase"] == "validated"
        assert step(store,job,1,STARTED+145)["phase"] == "staged"
        assert json.loads(store.row("SELECT result FROM check_history WHERE attempt=1")["result"])["cleanup"]["code"] == 32


@pytest.mark.skipif(os.name != "nt", reason="Windows 文件占用语义")
def test_cleanup_only_after_restart_preserves_deadline(tmp_path, valid_media):
    with closing(Store(tmp_path/"db")) as store:
        _, job, _ = sample(store,tmp_path,valid_media)
        assert step(store,job,1,STARTED+90)["phase"] == "validated"
        row = step(store,job,1,STARTED+100)
        assert row["phase"] == "staged"
        deadline = store.row("SELECT grace_until FROM session_merge_windows")
        assert deadline["grace_until"] == STARTED+400
    with closing(Store(tmp_path/"db")) as store:
        current_row = step(store,job,1,STARTED+130)
        assert current_row["phase"] == "staged" and current_row["attempt"] == 1
        assert store.row("SELECT grace_until FROM session_merge_windows") == deadline


@pytest.mark.parametrize("manual", [True,False])
def test_publish_restart_before_ledger(tmp_path, valid_media, monkeypatch, manual):
    with closing(Store(tmp_path/"db")) as store:
        if manual:
            target, job, _ = _make_review_saved(store, tmp_path, valid_media, grace=0)
            ver = store.row(segment_checks.ROW, (job, 1))["version"]
            apply(store, job, "recheck", ver)
        else:
            target, job, _ = sample(store, tmp_path, valid_media, grace=0)
        assert step(store,job,1,STARTED+91)["phase"] == "validated"
        if manual:
            row = step(store,job,1,STARTED+95)
            assert row["attempt"] == 1 and row["phase"] == "archived"
            assert Path(row["source"]).exists()
            assert recording_archive.identity(Path(row["file_path"])) == json.loads(row["archive_identity"])
        else:
            assert step(store,job,1,STARTED+95)["phase"] == "staged"
            _consolidate(store, now=STARTED+120)
            vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND volume_index=1", (target,))
            assert vol["state"] == "published" and vol["sources_cleaned"] == 1
            assert recording_archive.identity(Path(vol["file_path"])) == json.loads(vol["file_identity"])


@pytest.mark.parametrize("changed", ["missing","replaced","offline","target"])
def test_history_boundaries(tmp_path, valid_media, changed):
    with closing(Store(tmp_path/"db")) as store:
        target_id, job, _ = _make_review_saved(store, tmp_path, valid_media, grace=0)
        row = store.row(segment_checks.ROW, (job,1))
        old = Path(row["archive_path"])
        ver = row["version"]
        if changed == "target":
            target = Path(row["recording_directory"])/"001.mp4"
            target.write_bytes(b"foreign")
            apply(store,job,"recheck",ver)
            step(store,job,1,STARTED+95)
            held = step(store,job,1,STARTED+100)
            assert held["phase"] == "validated" and held["archive_path"] == str(old)
            assert old.read_bytes() == valid_media.read_bytes() and target.read_bytes() == b"foreign"
            target.rename(target.with_suffix(".occupied"))
            saved = step(store,job,1,STARTED+120)
            assert saved["phase"] == "archived" and saved["attempt"] == 1
            assert old.exists() and target.read_bytes() == valid_media.read_bytes()
            return
        if changed == "offline":
            (tmp_path/"录像").rename(tmp_path/"离线")
        else:
            old.rename(old.with_suffix(".moved"))
            if changed == "replaced":
                shutil.copyfile(valid_media,old)
        with pytest.raises(ControlError) as info:
            apply(store,job,"recheck",ver)
        assert info.value.code == "source_unavailable"


def test_command_interrupt_then_replay_after_apply(tmp_path,valid_media):
    request_id = str(uuid.uuid4())
    with closing(Store(tmp_path/"db")) as store:
        _, job, _ = sample(store,tmp_path,valid_media)
        payload = dict(version=1, segment_index=1)
        first = store.enqueue_command("mark-review",job,payload=payload,request_id=request_id)
    with closing(Store(tmp_path/"db")) as store:
        store.interrupt_commands(STARTED+90)
        assert apply(store,job,"mark-review",1,request_id) == first
        assert store.row("SELECT status FROM commands")["status"] == "interrupted"
        other = str(uuid.uuid4())
        registered = apply(store,job,"mark-review",1,other)
    with closing(Store(tmp_path/"db")) as store:
        assert apply(store,job,"mark-review",1,other) == registered
        with pytest.raises(ControlError):
            apply(store,job,"mark-review",1)
        with pytest.raises(ControlError) as exc:
            apply(store,job,"recheck",1,other)
        assert exc.value.code == "idempotency_conflict"
        assert store.row("SELECT COUNT(*) n FROM posting_decisions")["n"] == 1


def test_recovered_history_restart_reopened_then_new_room(tmp_path,valid_media):
    from test_session_deliveries import start_clip, finish_clip, binding_settings
    from src.orchestrator.segment_uploads import SegmentUploads
    from src.orchestrator.session_deliveries import SessionDeliveries
    from upload_platform_fixture import Platform
    from types import SimpleNamespace
    with closing(Store(tmp_path/"db")) as store:
        target,job,_=_make_review_saved(store,tmp_path,valid_media,n=2,grace=0)
        for index in [1,2]:
            ver = store.row(segment_checks.ROW, (job, index))["version"]
            cmd=store.enqueue_command("recheck",job,payload={"version":ver,"segment_index":index})
            with store.transaction():
                action=store.row("SELECT * FROM commands WHERE id=?",(cmd,))
                store.complete_command(cmd,store.apply_control(action,STARTED+101))
            for ts in [102,103,104]:
                row = step(store,job,index,STARTED+ts)
            assert row["phase"]=="archived"
            summary=(Path(row["recording_directory"])/"待核对说明.txt").read_text(encoding="utf8")
            assert ("002-待核对.mp4" in summary) and (("已无待核对片" in summary)==(index==2))
    with closing(Store(tmp_path/"db")) as store:
        root = tmp_path/"录像"
        binding_settings(tmp_path)
        runtime = SimpleNamespace(store=store,state="running",config=SimpleNamespace(data_dir=tmp_path))
        uploads = SegmentUploads(runtime,Platform().client,root)
        service = SessionDeliveries(runtime,uploads)
        for number,expected in [("1200",3),("1201",1)]:
            now = STARTED+expected+200 if expected==3 else STARTED+400
            next_job=add_job(store,target,room(number=number),now)
            assert next_job
            source=capture(store,next_job,root,first_media=now)/"part_000001.mp4"
            shutil.copyfile(valid_media,source)
            start_clip(store,next_job,1,source,now+1)
            if expected==3:
                store.save_posting_settings(target,False)
                store.save_posting_settings(target,True,BINDING|{"account":BINDING["account"]|{"id":"changed"}})
                store.save_posting_settings(target,True,BINDING)
            finish_clip(store,next_job,1,source,now+2)
            with store.transaction() as db:
                session_ledger.close_session(db,target,current(store,target)["session_key"],"anchor_offline",
                                             now=now+3,merge_grace_sec=0)
                db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?",(next_job,))
            finish_worker(store,next_job,now+4)
            publish_volumes(store,now=now+5)
            assert store.row("SELECT session_index FROM segments WHERE job_id=?",(next_job,))["session_index"]==expected
            item=current(store,target)
            if expected==3:
                assert item["status"]=="review" and "人工决定" in item["problem"]
                assert not service.prepare(item)
                assert not store.rows("SELECT * FROM deliveries")
            else:
                assert item["status"]=="checking"
                assert service.prepare(item)
                assert len(store.rows("SELECT * FROM deliveries"))==1


@pytest.mark.parametrize("when", ["claim","copy"])
def test_retry_only_own_copy_after_interruption(tmp_path,valid_media,monkeypatch,when):
    with closing(Store(tmp_path/"db")) as store:
        _,job,directory=sample(store,tmp_path,valid_media)
        extra=directory/".check-foreign.tmp"
        extra.write_bytes(b"foreign")
        def crash(*args,**kw):
            raise SystemExit()
        with monkeypatch.context() as m:
            m.setattr(media_queue if when=="claim" else media,"check" if when=="claim" else "verify_playable_mp4",crash)
            with pytest.raises(SystemExit):
                step(store,job,1,STARTED+90)
        assert store.row("SELECT phase FROM segment_checks")["phase"]=="running"
    with closing(Store(tmp_path/"db")) as store:
        queue=media_queue.MediaQueue(store,time.time)
        try:
            for ts in [100,101,102]:
                row=step(store,job,1,STARTED+ts)
            assert row["attempt"]==2 and row["phase"]=="staged"
            assert extra.read_bytes()==b"foreign" and list(directory.glob(".check-*.tmp"))==[extra]
        finally:
            queue.close(time.monotonic()+1)


def test_late_decision_wins_during_decode(tmp_path,valid_media,monkeypatch):
    with closing(Store(tmp_path/"db")) as store:
        _,job,directory=sample(store,tmp_path,valid_media,grace=0)
        real = media.prepare_staged_mp4
        def decide(*args,**kwargs):
            result=real(*args,**kwargs)
            apply(store,job,"mark-review",1)
            return result
        monkeypatch.setattr(media,"prepare_staged_mp4",decide)
        assert step(store,job,1,STARTED+91)["phase"]=="review"
        assert step(store,job,1,STARTED+92)["phase"]=="held"
        _consolidate(store, now=STARTED+93)
        row = store.row(segment_checks.ROW, (job,1))
        assert row["archive_state"]=="review_saved" and row["phase"]=="held"
        assert not row["decoded"] and not row["file_path"] and not row["work"]
        assert not store.rows("SELECT * FROM deliveries")


def test_generation_conflict_never_repaired_as_video(tmp_path,valid_media):
    with closing(Store(tmp_path/"db")) as store:
        target,job,directory=sample(store,tmp_path,valid_media)
        entry=json.loads(store.row("SELECT handoff FROM segment_checks")["handoff"])
        entry.update(generation_id=2,event_seq=4,event_id="conflict")
        store.record_event(job,entry,STARTED+100)
        assert store.row("SELECT status FROM segments")["status"]=="conflicted"
        assert store.row("SELECT phase FROM segment_checks")["phase"]=="held"
        assert not recording_archive.recover_unfinished(store,job,STARTED+103)
        assert (directory/"part_000001.mp4").exists()
        with store.read_snapshot() as db:
            assert session_ledger.gather_evidence(db,current(store,target))[1]


def test_summary_keeps_missing_sibling_without_blocking_recovery(tmp_path,valid_media):
    with closing(Store(tmp_path/"db")) as store:
        _,job,_=_make_review_saved(store,tmp_path,valid_media,n=2,grace=0)
        missing=Path(store.row(segment_checks.ROW,(job,2))["archive_path"])
        moved=missing.with_suffix(".moved")
        missing.rename(moved)
        ver = store.row(segment_checks.ROW, (job, 1))["version"]
        apply(store,job,"recheck",ver)
        for ts in (90,91,92):
            row=step(store,job,1,STARTED+ts)
        assert not row["cleanup_error"] and row["phase"]=="archived" and not row["work"]
        summary=(Path(row["recording_directory"])/"待核对说明.txt").read_text(encoding="utf8")
        assert "002" in summary and "原文件不存在或已移动" in summary and "001 片复验通过" in summary
        assert moved.read_bytes()==valid_media.read_bytes() and not missing.exists()


@pytest.mark.parametrize("live,start,change,merged", [
    (100, 101, {}, True), (100, 100, {}, False), (100, 99, {}, False),
    (None, 108, {}, True), (None, 107.99, {}, False), (100, 142, {}, False),
    (100, 101, {"continued": True}, False), (100, 101, {"static_interval": 9}, False),
    (100, 101, {"generation_id": 2}, False), (100, 101, {"run_id": "old"}, False),
    (100, 101, {"continued": None}, False), (100, 101, {"new_frame": True}, False),
])
def test_static_only_same_unbroken_interval_in_observed_end_window(live, start, change, merged):
    from src.orchestrator.quality_decisions import _exclude
    identity = dict(job_id="job", segment_index=2, generation_id=1, run_id="worker")
    tail = dict(last_media_at=135, reason="video_frozen", static_interval=4,
                frozen_frame_seq=15, closed_frame_seq=16 if change.get("new_frame") else 15)
    handoff = dict(**identity, event_seq=100, closed=True, tail=tail)
    proof = dict(scan=12, last_live=live, first_ended=120, confirmed=141,
                 generation=1, run="worker", handoff=100)
    row = dict(job_id="job", segment_index=2, generation=1, run_id="worker", worker_run_id="worker", started_at=80,
               coverage=json.dumps(proof), handoff=json.dumps(handoff), last_piece=True, archive_path="正式片",
               archive_state="archived", archive_identity="有效", decoded="{}", phase="archived",
               origin="automatic", status="finished", verdict="finished", stop_reason="anchor_offline", is_final=1)
    end = dict(**identity, event_seq=99, static_interval=4, flag="terminal_stall", suspected_start_time=135)
    still = dict(**identity, event_seq=95, static_interval=4, flag="static_picture", continued=False,
                 suspected_start_time=start) | change
    assert _exclude(row, [still, end]) == ([99, 95] if merged else [99])
    assert _exclude(row, [end, end | dict(event_seq=96)]) == []
    assert _exclude(row, [end | dict(generation_id=None)]) == []
    assert _exclude(row | dict(coverage=None), [end]) == []
    assert _exclude(row | dict(origin="manual"), [end]) == []
    assert _exclude(row | dict(last_piece=False), [end]) == []
    assert _exclude(row | dict(started_at=start + 1), [still, end]) == [99]
    assert _exclude(row | dict(started_at=None), [still, end]) == [99]


@pytest.mark.parametrize("index,live,first,alarm,confirmation,static_alarm", [
    (4, 48*60+23.100, 48*60+53.153, 49*60+18.765, 49*60+19.276, 49*60+14.612),
    (1, 83*60+26.800, 83*60+56.809, 84*60+4.672, 84*60+17.221, None),
])
def test_recorded_tail_timelines_require_new_generation_proof(index, live, first, alarm, confirmation, static_alarm):
    """现场报告只提供时序和告警种类。关联编号、起点、帧序号均为单列的合成条件。"""
    from src.orchestrator.quality_decisions import _exclude

    identity = dict(job_id="test", segment_index=index, generation_id=1, run_id="capture")
    tail = dict(last_media_at=alarm-1, reason="video_frozen", static_interval=2,
                frozen_frame_seq=17, closed_frame_seq=17)
    proof = dict(scan=30, last_live=live, first_ended=first, confirmed=confirmation,
                 generation=1, run="capture", handoff=12)
    row = dict(job_id="test", segment_index=index, generation=1, run_id="capture", worker_run_id="capture",
               started_at=live-600,
               coverage=json.dumps(proof), handoff=json.dumps(dict(**identity, event_seq=12, closed=True, tail=tail)),
               last_piece=True, archive_path="正式片", archive_state="archived", archive_identity="有效",
               decoded="{}", phase="archived", origin="automatic", status="finished", verdict="finished",
               stop_reason="anchor_offline", is_final=1)
    risks = [dict(**identity, flag="terminal_stall", timestamp=alarm, static_interval=2, event_seq=11,
                  suspected_start_time=tail["last_media_at"])]
    if static_alarm:
        risks.append(dict(**identity, flag="static_picture", event_seq=10, timestamp=static_alarm,
                          static_interval=2, suspected_start_time=static_alarm-10, continued=False))
    # 原记录不带同代关联证据，不能反向消警。退出到归档的窗口内同样不消警。
    assert not _exclude(row, [r | dict(generation_id=None) for r in risks])
    assert not _exclude(row | dict(archive_state="pending"), risks)
    assert len(_exclude(row, risks)) == len(risks)
    if index == 4:
        # 第一场第二片 23:43:25 已恢复静画，独立于尾片，整场仍有有效风险。
        earlier = risks[1] | dict(segment_index=2, timestamp=-994.679, static_interval=1)
        assert not _exclude(row | dict(segment_index=2, last_piece=False, coverage=None), [earlier])
