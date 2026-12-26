"""T169 模拟器切片录后无损合卷端到端与高层契约测试。"""

import json
from pathlib import Path
import subprocess
import sys

import pytest

from src.orchestrator.storage import SCHEMA_VERSION, Store
from src.origin_stream import GIB, finalizer_process, space
from src.origin_stream.segments import identity as file_identity
from src.worker.segment_verifier import verify_segment_file


def _make_fmp4(ffmpeg, path: Path, *, duration=2, size="128x96", fps=15, audio=True, sample_rate=48000):
    cmd = [
        str(ffmpeg), "-y", "-nostdin", "-v", "error",
        "-f", "lavfi", "-i", f"testsrc2=size={size}:rate={fps}:duration={duration}",
    ]
    if audio:
        cmd += ["-f", "lavfi", "-i", f"sine=frequency=660:sample_rate={sample_rate}:duration={duration}"]
    cmd += ["-c:v", "libx264", "-pix_fmt", "yuv420p", "-g", str(fps), "-bf", "0"]
    if audio:
        cmd += ["-c:a", "aac"]
    else:
        cmd += ["-an"]
    cmd += [
        "-f", "mp4",
        "-movflags", "+empty_moov+frag_keyframe+default_base_moof",
        str(path),
    ]
    subprocess.run(cmd, check=True, capture_output=True, timeout=30)
    return path


def _strict_decode(ffmpeg, path: Path, *, audio=True):
    cmd = [
        str(ffmpeg), "-nostdin", "-v", "error", "-xerror", "-err_detect", "explode",
        "-i", str(path), "-map", "0:v:0",
    ]
    if audio:
        cmd += ["-map", "0:a:0"]
    cmd += ["-f", "null", "-"]
    res = subprocess.run(cmd, capture_output=True, timeout=30)
    assert res.returncode == 0, res.stderr.decode("utf-8", "replace")
    assert not res.stderr, res.stderr.decode("utf-8", "replace")


def test_schema_v13_and_unified_delivery_assets(tmp_path):
    assert SCHEMA_VERSION == 13
    store = Store(tmp_path / "orchestrator.sqlite3")
    try:
        with store.read_snapshot() as db:
            assert db.execute("PRAGMA user_version").fetchone()[0] == 13
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            assert "simulator_volumes" in tables
            seg_cols = {r["name"] for r in db.execute("PRAGMA table_info(segments)")}
            assert "volume_index" in seg_cols
            da_cols = {r["name"] for r in db.execute("PRAGMA table_info(delivery_assets)")}
            assert {"delivery_id", "position", "asset_kind", "target_id", "session_key", "volume_index"} <= da_cols
            assert "job_id" not in da_cols and "segment_index" not in da_cols
    finally:
        store.close()


def test_cross_table_preparing_admission_and_space_budget(tmp_path):
    store = Store(tmp_path / "orchestrator.sqlite3")
    root = tmp_path / "recordings"
    root.mkdir()
    try:
        with store.transaction() as db:
            db.execute(
                """INSERT INTO targets(id,raw,canonical,created_at,updated_at)
                   VALUES('t1','https://live.douyin.com/1','1',1,1)"""
            )
            db.execute(
                """INSERT INTO recording_sessions(target_id,session_key,started_at,room_id,anchor_uid,web_rid)
                   VALUES('t1','s1',1,'r1','u1','1')"""
            )
            db.execute(
                """INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,room_id,
                   anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,started_at,updated_at)
                   VALUES('t1','s1','st1',?,'r1','u1','1',1,5,5,'finalizing',1,1)""",
                (str(root),),
            )
            db.execute(
                """INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,
                   anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,work_dir,
                   planned_peak_bytes,work_dir_used_bytes)
                   VALUES('t1','s1',1,?,'u1','r1',1,'001.mp4',?,'[]',1,'preparing',?,?,?)""",
                (str(root), str(root / "a" / "s" / "原始流" / "001.mp4"), str(root / "_录制中" / "origin_work" / "w1"),
                 3 * GIB, 1 * GIB),
            )
            # 另一侧已有 preparing 在途卷时，跨表准入必须拒绝并让新卷保持等待。
            free = 50 * GIB
            assert space.available_from_free(db, root, free) == 48 * GIB
            state, _when, code = space.admit_volume(db, root, 2 * GIB, free)
            assert state == "deferred_space" and code is None

            # 原始流完成后，模拟器卷进入 preparing，反向同样阻断原始流与新模拟器卷，并准确扣除预算。
            db.execute("UPDATE origin_stream_volumes SET state='published' WHERE target_id='t1'")
            state2, _when2, code2 = space.admit_volume(db, root, 2 * GIB, free)
            assert state2 == "preparing" and code2 is None
            db.execute(
                """INSERT INTO simulator_volumes(target_id,session_key,volume_index,recording_root,
                   anchor_uid,room_id,batch_seq,kind,file_name,file_path,source_manifest,source_count,
                   state,work_dir,planned_peak_bytes,work_dir_used_bytes,created_at,updated_at)
                   VALUES('t1','s1',1,?,'u1','r1',1,'normal','001.mp4',?,'[]',1,
                          'preparing',?,?,?,1,1)""",
                (str(root), str(root / "a" / "s" / "001.mp4"), str(root / "_录制中" / "sim_work" / "w2"),
                 3 * GIB, 512 * 1024 ** 2),
            )
            assert space.available_from_free(db, root, free) == free - (3 * GIB - 512 * 1024 ** 2)
            state3, _when3, code3 = space.admit_volume(db, root, 2 * GIB, free)
            assert state3 == "deferred_space" and code3 is None
    finally:
        store.close()


def test_simulator_single_pass_finalize_and_isomorphic_signature(tmp_path, media_tools, monkeypatch):
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    part1 = _make_fmp4(media_tools.ffmpeg, tmp_path / "part_000001.mp4", duration=2)
    part2 = _make_fmp4(media_tools.ffmpeg, tmp_path / "part_000002.mp4", duration=3)
    part_no_audio = _make_fmp4(media_tools.ffmpeg, tmp_path / "part_000003.mp4", duration=2, audio=False)

    # 主控侧通过 ffprobe 同构提取头部签名，绝不在主进程导入 PyAV。
    v1 = verify_segment_file(part1, ffprobe_exe=media_tools.ffprobe, require_mp4=True, allow_video_only=True)
    v2 = verify_segment_file(part2, ffprobe_exe=media_tools.ffprobe, require_mp4=True, allow_video_only=True)
    v3 = verify_segment_file(part_no_audio, ffprobe_exe=media_tools.ffprobe, require_mp4=True, allow_video_only=True)
    assert v1.is_valid and v2.is_valid and v3.is_valid
    assert v1.signature is not None and v1.signature == v2.signature
    assert v3.signature != v1.signature
    assert "av" not in sys.modules

    # 多段单趟流式合装为前置 moov 标准 MP4，并返回各段实测 media_offset_sec。
    work = tmp_path / "work_multi"
    work.mkdir()
    manifest = work / "manifest.json"
    manifest.write_text(json.dumps({
        "kind": "simulator",
        "sources": [
            {"path": str(part1), "identity": file_identity(part1.stat())},
            {"path": str(part2), "identity": file_identity(part2.stat())},
        ],
    }), encoding="utf-8")
    result = finalizer_process.run_process(manifest, idle=45, hard=90)
    assert "av" not in sys.modules
    candidate = work / "candidate.mp4"
    assert candidate.is_file()
    assert result["has_audio"] is True
    assert result["resolution"] == "128x96"
    assert tuple(result["signature"]) == v1.signature
    assert len(result["parts"]) == 2
    assert result["parts"][0]["media_offset_sec"] == pytest.approx(0.0, abs=0.01)
    assert result["parts"][1]["media_offset_sec"] == pytest.approx(result["parts"][0]["written_duration_sec"], abs=0.02)
    assert result["duration_sec"] == pytest.approx(5.0, abs=0.25)
    _strict_decode(media_tools.ffmpeg, candidate, audio=True)

    # 单段 fMP4 经同通道封装后也产出标准 MP4（moov 在 mdat 之前，不再是 fMP4）。
    work_single = tmp_path / "work_single"
    work_single.mkdir()
    m_single = work_single / "manifest.json"
    m_single.write_text(json.dumps({
        "kind": "simulator",
        "sources": [{"path": str(part_no_audio), "identity": file_identity(part_no_audio.stat())}],
    }), encoding="utf-8")
    single_res = finalizer_process.run_process(m_single, idle=45, hard=90)
    assert single_res["has_audio"] is False
    assert tuple(single_res["signature"]) == v3.signature
    _strict_decode(media_tools.ffmpeg, work_single / "candidate.mp4", audio=False)

    # 参数不兼容（双轨 + 纯视频）强行传入时必须明确拒绝。
    work_bad = tmp_path / "work_bad"
    work_bad.mkdir()
    m_bad = work_bad / "manifest.json"
    m_bad.write_text(json.dumps({
        "kind": "simulator",
        "sources": [
            {"path": str(part1), "identity": file_identity(part1.stat())},
            {"path": str(part_no_audio), "identity": file_identity(part_no_audio.stat())},
        ],
    }), encoding="utf-8")
    with pytest.raises(finalizer_process.ProcessFailure):
        finalizer_process.run_process(m_bad, idle=45, hard=90)


def _setup_staged_job(tmp_path, *, job_id="0" * 32, target_id="t" * 32, session_key="room:r1",
                      room_id="r1", anchor_uid="u1", run_id="run_1_" + "a" * 32,
                      capture_id="capture_" + "b" * 32, started_at=1700000000.0):
    root = (tmp_path / "recordings").resolve()
    root.mkdir(parents=True, exist_ok=True)
    store = Store(tmp_path / "orchestrator.sqlite3")
    store.recording_root = root
    capture_dir = root / "_录制中" / job_id / run_id / capture_id
    capture_dir.mkdir(parents=True, exist_ok=True)
    (capture_dir / "capture.json").write_text(json.dumps({
        "job_id": job_id, "run_id": run_id, "directory": str(capture_dir),
        "media_format": "fragmented_mp4", "pattern": "part_%06d.mp4",
        "room_id": room_id, "anchor_uid": anchor_uid, "generation": 1,
        "start_index": 1, "registered_at": started_at,
    }), encoding="utf-8")
    (capture_dir / "capture.verified").write_text(str(started_at), encoding="ascii")
    with store.transaction() as db:
        db.execute(
            """INSERT OR IGNORE INTO targets(id,raw,canonical,nickname,trusted_status,room_id,anchor_uid,
               session_key,created_at,updated_at)
               VALUES(?,?,?,'测试主播','live',?,?,?,1,1)""",
            (target_id, f"https://live.douyin.com/{room_id}", room_id, room_id, anchor_uid, session_key),
        )
        db.execute(
            """INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at,started_at,
               worker_run_id,recording_root)
               VALUES(?,?,?,?,'starting',?,?,?,?)""",
            (job_id, target_id, session_key, room_id, started_at, started_at, run_id, str(root)),
        )
        db.execute(
            """INSERT INTO recording_admissions(job_id,room_id,anchor_uid,nickname,web_rid,observed_at)
               VALUES(?,?,?,'测试主播',?,?)""",
            (job_id, room_id, anchor_uid, room_id, started_at),
        )
    return store, root, capture_dir, dict(
        job_id=job_id, target_id=target_id, session_key=session_key,
        room_id=room_id, anchor_uid=anchor_uid, run_id=run_id, started_at=started_at,
    )


def _drive_media_queue(store, *, clock=None, max_rounds=40):
    import threading
    from src.orchestrator import media_queue, segment_checks
    now_fn = clock or (lambda: 1700001000.0)
    cancel = threading.Event()
    for _ in range(max_rounds):
        rows = store.rows(
            """SELECT job_id, segment_index, phase FROM segment_checks
               WHERE phase IN ('ready','retry','validated','publishing','review')
                  OR (phase='archived' AND cleanup_at IS NULL)"""
        )
        if not rows:
            break
        for row in rows:
            media_queue.process(store, (row["job_id"], row["segment_index"]), now_fn, cancel)


def test_in_place_fmp4_verification_zero_copy_and_staged_state(tmp_path, media_tools):
    store, root, capture_dir, ctx = _setup_staged_job(tmp_path)
    try:
        part1 = _make_fmp4(media_tools.ffmpeg, capture_dir / "part_000001.mp4", duration=2)
        ident = file_identity(part1.stat())
        store.record_event(ctx["job_id"], {
            "event": "segment_started", "event_id": "e1", "event_seq": 1,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1),
            "timestamp": ctx["started_at"], "playback_started_at": ctx["started_at"],
            "room_identity_status": "verified",
        }, now=ctx["started_at"])
        store.record_event(ctx["job_id"], {
            "event": "segment_handed_off", "event_id": "e2", "event_seq": 2,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1), "closed": True,
            "source_identity": ident, "start_identity": {"room_identity_status": "verified"},
            "timestamp": ctx["started_at"] + 2.0, "room_identity_status": "verified",
        }, now=ctx["started_at"] + 2.0)

        _drive_media_queue(store, clock=lambda: ctx["started_at"] + 5.0)

        # 健康 fMP4 录中就地验片：零 .check-*.tmp 副本、源片留在 _录制中/、场次目录无 001.mp4。
        assert list(capture_dir.glob(".check-*.tmp")) == []
        assert part1.is_file()
        assert list(root.glob("*/*/001.mp4")) == []
        seg = store.row("SELECT * FROM segments WHERE job_id=? AND segment_index=1", (ctx["job_id"],))
        chk = store.row("SELECT * FROM segment_checks WHERE job_id=? AND segment_index=1", (ctx["job_id"],))
        assert seg["archive_state"] == "staged"
        assert seg["file_path"] is None
        assert seg["status"] == "finished"
        assert chk["phase"] == "staged"
        assert chk["work"] is None
        decoded = json.loads(chk["decoded"])
        assert decoded["is_standard_mp4"] is False
        assert decoded["file_path"] == str(part1)
        assert decoded["identity"] == ident
        assert len(decoded["signature"]) == 10
    finally:
        store.close()


def test_salvage_truncated_fmp4_creates_standard_copy(tmp_path, media_tools):
    store, root, capture_dir, ctx = _setup_staged_job(tmp_path)
    try:
        part1 = _make_fmp4(media_tools.ffmpeg, capture_dir / "part_000001.mp4", duration=3)
        # 在完整 fMP4 尾部追加半个破损 moof 块，模拟断电截断。
        with part1.open("ab") as f:
            f.write((1024).to_bytes(4, "big") + b"moof" + b"\x00" * 32)
        ident = file_identity(part1.stat())
        store.record_event(ctx["job_id"], {
            "event": "segment_started", "event_id": "e1", "event_seq": 1,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1),
            "timestamp": ctx["started_at"], "playback_started_at": ctx["started_at"],
            "room_identity_status": "verified",
        }, now=ctx["started_at"])
        store.record_event(ctx["job_id"], {
            "event": "segment_handed_off", "event_id": "e2", "event_seq": 2,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1), "closed": False,
            "interruption_reason": "power_loss",
            "source_identity": ident, "start_identity": {"room_identity_status": "verified"},
            "timestamp": ctx["started_at"] + 3.0, "room_identity_status": "verified",
        }, now=ctx["started_at"] + 3.0)

        _drive_media_queue(store, clock=lambda: ctx["started_at"] + 5.0)

        chk = store.row("SELECT * FROM segment_checks WHERE job_id=? AND segment_index=1", (ctx["job_id"],))
        assert chk["phase"] == "staged"
        assert chk["work"] is not None and Path(chk["work"]).is_file()
        decoded = json.loads(chk["decoded"])
        assert decoded["is_standard_mp4"] is True
        assert decoded["file_path"] == chk["work"]
        _strict_decode(media_tools.ffmpeg, Path(chk["work"]), audio=True)
    finally:
        store.close()


def test_offline_tail_false_alarm_exempted_at_staged_phase(tmp_path, media_tools):
    from src.orchestrator import quality_decisions, segment_checks
    store, root, capture_dir, ctx = _setup_staged_job(tmp_path)
    try:
        t0 = ctx["started_at"]
        part1 = _make_fmp4(media_tools.ffmpeg, capture_dir / "part_000001.mp4", duration=3)
        ident = file_identity(part1.stat())
        store.record_event(ctx["job_id"], {
            "event": "segment_started", "event_id": "e1", "event_seq": 1,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1),
            "timestamp": t0, "playback_started_at": t0,
            "room_identity_status": "verified",
        }, now=t0)
        # 录中模拟下播前静止假告警 + 停帧假告警。
        store.record_event(ctx["job_id"], {
            "event": "segment_quality_warning", "event_id": "e2", "event_seq": 2,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "flag": "static_picture", "continued": False,
            "static_interval": 1, "suspected_start_time": t0 + 2.0, "timestamp": t0 + 2.5,
        }, now=t0 + 2.5)
        store.record_event(ctx["job_id"], {
            "event": "segment_quality_warning", "event_id": "e3", "event_seq": 3,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "flag": "terminal_stall", "static_interval": 1,
            "suspected_start_time": t0 + 2.8, "timestamp": t0 + 3.0,
        }, now=t0 + 3.0)
        store.record_event(ctx["job_id"], {
            "event": "segment_handed_off", "event_id": "e4", "event_seq": 4,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(part1), "closed": True,
            "playback_started_at": t0,
            "tail": {
                "reason": "video_frozen", "last_media_at": t0 + 2.8, "last_media_mono": 100.0,
                "static_interval": 1, "frozen_frame_seq": 45, "closed_frame_seq": 45,
            },
            "source_identity": ident, "start_identity": {"room_identity_status": "verified"},
            "timestamp": t0 + 3.0, "room_identity_status": "verified",
        }, now=t0 + 3.0)
        with store.transaction() as db:
            db.execute(
                """INSERT INTO tail_room_checks(job_id,last_live,first_ended,confirmed_at,confirmed_mono)
                   VALUES(?,?,?,?,?)""",
                (ctx["job_id"], t0 + 1.0, t0 + 3.0, t0 + 5.0, 102.2),
            )
            db.execute(
                """UPDATE jobs SET status='finished_with_warnings',exit_code=0,stop_reason='anchor_offline',
                   ended_at=?,collection_complete=1 WHERE id=?""",
                (t0 + 5.0, ctx["job_id"]),
            )
            matching = [json.loads(r[0]) for r in db.execute("SELECT payload FROM events WHERE job_id=?", (ctx["job_id"],))]
            segment_checks.settle_tails(db, ctx["job_id"], matching, True, scan_interval=30)

        _drive_media_queue(store, clock=lambda: t0 + 6.0)

        # 刚进入 staged 暂存态即自动豁免自然下播假告警，任务恢复 finished。
        row = store.row(
            """SELECT s.*, q.ignored, q.effective_count FROM segments s
               LEFT JOIN segment_quality q USING(job_id,segment_index)
               WHERE s.job_id=? AND s.segment_index=1""",
            (ctx["job_id"],),
        )
        assert row["archive_state"] == "staged"
        assert set(json.loads(row["ignored"])) == {2, 3}
        assert row["effective_count"] == 0
        assert quality_decisions.effective(row) == []
        job = store.row("SELECT status FROM jobs WHERE id=?", (ctx["job_id"],))
        assert job["status"] == "finished"
    finally:
        store.close()


def test_bad_segment_stages_review_without_writing_session_dir(tmp_path):
    from src.orchestrator import segment_checks
    from src.orchestrator.storage import ControlError
    store, root, capture_dir, ctx = _setup_staged_job(tmp_path)
    try:
        bad = capture_dir / "part_000001.mp4"
        bad.write_bytes(b"not a valid mp4 payload at all")
        ident = file_identity(bad.stat())
        store.record_event(ctx["job_id"], {
            "event": "segment_started", "event_id": "e1", "event_seq": 1,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(bad),
            "timestamp": ctx["started_at"], "playback_started_at": ctx["started_at"],
            "room_identity_status": "verified",
        }, now=ctx["started_at"])
        store.record_event(ctx["job_id"], {
            "event": "segment_handed_off", "event_id": "e2", "event_seq": 2,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "file_path": str(bad), "closed": True,
            "source_identity": ident, "start_identity": {"room_identity_status": "verified"},
            "timestamp": ctx["started_at"] + 2.0, "room_identity_status": "verified",
        }, now=ctx["started_at"] + 2.0)

        _drive_media_queue(store, clock=lambda: ctx["started_at"] + 5.0)

        seg = store.row("SELECT * FROM segments WHERE job_id=? AND segment_index=1", (ctx["job_id"],))
        chk = store.row("SELECT * FROM segment_checks WHERE job_id=? AND segment_index=1", (ctx["job_id"],))
        assert seg["archive_state"] == "staged_review"
        assert chk["phase"] == "held"
        assert list(root.glob("*/*/待核对/*")) == []
        # 录中暂存坏片尚未收尾占位落盘，严禁触发手动重新校验。
        with store.transaction() as db:
            with pytest.raises(ControlError):
                segment_checks.control(db, "recheck", ctx["job_id"],
                                       {"segment_index": 1, "version": chk["version"]}, now=ctx["started_at"] + 10.0)
    finally:
        store.close()


def _add_job(store, root, *, job_id, target_id, session_key, room_id, anchor_uid,
             run_id, capture_id, started_at):
    capture_dir = root / "_录制中" / job_id / run_id / capture_id
    capture_dir.mkdir(parents=True, exist_ok=True)
    (capture_dir / "capture.json").write_text(json.dumps({
        "job_id": job_id, "run_id": run_id, "directory": str(capture_dir),
        "media_format": "fragmented_mp4", "pattern": "part_%06d.mp4",
        "room_id": room_id, "anchor_uid": anchor_uid, "generation": 1,
        "start_index": 1, "registered_at": started_at,
    }), encoding="utf-8")
    (capture_dir / "capture.verified").write_text(str(started_at), encoding="ascii")
    with store.transaction() as db:
        db.execute(
            """INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at,started_at,
               worker_run_id,recording_root)
               VALUES(?,?,?,?,'starting',?,?,?,?)""",
            (job_id, target_id, session_key, room_id, started_at, started_at, run_id, str(root)),
        )
        db.execute(
            """INSERT INTO recording_admissions(job_id,room_id,anchor_uid,nickname,web_rid,observed_at)
               VALUES(?,?,?,'测试主播',?,?)""",
            (job_id, room_id, anchor_uid, room_id, started_at),
        )
    return capture_dir


def _emit_segment(store, *, job_id, run_id, seg_idx, path: Path, started_at, ended_at,
                  closed=True, interruption_reason=None, seq_base=1, extra_warnings=(),
                  tail=None, identity_status="verified"):
    ident = file_identity(path.stat())
    seq = seq_base
    store.record_event(job_id, {
        "event": "segment_started", "event_id": f"{job_id}_{seg_idx}_s", "event_seq": seq,
        "job_id": job_id, "run_id": run_id, "generation_id": 1,
        "segment_index": seg_idx, "file_path": str(path),
        "timestamp": started_at, "playback_started_at": started_at,
        "room_identity_status": identity_status,
    }, now=started_at)
    for w_idx, w in enumerate(extra_warnings, 1):
        seq += 1
        store.record_event(job_id, {
            "event": "segment_quality_warning", "event_id": f"{job_id}_{seg_idx}_w{w_idx}",
            "event_seq": seq, "job_id": job_id, "run_id": run_id, "generation_id": 1,
            "segment_index": seg_idx, **w,
        }, now=w.get("timestamp", ended_at))
    seq += 1
    handoff = {
        "event": "segment_handed_off", "event_id": f"{job_id}_{seg_idx}_h", "event_seq": seq,
        "job_id": job_id, "run_id": run_id, "generation_id": 1,
        "segment_index": seg_idx, "file_path": str(path), "closed": closed,
        "source_identity": ident, "start_identity": {"room_identity_status": identity_status},
        "timestamp": ended_at, "playback_started_at": started_at,
        "room_identity_status": identity_status,
    }
    if interruption_reason:
        handoff["interruption_reason"] = interruption_reason
    if tail:
        handoff["tail"] = tail
    store.record_event(job_id, handoff, now=ended_at)
    return seq


def test_unified_merge_grace_and_short_reopen_cross_job_consolidation(tmp_path, media_tools, monkeypatch):
    """自然下播（含仅录制主播）先等 5 分钟静默期；短断复播跨两 job 合并为同一 001.mp4 并清理暂存目录。"""
    from src.orchestrator import session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700000000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                      path=p1, started_at=t0, ended_at=t0 + 2.0)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='anchor_offline',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 3.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="anchor_offline", now=t0 + 3.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 4.0)

        # 未开投稿的仅录制主播同样先进入 waiting_merge 等待 5 分钟静默期，期间不提前合卷。
        sess = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
        assert sess["status"] == "waiting_merge"
        assert store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=?", key) == []

        # 2 分钟后同 room_id 短断复播，启动第 2 个 job 录出第 2 段并自然下播。
        t1 = t0 + 120.0
        with store.transaction() as db:
            session_ledger.reopen(db, key, t1)
        job2 = "1" * 32
        run2 = "run_2_" + "c" * 32
        cap2 = _add_job(store, root, job_id=job2, target_id=ctx["target_id"], session_key=ctx["session_key"],
                        room_id=ctx["room_id"], anchor_uid=ctx["anchor_uid"], run_id=run2,
                        capture_id="capture_" + "d" * 32, started_at=t1)
        p2 = _make_fmp4(media_tools.ffmpeg, cap2 / "part_000001.mp4", duration=3)
        _emit_segment(store, job_id=job2, run_id=run2, seg_idx=1, path=p2, started_at=t1, ended_at=t1 + 3.0,
                      extra_warnings=[{
                          "flag": "live_panel_obstruction", "suspected_start_time": t1 + 1.0,
                          "timestamp": t1 + 1.2,
                      }])
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='anchor_offline',ended_at=?,collection_complete=1 WHERE id=?",
                       (t1 + 4.0, job2))
            session_ledger.close_session(db, *key, reason="anchor_offline", now=t1 + 4.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t1 + 5.0)
        assert store.row("SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?", key)["status"] == "waiting_merge"

        # 静默期满后推进至 merging，执行合卷与清源。
        t_done = t1 + 310.0
        with store.transaction() as db:
            session_ledger.promote_merge_window(db, *key, now=t_done)
        assert store.row("SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?", key)["status"] == "merging"

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t_done)
        while mgr.step_once():
            pass

        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert len(vols) == 1
        vol = vols[0]
        assert vol["state"] == "published"
        assert vol["sources_cleaned"] == 1
        assert vol["file_name"] == "001.mp4"
        assert vol["source_count"] == 2
        assert Path(vol["file_path"]).is_file()
        _strict_decode(media_tools.ffmpeg, Path(vol["file_path"]), audio=True)

        # 源小片已自动删除，且空任务目录已回收。
        assert not p1.exists() and not p2.exists()
        assert not (root / "_录制中" / ctx["job_id"]).exists()
        assert not (root / "_录制中" / job2).exists()

        # 卷内质量标记已按第 2 段实测 media_offset 精确换算。
        flags = json.loads(vol["quality_flags_json"])
        manifest = json.loads(vol["source_manifest"])
        assert len(flags) == 1 and flags[0]["flag"] == "live_panel_obstruction"
        assert flags[0]["offset_sec"] == pytest.approx(manifest[1]["media_offset"] + 1.0, abs=0.05)

        # 场次最终收尾为 only_record。
        assert store.row("SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?", key)["status"] == "only_record"
    finally:
        store.close()


def test_bucketing_interrupted_review_placeholder_and_manual_recheck_slot(tmp_path, media_tools, monkeypatch):
    """验证中断片并卷、参数变化断卷、坏片统一占位顺排及事后人工重新校验补位（不反拆旧卷）。"""
    from src.orchestrator import segment_checks, session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700010000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        # 段1（正常2s）+ 段2（可播中断2s，编码兼容）→ 合入 001.mp4 (contains_interrupted=1)
        # 段3（合法mp4但身份待核对→staged_review）→ 占位 待核对/002-待核对.mp4
        # 段4（正常2s）→ 003.mp4
        # 段5（纯视频2s，无音轨参数变化）→ 004.mp4
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2)
        p3 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000003.mp4", duration=2)
        p4 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000004.mp4", duration=2)
        p5 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000005.mp4", duration=2, audio=False)

        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                            path=p2, started_at=t0 + 5.0, ended_at=t0 + 7.0, closed=True,
                            interruption_reason="video_frozen", seq_base=seq + 1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=3,
                            path=p3, started_at=t0 + 10.0, ended_at=t0 + 12.0,
                            identity_status="unconfirmed", seq_base=seq + 1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=4,
                            path=p4, started_at=t0 + 15.0, ended_at=t0 + 17.0, seq_base=seq + 1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=5,
                            path=p5, started_at=t0 + 20.0, ended_at=t0 + 22.0, seq_base=seq + 1)

        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 23.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 23.0, merge_grace_sec=300)

        _drive_media_queue(store, clock=lambda: t0 + 24.0)

        # 手动停止零等待立即进入 merging。
        assert store.row("SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?", key)["status"] == "merging"

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t0 + 25.0)
        while mgr.step_once():
            pass

        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["kind"], v["state"], v["file_name"]) for v in vols] == [
            (1, "normal", "published", "001.mp4"),
            (2, "review", "review_saved", "002-待核对.mp4"),
            (3, "normal", "published", "003.mp4"),
            (4, "normal", "published", "004.mp4"),
        ]
        assert vols[0]["source_count"] == 2 and vols[0]["contains_interrupted"] == 1
        assert vols[3]["has_audio"] == 0
        assert Path(vols[1]["file_path"]).is_file()
        session_dir = Path(vols[0]["file_path"]).parent
        assert (session_dir / "待核对说明.txt").is_file()

        # 手停后同场再次手动开录一段（单中断片成卷保留 -中断），旧卷 001/002/003/004 纹丝不动，新卷顺延 005-中断.mp4。
        old_v1_id = vols[0]["file_identity"]
        t_re = t0 + 60.0
        with store.transaction() as db:
            session_ledger.reopen(db, key, t_re)
        job2 = "2" * 32
        run2 = "run_2_" + "e" * 32
        cap2 = _add_job(store, root, job_id=job2, target_id=ctx["target_id"], session_key=ctx["session_key"],
                        room_id=ctx["room_id"], anchor_uid=ctx["anchor_uid"], run_id=run2,
                        capture_id="capture_" + "f" * 32, started_at=t_re)
        p6 = _make_fmp4(media_tools.ffmpeg, cap2 / "part_000001.mp4", duration=2)
        _emit_segment(store, job_id=job2, run_id=run2, seg_idx=1, path=p6,
                      started_at=t_re, ended_at=t_re + 2.0, closed=True, interruption_reason="stall")
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t_re + 3.0, job2))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t_re + 3.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t_re + 4.0)
        while mgr.step_once():
            pass

        vols2 = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert len(vols2) == 5
        assert vols2[0]["file_identity"] == old_v1_id
        assert (vols2[4]["volume_index"], vols2[4]["kind"], vols2[4]["state"], vols2[4]["file_name"]) == (
            5, "aborted", "published", "005-中断.mp4",
        )
    finally:
        store.close()


def test_merge_failure_degrades_to_standard_mp4_and_shifts_planned_indices(tmp_path, media_tools, monkeypatch):
    """辅助 Seam 故障注入：单批合卷重试耗尽后逐片 FFmpeg 转标准 MP4 降级直发，后续 planned 卷顺延号无冲突。"""
    from src.orchestrator import session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700020000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        # 2 段双轨（合为第 1 卷）+ 1 段纯视频（独立第 2 卷）
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2)
        p3 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000003.mp4", duration=2, audio=False)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                            path=p2, started_at=t0 + 2.0, ended_at=t0 + 4.0, seq_base=seq + 1)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=3,
                      path=p3, started_at=t0 + 5.0, ended_at=t0 + 7.0, seq_base=seq + 1)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 8.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 8.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 9.0)

        # 故障注入：仅当尝试合并 2 段批次时持续抛出不可恢复媒体封装失败；单段正常放行。
        def flaky_runner(manifest_path, **kwargs):
            data = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
            if len(data["sources"]) > 1:
                raise finalizer_process.ProcessFailure("media_invalid", "injected mux failure")
            return finalizer_process.run_process(manifest_path, **kwargs)

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t0 + 10.0, run_finalizer=flaky_runner)
        while mgr.step_once():
            pass

        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["file_name"], v["state"], v["degraded_from_merge"]) for v in vols] == [
            (1, "001.mp4", "published", 1),
            (2, "002.mp4", "published", 1),
            (3, "003.mp4", "published", 0),
        ]
        # 降级发布的两个原片均为标准 MP4（非 fMP4），且全片严解码通过。
        for v in vols:
            assert v["sources_cleaned"] == 1
            p = Path(v["file_path"])
            assert p.is_file()
            _strict_decode(media_tools.ffmpeg, p, audio=bool(v["has_audio"]))
    finally:
        store.close()


def test_companion_spans_jump_baidu_and_bilibili_delivery_on_merged_volume(tmp_path, media_tools, monkeypatch):
    """端到端主 Seam：跨短断复播合卷后，伴随空档跳秒、百度跨轮核对与 B 站自动冻结清单全部打通。"""
    from src.companion.archive_writer import COMPANION_SUBDIR, META_FILE
    from src.companion.reader import _locate_segment
    from src.companion.visitors import VISITORS
    from src.orchestrator import (
        baidu_evidence,
        baidu_ledger,
        playback,
        segment_checks,
        session_deliveries,
        session_ledger,
        simulator_volumes,
    )
    from src.orchestrator.segment_uploads import SegmentUploads

    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700030000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    deployment = "11111111-1111-4111-8111-111111111111"
    (tmp_path / "settings.json").write_text(json.dumps({"upload_deployment": deployment}), encoding="utf-8")
    bili_binding = json.dumps({
        "deployment": deployment, "category_id": 17, "media_source": "simulator",
        "account": {"id": "acc1", "remote_user_id": "12345", "name": "B站号"},
    })
    baidu_binding = json.dumps({
        "deployment": deployment, "parent": "/直播备份",
        "account": {"id": "bd1", "remote_user_id": "67890", "name": "网盘号"},
        "include_companion": True, "include_companion_raw": False, "include_origin_stream": False,
    })
    try:
        with store.transaction() as db:
            db.execute("INSERT INTO posting_settings(target_id,enabled,media_source,binding) VALUES(?,1,'simulator',?)",
                       (ctx["target_id"], bili_binding))
            db.execute("INSERT INTO baidu_settings(target_id,enabled,revision,binding) VALUES(?,1,1,?)",
                       (ctx["target_id"], baidu_binding))

        # 第 1 轮录制 2s 后自然下播。
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                      path=p1, started_at=t0, ended_at=t0 + 2.0)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='anchor_offline',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 3.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="anchor_offline", now=t0 + 3.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 4.0)

        # 2 分钟后短断复播第 2 轮，录 3s（带尾片假告警＋1 条真实遮挡标记）再自然下播。
        t1 = t0 + 120.0
        with store.transaction() as db:
            session_ledger.reopen(db, key, t1, scan=30)
        job2 = "3" * 32
        run2 = "run_2_" + "a" * 32
        cap2 = _add_job(store, root, job_id=job2, target_id=ctx["target_id"], session_key=ctx["session_key"],
                        room_id=ctx["room_id"], anchor_uid=ctx["anchor_uid"], run_id=run2,
                        capture_id="capture_" + "c" * 32, started_at=t1)
        p2 = _make_fmp4(media_tools.ffmpeg, cap2 / "part_000001.mp4", duration=3)
        _emit_segment(
            store, job_id=job2, run_id=run2, seg_idx=1, path=p2, started_at=t1, ended_at=t1 + 3.0,
            extra_warnings=[
                {"flag": "live_panel_obstruction", "suspected_start_time": t1 + 0.8, "timestamp": t1 + 1.0},
                {"flag": "terminal_stall", "suspected_start_time": t1 + 2.8, "timestamp": t1 + 3.0},
            ],
            tail={
                "reason": "video_frozen", "last_media_at": t1 + 2.8, "last_media_mono": 200.0,
                "static_interval": 1, "frozen_frame_seq": 45, "closed_frame_seq": 45,
            },
        )
        with store.transaction() as db:
            db.execute("INSERT INTO tail_room_checks(job_id,last_live,first_ended,confirmed_at,confirmed_mono) VALUES(?,?,?,?,?)",
                       (job2, t1 + 1.0, t1 + 3.0, t1 + 5.0, 202.2))
            db.execute("UPDATE jobs SET status='finished_with_warnings',exit_code=0,stop_reason='anchor_offline',ended_at=?,collection_complete=1 WHERE id=?",
                       (t1 + 5.0, job2))
            matching = [json.loads(r[0]) for r in db.execute("SELECT payload FROM events WHERE job_id=?", (job2,))]
            segment_checks.settle_tails(db, job2, matching, True, scan_interval=30)
            session_ledger.close_session(db, *key, reason="anchor_offline", now=t1 + 5.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t1 + 6.0)

        # 5 分钟静默期满推进合卷。
        t_done = t1 + 310.0
        with store.transaction() as db:
            session_ledger.promote_merge_window(db, *key, now=t_done)
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t_done)
        while mgr.step_once():
            pass

        # 1. 验证伴随多段空档 spans 精准跳秒定位。
        with store.read_snapshot() as db:
            segs = playback.room_segments(db, ctx["target_id"], ctx["room_id"], ctx["anchor_uid"])
        assert len(segs) == 1
        assert segs[0]["file_name"] == "001.mp4"
        assert len(segs[0]["spans"]) == 2
        loc1, err1 = _locate_segment(t0 + 1.0, segs)
        assert err1 is None and loc1["file_name"] == "001.mp4" and loc1["offset_sec"] == pytest.approx(1.0, abs=0.05)
        loc_gap, err_gap = _locate_segment(t0 + 60.0, segs)
        assert loc_gap is None and err_gap == "片间空档"
        loc2, err2 = _locate_segment(t1 + 1.5, segs)
        assert err2 is None and loc2["file_name"] == "001.mp4"
        assert loc2["offset_sec"] == pytest.approx(segs[0]["spans"][1][2] + 1.5, abs=0.05)

        # 2. 验证百度网盘整单核对（含伴随 meta.json 片单 + 跨两轮复播核对 + 合卷成片清单）。
        sess = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
        assert sess["status"] == "checking"
        session_dir = Path(sess["recording_directory"])
        comp_dir = session_dir / COMPANION_SUBDIR
        comp_dir.mkdir(parents=True, exist_ok=True)
        vgen = "a" * 32
        (comp_dir / VISITORS).write_text("{}\n", encoding="utf-8")
        meta = {
            "anchor_uid": ctx["anchor_uid"], "room_id": ctx["room_id"], "session_key": ctx["session_key"],
            "visitor_generation": vgen, "state": "finished", "started_at": t0, "ended_at": t1 + 6.0,
            "capture_end_reason": "anchor_offline", "visitors_sealed": True, "visitor_pending": False,
            "visitor_incomplete": False, "message_count": 0, "visitor_count": 0,
            "gaps": [{"started_at": t0 + 5.0, "ended_at": t1, "reason": "session_reopened"}],
            "rank_health": {"thousand": {"failures": 0}, "audience34": {"failures": 0}},
            "segments": segs,
        }
        (comp_dir / META_FILE).write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(target_id,session_key,anchor_uid,room_id,state,directory,
                   message_count,thousand_changes,audience34_changes,gap_count,updated_at)
                   VALUES(?,?,?,?,'finished',?,0,0,0,1,?)""",
                (*key, ctx["anchor_uid"], ctx["room_id"], str(comp_dir), t1 + 10.0),
            )
            db.execute(
                """UPDATE baidu_reopen_history
                   SET finished=1,previous_at=?,resumed_at=?,first_end=?,confirmed=?,scan=30,ended_interval=10
                   WHERE target_id=? AND session_key=? AND seq=1""",
                (t0 + 5.0, t1, t0 + 2.5, t0 + 3.5, *key),
            )
            db.execute("INSERT INTO baidu_companion_generations VALUES(?,?,?,?,?)",
                       (*key, ctx["anchor_uid"], ctx["room_id"], vgen))
            db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=?", (ctx["target_id"], ctx["room_id"]))
            bd_row = dict(db.execute("SELECT * FROM baidu_deliveries WHERE target_id=? AND session_key=?", key).fetchone())
        proof = baidu_evidence.inspect(store, bd_row, t_done + 1.0)
        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        assert proof["videos"] == {"001.mp4": json.loads(vol["file_identity"])}

        # 3. 验证 B 站整场自动投稿冻结清单：消费合卷 001.mp4 且质量标记仅留真实遮挡、无尾片假告警。
        class _DummyRuntime:
            def __init__(self, s, data_dir):
                self.store = s
                self.state = "running"
                self.config = type("Cfg", (), {"data_dir": data_dir})()

        runtime = _DummyRuntime(store, tmp_path)
        uploads = SegmentUploads(runtime, core=None, output_dir=root)
        deliverer = session_deliveries.SessionDeliveries(runtime, uploads, clock=lambda: t_done + 2.0)
        record_id = deliverer.prepare(dict(sess))
        assert record_id is not None
        delivery = store.row("SELECT * FROM deliveries WHERE id=?", (record_id,))
        frozen = json.loads(delivery["frozen"])
        assert len(frozen["clips"]) == 1
        assert frozen["clips"][0]["asset_kind"] == "simulator"
        assert frozen["clips"][0]["volume_index"] == 1
        assert Path(frozen["clips"][0]["file"]["path"]).name == "001.mp4"
        qflags = frozen["clips"][0]["quality_flags"]
        assert [f["flag"] for f in qflags] == ["live_panel_obstruction"]
        da_rows = store.rows("SELECT * FROM delivery_assets WHERE delivery_id=?", (record_id,))
        assert len(da_rows) == 1 and da_rows[0]["asset_kind"] == "simulator" and da_rows[0]["volume_index"] == 1
    finally:
        store.close()


def test_manual_recheck_restores_placeholder_and_crash_recovery_is_idempotent(tmp_path, media_tools, monkeypatch):
    """验证人工重新校验将 待核对/002-待核对.mp4 补发为标准 MP4 002.mp4（不反拆 001/003）以及崩溃恢复幂等性。"""
    from src.orchestrator import segment_checks, session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700040000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2)
        p3 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000003.mp4", duration=2)

        # 段 2 在录中通过人工 mark-review 标成待核对（其原片本身完好且身份可信，事后人工重新校验可救活）。
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                            path=p2, started_at=t0 + 3.0, ended_at=t0 + 5.0, seq_base=seq + 1)
        with store.transaction() as db:
            chk2 = segment_checks.get(db, (ctx["job_id"], 2))
            segment_checks.control(db, "mark-review", ctx["job_id"],
                                   {"segment_index": 2, "version": chk2["version"]}, now=t0 + 5.5)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=3,
                      path=p3, started_at=t0 + 6.0, ended_at=t0 + 8.0, seq_base=seq + 1)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 9.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 9.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 10.0)

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t0 + 11.0)
        while mgr.step_once():
            pass

        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["kind"], v["state"], v["file_name"]) for v in vols] == [
            (1, "normal", "published", "001.mp4"),
            (2, "review", "review_saved", "002-待核对.mp4"),
            (3, "normal", "published", "003.mp4"),
        ]
        v1_id, v3_id = vols[0]["file_identity"], vols[2]["file_identity"]

        # 收尾落盘后，对占位卷 2 发起人工重新校验。
        with store.transaction() as db:
            chk2 = segment_checks.get(db, (ctx["job_id"], 2))
            segment_checks.control(db, "recheck", ctx["job_id"],
                                   {"segment_index": 2, "version": chk2["version"]}, now=t0 + 20.0)
        _drive_media_queue(store, clock=lambda: t0 + 21.0)

        vols_after = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["kind"], v["state"], v["file_name"]) for v in vols_after] == [
            (1, "normal", "published", "001.mp4"),
            (2, "normal", "published", "002.mp4"),
            (3, "normal", "published", "003.mp4"),
        ]
        assert vols_after[0]["file_identity"] == v1_id
        assert vols_after[2]["file_identity"] == v3_id
        _strict_decode(media_tools.ffmpeg, Path(vols_after[1]["file_path"]), audio=True)

        # 崩溃恢复幂等性：模拟某卷处于 preparing + 残留工作目录后执行 recover_all，能清理残留并恢复 planned。
        stale_work = root / "_录制中" / "sim_work" / ("f" * 32)
        stale_work.mkdir(parents=True, exist_ok=True)
        (stale_work / "manifest.json").write_text("{}", encoding="utf-8")
        owner = file_identity(stale_work.stat())[:2]
        with store.transaction() as db:
            db.execute(
                """INSERT INTO simulator_volumes(
                    target_id,session_key,volume_index,recording_root,anchor_uid,room_id,batch_seq,
                    kind,file_name,file_path,source_manifest,source_count,state,work_dir,work_owner,
                    planned_peak_bytes,created_at,updated_at)
                   VALUES(?,?,99,?,?,?,9,'normal','099.mp4',?,'[]',1,'preparing',?,?,0,1,1)""",
                (*key, str(root), ctx["anchor_uid"], ctx["room_id"],
                 str(Path(vols_after[0]["file_path"]).parent / "099.mp4"), str(stale_work), json.dumps(owner)),
            )
        simulator_volumes.recover_all(store, now=t0 + 30.0)
        assert not stale_work.exists()
        rec = store.row("SELECT state, work_owner FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=99", key)
        assert rec["state"] == "planned" and rec["work_owner"] is None
    finally:
        store.close()


def test_bucket_split_by_size_and_duration_thresholds(tmp_path, media_tools, monkeypatch):
    """验证体积上限（约 3.0 GiB / 硬上限 3.15 GiB）与时长上限（4 小时）先到先切卷并各自输出标准 MP4。"""
    from src.orchestrator import session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700050000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        # 合成 4 段各 2 秒的真实 fMP4，先用时长上限=4.5s 触发 2+2 切卷；再用体积上限触发单段切卷。
        paths = [
            _make_fmp4(media_tools.ffmpeg, cap1 / f"part_{i:06d}.mp4", duration=2)
            for i in range(1, 5)
        ]
        seq = 1
        for i, p in enumerate(paths, start=1):
            seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=i,
                                path=p, started_at=t0 + (i - 1) * 3.0, ended_at=t0 + (i - 1) * 3.0 + 2.0,
                                seq_base=seq) + 1
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 20.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 20.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 21.0)

        # 缩小阈值：4.5s 时长上限 -> 前 2 段（4s）落 001.mp4，后 2 段（4s）落 002.mp4。
        created = simulator_volumes.plan_session(
            store, key, now=t0 + 22.0,
            target_bytes=500 * 1024 * 1024,
            max_bytes=600 * 1024 * 1024,
            max_duration_sec=4.5,
        )
        assert created == [1, 2]
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t0 + 23.0)
        while mgr.step_once():
            pass
        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["state"], v["source_count"], v["file_name"]) for v in vols] == [
            (1, "published", 2, "001.mp4"),
            (2, "published", 2, "002.mp4"),
        ]
        for v in vols:
            assert v["sources_cleaned"] == 1
            _strict_decode(media_tools.ffmpeg, Path(v["file_path"]), audio=True)

        # 再验证体积切点：清空后的 cap1 已被自动回收，重开新目录验证 2 段总大小超过缩小版 max_bytes -> 各自独立成卷 003.mp4 / 004.mp4。
        assert not cap1.exists()
        cap1.mkdir(parents=True, exist_ok=True)
        (cap1 / "capture.json").write_text(json.dumps({
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "directory": str(cap1),
            "pattern": "part_%06d.mp4", "room_id": ctx["room_id"], "anchor_uid": ctx["anchor_uid"],
            "generation": 1, "start_index": 1, "registered_at": t0, "media_format": "fragmented_mp4",
        }, ensure_ascii=False), encoding="utf-8")
        s1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000005.mp4", duration=2)
        s2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000006.mp4", duration=2)
        one_size = s1.stat().st_size
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=5,
                            path=s1, started_at=t0 + 30.0, ended_at=t0 + 32.0, seq_base=seq) + 1
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=6,
                      path=s2, started_at=t0 + 33.0, ended_at=t0 + 35.0, seq_base=seq)
        _drive_media_queue(store, clock=lambda: t0 + 36.0)
        created2 = simulator_volumes.plan_session(
            store, key, now=t0 + 37.0,
            target_bytes=one_size,
            max_bytes=int(one_size * 1.3),
            max_duration_sec=14400.0,
        )
        assert created2 == [3, 4]
        while mgr.step_once():
            pass
        vols2 = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index>=3 ORDER BY volume_index", key)
        assert [(v["volume_index"], v["state"], v["source_count"], v["file_name"]) for v in vols2] == [
            (3, "published", 1, "003.mp4"),
            (4, "published", 1, "004.mp4"),
        ]
    finally:
        store.close()


def test_deferred_space_and_automatic_recovery(tmp_path, media_tools, monkeypatch):
    """验证磁盘空间低于安全水位时进入 deferred_space 退避，空间恢复后自动合卷发布不降级。"""
    from src.orchestrator import session_ledger, simulator_volumes
    from src.origin_stream import space as origin_space
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700060000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                      path=p2, started_at=t0 + 3.0, ended_at=t0 + 5.0, seq_base=seq + 1)
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (t0 + 6.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 6.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 7.0)

        # 模拟低磁盘空间（低于 10 GiB 安全线）。
        fake_free = [500 * 1024 * 1024]
        monkeypatch.setattr(origin_space, "disk_free", lambda _path: fake_free[0])
        now_box = [t0 + 8.0]
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: now_box[0])
        assert mgr.step_once() is True
        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        assert vol["state"] == "deferred_space"
        assert vol["degraded_from_merge"] == 0
        assert vol["retry_at"] > now_box[0]
        assert p1.exists() and p2.exists()

        # 恢复磁盘空间并越过退避重试时间，应自动完成合卷与清源。
        fake_free[0] = 50 * 1024 * 1024 * 1024
        now_box[0] = float(vol["retry_at"]) + 1.0
        while mgr.step_once():
            pass
        vol_done = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        assert vol_done["state"] == "published"
        assert vol_done["degraded_from_merge"] == 0
        assert vol_done["sources_cleaned"] == 1
        assert not p1.exists() and not p2.exists()
        _strict_decode(media_tools.ffmpeg, Path(vol_done["file_path"]), audio=True)
    finally:
        store.close()


def test_console_api_simulator_volumes_live_staged_and_post_merge(tmp_path, media_tools, monkeypatch):
    """验证控制台 HTTP 契约：录中暂存预览/禁单传禁重验、合卷后成片列表/总览计数/占位复验接口。"""
    import time
    import uuid
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from src.orchestrator import api as api_mod, segment_checks, segment_upload_api, session_ledger, simulator_volumes

    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    now_ts = time.time() - 60.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, target_id="a" * 32, started_at=now_ts)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2)

        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=now_ts, ended_at=now_ts + 2.0, seq_base=1)
        store.record_event(ctx["job_id"], {
            "event": "segment_quality_warning", "event_id": "eq1", "event_seq": seq + 1,
            "job_id": ctx["job_id"], "run_id": ctx["run_id"], "generation_id": 1,
            "segment_index": 1, "flag": "overlay_live_panel_window",
            "suspected_start_time": now_ts + 0.5, "timestamp": now_ts + 0.8,
        }, now=now_ts + 0.8)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                      path=p2, started_at=now_ts + 3.0, ended_at=now_ts + 5.0, seq_base=seq + 2)
        with store.transaction() as db:
            chk2 = segment_checks.get(db, (ctx["job_id"], 2))
            segment_checks.control(db, "mark-review", ctx["job_id"],
                                   {"segment_index": 2, "version": chk2["version"]}, now=now_ts + 5.5)
        _drive_media_queue(store, clock=lambda: now_ts + 6.0)

        class _TestRuntime:
            def __init__(self, s):
                self.store = s
                self.state = "running"
                self.scheduler = None
                self.config = type("Cfg", (), {"data_dir": tmp_path, "output_dir": root, "retry_upload": None, "isolated_test": False})()

            def submit(self, kind, subject, payload, key_id):
                now = time.time()
                cid = self.store.enqueue_command(kind, subject, now=now, payload=payload, request_id=key_id)
                cmd = self.store.row("SELECT * FROM commands WHERE id=?", (cid,))
                with self.store.transaction():
                    res = self.store.apply_control(cmd, now)
                self.store.complete_command(cid, result=res, now=now)
                return cid

        runtime = _TestRuntime(store)
        app = FastAPI()
        api_mod.install_api(app, runtime)
        segment_upload_api.install_uploads(app, runtime.config, runtime)
        local_headers = {"host": "127.0.0.1:8000", "origin": "http://127.0.0.1:8000", "sec-fetch-site": "same-origin"}
        client = TestClient(app, client=("127.0.0.1", 50000))

        # 1. 录中阶段：场次分组返回 merge_state='recording'、staged_segments 2 段、禁录中重验与禁录中单传、支持录中只读预览。
        r = client.get("/api/simulator-volumes", headers=local_headers)
        assert r.status_code == 200, r.text
        data = r.json()
        assert data["total"] == 1
        grp = data["items"][0]
        assert grp["merge_state"] == "recording"
        assert grp["volumes"] == []
        assert len(grp["staged_segments"]) == 2
        assert grp["staged_segments"][0]["verification"]["state"] == "staged"
        assert grp["staged_segments"][0]["verification"]["single_eligible"] is False
        assert "recheck" not in grp["staged_segments"][1]["verification"]["actions"]

        r_media_live = client.get(f"/api/uploads/segment-uploads/media/{ctx['job_id']}/1", headers=local_headers)
        assert r_media_live.status_code == 200 and r_media_live.headers["content-type"].startswith("video/mp4")

        r_ctx_live = client.get(
            f"/api/uploads/simulator-volumes/context/{ctx['target_id']}/{ctx['session_key']}/1",
            headers=local_headers,
        )
        assert r_ctx_live.status_code == 404

        r_recheck_live = client.post(
            f"/api/segments/{ctx['job_id']}/2/recheck",
            json={"version": grp["staged_segments"][1]["verification"]["version"]},
            headers={**local_headers, "Idempotency-Key": str(uuid.uuid4())},
        )
        assert r_recheck_live.status_code == 409

        # 2. 手停立即合卷后：成片 001.mp4（已发布可单传可回看）+ 002-待核对.mp4（review_saved 开放人工重验）。
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                       (now_ts + 7.0, ctx["job_id"]))
            session_ledger.close_session(db, *key, reason="manual_stop", now=now_ts + 7.0, merge_grace_sec=300)
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: time.time())
        while mgr.step_once():
            pass

        r2 = client.get("/api/simulator-volumes", headers=local_headers)
        assert r2.status_code == 200, r2.text
        grp2 = r2.json()["items"][0]
        assert grp2["merge_state"] == "completed"
        assert grp2["staged_segments"] == []
        assert [(v["volume_index"], v["state"], v["can_upload"], v["can_recheck"]) for v in grp2["volumes"]] == [
            (1, "published", True, False),
            (2, "review_saved", False, True),
        ]
        assert [f["flag"] for f in grp2["volumes"][0]["quality_flags"]] == ["overlay_live_panel_window"]
        assert grp2["volumes"][0]["source_segments"][0]["job_id"] == ctx["job_id"]

        r_ov = client.get("/api/overview", headers=local_headers)
        assert r_ov.status_code == 200 and r_ov.json()["today_finished_segments"] == 1

        r_vol_media = client.get(
            f"/api/uploads/simulator-volumes/media/{ctx['target_id']}/{ctx['session_key']}/1",
            headers=local_headers,
        )
        assert r_vol_media.status_code == 200 and r_vol_media.headers["content-type"].startswith("video/mp4")

        # 3. 正式卷 1 拒绝 recheck，待核对占位卷 2 允许通过 /api/simulator-volumes/.../recheck 救活补发 002.mp4。
        r_bad_recheck = client.post(
            f"/api/simulator-volumes/{ctx['target_id']}/{ctx['session_key']}/1/recheck",
            json={},
            headers={**local_headers, "Idempotency-Key": str(uuid.uuid4())},
        )
        assert r_bad_recheck.status_code == 409

        r_ok_recheck = client.post(
            f"/api/simulator-volumes/{ctx['target_id']}/{ctx['session_key']}/2/recheck",
            json={},
            headers={**local_headers, "Idempotency-Key": str(uuid.uuid4())},
        )
        assert r_ok_recheck.status_code in (200, 202), r_ok_recheck.text
        _drive_media_queue(store, clock=lambda: time.time())

        r3 = client.get("/api/simulator-volumes", headers=local_headers)
        assert r3.status_code == 200
        grp3 = r3.json()["items"][0]
        assert [(v["volume_index"], v["state"], v["file_name"], v["can_upload"]) for v in grp3["volumes"]] == [
            (1, "published", "001.mp4", True),
            (2, "published", "002.mp4", True),
        ]
        r_ov2 = client.get("/api/overview", headers=local_headers)
        assert r_ov2.status_code == 200 and r_ov2.json()["today_finished_segments"] == 2
    finally:
        store.close()


def test_per_room_serialization_holds_vol2_during_vol1_backoff_for_degrade_shift(tmp_path, media_tools, monkeypatch):
    """回归：Vol 1 处于 retry_io 退避期时严禁抢跑发布 Vol 2，确保 Vol 1 降级顺延卷号不冲突。"""
    from src.orchestrator import session_ledger, simulator_volumes
    from src.origin_stream.finalizer_process import ProcessFailure
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700050000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        # 段1+段2（含音轨，同签名→Vol 1），段3（无音轨，签名变化→Vol 2）。
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2, audio=True)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2, audio=True)
        p3 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000003.mp4", duration=2, audio=False)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                            path=p2, started_at=t0 + 3.0, ended_at=t0 + 5.0, seq_base=seq + 1)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=3,
                      path=p3, started_at=t0 + 6.0, ended_at=t0 + 8.0, seq_base=seq + 1)
        with store.transaction() as db:
            db.execute(
                "UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                (t0 + 9.0, ctx["job_id"]),
            )
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 9.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 10.0)

        now_box = [t0 + 20.0]

        def flaky_run(m_path, **kwargs):
            data = json.loads(Path(m_path).read_text(encoding="utf-8"))
            if len(data["sources"]) == 2:
                raise ProcessFailure("finalizer_error", "simulated_pyav_bug")
            from src.origin_stream.finalizer_process import run_process
            return run_process(m_path, **kwargs)

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: now_box[0], run_finalizer=flaky_run)
        # 第 1 步：规划 Vol 1 & Vol 2 并首次尝试 Vol 1 → Vol 1 进入 retry_io（退避 60s）。
        assert mgr.step_once() is True
        v1 = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        v2 = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=2", key)
        assert v1["state"] == "retry_io" and v1["retry_at"] > now_box[0]
        assert v2["state"] == "planned"

        # 退避期间再调用 step_once()：绝对不能跳过 Vol 1 提前发布 Vol 2！
        now_box[0] += 10.0
        assert mgr.step_once() is False
        v2_mid = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=2", key)
        assert v2_mid["state"] == "planned"
        assert not Path(v2_mid["file_path"]).exists()

        # 推进时钟耗尽 Vol 1 重试，触发单批降级并顺延 Vol 2 -> Vol 3，最终全部发布完成。
        for _ in range(10):
            now_box[0] += 400.0
            if not mgr.step_once():
                break

        vols = store.rows("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? ORDER BY volume_index", key)
        assert [(v["volume_index"], v["state"], v["degraded_from_merge"], v["file_name"]) for v in vols] == [
            (1, "published", 1, "001.mp4"),
            (2, "published", 1, "002.mp4"),
            (3, "published", 0, "003.mp4"),
        ]
        for v in vols:
            assert Path(v["file_path"]).is_file()
            assert v["sources_cleaned"] == 1
        assert store.row("SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?", key)["status"] == "only_record"
    finally:
        store.close()


def test_degraded_crash_recovery_uses_ffmpeg_without_reentering_pyav(tmp_path, media_tools, monkeypatch):
    """回归：降级拆分中途崩溃遗留 state='degraded'，重启自愈后直接走 FFmpeg 兜底发布，不再重走 PyAV。"""
    from src.orchestrator import session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700060000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                      path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        with store.transaction() as db:
            db.execute(
                "UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                (t0 + 3.0, ctx["job_id"]),
            )
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 3.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 4.0)

        # 规划出单段卷后，人为置为降级中途崩溃态 state='degraded', degraded_from_merge=1。
        created = simulator_volumes.plan_session(store, key, now=t0 + 5.0)
        assert created == [1]
        with store.transaction() as db:
            db.execute(
                """UPDATE simulator_volumes
                   SET state='degraded', degraded_from_merge=1, error_code='degraded_from_merge'
                   WHERE target_id=? AND session_key=? AND volume_index=1""",
                key,
            )

        def forbidden_pyav(*args, **kwargs):
            raise AssertionError("降级崩溃恢复后的单段卷绝不应再次调用 PyAV 子进程")

        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: t0 + 10.0, run_finalizer=forbidden_pyav)
        while mgr.step_once():
            pass

        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        assert vol["state"] == "published"
        assert vol["degraded_from_merge"] == 1
        assert vol["sources_cleaned"] == 1
        assert Path(vol["file_path"]).is_file()
        _strict_decode(media_tools.ffmpeg, Path(vol["file_path"]), audio=True)
    finally:
        store.close()


def test_clean_published_wakes_deferred_space_and_recheck_enforces_floor(tmp_path, media_tools, monkeypatch):
    """回归：清源释放空间后立即唤醒同盘 deferred_space 卷；人工复验补位前检查安全水位且失败零泄漏工作目录。"""
    import errno
    from src.orchestrator import segment_checks, session_ledger, simulator_volumes
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path / "lock"))
    t0 = 1700070000.0
    store, root, cap1, ctx = _setup_staged_job(tmp_path, started_at=t0)
    key = (ctx["target_id"], ctx["session_key"])
    try:
        # 段1正常，段2纯视频（切到 Vol 2），段3坏片占位（Vol 3）。
        p1 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000001.mp4", duration=2, audio=True)
        p2 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000002.mp4", duration=2, audio=False)
        p3 = _make_fmp4(media_tools.ffmpeg, cap1 / "part_000003.mp4", duration=2, audio=True)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=1,
                            path=p1, started_at=t0, ended_at=t0 + 2.0, seq_base=1)
        seq = _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=2,
                            path=p2, started_at=t0 + 3.0, ended_at=t0 + 5.0, seq_base=seq + 1)
        _emit_segment(store, job_id=ctx["job_id"], run_id=ctx["run_id"], seg_idx=3,
                      path=p3, started_at=t0 + 6.0, ended_at=t0 + 8.0,
                      identity_status="unconfirmed", seq_base=seq + 1)
        with store.transaction() as db:
            db.execute(
                "UPDATE jobs SET status='finished',exit_code=0,stop_reason='manual_stop',ended_at=?,collection_complete=1 WHERE id=?",
                (t0 + 9.0, ctx["job_id"]),
            )
            session_ledger.close_session(db, *key, reason="manual_stop", now=t0 + 9.0, merge_grace_sec=300)
        _drive_media_queue(store, clock=lambda: t0 + 10.0)
        assert simulator_volumes.plan_session(store, key, now=t0 + 11.0) == [1, 2, 3]

        # 模拟 Vol 2 因盘满挂在 deferred_space（retry_at = now + 300）。
        now_clean = t0 + 20.0
        with store.transaction() as db:
            db.execute(
                """UPDATE simulator_volumes SET state='deferred_space', retry_at=?, error_code='disk_full'
                   WHERE target_id=? AND session_key=? AND volume_index=2""",
                (now_clean + 300.0, *key),
            )
        # 推进 Vol 1 发布并清源 → Vol 2 的 retry_at 应立即被拉回 <= now_clean 唤醒。
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: now_clean)
        assert simulator_volumes.process_volume(store, (*key, 1), mgr._check_cancel, clock=lambda: now_clean) is True
        v2_after = store.row("SELECT state, retry_at FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=2", key)
        assert v2_after["state"] == "deferred_space"
        assert v2_after["retry_at"] <= now_clean

        # 推进 Vol 2 与 Vol 3 落盘。
        while mgr.step_once():
            pass

        # 测试人工复验补位前检查安全水位：低盘时抛 ENOSPC 且 sim_work 零目录泄漏。
        v3 = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=3", key)
        assert v3["state"] == "review_saved"
        chk3 = store.row(segment_checks.ROW, (ctx["job_id"], 3))
        monkeypatch.setattr(simulator_volumes, "available", lambda _store, _root: 0)
        sim_work = root / "_录制中" / "sim_work"
        before_dirs = set(sim_work.iterdir()) if sim_work.is_dir() else set()
        with pytest.raises(OSError) as exc_info:
            simulator_volumes.complete_manual_recheck(
                store,
                dict(chk3, verdict="finished"),
                {"file_path": v3["file_path"], "is_standard_mp4": False, "duration": 2.0, "has_audio": True},
                clock=lambda: now_clean + 5.0,
            )
        assert exc_info.value.errno == errno.ENOSPC
        after_dirs = set(sim_work.iterdir()) if sim_work.is_dir() else set()
        assert after_dirs == before_dirs
    finally:
        store.close()





