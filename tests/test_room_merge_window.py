"""阶段一：同 room_id 场次目录归口、片号顺延与自然下播合场静默等待期集成测试。"""

import asyncio
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest
import yaml

from console_helpers import observe_room
from src.companion.config import CompanionConfig, save_companion_config
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import recording_archive as archive
from src.orchestrator.segment_uploads import SegmentUploads
from src.orchestrator.session_deliveries import SessionDeliveries
from src.orchestrator.storage import SCHEMA_VERSION, Store
from test_session_deliveries import (
    BINDING,
    STARTED,
    add_job,
    binding_settings,
    capture,
    current,
    finish_clip,
    finish_worker,
    room,
    start_clip,
)
from upload_platform_fixture import Platform
from test_scheduler_integration import system, observe, pump


@pytest.mark.parametrize("grace,delay,freeze", [(0, 120, False), (300, 120, False), (300, 720, False),
                                                  (300, 720, True), (600, 720, False)])
def test_scheduler_two_recordings_and_one_platform_receipt(system, monkeypatch, grace, delay, freeze):
    """从手动命令到两次可信下播，仅替换外部 Worker 和上传平台。"""
    from test_scheduler_integration import Child
    e = system
    root = e.tmp / "recordings"
    target = e.store.add_target("A", auto_record=False)
    e.store.save_posting_settings(target, True, BINDING)
    save_companion_config(e.store.path.parent, CompanionConfig(merge_grace_sec=grace))
    binding_settings(e.store.path.parent)
    runtime = SimpleNamespace(store=e.store, state="running", config=SimpleNamespace(data_dir=e.store.path.parent))
    platform = Platform()
    service = SessionDeliveries(runtime, SegmentUploads(runtime, platform.client, root),
        verify_media=lambda path: SimpleNamespace(is_valid=True, reject_reason=""), clock=e.clock)

    def launch(child):
        child.alive = True
        job = child.spec.job_id
        send = child.on_event
        def publish(event):
            send(dict(event, timestamp=e.clock(), run_id="run_1_"+job, room_identity_status="verified"))
        child.on_event = publish
        child.emit("worker_started", pid=child.proc.pid)
        child.emit("instance_lock", vmindex=child.spec.vmindex, result="acquired")
        e.scheduler._drain_events()
        child.file = capture(e.store, job, root, first_media=e.clock()) / "part_000001.mp4"
        child.emit("segment_started", segment_index=1, file_path=str(child.file))
    monkeypatch.setattr(Child, "start", launch)

    def end():
        observe(e, {"A": RoomStatus.ENDED})
        observe(e, {"A": RoomStatus.ENDED})
        pump(e, lambda: not e.store.active_job(target)
             and current(e.store, target)["status"] != "waiting_archive")
        with e.store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?", (target,))
    def live():
        e.clock.advance(2)
        e.network.rooms["A"] = ResolvedRoom("A", RoomStatus.LIVE, "1065", "晚间", "测试主播", "900001")
        observe_room(e.store, target, e.network.rooms["A"], e.clock())
    live()
    e.store.enqueue_command("record", target)
    pump(e, lambda: len(e.children) == 1)
    end()
    original = current(e.store, target)
    assert original["status"] == ("waiting_merge" if grace else "checking"), original
    e.clock.advance(delay)
    service.advance_merge_windows()
    if freeze:
        for _ in range(2):
            asyncio.run(service.deliver(current(e.store, target)))
        assert len(platform.tasks) == 1
    live()
    pump(e, lambda: len(e.children) == 2)
    end()
    rows = e.store.rows("SELECT session_index,file_path FROM segments ORDER BY session_index")
    assert [(r["session_index"], Path(r["file_path"]).name) for r in rows] == [(1, "001.mp4"), (2, "002.mp4")]
    assert len({Path(r["file_path"]).parent for r in rows}) == 1
    assert len(e.store.rows("SELECT * FROM jobs")) == 2
    e.clock.advance(grace)
    service.advance_merge_windows()
    last = current(e.store, target)
    if freeze:
        assert last["status"] == "review" and "补录" in last["problem"]
    else:
        assert last["session_key"] == original["session_key"] and last["status"] == "checking"
        for _ in range(2):
            asyncio.run(service.deliver(current(e.store, target)))
    assert len(platform.tasks) == 1
    manifest = yaml.safe_load((Path(original["recording_directory"]) / "upload.yaml").read_bytes())
    assert [x["path"] for x in manifest["assets"]["videos"]] == (["001.mp4"] if freeze else ["001.mp4", "002.mp4"])


@pytest.mark.parametrize("end", ["offline", "stop", "duration", "shutdown", "no_clip"])
def test_real_scheduler_keeps_last_decision_on_same_room(system, end):
    e = system
    target = e.store.add_target("A", auto_record=False)
    e.child_options = dict(record=end != "no_clip", extra_args=("--total-duration", "60"))
    observe(e, {"A": RoomStatus.LIVE})
    e.store.enqueue_command("record", target)
    pump(e, lambda: len(e.children) == 1)
    job = e.store.active_job(target)
    if end == "stop":
        e.store.enqueue_command("stop", job["id"])
    if end == "duration":
        e.store.enqueue_command("update", target, payload={"auto_record": True})
        e.scheduler.tick()
        e.children[0].exit(0, "total_duration_reached")
    if end == "shutdown":
        from test_scheduler_integration import new_scheduler
        e.scheduler.close()
        e.scheduler = new_scheduler(e)
        # 重启时仍在播，本场意图应立即恢复，不必等下一次断播。
        pump(e, lambda: len(e.children) == 2)
        assert e.store.active_job(target)["session_key"] == job["session_key"]
        return
    if end in ("stop", "duration"):
        pump(e, lambda: not e.store.active_job(target))
    for _ in range(2):
        observe(e, {"A": RoomStatus.ENDED})
    pump(e, lambda: not e.store.active_job(target))
    if end in ("stop", "duration"):
        e.store.enqueue_command("update", target, payload={"auto_record": True})
    observe(e, {"A": RoomStatus.LIVE})
    for _ in range(3):
        e.scheduler.tick()
    if end in ("stop", "duration"):
        assert not e.store.active_job(target)
        e.store.enqueue_command("record", target)
    pump(e, lambda: len(e.children) == 2)
    assert e.store.active_job(target)["session_key"] == job["session_key"]
    assert len(e.store.rows("SELECT * FROM jobs")) == 2


@pytest.mark.parametrize("grace,delay,short", [(0, 299, 1), (0, 301, 0), (300, 300, 0), (600, 301, 1), (600, 601, 0)])
def test_short_break_is_independent_of_resumption(tmp_path, grace, delay, short):
    store, target, root, _, _, _ = _make_delivery_env(tmp_path)
    try:
        save_companion_config(store.path.parent, CompanionConfig(merge_grace_sec=grace))
        _record_one_clip(store, target, root, room(), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        assert current(store, target)["status"] == ("waiting_merge" if grace else "checking")
        observe_room(store, target, room(), STARTED + 25 + delay)
        assert current(store, target)["status"] == "recording"
        assert store.row("SELECT short_break FROM session_reopens")["short_break"] == short
        assert store.create_pending(target, STARTED + 26 + delay)
        assert not store.rows("SELECT * FROM session_end_times")
    finally:
        store.close()


@pytest.mark.parametrize("delay", [299, 300, 301])
@pytest.mark.parametrize("promote_first", [False, True])
def test_thawed_check_never_survives_resume(tmp_path, delay, promote_first):
    clock = [STARTED + 25 + delay]
    store, target, root, platform, uploads, service = _make_delivery_env(tmp_path, clock_box=clock)
    try:
        _record_one_clip(store, target, root, room(), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        if promote_first:
            service.advance_merge_windows()
        before = current(store, target)
        observe_room(store, target, room(), clock[0])
        service.advance_merge_windows()
        assert current(store, target)["status"] == "recording"
        assert current(store, target)["session_key"] == before["session_key"]
        if before["status"] == "checking":
            asyncio.run(service.deliver(before))
            service.update(before, "review", problem="过期结果")
        assert not store.rows("SELECT * FROM deliveries")
        assert current(store, target)["status"] == "recording"
    finally:
        store.close()


@pytest.mark.parametrize("delay,remaining", [(80, 0), (200, 100)])
@pytest.mark.parametrize("disable_early", [True, False])
def test_restore_uses_original_archive_time(tmp_path, delay, remaining, disable_early):
    store, target, root, *_ = _make_delivery_env(tmp_path)
    job = add_job(store, target, room(), STARTED - 60)
    path = capture(store, job, root) / "part_000001.mp4"
    start_clip(store, job, 1, path, STARTED - 40)
    _confirm_offline(store, target, "1200", STARTED - 20, STARTED)
    if disable_early:
        store.save_posting_settings(target, False)
    finish_clip(store, job, 1, path, STARTED + delay - 1)
    finish_worker(store, job, STARTED + delay)
    archive.publish(store, now=STARTED + delay)
    store.save_posting_settings(target, False)
    _confirm_offline(store, target, "1200", STARTED + 220, STARTED + 260)
    store.close()
    store = Store(tmp_path / "schedule.sqlite3")
    try:
        store.save_posting_settings(target, True, BINDING, now=STARTED + 400)
        assert current(store, target)["status"] == ("waiting_merge" if remaining else "checking")
        if remaining:
            assert store.row("SELECT grace_until FROM session_merge_windows")["grace_until"] == STARTED + 500
    finally:
        store.close()


def _make_delivery_env(tmp_path, *, clock_box=None):
    store = Store(tmp_path / "schedule.sqlite3")
    target = store.add_target("live-a")
    store.save_posting_settings(target, True, BINDING)
    root = tmp_path / "recordings"
    platform = Platform()
    binding_settings(store.path.parent)
    clock = (lambda: clock_box[0]) if clock_box is not None else (lambda: STARTED)
    runtime = SimpleNamespace(store=store, state="running", config=SimpleNamespace(data_dir=store.path.parent))
    uploads = SegmentUploads(runtime, platform.client, root)
    service = SessionDeliveries(
        runtime,
        uploads,
        verify_media=lambda path: SimpleNamespace(is_valid=True, reject_reason=""),
        clock=clock,
    )
    return store, target, root, platform, uploads, service


def _record_one_clip(store, target, root, observed, start_at, end_at, *, stop_reason=None):
    job = add_job(store, target, observed, start_at - 1)
    directory = capture(store, job, root, first_media=start_at)
    raw = directory / "part_000001.mp4"
    start_clip(store, job, 1, raw, start_at)
    finish_clip(store, job, 1, raw, end_at - 1)
    if stop_reason == "manual_stop":
        store.request_stop(job, "manual_stop")
    finish_worker(store, job, end_at)
    archive.publish(store, now=end_at)
    return job


def _confirm_offline(store, target, room_id, t1, t2):
    observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, room_id), t1)
    observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, room_id), t2)


def test_new_session_directory_includes_room_id_and_reuses_same_room_with_continued_index(tmp_path):
    store = Store(tmp_path / "data.sqlite3")
    root = tmp_path / "录像"
    try:
        target = store.add_target("live-a")
        _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        first_session = current(store, target)
        first_dir = Path(first_session["recording_directory"])
        assert first_dir.name == "2026-11-20_2009_1200"
        assert (first_dir / "001.mp4").is_file()
        assert first_session["status"] == "only_record"

        # 同一 room_id 断播后再次开录：复用原 session_key、原场次目录，且片号顺延至 002.mp4。
        _record_one_clip(store, target, root, room(number="1200"), STARTED + 100, STARTED + 120)
        resumed = current(store, target)
        assert resumed["session_key"] == first_session["session_key"]
        assert Path(resumed["recording_directory"]) == first_dir
        assert sorted(p.name for p in first_dir.glob("*.mp4")) == ["001.mp4", "002.mp4"]
    finally:
        store.close()


def test_current_database_reopens_and_preserves_legacy_directory(tmp_path):
    db_path = tmp_path / "current.sqlite3"
    root = tmp_path / "录像"
    store = Store(db_path)
    target = store.add_target("live-a")
    _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
    # 模拟同版库缺少增量表，且已有场次目录采用旧式无 _room_id 名称。
    session = current(store, target)
    old_dir = Path(session["recording_directory"])
    legacy_dir = old_dir.with_name("2026-11-20_2009")
    old_dir.rename(legacy_dir)
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET recording_directory=? WHERE target_id=?", (str(legacy_dir), target))
        db.execute("DROP TABLE IF EXISTS session_room_bindings")
        db.execute("DROP TABLE IF EXISTS session_merge_windows")
    store.close()

    # 同版库重新打开后自动补表并保留旧目录不改名。
    raw_db = sqlite3.connect(db_path)
    assert raw_db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION == 10
    raw_db.close()

    reopened = Store(db_path)
    try:
        assert reopened.row("SELECT id FROM targets WHERE id=?", (target,))["id"] == target
        assert legacy_dir.is_dir()
        _confirm_offline(reopened, target, "1200", STARTED + 11, STARTED + 25)
        _record_one_clip(reopened, target, root, room(number="1200"), STARTED + 60, STARTED + 70)
        assert Path(current(reopened, target)["recording_directory"]) == legacy_dir
        assert sorted(p.name for p in legacy_dir.glob("*.mp4")) == ["001.mp4", "002.mp4"]
    finally:
        reopened.close()


@pytest.mark.parametrize("version", [7, 8, 9])
def test_previous_database_is_rejected_without_modification(tmp_path, version):
    db_path = tmp_path / f"legacy_v{version}.sqlite3"
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE previous(value TEXT)")
        db.execute(f"PRAGMA user_version={version}")
    db.close()
    before = db_path.read_bytes()
    with pytest.raises(ValueError, match="拒绝覆盖或自动迁移"):
        Store(db_path)
    assert db_path.read_bytes() == before


def test_natural_offline_waits_grace_window_and_merges_same_room_into_one_submission(tmp_path):
    clock = [STARTED + 25]
    store, target, root, platform, uploads, service = _make_delivery_env(tmp_path, clock_box=clock)
    try:
        _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        waiting = current(store, target)
        assert waiting["status"] == "waiting_merge"
        window = store.row("SELECT * FROM session_merge_windows WHERE target_id=? AND session_key=?",
                           (target, waiting["session_key"]))
        assert window is not None and window["grace_until"] == pytest.approx(STARTED + 25 + 300)

        # 未满 300 秒不会提前交单。
        clock[0] = STARTED + 25 + 120
        service.advance_merge_windows()
        assert current(store, target)["status"] == "waiting_merge"
        assert not platform.tasks

        # 等待期内同一 room_id 复播：取消待交单、累计 reopened_count 并合回原场次。
        _record_one_clip(store, target, root, room(number="1200"), STARTED + 150, STARTED + 170)
        assert current(store, target)["session_key"] == waiting["session_key"]
        assert current(store, target)["status"] == "recording"
        win_after_reopen = store.row("SELECT * FROM session_merge_windows WHERE target_id=?", (target,))
        assert win_after_reopen is None

        # 再次自然下播 -> 满 300 秒后合并为一份两片投稿。
        _confirm_offline(store, target, "1200", STARTED + 175, STARTED + 190)
        assert current(store, target)["status"] == "waiting_merge"
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?", (target,))
        clock[0] = STARTED + 190 + 301
        service.advance_merge_windows()
        assert current(store, target)["status"] == "checking"
        asyncio.run(service.deliver(current(store, target)))
        asyncio.run(service.deliver(current(store, target)))
        delivered = current(store, target)
        assert delivered["status"] == "delivered" and len(platform.tasks) == 1
        manifest = yaml.safe_load((Path(delivered["recording_directory"]) / "upload.yaml").read_bytes())
        assert [v["path"] for v in manifest["assets"]["videos"]] == ["001.mp4", "002.mp4"]
    finally:
        store.close()


def test_new_room_promotes_waiting_merge_immediately_and_manual_or_zero_grace_skips_wait(tmp_path):
    clock = [STARTED + 25]
    store, target, root, platform, uploads, service = _make_delivery_env(tmp_path, clock_box=clock)
    try:
        # 1) 自然下播进入 waiting_merge 后，观测到全新 room_id 立即推进旧场次至 checking。
        _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        old_key = current(store, target)["session_key"]
        assert current(store, target)["status"] == "waiting_merge"
        observe_room(store, target, room(number="1300"), STARTED + 40)
        old = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", (target, old_key))
        assert old["status"] == "checking"
        assert store.row("SELECT * FROM session_merge_windows WHERE target_id=? AND session_key=?", (target, old_key)) is None

        # 2) 人工停止本场不走等待期，直接进入 checking。
        _record_one_clip(store, target, root, room(number="1300"), STARTED + 50, STARTED + 60, stop_reason="manual_stop")
        manual = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND room_id='1300'", (target,))
        assert manual["status"] == "checking"

        # 3) 配置 merge_grace_sec = 0 时，自然下播也不走等待期。
        save_companion_config(store.path.parent, CompanionConfig(merge_grace_sec=0))
        _record_one_clip(store, target, root, room(number="1400"), STARTED + 70, STARTED + 80)
        _confirm_offline(store, target, "1400", STARTED + 81, STARTED + 95)
        zero_grace = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND room_id='1400'", (target,))
        assert zero_grace["status"] == "checking"
    finally:
        store.close()


def test_disabling_posting_during_waiting_merge_cancels_wait_to_only_record(tmp_path):
    clock = [STARTED + 25]
    store, target, root, platform, uploads, service = _make_delivery_env(tmp_path, clock_box=clock)
    try:
        _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        assert current(store, target)["status"] == "waiting_merge"
        store.save_posting_settings(target, False)
        assert current(store, target)["status"] == "only_record"
        assert store.row("SELECT * FROM session_merge_windows WHERE target_id=?", (target,)) is None
        clock[0] = STARTED + 500
        service.advance_merge_windows()
        assert current(store, target)["status"] == "only_record"
        assert not platform.tasks
    finally:
        store.close()


def test_reopen_same_room_after_submission_stays_in_same_dir_and_marks_review_without_touching_yaml(tmp_path):
    clock = [STARTED + 25]
    store, target, root, platform, uploads, service = _make_delivery_env(tmp_path, clock_box=clock)
    try:
        _record_one_clip(store, target, root, room(number="1200"), STARTED, STARTED + 10)
        _confirm_offline(store, target, "1200", STARTED + 11, STARTED + 25)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title_step='done' WHERE target_id=?", (target,))
        clock[0] = STARTED + 25 + 301
        service.advance_merge_windows()
        asyncio.run(service.deliver(current(store, target)))
        asyncio.run(service.deliver(current(store, target)))
        first = current(store, target)
        assert first["status"] == "delivered"
        first_dir = Path(first["recording_directory"])
        yaml_path = first_dir / "upload.yaml"
        original_yaml = yaml_path.read_bytes()

        # 超期已交单后同一 room_id 罕见复播：新开 session_key，保留同一目录且片号顺延至 002.mp4，收尾直接转 review，不改旧 upload.yaml。
        _record_one_clip(store, target, root, room(number="1200"), STARTED + 600, STARTED + 620)
        _confirm_offline(store, target, "1200", STARTED + 625, STARTED + 640)
        sessions = store.rows("SELECT * FROM recording_sessions WHERE target_id=? AND room_id='1200' ORDER BY started_at",
                              (target,))
        assert len(sessions) == 2
        older, newer = sessions
        assert older["session_key"] == first["session_key"]
        assert older["status"] == "delivered" and older["arrangement_id"] == first["arrangement_id"]
        assert newer["session_key"] != first["session_key"]
        assert Path(newer["recording_directory"]) == first_dir
        assert sorted(p.name for p in first_dir.glob("*.mp4")) == ["001.mp4", "002.mp4"]
        assert newer["status"] == "review"
        assert "同房号原场次已提交投稿" in (newer["problem"] or "")
        assert newer["arrangement_id"] is None
        assert yaml_path.read_bytes() == original_yaml
        assert len(platform.tasks) == 1
    finally:
        store.close()


def test_session_uploads_api_exposes_waiting_merge_and_grace_until(tmp_path):
    import time as _time
    from fastapi.testclient import TestClient
    from src.orchestrator.server import ServerConfig, create_app

    data_dir = tmp_path / "data"
    root = tmp_path / "recordings"
    store = Store(data_dir / "orchestrator.sqlite3")
    platform = Platform()
    now_ts = _time.time()
    try:
        target = store.add_target("live-a")
        store.save_posting_settings(target, True, BINDING)
        binding_settings(data_dir)
        _record_one_clip(store, target, root, room(number="1200"), now_ts - 30, now_ts - 20)
        _confirm_offline(store, target, "1200", now_ts - 15, now_ts)
        runtime = SimpleNamespace(
            store=store,
            state="running",
            scheduler=None,
            config=ServerConfig(data_dir=data_dir, output_dir=root),
            start=lambda: None,
            close=lambda: None,
        )
        app = create_app(runtime.config, runtime=runtime, platform=platform.client)
        with TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50000)) as client:
            resp = client.get(
                f"/api/uploads/session-uploads/{target}",
                headers={
                    "Host": "127.0.0.1:8000",
                    "Origin": "http://127.0.0.1:8000",
                    "Sec-Fetch-Site": "same-origin",
                },
            )
            assert resp.status_code == 200
            items = resp.json()["items"]
            assert len(items) == 1
            assert items[0]["status"] == "waiting_merge"
            assert items[0]["merge_grace_until"] == pytest.approx(now_ts + 300)
    finally:
        store.close()

