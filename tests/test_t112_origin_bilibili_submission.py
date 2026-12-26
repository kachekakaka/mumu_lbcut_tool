"""T112 抖音原始流 B 站多源自动投稿、手动合投、切片页单卷上传与 SQLite v12 回归测试。"""
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
from uuid import uuid4

from fastapi.testclient import TestClient
import pytest
import yaml

from console_helpers import TestRuntime, observe_room
from test_session_deliveries import STARTED, add_job, capture, current, finish_clip, finish_worker, room, start_clip
from test_session_grading import archive as grade_archive, handoff as grade_handoff, start as grade_start
from upload_platform_fixture import ACCOUNT, DEPLOYMENT, Platform
from src.mvp.room_resolver import RoomStatus
from src.orchestrator import recording_archive, session_ledger
from src.orchestrator.segment_uploads import SegmentUploads
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.session_deliveries import SessionDeliveries
from src.orchestrator.storage import SCHEMA_VERSION, Store
from src.origin_stream import ledger as origin_ledger
from src.origin_stream.manager import OriginStreamManager, bind_directory


LOCAL = {"host": "127.0.0.1:8000", "origin": "http://127.0.0.1:8000", "sec-fetch-site": "same-origin"}


def _seed_origin_volume(store: Store, key: tuple[str, str], volume_index: int, *,
                        state: str = "published", sources_cleaned: int = 1,
                        error_code: str | None = None, error_detail: str | None = None,
                        duration_sec: float = 120.0, has_audio: bool = True,
                        published_at: float = STARTED + 50, actual_label: str = "原画"):
    """写入符合台账与文件印记约束的原始流分卷（及真实 MP4 占位文件），用于快速高频测试投稿门禁。"""
    session = store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)
    assert session is not None
    if not session["directory"]:
        bind_directory(store, session)
        session = store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)
    folder = Path(session["directory"]) / "原始流"
    folder.mkdir(parents=True, exist_ok=True)
    name = f"{volume_index:03d}.mp4"
    file_path = folder / name
    raw_path = str(Path(session["directory"]) / f"part_{volume_index:03d}.flv")

    if state == "published":
        file_path.write_bytes(b"ftypmp42" + f"vol-{volume_index}".encode("utf-8") * 32)
        ident = recording_archive.identity(file_path)
        size_bytes = ident[2]
        ident_json = json.dumps(ident)
        tracks = {"video": 100, "audio": 80} if has_audio else {"video": 100}
        verification = json.dumps({
            "duration_sec": duration_sec,
            "has_audio": has_audio,
            "kept_counts": tracks,
            "parts": [{"kept_counts": tracks}],
        })
    else:
        ident_json = None
        size_bytes = 0
        verification = None
        published_at = None

    part_ident = json.dumps([1, volume_index, 1024, 12345])
    source_manifest = json.dumps([{
        "run_seq": 1,
        "part_seq": volume_index,
        "protocol": "flv",
        "raw_path": raw_path,
        "file_identity": part_ident,
    }])

    with store.transaction() as db:
        db.execute("""INSERT INTO origin_stream_segments(
            target_id,session_key,run_seq,part_seq,epoch,protocol,raw_path,file_owner,file_identity,
            size_bytes,started_at,ended_at,has_media,state,volume_index,probe_attempts,probe_retry_at,
            hls_seq_gap,forced_cut_no_entry,error_detail
        ) VALUES(?,?,1,?,1,'flv',?,?,?,1024,?,?,1,?,?,0,NULL,0,0,NULL)""", (
            *key, volume_index, raw_path, json.dumps([1, volume_index]), part_ident,
            STARTED + volume_index, STARTED + volume_index + 10, state, volume_index,
        ))
        db.execute("""INSERT INTO origin_stream_volumes(
            target_id,session_key,volume_index,room_id,anchor_uid,recording_root,epoch,
            file_name,file_path,candidate_identity,file_identity,size_bytes,duration_sec,
            has_audio,actual_label,source_manifest,source_count,state,sources_cleaned,
            work_dir,planned_peak_bytes,
            io_attempts,retry_at,error_code,error_detail,published_at,verification
        ) VALUES(?,?,?,?,?,?,1,?,?,?,?,?,?,?,?,?,1,?,?,?,1024,0,NULL,?,?,?,?)""", (
            *key, volume_index, session["room_id"], session["anchor_uid"], session["recording_root"],
            name, str(file_path), ident_json, ident_json, size_bytes,
            duration_sec if state == "published" else None,
            int(has_audio), actual_label, source_manifest, state, sources_cleaned,
            str(folder / f".work-{volume_index}"),
            error_code, error_detail, published_at, verification,
        ))
    return file_path


def _make_env(tmp_path, *, bypass_only=False):
    data_dir = tmp_path / "data"
    root = tmp_path / "recordings"
    data_dir.mkdir(parents=True, exist_ok=True)
    root.mkdir(parents=True, exist_ok=True)
    platform = Platform()
    (data_dir / "settings.json").write_text(
        json.dumps({"recordings": str(root), "upload_deployment": platform.deployment}),
        encoding="utf-8",
    )
    store = Store(data_dir / "orchestrator.sqlite3")
    store.recording_root = root
    store.merge_grace_sec = lambda: 0
    store.bypass_only = bypass_only
    runtime = TestRuntime(store)
    runtime.config = ServerConfig(data_dir, root, [1001], static_root=tmp_path / "web")
    uploads = SegmentUploads(runtime, platform.client, root)
    deliveries = SessionDeliveries(runtime, uploads, verify_media=lambda p: type("R", (), {"is_valid": True})(), clock=lambda: STARTED + 200)
    origin_mgr = OriginStreamManager(runtime)
    return store, root, platform, runtime, uploads, deliveries, origin_mgr


def _publish_sim_volumes(store, key, job_id, paths, now):
    """T169 测试辅助：将合成模拟切片按独立卷发布至 simulator_volumes，不依赖已删除的旧直发归档。"""
    session = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    root = Path(session["recording_root"])
    directory = recording_archive.resolve_room_directory(
        store, root, session["anchor_uid"], session["room_id"],
        session["nickname"], session["started_at"], session["session_key"],
    )
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET recording_directory=? WHERE target_id=? AND session_key=?",
                   (str(directory), *key))
        for idx, raw_path in enumerate(paths, 1):
            dest = directory / f"{idx:03d}.mp4"
            dest.write_bytes(raw_path.read_bytes())
            ident = recording_archive.identity(dest)
            db.execute(
                """UPDATE segments SET session_index=?, volume_index=?, archive_state='published',
                   file_path=?, archive_path=?, archive_identity=?
                   WHERE job_id=? AND segment_index=?""",
                (idx, idx, str(dest), str(dest), json.dumps(ident), job_id, idx),
            )
            db.execute("INSERT OR IGNORE INTO archive_times VALUES(?,?,?)", (job_id, idx, now))
            db.execute(
                """INSERT INTO simulator_volumes(
                    target_id,session_key,volume_index,recording_root,anchor_uid,room_id,batch_seq,kind,
                    file_name,file_path,file_identity,size_bytes,duration_sec,has_audio,
                    source_manifest,source_count,quality_flags_json,state,sources_cleaned,published_at,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,1,'normal',?,?,?,?,10.0,1,?,1,'[]','published',1,?,?,?)""",
                (*key, idx, str(root), session["anchor_uid"], session["room_id"],
                 dest.name, str(dest), json.dumps(ident), dest.stat().st_size,
                 json.dumps([{"job_id": job_id, "segment_index": idx, "status": "finished", "media_offset": 0.0, "duration_sec": 10.0}]),
                 now, now, now),
            )
            try:
                raw_path.unlink()
            except OSError:
                pass


def test_schema_v12_tables_and_rejects_v11(tmp_path):
    assert SCHEMA_VERSION == 13
    v12_path = tmp_path / "v12.sqlite3"
    conn = sqlite3.connect(v12_path)
    conn.execute("CREATE TABLE targets (id TEXT PRIMARY KEY)")
    conn.execute("PRAGMA user_version=12")
    conn.commit()
    conn.close()
    with pytest.raises(ValueError, match="数据库不是当前调度器格式"):
        Store(v12_path)

    store = Store(tmp_path / "v13.sqlite3")
    try:
        tables = {r["name"] for r in store.rows("SELECT name FROM sqlite_master WHERE type='table'")}
        assert "delivery_assets" in tables
        assert "simulator_volumes" in tables
        assert "delivery_segments" not in tables
        assert "upload_drafts" in tables
        posting_cols = {r["name"] for r in store.rows("PRAGMA table_info(posting_settings)")}
        assert "media_source" in posting_cols
        draft_cols = {r["name"] for r in store.rows("PRAGMA table_info(upload_drafts)")}
        assert {"asset_kind", "asset_key"}.issubset(draft_cols)
    finally:
        store.close()


def test_pure_origin_stream_auto_submission_and_part_titles(tmp_path):
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path)
    try:
        target = store.add_target("origin_only_anchor", auto_record=True, now=STARTED)
        with store.transaction() as db:
            db.execute("UPDATE targets SET simulator_enabled=0 WHERE id=?", (target,))
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        binding = {"deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "origin_stream"}
        store.save_posting_settings(target, True, binding, now=STARTED)

        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        sess = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
        assert sess is not None
        assert sess["title_step"] == "opening_wait"

        # 模拟标题已补齐并冻结
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='纯原始流夜播', title_step='done' WHERE target_id=? AND session_key=?", key)

        _seed_origin_volume(store, key, 1, published_at=STARTED + 30)
        _seed_origin_volume(store, key, 2, published_at=STARTED + 60)

        # 自然下播并完成原始流收尾
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 70)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 85)
        origin_mgr._finish(key, 1)

        sess = current(store, target)
        assert sess["status"] == "checking", sess
        asyncio.run(deliveries.deliver(sess))
        sess = current(store, target)
        assert sess["status"] == "pending", sess
        asyncio.run(deliveries.deliver(sess))
        sess = current(store, target)
        assert sess["status"] == "delivered", sess

        assert len(platform.tasks) == 1
        body, _ = next(iter(platform.tasks.values()))
        manifest = yaml.safe_load(Path(body["manifest_path"]).read_text(encoding="utf-8"))
        videos = manifest["assets"]["videos"]
        assert videos == [
            {"id": "p1", "path": "原始流/001.mp4", "metadata": {"title": "原始流-001"}},
            {"id": "p2", "path": "原始流/002.mp4", "metadata": {"title": "原始流-002"}},
        ]
        assert manifest["upload_units"][0]["mode"] == "multipart"
        assert "纯原始流夜播" in manifest["work"]["title"]
        assets = store.rows("SELECT * FROM delivery_assets ORDER BY position")
        assert [(a["asset_kind"], a["volume_index"]) for a in assets] == [("origin_stream", 1), ("origin_stream", 2)]
    finally:
        store.close()


def test_dual_source_both_orders_simulator_first_then_origin_with_prefixed_titles(tmp_path):
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path)
    try:
        target = store.add_target("dual_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        binding = {"deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "both"}
        store.save_posting_settings(target, True, binding, now=STARTED)

        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        p1 = cap_dir / "part_000001.mp4"
        p2 = cap_dir / "part_000002.mp4"
        p1.write_bytes(b"sim-1" * 32)
        p2.write_bytes(b"sim-2" * 32)
        start_clip(store, job, 1, p1, STARTED + 3)
        finish_clip(store, job, 1, p1, STARTED + 10)
        start_clip(store, job, 2, p2, STARTED + 11)
        finish_clip(store, job, 2, p2, STARTED + 20)
        _publish_sim_volumes(store, key, job, [p1, p2], STARTED + 26)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='双源同场', title_step='done' WHERE target_id=? AND session_key=?", key)

        _seed_origin_volume(store, key, 1, published_at=STARTED + 40)
        _seed_origin_volume(store, key, 2, published_at=STARTED + 50)

        # 自然下播：先结束模拟器，此时原始流尚未 finished -> 必须停在 waiting_archive
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 60)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 75)
        store.request_stop(job, "anchor_offline")
        finish_worker(store, job, STARTED + 76)
        assert current(store, target)["status"] == "waiting_archive"

        # 原始流收尾完成 -> 自动推进 checking 并合并 4P 交单
        origin_mgr._finish(key, 1)
        sess = current(store, target)
        assert sess["status"] == "checking", sess
        asyncio.run(deliveries.deliver(sess))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"

        body, _ = next(iter(platform.tasks.values()))
        manifest = yaml.safe_load(Path(body["manifest_path"]).read_text(encoding="utf-8"))
        videos = manifest["assets"]["videos"]
        assert videos == [
            {"id": "p1", "path": "001.mp4", "metadata": {"title": "模拟器-001"}},
            {"id": "p2", "path": "002.mp4", "metadata": {"title": "模拟器-002"}},
            {"id": "p3", "path": "原始流/001.mp4", "metadata": {"title": "原始流-001"}},
            {"id": "p4", "path": "原始流/002.mp4", "metadata": {"title": "原始流-002"}},
        ]
        assets = store.rows("SELECT * FROM delivery_assets ORDER BY position")
        assert [(a["asset_kind"], a["volume_index"]) for a in assets] == [
            ("simulator", 1),
            ("simulator", 2),
            ("origin_stream", 1),
            ("origin_stream", 2),
        ]
    finally:
        store.close()


def test_both_mode_bypass_only_midstream_disable_and_bad_volume_gates(tmp_path):
    # Case A: bypass_only 机器上旧主播开着 simulator_enabled=1 且 B 站选 both -> 自动只投原始流
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "case_a", bypass_only=True)
    try:
        target = store.add_target("legacy_both_bypass", auto_record=True, now=STARTED)
        with store.transaction() as db:
            db.execute("UPDATE targets SET simulator_enabled=1 WHERE id=?", (target,))
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "both",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='无模拟器旧配置', title_step='done' WHERE target_id=? AND session_key=?", key)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 30)
        _seed_origin_volume(store, key, 2, published_at=STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 50)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 65)
        origin_mgr._finish(key, 1)
        assert current(store, target)["status"] == "checking"
        asyncio.run(deliveries.deliver(current(store, target)))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"
        body, _ = next(iter(platform.tasks.values()))
        manifest = yaml.safe_load(Path(body["manifest_path"]).read_text(encoding="utf-8"))
        assert [v["path"] for v in manifest["assets"]["videos"]] == ["原始流/001.mp4", "原始流/002.mp4"]
    finally:
        store.close()

    # Case B: 双开且选 both，直播中途手关原始流（关前已有 1 卷合格原始流）-> 模拟器全片 + 原始流-001 一并自动合投
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "case_b")
    try:
        target = store.add_target("dual_mid_disable", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "both",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        p1 = cap_dir / "part_000001.mp4"
        p1.write_bytes(b"sim-1" * 32)
        start_clip(store, job, 1, p1, STARTED + 3)
        finish_clip(store, job, 1, p1, STARTED + 15)
        _publish_sim_volumes(store, key, job, [p1], STARTED + 21)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='中途关原始流', title_step='done' WHERE target_id=? AND session_key=?", key)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 25)
        # 用户中途手动关掉原始流通道开关，并完成原始流收尾
        origin_ledger.configure(store, target, enabled=False, min_tier=5, max_tier=5, now=STARTED + 30)
        origin_mgr._finish(key, 1)
        # 模拟器继续录至自然下播
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 50)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 65)
        store.request_stop(job, "anchor_offline")
        finish_worker(store, job, STARTED + 66)
        assert current(store, target)["status"] == "checking"
        asyncio.run(deliveries.deliver(current(store, target)))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"
        body, _ = next(iter(platform.tasks.values()))
        manifest = yaml.safe_load(Path(body["manifest_path"]).read_text(encoding="utf-8"))
        assert manifest["assets"]["videos"] == [
            {"id": "p1", "path": "001.mp4", "metadata": {"title": "模拟器-001"}},
            {"id": "p2", "path": "原始流/001.mp4", "metadata": {"title": "原始流-001"}},
        ]
    finally:
        store.close()

    # Case C: 单选 origin_stream 但中途手动停拉，或原始流存在坏卷 -> 一律转 review（绝不跳过坏卷发残稿）
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "case_c")
    try:
        target = store.add_target("single_origin_bad", auto_record=True, now=STARTED)
        with store.transaction() as db:
            db.execute("UPDATE targets SET simulator_enabled=0 WHERE id=?", (target,))
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "origin_stream",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='坏卷拦截', title_step='done' WHERE target_id=? AND session_key=?", key)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 20)
        _seed_origin_volume(store, key, 2, state="failed", sources_cleaned=0, error_code="media_invalid")
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 55)
        origin_mgr._finish(key, 1)
        sess = current(store, target)
        assert sess["status"] == "review"
        assert "原始流" in (sess["problem"] or "")
    finally:
        store.close()


def test_mid_session_media_source_switch_and_recent_sessions_dual_choice_and_single_volume_api(tmp_path, valid_media):
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path)
    try:
        target = store.add_target("api_dual_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        fields = grade_start(store, job, cap_dir, valid_media, 1)
        grade_handoff(store, job, fields)
        grade_archive(store, job, 1)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 30)
        _seed_origin_volume(store, key, 2, published_at=STARTED + 35)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='双源手动合投', title_step='done' WHERE target_id=? AND session_key=?", key)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 50)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 65)
        store.request_stop(job, "anchor_offline")
        finish_worker(store, job, STARTED + 66)
        origin_mgr._finish(key, 1)
        from src.orchestrator import simulator_volumes
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: STARTED + 70)
        while mgr.step_once():
            pass

        app = create_app(runtime.config, runtime, platform=platform.client)
        with TestClient(app, client=("127.0.0.1", 50000)) as client:
            # 1. 自动投稿设置返回 default_media_source 与 origin_volume_count
            st_resp = client.get(f"/api/uploads/session-uploads/{target}/settings", headers=LOCAL)
            assert st_resp.status_code == 200, st_resp.text
            st_data = st_resp.json()
            assert st_data["default_media_source"] == "simulator"
            assert st_data["preview"]["origin_volume_count"] == 2

            # 2. 切片页「原始流分卷」只读列表与单卷手动投稿
            vols_resp = client.get("/api/origin-volumes")
            assert vols_resp.status_code == 200, vols_resp.text
            vols_data = vols_resp.json()
            assert vols_data["total"] == 1
            assert len(vols_data["items"][0]["volumes"]) == 2

            ctx_resp = client.get(
                f"/api/uploads/origin-volumes/context/{target}/{key[1]}/2",
                headers=LOCAL,
            )
            assert ctx_resp.status_code == 200, ctx_resp.text
            assert ctx_resp.json()["filename"] == "原始流-002.mp4"

            prev_resp = client.post(
                f"/api/uploads/origin-volumes/preview/{target}/{key[1]}/2",
                headers=LOCAL,
                json={
                    "deployment": platform.deployment,
                    "account_id": platform.account["id"],
                    "remote_user_id": platform.account["remote_user_id"],
                    "parameters": {
                        "title": "单卷原始流测试",
                        "description": "",
                        "tags": ["直播回放"],
                        "category_id": 171,
                        "copyright": 2,
                        "source": "转载",
                        "publish_mode": "self_only",
                    },
                },
            )
            assert prev_resp.status_code == 200, prev_resp.text
            prev_data = prev_resp.json()
            assert prev_data["video"] == "原始流/002.mp4"
            media_prev = client.get(prev_data["media_url"], headers=LOCAL)
            assert media_prev.status_code == 200
            assert media_prev.headers["content-type"].startswith("video/mp4")

            conf_resp = client.post(
                f"/api/uploads/segment-uploads/confirm/{prev_data['ticket']}",
                headers=LOCAL,
                json={"quality_confirmed": False},
            )
            assert conf_resp.status_code == 200, conf_resp.text
            assert conf_resp.json()["task_id"] is not None

            # 批量查询原始流分卷安排状态
            arr_resp = client.get(
                "/api/uploads/origin-volumes",
                params={"keys": [f"{target}|{key[1]}|2"]},
                headers=LOCAL,
            )
            assert arr_resp.status_code == 200, arr_resp.text
            assert len(arr_resp.json()["items"]) == 1
            assert arr_resp.json()["items"][0]["volume_index"] == 2

            # 3. 最近场次：查看双源素材、回放原始流、并自由选 模拟器1 + 原始流1（绕开已单投的原始流2，跨文件零冲突）
            rec_resp = client.get(f"/api/uploads/session-uploads/{target}", headers=LOCAL)
            assert rec_resp.status_code == 200, rec_resp.text
            assert rec_resp.json()["items"][0]["can_choose"] is True

            clips_resp = client.get(
                f"/api/uploads/session-uploads/{target}/clips",
                params={"session_key": key[1]},
                headers=LOCAL,
            )
            assert clips_resp.status_code == 200, clips_resp.text
            clips_data = clips_resp.json()
            assert [i["number"] for i in clips_data["items"]] == [1]
            assert [i["number"] for i in clips_data["origin_items"]] == [1, 2]

            # 在线回放原始流分卷 1
            m_resp = client.get(
                f"/api/uploads/session-uploads/{target}/media/1",
                params={"session_key": key[1], "kind": "origin_stream"},
                headers=LOCAL,
            )
            assert m_resp.status_code == 200
            assert m_resp.headers["content-type"].startswith("video/mp4")

            # 如果手动合投勾选了已单投的原始流 2 -> 报 arrangement_conflict
            conflict_choice = client.post(
                f"/api/uploads/session-uploads/{target}/choice",
                headers=LOCAL,
                json={
                    "session_key": key[1],
                    "request_id": uuid4().hex,
                    "version": clips_data["version"],
                    "snapshot": clips_data["snapshot"],
                    "action": "submit",
                    "selected": [1],
                    "selected_origin": [1, 2],
                    "deployment": platform.deployment,
                    "account_id": platform.account["id"],
                    "remote_user_id": platform.account["remote_user_id"],
                    "category_id": 171,
                },
            )
            assert conflict_choice.status_code == 409
            assert conflict_choice.json()["code"] == "arrangement_conflict"

            # 只选 模拟器1 + 原始流1 -> 绕开原始流2，成功合投！
            ok_choice = client.post(
                f"/api/uploads/session-uploads/{target}/choice",
                headers=LOCAL,
                json={
                    "session_key": key[1],
                    "request_id": uuid4().hex,
                    "version": clips_data["version"],
                    "snapshot": clips_data["snapshot"],
                    "action": "submit",
                    "selected": [1],
                    "selected_origin": [1],
                    "deployment": platform.deployment,
                    "account_id": platform.account["id"],
                    "remote_user_id": platform.account["remote_user_id"],
                    "category_id": 171,
                },
            )
            assert ok_choice.status_code == 200, ok_choice.text
            assert ok_choice.json()["arrangement_id"] is not None
    finally:
        store.close()


def test_mid_session_media_source_switch_and_cross_channel_auto_dedup(tmp_path):
    # 1. 盘中修改 media_source 对未冻结场次即时生效（从 simulator 切到 origin_stream）
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "switch")
    try:
        target = store.add_target("mid_switch_anchor", auto_record=True, now=STARTED)
        with store.transaction() as db:
            db.execute("UPDATE targets SET simulator_enabled=0 WHERE id=?", (target,))
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "simulator",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        _seed_origin_volume(store, key, 1, published_at=STARTED + 20)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='盘中改源', title_step='done' WHERE target_id=? AND session_key=?", key)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 55)
        origin_mgr._finish(key, 1)
        # 原本只设了 simulator，纯原始流场次停在 only_record（未冻结）
        assert current(store, target)["status"] == "only_record"

        # 改设 media_source="origin_stream" 后，未冻结本场立刻重核并自动交付
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "origin_stream",
        }, now=STARTED + 60)
        assert current(store, target)["status"] == "checking"
        asyncio.run(deliveries.deliver(current(store, target)))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"
    finally:
        store.close()

    # 2. 跨通道防重隔离：手动单投原始流第 1 卷，绝不阻断同场只选模拟器的整场自动投稿
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "dedup")
    try:
        target = store.add_target("cross_dedup_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "simulator",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        p1 = cap_dir / "part_000001.mp4"
        p1.write_bytes(b"sim-dedup" * 32)
        start_clip(store, job, 1, p1, STARTED + 3)
        finish_clip(store, job, 1, p1, STARTED + 15)
        _publish_sim_volumes(store, key, job, [p1], STARTED + 21)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 25)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='跨路不挡路', title_step='done' WHERE target_id=? AND session_key=?", key)
        # 在切片页先手动单投 原始流/001.mp4
        preview = asyncio.run(uploads.origin_preview(
            target, key[1], 1, platform.deployment, platform.account,
            {"title": "单投原始流1", "description": "", "tags": ["直播回放"], "category_id": 171,
             "copyright": 2, "source": "转载", "publish_mode": "self_only"},
        ))
        confirmed = asyncio.run(uploads.confirm(preview["ticket"], False))
        assert confirmed["task_id"] is not None

        # 下播后，只选 simulator 的整场自动投稿照常交付成功，不被原始流单投卡住
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 55)
        store.request_stop(job, "anchor_offline")
        finish_worker(store, job, STARTED + 56)
        assert current(store, target)["status"] == "checking"
        asyncio.run(deliveries.deliver(current(store, target)))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"
        assert len(platform.tasks) == 2
    finally:
        store.close()


def test_review_regression_guards(tmp_path):
    # 1. 原始流先冻结 title_step='done' 后，模拟器首片进入 first_segment 不倒退 title_step；
    #    且单选 origin_stream 不被模拟器 posting_decisions 误拦
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "r1")
    try:
        target = store.add_target("title_and_decision_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "origin_stream",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='已查好标题', title_step='done' WHERE target_id=? AND session_key=?", key)
        job = add_job(store, target, room(), STARTED + 5)
        cap_dir = capture(store, job, root, first_media=STARTED + 6)
        p1 = cap_dir / "part_000001.mp4"
        p1.write_bytes(b"sim-late" * 32)
        start_clip(store, job, 1, p1, STARTED + 7)
        sess = current(store, target)
        assert sess["title"] == "已查好标题" and sess["title_step"] == "done"

        # 写入模拟器 posting_decisions，单选 origin_stream 仍照常自动交付
        with store.transaction() as db:
            db.execute(
                "INSERT INTO posting_decisions(anchor_uid,room_id,job_id,segment_index,session_index,reason,decided) VALUES(?,?,?,?,?,?,?)",
                (sess["anchor_uid"], sess["room_id"], job, 1, 1, "已手动转为待核对", STARTED + 8),
            )
        _seed_origin_volume(store, key, 1, published_at=STARTED + 20)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 55)
        store.request_stop(job, "anchor_offline")
        finish_worker(store, job, STARTED + 56)
        origin_mgr._finish(key, 1)
        assert current(store, target)["status"] == "checking"
        asyncio.run(deliveries.deliver(current(store, target)))
        asyncio.run(deliveries.deliver(current(store, target)))
        assert current(store, target)["status"] == "delivered"
    finally:
        store.close()

    # 2. 双开「都传」但两路在中途均手动关闭 -> 必须转 review（绝不自动发残稿）
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "r2")
    try:
        target = store.add_target("both_disabled_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        store.save_posting_settings(target, True, {
            "deployment": platform.deployment, "category_id": 171, "account": platform.account, "media_source": "both",
        }, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        p1 = cap_dir / "part_000001.mp4"
        p1.write_bytes(b"sim-off" * 32)
        start_clip(store, job, 1, p1, STARTED + 3)
        finish_clip(store, job, 1, p1, STARTED + 15)
        _publish_sim_volumes(store, key, job, [p1], STARTED + 21)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 22)
        with store.transaction() as db:
            db.execute("UPDATE recording_sessions SET title='双关转核对', title_step='done' WHERE target_id=? AND session_key=?", key)
        # 录中同时手动关闭模拟器和原始流
        store.request_stop(job, "simulator_disabled")
        finish_worker(store, job, STARTED + 25)
        origin_ledger.configure(store, target, enabled=False, min_tier=5, max_tier=5, now=STARTED + 26)
        origin_mgr._finish(key, 1)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 40)
        assert observe_room(store, target, replace(room(), status=RoomStatus.ENDED), STARTED + 55)
        sess = current(store, target)
        assert sess["status"] == "review"
        assert "手动关闭模拟器" in (sess["problem"] or "")
        assert "stopped_by_user" in (sess["problem"] or "")
    finally:
        store.close()

    # 3. 带清理告警的已发布原始流分卷仍可本机回放，但单卷上传上下文仍拦截
    store, root, platform, runtime, uploads, deliveries, origin_mgr = _make_env(tmp_path / "r3")
    try:
        target = store.add_target("cleanup_play_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        _seed_origin_volume(
            store, key, 1, state="published", sources_cleaned=0,
            error_code="sources_cleanup_anomaly", error_detail="源段占用", published_at=STARTED + 20,
        )
        origin_mgr._finish(key, 1)
        app = create_app(runtime.config, runtime, platform=platform.client)
        with TestClient(app, client=("127.0.0.1", 50000)) as client:
            m1 = client.get(f"/api/uploads/origin-volumes/media/{target}/{key[1]}/1", headers=LOCAL)
            assert m1.status_code == 200 and m1.headers["content-type"].startswith("video/mp4")
            m2 = client.get(
                f"/api/uploads/session-uploads/{target}/media/1",
                params={"session_key": key[1], "kind": "origin_stream"},
                headers=LOCAL,
            )
            assert m2.status_code == 200 and m2.headers["content-type"].startswith("video/mp4")
            ctx = client.get(f"/api/uploads/origin-volumes/context/{target}/{key[1]}/1", headers=LOCAL)
            assert ctx.status_code == 409
    finally:
        store.close()
