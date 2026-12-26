"""原始流与模拟器共用场次。真实封卷及档案配合隔离上传回执，不访问公网。"""
from dataclasses import replace
import json
from pathlib import Path
import shutil
import sys
from uuid import uuid4

import pytest
import yaml

from console_helpers import observe_room
from test_baidu_deliveries import BIND, advance, case, local, seal_archive
from test_session_deliveries import STARTED, add_job, capture, current, emit, finish_worker, room
from test_media_queue import step
from test_origin_stream_finalizer import media
from test_origin_stream_storage import source
from src.companion.manager import CompanionManager
from src.mvp.room_resolver import RoomStatus
from src.orchestrator import baidu_ledger as cloud, baidu_evidence as evidence, recording_archive
from src.orchestrator.api import install_api
from src.orchestrator.companion_api import install_companion_api
from src.orchestrator.upload_platform import BridgeError
from src.origin_stream import ledger
from src.origin_stream.finalization import Finalization
from src.origin_stream.manager import OriginStreamManager, bind_directory


def setup_case(c, *, companion=False, include=True, auto=False, enabled=True, authorize=True):
    c.store.recording_root = c.root
    c.store.merge_grace_sec = lambda: 0
    c.manager = OriginStreamManager(c.runtime)
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=?", (int(auto),))
        if companion:
            db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (c.target, STARTED))
    if authorize:
        cloud.save_settings(c.store, c.target, 0, dict(BIND, include_origin_stream=include, include_companion=companion))
    if enabled:
        configure(c, True)
    live(c, STARTED)


def configure(c, enabled, low=2, high=3, now=STARTED):
    return ledger.configure(c.store, c.target, enabled=enabled, min_tier=low, max_tier=high, now=now)


def live(c, now):
    assert observe_room(c.store, c.target, room(), now)
    c.key = c.target, c.store.row("SELECT session_key FROM targets")["session_key"]


def end(c, now=STARTED+60):
    for stamp in (now-10, now):
        assert observe_room(c.store, c.target, replace(room(), status=RoomStatus.ENDED), stamp)
    assert c.store.row("SELECT trusted_status FROM targets")["trusted_status"] == "ended"


def origin(c):
    return c.store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", c.key)


def add_raw(c, media, monkeypatch, stamp=STARTED+1):
    c.root.mkdir(exist_ok=True)
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(c.root))
    obj = origin(c)
    row = source(c.store, obj, (media / "base.flv").read_bytes())
    bind_directory(c.store, obj)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_segments SET started_at=?,ended_at=? WHERE raw_path=?",
                   (stamp, stamp+1, row["raw_path"]))
    return Path(row["raw_path"])


async def publish(c):
    assert await Finalization(c.store).step(c.key, False)
    row = c.store.row("SELECT * FROM origin_stream_volumes ORDER BY volume_index DESC LIMIT 1")
    assert row["state"] == "published" and row["sources_cleaned"], (row["error_code"], row["error_detail"])
    c.manager._finish(c.key, origin(c)["epoch"])
    assert "av" not in sys.modules
    c.now = max(c.now, row["published_at"] + 1)
    return Path(row["file_path"])


def add_sim(c, valid_media, stamp=STARTED):
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1,simulator_enabled=1")
    job = add_job(c.store, c.target, room(), stamp)
    path = capture(c.store, job, c.root, first_media=stamp+2) / "part_000001.mp4"
    shutil.copyfile(valid_media, path)
    fields = dict(segment_index=1, file_path=str(path), generation_id=1, room_identity_status="verified",
                  playback_started_at=stamp+2)
    emit(c.store, job, "segment_started", stamp+2, **fields)
    emit(c.store, job, "segment_handed_off", stamp+3, **fields, start_identity={"room_identity_status":"verified"},
         closed=True, source_identity=recording_archive.identity(path), is_final=True)
    c.job = job


def finish_sim(c, stamp=STARTED):
    from src.orchestrator import simulator_volumes
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (c.job,))
    end(c, stamp+60)
    finish_worker(c.store, c.job, stamp+61)
    for when in (62, 65, 66):
        step(c.store, c.job, 1, stamp+when)
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: stamp + 68)
    while mgr.step_once():
        pass


@pytest.mark.asyncio
@pytest.mark.parametrize("companion,queue,wrong", [(False, False, False), (True, True, False), (False, True, True)])
async def test_pure_to_receipt(case, media, monkeypatch, companion, queue, wrong):
    c = case
    setup_case(c, companion=companion, auto=queue)
    assert not c.root.exists() and c.row()["origin_stream"] == 1
    assert bool(CompanionManager(c.runtime)._discover_active_targets()) == companion
    if queue:
        assert c.store.create_pending(c.target, STARTED)
    assert not c.store.row("SELECT * FROM session_reopens")
    raw = add_raw(c, media, monkeypatch)
    end(c)
    if queue:
        with c.store.transaction() as db:
            db.execute("UPDATE jobs SET status='cancelled',stop_reason='anchor_offline'")
    # T112：原始流尚在收尾未封卷时，场次状态保持 waiting_archive；发布收尾后才转为 only_record。
    assert current(c.store, c.target)["status"] == "waiting_archive"
    assert c.store.row("SELECT ended_at FROM session_end_times")["ended_at"] == STARTED+60
    assert not c.store.row("SELECT * FROM session_merge_windows")
    path = await publish(c)
    assert current(c.store, c.target)["status"] == "only_record"
    assert not raw.exists() and path.parent.name == "原始流"
    assert c.row()["due"] == c.now - 1
    if companion:
        seal_archive(c, False)
        assert path.parent.parent == c.archive.parent
        assert json.loads((c.archive / "meta.json").read_text("utf-8"))["segments"] == []
    async with local(c) as client:
        row = (await client.get(c.route)).json()["items"][0]
        # T112：纯原始流场次在收尾后可通过「最近场次」手动选择分卷合投 B 站，未手动确认前不会触发任何平台提交。
        assert row["origin_only"] and row["can_choose"] and row["origin_volumes"] == 1
        assert row["origin_state"] == "finished"
        clips_resp = await client.get(c.route + "/clips", params={"session_key": c.key[1]})
        assert clips_resp.status_code == 200
        clips_body = clips_resp.json()
        assert clips_body["items"] == []
        assert len(clips_body["origin_items"]) == 1 and clips_body["origin_items"][0]["selectable"] is True
        assert not c.sim.calls
    row = await advance(c, "prepared")
    cm = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    unit = cm["upload_units"][0]
    assert cm["version"] == 2 and len(unit["files"]) == (9 if companion else 1)
    assert [file["path"] for file in cm["assets"]["files"]].count("原始流/001.mp4") == 1
    assert any(d["relative_path"] == "原始流" for d in unit["directories"])
    await advance(c, "tracking")
    ops = c.sim.status["directory_operations"]
    assert len(ops) == 2 + int(companion)
    if wrong:
        ops[-1]["remote_path"] += "-wrong"
    c.now += 30
    await advance(c, "review" if wrong else "succeeded")
    assert path.is_file() and len(c.sim.posts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("status,reason,extra", [
    ("failed", None, ""), ("aborted", None, ""), ("finished", "anchor_offline", ""),
    ("cancelled", None, ""), ("cancelled", "manual_stop", ""), ("cancelled", "anchor_offline", ",pid=123"),
    ("cancelled", "anchor_offline", ",event_log_path='present'"),
])
async def test_empty_risky_job_is_not_pure(case, status, reason, extra):
    c = case
    setup_case(c, auto=True, include=False)
    assert c.store.create_pending(c.target, STARTED)
    with c.store.transaction() as db:
        db.execute(f"UPDATE jobs SET status=?,stop_reason=?{extra}", (status, reason))
        db.execute("UPDATE origin_stream_sessions SET state='finished'")
    end(c)
    with pytest.raises(BridgeError, match="没有正式成片"):
        with c.store.read_snapshot() as db:
            # 单独验证分支，未勾选旁路时也不能放过异常空任务。
            evidence.gate(db, c.row(), c.now)


@pytest.mark.asyncio
async def test_zero_media_no_directory_no_bili(case):
    c = case
    setup_case(c)
    assert not c.store.create_pending(c.target, STARTED)
    end(c)
    c.manager._finish(c.key, 1)
    assert origin(c)["permanent_error_code"] == "no_media" and not c.root.exists()
    assert "no_media" in (await advance(c, "review"))["reason"]
    assert not c.sim.posts


def test_default_origin_selection_without_explicit_field(case):
    c = case
    setup_case(c)
    with c.store.transaction() as db:
        for table in ("baidu_settings", "baidu_deliveries"):
            db.execute(f"UPDATE {table} SET binding=json_remove(binding,'$.include_origin_stream')")
    end(c)
    c.manager._finish(c.key, 1)
    with pytest.raises(BridgeError, match="no_media"):
        evidence.inspect(c.store, c.row(), c.now)


def test_disabled_finished_origin_is_untouched_on_simulator_reopen(case):
    c = case
    setup_case(c)
    end(c)
    c.manager._finish(c.key, 1)
    configure(c, False, now=STARTED+80)
    old = origin(c)
    assert old["state"] == "finished"
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET auto_record=1, simulator_enabled=1")
    live(c, STARTED+100)
    assert c.store.create_pending(c.target, STARTED+101)
    assert origin(c) == old


@pytest.mark.parametrize("first_origin,authorize", [(True, False), (True, True), (False, True), (False, False)])
def test_bidirectional_first_and_live_activation(case, valid_media, first_origin, authorize):
    c = case
    setup_case(c, auto=True, enabled=first_origin, authorize=authorize)
    if not authorize and first_origin:
        cloud.save_settings(c.store, c.target, 0, BIND)
    add_sim(c, valid_media)
    if not first_origin:
        if not authorize:
            cloud.save_settings(c.store, c.target, 0, BIND)
        configure(c, True, now=STARTED+4)
    row = current(c.store, c.target)
    assert row["first_job_id"] == c.job and row["title_step"] == "opening_wait"
    assert row["started_at"] == STARTED + (0 if first_origin else 2)
    assert not c.store.row("SELECT * FROM session_reopens") and not c.store.row("SELECT * FROM baidu_reopen_history")
    # T80：无论原始流先到还是模拟器首片先到，录中保存开启百度设置均立即授权并建单
    assert c.store.row("SELECT authorized FROM baidu_session_freeze")["authorized"] == 1
    assert c.row()["origin_stream"] == 1 and c.row()["binding"] == c.store.row("SELECT binding FROM baidu_settings")["binding"]


@pytest.mark.asyncio
@pytest.mark.parametrize("include", [True, False])
async def test_stop_origin_only_barriers(case, valid_media, include):
    c = case
    setup_case(c, auto=True, include=include)
    add_sim(c, valid_media)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_sessions SET writer_epoch=epoch")
    configure(c, False, now=STARTED+5)
    assert not current(c.store, c.target)["close_reason"]
    assert origin(c)["permanent_error_code"] == "stopped_by_user"
    finish_sim(c)
    with pytest.raises(BridgeError, match="等待原始流写者"):
        evidence.inspect(c.store, c.row(), c.now)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_sessions SET writer_epoch=NULL")
        db.execute("""INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,
            anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,work_dir,planned_peak_bytes)
            SELECT target_id,session_key,1,recording_root,anchor_uid,room_id,epoch,'001.mp4','path','[]',1,
            'preparing','work',10 FROM origin_stream_sessions""")
    with pytest.raises(BridgeError, match="等待原始流合卷"):
        evidence.inspect(c.store, c.row(), c.now)
    with c.store.transaction() as db:
        db.execute("UPDATE origin_stream_volumes SET state='deferred_space',retry_at=?", (c.now+300,))
        db.execute("UPDATE origin_stream_sessions SET permanent_error_code='disk_space_stopped'")
    if include:
        assert "手动停拉" in (await advance(c, "review"))["reason"]
    else:
        await advance(c, "prepared")
        await advance(c, "tracking")
        c.now += 30
        await advance(c, "succeeded")
        assert len(c.sim.status["tasks"]) == 1


@pytest.mark.asyncio
async def test_local_settings_and_sanitized_projection(case):
    c = case
    c.app.state.runtime = c.runtime
    install_api(c.app, c.runtime)
    install_companion_api(c.app, c.runtime.config, CompanionManager(c.runtime))
    c.store.recording_root = c.root
    url = "/api/origin-stream/settings/" + c.target
    body = dict(enabled=True, min_tier=2, max_tier=3)
    async with local(c) as client:
        assert (await client.get(url)).json() == dict(enabled=False, min_tier=5, max_tier=5)
        # 原始流已彻底纯游客，局域网与本机同权读写；但凭据等本机伴随接口仍严格 403
        for headers in ({"origin": "http://192.168.1.9:8000", "host": "192.168.1.9:8000"}, {"host": "lan"}):
            resp = await client.get(url, headers=headers)
            assert resp.status_code == 200 and resp.headers["cache-control"] == "no-store"
            assert (await client.get("/api/local/companion/settings", headers=headers)).status_code == 403
        for patch in (dict(enabled=1), dict(max_tier=6), dict(min_tier=0), dict(min_tier=True), dict(min_tier=4)):
            response = await client.post(url, json={**body, **patch})
            assert response.status_code == 422 and response.headers["cache-control"] == "no-store"
        assert (await client.post(url, json=body)).json() == body
        assert (await client.get(url)).json() == body
        candidate = {"tier":3, "url":"https://cdn.invalid/secret?x=private"}
        observe_room(c.store, c.target, replace(room(), stream_candidates=(candidate,)), STARTED)
        view = (await client.get("/api/targets")).json()["items"][0]
        assert view["origin_stream_enabled"] and view["origin_stream_min_tier"] == 2 and view["origin_stream_max_tier"] == 3
        assert view["origin_stream"]["state"] == "recording"
        assert "private" not in json.dumps(view) and "private" not in "".join(c.store.db.iterdump())
        c.key = c.target, view["session_key"]
        assert c.store.origin_cache.get(origin(c))[1] == (candidate,)
