"""隔离台账、真实验片和伴随写者，所有 HTTP 都在进程内模拟。"""
import asyncio
from contextlib import closing
import errno
import json
import os
from pathlib import Path
import shutil
from types import SimpleNamespace
from uuid import uuid4

from fastapi import FastAPI
import httpx
import pytest
import yaml

from src.companion.manager import ActiveSessionTarget, CompanionManager, _SessionRunner
from src.orchestrator import baidu_evidence as evidence, baidu_ledger as ledger
from src.orchestrator import baidu_platform as platform, baidu_snapshots as snapshots
from src.orchestrator import recording_archive, session_ledger
from src.orchestrator.baidu_deliveries import DUE, BaiduDeliveries
from src.orchestrator.segment_upload_api import install_uploads
from src.orchestrator.storage import Store
from src.orchestrator.upload_manifest import baidu_manifest, baidu_path, version
from src.orchestrator.upload_platform import BridgeError, DEPLOYMENT_HEADER, UploadPlatform
from console_helpers import observe_room
from test_companion_rooms_api import _msg, _rank_snapshot
from test_media_queue import step
from test_session_deliveries import STARTED, BINDING, add_job, binding_settings, capture, current, emit, finish_worker, room
from upload_platform_fixture import DEPLOYMENT


ACCOUNT = dict(id=str(uuid4()), remote_user_id="302", display_name="网盘甲")
BIND = dict(account=ACCOUNT, deployment=DEPLOYMENT, parent="/回放", include_companion=False, include_origin_stream=True)


class Simulated:
    def __init__(self):
        self.calls = []
        self.posts = []
        self.account = dict(**ACCOUNT, platform="baidu", enabled=True, availability="ready", block_reasons=[],
                            preferences={"default_remote_directory": "/回放"})
        self.accounts = [self.account]
        self.platform = dict(id="baidu", configured=True, enabled=True, reason=None,
                             capabilities=dict(file_set=True, conflict_fail=True))
        self.header = {DEPLOYMENT_HEADER: DEPLOYMENT}
        self.disconnected = None
        self.rejection = None
        self.accepted = self.status = None
        self.reposted = "SUCCEEDED"
        self.core = UploadPlatform(transport=httpx.MockTransport(self.handle))

    def handle(self, req):
        path, key = req.url.path.removeprefix("/api/v1"), req.headers.get("idempotency-key")
        self.calls.append(path)
        if path.startswith("/embed/"):
            return httpx.Response(200, text="嵌入页", headers={"content-type": "text/html"})
        assert req.headers[DEPLOYMENT_HEADER] == DEPLOYMENT
        code = 200
        if path == "/system/health":
            data = dict(api="ready", database="ready", deployment_id=DEPLOYMENT)
        elif path == "/platforms":
            data = dict(items=[self.platform])
        elif path == "/accounts":
            assert req.url.params["view"] == "summary"
            data = dict(items=self.accounts)
        elif path == "/submissions":
            body = json.loads(req.content)
            for prev_key, prev_body in self.posts:
                if prev_key == key and prev_body != body:
                    return httpx.Response(409, json=dict(code="idempotency_conflict"), headers=self.header)
            self.posts.append((key, body))
            if self.rejection:
                return httpx.Response(409, json=dict(code=self.rejection), headers=self.header)
            if self.disconnected == "before":
                raise httpx.ReadTimeout("发出后未到达")
            content = Path(body["manifest_path"]).read_bytes()
            assert body["expected_version"] == version(content)
            manifest = yaml.safe_load(content)
            unit = manifest["upload_units"][0]
            root = unit["targets"][0]["options"]["remote_directory"]
            dirs = [root] + [root + "/" + d["relative_path"] for d in unit["directories"]]
            tasks = [str(uuid4()) for _ in unit["files"]]
            operations = [str(uuid4()) for _ in dirs]
            self.accepted = data = dict(status="accepted", work_id=manifest["work"]["id"], batch_id=str(uuid4()),
                config_version=version(content), task_ids=tasks, owned_task_ids=tasks[1:], referenced_task_ids=tasks[:1],
                directory_operation_ids=operations, owned_directory_operation_ids=operations,
                referenced_directory_operation_ids=[])
            self.status = dict(batch_id=data["batch_id"], work_id=data["work_id"],
                tasks=[dict(task_id=t, posting="SUCCEEDED") for t in tasks],
                directory_operations=[dict(directory_operation_id=d, remote_path=p, status="SUCCEEDED")
                                      for d, p in zip(operations, dirs)])
            if self.disconnected == "after":
                raise httpx.ReadTimeout("平台已受理，响应丢失")
            code = 201
        elif path == "/batches":
            assert req.url.params["work_id"] == self.accepted["work_id"]
            if req.url.params.get("cursor"):
                item = dict(id=str(uuid4()), task_count=1, directory_count=0, counts={self.reposted: 1})
                cursor = None
            else:
                n, m = len(self.status["tasks"]), len(self.status["directory_operations"])
                item = dict(id=self.accepted["batch_id"], task_count=n, directory_count=m, counts=dict(FAILED=n+m))
                cursor = "next+1"
            data = dict(items=[dict(item, work_id=self.accepted["work_id"])], next_cursor=cursor)
        else:
            assert path in ("/submissions/result", "/submissions/status") and key == self.posts[0][0]
            data = self.accepted if path.endswith("result") else self.status
            if not data:
                data, code = dict(code="submission_not_found"), 404
        return httpx.Response(code, json=data, headers=self.header)


@pytest.fixture
def case(tmp_path):
    binding_settings(tmp_path)
    with closing(Store(tmp_path / "session.db")) as store:
        target = store.add_target("live-a")
        config = SimpleNamespace(data_dir=tmp_path, output_dir=tmp_path / "录像")
        sim, app = Simulated(), FastAPI()
        runtime = SimpleNamespace(state="running", store=store, config=config)
        uploads = install_uploads(app, config, runtime, platform=sim.core)
        env = SimpleNamespace(store=store, target=target, root=config.output_dir, sim=sim, now=STARTED+100,
                              runtime=runtime, app=app, uploads=uploads, route="/api/uploads/session-uploads/"+target,
                              stop=asyncio.Event())
        env.cloud = app.state.session_deliveries.baidu
        env.cloud.clock = lambda: env.now
        env.row = lambda: store.row("SELECT * FROM baidu_deliveries")
        yield env


def record(c, valid_media, *, include=False, capture_data=False, grace=0, b=False, empty=False, early=False):
    store, target = c.store, c.target
    if b:
        store.save_posting_settings(target, True, BINDING)
    ledger.save_settings(store, target, 0, dict(BIND, include_companion=include))
    if capture_data:
        with store.transaction() as db:
            db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (target, STARTED))
    job = add_job(store, target, room(), STARTED)
    assert c.row() is None
    path = capture(store, job, c.root) / "part_000001.mp4"
    if early:
        c.key = target, store.row("SELECT session_key FROM jobs WHERE id=?", (job,))["session_key"]
        seal_archive(c, empty)
        assert c.row() is None and store.row("SELECT 1 FROM baidu_companion_generations")
    shutil.copyfile(valid_media, path)
    fields = dict(segment_index=1, file_path=str(path), generation_id=1, room_identity_status="verified",
                  playback_started_at=STARTED+2)
    first = emit(store, job, "segment_started", STARTED+2, **fields)
    store.record_event(job, first, STARTED+3, replay=True)
    emit(store, job, "segment_handed_off", STARTED+3, **fields, start_identity={"room_identity_status":"verified"},
         closed=True, source_identity=recording_archive.identity(path), is_final=True)
    c.key = (target, current(store, target)["session_key"])
    with store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
        session_ledger.close_session(db, *c.key, "anchor_offline", now=STARTED+60, merge_grace_sec=grace)
    finish_worker(store, job, STARTED+61)
    assert step(store, job, 1, STARTED+62)["phase"] == "validated"
    assert step(store, job, 1, STARTED+65)["phase"] == "staged"
    assert step(store, job, 1, STARTED+66)["cleanup_at"]
    if grace == 0:
        from src.orchestrator import simulator_volumes
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=lambda: STARTED+66)
        while mgr.step_once():
            pass
    sess_cur = current(store, target)
    if sess_cur["recording_directory"]:
        c.folder = Path(sess_cur["recording_directory"])
    else:
        c.folder = recording_archive.resolve_room_directory(
            store, c.root, sess_cur["anchor_uid"], sess_cur["room_id"],
            sess_cur["nickname"], sess_cur["started_at"], sess_cur["session_key"],
        )
    c.job = job
    if early:
        c.runner.manager._refresh_archives(set())
    elif capture_data:
        seal_archive(c, empty)


def seal_archive(c, empty):
    manager = CompanionManager(c.runtime, clock=lambda: STARTED+66)
    spec = ActiveSessionTarget(*c.key, "1200", "9001", "live-a", "测试主播", c.root)
    runner = _SessionRunner(manager, spec)
    if not empty:
        runner.writer.append_messages([_msg("thousand_milestone", STARTED+4, uid="101", nick="甲",
            detail=dict(milestone_no="23"), room_id="1200")])
        _rank_snapshot(runner.writer, [], source="thousand")
    _rank_snapshot(runner.writer, [], source="audience34")
    runner.state = "finished"
    runner.natural_end = True
    runner._persist_summary(STARTED+66)
    c.archive = runner.writer.directory
    c.runner = runner


async def advance(c, phase):
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: c.now)
    merged = False
    while mgr.step_once():
        merged = True
    if merged and getattr(c, "runner", None) is not None:
        c.runner.manager._refresh_archives(set())
    await c.cloud.step(c.stop)
    row = c.row()
    assert row["phase"] == phase, (row["phase"], row["reason"], row["notice"])
    return row


@pytest.mark.asyncio
@pytest.mark.parametrize("include,capture_data", [(False, False), (False, True), (True, True)])
async def test_real_archive_to_full_receipt_and_cleanup(case, valid_media, include, capture_data):
    c = case
    record(c, valid_media, include=include, capture_data=capture_data, grace=60, b=include)
    assert c.row()["due"] == STARTED+125
    before = c.store.db.total_changes
    await advance(c, "waiting")
    assert not c.sim.calls and c.store.db.total_changes == before
    c.now += 25
    row = await advance(c, "prepared")
    originals = {p: p.read_bytes() for p in c.folder.rglob("*") if p.is_file() and "网盘交付" not in p.parts}
    path = Path(json.loads(row["request"])["manifest_path"])
    manifest = yaml.safe_load(path.read_bytes())
    assert manifest["version"] == 2 and manifest["work"]["ready"]
    sources = [p["path"] for p in manifest["assets"]["files"]]
    assert sources[0] == "001.mp4" and len(sources) == (9 if include else 1)
    if include:
        expected_companion = set(evidence.ATOMIC + evidence.APPEND) - {
            "rank_30_history.jsonl",
            "rank_30_latest.json",
            "like_visitors.jsonl",
            "pk_events.jsonl",
        }
        assert {Path(p).name for p in sources[1:]} == expected_companion
        assert not (path.parent / "伴随数据").exists()
        for rel in sources[1:]:
            dest = c.folder / rel
            assert rel.startswith("伴随数据/")
            assert dest.samefile(c.archive / dest.name)
            assert dest.read_bytes() == originals[c.archive / dest.name]
        assert all("网盘交付" not in f["relative_path"] for f in manifest["upload_units"][0]["files"])
    await advance(c, "tracking")
    assert len(c.sim.status["directory_operations"]) == (2 if include else 1)
    c.sim.calls.clear()
    await advance(c, "tracking")
    assert not c.sim.calls
    c.now += 30
    await advance(c, "succeeded")
    assert c.sim.calls == ["/submissions/status"]
    await advance(c, "succeeded")
    assert c.store.row("SELECT 1 FROM baidu_snapshots") is None
    assert not path.exists() and not (c.folder / "网盘交付").exists()
    assert all(p.read_bytes() == data for p, data in originals.items())
    assert len(c.sim.posts) == 1


def local(c):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=c.app), base_url="http://127.0.0.1:8000")


@pytest.mark.asyncio
async def test_ready_account_revision_and_offline_disable(case):
    c = case
    p = c.route + "/baidu-settings"
    async with local(c) as client:
        c.sim.accounts.append(dict(c.sim.account, platform="bilibili", reference=ACCOUNT["id"]))
        response = await client.get(p)
        assert response.headers["cache-control"] == "no-store"
        initial = response.json()
        assert not initial["enabled"] and initial["accounts"] == [dict(ACCOUNT, default_directory="/回放")]
        body = dict(enabled=True, deployment=DEPLOYMENT, account_id=ACCOUNT["id"], remote_user_id="302",
                    parent="/回放/", revision=0, preview=initial["preview"])
        assert (await client.post(p, json=body)).status_code == 422
        body["confirmed"] = True
        assert (await client.post(p, json=body, headers={"origin": "http://other.invalid"})).status_code == 403
        c.sim.accounts.append(dict(c.sim.account, id=str(uuid4()), reference=ACCOUNT["id"]))
        assert (await client.post(p, json=body)).status_code == 409
        c.sim.accounts.pop()
        c.sim.account.update(availability="blocked", block_reasons=["maintenance"])
        assert (await client.post(p, json=body)).status_code == 409
        c.sim.account.update(availability="ready", block_reasons=[])
        saved = (await client.post(p, json=body)).json()
        assert saved == dict(enabled=True, revision=1,
                             saved=dict(BIND, include_companion=True, include_companion_raw=True),
                             preview=initial["preview"])
        assert (await client.post(p, json=body)).status_code == 409
        c.sim.header.clear()
        offline = (await client.get(p)).json()
        assert offline["problem"] and offline["saved"] == saved["saved"] and not offline["accounts"]
        c.sim.calls.clear()
        assert not (await client.post(p, json=dict(enabled=False, revision=1, preview=offline["preview"]))).json()["enabled"]
        assert not c.sim.calls


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["maintenance", "credential_unverified", "credential_invalid", "account_blocked"])
async def test_only_temporary_queueing(case, reason):
    sim = case.sim
    sim.account.update(availability="blocked", block_reasons=[reason])
    sim.platform.update(enabled=False, reason="engine_unavailable")
    with pytest.raises(BridgeError):
        await platform.accounts(sim.core, DEPLOYMENT)
    if reason in ("maintenance", "credential_unverified"):
        assert (await platform.check_account(sim.core, DEPLOYMENT, ACCOUNT, automatic=True))["queued"]
    else:
        with pytest.raises(BridgeError) as failure:
            await platform.check_account(sim.core, DEPLOYMENT, ACCOUNT, automatic=True)
        assert failure.value.code == reason
    sim.platform["capabilities"]["conflict_fail"] = False
    with pytest.raises(BridgeError, match="同名拒绝"):
        await platform.check_account(sim.core, DEPLOYMENT, ACCOUNT, automatic=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before", "after", "missing_header"])
async def test_restart_queries_original_before_any_retry(case, valid_media, when):
    c = case
    record(c, valid_media)
    await advance(c, "prepared")
    c.sim.disconnected = "before" if when == "missing_header" else when
    row = await advance(c, "sending")
    assert row["request_key"] == c.sim.posts[0][0] and row["due"] == c.now + 15
    c.sim.disconnected = None
    c.now += 15
    c.cloud = BaiduDeliveries(c.uploads, lambda: c.now)
    c.sim.calls.clear()
    if when == "missing_header":
        c.sim.header.clear()
        await advance(c, "review")
        assert len(c.sim.posts) == 1
        return
    if when == "after":
        ledger.save_settings(c.store, c.target, 1, None)
        c.sim.accounts.clear()
    accepted = await advance(c, "tracking")
    assert accepted["batch_id"] == c.sim.accepted["batch_id"]
    assert c.sim.calls[0] == "/submissions/result"
    if when == "after":
        assert len(c.sim.posts) == 1 and accepted["notice"] and "/accounts" not in c.sim.calls
    else:
        assert len(c.sim.posts) == 2 and c.sim.posts[0] == c.sim.posts[1]


@pytest.mark.asyncio
async def test_review_page_embedded_batch_and_delayed_close_rechecks_reposts(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    await advance(c, "prepared")
    row = await advance(c, "tracking")
    batch = row["batch_id"]
    c.sim.status["tasks"][0]["posting"] = "UNCERTAIN"
    c.sim.status["directory_operations"][0]["status"] = "RUNNING"
    c.now += 30
    row = await advance(c, "review")
    assert row["due"] == c.now + 30
    with c.store.transaction() as db:
        db.executemany("""INSERT INTO recording_sessions(target_id,session_key,started_at,first_job_id,
            room_id,anchor_uid,web_rid,status,title_step) VALUES(?,?,?,?,'1300','9001','live-a','only_record','done')""",
            [(c.target, f"later-{i}", c.now+i, c.job) for i in range(31)])
    async with local(c) as client:
        c.sim.calls.clear()
        assert (await client.get(c.route)).json()["has_more"]
        items = (await client.get(c.route + "?review=true")).json()["items"]
        assert len(items) == 1 and not c.sim.calls
        cloud = items[0]["baidu"]
        assert cloud["copied"] == 0 and cloud["logical"] > 0 and cloud["can_close"] and len(cloud["issues"]) == 1
        assert "binding" not in cloud and "proof" not in cloud
        panel = "/api/uploads/panel?page=batches"
        for suffix in ("", "&batch_id="+batch+"&compact=true", "&batch_id="+batch+"&task_id="+batch):
            assert (await client.get(panel + suffix)).status_code == 422
        assert (await client.get(panel + "&batch_id="+str(uuid4()))).status_code == 404
        assert (await client.get(panel + "&batch_id="+batch)).json()["path"] == "/embed/app/batches/"+batch
        assert (await client.get("/api/uploads/panel?page=tasks&batch_id="+batch)).status_code == 422
        close = c.route + "/baidu-deliveries/" + row["id"] + "/close"
        body = dict(version=row["version"], confirmed=True)
        assert (await client.post(close, json=dict(body, confirmed=False))).status_code == 422
        assert (await client.post(close, json=dict(body, version=1))).status_code == 409
        assert (await client.post(close, json=body)).status_code == 409
        c.sim.status["directory_operations"][0]["status"] = "SUCCEEDED"
        c.sim.reposted = "RUNNING"
        assert (await client.post(close, json=body)).status_code == 409
        assert c.sim.calls.count("/batches") == 2
        c.sim.reposted = "SUCCEEDED"
        assert (await client.post(close, json=body)).json()["closed"]
        assert (await client.post(close, json=body)).status_code == 409
    c.sim.reposted = "QUEUED"
    await advance(c, "closed")
    assert c.store.row("SELECT * FROM baidu_snapshots")["error"]
    c.sim.reposted = "SUCCEEDED"
    c.now += 15
    await advance(c, "closed")
    assert not c.store.row("SELECT * FROM baidu_snapshots") and (c.archive / "messages.jsonl").exists()


@pytest.mark.asyncio
async def test_account_recovery_and_changed_settings_cancel_prepared(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    c.sim.account.update(availability="blocked", block_reasons=["credential_invalid"])
    assert "扫码" in (await advance(c, "waiting"))["reason"]
    assert not (c.folder / "网盘交付").exists()
    c.sim.account.update(availability="ready", block_reasons=[])
    c.now += 15
    stale = await advance(c, "prepared")
    ledger.save_settings(c.store, c.target, 1, dict(BIND, parent="/新"))
    assert c.row()["phase"] == "paused"
    with pytest.raises(BridgeError):
        await c.cloud.send(stale, c.stop)
    assert not c.sim.posts
    await advance(c, "paused")
    assert not c.store.row("SELECT * FROM baidu_snapshots")


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ["no_row", "no_directory", "last_error", "corrupt", "generation", "fault"])
async def test_never_silently_skip_companion(case, valid_media, broken):
    c = case
    record(c, valid_media, include=broken in ("no_row", "generation", "no_directory"), capture_data=broken != "no_row")
    with c.store.transaction() as db:
        if broken == "last_error":
            db.execute("UPDATE companion_sessions SET last_error_code='credential_invalid'")
        elif broken == "no_directory":
            db.execute("UPDATE companion_sessions SET directory=NULL")
        elif broken == "corrupt":
            with (c.archive / "messages.jsonl").open("ab") as f:
                f.write(b"extra")
        elif broken == "generation":
            path = c.archive / "meta.json"
            meta = json.loads(path.read_bytes())
            meta["visitor_generation"] = uuid4().hex
            path.write_text(json.dumps(meta), encoding="utf8")
        elif broken == "fault":
            db.execute("INSERT INTO companion_refresh VALUES(?,'1200',9,?)", (c.target,c.now+21600))
            db.execute("""INSERT INTO companion_repair_faults(target_id,room_id,session_key,kind,reason,version)
                VALUES(?,'1200',?,'confirmed','meta_missing',9)""", c.key)
    if broken in ("generation", "no_directory"):
        await advance(c, "review")
        assert not c.sim.posts and not (c.folder / "网盘交付").exists()
    else:
        row = await advance(c, "prepared")
        assert not json.loads(row["proof"])["files"]
        assert bool(row["backup_warning"]) == (broken == "no_row")
        await advance(c, "tracking")


def test_cloud_names_and_indexed_idle(case):
    plans = [r["detail"] for r in case.store.rows("EXPLAIN QUERY PLAN "+DUE, (0, 0))]
    assert all(any(index in line for line in plans) for index in ("baidu_due", "baidu_cleanup"))
    assert not any("TEMP B-TREE" in line for line in plans)
    assert baidu_path("/e\u0301/") == "/é"
    for name in ("/..", "relative", "/a//b", "/a:b", "/a ", "/"+"😀"*128):
        with pytest.raises(BridgeError):
            baidu_path(name)
    for videos, files in ((["a", "A"], []), (["é", "e\u0301"], []), (["伴随数据"], ["meta.json"])):
        with pytest.raises(BridgeError):
            baidu_manifest(case.root, str(uuid4()), BIND, videos, files)


@pytest.mark.asyncio
async def test_two_natural_reopens_and_missing_or_late_evidence(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    for seq in (1, 2):
        stamp = STARTED + seq*100
        with c.store.transaction() as db:
            # 自然下播时仍在排队、从未启动的零片取消任务不属于复播片单。
            db.execute("""INSERT INTO jobs(id,target_id,session_key,status,stop_reason,created_at)
                VALUES(?,?,?,'cancelled','anchor_offline',?)""", (uuid4().hex, *c.key, stamp-1))
            db.execute("INSERT OR REPLACE INTO companion_observations VALUES(?,?,?,'1200','9001',?,?,?,?,?)",
                       (c.target, seq, c.key[1], stamp-60, stamp-50, stamp-39, 0, 10))
            session_ledger.reopen(db, c.key, stamp)
        assert c.row()["phase"] == "recording" and c.row()["due"] is None
        manager = CompanionManager(c.runtime, clock=lambda: stamp+1)
        runner = _SessionRunner(manager, c.runner.spec, resumed_gap=(stamp-34, "session_reopened"))
        runner._persist_summary()
        job = add_job(c.store, c.target, room(), stamp)
        assert job and current(c.store, c.target)["session_key"] == c.key[1]
        path = capture(c.store, job, c.root, first_media=stamp+2) / "part_000001.mp4"
        shutil.copyfile(valid_media, path)
        fields = dict(segment_index=1, file_path=str(path), generation_id=1, room_identity_status="verified",
                      playback_started_at=stamp+2)
        emit(c.store, job, "segment_started", stamp+2, **fields)
        emit(c.store, job, "segment_handed_off", stamp+3, **fields, start_identity={"room_identity_status":"verified"},
             closed=True, source_identity=recording_archive.identity(path), is_final=True)
        with c.store.transaction() as db:
            db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
            session_ledger.close_session(db, *c.key, "anchor_offline", now=stamp+60, merge_grace_sec=0)
        finish_worker(c.store, job, stamp+61)
        for when in (62, 65, 66):
            step(c.store, job, 1, stamp+when)
        from src.orchestrator import simulator_volumes
        mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: stamp+66)
        while mgr.step_once():
            pass
        manager.clock = lambda: stamp+66
        runner.state = "finished"
        runner.natural_end = True
        runner._persist_summary(stamp+66)
    c.now = STARTED+300
    with closing(Store(c.store.path)) as restarted:
        proof = evidence.inspect(restarted, c.row(), c.now)
        assert len(proof["videos"]) == 3
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_reopen_history SET first_end=first_end-100 WHERE seq=1")
    with pytest.raises(BridgeError, match="复播起止"):
        evidence.inspect(c.store, c.row(), c.now)
    with c.store.transaction() as db:
        db.execute("DELETE FROM baidu_reopen_history WHERE seq=1")
    assert "次数" in (await advance(c, "review"))["reason"]


@pytest.mark.asyncio
async def test_split_before_first_clip_and_never_retroactive(case, valid_media):
    c = case
    record(c, valid_media, b=True)
    prior = await advance(c, "prepared")
    observe_room(c.store, c.target, room(), c.now)
    with c.store.transaction() as db:
        db.execute("""INSERT INTO deliveries(id,work_id,deployment,account_id,frozen,request_key)
                      VALUES('order','work','deployment','a','{}','key')""")
        db.execute("UPDATE recording_sessions SET arrangement_id='order'")
        key = c.store._accept_recording(db, c.target, c.now)
        assert key and key != c.key[1]
    assert c.store.row("SELECT * FROM baidu_split")["session_key"] == key
    assert c.row()["phase"] == "review" and not c.row()["work_id"]
    with pytest.raises(BridgeError):
        await c.cloud.send(prior, c.stop)
    with c.store.transaction() as db:
        db.execute("""INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,
            anchor_uid,web_rid,title_step) VALUES(?,?,?,?,'1200','9001','live-a','done')""", (c.target,key,c.job,c.now))
        ledger.opened(db, (c.target, key))
    assert [r["reason"] for r in c.store.rows("SELECT reason FROM baidu_deliveries")] == [ledger.SPLIT]*2
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_snapshot_space_stop_reuse_and_cleanup(case, valid_media, monkeypatch):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    with monkeypatch.context() as patch:
        patch.setattr(shutil, "disk_usage", lambda path: SimpleNamespace(free=0))
        assert "空间" in (await advance(c, "waiting"))["reason"]
    c.now += 15
    c.stop.set()
    await advance(c, "waiting")
    c.now += 30
    c.stop.clear()
    row = await advance(c, "prepared")
    manifest = Path(json.loads(row["request"])["manifest_path"])
    assert manifest.is_file() and not (manifest.parent / "伴随数据").exists()
    snap = c.store.row("SELECT * FROM baidu_snapshots")
    assert snap["copied"] == 0 and snap["logical"] > 0
    ledger.save_settings(c.store, c.target, 1, None)
    await advance(c, "cancelled")
    assert not manifest.exists() and not (c.folder / "网盘交付").exists()
    assert not c.store.row("SELECT * FROM baidu_snapshots")
    assert (c.archive / "messages.jsonl").is_file()


@pytest.mark.asyncio
async def test_missing_components_and_changed_disk_before_send(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    row = await advance(c, "prepared")
    path = Path(json.loads(row["request"])["manifest_path"])
    old = c.root.with_name("暂时不可用")
    c.root.rename(old)
    assert "录像盘" in (await advance(c, "prepared"))["reason"]
    old.rename(c.root)
    c.now += 15
    with path.open("ab") as stream:
        stream.write(b"changed")
    assert "清单" in (await advance(c, "review"))["reason"]
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_confirmed_bad_receipt_and_nonterminal_status(case, valid_media):
    c = case
    record(c, valid_media)
    await advance(c, "prepared")
    row = await advance(c, "tracking")
    receipt, status = c.sim.accepted, c.sim.status
    for changes in (dict(owned_task_ids=receipt["task_ids"]), dict(directory_operation_ids=[]),
                    dict(task_ids=receipt["task_ids"]*2), dict(work_id=str(uuid4()))):
        with pytest.raises(BridgeError):
            platform.receipt(dict(receipt, **changes), row, json.loads(row["proof"]))
    for changes in (dict(tasks=[]), dict(tasks=status["tasks"]*2), dict(directory_operations=[]),
                    dict(tasks=[dict(status["tasks"][0], posting="UNKNOWN")])):
        with pytest.raises(BridgeError):
            platform.result(dict(status, **changes), receipt, json.loads(row["proof"])["directories"])
    c.sim.status["tasks"] = []
    c.now += 30
    row = await advance(c, "review")
    with pytest.raises(BridgeError):
        await c.cloud.close(c.target, row["id"], row["version"])
    assert c.store.row("SELECT cleanup_at FROM baidu_snapshots")["cleanup_at"] is None


@pytest.mark.parametrize("posting,cloud", [(False, False), (False, True), (True, False), (True, True)])
def test_switches_activate_live_session_and_never_retroactively_on_replay(case, posting, cloud):
    c = case
    if posting:
        c.store.save_posting_settings(c.target, True, BINDING)
    if cloud:
        ledger.save_settings(c.store, c.target, 0, BIND)
    job = add_job(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM jobs")["session_key"]
    with c.store.transaction() as db:
        db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,state)
                      VALUES(?,?,'1200','collecting')""", key)
        assert c.row() is None
        session_ledger.first_segment(db, job, STARTED+1, STARTED+1, False)
    if not cloud:
        # T80：在播首片后开启百度网盘立即激活本场
        ledger.save_settings(c.store, c.target, 0, BIND)
    with c.store.transaction() as db:
        session_ledger.first_segment(db, job, STARTED+2, STARTED+2, False)
        session_ledger.first_segment(db, job, STARTED+3, STARTED+3, True)
        assert c.row() is not None and c.row()["companion"] == 1
        session_ledger.close_session(db, *key, "manual_stop", now=STARTED+4)
        assert c.row()["phase"] == "review" and c.row()["due"] is None
        assert bool(c.store.row("SELECT enabled FROM posting_settings")) == posting


@pytest.mark.asyncio
async def test_never_send_while_companion_active_or_file_missing(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    c.cloud.companion = SimpleNamespace(_runners={c.key: c.runner})
    assert "收尾" in (await advance(c, "waiting"))["reason"]
    assert not c.sim.calls
    c.cloud.companion._runners.clear()
    c.now += 15
    await advance(c, "prepared")
    # 跳过短窗口复用并删除原档，发单前 verify 应拦下而不提交。
    c.now += 60
    (c.archive / "messages.jsonl").unlink()
    assert "变化" in (await advance(c, "review"))["reason"]
    assert not c.sim.posts


@pytest.mark.asyncio
async def test_loop_waits_for_inflight_copy_and_only_claims_once(case, monkeypatch):
    started, finished = asyncio.Event(), asyncio.Event()
    calls = []
    async def busy(stop):
        calls.append(1)
        started.set()
        await finished.wait()
    deliveries = case.app.state.session_deliveries
    monkeypatch.setattr(case.cloud, "step", busy)
    task = asyncio.create_task(deliveries.run(case.stop))
    await asyncio.wait_for(started.wait(), 2)
    await asyncio.sleep(.6)
    case.stop.set()
    await asyncio.sleep(.05)
    assert not task.done() and calls == [1]
    finished.set()
    await asyncio.wait_for(task, 2)


@pytest.mark.asyncio
async def test_zero_visitors_remain_local_and_unlisted_files_excluded(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True, empty=True)
    private = c.archive / "private.sqlite"
    private.write_bytes(b"never include")
    visitors = c.archive / "visitors.jsonl"
    assert visitors.is_file() and not visitors.stat().st_size
    row = await advance(c, "prepared")
    assert set(json.loads(row["proof"])["files"]) == {"meta.json", "rank_34_history.jsonl", "rank_34_latest.json"}
    assert visitors.is_file() and private.read_bytes() == b"never include"


@pytest.mark.asyncio
async def test_sent_then_reopen_never_reposts_and_ignores_late_account_errors(case, valid_media):
    c = case
    record(c, valid_media)
    await advance(c, "prepared")
    c.sim.disconnected = "after"
    await advance(c, "sending")
    with c.store.transaction() as db:
        session_ledger.reopen(db, c.key, c.now+5)
    c.sim.accounts.clear()
    c.sim.header.clear()
    for _ in range(2):
        c.now = c.row()["due"]
        assert (await advance(c, "review"))["due"] > c.now
    c.sim.header[DEPLOYMENT_HEADER] = DEPLOYMENT
    c.now = c.row()["due"]
    row = await advance(c, "tracking")
    assert "全目录" in row["notice"] and len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_zero_copy_allows_meta_rewrite_and_checks_manifest_before_send(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    await advance(c, "prepared")
    # ADR 0032：不做 inode/mtime 防篡改拦截，等价重写 meta.json 不再误拦。
    new = c.folder / "new"
    path = c.archive / "meta.json"
    shutil.copy2(path, new)
    new.replace(path)
    c.now += 60
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_early_companion_seal_and_changed_generation_reprepare(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True, early=True)
    old = await advance(c, "prepared")
    assert json.loads(old["proof"])["gate"]["companion"]["visitor_generation"] == c.runner.token
    c.runner.manager.clock = lambda: STARTED+67
    next_runner = _SessionRunner(c.runner.manager, c.runner.spec)
    next_runner.state = "finished"
    next_runner.natural_end = True
    next_runner._persist_summary(STARTED+67)
    assert c.row()["phase"] == "waiting" and not c.row()["request"] and not c.row()["work_id"]
    assert c.store.row("SELECT cleanup_at FROM baidu_snapshots")["cleanup_at"] == 0
    await advance(c, "waiting")
    fresh = await advance(c, "prepared")
    assert fresh["work_id"] != old["work_id"] and next_runner.token != c.runner.token
    assert json.loads(fresh["proof"])["gate"]["companion"]["visitor_generation"] == next_runner.token
    await advance(c, "tracking")
    c.now += 30
    await advance(c, "succeeded")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["rejected", "withdrawn", "late_receipt", "work_id_mismatch"])
async def test_release_rejected_only_after_second_lookup(case, valid_media, failure):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    prepared = await advance(c, "prepared")
    manifest = Path(json.loads(prepared["request"])["manifest_path"])
    assert not (manifest.parent / "伴随数据").exists()
    if failure in ("rejected", "work_id_mismatch"):
        c.sim.rejection = "invalid_manifest" if failure == "rejected" else failure
    else:
        c.sim.disconnected = "before" if failure == "withdrawn" else "after"
        await advance(c, "sending")
        ledger.save_settings(c.store, c.target, 1, None)
        c.now += 15
        late = c.sim.accepted
        c.sim.accepted = None
    row = await advance(c, "review")
    assert row["request_key"] and row["due"] is None and not row["receipt"]
    snap = c.store.row("SELECT * FROM baidu_snapshots")
    if failure == "work_id_mismatch":
        assert snap["cleanup_at"] is None and manifest.exists()
        return
    assert snap["cleanup_at"] == 0 and manifest.exists()
    c.sim.header.clear()
    await advance(c, "review")
    assert c.store.row("SELECT error FROM baidu_snapshots")["error"] and manifest.exists()
    c.sim.header[DEPLOYMENT_HEADER] = DEPLOYMENT
    c.now += 15
    if failure == "late_receipt":
        c.sim.accepted = late
        await advance(c, "tracking")
        assert manifest.exists() and c.store.row("SELECT cleanup_at FROM baidu_snapshots")["cleanup_at"] is None
    else:
        await advance(c, "review")
        assert not manifest.exists() and not c.store.row("SELECT * FROM baidu_snapshots")
    assert c.sim.calls[-1] == "/submissions/result" and len(c.sim.posts) == 1
    assert c.row()["request_key"] == row["request_key"]
    assert (c.archive / "messages.jsonl").is_file()


@pytest.mark.parametrize("reason", ["manual_stop", "test_yielded", "live_session_changed"])
def test_late_offline_cannot_hide_nonnatural_end(case, reason):
    c = case
    ledger.save_settings(c.store, c.target, 0, BIND)
    job = add_job(c.store, c.target, room(), STARTED)
    key = c.target, c.store.row("SELECT session_key FROM jobs")["session_key"]
    with c.store.transaction() as db:
        if reason == "manual_stop":
            db.execute("UPDATE jobs SET stop_reason='manual_stop' WHERE id=?", (job,))
        session_ledger.first_segment(db, job, STARTED+1, STARTED+1, False)
        if reason != "manual_stop":
            db.execute("UPDATE recording_sessions SET close_reason=?", (reason,))
        session_ledger.close_session(db, *key, "anchor_offline", now=STARTED+5)
    assert c.row()["phase"] == "review" and c.row()["due"] is None
    assert not c.sim.calls


@pytest.mark.asyncio
async def test_baidu_submission_sets_assets_verified_and_handles_slimmed_batches(case, valid_media):
    c = case
    record(c, valid_media, include=True, capture_data=True)
    # 补充真实已发布原始流分卷与伴随 raw 压缩报文，覆盖视频 + 原始流 + 伴随 + raw/ 四类素材
    origin_dir = c.folder / "原始流"
    origin_dir.mkdir(parents=True, exist_ok=True)
    origin_file = origin_dir / "001.mp4"
    shutil.copyfile(valid_media, origin_file)
    origin_ident = list(recording_archive.identity(origin_file))
    origin_id = json.dumps(origin_ident)
    origin_owner = json.dumps(origin_ident[:2])
    origin_size = origin_file.stat().st_size
    verification = json.dumps({
        "duration_sec": 2.0,
        "has_audio": True,
        "kept_counts": {"video": 10, "audio": 10},
        "parts": [{"run_seq": 1, "part_seq": 1, "kept_counts": {"video": 10, "audio": 10}}],
    })
    source_manifest = json.dumps([{
        "run_seq": 1, "part_seq": 1, "protocol": "flv",
        "raw_path": str(origin_file), "file_identity": origin_id,
    }])
    with c.store.transaction() as db:
        db.execute("""INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,
            room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,directory,started_at,updated_at,
            writer_epoch,hls_missing_segments,disk_stopped)
            VALUES(?,?,'stage-1',?,'1200','9001','live-a',1,2,3,'finished',?,?,?,NULL,0,0)""",
            (*c.key, str(c.root), str(c.folder), STARTED + 2, STARTED + 62))
        db.execute("""INSERT INTO origin_stream_segments(target_id,session_key,run_seq,part_seq,epoch,protocol,
            raw_path,file_owner,file_identity,size_bytes,started_at,ended_at,has_media,state,volume_index,
            forced_cut_no_entry,hls_seq_gap) VALUES(?,?,1,1,1,'flv',?,?,?,?, ?,?,1,'published',1,0,0)""",
            (*c.key, str(origin_file), origin_owner, origin_id, origin_size, STARTED + 2, STARTED + 4))
        db.execute("""INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,room_id,anchor_uid,
            recording_root,epoch,file_name,file_path,candidate_identity,file_identity,size_bytes,duration_sec,
            has_audio,source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,
            io_attempts,published_at,verification)
            VALUES(?,?,1,'1200','9001',?,1,'001.mp4',?,?,?,?,2.0,1,?,1,'published',1,?,?,0,?,?)""",
            (*c.key, str(c.root), str(origin_file), origin_id, origin_id, origin_size,
             source_manifest, str(c.root / "_work" / "v1"), origin_size, STARTED + 62, verification))
        db.execute("UPDATE baidu_deliveries SET origin_stream=1 WHERE target_id=? AND session_key=?", c.key)
    raw_dir = c.archive / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    raw_file = raw_dir / "ws_001.bin.gz"
    raw_file.write_bytes(b"\x1f\x8b\x08\x00test-raw-archive")
    prepared = await advance(c, "prepared")
    req = json.loads(prepared["request"])
    assert req["assets_verified"] is True
    manifest = yaml.safe_load(Path(req["manifest_path"]).read_bytes())
    assert "assets_verified" not in manifest
    asset_paths = {item["path"] for item in manifest["assets"]["files"]}
    assert {"001.mp4", "原始流/001.mp4", "伴随数据/messages.jsonl", "伴随数据/raw/ws_001.bin.gz"} <= asset_paths
    await advance(c, "tracking")
    assert len(c.sim.posts) == 1 and c.sim.posts[0][1]["assets_verified"] is True

    # 列表／批次响应瘦身后不含 snapshot.manifest，人工结案仍正常通过
    c.sim.status["tasks"][0]["posting"] = "FAILED"
    c.now += 30
    review_row = await advance(c, "review")
    async with local(c) as client:
        resp = await client.post(
            f"{c.route}/baidu-deliveries/{review_row['id']}/close",
            json={"version": review_row["version"], "confirmed": True},
        )
        assert resp.status_code == 200 and resp.json()["closed"] is True
    assert "/batches" in c.sim.calls


@pytest.mark.asyncio
async def test_baidu_submission_replays_legacy_request_without_assets_verified(case, valid_media):
    c = case
    record(c, valid_media, include=False, capture_data=False)
    prepared = await advance(c, "prepared")
    legacy_req = json.loads(prepared["request"])
    legacy_req.pop("assets_verified", None)
    with c.store.transaction() as db:
        db.execute("UPDATE baidu_deliveries SET request=? WHERE id=?",
                   (json.dumps(legacy_req, ensure_ascii=False), prepared["id"]))
    # 模拟升级前已持原 Idempotency-Key 发出但超时中断（sending），升级后原键原体查回并重放无 409
    c.sim.disconnected = "before"
    sending = await advance(c, "sending")
    assert sending["request_key"] and len(c.sim.posts) == 1
    assert c.sim.posts[0][0] == sending["request_key"] and "assets_verified" not in c.sim.posts[0][1]
    c.sim.disconnected = None
    c.now += 15
    await advance(c, "tracking")
    assert len(c.sim.posts) == 2
    assert c.sim.posts[1][0] == sending["request_key"]
    assert c.sim.posts[1][1] == c.sim.posts[0][1] and "assets_verified" not in c.sim.posts[1][1]


def test_baidu_delivery_failed_formats_integer_error_codes_without_leaking_paths(case, valid_media):
    c = case
    record(c, valid_media, include=False, capture_data=False)
    row = c.store.row("SELECT * FROM baidu_deliveries WHERE target_id=? AND session_key=?", c.key)
    exc = PermissionError(13, "private_marker", r"D:\secret\user\clip.mp4")
    exc.winerror = 32
    c.cloud.failed(row, exc)
    updated = c.store.row("SELECT reason FROM baidu_deliveries WHERE id=?", (row["id"],))
    assert "PermissionError(winerror=32, errno=13)" in updated["reason"]
    assert "private_marker" not in updated["reason"] and "secret" not in updated["reason"]
