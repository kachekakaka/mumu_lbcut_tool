"""本机实际 HTTP 入口、YAML 与平台回执恢复。"""

import asyncio
import json
import os
from pathlib import Path
import ssl
import sqlite3
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient
import httpx
import pytest
import yaml

from src.companion import http_context
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store
from src.orchestrator.upload_manifest import manifest_path, version
from src.orchestrator.upload_platform import BridgeError, UploadPlatform
from src.orchestrator import recording_archive
from src.orchestrator import upload_platform as api
from test_session_deliveries import FIELDS, STARTED, add_job, binding_settings, capture, finish_clip, room, start_clip
from upload_platform_fixture import DEPLOYMENT, Platform


ORIGIN = "http://127.0.0.1:8000"
UPLOADS = "/api/uploads"
BASE = UPLOADS + "/segment-uploads"
SIM_BASE = UPLOADS + "/simulator-volumes"
STREAM_HEADERS = {"Content-Type":"application/x-ndjson", api.DEPLOYMENT_HEADER:DEPLOYMENT}
RESULT = {"preview_id":str(uuid4()), "work_id":str(uuid4()), "config_version":"a"*64,
          "expires_at":"2026-12-14T12:00:00Z", "manifest":{}, "warnings":["示例"]}
END = (json.dumps({"type":"result","data":RESULT}, ensure_ascii=False)+"\n").encode()


@pytest.fixture
def host(tmp_path):
    data = tmp_path / "runtime"
    root = tmp_path / "videos"
    store = Store(data / "orchestrator.sqlite3")
    target = store.add_target("live-a")
    job = add_job(store, target, room("测试"), STARTED - 1)
    raw_clip = capture(store, job, root) / "part_000001.mp4"
    start_clip(store, job, 1, raw_clip, STARTED)
    finish_clip(store, job, 1, raw_clip, STARTED + 2)
    sess = store.row("SELECT * FROM recording_sessions WHERE target_id=?", (target,))
    skey = sess["session_key"]
    sdir = recording_archive.resolve_room_directory(
        store, root, sess["anchor_uid"], sess["room_id"], sess["nickname"], sess["started_at"], skey
    )
    clip = sdir / "001.mp4"
    clip.write_bytes(raw_clip.read_bytes())
    ident = recording_archive.identity(clip)
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET recording_directory=? WHERE target_id=? AND session_key=?", (str(sdir), target, skey))
        db.execute(
            """UPDATE segments SET session_index=1, volume_index=1, archive_state='published',
               file_path=?, archive_path=?, archive_identity=? WHERE job_id=? AND segment_index=1""",
            (str(clip), str(clip), json.dumps(ident), job),
        )
        db.execute(
            """INSERT INTO simulator_volumes(
                target_id,session_key,volume_index,recording_root,anchor_uid,room_id,batch_seq,kind,
                file_name,file_path,file_identity,size_bytes,duration_sec,has_audio,
                source_manifest,source_count,quality_flags_json,state,sources_cleaned,published_at,created_at,updated_at)
               VALUES(?,?,1,?,?,?,1,'normal','001.mp4',?,?,?,2.0,1,?,1,'[]','published',1,?,?,?)""",
            (target, skey, str(root), sess["anchor_uid"], sess["room_id"],
             str(clip), json.dumps(ident), clip.stat().st_size,
             json.dumps([{"job_id": job, "segment_index": 1, "status": "finished", "media_offset": 0.0, "duration_sec": 2.0}]),
             STARTED + 3, STARTED + 2, STARTED + 3),
        )
    vol_ref = f"{target}/{skey}"
    binding_settings(data)
    platform = Platform()

    def app():
        runtime = SimpleNamespace(store=store, state="running", start=lambda: None, close=lambda: None)
        return create_app(ServerConfig(data, root), runtime,
                          platform=platform.client)

    def client():
        return TestClient(app(), base_url=ORIGIN, client=("127.0.0.1", 50000))

    yield client, platform, store, vol_ref, clip
    store.close()


def preview(client, platform, vol_ref, fields=FIELDS, **extra):
    response = client.post(f"{SIM_BASE}/preview/{vol_ref}/1", json={
        "deployment": platform.deployment, "account_id": platform.account["id"],
        "remote_user_id": platform.account["remote_user_id"], "parameters": fields, **extra,
    })
    return response


def confirm(client, stage):
    return client.post(BASE + "/confirm/" + stage["ticket"], json={"quality_confirmed": True})


def second_account(platform):
    other = dict(id=str(uuid4()), remote_user_id='43', display_name='测试账号乙')
    platform.accounts.append(other)
    return dict(account_id=other['id'], remote_user_id=other['remote_user_id'])


@pytest.mark.parametrize("reopen", ["返回修改", "重开窗口", "重启服务"])
def test_edit_account_before_confirmation_and_freeze_one_delivery(host, reopen):
    client, platform, store, job, clip = host
    b = second_account(platform)
    def choose_b(browser, first):
        context = browser.get(f"{SIM_BASE}/context/{job}/1").json()
        assert len(context['accounts']) == 2
        current = preview(browser, platform, job, **b).raise_for_status().json()
        assert current['work']['id'] == first['work']['id']
        assert yaml.safe_load(manifest_path(clip.parent, 1).read_bytes())['upload_units'][0]['targets'][0]['account'] == b['account_id']
        assert confirm(browser, first).status_code == 409 and not platform.tasks
        accepted = confirm(browser, current).raise_for_status().json()
        assert confirm(browser, current).json()['id'] == accepted['id']
        for account in ({}, b):
            assert preview(browser, platform, job, **account).json()['code'] == 'arrangement_conflict'
        assert len(platform.tasks) == 1 and store.row("SELECT account_id FROM deliveries")['account_id'] == b['account_id']
    with client() as browser:
        first = preview(browser, platform, job).raise_for_status().json()
        if reopen == '返回修改':
            choose_b(browser, first)
        elif reopen == '重开窗口':
            # 另一个未确认过的账号曾因旧清单冲突留下空版本。
            akey = job.replace('/', '|') + '|1'
            with store.transaction() as db:
                db.execute('INSERT INTO upload_drafts VALUES(?,?,?,?,?,NULL)', ('simulator', akey, platform.deployment,
                                                                               b['account_id'], str(uuid4())))
            choose_b(browser, first)
    if reopen == '重启服务':
        with client() as restarted:
            choose_b(restarted, first)


def test_old_preview_reply_and_round_trip_account_cannot_confirm(host, monkeypatch):
    client, platform, _, job, _ = host
    b = second_account(platform)
    arrived, release = threading.Event(), threading.Event()
    original = platform.client.preview
    async def delayed(*args):
        result = await original(*args)
        if not arrived.is_set():
            arrived.set()
            await asyncio.to_thread(release.wait, 8)
        return result
    monkeypatch.setattr(platform.client, 'preview', delayed)
    with client() as browser, ThreadPoolExecutor(max_workers=1) as worker:
        slow = worker.submit(preview, browser, platform, job)
        try:
            assert arrived.wait(6)
            first_b = preview(browser, platform, job, **b).raise_for_status().json()
        finally:
            release.set()
        assert slow.result(timeout=6).json()['code'] == 'version_conflict'
        middle = preview(browser, platform, job).raise_for_status().json()
        latest_b = preview(browser, platform, job, **b).raise_for_status().json()
        assert first_b['work'] == latest_b['work']
        for stale in (first_b, middle):
            assert confirm(browser, stale).json()['code'] == 'version_conflict'
        assert not platform.tasks
        assert confirm(browser, latest_b).raise_for_status().json()['task_id'] and len(platform.tasks) == 1


def test_preview_recovers_after_file_written_before_version_commit(host):
    client, platform, store, job, clip = host
    b = second_account(platform)
    with client() as browser:
        first = preview(browser, platform, job).raise_for_status().json()
        with store.transaction() as db:
            db.execute("""CREATE TEMP TRIGGER lose_version BEFORE INSERT ON upload_drafts
                WHEN NEW.config_version IS NOT NULL BEGIN SELECT RAISE(ABORT,'模拟版本提交失败'); END""")
        with pytest.raises(sqlite3.IntegrityError, match='模拟版本提交失败'):
            preview(browser, platform, job, **b)
        path = manifest_path(clip.parent, 1)
        before = (path.read_bytes(), path.stat().st_mtime_ns)
        with store.transaction() as db:
            db.execute('DROP TRIGGER lose_version')
    with client() as restarted:
        fixed = preview(restarted, platform, job, **b).raise_for_status().json()
        assert fixed['work']['id'] == first['work']['id'] and not platform.tasks
        assert before == (path.read_bytes(), path.stat().st_mtime_ns)
        assert confirm(restarted, fixed).raise_for_status().json()['task_id'] and len(platform.tasks) == 1


def test_preview_only_writes_yaml_and_repeat_confirmation_links_one_task(host):
    client, platform, store, job, clip = host
    with client() as browser:
        data = browser.get(f"{SIM_BASE}/context/{job}/1").json()
        assert data["filename"] == clip.name
        first = preview(browser, platform, job).json()
        second = preview(browser, platform, job, FIELDS | {"description": "同一安排重新预览"}).json()
        assert first["work"]["id"] == second["work"]["id"]
        assert not platform.tasks
        assert store.rows("SELECT * FROM delivery_assets") == []
        assert browser.get(second["media_url"], headers={"Range": "bytes=0-3"}).content == clip.read_bytes()[:4]
        assert confirm(browser, first).json()["code"] == "version_conflict"
        accepted = confirm(browser, second).json()
        again = confirm(browser, second).json()
        assert accepted["task_id"] == again["task_id"]
        assert len(platform.tasks) == 1
        assert accepted["work_id"] == second["work"]["id"]
        path = platform.trace[1][2]
        assert Path(path["manifest_path"]).is_file()
        saved = store.row("SELECT * FROM deliveries")
        assert Path(saved["manifest_path"]) == clip.parent / "投稿/001/upload.yaml"
        assert platform.trace[0][2]["asset_root"] == str(clip.parent)
        assert saved["config_version"] == version(Path(saved["manifest_path"]).read_bytes())
        result = browser.get(UPLOADS + "/panel", params={"page": "tasks", "task_id": accepted["task_id"]})
        assert result.status_code == 200
    with client() as restarted:
        vol_key = job.replace("/", "|") + "|1"
        records = restarted.get(SIM_BASE, params={"keys": vol_key}).json()["items"]
        assert [item["task_id"] for item in records] == [accepted["task_id"]]
        assert restarted.get(UPLOADS + "/tasks/" + accepted["task_id"]).json()["observed"] == "QUEUED"
    assert len(platform.tasks) == 1


def test_upload_form_reads_current_saved_tail_without_changing_quality_flags(host):
    client, _, store, job, _ = host
    tid, skey = job.split("/", 1)
    with client() as browser:
        url = f"{SIM_BASE}/context/{job}/1"
        flag_payload = [{"flag": "overlay_live_panel_window", "suspected_start_time": STARTED + 1.0,
                         "triggered_at": STARTED + 1.5, "position_kind": "media", "offset_sec": 1.0}]
        with store.transaction() as db:
            db.execute("UPDATE simulator_volumes SET quality_flags_json=? WHERE target_id=? AND session_key=? AND volume_index=1",
                       (json.dumps(flag_payload), tid, skey))
        after = browser.get(url).json()
        assert after["saved_offline_tail"] is False
        assert after["quality_flags"] == flag_payload


def test_loopback_gate_and_offline_panel(host):
    client, platform, _, job, _ = host
    with client() as browser:
        path = f"{SIM_BASE}/context/{job}/1"
        for headers in ({"Host": "localhost:8000"}, {"Host": "127.0.0.1:8001"}, {"Origin": "http://example.test"},
                        {"X-Forwarded-For": "127.0.0.1"}, {"Sec-Fetch-Site": "cross-site"}):
            assert browser.get(path, headers=headers).status_code == 403
        assert browser.post(f"{SIM_BASE}/preview/{job}/1", data={"category": "171"}).status_code == 415
        platform.available = False
        assert browser.get(UPLOADS + "/panel?page=accounts").json()["code"] == "platform_offline"


def test_upload_injected_transport_never_loads_certificates(monkeypatch):
    monkeypatch.setattr(http_context, "_context", None)
    monkeypatch.setattr(http_context, "_load_context", lambda: pytest.fail("替身不应加载证书"))
    core = UploadPlatform(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, text="ok", headers={"content-type": "text/html"})
    ))
    asyncio.run(core.panel("accounts"))


def test_only_preview_extends_total_and_read_timeout(monkeypatch):
    limits, requests = [], []
    original_timeout = asyncio.timeout

    def deadline(seconds):
        limits.append(seconds)
        return original_timeout(seconds)

    async def reply(request):
        requests.append((request.url.path, request.extensions["timeout"]))
        if request.url.path.endswith("/preview"):
            assert request.url.query == b"progress=1"
            return httpx.Response(200, headers=STREAM_HEADERS, content=END)
        return httpx.Response(200, json={"ok": True}, headers={api.DEPLOYMENT_HEADER: DEPLOYMENT})

    async def run():
        core = UploadPlatform(transport=httpx.MockTransport(reply))
        try:
            assert await core.preview(DEPLOYMENT, {}) == RESULT
            await core.submit({"deployment": DEPLOYMENT, "request_key": str(uuid4()), "request": "{}"})
        finally:
            await core.aclose()

    monkeypatch.setattr(asyncio, "timeout", deadline)
    asyncio.run(run())
    normal = {"connect": 5, "read": 15, "write": 15, "pool": 15}
    assert limits == [20, 60]
    assert requests == [
        ("/api/v1/submissions/preview", normal | {"read": 20}),
        ("/api/v1/submissions", normal | {"read": 60}),
    ]


def test_preview_read_timeout_allows_retry_without_submission(host):
    client, platform, store, job, _ = host

    async def slow_preview(request):
        response = await platform.handle(request)
        if request.url.path.endswith("/preview"):
            raise httpx.ReadTimeout("等待预览回执超时", request=request)
        return response

    with client() as browser:
        old = preview(browser, platform, job).raise_for_status().json()
        platform.client.transport = httpx.MockTransport(slow_preview)
        failed = preview(browser, platform, job)
        assert failed.status_code == 504
        assert failed.json() == {"code": "preview_timeout", "message": "等待预览超时，本次未提交上传。请稍后重新预览。"}
        assert confirm(browser, old).json()["code"] == "version_conflict"
        assert not platform.tasks and not store.rows("SELECT * FROM deliveries")
        platform.client.transport = httpx.MockTransport(platform.handle)
        fresh = preview(browser, platform, job).raise_for_status().json()
        assert fresh["work"]["id"] == old["work"]["id"] and fresh["ticket"] != old["ticket"]
        assert [event for event, *_ in platform.trace] == ["PREVIEW"] * 3


@pytest.mark.parametrize("mode,expected", [
    ("timeout", ("preview_timeout", 504)),
    ("switch", ("binding", 409)),
    ("offline", ("platform_offline", 503)),
])
def test_preview_deadline_during_body_read_without_extra_health_check(monkeypatch, mode, expected):
    monkeypatch.setattr(api, "PREVIEW_TIMEOUT", .1)
    paths = []

    class SlowBody(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'{"ok":'
            await asyncio.Event().wait()

    async def reply(request):
        paths.append(request.url.path)
        if mode == "offline":
            raise httpx.ConnectError("模拟平台离线", request=request)
        if mode == "switch":
            return httpx.Response(200, headers=STREAM_HEADERS | {api.DEPLOYMENT_HEADER: str(uuid4())}, stream=SlowBody())
        return httpx.Response(200, headers=STREAM_HEADERS, stream=SlowBody())

    core = UploadPlatform(transport=httpx.MockTransport(reply))
    with pytest.raises(BridgeError) as exc:
        asyncio.run(core.preview(DEPLOYMENT, {}))
    assert (exc.value.code, exc.value.status) == expected
    assert paths == ["/api/v1/submissions/preview"]


class PreviewChunks(httpx.AsyncByteStream):
    def __init__(self, chunks):
        self.chunks = chunks
        self.closed = False
        self.elapsed = 0

    async def __aiter__(self):
        for chunk in self.chunks:
            if isinstance(chunk, Exception):
                raise chunk
            if isinstance(chunk, int):
                # 只推进本次事件循环的时钟。让到期的取消回调有机会运行。
                self.elapsed += chunk
                await asyncio.sleep(0)
                await asyncio.sleep(0)
            else:
                yield chunk

    async def aclose(self):
        self.closed = True


def streamed(chunks, headers=STREAM_HEADERS):
    platform = Platform()
    body = PreviewChunks(chunks)
    paths = []

    async def handle(request):
        paths.append(request.url.path.rsplit("/",1)[1])
        if request.url.path.endswith("/health"):
            return await platform.handle(request)
        assert request.method == "POST" and request.url.query == b"progress=1"
        assert request.headers[api.DEPLOYMENT_HEADER] == DEPLOYMENT
        assert "idempotency-key" not in request.headers
        return httpx.Response(200, headers=headers, stream=body)

    async def run():
        loop = asyncio.get_running_loop()
        before = loop.time
        loop.time = lambda: before() + body.elapsed
        try:
            return await UploadPlatform(transport=httpx.MockTransport(handle)).preview(DEPLOYMENT, {})
        finally:
            loop.time = before

    try:
        return asyncio.run(run())
    finally:
        assert body.closed and paths == ["preview"]


PROGRESS = b'{"type":"progress","phase":"files","done":1,"total":2}\n'


def test_progress_renews_only_complete_lines_across_chunks():
    split = END.index("示".encode()) + 1
    assert streamed([15, PROGRESS[:8], PROGRESS[8:], 18, PROGRESS.replace(b":1",b":2"),
                     17, PROGRESS+END[:split], END[split:]]) == RESULT
    assert streamed([END]) == RESULT


@pytest.mark.parametrize("chunks", [[15, PROGRESS[:-1], 8, b"\n", END],
                                    [15, PROGRESS]*9 + [END], [PROGRESS, 21, END]])
def test_no_partial_line_keepalive_or_unbounded_total(chunks):
    with pytest.raises(BridgeError) as error:
        streamed(chunks)
    assert (error.value.code,error.value.status) == ("preview_timeout",504)


def test_http_200_can_be_a_platform_error():
    error = {"type":"error","status":422,"error":{"code":"invalid_path","message":"private",
             "request_id":"id","details":{}}}
    with pytest.raises(BridgeError) as exc:
        streamed([PROGRESS, (json.dumps(error)+"\n").encode()])
    assert (exc.value.code,exc.value.status) == ("invalid_path",422)
    assert "private" not in exc.value.message


@pytest.mark.parametrize("headers,expected", [
    ({"content-type":"application/x-ndjson"},"binding"),
    (list(STREAM_HEADERS.items())+[(api.DEPLOYMENT_HEADER,DEPLOYMENT)],"binding"),
    (STREAM_HEADERS | {api.DEPLOYMENT_HEADER:str(uuid4())},"binding"),
    (STREAM_HEADERS | {"Content-Type":"application/json"},"protocol"),
])
def test_stream_requires_matching_unique_deployment_and_mime(headers,expected):
    with pytest.raises(BridgeError) as error:
        streamed([END],headers)
    assert error.value.code == expected


@pytest.mark.parametrize("chunks", [
    [], [PROGRESS], [END[:-1]], [END,END], [END+PROGRESS], [b"\xff\n"], [b"{\n"],
    [PROGRESS.replace(b":1",b":true")+END], [PROGRESS.replace(b":1",b":-1")+END],
    [PROGRESS.replace(b"files",b"bad")+END], [b'{"type":"result","data":{}}\n'],
    [b'{"type":"error","status":200}\n'], [PROGRESS, httpx.RemoteProtocolError("EOF")],
    [b"x"*api.MAX_RESPONSE_BYTES,b"x"],
])
def test_invalid_or_truncated_stream_never_issues_preview(chunks):
    with pytest.raises(BridgeError) as error:
        streamed(chunks)
    assert (error.value.code,error.value.status) == ("protocol",502)


def test_cancelled_preview_propagates_and_submit_timeout_keeps_original_code():
    platform = Platform()
    started = asyncio.Event()

    async def reply(request):
        if request.url.path.endswith("/health"):
            return await platform.handle(request)
        if request.url.path.endswith("/preview"):
            started.set()
            await asyncio.Event().wait()
        raise httpx.ReadTimeout("等待受理回执超时", request=request)

    async def run():
        core = UploadPlatform(transport=httpx.MockTransport(reply))
        pending = asyncio.create_task(core.preview(DEPLOYMENT, {}))
        await asyncio.wait_for(started.wait(), 2)
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        with pytest.raises(BridgeError) as exc:
            await core.submit({"deployment": DEPLOYMENT, "request_key": str(uuid4()), "request": "{}"})
        assert (exc.value.code, exc.value.status) == ("platform_offline", 503)

    asyncio.run(run())


@pytest.mark.parametrize("error", [httpx.ConnectError, httpx.ConnectTimeout, TimeoutError])
def test_preview_connection_and_unrelated_timeouts_stay_offline(error):
    platform = Platform()

    async def reply(request):
        if request.url.path.endswith("/health"):
            return await platform.handle(request)
        raise error("模拟连接或系统错误")

    with pytest.raises(BridgeError) as exc:
        asyncio.run(UploadPlatform(transport=httpx.MockTransport(reply)).preview(DEPLOYMENT, {}))
    assert (exc.value.code, exc.value.status) == ("platform_offline", 503)


def test_upload_cold_start_shares_worker_and_survives_cancel(monkeypatch):
    from src.companion.protocol import DefaultCompanionTransport, PreparedRequest

    monkeypatch.setattr(http_context, "_context", None)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    release = threading.Event()
    clients, loads = [], []
    initialize = httpx.AsyncClient.__init__

    def new_client(client, *args, **kwargs):
        assert kwargs["verify"] is context
        assert not kwargs["trust_env"] and not kwargs["follow_redirects"]
        clients.append(client)
        initialize(client, *args, **kwargs)
        assert not client.cookies
        client.cookies.set("isolated", "1")

    async def reply(client, request, **kwargs):
        if request.url.host == "127.0.0.1":
            assert request.extensions["timeout"]["connect"] == 5
        return httpx.Response(200, request=request, text="ready", headers={"content-type": "text/html"})

    async def run():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        submit = loop.run_in_executor
        submissions = []

        def track(executor, fn, *args):
            submissions.append(fn)
            return submit(executor, fn, *args)

        def create(**kwargs):
            loads.append(threading.get_ident())
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return context

        monkeypatch.setattr(loop, "run_in_executor", track)
        monkeypatch.setattr(ssl, "create_default_context", create)
        monkeypatch.setattr(httpx.AsyncClient, "__init__", new_client)
        monkeypatch.setattr(httpx.AsyncClient, "send", reply)
        core = UploadPlatform()
        transport = DefaultCompanionTransport()
        first = asyncio.create_task(core.panel("overview"))
        try:
            await asyncio.wait_for(started.wait(), 3)
            other = asyncio.create_task(core.panel("accounts"))
            companion = asyncio.create_task(transport.http_get(
                PreparedRequest("https://example.test/", {})))
            await asyncio.sleep(0)
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert submissions == [http_context._load_context]
            assert not clients and loads[0] != threading.get_ident()
        finally:
            release.set()
        await asyncio.gather(other, companion)
        await core.panel("overview")
        assert len(loads) == 1 and len(clients) == 2
        await core.aclose()
        await transport.aclose()
        assert all(client.is_closed for client in clients)
        assert not http_context._loading

    asyncio.run(run())


@pytest.mark.parametrize("is_preview,first_limit", [(False, 60), (True, 20)])
def test_upload_init_timeout_sends_nothing_and_failure_can_retry(monkeypatch, is_preview, first_limit):
    monkeypatch.setattr(http_context, "_context", None)
    original_timeout = asyncio.timeout
    limits, sent = [], []
    release = threading.Event()

    def shortened_timeout(delay):
        limits.append(delay)
        return original_timeout(.1 if len(limits) == 1 else delay)

    def load(**kwargs):
        assert release.wait(4)
        raise ssl.SSLError("读取证书失败")

    async def reply(client, request, **kwargs):
        sent.append(request.url.path)
        return httpx.Response(200, request=request, json={"ok": True})

    async def run():
        core = UploadPlatform()
        monkeypatch.setattr(ssl, "create_default_context", load)
        monkeypatch.setattr(httpx.AsyncClient, "send", reply)
        monkeypatch.setattr(asyncio, "timeout", shortened_timeout)
        try:
            with pytest.raises(BridgeError) as exc:
                if is_preview:
                    # 单独触发预览的冷启动，避免前置健康检查先加载证书。
                    await core.request("/api/v1/submissions/preview", body={}, preview=True)
                else:
                    await core.request("/api/v1/submissions", body={"test": True})
            assert (exc.value.code, exc.value.status) == ("platform_offline", 503) and not sent
        finally:
            release.set()
        with pytest.raises(BridgeError) as exc:
            await core.panel("overview")
        assert exc.value.code == "platform_offline"
        assert not sent and not http_context._loading
        monkeypatch.setattr(ssl, "create_default_context", lambda **kw: ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT))
        assert await core.request("/api/v1/system/health") == {"ok": True}
        assert limits == [first_limit, 15, 15] and sent == ["/api/v1/system/health"]

    asyncio.run(run())


@pytest.mark.parametrize("change,code", [
    ("mid", "invalid_account"), ("deployment", "binding"), ("file", "segment_changed"),
])
def test_confirmation_needs_original_deployment_mid_and_file(host, change, code):
    client, platform, _, job, clip = host
    with client() as browser:
        stage = preview(browser, platform, job).json()
        if change == "mid":
            platform.account["remote_user_id"] = "123"
        elif change == "deployment":
            platform.deployment = "B"
        else:
            clip.write_bytes(b"changed")
        assert confirm(browser, stage).json()["code"] == code
        assert not platform.tasks


@pytest.mark.parametrize("category,private,code", [(999, True, "invalid_metadata"), (171, False, "unsupported_option")])
def test_platform_previews_reject_invalid_options(host, category, private, code):
    client, platform, _, job, _ = host
    platform.private = private
    with client() as browser:
        assert preview(browser, platform, job, FIELDS | {"category_id": category}).json()["code"] == code
    assert not platform.tasks


@pytest.mark.parametrize("change", ["duplicate", "unknown", "asset_escape"])
def test_tampered_yaml_invalidates_preview_without_rewriting_file(host, change):
    client, platform, store, job, _ = host
    with client() as browser:
        stage = preview(browser, platform, job).json()
        path = Path(platform.trace[0][2]["manifest_path"])
        content = path.read_bytes()
        if change == "duplicate":
            modified = content + b"version: 1\n"
        elif change == "unknown":
            modified = content + b"unknown_option: true\n"
        else:
            relative = b"001.mp4"
            assert relative in content
            modified = content.replace(relative, b"../outside.mp4")
        path.write_bytes(modified)
        assert confirm(browser, stage).json()["code"] == "version_conflict"
        assert preview(browser, platform, job).json()["code"] == "version_conflict"
        assert path.read_bytes() == modified
    assert not platform.tasks and not store.rows("SELECT * FROM deliveries")


def test_accepted_manual_request_recovers_without_yaml_or_resubmit(host):
    client, platform, store, job, _ = host

    async def lose_response(request):
        raise httpx.ReadError("已受理但连接断开", request=request)

    platform.after_accept = lose_response
    with client() as browser:
        accepted = confirm(browser, preview(browser, platform, job).json()).json()
        assert accepted["task_id"] is None
        assert preview(browser, platform, job, **second_account(platform)).json()['code'] == 'arrangement_conflict'
    row = store.row("SELECT * FROM deliveries")
    Path(row["manifest_path"]).unlink()
    platform.previews.clear()
    with client() as restarted:
        current = restarted.get(BASE + "/" + accepted["id"]).json()
        assert current["task_id"] == platform.tasks[row["request_key"]][1]["task_ids"][0]
        assert [entry[0] for entry in platform.trace] == ["PREVIEW", "POST", "GET"]
        with pytest.raises(BridgeError, match="未完成"):
            asyncio.run(platform.client.bound_request(DEPLOYMENT, "/submissions", body={"preview_id": current["task_id"]},
                                                      key=row["request_key"]))


@pytest.mark.parametrize("edit", [False, True])
def test_expired_unaccepted_manual_request_reuses_work_and_requires_confirmation(host, edit):
    client, platform, store, job, _ = host

    async def lose_request(request):
        raise httpx.ConnectError("首次请求未到达", request=request)

    platform.on_submit = lose_request
    with client() as browser:
        stage = preview(browser, platform, job).json()
        original = confirm(browser, stage).json()
    row = store.row("SELECT * FROM deliveries")
    path = Path(row["manifest_path"])
    original_yaml = path.read_bytes()
    original_mtime = path.stat().st_mtime_ns
    assert row["sent"] and not row["rejected"] and not platform.tasks
    platform.on_submit = None
    platform.previews.clear()
    route = BASE + "/" + original["id"]
    with client() as browser:
        # 只读查不到回执时仍须保留原请求。
        assert not browser.get(route).json()["can_revise"]
        recovered = browser.post(route + "/continue", json={}).json()
        assert recovered["can_revise"] and not recovered["can_continue"]
        assert [item[0] for item in platform.trace[-3:]] == ["GET", "POST", "GET"]
        assert platform.trace[-2] == ("POST", row["request_key"], json.loads(row["request"]))
        assert not platform.tasks
        fields = browser.get(f"{SIM_BASE}/context/{job}/1", params={"revise": original["id"]}).json()["defaults"]
        assert fields == FIELDS
        assert preview(browser, platform, job, fields, revise=original['id'],
                       **second_account(platform)).json()['code'] == 'invalid_account'
        if edit:
            fields["description"] = "用户明确修改的简介"
        first = preview(browser, platform, job, fields, revise=original["id"]).json()
        updated = preview(browser, platform, job, fields, revise=original["id"]).json()
        assert first["work"]["id"] == updated["work"]["id"] == row["work_id"]
        assert len(store.rows("SELECT id FROM deliveries")) == 1 and not platform.tasks
        if not edit:
            assert path.read_bytes() == original_yaml and path.stat().st_mtime_ns == original_mtime
        accepted = confirm(browser, updated).json()
        assert confirm(browser, updated).json()["task_id"] == accepted["task_id"]
        assert confirm(browser, first).json()["task_id"] == accepted["task_id"]
    with client() as restarted:
        vol_key = job.replace("/", "|") + "|1"
        current = restarted.get(SIM_BASE, params={"keys": vol_key}).json()["items"]
        assert [item["task_id"] for item in current] == [accepted["task_id"]]
    new = store.row("SELECT * FROM deliveries WHERE task_id IS NOT NULL")
    assert new["manifest_path"] == row["manifest_path"]
    assert (new["config_version"] != row["config_version"]) == edit
    assert new["request_key"] != row["request_key"] and new["request"] != row["request"]
    assert len(platform.tasks) == 1


def test_receipt_found_after_expired_replay_keeps_original_task(host):
    client, platform, store, job, _ = host

    async def lose_request(request):
        raise httpx.ConnectError("首次请求未到达", request=request)

    platform.on_submit = lose_request
    with client() as browser:
        original = confirm(browser, preview(browser, platform, job).json()).json()
        row = store.row("SELECT * FROM deliveries")
        platform.previews.clear()
        task = str(uuid4())

        async def late_acceptance(request):
            platform.tasks[row["request_key"]] = (json.loads(row["request"]), {
                "work_id": row["work_id"], "config_version": row["config_version"],
                "status": "accepted", "task_ids": [task],
            })

        platform.on_submit = late_acceptance
        current = browser.post(BASE + "/" + original["id"] + "/continue", json={}).json()
        assert current["task_id"] == task and not current["can_revise"]
        assert [item[0] for item in platform.trace[-3:]] == ["GET", "POST", "GET"]
        assert len(store.rows("SELECT id FROM deliveries")) == 1


def test_prior_data_is_never_opened_as_current_or_rewritten(tmp_path):
    old = tmp_path / "orchestrator.sqlite3"
    with sqlite3.connect(old) as db:
        db.executescript("CREATE TABLE old_records (value); INSERT INTO old_records VALUES (123); PRAGMA user_version=5;")
    original = old.read_bytes()
    with pytest.raises(ValueError, match="拒绝覆盖"):
        Store(old)
    new = Store(tmp_path / "independent" / old.name)
    try:
        assert new.rows("SELECT * FROM deliveries") == []
    finally:
        new.close()
    assert old.read_bytes() == original


def test_manifest_directory_cannot_point_outside_output_root(tmp_path):
    root, other = tmp_path / "recordings", tmp_path / "outside"
    root.mkdir()
    other.mkdir()
    if os.name == "nt":
        subprocess.run(["pwsh", "-NoProfile", "-NonInteractive", "-CommandWithArgs",
                        "New-Item -ItemType Junction -Path $args[0] -Target $args[1] | Out-Null",
                        str(root / "投稿"), str(other)], check=True)
    else:
        (root / "投稿").symlink_to(other, target_is_directory=True)
    with pytest.raises(BridgeError, match="越界"):
        manifest_path(root, 1)


def test_preflight_rejects_frozen_neighbor_with_same_filename(host):
    client, platform, store, job, clip = host

    async def offline(request):
        raise httpx.ConnectError("模拟平台未收到请求", request=request)

    platform.on_submit = offline
    with client() as browser:
        stage = preview(browser, platform, job).json()
        record = confirm(browser, stage).json()
    neighbor = clip.parent.with_name(clip.parent.name + "-2")
    neighbor.mkdir()
    (neighbor / clip.name).write_bytes(clip.read_bytes())
    row = store.row("SELECT * FROM deliveries WHERE id=?", (record["id"],))
    snapshot = json.loads(row["frozen"])
    snapshot["clips"][0]["file"]["path"] = str(neighbor / clip.name)
    with store.transaction() as db:
        db.execute("UPDATE deliveries SET frozen=? WHERE id=?", (json.dumps(snapshot), row["id"]))
    platform.on_submit = None
    with client() as browser:
        result = browser.post(f"{BASE}/{row['id']}/continue", json={}).json()
        assert "已变化" in result["problem"]
    assert not platform.tasks and [r[0] for r in platform.trace].count("POST") == 1


def test_upload_platform_reuses_client_skips_health_and_enforces_deployment_header(monkeypatch):
    seen_paths, created = [], []
    real_init = httpx.AsyncClient.__init__

    def track_init(self, *args, **kwargs):
        real_init(self, *args, **kwargs)
        created.append(self)

    monkeypatch.setattr(httpx.AsyncClient, "__init__", track_init)
    mode = {"kind": "ok"}

    async def handle(request):
        seen_paths.append(request.url.path)
        headers = {api.DEPLOYMENT_HEADER: DEPLOYMENT}
        if mode["kind"] == "biz_error":
            return httpx.Response(422, json={"code": "invalid_metadata"}, headers=headers)
        if mode["kind"] == "missing_header":
            return httpx.Response(200, json={"items": []})
        if mode["kind"] == "wrong_header":
            return httpx.Response(200, json={"items": []}, headers={api.DEPLOYMENT_HEADER: str(uuid4())})
        return httpx.Response(200, json={"items": []}, headers=headers)

    async def run():
        core = UploadPlatform(transport=httpx.MockTransport(handle))
        try:
            assert await core.accounts(DEPLOYMENT) == []
            assert await core.bound_request(DEPLOYMENT, "/accounts?view=summary") == {"items": []}
            # 复用同一个 AsyncClient，且不夹带任何 /system/health
            assert len(created) == 1
            assert seen_paths == ["/api/v1/accounts", "/api/v1/accounts"]

            # 业务错误直接透传，不触发额外请求也不被吞掉
            mode["kind"] = "biz_error"
            with pytest.raises(BridgeError) as exc:
                await core.bound_request(DEPLOYMENT, "/submissions", body={})
            assert (exc.value.code, exc.value.status) == ("invalid_metadata", 422)
            assert seen_paths[-1] == "/api/v1/submissions" and len(seen_paths) == 3

            # B 站受绑请求缺少或错配部署响应头均判部署切换
            for bad in ("missing_header", "wrong_header"):
                mode["kind"] = bad
                with pytest.raises(BridgeError) as exc:
                    await core.accounts(DEPLOYMENT)
                assert exc.value.code == "binding"
        finally:
            await core.aclose()
        assert created[0].is_closed

    asyncio.run(run())


def test_manual_preview_sets_assets_verified_and_confirm_uses_preview_id(host):
    client, platform, _, job, clip = host
    with client() as browser:
        stage = preview(browser, platform, job).raise_for_status().json()
        previews = [item for item in platform.trace if item[0] == "PREVIEW"]
        assert len(previews) == 1
        preview_body = previews[0][2]
        assert preview_body["assets_verified"] is True
        manifest = yaml.safe_load(Path(preview_body["manifest_path"]).read_bytes())
        assert "assets_verified" not in manifest
        accepted = confirm(browser, stage).raise_for_status().json()
        assert accepted["task_id"]
        posts = [item for item in platform.trace if item[0] == "POST"]
        assert len(posts) == 1 and "preview_id" in posts[0][2]
        assert "assets_verified" not in posts[0][2]
        assert Path(preview_body["asset_root"]) == clip.parent


def test_upload_platform_http_timeouts_align_with_20261223_contract(monkeypatch):
    seen_timeouts = []

    async def handle(request):
        seen_timeouts.append((request.method, request.url.path, request.extensions.get("timeout")))
        headers = {api.DEPLOYMENT_HEADER: DEPLOYMENT}
        if request.url.path.endswith("/submissions"):
            return httpx.Response(201, json={"status": "accepted"}, headers=headers)
        return httpx.Response(200, json={"items": []}, headers=headers)

    async def run():
        core = UploadPlatform(transport=httpx.MockTransport(handle))
        try:
            await core.bound_request(DEPLOYMENT, "/accounts?view=summary")
            await core.bound_request(DEPLOYMENT, "/submissions", body={"k": 1})
            await core.bound_request(DEPLOYMENT, "/submissions", body={"k": 2}, baidu=True)
        finally:
            await core.aclose()

    asyncio.run(run())
    assert len(seen_timeouts) == 3
    general_to = seen_timeouts[0][2]
    bili_submit_to = seen_timeouts[1][2]
    baidu_submit_to = seen_timeouts[2][2]
    assert general_to["connect"] == 5 and general_to["read"] == 15
    assert bili_submit_to["connect"] == 5 and bili_submit_to["read"] == 60
    assert baidu_submit_to["connect"] == 5 and baidu_submit_to["read"] == 60
