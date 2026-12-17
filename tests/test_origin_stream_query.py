"""共享查房、代次隔离和专用凭据借用。全部使用合成账号、内存传输。"""
import asyncio
from dataclasses import replace
import json
import logging
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest

from console_helpers import observe_room
from test_room_resolver import ttwids, api, room_payload, resolver_with
from test_session_deliveries import room
from test_baidu_deliveries import case
from test_origin_stream_delivery import setup_case, configure, origin
from src.companion.account_gate import AccountGate
from src.companion.credentials import CredentialStore
from src.companion.protocol import HttpResponse
from src.mvp.room_resolver import ROOM_ENTER_URL, RoomStatus
from src.origin_stream.recorder import MediaHTTP


def test_real_child_drops_whole_oversized_url_and_reads_next_request():
    child = """
from src.orchestrator.room_query_process import RoomResolver, ResolvedRoom, RoomStatus, child_main
def resolve(self, rid):
    row = dict(tier=3, protocol="flv", url="https://cdn.invalid/" + ("签"*30000 if rid=="1" else "ok"))
    return ResolvedRoom(rid, RoomStatus.LIVE, "1200", anchor_uid="9001", stream_candidates=[row])
RoomResolver.resolve = resolve
child_main()
"""
    reply = subprocess.run([sys.executable, "-B", "-X", "utf8", "-c", child],
                           input=b'{"raw":"1"}\n{"raw":"2"}\n', capture_output=True, check=True, timeout=30)
    lines = reply.stdout.splitlines(keepends=True)
    assert len(lines) == 2 and all(len(line) <= 49152 and line.endswith(b"\n") for line in lines)
    first, second = [json.loads(line)["room"] for line in lines]
    assert first["status"] == "live" and first["stream_candidates"] == []
    assert second["stream_candidates"][0]["url"] == "https://cdn.invalid/ok"


def test_room_keeps_live_on_malformed_stream(ttwids, caplog):
    payload = room_payload(2)
    payload["data"]["data"][0]["stream_url"] = {"flv_pull_url": ["https://cdn.invalid/key"]}
    response = resolver_with(api(payload)).resolve("123456")
    assert response.status == RoomStatus.LIVE and not response.stream_candidates
    assert "cdn.invalid" not in caplog.text


def saved(tmp_path):
    store = CredentialStore(tmp_path)
    store.save_verified(mode="inline", cookie="sessionid=synthetic_secret", source_path=None,
                        account=SimpleNamespace(collector_uid="7721", sec_user_id="sec", nickname="号"))
    return store


@pytest.mark.parametrize("broken", ["[", "mode: inline\nstate: valid\ncookie: []", "mode: external_yaml\nstate: valid\nsource_path: missing.yaml",
                                    "mode: external_yaml\nstate: valid\nsource_path: []"])
def test_readonly_bad_credential(tmp_path, broken, monkeypatch):
    store = saved(tmp_path)
    monkeypatch.setattr(store, "mark_invalid", lambda *a, **kw: pytest.fail("不得写回"))
    store.path.write_text(broken, encoding="utf8")
    before = store.version, store.path.stat().st_mtime_ns, store.path.read_bytes()
    assert store.peek_active_readonly() is None
    assert (store.version, store.path.stat().st_mtime_ns, store.path.read_bytes()) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("code", [401, 403, 429, 200, 302])
async def test_borrow_only_fixed_host_and_shared_cooldown(tmp_path, code, caplog):
    caplog.set_level(logging.DEBUG)
    store = saved(tmp_path)
    before = store.path.read_bytes()
    gate = AccountGate(store, min_interval_provider=lambda: 0)
    calls = []
    async def send(request, *, timeout):
        calls.append(request)
        return HttpResponse(code, {"Retry-After":"45"}, b"live")
    gate.transport.stream_enter = send
    async with gate._lock:
        assert await gate.http_get_stream_enter("1234", budget=.05) is None
    assert not calls
    result = await gate.http_get_stream_enter("1234")
    assert result == (b"live" if code == 200 else None)
    assert len(calls) == 1 and calls[0].url.partition("?")[0] == ROOM_ENTER_URL
    assert "synthetic_secret" in httpx.Headers(calls[0].headers)["cookie"]
    assert gate.is_rate_limited == (code == 429)
    if code == 429:
        assert 40 < gate.cooldown_remaining() <= 45
        assert await gate.http_get_stream_enter("1234") is None and len(calls) == 1
    assert gate.credential_ready.is_set() and not gate.is_credential_invalid and store.path.read_bytes() == before
    assert "synthetic_secret" not in caplog.text and "a_bogus" not in caplog.text


@pytest.mark.asyncio
async def test_late_login_version_and_interval(tmp_path):
    store = saved(tmp_path)
    gate = AccountGate(store, min_interval_provider=lambda: 10)
    async def rotate(request, *, timeout):
        store.save_verified(mode="inline", cookie="sessionid=new_version", source_path=None,
                            account=SimpleNamespace(collector_uid="7721", sec_user_id="sec", nickname="号"))
        return HttpResponse(200, {}, b"late")
    gate.transport.stream_enter = rotate
    assert await gate.http_get_stream_enter("1234") is None
    gate.transport.stream_enter = AsyncMock()
    assert await gate.http_get_stream_enter("1234", budget=.1) is None
    gate.transport.stream_enter.assert_not_awaited()


@pytest.mark.asyncio
async def test_redirect_cookie_isolation(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    gate = AccountGate(saved(tmp_path))
    calls = []
    async def handle(self, req):
        calls.append(req.url.host)
        if req.url.host == "live.douyin.com":
            assert "synthetic_secret" in req.headers["cookie"]
            return httpx.Response(302, headers={"location": "https://cdn.invalid/wrong"})
        assert "cookie" not in req.headers
        if req.url.host == "cdn.invalid":
            return httpx.Response(302, headers={"location":"https://other.invalid/child?token=private",
                                                "set-cookie":"fake=leak"})
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    assert await gate.http_get_stream_enter("1234") is None
    assert calls == ["live.douyin.com"]
    http = MediaHTTP()
    try:
        for name in ("a.flv", "b.m3u8", "part.ts"):
            assert (await http.get("https://cdn.invalid/" + name, 512))[1] == b"ok"
    finally:
        await http.close()
    assert calls[1:] == ["cdn.invalid", "other.invalid"] * 3
    assert all(s not in caplog.text for s in ("synthetic_secret", "a_bogus", "private", "fake=leak"))


@pytest.mark.asyncio
async def test_one_cache_refresh_late_observations_and_change_room(case):
    c = case
    setup_case(c)
    store, now = c.store, time.time()
    def with_candidate(name, number="1200"):
        return replace(room(number=number), stream_candidates=[dict(tier=2, url="https://cdn.invalid/" + name)])
    late = store.begin_observation(c.target, now-1)
    assert observe_room(store, c.target, with_candidate("current"), now)
    assert not store.apply_observation(late, with_candidate("stale"))
    session = origin(c)
    cache = store.origin_cache
    assert cache.get(session)[1][0]["url"].endswith("/current")
    for _ in range(3):
        cache.request(c.target)
    assert cache.take_requests() == {c.target} and not cache.take_requests()
    gate = c.manager.gate = SimpleNamespace()
    async def changed(rid):
        assert observe_room(store, c.target, with_candidate("new", "1201"), now+1)
        return b'{"status_code":0}'
    gate.http_get_stream_enter = changed
    assert not await c.manager.candidates(session, True)
    assert cache.get(session) == (0, ())
    c.key = c.target, "room:1201"
    session = origin(c)
    assert cache.get(session)[1][0]["url"].endswith("/new")
    before = store.begin_observation(c.target, now+2)
    configure(c, False, now=now+3)
    assert not store.apply_observation(before, with_candidate("stale", "1201"))
    assert cache.get(session) == (0, ())


@pytest.mark.asyncio
async def test_borrow_when_upper_tier_missing_and_expired_guest(case, monkeypatch):
    c = case
    setup_case(c)
    query = AsyncMock(return_value=json.dumps({"status_code":0, "data":{"data":[dict(
        status=2,id_str="1200",owner=dict(id_str="9001"),
        stream_url={"flv_pull_url":{"HD1":"https://cdn.invalid/hd"}})]}}).encode())
    c.manager.gate = SimpleNamespace(http_get_stream_enter=query)
    stamp = time.time()
    monkeypatch.setattr("src.origin_stream.manager.time.time", lambda: stamp)
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=[dict(tier=2,url="https://cdn.invalid/low")]), stamp)
    session = origin(c)
    choices = await c.manager.candidates(session, True)
    assert [c["tier"] for c in choices] == [3,2]
    query.assert_awaited_once()
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=choices), stamp+1)
    assert len(await c.manager.candidates(session, True)) == 2
    query.assert_awaited_once()
    stamp += 70
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    assert not await c.manager.candidates(session, True)
    assert c.store.origin_cache.take_requests() == {c.target}
    query.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_gate_keeps_guest_candidate(case):
    c = case
    setup_case(c)
    guest = dict(tier=1, protocol="flv", url="https://cdn.invalid/low")
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=[guest]), time.time())
    assert c.manager.gate is None
    assert list(await c.manager.candidates(origin(c), True)) == [guest]
