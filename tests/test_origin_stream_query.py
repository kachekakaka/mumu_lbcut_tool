"""共享查房、代次隔离与纯游客拉流缓存。全部使用内存传输，绝不借用网页登录凭据。"""
import asyncio
from dataclasses import replace
import json
import logging
import subprocess
import sys
import time
from unittest.mock import AsyncMock

import httpx
import pytest

from console_helpers import observe_room
from test_room_resolver import ttwids, api, room_payload, resolver_with
from test_session_deliveries import room
from test_baidu_deliveries import case
from test_origin_stream_delivery import setup_case, configure, origin
from src.mvp.room_resolver import RoomStatus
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


@pytest.mark.asyncio
async def test_redirect_cookie_isolation(monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    calls = []

    async def handle(self, req):
        calls.append(req.url.host)
        assert "cookie" not in req.headers
        if req.url.host == "cdn.invalid":
            return httpx.Response(302, headers={"location": "https://other.invalid/child?token=private",
                                                "set-cookie": "fake=leak"})
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))

    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", handle)
    http = MediaHTTP()
    try:
        for name in ("a.flv", "b.m3u8", "part.ts"):
            assert (await http.get("https://cdn.invalid/" + name, 512))[1] == b"ok"
    finally:
        await http.close()
    assert calls == ["cdn.invalid", "other.invalid"] * 3
    assert all(s not in caplog.text for s in ("private", "fake=leak"))


@pytest.mark.asyncio
async def test_one_cache_refresh_late_observations_and_change_room(case):
    c = case
    setup_case(c)
    store, now = c.store, time.time()

    def with_candidate(name, number="1200"):
        return replace(room(number=number), stream_candidates=[dict(tier=2, url="https://cdn.invalid/" + name)])

    late = store.begin_observation(c.target, now - 1)
    assert observe_room(store, c.target, with_candidate("current"), now)
    assert not store.apply_observation(late, with_candidate("stale"))
    session = origin(c)
    cache = store.origin_cache
    assert cache.get(session)[1][0]["url"].endswith("/current")
    for _ in range(3):
        cache.request(c.target)
    assert cache.take_requests() == {c.target} and not cache.take_requests()

    assert observe_room(store, c.target, with_candidate("new", "1201"), now + 1)
    assert not await c.manager.candidates(session)
    assert cache.get(session) == (0, ())
    c.key = c.target, "room:1201"
    session = origin(c)
    assert cache.get(session)[1][0]["url"].endswith("/new")
    before = store.begin_observation(c.target, now + 2)
    configure(c, False, now=now + 3)
    assert not store.apply_observation(before, with_candidate("stale", "1201"))
    assert cache.get(session) == (0, ())


@pytest.mark.asyncio
async def test_pure_guest_candidates_and_expired_cache_refresh(case, monkeypatch):
    c = case
    setup_case(c)
    stamp = time.time()
    monkeypatch.setattr("src.origin_stream.manager.time.time", lambda: stamp)
    guest = dict(tier=1, protocol="flv", url="https://cdn.invalid/low")
    assert observe_room(c.store, c.target, replace(room(), stream_candidates=[guest]), stamp)
    session = origin(c)
    assert await c.manager.candidates(session) == [guest]
    stamp += 70
    monkeypatch.setattr(asyncio, "sleep", AsyncMock())
    assert not await c.manager.candidates(session)
    assert c.store.origin_cache.take_requests() == {c.target}
