"""以真实管理循环拉取内存 FLV，验证断线重试、代次屏障与自动交付。"""
import asyncio
from dataclasses import replace
from pathlib import Path
import sys
import time

import httpx
import pytest

from console_helpers import observe_room
from test_baidu_deliveries import case, advance
from test_session_deliveries import room
from test_origin_stream_delivery import setup_case, end, origin, media
from src.origin_stream.manager import OriginStreamManager
from src.origin_stream import ledger
from src.origin_stream.finalization import Finalization
from src.origin_stream.recorder import Recorder, MediaHTTP


@pytest.mark.asyncio
async def test_four_writers_then_queue_and_promote(case):
    c = case
    c.store.recording_root = c.root
    for i in range(5):
        rid = f"live-{i}"
        target = c.store.add_target(rid, auto_record=True)
        with c.store.transaction() as db:
            db.execute("UPDATE targets SET simulator_enabled=0 WHERE id=?", (target,))
        ledger.configure(c.store, target, enabled=True, min_tier=3, max_tier=3)
        observe_room(c.store, target, replace(room(number=str(1200+i)), web_rid=rid, anchor_uid=str(9001+i)), time.time())
    class Hold:
        def __init__(self, *args, **kwargs):
            pass
        async def run(self):
            await asyncio.Future()
    manager = OriginStreamManager(c.runtime, recorder=Hold)
    manager.finalization = Finalization(c.store)
    try:
        await manager.sync()
        queued, = c.store.rows("SELECT target_id,writer_epoch FROM origin_stream_sessions WHERE state='queued'")
        assert len(manager.writers) == 4 and queued["writer_epoch"] is None
        first = next(iter(manager.writers))
        ledger.configure(c.store, first[0], enabled=False, min_tier=3, max_tier=3)
        await manager.sync()
        await asyncio.gather(manager.writers[first][1], return_exceptions=True)
        await manager.sync()
        assert len(manager.writers) == 4 and first not in manager.writers
        assert any(key[0] == queued["target_id"] for key in manager.writers)
    finally:
        manager.closing = True
        for _, task in manager.writers.values():
            task.cancel()
        await asyncio.gather(*(t for _, t in manager.writers.values()), return_exceptions=True)


@pytest.mark.asyncio
async def test_managed_reconnect_publish_and_dispatch(case, media, monkeypatch):
    c = case
    setup_case(c)
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(c.root))
    candidate = dict(protocol="flv", tier=3, resolution="160x96", url="https://cdn.invalid/stream?token=private")
    observed = replace(room(), stream_candidates=[candidate])
    assert observe_room(c.store, c.target, observed, time.time())
    block = (media / "base.flv").read_bytes()
    recorded = asyncio.Event()
    clock = [0]
    delays = []
    async def retry(seconds):
        if origin(c)["actual_tier"] is not None:
            recorded.set()
            await asyncio.Future()
        delays.append(seconds)
        clock[0] += seconds
        assert observe_room(c.store, c.target, observed, time.time())
    async def response(request):
        assert "Cookie" not in request.headers
        if len(delays) < 8:
            return httpx.Response(503)
        return httpx.Response(200, stream=httpx.ByteStream(block))
    def build(*args, **kwargs):
        http = MediaHTTP()
        http.transport = httpx.MockTransport(response)
        return Recorder(*args, **kwargs, http=http, sleep=retry, clock=lambda: clock[0])
    manager = OriginStreamManager(c.runtime, recorder=build)
    task = asyncio.create_task(manager.run(c.stop))
    try:
        await asyncio.wait_for(recorded.wait(), 30)
        assert delays == [3, 6, 12, 24, 30, 60, 60, 60]
        assert origin(c)["estimated_gap_sec"] == sum(delays)
        assert origin(c)["reconnect_count"] >= 8
        end(c, time.time()+15)
        async with asyncio.timeout(90):
            while origin(c)["state"] != "finished":
                await asyncio.sleep(.1)
        row = c.store.row("SELECT * FROM origin_stream_volumes")
        assert row["state"] == "published" and row["sources_cleaned"]
        assert Path(row["file_path"]).is_file() and "av" not in sys.modules
        assert origin(c)["writer_epoch"] is None
        assert not c.store.row("SELECT 1 FROM jobs")
        assert "cdn.invalid" not in "".join(c.store.db.iterdump())
        c.now = c.row()["due"]+1
        await advance(c, "prepared")
        await advance(c, "tracking")
        c.now += 30
        await advance(c, "succeeded")
    finally:
        c.stop.set()
        await asyncio.wait_for(task, 20)
