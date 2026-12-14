"""阶段二：场次伴随采集、协议解析、单账号限流、凭据核验与本机接口端到端集成测试。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import gzip
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
import uuid

from fastapi.testclient import TestClient
import pytest
import yaml

from console_helpers import TestRuntime, observe_room
from src.companion.account_gate import AccountGate, GateError
from src.companion.archive_writer import (
    AUDIENCE34_HISTORY_FILE,
    AUDIENCE34_LATEST_FILE,
    COMPANION_SUBDIR,
    MESSAGES_FILE,
    META_FILE,
    THOUSAND_HISTORY_FILE,
    THOUSAND_LATEST_FILE,
)
from src.companion.config import CompanionConfig, save_companion_config
from src.companion.credentials import CredentialStore
from src.companion.manager import CompanionManager
from src.companion.parser import parse_audience34_rank, parse_thousand_rank, rank_entries_changed
from src.companion.protocol import (
    HttpResponse,
    PreparedRequest,
    load_webcast_proto,
    websocket_signature,
)
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import recording_archive as archive
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store
from test_session_deliveries import STARTED, add_job, capture, finish_clip, finish_worker, room, start_clip

LOCAL_HEADERS = {
    "Host": "127.0.0.1:8000",
    "Origin": "http://127.0.0.1:8000",
    "Sec-Fetch-Site": "same-origin",
}


@pytest.mark.parametrize("value,hidden,raw", [
    (1, False, 1), (2, True, 2), (True, True, None), (False, False, None),
    (None, False, None), (3, False, 3), ("2", False, None), (2.0, False, None),
])
def test_rank_mystery_enum_and_explicit_privacy(value, hidden, raw):
    user = {"mystery_man": value, "id_str": " 111111 ", "sec_uid": "0", "webcast_uid": "-1"}
    rows = [{"user": user}, {"user": user, "is_hidden": True}, {"user": dict(user, is_anonymous=True)}]
    body = json.dumps({"status_code": 0, "data": {"ranks": rows}}).encode()
    entries = parse_audience34_rank(body, observed_at=1).entries
    assert [e["hidden"] for e in entries] == [hidden, True, True]
    assert all(e["mystery_man"] == raw for e in entries)
    assert all(e[field] is None for e in entries for field in ("uid", "sec_uid", "webcast_uid"))
    assert rank_entries_changed(entries, [dict(entries[0], mystery_man=4), *entries[1:]])


def test_thousand_ignores_placeholder_accounts():
    seats = [{"user_info": {"user_id": "0", "sec_id": "111111", "webcast_uid": " w1 "}}]
    body = json.dumps({"status_code": 0, "data": {"stalls": [{"seats": seats}]}}).encode()
    entry, = parse_thousand_rank(body, observed_at=1).entries
    assert (entry["uid"], entry["sec_uid"], entry["webcast_uid"]) == (None, None, "w1")


def _make_user(proto, uid: int, sec_uid: str, nickname: str):
    u = proto.User()
    u.id = str(uid)
    u.sec_uid = sec_uid
    u.nickname = nickname
    return u


def _build_all_message_types_frame(room_id: int) -> bytes:
    """用真实 webcast.pb 描述符构造包含 7 类目标消息与 1 条点赞消息的 gzip PushFrame。"""
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.need_ack = True
    resp.internal_ext = "ext-ack-1"
    resp.cursor = "cur-2"

    def add_msg(method: str, msg_id: int, obj) -> None:
        m = resp.messages.add()
        m.method = method
        m.msg_id = msg_id
        m.payload = obj.SerializeToString()

    # 1. 文字聊天
    chat = proto.ChatMessage()
    chat.common.room_id = room_id
    chat.common.create_time = 1763640540123
    chat.user.CopyFrom(_make_user(proto, 1001, "MS4wLjAB_u1", "观众甲"))
    chat.content = "主播好！"
    add_msg("WebcastChatMessage", 11, chat)

    # 2. 表情聊天
    emoji = proto.EmojiChatMessage()
    emoji.common.room_id = room_id
    emoji.common.create_time = 1763640541000
    emoji.user.CopyFrom(_make_user(proto, 1002, "MS4wLjAB_u2", "观众乙"))
    emoji.default_content = "[比心]"
    emoji.emoji_id = 777
    add_msg("WebcastEmojiChatMessage", 12, emoji)

    # 3a. 标准礼物连击中间帧（repeat_end=0）
    gift1 = proto.GiftMessage()
    gift1.common.room_id = room_id
    gift1.common.create_time = 1763640542
    gift1.user.CopyFrom(_make_user(proto, 1003, "MS4wLjAB_u3", "大哥"))
    gift1.to_user.CopyFrom(_make_user(proto, 9001, "MS4wLjAB_anchor", "测试主播"))
    gift1.gift_id = 500
    gift1.group_id = 8888
    gift1.group_count = 1
    gift1.repeat_count = 2
    gift1.combo_count = 2
    gift1.total_count = 2
    gift1.repeat_end = 0
    gift1.gift.name = "火箭"
    gift1.gift.diamond_count = 1000
    add_msg("WebcastGiftMessage", 13, gift1)

    # 3b. 标准礼物连击结束帧（repeat_end=1）
    gift2 = proto.GiftMessage()
    gift2.CopyFrom(gift1)
    gift2.repeat_count = 5
    gift2.combo_count = 5
    gift2.total_count = 5
    gift2.repeat_end = 1
    add_msg("WebcastGiftMessage", 14, gift2)

    # 4. 轻量礼物
    lg = proto.LightGiftMessage()
    lg.common.room_id = room_id
    lg.common.create_time = 1763640543000
    lg.group_count = 1
    lg.repeat_count = 3
    lg.combo_count = 3
    lg.to_user_id = 9001
    lg.gift_info.gift_id = 501
    lg.gift_struct.name = "小心心"
    lg.gift_struct.diamond_count = 1
    add_msg("WebcastLightGiftMessage", 15, lg)

    # 5. 进场通知
    mem = proto.MemberMessage()
    mem.common.room_id = room_id
    mem.common.create_time = 1763640544000
    mem.user.CopyFrom(_make_user(proto, 1004, "MS4wLjAB_u4", "新访客"))
    mem.action = "1"
    mem.member_count = "55"
    add_msg("WebcastMemberMessage", 16, mem)

    # 6. 社交互动（关注）
    soc = proto.SocialMessage()
    soc.common.room_id = room_id
    soc.common.create_time = 1763640545000
    soc.user.CopyFrom(_make_user(proto, 1005, "MS4wLjAB_u5", "关注者"))
    soc.action = 1
    add_msg("WebcastSocialMessage", 17, soc)

    # 7. 粉丝团通知
    fc = proto.FansclubMessage()
    fc.common.room_id = room_id
    fc.common.create_time = 1763640546000
    fc.user.CopyFrom(_make_user(proto, 1006, "MS4wLjAB_u6", "粉丝"))
    fc.action = 2
    fc.content = "加入粉丝团"
    add_msg("WebcastFansclubMessage", 18, fc)

    # 8. 点赞通知（必须过滤丢弃）
    like = proto.LikeMessage()
    like.common.room_id = room_id
    like.common.create_time = 1763640547000
    like.user.CopyFrom(_make_user(proto, 1007, "MS4wLjAB_u7", "点赞人"))
    like.count = 99
    add_msg("WebcastLikeMessage", 19, like)

    frame = proto.PushFrame()
    frame.logId = 42
    frame.payloadType = "msg"
    frame.payload = gzip.compress(resp.SerializeToString())
    return frame.SerializeToString()


def _build_im_fetch_body(room_id: int) -> bytes:
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.cursor = "init-cursor-1"
    resp.internal_ext = "init-ext-1"
    chat = proto.ChatMessage()
    chat.common.room_id = room_id
    chat.common.create_time = 1763640539000
    chat.user.CopyFrom(_make_user(proto, 1000, "MS4wLjAB_init", "初始观众"))
    chat.content = "首条历史聊天"
    m = resp.messages.add()
    m.method = "WebcastChatMessage"
    m.msg_id = 10
    m.payload = chat.SerializeToString()
    return gzip.compress(resp.SerializeToString())


def _thousand_json(score: str = "1200", avatar_sig: str = "sig-a") -> bytes:
    return json.dumps(
        {
            "status_code": 0,
            "data": {
                "stalls": [
                    {
                        "online": True,
                        "seats": [
                            {
                                "rank": 1,
                                "score": score,
                                "user_info": {
                                    "user_id": "2001",
                                    "sec_id": "MS4wLjAB_r1",
                                    "nick_name": "榜一大哥",
                                    "Avatar": {"url_list": [f"https://cdn.example/a.jpg?sig={avatar_sig}"]},
                                },
                            }
                        ],
                    },
                    {
                        "online": False,
                        "seats": [
                            {
                                "rank": 2,
                                "score": "1000",
                                "user_info": {
                                    "user_id": "2002",
                                    "sec_id": "MS4wLjAB_r2",
                                    "nick_name": "离线大哥",
                                },
                            }
                        ],
                    },
                ]
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")


def _audience34_json(score: str = "800", avatar_sig: str = "sig-x") -> bytes:
    return json.dumps(
        {
            "status_code": 0,
            "data": {
                "total": 20,
                "has_more": False,
                "ranks": [
                    {
                        "rank": 1,
                        "score": score,
                        "user": {
                            "id_str": "3001",
                            "sec_uid": "MS4wLjAB_a1",
                            "nickname": "34榜一",
                            "avatar_thumb": {"url_list": [f"https://cdn.example/b.jpg?sig={avatar_sig}"]},
                        },
                    }
                ],
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")


def _me_ok_json(uid: str = "777001", nickname: str = "采集号") -> bytes:
    return json.dumps(
        {"status_code": 0, "data": {"id_str": uid, "sec_uid": "MS4wLjAB_collector", "nickname": nickname}},
        ensure_ascii=False,
    ).encode("utf-8")


class FakeWebSocket:
    def __init__(self, frames: list[bytes], *, hold_open: bool = True):
        self._frames = list(frames)
        self._hold_open = hold_open
        self.sent: list[bytes] = []
        self._closed = asyncio.Event()

    async def recv(self) -> bytes:
        if self._frames:
            return self._frames.pop(0)
        if self._hold_open:
            await self._closed.wait()
        raise ConnectionResetError("ws closed")

    async def send(self, data: bytes) -> None:
        self.sent.append(data)


class SyntheticTransport:
    """最外层网络传输注入 Seam，其余协议/解析/落盘/事务全部跑真实生产代码。"""

    def __init__(self):
        self.http_calls: list[PreparedRequest] = []
        self.ws_calls: list[PreparedRequest] = []
        self.http_handler = None
        self.ws_frames: list[bytes] = []
        self.ws_hold_open: bool = True
        self.sockets: list[FakeWebSocket] = []

    async def http_get(self, request: PreparedRequest, *, timeout: float = 10.0) -> HttpResponse:
        self.http_calls.append(request)
        if self.http_handler is not None:
            return await self.http_handler(request)
        raise AssertionError(f"未配置 HTTP 模拟处理器：{request.url}")

    @asynccontextmanager
    async def ws_connect(self, request: PreparedRequest, *, timeout: float = 15.0):
        self.ws_calls.append(request)
        ws = FakeWebSocket(self.ws_frames, hold_open=self.ws_hold_open)
        self.sockets.append(ws)
        try:
            yield ws
        finally:
            ws._closed.set()


def _capture_env(tmp_path):
    store = Store(tmp_path / "orchestrator.sqlite3")
    target = store.add_target("live-a")
    with store.transaction() as db:
        db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (target, STARTED))
    observe_room(store, target, room(), STARTED)
    tx = SyntheticTransport()
    tx.ws_frames = [_build_all_message_types_frame(1200)]
    async def handler(req):
        if "/im/fetch/" in req.url:
            return HttpResponse(200, {}, _build_im_fetch_body(1200))
        return HttpResponse(200, {}, _thousand_json() if "paygrade" in req.url else _audience34_json())
    tx.http_handler = handler
    runtime = SimpleNamespace(store=store, config=ServerConfig(data_dir=tmp_path, output_dir=tmp_path/"录像"))
    manager = CompanionManager(runtime, transport=tx, sign_ws=lambda *_: "test")
    manager.gate.min_interval_provider = lambda: 0
    _set_account(manager, "777001")
    return manager, target, tx


def _set_account(manager, uid):
    manager.credentials.save_verified(mode="inline", cookie="sessionid=test_"+uid, source_path=None,
        account=SimpleNamespace(collector_uid=uid, nickname="测试", sec_user_id=None))
    manager.notify_credential_updated()


async def _until(predicate, timeout=3):
    async with asyncio.timeout(timeout):
        while not predicate():
            await asyncio.sleep(.01)


@pytest.mark.parametrize("new_key", [False, True])
def test_resume_cancels_only_old_final_rank_and_reuses_writer(tmp_path, new_key):
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        try:
            await mgr.sync_once()
            old = next(iter(mgr._runners.values()))
            await _until(lambda: tx.sockets and tx.sockets[0].sent and old.writer.audience34_changes)
            slow, cancelled = asyncio.Event(), asyncio.Event()
            original = tx.http_handler
            async def hold(req):
                if "ranklist" in req.url and not slow.is_set():
                    slow.set()
                    try:
                        await asyncio.sleep(30)
                    finally:
                        cancelled.set()
                return await original(req)
            tx.http_handler = hold
            for t in (20, 35):
                observe_room(mgr.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED+t)
            await mgr.sync_once()
            await asyncio.wait_for(slow.wait(), 2)
            observe_room(mgr.store, target, room(), STARTED+36)
            if new_key:
                with mgr.store.transaction() as db:
                    db.execute("UPDATE targets SET session_key='room:1200:extra'")
                _set_account(mgr, "777002")
            await mgr.sync_once()
            await _until(lambda: len(tx.sockets) == 2 and tx.sockets[1].sent)
            assert cancelled.is_set()
            runner = next(x for x in mgr._runners.values() if x is not old)
            assert runner.writer is old.writer
            await _until(lambda: runner.writer.message_count == 18)
            await mgr.sync_once()
            assert runner in mgr._runners.values()
            for t in (40, 55):
                observe_room(mgr.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED+t)
            await mgr.sync_once()
            await asyncio.wait_for(runner.task, 3)
            meta = json.loads((runner.writer.directory / META_FILE).read_text("utf8"))
            assert meta["state"] == "finished" and meta["message_count"] == 18
            assert meta["thousand_changes"] == 1 and meta["gaps"]
        finally:
            await mgr.shutdown()
            mgr.store.close()
    asyncio.run(run())


@pytest.mark.parametrize("new_key", [False, True])
def test_handoff_respects_cooldown_and_leaves_other_room_queued(tmp_path, new_key):
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        now, calls = [0.0], []
        paused, release = asyncio.Event(), asyncio.Event()
        original = tx.http_handler

        async def wait(seconds):
            paused.set()
            await release.wait()
            now[0] += seconds

        async def handle(req):
            if req.url.endswith("/limit"):
                return HttpResponse(429, {"Retry-After": "12"}, b"")
            if req.url.endswith("/other"):
                calls.append(("other", now[0]))
                return HttpResponse(200, {}, b"{}")
            if "/im/fetch/" in req.url:
                calls.append(("resume", now[0]))
                expected = "777002" if new_key else "777001"
                assert expected in req.headers["Cookie"]
            return await original(req)

        try:
            mgr.gate.monotonic = lambda: now[0]
            mgr.gate._sleep = wait
            await mgr.sync_once()
            old = next(iter(mgr._runners.values()))
            await _until(lambda: tx.sockets and tx.sockets[0].sent and old.writer.audience34_changes
                         and old.writer.thousand_changes)
            tx.http_handler = handle
            with pytest.raises(GateError, match="限流"):
                await mgr.gate.http_get(PreparedRequest("https://fixture.invalid/limit", {}))
            mgr.gate.min_interval_provider = lambda: 1.5
            for t in (20, 35):
                observe_room(mgr.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED+t)
            await mgr.sync_once()
            await asyncio.wait_for(paused.wait(), 3)
            if new_key:
                _set_account(mgr, "777002")
                with mgr.store.transaction() as db:
                    db.execute("UPDATE targets SET session_key='room:1200:extra'")
            observe_room(mgr.store, target, room(), STARTED+36)
            other = asyncio.create_task(mgr.gate.http_get(PreparedRequest("https://fixture.invalid/other", {})))
            await asyncio.sleep(0)
            await mgr.sync_once()
            assert not calls
            release.set()
            assert (await asyncio.wait_for(other, 3)).status == 200
            await _until(lambda: len(tx.sockets) == 2 and tx.sockets[1].sent)
            assert calls == [("other", 12.0), ("resume", 13.5)]
            assert old.writer.message_count == 18
        finally:
            release.set()
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


@pytest.mark.parametrize("status", [200, 401, 403])
def test_late_and_queued_requests_never_affect_new_credential(tmp_path, status):
    async def run():
        mgr, _, tx = _capture_env(tmp_path)
        gate = mgr.gate
        start, release = asyncio.Event(), asyncio.Event()
        async def wait(req):
            start.set()
            await release.wait()
            return HttpResponse(status, {}, b"{}")
        tx.http_handler = wait
        version = gate.credential_version
        req = PreparedRequest("https://example.test", {})
        tasks = [asyncio.create_task(gate.http_get(req, version=version)) for _ in range(2)]
        await start.wait()
        _set_account(mgr, "777002")
        release.set()
        for exc in await asyncio.gather(*tasks, return_exceptions=True):
            assert isinstance(exc, GateError) and exc.code == "credential_changed"
        assert not gate.is_credential_invalid and len(tx.http_calls) == 1
        assert mgr.credentials.public_status()["collector_uid"] == "777002"
        mgr.store.close()
    asyncio.run(run())


@pytest.mark.parametrize("action", ["replace", "clear", "handoff"])
def test_rank_commit_discards_result_after_save_started(tmp_path, monkeypatch, action):
    import threading
    from src.companion import archive_writer
    from src.companion.manager import _SessionRunner
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        ready, release = threading.Event(), threading.Event()
        orig = archive_writer._atomic_write_json
        def pause(*args, **kwargs):
            ready.set()
            release.wait(5)
            return orig(*args, **kwargs)
        runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        monkeypatch.setattr(archive_writer, "_atomic_write_json", pause)
        task = asyncio.create_task(runner._fetch_rank_once("thousand", capture_phase="live", timeout=2))
        try:
            await _until(ready.is_set)
            if action == "replace":
                _set_account(mgr, "777002")
            elif action == "clear":
                mgr.credentials.clear()
                mgr.notify_credential_updated()
            else:
                new = _SessionRunner(mgr, runner.spec, writer=runner.writer)
                new.writer.append_messages([dict(event_type="chat", received_at=STARTED+i) for i in range(7)])
            release.set()
            assert not await task
            assert not list(runner.writer.directory.glob("rank*"))
            assert runner.writer.thousand_changes == 0
            if action == "handoff":
                new.state = "collecting"
                await asyncio.to_thread(new._persist_summary)
                meta = json.loads((new.writer.directory/META_FILE).read_text("utf8"))
                assert meta["message_count"] == 7 and meta["ended_at"] is None
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            mgr.store.close()
    asyncio.run(run())


def test_summary_retries_single_db_failure_and_coalesces_changes(tmp_path, monkeypatch):
    from src.companion.manager import _SessionRunner, SUMMARY_INTERVAL_SEC
    from contextlib import contextmanager
    assert SUMMARY_INTERVAL_SEC == 15
    async def run():
        mgr, _, _ = _capture_env(tmp_path)
        runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        transact = mgr.store.transaction
        writes, failures = [], []
        @contextmanager
        def once():
            if not failures:
                failures.append(True)
                raise OSError("injected")
            with transact() as db:
                yield db
        monkeypatch.setattr(mgr.store, "transaction", once)
        real_wait = asyncio.wait_for
        async def controlled(awaitable, timeout):
            if timeout != 15:
                return await real_wait(awaitable, timeout)
            if runner.summary_needed.is_set():
                return await awaitable
            awaitable.close()
            writes.append(runner.writer.saved_revision)
            if len(writes) == 5:
                runner.stop_event.set()
            else:
                for i in range(20):
                    runner.writer.append_messages([dict(event_type="chat", received_at=STARTED+i)])
            raise TimeoutError
        monkeypatch.setattr(asyncio, "wait_for", controlled)
        task = asyncio.create_task(runner._summary_loop())
        await _until(lambda: runner._write_error is not None)
        assert runner.writer.saved_revision < runner.writer.revision
        await real_wait(task, 4)
        assert len(writes) == 5 and len(set(writes)) == 5 and runner._write_error is None
        assert mgr.store.row("SELECT message_count FROM companion_sessions")["message_count"] == 80
        mgr.store.close()
    asyncio.run(run())


def test_shared_ssl_context_keeps_verification_and_isolates_clients(monkeypatch):
    import httpx
    import ssl
    from src.companion import protocol
    seen = []
    orig = httpx.AsyncClient.__init__
    def init(self, *args, **kw):
        seen.append(kw["verify"])
        orig(self, *args, **kw)
        assert not self.cookies
        self.cookies.set("test", "test")
    async def get(*args, **kw):
        raise ssl.SSLCertVerificationError("无效证书")
    monkeypatch.setattr(httpx.AsyncClient, "__init__", init)
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    async def run():
        transport = protocol.DefaultCompanionTransport()
        request = PreparedRequest("https://example.test", {})
        results = await asyncio.gather(*(transport.http_get(request) for _ in range(5)), return_exceptions=True)
        assert all(isinstance(exc, ssl.SSLCertVerificationError) for exc in results)
        assert len(set(seen)) == 1 and seen[0].check_hostname and seen[0].verify_mode == ssl.CERT_REQUIRED
    asyncio.run(run())


@pytest.mark.parametrize("block", ["meta.json", "rank_34_latest.json", "database"])
def test_ack_does_not_wait_for_summary_rank_or_database(tmp_path, monkeypatch, block):
    import threading
    from src.companion import archive_writer
    from contextlib import contextmanager
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        ready, release = threading.Event(), threading.Event()
        original = archive_writer._atomic_write_json
        transaction = mgr.store.transaction
        def slow(path, data, *args, **kw):
            if path.name == block:
                ready.set()
                release.wait(6)
            return original(path, data, *args, **kw)
        @contextmanager
        def delayed():
            if block == "database":
                ready.set()
                release.wait(6)
            with transaction() as db:
                yield db
        monkeypatch.setattr(archive_writer, "_atomic_write_json", slow)
        monkeypatch.setattr(mgr.store, "transaction", delayed)
        try:
            tx.ws_frames *= 20
            await mgr.sync_once()
            await _until(ready.is_set)
            await _until(lambda: tx.sockets and len(tx.sockets[0].sent) == 20)
            runner = next(iter(mgr._runners.values()))
            assert runner.writer.message_count == 161
            assert len((runner.writer.directory/MESSAGES_FILE).read_bytes().splitlines()) == 161
        finally:
            release.set()
            await mgr.shutdown()
            mgr.store.close()
    asyncio.run(run())


def test_rank_10014_only_suppressed_during_final_refresh(tmp_path):
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        from src.companion.manager import _SessionRunner
        runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        try:
            assert await runner._fetch_rank_once("thousand", capture_phase="live")
            async def missing(req):
                return HttpResponse(200, {}, b'{"status_code":10014}')
            tx.http_handler = missing
            runner.last_error_code = "audience34_timeout"
            await runner._fetch_rank_once("thousand", capture_phase="after_end")
            assert runner.last_error_code == "audience34_timeout" and runner.writer.thousand_changes == 1
            await runner._fetch_rank_once("thousand", capture_phase="live")
            assert "10014" in runner.last_error_detail
        finally:
            mgr.store.close()
    asyncio.run(run())


def test_restart_reconciles_only_complete_valid_messages(tmp_path):
    from src.companion.archive_writer import CompanionArchiveWriter
    from src.companion.reader import _ParsedRoomCache
    args = dict(recording_root=tmp_path, room_id="1200", session_key="room:1200",
                anchor_uid="9001", web_rid="live-a", nickname="主播")
    writer = CompanionArchiveWriter(**args)
    message = {"event_type": "chat", "received_at": STARTED, "room_id": "1200"}
    writer.append_messages([message])
    path = writer.directory/MESSAGES_FILE
    with path.open("ab") as stream:
        stream.write(b"bad\n[]\n{}\n" + json.dumps(message).encode())
    writer = CompanionArchiveWriter(**args)
    assert writer.message_count == 1
    writer.append_messages([message])
    writer.write_meta()
    cache = _ParsedRoomCache(writer.directory)
    cache.sync_messages(writer.directory)
    assert writer.message_count == len(cache.raw_messages) == 2
    assert cache.has_partial_line_skipped


def test_quickjs_signature_and_own_room_descriptor_patch():
    proto = load_webcast_proto()
    own_room = proto.OwnRoom()
    own_room.room_ids.extend([1234567890123, 9876543210])
    parsed = proto.OwnRoom.FromString(own_room.SerializeToString())
    assert list(parsed.room_ids) == [1234567890123, 9876543210]

    sig = websocket_signature("1200", "777001")
    assert isinstance(sig, str) and len(sig) >= 8


def test_rank_parser_ignores_timestamp_and_avatar_noise_without_hashing(tmp_path):
    first = parse_thousand_rank(_thousand_json(score="1200", avatar_sig="sig-1"), observed_at=1000.0)
    second = parse_thousand_rank(_thousand_json(score="1200", avatar_sig="sig-2"), observed_at=1060.0)
    third = parse_thousand_rank(_thousand_json(score="1500", avatar_sig="sig-2"), observed_at=1120.0)
    assert not rank_entries_changed(first.entries, second.entries)
    assert rank_entries_changed(second.entries, third.entries)
    assert first.groups == [{"index": 0, "online": True, "count": 1}, {"index": 1, "online": False, "count": 1}]

    a1 = parse_audience34_rank(_audience34_json(score="800", avatar_sig="x1"), observed_at=1000.0)
    a2 = parse_audience34_rank(_audience34_json(score="800", avatar_sig="x2"), observed_at=1120.0)
    a3 = parse_audience34_rank(_audience34_json(score="900", avatar_sig="x2"), observed_at=1240.0)
    assert not rank_entries_changed(a1.entries, a2.entries)
    assert rank_entries_changed(a2.entries, a3.entries)
    assert a1.platform_total == "20" and a1.has_more is False

    # 下播后补拉返回空列表时保留下播前最后一次非空有效快照，不覆盖为空。
    from src.companion.archive_writer import CompanionArchiveWriter, THOUSAND_LATEST_FILE

    writer = CompanionArchiveWriter(
        recording_root=tmp_path,
        room_id="1200",
        session_key="room:1200",
        anchor_uid="3001",
        web_rid="live-a",
        nickname="主播甲",
        started_at=1000.0,
    )
    assert writer.record_rank(first) is True
    empty_after_end = parse_thousand_rank(
        json.dumps({"status_code": 0, "data": {"stalls": []}}).encode("utf-8"),
        observed_at=1300.0,
        capture_phase="after_end",
    )
    assert writer.record_rank(empty_after_end) is False
    latest = json.loads((writer.directory / THOUSAND_LATEST_FILE).read_text(encoding="utf-8"))
    assert len(latest["entries"]) == 2 and latest["entries"][0]["score"] == "1200"


@pytest.mark.parametrize("early_wakeup", [False, True])
def test_account_gate_serializes_concurrent_requests_and_respects_429_and_401(tmp_path, early_wakeup):
    async def scenario():
        cred_store = CredentialStore(tmp_path)
        cred_store.save_verified(
            mode="inline",
            cookie="sessionid=secret_abc",
            source_path=None,
            account=SimpleNamespace(collector_uid="777001", sec_user_id="sec", nickname="号"),
        )
        now_mono = [100.0]
        slept: list[float] = []
        tx_times: list[float] = []
        responses = [
            HttpResponse(200, {}, b"{}"),
            HttpResponse(200, {}, b"{}"),
            HttpResponse(429, {"Retry-After": "12"}, b""),
            HttpResponse(200, {}, b"{}"),
            HttpResponse(401, {}, b""),
        ]

        async def fake_sleep(sec: float):
            slept.append(sec)
            # 模拟 Windows 事件循环提前一个时钟刻度唤醒，下一次等待按时返回。
            now_mono[0] += sec - (0.015 if early_wakeup and sec > 0.02 else 0)

        tx = SyntheticTransport()

        async def handler(req: PreparedRequest) -> HttpResponse:
            tx_times.append(now_mono[0])
            return responses.pop(0)

        tx.http_handler = handler
        gate = AccountGate(
            cred_store,
            tx,
            min_interval_provider=lambda: 1.5,
            monotonic=lambda: now_mono[0],
            sleep=fake_sleep,
        )
        req = PreparedRequest("https://live.douyin.com/test", {"Cookie": "sessionid=secret_abc"})
        # 多房并发请求严格串行且间隔 >= 1.5s
        await asyncio.gather(gate.http_get(req), gate.http_get(req))
        assert tx_times[1] - tx_times[0] >= 1.5

        # 429 触发全局冷却 12 秒
        with pytest.raises(GateError) as err429:
            await gate.http_get(req)
        assert err429.value.code == "rate_limited"
        before_429_recovery = now_mono[0]
        await gate.http_get(req)
        assert tx_times[-1] - before_429_recovery >= 12.0

        # 401 标记凭据失效并阻断后续请求，直到凭据更新唤醒
        with pytest.raises(GateError) as err401:
            await gate.http_get(req)
        assert err401.value.code == "credential_invalid"
        assert gate.is_credential_invalid is True
        assert cred_store.public_status()["state"] == "invalid"
        with pytest.raises(GateError) as blocked:
            await gate.http_get(req)
        assert blocked.value.code == "credential_invalid"
        assert len(tx.http_calls) == 5  # 未向远端发送第 6 次请求

    asyncio.run(scenario())


def test_companion_end_to_end_capture_dedup_worker_retry_restart_and_no_video(tmp_path):
    async def scenario():
        data_dir = tmp_path / "data"
        root = tmp_path / "recordings"
        save_companion_config(
            data_dir,
            CompanionConfig(thousand_interval_sec=15, audience34_interval_sec=30, http_min_interval_sec=0.5),
        )
        store = Store(data_dir / "orchestrator.sqlite3")
        try:
            target = store.add_target("live-a")
            with store.transaction() as db:
                db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (target, STARTED))

            cred_store = CredentialStore(data_dir)
            cred_store.save_verified(
                mode="inline",
                cookie="sessionid=valid_cookie_123",
                source_path=None,
                account=SimpleNamespace(collector_uid="777001", sec_user_id="MS4wLjAB_c", nickname="采集号"),
            )

            tx = SyntheticTransport()
            tx.ws_frames = [_build_all_message_types_frame(1200)]
            thousand_calls = [0]
            aud34_calls = [0]

            async def handler(req: PreparedRequest) -> HttpResponse:
                if "/webcast/im/fetch/" in req.url:
                    rid = 1500 if "room_id=1500" in req.url else 1200
                    return HttpResponse(200, {}, _build_im_fetch_body(rid))
                if "/webcast/ranklist/paygrade_seats/" in req.url:
                    thousand_calls[0] += 1
                    # 第 1 次 score=1200，第 2 次（after_end）改为 score=1500
                    score = "1200" if thousand_calls[0] == 1 else "1500"
                    return HttpResponse(200, {}, _thousand_json(score=score, avatar_sig=f"s{thousand_calls[0]}"))
                if "/webcast/ranklist/audience/" in req.url:
                    aud34_calls[0] += 1
                    # 第 1 次 score=800，第 2 次（after_end）内容不变仅换头像签名 -> 不应追加第 2 条变更快照
                    return HttpResponse(200, {}, _audience34_json(score="800", avatar_sig=f"a{aud34_calls[0]}"))
                raise AssertionError(req.url)

            tx.http_handler = handler
            runtime = SimpleNamespace(
                store=store,
                config=ServerConfig(data_dir=data_dir, output_dir=root),
            )
            now_box = [STARTED]
            mgr = CompanionManager(
                runtime,
                transport=tx,
                clock=lambda: now_box[0],
                poll_interval_sec=0.05,
            )

            # 1) 直播开播但尚未产出首个正式视频切片 -> 暂写 _录制中/_伴随/1200/
            observe_room(store, target, room(number="1200"), STARTED)
            await mgr.sync_once()
            for _ in range(40):
                await asyncio.sleep(0.05)
                row = store.row("SELECT * FROM companion_sessions WHERE target_id=?", (target,))
                if row and row["message_count"] >= 9 and row["thousand_changes"] >= 1 and row["audience34_changes"] >= 1:
                    break
            row = store.row("SELECT * FROM companion_sessions WHERE target_id=?", (target,))
            assert row["state"] == "collecting"
            # 1 条初始 chat + 8 条推送（Chat, EmojiChat, Gift x2, LightGift, Member, Social, Fansclub）= 9；Like 被丢弃！
            assert row["message_count"] == 9
            assert row["thousand_changes"] == 1 and row["audience34_changes"] == 1
            assert len(tx.sockets[0].sent) == 1  # 已发 ACK 帧

            # 2) Worker 1 录 1 片后崩溃退出、Worker 2 续录：伴随采集跨任务持续运行，且正式目录建立后自动迁入 伴随数据/
            job1 = add_job(store, target, room(number="1200"), STARTED + 1)
            dir1 = capture(store, job1, root, first_media=STARTED + 2)
            raw1 = dir1 / "part_000001.mp4"
            start_clip(store, job1, 1, raw1, STARTED + 2)
            finish_clip(store, job1, 1, raw1, STARTED + 4)
            archive.publish(store, now=STARTED + 5)
            finish_worker(store, job1, STARTED + 6, code=20)
            await mgr.sync_once()

            session_dir = Path(store.row("SELECT recording_directory FROM recording_sessions WHERE target_id=?", (target,))["recording_directory"])
            comp_dir = session_dir / COMPANION_SUBDIR
            assert comp_dir.is_dir()
            assert not (root / "_录制中" / "_伴随" / "1200").exists()
            assert len(tx.ws_calls) == 1  # 未因 Worker 1 退出重建 WS！

            # 3) 模拟主控重启：停掉旧 manager，但保持直播仍在播 -> 新 manager 续写原文件、记 host_restart 缺口且不重复写未变榜单
            await mgr.shutdown()
            tx.ws_frames = []
            now_box[0] = STARTED + 30
            mgr2 = CompanionManager(
                runtime,
                transport=tx,
                clock=lambda: now_box[0],
                poll_interval_sec=0.05,
            )
            # 使千钻第 2 次拉取与第 1 次业务内容相同（仅头像签名不同），验证重启后从 latest.json 恢复基线
            thousand_calls[0] = 0
            await mgr2.sync_once()
            for _ in range(40):
                await asyncio.sleep(0.05)
                row = store.row("SELECT * FROM companion_sessions WHERE target_id=?", (target,))
                if row and row["state"] == "collecting" and thousand_calls[0] >= 1:
                    break
            meta_mid = json.loads((comp_dir / META_FILE).read_text(encoding="utf-8"))
            assert any(g["reason"] == "host_restart" for g in meta_mid["gaps"])
            assert meta_mid["thousand_changes"] == 1  # 未重复追加快照

            # 4) 自然下播收尾：触发终版补拉（千钻变为 1500 -> 第 2 条快照；34 榜不变 -> 仍 1 条快照）
            now_box[0] = STARTED + 60
            observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED + 50)
            observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED + 65)
            await mgr2.sync_once()
            for _ in range(50):
                await asyncio.sleep(0.05)
                row = store.row("SELECT * FROM companion_sessions WHERE target_id=?", (target,))
                if row and row["state"] == "finished":
                    break
            assert row["state"] == "finished"

            # 校验落盘 JSONL / JSON 契约
            msgs = [json.loads(line) for line in (comp_dir / MESSAGES_FILE).read_text(encoding="utf-8").splitlines() if line]
            assert len(msgs) >= 9
            assert all(m["method"] != "WebcastLikeMessage" for m in msgs)
            types = {m["event_type"] for m in msgs}
            assert types == {"chat", "emoji_chat", "gift", "light_gift", "member", "social", "fansclub"}
            gifts = [m for m in msgs if m["event_type"] == "gift"]
            assert [g["detail"]["repeat_end"] for g in gifts] == [0, 1]
            assert gifts[1]["detail"]["diamond_count"] == 1000
            assert gifts[1]["detail"]["group_id"] == 8888
            assert gifts[1]["recipient"]["uid"] == "9001"
            light_gifts = [m for m in msgs if m["event_type"] == "light_gift"]
            assert len(light_gifts) == 1 and light_gifts[0]["detail"]["diamond_count"] == 1

            t_hist = [json.loads(line) for line in (comp_dir / THOUSAND_HISTORY_FILE).read_text(encoding="utf-8").splitlines() if line]
            assert len(t_hist) == 2
            assert t_hist[0]["capture_phase"] == "live" and t_hist[1]["capture_phase"] == "after_end"
            a_hist = [json.loads(line) for line in (comp_dir / AUDIENCE34_HISTORY_FILE).read_text(encoding="utf-8").splitlines() if line]
            assert len(a_hist) == 1
            meta_final = json.loads((comp_dir / META_FILE).read_text(encoding="utf-8"))
            assert meta_final["state"] == "finished"
            assert meta_final["segments"] and meta_final["segments"][0]["file_name"] == "001.mp4"

            # 5) 无视频场次（0 切片）：伴随数据仍归口至 `<主播>/<YYYY-MM-DD_HHMM>_1500/伴随数据/` 且不建 recording_sessions
            tx.ws_frames = [_build_all_message_types_frame(1500)]
            now_box[0] = STARTED + 200
            observe_room(store, target, room(number="1500"), STARTED + 200)
            await mgr2.sync_once()
            for _ in range(40):
                await asyncio.sleep(0.05)
                r1500 = store.row("SELECT * FROM companion_sessions WHERE target_id=? AND room_id='1500'", (target,))
                if r1500 and r1500["message_count"] >= 1:
                    break
            observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1500"), STARTED + 210)
            observe_room(store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1500"), STARTED + 225)
            await mgr2.sync_once()
            for _ in range(50):
                await asyncio.sleep(0.05)
                r1500 = store.row("SELECT * FROM companion_sessions WHERE target_id=? AND room_id='1500'", (target,))
                if r1500 and r1500["state"] == "finished":
                    break
            assert r1500["state"] == "finished" and r1500["directory"]
            no_video_dir = Path(r1500["directory"])
            assert no_video_dir.name == COMPANION_SUBDIR and no_video_dir.parent.name.endswith("_1500")
            assert (no_video_dir / MESSAGES_FILE).is_file()
            assert store.row("SELECT 1 FROM recording_sessions WHERE target_id=? AND room_id='1500'", (target,)) is None
            await mgr2.shutdown()
        finally:
            store.close()

    asyncio.run(scenario())


def test_local_companion_api_security_yaml_import_external_ref_and_401_recovery(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    root = tmp_path / "recordings"
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    config = ServerConfig(data_dir=data_dir, output_dir=root)

    # 准备只读外部 douyin_live_lab 凭据 YAML 与账号目录（测试结束后核验未被修改）
    lab_dir = tmp_path / "fake_douyin_live_lab" / "private" / "accounts"
    lab_dir.mkdir(parents=True)
    ext_yaml = lab_dir / "A1-v1.yaml"
    ext_yaml_content = yaml.safe_dump(
        {"version": 2, "account": {"cookie": "sessionid=EXT_LAB_SECRET_COOKIE;", "collector_uid": "888001"}},
        allow_unicode=True,
    )
    ext_yaml.write_text(ext_yaml_content, encoding="utf-8")
    dir_db = lab_dir / "directory.sqlite3"
    conn = sqlite3.connect(dir_db)
    conn.execute(
        "CREATE TABLE credential(slot TEXT, number INT, version INT, path TEXT, identity TEXT, checked_at TEXT, state TEXT)"
    )
    conn.execute(
        "INSERT INTO credential VALUES('A', 1, 1, ?, 'MS4wLjAB_ext', '2026-12-11T00:00:00Z', 'verified')",
        (str(ext_yaml),),
    )
    conn.commit()
    conn.close()

    tx = SyntheticTransport()
    me_mode = ["ok"]

    async def handler(req: PreparedRequest) -> HttpResponse:
        if "/webcast/user/me/" in req.url:
            if me_mode[0] == "invalid":
                return HttpResponse(401, {}, b"")
            cookie = req.headers.get("Cookie", "")
            if "BAD_COOKIE" in cookie:
                return HttpResponse(200, {}, json.dumps({"status_code": 0, "data": {"id": 0}}).encode("utf-8"))
            if "EXT_LAB_SECRET_COOKIE" in cookie:
                return HttpResponse(200, {}, _me_ok_json("888001", "实验室账号"))
            return HttpResponse(200, {}, _me_ok_json("777001", "本机粘贴号"))
        if "/webcast/im/fetch/" in req.url:
            if me_mode[0] == "im_401":
                return HttpResponse(401, {}, b"")
            return HttpResponse(200, {}, _build_im_fetch_body(1200))
        if "/webcast/ranklist/paygrade_seats/" in req.url:
            return HttpResponse(200, {}, _thousand_json())
        if "/webcast/ranklist/audience/" in req.url:
            return HttpResponse(200, {}, _audience34_json())
        raise AssertionError(req.url)

    tx.http_handler = handler
    tx.ws_frames = [_build_all_message_types_frame(1200)]

    revealed: list[tuple[Path, bool]] = []
    monkeypatch.setattr("src.orchestrator.api.reveal_in_file_manager", lambda p, *, is_file: revealed.append((p, is_file)))

    app = create_app(config, runtime=runtime, companion_transport=tx)
    try:
        with TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50000)) as client:
            # 1) 非本机/伪造头严格拒绝 403 local_only
            assert client.get("/api/local/companion/settings", headers={"Host": "192.168.1.5:8000"}).status_code == 403
            assert client.get("/api/local/companion/settings", headers={**LOCAL_HEADERS, "X-Forwarded-For": "127.0.0.1"}).status_code == 403
            assert client.get("/api/local/companion/settings", headers={**LOCAL_HEADERS, "Origin": "http://evil.local"}).status_code == 403
            with TestClient(app, base_url="http://127.0.0.1:8000", client=("192.168.1.9", 50000)) as lan_client:
                assert lan_client.get("/api/local/companion/settings", headers=LOCAL_HEADERS).status_code == 403

            # 2) 默认配置与未配置凭据状态
            res = client.get("/api/local/companion/settings", headers=LOCAL_HEADERS)
            assert res.status_code == 200
            assert res.headers.get("cache-control") == "no-store"
            body = res.json()
            assert body["thousand_interval_sec"] == 60 and body["merge_grace_sec"] == 300
            assert body["credential"]["state"] == "unconfigured"

            # 3) 修改周期与合场静默等待期
            upd = client.put(
                "/api/local/companion/settings",
                headers=LOCAL_HEADERS,
                json={
                    "thousand_interval_sec": 30,
                    "audience34_interval_sec": 60,
                    "http_min_interval_sec": 1.5,
                    "merge_grace_sec": 180,
                },
            )
            assert upd.status_code == 200 and upd.json()["merge_grace_sec"] == 180

            # 4) 粘贴有效 Cookie，核验通过且绝不回传 Cookie 明文
            saved = client.post(
                "/api/local/companion/credential",
                headers=LOCAL_HEADERS,
                json={"mode": "inline", "cookie": "sessionid=SUPER_SECRET_INLINE_VALUE; ttwid=abc"},
            )
            assert saved.status_code == 200
            assert "SUPER_SECRET_INLINE_VALUE" not in saved.text
            assert saved.json()["credential"]["state"] == "valid"
            assert saved.json()["credential"]["collector_uid"] == "777001"

            # 5) 核验失败返回 422 且保留原有效凭据
            bad = client.post(
                "/api/local/companion/credential",
                headers=LOCAL_HEADERS,
                json={"mode": "inline", "cookie": "sessionid=BAD_COOKIE"},
            )
            assert bad.status_code == 422
            after_bad = client.get("/api/local/companion/settings", headers=LOCAL_HEADERS).json()
            assert after_bad["credential"]["state"] == "valid" and after_bad["credential"]["collector_uid"] == "777001"
            assert "SUPER_SECRET_INLINE_VALUE" not in json.dumps(after_bad)

            # 6a) 导入 YAML 副本：保留原文件不被修改，且删除原文件后仍可复核生效
            imp_yaml = tmp_path / "import_source.yaml"
            imp_yaml_content = yaml.safe_dump(
                {"version": 2, "account": {"cookie": "sessionid=IMPORT_COPY_SECRET;", "collector_uid": "777001"}},
                allow_unicode=True,
            )
            imp_yaml.write_text(imp_yaml_content, encoding="utf-8")
            imp = client.post(
                "/api/local/companion/credential",
                headers=LOCAL_HEADERS,
                json={"mode": "import_yaml", "path": str(imp_yaml)},
            )
            assert imp.status_code == 200
            assert "IMPORT_COPY_SECRET" not in imp.text
            assert imp.json()["credential"]["mode"] == "import_yaml"
            assert imp_yaml.read_text(encoding="utf-8") == imp_yaml_content
            imp_yaml.unlink()
            reverify_imp = client.post("/api/local/companion/credential/verify", headers=LOCAL_HEADERS)
            assert reverify_imp.status_code == 200 and reverify_imp.json()["credential"]["state"] == "valid"

            # 6b) 只读引用 douyin_live_lab 自由版账号目录
            ext = client.post(
                "/api/local/companion/credential",
                headers=LOCAL_HEADERS,
                json={"mode": "external_yaml", "path": str(lab_dir)},
            )
            assert ext.status_code == 200
            assert "EXT_LAB_SECRET_COOKIE" not in ext.text
            assert ext.json()["credential"]["collector_uid"] == "888001"
            assert ext.json()["credential"]["mode"] == "external_yaml"
            assert ext_yaml.read_text(encoding="utf-8") == ext_yaml_content  # 未修改来源文件

            # 7) PATCH /api/targets/{id} 单独开关 companion_enabled，不影响 auto_record
            target = store.add_target("live-a", auto_record=True)
            key = client.patch(
                f"/api/targets/{target}",
                headers={"Idempotency-Key": str(uuid.uuid4())},
                json={"companion_enabled": True},
            ).json()["command_id"]
            with store.transaction() as db:
                cmd = store.row("SELECT * FROM commands WHERE id=?", (key,))
                db.execute("UPDATE commands SET status='running',started_at=10 WHERE id=?", (key,))
                store.complete_command(key, store.apply_control(cmd, 10), now=10)
            targets_page = client.get("/api/targets").json()["items"]
            assert targets_page[0]["auto_record"] is True and targets_page[0]["companion_enabled"] is True

            # 8) 模拟运行中 401 -> 告警可见；本机重新核验有效凭据后自动恢复采集并产出伴随摘要
            me_mode[0] = "im_401"
            job = add_job(store, target, room(number="1200"), STARTED)
            directory = capture(store, job, root, first_media=STARTED)
            start_clip(store, job, 1, directory / "part_000001.mp4", STARTED)
            finish_clip(store, job, 1, directory / "part_000001.mp4", STARTED + 2)
            archive.publish(store, now=STARTED + 3)

            import time as _t
            deadline = _t.monotonic() + 5
            while _t.monotonic() < deadline:
                ov = client.get("/api/overview").json()
                if ov["companion_credential_state"] == "invalid":
                    break
                _t.sleep(0.05)
            assert ov["companion_credential_state"] == "invalid"
            assert any(a["type"] == "companion_credential_invalid" for a in ov["alerts"]["items"])

            # 本机更新有效凭据 -> 自动唤醒在录场次并恢复采集
            me_mode[0] = "ok"
            revived = client.post("/api/local/companion/credential/verify", headers=LOCAL_HEADERS)
            assert revived.status_code == 200 and revived.json()["credential"]["state"] == "valid"

            deadline = _t.monotonic() + 10
            detail = None
            while _t.monotonic() < deadline:
                detail = client.get(f"/api/jobs/{job}").json()
                if detail.get("companion") and detail["companion"]["state"] == "collecting" and detail["companion"]["message_count"] >= 9:
                    break
                _t.sleep(0.05)
            assert detail["companion"]["enabled"] is True
            assert detail["companion"]["state"] == "collecting"
            assert detail["companion"]["message_count"] >= 9
            assert detail["companion"]["directory"]

            # 旧地址不再能触发桌面操作。本机与远端的新地址由房间接口集成测试覆盖。
            opened = client.post(f"/api/jobs/{job}/companion/open-folder", json={})
            assert opened.status_code in (404, 405) and not revealed

            other_target = store.add_target("live-no-comp", auto_record=True)
            other_job = add_job(
                store,
                other_target,
                ResolvedRoom("live-no-comp", RoomStatus.LIVE, "1900", None, "无伴随主播", "9002"),
                STARTED + 50,
            )
            assert other_job
            not_ready = client.post(f"/api/jobs/{other_job}/companion/open-folder", json={})
            assert not_ready.status_code in (404, 405) and not revealed

            # external_yaml 外部文件被删时，复核返回 422 credential_invalid（不误报 409 且不卡死事件循环）
            ext_yaml.unlink()
            broken_ext = client.post("/api/local/companion/credential/verify", headers=LOCAL_HEADERS)
            assert broken_ext.status_code == 422 and broken_ext.json()["code"] == "credential_invalid"
            assert client.get("/api/overview").json()["companion_credential_state"] == "invalid"

            # 清除本机凭据
            deleted = client.delete("/api/local/companion/credential", headers=LOCAL_HEADERS)
            assert deleted.status_code == 200 and deleted.json()["credential"]["state"] == "unconfigured"
    finally:
        store.close()
