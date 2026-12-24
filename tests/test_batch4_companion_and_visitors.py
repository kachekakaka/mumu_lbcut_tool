"""第 4 批（T82、T95、T87、T93）端到端高层 Seam 测试。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import gzip
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from console_helpers import observe_room
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.companion.archive_writer import (
    AUDIENCE34_HISTORY_FILE,
    COMPANION_SUBDIR,
    MESSAGES_FILE,
    THOUSAND_HISTORY_FILE,
    CompanionArchiveWriter,
)
from src.companion.config import CompanionConfig, save_companion_config
from src.companion.credentials import CredentialStore, VerifiedAccount
from src.companion.manager import CompanionManager
from src.companion.parser import parse_audience34_rank, parse_thousand_rank, rank_entries_changed
from src.companion.protocol import HttpResponse, PreparedRequest, load_webcast_proto
from src.companion.raw_archive import (
    RAW_SUBDIR,
    RECORD_IM_FETCH,
    RECORD_WS_FRAME,
    iter_raw_rank_records,
    iter_raw_ws_records,
)
from src.orchestrator.storage import Store


def _build_ws_frame_with_like(room_id: int, *, chat_text: str = "hello", like_count: int = 9) -> bytes:
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.need_ack = True
    resp.internal_ext = "ext-raw-1"
    resp.cursor = "cur-raw-1"

    m_chat = resp.messages.add()
    m_chat.method = "WebcastChatMessage"
    m_chat.msg_id = 101
    chat = proto.ChatMessage()
    chat.common.room_id = room_id
    chat.common.create_time = 1763640540123
    chat.user.id = "1001"
    chat.user.sec_uid = "MS4wLjAB_u1"
    chat.user.nickname = "观众甲"
    chat.content = chat_text
    m_chat.payload = chat.SerializeToString()

    # 点赞消息会被业务 messages.jsonl 过滤，但必须完整留存在 raw/ws_NNN.bin.gz 中
    m_like = resp.messages.add()
    m_like.method = "WebcastLikeMessage"
    m_like.msg_id = 102
    m_like.payload = f"raw-like-payload-{like_count}".encode("utf-8")

    frame = proto.PushFrame()
    frame.logId = 55
    frame.payloadType = "msg"
    frame.payload = gzip.compress(resp.SerializeToString())
    return frame.SerializeToString()


def _build_im_fetch_body(room_id: int) -> bytes:
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.cursor = "init-cur"
    resp.internal_ext = "init-ext"
    m = resp.messages.add()
    m.method = "WebcastChatMessage"
    m.msg_id = 100
    chat = proto.ChatMessage()
    chat.common.room_id = room_id
    chat.common.create_time = 1763640539000
    chat.user.id = "1000"
    chat.user.sec_uid = "MS4wLjAB_u0"
    chat.user.nickname = "进房首条"
    chat.content = "首条消息"
    m.payload = chat.SerializeToString()
    return gzip.compress(resp.SerializeToString())


def test_rank_change_only_tracks_deduplicated_user_set():
    """T82/榜单口径：仅看去重后的上榜人员名单集合，忽略名次、分值与在线波动；1 进 1 出算变更。"""
    body_v1 = json.dumps({
        "status_code": 0,
        "data": {
            "stalls": [{
                "online": True,
                "seats": [
                    {"rank": "1", "score": "1000", "user_info": {"user_id": "101", "sec_id": "s1", "nick_name": "甲"}},
                    {"rank": "2", "score": "800", "user_info": {"user_id": "102", "sec_id": "s2", "nick_name": "乙"}},
                ],
            }],
        },
    }).encode("utf-8")
    # 同一批人：名次互换、分值大涨、在线状态变为 False、顺序打乱且出现重复项 -> 人员集合完全不变
    body_v2_same_users = json.dumps({
        "status_code": 0,
        "data": {
            "stalls": [{
                "online": False,
                "seats": [
                    {"rank": "1", "score": "9999", "user_info": {"user_id": "102", "sec_id": "s2", "nick_name": "乙改名"}},
                    {"rank": "2", "score": "5000", "user_info": {"user_id": "101", "sec_id": "s1", "nick_name": "甲"}},
                    {"rank": "3", "score": "5000", "user_info": {"user_id": "101", "sec_id": "s1", "nick_name": "甲"}},
                ],
            }],
        },
    }).encode("utf-8")
    # 1 进 1 出（去重人数仍是 2，但乙换成了丙）-> 必须算变化
    body_v3_swap = json.dumps({
        "status_code": 0,
        "data": {
            "stalls": [{
                "online": True,
                "seats": [
                    {"rank": "1", "score": "5000", "user_info": {"user_id": "101", "sec_id": "s1", "nick_name": "甲"}},
                    {"rank": "2", "score": "1200", "user_info": {"user_id": "103", "sec_id": "s3", "nick_name": "丙"}},
                ],
            }],
        },
    }).encode("utf-8")

    r1 = parse_thousand_rank(body_v1, observed_at=100.0)
    r2 = parse_thousand_rank(body_v2_same_users, observed_at=160.0)
    r3 = parse_thousand_rank(body_v3_swap, observed_at=220.0)

    assert rank_entries_changed(None, r1.entries) is True
    assert rank_entries_changed(r1.entries, r2.entries) is False
    assert rank_entries_changed(r1.entries, r3.entries) is True


def test_companion_raw_archive_immutable_parts_no_credentials_and_switch(tmp_path):
    """T82：通过 CompanionTransport Seam 验证 WS 原始帧（含点赞）、变动榜单 JSON、零凭据、续播新段编号及开关控制。"""
    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir()
    out_dir.mkdir()
    secret_cookie = "sessionid=SUPER_SECRET_COOKIE_TOKEN_XYZ; ttwid=SECRET_TTWID"

    store = Store(data_dir / "state.sqlite3")
    try:
        tid = store.add_target("https://live.douyin.com/123456", now=1000.0)
        observe_room(
            store,
            tid,
            ResolvedRoom(web_rid="123456", status=RoomStatus.LIVE, room_id="77001", anchor_uid="9001", nickname="简爱"),
            1000.0,
        )
        with store.transaction() as db:
            db.execute("UPDATE targets SET auto_record=1 WHERE id=?", (tid,))
            db.execute("INSERT OR REPLACE INTO companion_settings VALUES(?,1,1000)", (tid,))

        cs = CredentialStore(data_dir)
        cs.save_verified(
            mode="inline",
            cookie=secret_cookie,
            source_path=None,
            account=VerifiedAccount(collector_uid="8888", sec_user_id="sec8", nickname="采集号"),
        )

        # 默认开启 save_raw_archive
        save_companion_config(
            data_dir,
            CompanionConfig(thousand_interval_sec=15, audience34_interval_sec=30, http_min_interval_sec=0.5, merge_grace_sec=0),
        )

        im_body = _build_im_fetch_body(77001)
        ws_frame_1 = _build_ws_frame_with_like(77001, chat_text="第一轮消息", like_count=7)
        ws_frame_2 = _build_ws_frame_with_like(77001, chat_text="第二轮续播消息", like_count=19)

        t_bodies = [
            json.dumps({"status_code": 0, "data": {"stalls": [{"online": True, "seats": [{"rank": "1", "score": "100", "user_info": {"user_id": "101", "nick_name": "甲"}}]}]}}).encode(),
            # 第二次：同人改分，不应再追加业务历史也不应追加 raw
            json.dumps({"status_code": 0, "data": {"stalls": [{"online": False, "seats": [{"rank": "1", "score": "999", "user_info": {"user_id": "101", "nick_name": "甲"}}]}]}}).encode(),
            # 第三次：1进1出换人，应追加
            json.dumps({"status_code": 0, "data": {"stalls": [{"online": True, "seats": [{"rank": "1", "score": "999", "user_info": {"user_id": "102", "nick_name": "乙"}}]}]}}).encode(),
        ]
        a34_body = json.dumps({"status_code": 0, "data": {"total": "1", "has_more": False, "ranks": [{"rank": "1", "score": "10", "user": {"id_str": "201", "nickname": "榜一"}}]}}).encode()

        t_idx = [0]
        ws_round = [0]

        class FakeTransport:
            def fetch_guest_ttwid(self) -> str:
                return "guest-ttwid-synthetic"

            async def http_get(self, request: PreparedRequest, *, timeout: float = 10.0) -> HttpResponse:
                if "/webcast/im/fetch/" in request.url:
                    return HttpResponse(200, {}, im_body)
                if "paygrade_seats" in request.url:
                    body = t_bodies[min(t_idx[0], len(t_bodies) - 1)]
                    t_idx[0] += 1
                    return HttpResponse(200, {}, body)
                if "ranklist/audience" in request.url:
                    return HttpResponse(200, {}, a34_body)
                raise AssertionError(f"unexpected url: {request.url}")

            @asynccontextmanager
            async def ws_connect(self, request: PreparedRequest, *, timeout: float = 15.0):
                idx = ws_round[0]
                ws_round[0] += 1
                sent = [ws_frame_1 if idx == 0 else ws_frame_2]

                class FakeWS:
                    async def recv(self):
                        if sent:
                            return sent.pop(0)
                        await asyncio.sleep(60)
                        return b""

                    async def send(self, data: bytes):
                        return None

                yield FakeWS()

        async def _run():
            rt = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir))
            mgr = CompanionManager(rt, transport=FakeTransport(), sign_ws=lambda r, u: "sig-test", poll_interval_sec=0.05)
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            # 等待首帧落盘并手动再触发两轮千钻榜拉取以覆盖“不变跳过 + 换人追加”
            for _ in range(80):
                if runner.writer.message_count >= 2 and runner.writer.thousand_changes >= 1:
                    break
                await asyncio.sleep(0.03)
            assert runner.writer.message_count >= 2
            await runner._fetch_rank_once("thousand", capture_phase="live")
            await runner._fetch_rank_once("thousand", capture_phase="live")
            comp_dir = runner.writer.directory
            assert comp_dir is not None

            # 结束第 1 轮（模拟停机再续播）
            await mgr.shutdown()

            raw_dir = comp_dir / RAW_SUBDIR
            ws_001 = raw_dir / "ws_001.bin.gz"
            rt_001 = raw_dir / "rank_thousand_001.jsonl.gz"
            assert ws_001.is_file()
            assert rt_001.is_file()

            # 校验第 1 轮原始文件快照，用于核对第 2 轮续播绝不改写旧段
            ws_001_bytes = ws_001.read_bytes()
            rt_001_bytes = rt_001.read_bytes()

            ws_records = list(iter_raw_ws_records(ws_001))
            kinds = [r.kind for r in ws_records]
            assert RECORD_IM_FETCH in kinds and RECORD_WS_FRAME in kinds
            # 确认点赞帧在原始归档中完好留存，但业务 messages.jsonl 不含点赞
            assert any(b"raw-like-payload-7" in gzip.decompress(load_webcast_proto().PushFrame.FromString(r.payload).payload)
                       for r in ws_records if r.kind == RECORD_WS_FRAME)
            msg_lines = (comp_dir / MESSAGES_FILE).read_text(encoding="utf-8").splitlines()
            assert all("WebcastLikeMessage" not in ln for ln in msg_lines)

            # 校验千钻榜：3 次拉取里第 2 次同人改分被去重，业务历史和原始归档均恰好 2 条
            t_hist = (comp_dir / THOUSAND_HISTORY_FILE).read_text(encoding="utf-8").splitlines()
            t_raw = list(iter_raw_rank_records(rt_001))
            assert len(t_hist) == 2
            assert len(t_raw) == 2
            assert t_raw[0]["body"]["data"]["stalls"][0]["seats"][0]["user_info"]["user_id"] == "101"
            assert t_raw[1]["body"]["data"]["stalls"][0]["seats"][0]["user_info"]["user_id"] == "102"

            # 严禁任何 Cookie 或签名泄露到原始归档文件
            for p in raw_dir.glob("*.gz"):
                raw_text = gzip.decompress(p.read_bytes())
                assert b"SUPER_SECRET_COOKIE_TOKEN_XYZ" not in raw_text
                assert b"SECRET_TTWID" not in raw_text
                assert b"a_bogus" not in raw_text

            # 第 2 轮续播：必须新建 ws_002.bin.gz，且 ws_001.bin.gz 与 rank_thousand_001.jsonl.gz 逐字节不变
            mgr2 = CompanionManager(rt, transport=FakeTransport(), sign_ws=lambda r, u: "sig-test", poll_interval_sec=0.05)
            await mgr2.sync_once()
            runner2 = next(iter(mgr2._runners.values()))
            for _ in range(80):
                if runner2.writer.message_count >= 4:
                    break
                await asyncio.sleep(0.03)
            await mgr2.shutdown()
            assert (raw_dir / "ws_002.bin.gz").is_file()
            assert ws_001.read_bytes() == ws_001_bytes
            assert rt_001.read_bytes() == rt_001_bytes

            # 关闭 save_raw_archive 后第 3 轮不再生成 ws_003.bin.gz
            save_companion_config(
                data_dir,
                CompanionConfig(
                    thousand_interval_sec=15,
                    audience34_interval_sec=30,
                    http_min_interval_sec=0.5,
                    merge_grace_sec=0,
                    save_raw_archive=False,
                ),
            )
            mgr3 = CompanionManager(rt, transport=FakeTransport(), sign_ws=lambda r, u: "sig-test", poll_interval_sec=0.05)
            await mgr3.sync_once()
            runner3 = next(iter(mgr3._runners.values()))
            for _ in range(80):
                if runner3.writer.message_count >= 6:
                    break
                await asyncio.sleep(0.03)
            await mgr3.shutdown()
            assert not (raw_dir / "ws_003.bin.gz").exists()

        asyncio.run(_run())
    finally:
        store.close()


def test_raw_archive_degrades_gracefully_on_low_disk_space(tmp_path, monkeypatch):
    """T82 容错：录像盘剩余空间低于安全线时暂停原始报文写入，不阻断业务伴随写盘。"""
    import shutil
    from src.companion.raw_archive import RAW_SUBDIR, RECORD_WS_FRAME

    writer = CompanionArchiveWriter(
        recording_root=tmp_path,
        room_id="77002",
        session_key="room:77002",
        anchor_uid="9002",
        web_rid="222",
        nickname="盘满测试",
        formal_session_dir=tmp_path / "盘满测试" / "2026-12-19_1000_77002",
        started_at=1000.0,
    )
    monkeypatch.setattr(shutil, "disk_usage", lambda p: SimpleNamespace(free=1024))
    assert writer.append_messages([{"event_type": "chat", "received_at": 1001.0, "room_id": "77002", "content": "正常消息"}]) == 1
    assert writer.record_raw_ws(RECORD_WS_FRAME, b"raw-bytes", 1001.0) is False
    writer.close()
    assert (writer.directory / MESSAGES_FILE).is_file()
    assert not (writer.directory / RAW_SUBDIR).exists()


def test_annual_visitor_index_search_appearances_zero_read_sqlite_and_rebuild(tmp_path):
    """T95：自然年观众索引库跨年归并、曾用名检索、神秘人隔离、零 .read.sqlite3、删库自愈与本机重建。"""
    from datetime import datetime, timedelta, timezone
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from src.companion.visitor_index import (
        VISITOR_INDEX_SUBDIR,
        ingest_session,
        year_db_path,
    )
    from src.companion.visitors import VISITORS, book_path, remove_book
    from src.companion.visitor_archive import advance
    from src.orchestrator.companion_api import install_companion_api
    from src.orchestrator.companion_rooms_api import install_companion_rooms_api

    bj = timezone(timedelta(hours=8))
    ts_2025 = datetime(2025, 12, 31, 23, 30, 0, tzinfo=bj).timestamp()
    ts_2026_a = datetime(2026, 1, 1, 0, 10, 0, tzinfo=bj).timestamp()
    ts_2026_b = datetime(2026, 6, 10, 20, 0, 0, tzinfo=bj).timestamp()

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir()
    out_dir.mkdir()
    store = Store(data_dir / "state.sqlite3")
    try:
        tid_a = store.add_target("https://live.douyin.com/111111", now=ts_2025)
        tid_b = store.add_target("https://live.douyin.com/222222", now=ts_2025)
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname='主播甲', anchor_uid='9001' WHERE id=?", (tid_a,))
            db.execute("UPDATE targets SET nickname='主播乙', anchor_uid='9002' WHERE id=?", (tid_b,))

        def _make_sealed_room(tid, anchor_uid, anchor_nick, room_id, started_at, token, msgs, extra_visitor_lines=()):
            sdir = out_dir / anchor_nick / f"2026-01-01_0000_{room_id}"
            writer = CompanionArchiveWriter(
                recording_root=out_dir,
                room_id=room_id,
                session_key=f"room:{room_id}",
                anchor_uid=anchor_uid,
                web_rid=room_id,
                nickname=anchor_nick,
                formal_session_dir=sdir,
                started_at=started_at,
                raw_enabled=lambda: False,
            )
            writer.append_messages(msgs)
            info = advance(writer.directory, data_dir, token, anchor_uid, room_id, final=True)
            if extra_visitor_lines:
                with (writer.directory / VISITORS).open("ab") as fh:
                    for line in extra_visitor_lines:
                        fh.write((json.dumps(line, ensure_ascii=False) + "\n").encode("utf-8"))
                st = (writer.directory / VISITORS).stat()
                info["visitor_stamp"] = [st.st_ino, st.st_size, st.st_mtime_ns]
                info["visitor_count"] = info["visitor_count"] + len(extra_visitor_lines)
            writer.extra_meta.update(info)
            writer.write_meta(state="finished", ended_at=started_at + 600)
            writer.close()
            # 模拟封口后清理可重建的单场工作库
            remove_book(book_path(data_dir, token))
            with store.transaction() as db:
                db.execute(
                    """INSERT INTO companion_sessions
                       (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                        message_count, started_at, updated_at)
                       VALUES (?,?,?,?,?,'finished',?,?,?,?)""",
                    (tid, f"room:{room_id}", room_id, anchor_uid, room_id, str(writer.directory),
                     len(msgs), started_at, started_at + 600),
                )
            ingest_session(
                data_dir,
                target_id=tid,
                room_id=room_id,
                anchor_uid=anchor_uid,
                anchor_nickname=anchor_nick,
                session_started_at=started_at,
                visitor_generation=token,
                visitors_path=writer.directory / VISITORS,
            )
            return writer.directory

        def _chat(room_id, ts, *, uid=None, sec_uid=None, wuid=None, nick="观众", pay=None, fans=None, hidden=False, mystery=None):
            sender = {"uid": uid, "sec_uid": sec_uid, "webcast_uid": wuid, "nickname": nick}
            if pay is not None:
                sender["pay_grade_level"] = pay
            if fans is not None:
                sender["fans_club_level"] = fans
            if hidden:
                sender["hidden"] = True
            if mystery is not None:
                sender["mystery_man"] = mystery
            return {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": str(int(ts * 1000)),
                "room_id": room_id,
                "received_at": ts,
                "sender": sender,
                "content": f"hello {nick}",
                "detail": {},
            }

        # 场次 1（2025 北京时间）：观众 1001 叫“老名字”；另有纯神秘人（无 uid/sec_uid）
        dir_2025 = _make_sealed_room(
            tid_a, "9001", "主播甲", "r2025", ts_2025, "a" * 32,
            [
                _chat("r2025", ts_2025 + 10, uid="1001", sec_uid="sec_u1", wuid="w1", nick="老名字", pay=20, fans=5),
                _chat("r2025", ts_2025 + 20, uid="1002", sec_uid="sec_u2", wuid="w2", nick="神秘人六阶", hidden=True, mystery=2),
            ],
            extra_visitor_lines=[
                {"version": 1, "uid": None, "sec_uid": None, "webcast_uid": "w_pure_myst_1",
                 "display_name": "神秘人三阶", "nickname": None, "hidden": True, "mystery_man": 2},
            ],
        )
        # 场次 2（2026 北京时间）：观众 1001 改名“新名字”，财富升到 25；同场也出现纯神秘人
        dir_2026a = _make_sealed_room(
            tid_a, "9001", "主播甲", "r2026a", ts_2026_a, "b" * 32,
            [
                _chat("r2026a", ts_2026_a + 10, uid="1001", sec_uid="sec_u1", wuid="w3", nick="新名字", pay=25, fans=10),
                _chat("r2026a", ts_2026_a + 20, uid="3003", nick="一次性路人", pay=8),
            ],
            extra_visitor_lines=[
                {"version": 1, "uid": None, "sec_uid": None, "webcast_uid": "w_pure_myst_2",
                 "display_name": "神秘人三阶", "nickname": None, "hidden": True, "mystery_man": 2},
            ],
        )
        # 场次 3（2026 主播乙）：观众 1001 仅携带 sec_uid="sec_u1" 仍应归并到同一人
        dir_2026b = _make_sealed_room(
            tid_b, "9002", "主播乙", "r2026b", ts_2026_b, "c" * 32,
            [
                _chat("r2026b", ts_2026_b + 10, uid=None, sec_uid="sec_u1", wuid="w4", nick="新名字", pay=22, fans=3),
            ],
        )

        assert year_db_path(data_dir, 2025, tid_a).is_file()
        assert year_db_path(data_dir, 2026, tid_a).is_file()
        assert year_db_path(data_dir, 2026, tid_b).is_file()

        app = FastAPI()
        config = SimpleNamespace(data_dir=data_dir, output_dir=out_dir)
        runtime = SimpleNamespace(store=store, config=config)
        app.state.runtime = runtime
        mgr = CompanionManager(runtime)
        install_companion_rooms_api(app, runtime)
        install_companion_api(app, config, mgr)

        client = TestClient(app, client=("192.168.1.9", 50000))
        local_client = TestClient(app, client=("127.0.0.1", 50000))

        # 1. 局域网只读：按曾用名跨年检索，应命中并归并 3 场
        r_search = client.get("/api/companion/visitors/search", params={"q": "老名字"}, headers={"host": "192.168.1.9:8000"})
        assert r_search.status_code == 200
        body = r_search.json()
        assert body["available_years"] == [2026, 2025]
        assert body["total"] == 1
        person = body["items"][0]
        assert person["uid"] == "1001"
        assert person["sec_uid"] == "sec_u1"
        assert person["latest_nickname"] == "新名字"
        assert "老名字" in person["aliases"]
        assert person["session_count"] == 3
        assert person["pay_grade_level"] == 25

        # 按年份 / 主播筛选
        r_2025 = client.get("/api/companion/visitors/search", params={"q": "老名字", "year": 2025})
        assert r_2025.json()["items"][0]["session_count"] == 1
        r_b = client.get("/api/companion/visitors/search", params={"q": "新名字", "target_id": tid_b})
        assert r_b.json()["items"][0]["session_count"] == 1

        # 神秘人代称不得进入别名或被纯神秘人污染跨场检索
        r_myst = client.get("/api/companion/visitors/search", params={"q": "神秘人"})
        assert r_myst.status_code == 200
        assert r_myst.json()["total"] == 0

        # 2. 查 TA 历史出场列表（倒序 3 场，带主播名和可跳转的 user_key）
        r_app = client.get("/api/companion/visitors/appearances", params={"user_key": "uid:1001"})
        assert r_app.status_code == 200
        app_data = r_app.json()
        assert app_data["total"] == 3
        assert [it["room_id"] for it in app_data["items"]] == ["r2026b", "r2026a", "r2025"]
        assert app_data["items"][0]["anchor_nickname"] == "主播乙"
        assert app_data["items"][2]["nickname"] == "老名字"
        assert app_data["profile"]["session_count"] == 3

        # 3. 历史单场读路径直接读年库：零 .read.sqlite3 生成，且单场仍能看到纯神秘人
        r_vis = client.get(f"/api/companion/rooms/{tid_a}/r2025/visitors")
        assert r_vis.status_code == 200
        assert r_vis.json()["total"] == 3
        assert any(it["display_name"] == "神秘人三阶" for it in r_vis.json()["items"])
        r_msgs = client.get(f"/api/companion/rooms/{tid_a}/r2025/messages")
        assert r_msgs.status_code == 200 and r_msgs.json()["total"] == 2
        assert not list(data_dir.rglob("*.read.sqlite3"))

        # 4. 年库文件被删后：单场访问惰性自愈，依然零 .read.sqlite3
        remove_book(year_db_path(data_dir, 2026, tid_a))
        assert not year_db_path(data_dir, 2026, tid_a).exists()
        r_heal = client.get(f"/api/companion/rooms/{tid_a}/r2026a/visitors")
        assert r_heal.status_code == 200 and r_heal.json()["total"] == 3
        assert year_db_path(data_dir, 2026, tid_a).is_file()
        assert not list(data_dir.rglob("*.read.sqlite3"))

        # 5. 本机重建年库接口：非本机拒绝 403，本机可重建指定年份
        r_remote = client.post(
            "/api/local/companion/visitor-index/rebuild",
            json={"year": 2026},
            headers={"host": "192.168.1.9:8000", "origin": "http://192.168.1.9:8000"},
        )
        assert r_remote.status_code == 403
        remove_book(year_db_path(data_dir, 2026, tid_a))
        remove_book(year_db_path(data_dir, 2026, tid_b))
        r_local = local_client.post(
            "/api/local/companion/visitor-index/rebuild",
            json={"year": 2026},
            headers={"host": "127.0.0.1:8000", "origin": "http://127.0.0.1:8000"},
        )
        assert r_local.status_code == 200
        assert r_local.json()["rebuilt_sessions"] == 2
        assert client.get("/api/companion/visitors/appearances", params={"user_key": "uid:1001"}).json()["total"] == 3

        # 6. 同场复播重封口幂等覆写：移除“一次性路人”后，孤儿 person 应清理干净
        (dir_2026a / VISITORS).write_text(
            json.dumps({"version": 1, "uid": "1001", "sec_uid": "sec_u1", "display_name": "再次改名", "nickname": "再次改名", "pay_grade_level": 30}, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        ingest_session(
            data_dir,
            target_id=tid_a,
            room_id="r2026a",
            anchor_uid="9001",
            anchor_nickname="主播甲",
            session_started_at=ts_2026_a,
            visitor_generation="d" * 32,
            visitors_path=dir_2026a / VISITORS,
        )
        assert client.get("/api/companion/visitors/search", params={"q": "一次性路人"}).json()["total"] == 0
        updated = client.get("/api/companion/visitors/search", params={"q": "再次改名"}).json()["items"][0]
        assert updated["session_count"] == 3 and updated["pay_grade_level"] == 30
    finally:
        store.close()


def test_t87_seed_skips_sealed_terminal_sessions_and_reuses_message_count(tmp_path, monkeypatch):
    """T87：开机巡检不把已封口 finished/stopped 历史场塞进队列，且印记一致时免全量扫行。"""
    from src.companion import archive_repair, manager as mgr_mod
    from src.companion.archive_writer import META_FILE
    from src.companion.visitor_archive import stamp

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir()
    out_dir.mkdir()
    store = Store(data_dir / "state.sqlite3")
    try:
        tid = store.add_target("https://live.douyin.com/555", now=1000.0)
        dirs = {}
        for rid, state in (("r_fin", "finished"), ("r_stop", "stopped"), ("r_crash", "collecting"), ("r_work", "finished")):
            d = out_dir / "主播" / f"2026-12-19_0000_{rid}" / COMPANION_SUBDIR
            d.mkdir(parents=True)
            msg_path = d / MESSAGES_FILE
            msg_path.write_text(
                json.dumps({"event_type": "chat", "received_at": 1001.0, "room_id": rid, "content": "hi"}) + "\n",
                encoding="utf-8",
            )
            (d / "visitors.jsonl").touch()
            meta = {
                "room_id": rid, "anchor_uid": "9001", "session_key": f"room:{rid}", "state": state,
                "message_count": 1, "segments": [], "visitor_generation": "a" * 32,
                "visitors_sealed": True, "visitor_sources": {MESSAGES_FILE: stamp(msg_path)},
            }
            (d / META_FILE).write_text(json.dumps(meta), encoding="utf-8")
            dirs[rid] = d
            with store.transaction() as db:
                db.execute(
                    "INSERT INTO session_room_bindings VALUES(?,?,?,?,?,1,1)",
                    (str(out_dir), "9001", rid, str(d.parent), f"room:{rid}"),
                )
                db.execute(
                    """INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,directory,message_count,updated_at)
                       VALUES(?,?,?,?,?,?,1,1005)""",
                    (tid, f"room:{rid}", rid, "9001", state, str(d)),
                )
        with store.transaction() as db:
            db.execute("INSERT INTO companion_visitor_work VALUES(?,?,?,0)", (tid, "r_work", "a" * 32))
            archive_repair.seed(db)

        seeded = {r["room_id"] for r in store.rows("SELECT room_id FROM companion_refresh")}
        assert seeded == {"r_crash", "r_work"}

        # 当 messages.jsonl 印记与 meta["visitor_sources"] 一致且 message_count > 0 时，_repair_archive 免扫行
        with store.transaction() as db:
            db.execute("INSERT OR REPLACE INTO companion_refresh VALUES(?,?,1,0)", (tid, "r_fin"))
        count_calls = []
        monkeypatch.setattr(mgr_mod, "count_messages", lambda p: count_calls.append(p) or 1)
        rt = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir))
        mgr = CompanionManager(rt)
        mgr._history_started = True
        mgr._refresh_archives(set())
        assert count_calls == []
    finally:
        store.close()


def test_t87_workbook_connection_reuse_skip_latest_and_meta_fsync_cadence(tmp_path, monkeypatch):
    """T87：游客工作库单连接复用、有历史榜跳过 latest.json、直播期 meta.json 降频免 fsync。"""
    import os
    from src.companion import archive_writer as aw_mod, visitor_archive as va_mod
    from src.companion.archive_writer import META_FILE, THOUSAND_HISTORY_FILE, THOUSAND_LATEST_FILE
    from src.companion.manager import _SessionRunner, ActiveSessionTarget
    from src.companion.visitor_archive import VisitorWorkbook, advance

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir()
    out_dir.mkdir()
    token = "e" * 32
    sdir = out_dir / "主播" / "2026-12-19_1000_r87"
    writer = CompanionArchiveWriter(
        recording_root=out_dir, room_id="r87", session_key="room:r87", anchor_uid="9001",
        web_rid="r87", nickname="主播", formal_session_dir=sdir, started_at=1000.0, raw_enabled=lambda: False,
    )
    writer.record_rank(
        parse_thousand_rank(
            json.dumps({"status_code": 0, "data": {"stalls": [{"online": True, "seats": [{"rank": "1", "score": "10", "user_info": {"user_id": "101", "nick_name": "甲"}}]}]}}).encode(),
            observed_at=1001.0,
        )
    )

    connect_calls = []
    orig_connect = va_mod.connect
    monkeypatch.setattr(va_mod, "connect", lambda *a, **kw: connect_calls.append(1) or orig_connect(*a, **kw))

    latest_opens = []
    orig_open = Path.open
    def track_open(self, *args, **kwargs):
        if self.name == THOUSAND_LATEST_FILE:
            latest_opens.append(self.name)
        return orig_open(self, *args, **kwargs)
    monkeypatch.setattr(Path, "open", track_open)

    wb = VisitorWorkbook(data_dir, token)
    try:
        for i in range(3):
            writer.append_messages([
                {"schema_version": 1, "event_type": "chat", "room_id": "r87", "received_at": 1002.0 + i,
                 "sender": {"uid": str(200 + i), "nickname": f"观众{i}"}, "content": "hi", "detail": {}}
            ])
            advance(writer.directory, data_dir, token, "9001", "r87", final=False, single=True, workbook=wb)
        assert len(connect_calls) == 1
        assert (writer.directory / THOUSAND_HISTORY_FILE).is_file()
        assert latest_opens == []
    finally:
        wb.close()
        writer.close()

    # 直播期常规 meta.json 写入跳过 fsync，且 60s 内同状态不重复改写 meta.json；状态切换或封口强刷 fsync
    store = Store(data_dir / "state.sqlite3")
    try:
        tid = store.add_target("https://live.douyin.com/8787", now=1000.0)
        now = [1000.0]
        rt = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir))
        mgr = CompanionManager(rt, clock=lambda: now[0])
        spec = ActiveSessionTarget(tid, "room:r87b", "r87b", "9001", "8787", "主播", out_dir)
        runner = _SessionRunner(mgr, spec)
        runner.state = "collecting"
        runner.writer.append_messages([{"event_type": "chat", "room_id": "r87b", "received_at": 1001.0, "sender": {"uid": "10", "nickname": "甲"}, "content": "a"}])

        fsyncs = []
        orig_fsync = os.fsync
        monkeypatch.setattr(aw_mod.os, "fsync", lambda fd: fsyncs.append(fd) or orig_fsync(fd))

        # 首次写入状态变更 -> 刷盘且 fsync
        runner._persist_summary()
        first_fsyncs = len(fsyncs)
        assert first_fsyncs >= 1
        meta_path = runner.writer.directory / META_FILE
        meta_mtime_1 = meta_path.stat().st_mtime_ns

        # 15s 后新增消息但状态未变 -> 更新 DB，不写 meta.json 也不 fsync
        now[0] += 15.0
        runner.writer.append_messages([{"event_type": "chat", "room_id": "r87b", "received_at": 1016.0, "sender": {"uid": "11", "nickname": "乙"}, "content": "b"}])
        runner._persist_summary()
        assert store.row("SELECT message_count FROM companion_sessions WHERE room_id='r87b'")["message_count"] == 2
        assert meta_path.stat().st_mtime_ns == meta_mtime_1
        assert len(fsyncs) == first_fsyncs

        # 65s 后常规快照落盘 meta.json，但跳过 fsync
        now[0] += 50.0
        runner._persist_summary()
        assert json.loads(meta_path.read_text(encoding="utf-8"))["message_count"] == 2
        assert len(fsyncs) == first_fsyncs

        # 封口 -> 强刷 fsync
        runner.state = "finished"
        runner._persist_summary(ended_at=now[0] + 1.0)
        assert len(fsyncs) > first_fsyncs
        runner.close_resources()
    finally:
        store.close()


def test_t93_cred_cache_quickjs_reuse_rank_single_open_and_reader_optimizations(tmp_path, monkeypatch):
    """T93：凭据印记缓存、QuickJS 上下文复用、榜单单句柄读、stopped 免扫盘、先分页再聚合与冷置 live 槽淘汰。"""
    import quickjs
    from src.companion import protocol as proto_mod, reader as reader_mod
    from src.companion.reader import CompanionRoomReader

    # 1) CredentialStore.load_active() 印记缓存（含 external_yaml 外部文件）
    ext_yaml = tmp_path / "ext_cred.yaml"
    ext_yaml.write_text("cookie: sessionid=v1; ttwid=t1\n", encoding="utf-8")
    cs = CredentialStore(tmp_path)
    cs.save_verified(
        mode="external_yaml", cookie=None, source_path=str(ext_yaml),
        account=VerifiedAccount("100", "sec100", "采集号"),
    )
    yaml_reads = []
    from src.companion import credentials as cred_mod
    orig_extract = cred_mod.extract_cookie_from_yaml
    monkeypatch.setattr(cred_mod, "extract_cookie_from_yaml", lambda p: yaml_reads.append(p) or orig_extract(p))

    c1 = cs.load_active()
    c2 = cs.load_active()
    assert c1 is not None and c2 is not None and c1.cookie == "sessionid=v1; ttwid=t1"
    assert len(yaml_reads) == 1
    # 外部文件更新后，印记变化立刻穿透刷新
    ext_yaml.write_text("cookie: sessionid=v2_updated; ttwid=t2\n", encoding="utf-8")
    c3 = cs.load_active()
    assert c3 is not None and c3.cookie == "sessionid=v2_updated; ttwid=t2"
    assert len(yaml_reads) == 2

    # 2) QuickJS 上下文复用：连续两次签名仅新建一次 Context
    proto_mod._reset_signature_context_for_test()
    ctx_inits = []
    orig_ctx = quickjs.Context
    def counted_ctx(*a, **kw):
        ctx_inits.append(1)
        return orig_ctx(*a, **kw)
    monkeypatch.setattr(quickjs, "Context", counted_ctx)
    sig1 = proto_mod.websocket_signature("77001", "8888")
    sig2 = proto_mod.websocket_signature("77002", "8888")
    assert sig1 and sig2 and len(ctx_inits) == 1

    # 3) _RankIndex._update() 对 20 个榜单版本仅打开一次 history.jsonl
    rdir = tmp_path / "rank_room"
    rdir.mkdir()
    hist_path = rdir / THOUSAND_HISTORY_FILE
    with hist_path.open("w", encoding="utf-8") as fh:
        for seq in range(1, 21):
            snap = {
                "change_seq": seq, "observed_at": 1000.0 + seq, "observed_at_bj": "2026-12-19T10:00:00+08:00",
                "capture_phase": "live",
                "entries": [{"rank": "1", "uid": str(100 + seq), "webcast_uid": f"w{seq}", "nickname": f"人{seq}", "score": str(seq)}],
            }
            fh.write(json.dumps(snap, ensure_ascii=False) + "\n")
    hist_opens = []
    orig_open = Path.open
    def track_hist_open(self, *a, **kw):
        if self == hist_path:
            hist_opens.append(1)
        return orig_open(self, *a, **kw)
    monkeypatch.setattr(Path, "open", track_hist_open)
    cache = reader_mod._ParsedRoomCache(rdir)
    ridx = reader_mod._RankIndex(rdir, "thousand")
    snap = ridx.read(cache, {})
    assert snap is not None and snap["change_seq"] == 20 and len(ridx.timeline) == 20
    assert len(hist_opens) == 1

    # 4) Reader list_rooms(): stopped 免扫盘 + 先分页再聚合 + 冷置 live 槽可淘汰
    data_dir = tmp_path / "rdata"
    out_dir = tmp_path / "rmedia"
    data_dir.mkdir()
    out_dir.mkdir()
    store = Store(data_dir / "state.sqlite3")
    try:
        tid = store.add_target("https://live.douyin.com/9393", now=1000.0)
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname='性能主播', anchor_uid='9393' WHERE id=?", (tid,))
            for i in range(15):
                rid = f"r93_{i:02d}"
                d = out_dir / "性能主播" / f"2026-12-19_00{i:02d}_{rid}" / COMPANION_SUBDIR
                d.mkdir(parents=True)
                (d / "meta.json").write_text(json.dumps({"room_id": rid, "anchor_uid": "9393", "session_key": f"room:{rid}", "state": "stopped"}), encoding="utf-8")
                db.execute(
                    """INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,directory,message_count,started_at,updated_at)
                       VALUES(?,?,?,'9393','stopped',?,5,?,?)""",
                    (tid, f"room:{rid}", rid, str(d), 2000.0 + i * 10, 2005.0 + i * 10),
                )
        now = [5000.0]
        rt = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir))
        reader = CompanionRoomReader(rt, max_cached_rooms=2, clock=lambda: now[0])

        agg_batch_sizes = []
        orig_agg = reader._aggregate_rooms_local
        monkeypatch.setattr(reader, "_aggregate_rooms_local", lambda db, keys: agg_batch_sizes.append(len(keys)) or orig_agg(db, keys))
        stat_hits = []
        orig_stat = Path.stat
        monkeypatch.setattr(Path, "stat", lambda self, *a, **kw: (stat_hits.append(self) if COMPANION_SUBDIR in self.parts else None) or orig_stat(self, *a, **kw))

        page = reader.list_rooms(target_id=tid, limit=5, offset=0)
        assert page["total"] == 15 and len(page["items"]) == 5
        assert stat_hits == []
        assert agg_batch_sizes == [5]

        # 槽位上限=2，全被 live 占满，推进 65 秒后冷置 live 槽（busy==0）可被淘汰而不抛 503
        d1 = out_dir / "性能主播" / "2026-12-19_0000_r93_00" / COMPANION_SUBDIR
        d2 = out_dir / "性能主播" / "2026-12-19_0001_r93_01" / COMPANION_SUBDIR
        d3 = out_dir / "性能主播" / "2026-12-19_0002_r93_02" / COMPANION_SUBDIR
        reader._request.pinned = []
        e1 = reader._get_room_cache_slot(tid, "r93_00", d1, live=True)
        e1.busy = 0
        e2 = reader._get_room_cache_slot(tid, "r93_01", d2, live=True)
        e2.busy = 0
        now[0] += 65.0
        reader._request.pinned = []
        e3 = reader._get_room_cache_slot(tid, "r93_02", d3, live=True)
        assert e3 is not None and len(reader._cache) == 2
        assert (tid, "r93_02") in reader._cache
    finally:
        store.close()


def test_review_regressions_workbook_cross_thread_and_visitor_index_edge_cases(tmp_path):
    """回归覆盖双轴审查发现的 3 处边界：VisitorWorkbook 跨线程复用与关闭、缺失原档不误报可用、跨年串联同年分片完整归并。"""
    import threading
    from datetime import datetime, timezone, timedelta
    from src.companion.visitor_archive import VisitorWorkbook, advance
    from src.companion.visitor_index import (
        ensure_session_indexed,
        ingest_session,
        list_visitor_appearances,
    )
    from src.companion.visitors import VISITORS

    # 1. VisitorWorkbook 在工作线程 A 打开，工作线程 B 复用推进，主线程关闭，不得报 SQLite 跨线程错误或泄漏句柄
    data_dir = tmp_path / "data"
    comp_dir = tmp_path / "room" / COMPANION_SUBDIR
    data_dir.mkdir()
    comp_dir.mkdir(parents=True)
    msg_path = comp_dir / MESSAGES_FILE
    msg_path.write_text(
        json.dumps({"event_type": "chat", "received_at": 1001.0, "room_id": "r1",
                    "sender": {"uid": "101", "nickname": "跨线程甲", "display_name": "跨线程甲"}}) + "\n",
        encoding="utf-8",
    )
    token = "f" * 32
    wb = VisitorWorkbook(data_dir, token)
    errors: list[BaseException] = []

    def _run_in_thread(fn):
        def _target():
            try:
                fn()
            except BaseException as exc:
                errors.append(exc)
        t = threading.Thread(target=_target)
        t.start()
        t.join()

    _run_in_thread(lambda: advance(comp_dir, data_dir, token, "9001", "r1", final=False, workbook=wb))
    assert not errors
    with msg_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"event_type": "chat", "received_at": 1002.0, "room_id": "r1",
                             "sender": {"uid": "102", "nickname": "跨线程乙", "display_name": "跨线程乙"}}) + "\n")
    _run_in_thread(lambda: advance(comp_dir, data_dir, token, "9001", "r1", final=False, workbook=wb))
    assert not errors
    wb.close()
    assert wb._conn is None
    # 确认句柄已关闭，Windows 上可立即删除工作库文件
    wb.path.unlink()

    # 2. ensure_session_indexed：该年库虽已存在但本场未入库且缺少 visitors.jsonl 时，必须返回 None（不可误报可用）
    bj = timezone(timedelta(hours=8))
    ts_2025_1 = datetime(2025, 5, 1, 20, 0, tzinfo=bj).timestamp()
    ts_2025_2 = datetime(2025, 8, 1, 20, 0, tzinfo=bj).timestamp()
    ts_2026 = datetime(2026, 2, 1, 20, 0, tzinfo=bj).timestamp()

    v1 = tmp_path / "v2025_1.jsonl"
    v1.write_text(json.dumps({"uid": "5001", "display_name": "旧名A", "nickname": "旧名A", "pay_grade_level": 12}) + "\n", encoding="utf-8")
    ingest_session(data_dir, target_id="t1", room_id="r25_1", anchor_uid="9001", anchor_nickname="主播",
                   session_started_at=ts_2025_1, visitor_generation="1" * 32, visitors_path=v1)

    missing_res = ensure_session_indexed(
        data_dir, target_id="t1", room_id="r25_missing", anchor_uid="9001", anchor_nickname="主播",
        session_started_at=ts_2025_1, visitor_generation="9" * 32, visitors_path=tmp_path / "does_not_exist.jsonl",
    )
    assert missing_res is None

    # 3. 2025 年同人因两场各只带 uid 或 sec_uid 形成两个独立 person 行，2026 年双键串联；
    # 查 appearances（含按 year=2025 筛选）时 profile 应合并两者，不丢 sec_uid、最新昵称或更高财富等级
    v2 = tmp_path / "v2025_2.jsonl"
    v2.write_text(json.dumps({"sec_uid": "sec_5001", "display_name": "旧名B", "nickname": "旧名B", "pay_grade_level": 28}) + "\n", encoding="utf-8")
    ingest_session(data_dir, target_id="t1", room_id="r25_2", anchor_uid="9001", anchor_nickname="主播",
                   session_started_at=ts_2025_2, visitor_generation="2" * 32, visitors_path=v2)

    v3 = tmp_path / "v2026.jsonl"
    v3.write_text(json.dumps({"uid": "5001", "sec_uid": "sec_5001", "display_name": "新名C", "nickname": "新名C", "pay_grade_level": 20}) + "\n", encoding="utf-8")
    ingest_session(data_dir, target_id="t1", room_id="r26_1", anchor_uid="9001", anchor_nickname="主播",
                   session_started_at=ts_2026, visitor_generation="3" * 32, visitors_path=v3)

    app_all = list_visitor_appearances(data_dir, user_key="uid:5001")
    assert app_all["total"] == 3
    assert app_all["profile"]["uid"] == "5001"
    assert app_all["profile"]["sec_uid"] == "sec_5001"
    assert app_all["profile"]["pay_grade_level"] == 28
    assert app_all["profile"]["latest_nickname"] == "新名C"
    assert set(app_all["profile"]["aliases"]) == {"旧名A", "旧名B"}

    app_2025 = list_visitor_appearances(data_dir, user_key="uid:5001", year=2025)
    assert app_2025["total"] == 2
    assert app_2025["profile"]["uid"] == "5001"
    assert app_2025["profile"]["sec_uid"] == "sec_5001"
    assert app_2025["profile"]["pay_grade_level"] == 28
    assert app_2025["profile"]["latest_nickname"] == "旧名B"


def test_t114_annual_visitor_index_isolates_explicit_mystery_and_anonymous_aliases(tmp_path):
    """T114：自然年索引拦截任意前缀 mystery_man=2 / is_anonymous=True 马甲，同时保留穿脱真名与 rank_hidden 明文。"""
    from datetime import datetime, timedelta, timezone
    from src.companion.visitor_index import ingest_session, list_visitor_appearances, search_visitors

    bj = timezone(timedelta(hours=8))
    ts = datetime(2026, 12, 21, 20, 0, tzinfo=bj).timestamp()
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    vpath = tmp_path / "visitors.jsonl"
    rows = [
        # 1. 即使旧档/手工行把任意前缀神秘马甲误塞入 nickname，年库仍以 mystery_man=2 拦截不入真名与别名
        {"version": 1, "uid": "7001", "sec_uid": "sec7001", "display_name": "奇特马甲", "nickname": "奇特马甲", "mystery_man": 2, "hidden": True},
        # 2. is_anonymous=True 同样拦截
        {"version": 1, "uid": "7002", "sec_uid": "sec7002", "display_name": "匿名风筝", "nickname": "匿名风筝", "mystery_man": 1, "is_anonymous": True, "hidden": True},
        # 3. 本场先实名后穿神秘人皮肤：display_name 与已核实 nickname 不同，年库保留真实 nickname 且不存马甲为别名
        {"version": 1, "uid": "7003", "sec_uid": "sec7003", "display_name": "穿皮神秘甲", "nickname": "老王真名", "mystery_man": 2, "hidden": True},
        # 4. 仅 rank_hidden=True 的非神秘人明文观众照常入真名索引
        {"version": 1, "uid": "7004", "sec_uid": "sec7004", "display_name": "明文榜隐", "nickname": "明文榜隐", "mystery_man": 1, "is_anonymous": False, "rank_hidden": True, "hidden": True},
        # 5. 本场真实默认 dou+数字 昵称后穿占位神秘皮：年库保留已分离的真实 dou+数字 昵称
        {"version": 1, "uid": "7005", "sec_uid": "sec7005", "display_name": "奇特甲", "nickname": "dou9876543", "mystery_man": 2, "id_placeholder": True, "hidden": True},
    ]
    vpath.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n", encoding="utf-8")
    ingest_session(
        data_dir,
        target_id="t1",
        room_id="r_t114",
        anchor_uid="9001",
        anchor_nickname="主播",
        session_started_at=ts,
        visitor_generation="e" * 32,
        visitors_path=vpath,
    )

    assert search_visitors(data_dir, q="奇特马甲")["total"] == 0
    assert search_visitors(data_dir, q="匿名风筝")["total"] == 0
    assert search_visitors(data_dir, q="穿皮神秘甲")["total"] == 0

    hit_real = search_visitors(data_dir, q="老王真名")
    assert hit_real["total"] == 1 and hit_real["items"][0]["uid"] == "7003"
    assert hit_real["items"][0]["latest_nickname"] == "老王真名"
    assert hit_real["items"][0]["aliases"] == []

    hit_hidden = search_visitors(data_dir, q="明文榜隐")
    assert hit_hidden["total"] == 1 and hit_hidden["items"][0]["uid"] == "7004"

    hit_dou_real = search_visitors(data_dir, q="dou9876543")
    assert hit_dou_real["total"] == 1 and hit_dou_real["items"][0]["uid"] == "7005"

    app_myst = list_visitor_appearances(data_dir, user_key="uid:7001")
    assert app_myst["total"] == 1 and app_myst["profile"]["latest_nickname"] is None
    assert app_myst["items"][0]["display_name"] == "奇特马甲" and app_myst["items"][0]["nickname"] is None


