"""房间数据可视化读模型与 HTTP 接口端到端测试（真实 SQLite + 真实磁盘伴随档案）。"""

from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from console_helpers import TestRuntime, observe_room
from src.companion.archive_writer import CompanionArchiveWriter
from src.companion.credentials import CredentialStore, VerifiedAccount
from src.companion.parser import ParsedRank
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store


def _setup_app(tmp_path: Path):
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    cfg = ServerConfig(data_dir=data_dir, output_dir=media_dir, instances=[0])
    app = create_app(cfg, runtime=runtime)
    return store, media_dir, TestClient(app)


def _add_live_target(store: Store, raw: str, web_rid: str, anchor_uid: str, nickname: str, room_id: str, now: float, *, live: bool = True) -> str:
    tid = store.add_target(raw, auto_record=True, now=now)
    with store.transaction() as db:
        db.execute(
            "INSERT INTO companion_settings(target_id, enabled, updated_at) VALUES (?,?,?) "
            "ON CONFLICT(target_id) DO UPDATE SET enabled=1, updated_at=excluded.updated_at",
            (tid, 1, now),
        )
    status = RoomStatus.LIVE if live else RoomStatus.ENDED
    observe_room(
        store,
        tid,
        ResolvedRoom(
            web_rid=web_rid,
            room_id=room_id if live else None,
            anchor_uid=anchor_uid,
            nickname=nickname,
            status=status,
            title=f"{nickname}的直播间",
        ),
        now,
    )
    return tid


def test_rooms_list_merges_same_room_id_and_orders_live_first(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t1 = _add_live_target(store, "https://live.douyin.com/111", "111", "u1", "在播主播", "7001", 1765400100.0, live=True)
        t2 = _add_live_target(store, "https://live.douyin.com/222", "222", "u2", "历史主播", "7002", 1765400000.0, live=False)

        # t1：正在播，暂存目录
        w1 = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7001",
            session_key="room:7001",
            anchor_uid="u1",
            web_rid="111",
            nickname="在播主播",
            started_at=1765400100.0,
        )
        w1.append_messages([
            {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": "1",
                "room_id": "7001",
                "platform_time": 1765400110000,
                "platform_time_unit": "ms",
                "received_at": 1765400110.0,
                "received_at_bj": "2025-12-11T05:15:10.000+08:00",
                "sender": {"uid": "101", "sec_uid": None, "webcast_uid": None, "nickname": "小王", "desensitized_nickname": None, "mystery_man": None},
                "recipient": None,
                "content": "开播啦",
                "detail": {},
            }
        ])
        w1.write_meta(state="collecting")

        # t2：同 room_id 产生两条 session_key（模拟超期复播），共用同一正式场次目录
        formal_dir = media_dir / "历史主播" / "2026-12-11_1900_7002"
        w2 = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7002",
            session_key="room:7002",
            anchor_uid="u2",
            web_rid="222",
            nickname="历史主播",
            formal_session_dir=formal_dir,
            started_at=1765390000.0,
        )
        w2.write_meta(state="finished", ended_at=1765393600.0)

        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (t1, "room:7001", "7001", "u1", "111", "collecting", str(w1.directory), 1, None, 0, None, 0, 0, 1765400120.0),
            )
            # t2 第一段
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (t2, "room:7002", "7002", "u2", "222", "finished", str(w2.directory), 20, 1765393500.0, 2, 1765393550.0, 4, 0, 1765393600.0),
            )
            # t2 超期复播第二段，指向同一伴随目录
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (t2, "room:7002:abcd", "7002", "u2", "222", "finished", str(w2.directory), 35, 1765395500.0, 3, 1765395550.0, 6, 1, 1765395600.0),
            )

        res = client.get("/api/companion/rooms")
        assert res.status_code == 200
        body = res.json()
        assert body["total"] == 2
        assert len(body["items"]) == 2
        # 在播场次置顶
        first, second = body["items"]
        assert first["target_id"] == t1
        assert first["room_id"] == "7001"
        assert first["is_live"] is True
        assert first["state"] == "collecting"
        assert first["has_directory"] is True

        # 超期复播同 room_id 合并为一条，取最新计数与汇总状态
        assert second["target_id"] == t2
        assert second["room_id"] == "7002"
        assert second["is_live"] is False
        assert second["message_count"] == 35
        assert second["thousand_changes"] == 3
        assert second["audience34_changes"] == 6
        assert second["gap_count"] == 1

        # 筛选 live_only 与 target_id 与关键词
        assert client.get("/api/companion/rooms?live_only=true").json()["total"] == 1
        assert client.get(f"/api/companion/rooms?target_id={t2}").json()["total"] == 1
        assert client.get("/api/companion/rooms?q=7002").json()["total"] == 1
    finally:
        store.close()


def _msg(event_type: str, ts: float, *, uid: str | None = None, nick: str | None = None, content: str | None = None, detail: dict | None = None, room_id: str = "7100") -> dict:
    sender = (
        {"uid": uid, "sec_uid": None, "webcast_uid": None, "nickname": nick, "desensitized_nickname": None, "mystery_man": None}
        if (uid or nick)
        else None
    )
    return {
        "schema_version": 1,
        "event_type": event_type,
        "method": f"Webcast{event_type}",
        "message_id": str(int(ts * 1000)),
        "room_id": room_id,
        "platform_time": int(ts * 1000),
        "platform_time_unit": "ms",
        "received_at": ts,
        "received_at_bj": "2025-12-11T05:20:00.000+08:00",
        "sender": sender,
        "recipient": None,
        "content": content,
        "detail": detail or {},
    }


def test_room_summary_aggregates_metrics_combo_diamonds_buckets_and_segments(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765400400.0  # 60 秒整数倍
        tid = _add_live_target(store, "https://live.douyin.com/333", "333", "u3", "汇总主播", "7100", t0, live=False)
        formal_dir = media_dir / "汇总主播" / "2026-12-11_2000_7100"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7100",
            session_key="room:7100",
            anchor_uid="u3",
            web_rid="333",
            nickname="汇总主播",
            formal_session_dir=formal_dir,
            started_at=t0,
        )
        writer.append_messages([
            _msg("chat", t0 + 5, uid="101", nick="观众A", content="来了来了"),
            _msg("emoji_chat", t0 + 10, uid="102", nick="观众B", content="[比心]", detail={"emoji_id": "1"}),
            # 标准礼物连击两帧（group_id=9001）：2 -> 5，应折叠为 5 * 10 = 50 钻
            _msg("gift", t0 + 12, uid="101", nick="观众A", content="玫瑰", detail={"gift_id": 500, "gift_name": "玫瑰", "diamond_count": 10, "group_id": 9001, "group_count": 1, "repeat_count": 2, "combo_count": 2, "repeat_end": 0}),
            _msg("gift", t0 + 15, uid="101", nick="观众A", content="玫瑰", detail={"gift_id": 500, "gift_name": "玫瑰", "diamond_count": 10, "group_id": 9001, "group_count": 1, "repeat_count": 5, "combo_count": 5, "repeat_end": 1}),
            # 标准礼物缺结束帧（group_id=9002）：2 * 100 = 200 钻
            _msg("gift", t0 + 20, uid="103", nick="观众C", content="跑车", detail={"gift_id": 501, "gift_name": "跑车", "diamond_count": 100, "group_id": 9002, "group_count": 1, "repeat_count": 2, "combo_count": 2, "repeat_end": 0}),
            # 轻量礼物（无发送者）：3 * 1 = 3 钻
            _msg("light_gift", t0 + 25, content="小心心", detail={"gift_id": 502, "gift_name": "小心心", "diamond_count": 1, "count": 3, "sender_unavailable": True}),
            # 进场 2 条
            _msg("member", t0 + 28, uid="101", nick="观众A", content="来了", detail={"action": 1, "member_count": 120}),
            _msg("member", t0 + 40, uid="104", nick="观众D", content="来了", detail={"action": 1, "member_count": 135}),
            # 第二分钟
            _msg("social", t0 + 65, uid="104", nick="观众D", content="关注了主播", detail={"action": 1, "kind": "follow"}),
            _msg("fansclub", t0 + 70, uid="102", nick="观众B", content="加入粉丝团", detail={"action": 2}),
            _msg("member", t0 + 80, uid="101", nick="观众A", content="来了", detail={"action": 1, "member_count": 150}),
        ])
        writer.record_rank(
            ParsedRank(
                source="thousand",
                observed_at=t0 + 50,
                observed_at_bj="2025-12-11T05:20:50.000+08:00",
                capture_phase="live",
                groups=[{"index": 0, "online": True, "count": 1}, {"index": 1, "online": False, "count": 1}],
                entries=[
                    {"rank": "1", "uid": "103", "sec_uid": None, "webcast_uid": None, "nickname": "观众C", "hidden": False, "score": "200", "exactly_score": "200", "score_description": None, "gap_description": None, "online": True},
                    {"rank": "2", "uid": "101", "sec_uid": None, "webcast_uid": None, "nickname": "观众A", "hidden": False, "score": "50", "exactly_score": "50", "score_description": None, "gap_description": None, "online": False},
                ],
            )
        )
        writer.record_rank(
            ParsedRank(
                source="audience34",
                observed_at=t0 + 55,
                observed_at_bj="2025-12-11T05:20:55.000+08:00",
                capture_phase="live",
                platform_total="3",
                has_more=False,
                entries=[
                    {"rank": "1", "uid": "103", "sec_uid": None, "webcast_uid": None, "nickname": "观众C", "hidden": False, "score": "200", "exactly_score": "200", "score_description": None, "gap_description": None},
                    {"rank": "2", "uid": "101", "sec_uid": None, "webcast_uid": None, "nickname": "观众A", "hidden": False, "score": "50", "exactly_score": "50", "score_description": None, "gap_description": None},
                    {"rank": "3", "uid": "102", "sec_uid": None, "webcast_uid": None, "nickname": "观众B", "hidden": False, "score": "10", "exactly_score": "10", "score_description": None, "gap_description": None},
                ],
            )
        )
        writer.record_gap(t0 + 30, t0 + 45, "ws_disconnected")
        writer.write_meta(state="finished", ended_at=t0 + 120)

        # 在数据库登记 1 条已归档切片 + companion_sessions
        with store.transaction() as db:
            db.execute(
                """INSERT INTO jobs(id, target_id, session_key, room_id, status, recording_root, created_at, started_at, ended_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                ("a" * 32, tid, "room:7100", "7100", "finished", str(media_dir), t0, t0, t0 + 120),
            )
            db.execute(
                """INSERT INTO segments(job_id, segment_index, session_index, status, archive_state, file_path, duration_sec, started_at, ended_at, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                ("a" * 32, 1, 1, "finished", "archived", str(formal_dir / "001.mp4"), 90.0, t0, t0 + 90, t0, t0 + 90),
            )
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7100", "7100", "u3", "333", "finished", str(writer.directory), 11, t0 + 50, 1, t0 + 55, 1, 1, t0 + 120),
            )

        res = client.get(f"/api/companion/rooms/{tid}/7100/summary?bucket_sec=60")
        assert res.status_code == 200
        assert client.get(f"/api/companion/rooms/{tid}/7100/summary?bucket_sec=300").status_code == 200
        bad_bucket = client.get(f"/api/companion/rooms/{tid}/7100/summary?bucket_sec=120")
        assert bad_bucket.status_code == 422
        assert bad_bucket.json()["code"] == "invalid_parameters"
        bad_type = client.get(f"/api/companion/rooms/{tid}/7100/messages?types=unknown_type")
        assert bad_type.status_code == 422
        assert bad_type.json()["code"] == "invalid_parameters"
        body = res.json()
        assert body["room"]["room_id"] == "7100"
        assert body["room"]["duration_sec"] == 120.0
        assert body["room"]["has_partial_line_skipped"] is False

        m = body["metrics"]
        assert m["chat_count"] == 1
        assert m["emoji_chat_count"] == 1
        assert m["total_chat_count"] == 2
        assert m["standard_gift_diamonds"] == 250
        assert m["light_gift_diamonds"] == 3
        assert m["estimated_total_diamonds"] == 253
        assert m["gift_sender_count"] == 2
        assert m["member_events"] == 3
        assert m["unique_member_users"] == 2
        assert m["thousand_count"] == 2
        assert m["thousand_online_count"] == 1
        assert m["audience34_count"] == 3
        assert m["gap_count"] == 1
        assert m["gap_total_sec"] == 15.0

        assert len(body["buckets"]) == 2
        b0, b1 = body["buckets"]
        assert b0["bucket_start"] == t0
        assert b0["chat_count"] == 2
        assert b0["gift_count"] == 3
        assert b0["gift_diamonds"] == 253
        assert b0["member_count"] == 2
        assert b0["other_count"] == 0
        assert b0["peak_room_members"] == 135
        assert b1["bucket_start"] == t0 + 60
        assert b1["chat_count"] == 0
        assert b1["gift_count"] == 0
        assert b1["member_count"] == 1
        assert b1["other_count"] == 2
        assert b1["peak_room_members"] == 150

        assert len(body["segments"]) == 1
        assert body["segments"][0]["file_name"] == "001.mp4"
        assert body["segments"][0]["duration_sec"] == 90.0
        assert len(body["gaps"]) == 1
        assert body["gaps"][0]["reason"] == "ws_disconnected"
        # 本场送礼榜 Top N（按标准礼物估算钻数降序：观众C 200钻 > 观众A 50钻，不含无发送者轻量礼物）
        assert [g["nickname"] for g in body["top_gifters"]] == ["观众C", "观众A"]
        assert body["top_gifters"][0]["estimated_diamonds"] == 200
        assert body["top_gifters"][0]["top_gift_name"] == "跑车"
        assert body["top_gifters"][1]["estimated_diamonds"] == 50
        # 高能时段直达（第 1 分钟有 253 钻礼物峰值）
        assert len(body["highlights"]) == 1
        assert body["highlights"][0]["bucket_start"] == t0
        assert body["highlights"][0]["kind"] == "gift"
        assert body["highlights"][0]["gift_diamonds"] == 253
    finally:
        store.close()


def test_room_summary_incremental_append_partial_line_and_staging_promotion(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765401000.0
        tid = _add_live_target(store, "https://live.douyin.com/444", "444", "u4", "增量主播", "7200", t0, live=True)
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7200",
            session_key="room:7200",
            anchor_uid="u4",
            web_rid="444",
            nickname="增量主播",
            started_at=t0,
        )
        writer.append_messages([_msg("chat", t0 + 1, uid="1", nick="甲", content="第一条", room_id="7200")])
        writer.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7200", "7200", "u4", "444", "collecting", str(writer.directory), 1, t0 + 2),
            )

        r1 = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()
        assert r1["metrics"]["chat_count"] == 1
        assert r1["room"]["has_partial_line_skipped"] is False

        # 追加第 2 条完整消息 + 1 行未 flush 完的残缺 JSON
        writer.append_messages([_msg("chat", t0 + 5, uid="2", nick="乙", content="第二条", room_id="7200")])
        msg_file = writer.directory / "messages.jsonl"
        third_raw = '{"schema_version":1,"event_type":"chat","method":"WebcastChatMessage","message_id":"3","room_id":"7200","received_at":1765401010.0,"sender":{"uid":"3","nickname":"丙"},"content":"第三条","detail":{}}\n'
        split_at = 40
        with msg_file.open("ab") as fh:
            fh.write(third_raw[:split_at].encode("utf-8"))

        r2 = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()
        assert r2["metrics"]["chat_count"] == 2
        assert r2["room"]["has_partial_line_skipped"] is True

        # 补完第 3 条 JSON 后，应无缝从回退偏移读回第 3 条
        with msg_file.open("ab") as fh:
            fh.write(third_raw[split_at:].encode("utf-8"))

        r3 = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()
        assert r3["metrics"]["chat_count"] == 3
        assert r3["room"]["has_partial_line_skipped"] is False

        # 暂存目录迁移至正式场次目录，再追加第 4 条
        formal_dir = media_dir / "增量主播" / "2026-12-11_2010_7200"
        writer.promote_to_formal(formal_dir)
        writer.append_messages([_msg("chat", t0 + 15, uid="4", nick="丁", content="第四条", room_id="7200")])
        with store.transaction() as db:
            db.execute(
                "UPDATE companion_sessions SET directory=?, message_count=4, updated_at=? WHERE target_id=? AND room_id=?",
                (str(writer.directory), t0 + 16, tid, "7200"),
            )

        r4 = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()
        assert r4["metrics"]["chat_count"] == 4
        assert r4["room"]["directory_ready"] is True
    finally:
        store.close()


def test_room_messages_filtering_user_key_time_window_collapse_and_segment_ref(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765402000.0
        tid = _add_live_target(store, "https://live.douyin.com/555", "555", "u5", "明细主播", "7300", t0, live=False)
        formal_dir = media_dir / "明细主播" / "2026-12-11_2030_7300"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7300",
            session_key="room:7300",
            anchor_uid="u5",
            web_rid="555",
            nickname="明细主播",
            formal_session_dir=formal_dir,
            started_at=t0,
        )
        writer.append_messages([
            _msg("member", t0 + 5, uid="101", nick="铁粉小明", content="来了", detail={"action": 1, "member_count": 10}, room_id="7300"),
            _msg("chat", t0 + 20, uid="101", nick="铁粉小明", content="你好呀主播", room_id="7300"),
            _msg("gift", t0 + 30, uid="101", nick="铁粉小明", content="嘉年华", detail={"gift_id": 600, "gift_name": "嘉年华", "diamond_count": 30000, "group_id": 777, "repeat_count": 1, "combo_count": 1, "repeat_end": 0}, room_id="7300"),
            _msg("gift", t0 + 35, uid="101", nick="铁粉小明", content="嘉年华", detail={"gift_id": 600, "gift_name": "嘉年华", "diamond_count": 30000, "group_id": 777, "repeat_count": 2, "combo_count": 2, "repeat_end": 1}, room_id="7300"),
            _msg("chat", t0 + 75, uid="202", nick="路人乙", content="前排围观", room_id="7300"),
            _msg("light_gift", t0 + 80, content="人气票", detail={"gift_id": 601, "gift_name": "人气票", "diamond_count": 1, "count": 5, "sender_unavailable": True}, room_id="7300"),
        ])
        writer.write_meta(state="finished", ended_at=t0 + 120)
        with store.transaction() as db:
            db.execute(
                "INSERT INTO jobs(id, target_id, session_key, room_id, status, recording_root, created_at, started_at, ended_at) VALUES (?,?,?,?,?,?,?,?,?)",
                ("b" * 32, tid, "room:7300", "7300", "finished", str(media_dir), t0, t0, t0 + 120),
            )
            db.execute(
                "INSERT INTO segments(job_id, segment_index, session_index, status, archive_state, file_path, duration_sec, started_at, ended_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("b" * 32, 1, 1, "finished", "archived", str(formal_dir / "001.mp4"), 60.0, t0, t0 + 60, t0, t0 + 60),
            )
            db.execute(
                "INSERT INTO segments(job_id, segment_index, session_index, status, archive_state, file_path, duration_sec, started_at, ended_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                ("b" * 32, 2, 2, "finished", "archived", str(formal_dir / "002.mp4"), 60.0, t0 + 60, t0 + 120, t0 + 60, t0 + 120),
            )
            db.execute(
                "INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (tid, "room:7300", "7300", "u5", "555", "finished", str(writer.directory), 6, t0 + 120),
            )

        # 1) 默认折叠连击 + 过滤掉 member（不传 types 默认全 7 类；显式传非进场 6 类）
        r_non_member = client.get(
            f"/api/companion/rooms/{tid}/7300/messages?types=chat,emoji_chat,gift,light_gift,social,fansclub&collapse_gifts=true&order=asc"
        )
        assert r_non_member.status_code == 200
        d = r_non_member.json()
        assert d["total"] == 4
        assert [item["event_type"] for item in d["items"]] == ["chat", "gift", "chat", "light_gift"]
        # 标准礼物已折叠为 2 次、60000 钻，且命中 001.mp4 ~35s
        gift_item = d["items"][1]
        assert gift_item["gift_summary"]["effective_count"] == 2
        assert gift_item["gift_summary"]["estimated_diamonds"] == 60000
        assert gift_item["gift_summary"]["combo_finalized"] is True
        assert gift_item["gift_summary"]["frame_count"] == 2
        assert gift_item["segment_ref"]["file_name"] == "001.mp4"
        assert gift_item["segment_ref"]["offset_sec"] == 35.0
        # 第二段聊天命中 002.mp4 ~15s
        assert d["items"][2]["segment_ref"]["file_name"] == "002.mp4"
        assert d["items"][2]["segment_ref"]["offset_sec"] == 15.0

        # 2) collapse_gifts=false 展开原始两帧
        r_raw = client.get(f"/api/companion/rooms/{tid}/7300/messages?types=gift&collapse_gifts=false").json()
        assert r_raw["total"] == 2

        # 3) 按观众精准筛选（包含进场、聊天、折叠后礼物）
        r_user = client.get(f"/api/companion/rooms/{tid}/7300/messages?user_key=uid:101&order=asc").json()
        assert r_user["total"] == 3
        assert [i["event_type"] for i in r_user["items"]] == ["member", "chat", "gift"]

        # 4) 关键词搜索与时间窗口筛选（模拟图表点击第二分钟）
        assert client.get(f"/api/companion/rooms/{tid}/7300/messages?q=围观").json()["total"] == 1
        r_win = client.get(f"/api/companion/rooms/{tid}/7300/messages?from_time={t0 + 60}&to_time={t0 + 120}&order=asc").json()
        assert r_win["total"] == 2
        assert [i["event_type"] for i in r_win["items"]] == ["chat", "light_gift"]

        # 5) 分页 limit/offset
        r_page = client.get(f"/api/companion/rooms/{tid}/7300/messages?order=desc&limit=2&offset=1").json()
        assert r_page["total"] == 5
        assert len(r_page["items"]) == 2
    finally:
        store.close()


def test_room_ranks_thousand_and_audience34_history_diff(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765403000.0
        tid = _add_live_target(store, "https://live.douyin.com/666", "666", "u6", "榜单主播", "7400", t0, live=False)
        formal_dir = media_dir / "榜单主播" / "2026-12-11_2050_7400"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7400",
            session_key="room:7400",
            anchor_uid="u6",
            web_rid="666",
            nickname="榜单主播",
            formal_session_dir=formal_dir,
            started_at=t0,
        )
        writer.record_rank(
            ParsedRank(
                source="thousand",
                observed_at=t0 + 60,
                observed_at_bj="2025-12-11T05:51:00.000+08:00",
                capture_phase="live",
                groups=[{"index": 0, "online": True, "count": 1}, {"index": 1, "online": False, "count": 1}],
                entries=[
                    {"rank": "1", "uid": "101", "sec_uid": None, "webcast_uid": None, "nickname": "榜一", "hidden": False, "score": "1000", "exactly_score": "1000", "score_description": None, "gap_description": None, "online": True},
                    {"rank": "2", "uid": "102", "sec_uid": None, "webcast_uid": None, "nickname": "榜二", "hidden": False, "score": "500", "exactly_score": "500", "score_description": None, "gap_description": None, "online": False},
                ],
            )
        )
        writer.record_rank(
            ParsedRank(
                source="thousand",
                observed_at=t0 + 120,
                observed_at_bj="2025-12-11T05:52:00.000+08:00",
                capture_phase="live",
                groups=[{"index": 0, "online": True, "count": 2}, {"index": 1, "online": False, "count": 1}],
                entries=[
                    {"rank": "1", "uid": "102", "sec_uid": None, "webcast_uid": None, "nickname": "榜二", "hidden": False, "score": "1200", "exactly_score": "1200", "score_description": None, "gap_description": None, "online": True},
                    {"rank": "2", "uid": "101", "sec_uid": None, "webcast_uid": None, "nickname": "榜一", "hidden": False, "score": "1000", "exactly_score": "1000", "score_description": None, "gap_description": None, "online": True},
                    {"rank": "3", "uid": "103", "sec_uid": None, "webcast_uid": None, "nickname": "新大佬", "hidden": False, "score": "300", "exactly_score": "300", "score_description": None, "gap_description": None, "online": False},
                ],
            )
        )
        writer.record_rank(
            ParsedRank(
                source="audience34",
                observed_at=t0 + 125,
                observed_at_bj="2025-12-11T05:52:05.000+08:00",
                capture_phase="after_end",
                platform_total="10",
                has_more=False,
                entries=[
                    {"rank": "1", "uid": "102", "sec_uid": None, "webcast_uid": None, "nickname": "榜二", "hidden": False, "score": "1200", "exactly_score": "1200", "score_description": None, "gap_description": None},
                ],
            )
        )
        writer.write_meta(state="finished", ended_at=t0 + 130)
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    thousand_updated_at, thousand_changes, audience34_updated_at, audience34_changes, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7400", "7400", "u6", "666", "finished", str(writer.directory), t0 + 120, 2, t0 + 125, 1, t0 + 130),
            )

        res = client.get(f"/api/companion/rooms/{tid}/7400/ranks/thousand")
        assert res.status_code == 200
        data = res.json()
        assert data["source"] == "thousand"
        assert len(data["timeline"]) == 2
        assert data["timeline"][1]["added_count"] == 1
        assert data["timeline"][1]["moved_count"] == 2
        snap = data["snapshot"]
        assert snap["change_seq"] == 2
        e0, e1, e2 = snap["entries"]
        assert e0["uid"] == "102"
        assert e0["diff_status"] == "up"
        assert e0["prev_rank"] == "2"
        assert e0["rank_delta"] == 1
        assert e0["score_changed"] is True
        assert e0["score_delta"] == 700
        assert e0["online_changed"] is True
        assert e0["user_key"] == "uid:102"
        assert e1["uid"] == "101"
        assert e1["diff_status"] == "down"
        assert e1["rank_delta"] == -1
        assert e1["score_changed"] is False
        assert e2["uid"] == "103"
        assert e2["diff_status"] == "new"
        assert e2["prev_rank"] is None

        # 指定历史版本 change_seq=1
        res1 = client.get(f"/api/companion/rooms/{tid}/7400/ranks/thousand?change_seq=1")
        assert res1.status_code == 200
        assert all(row["diff_status"] == "initial" for row in res1.json()["snapshot"]["entries"])

        # 不存在的版本返回 404
        assert client.get(f"/api/companion/rooms/{tid}/7400/ranks/thousand?change_seq=99").status_code == 404

        # 34 榜单
        res34 = client.get(f"/api/companion/rooms/{tid}/7400/ranks/audience34")
        assert res34.status_code == 200
        assert res34.json()["snapshot"]["platform_total"] == "10"
        assert len(res34.json()["snapshot"]["entries"]) == 1
    finally:
        store.close()


def test_rooms_lan_readonly_and_local_open_folder_guard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765404000.0
        tid = _add_live_target(store, "https://live.douyin.com/777", "777", "u7", "边界主播", "7500", t0, live=False)
        # 在工作目录写入测试网页凭据，确保只读响应绝不泄露明文 Cookie
        secret_cookie = "sessionid=SUPER_SECRET_COOKIE_TOKEN_987654; ttwid=abc"
        CredentialStore(store.path.parent).save_verified(
            mode="inline",
            cookie=secret_cookie,
            source_path=None,
            account=VerifiedAccount(collector_uid="999", sec_user_id=None, nickname="测试号"),
        )
        formal_dir = media_dir / "边界主播" / "2026-12-11_2100_7500"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7500",
            session_key="room:7500",
            anchor_uid="u7",
            web_rid="777",
            nickname="边界主播",
            formal_session_dir=formal_dir,
            started_at=t0,
        )
        writer.append_messages([_msg("chat", t0 + 5, uid="1", nick="甲", content="测试", room_id="7500")])
        writer.write_meta(state="finished", ended_at=t0 + 60)

        # 另建一条路径越界记录用于测试 path_forbidden
        outside_dir = tmp_path / "outside_secret"
        outside_dir.mkdir(parents=True, exist_ok=True)
        with store.transaction() as db:
            db.execute(
                "INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (tid, "room:7500", "7500", "u7", "777", "finished", str(writer.directory), 1, t0 + 60),
            )
            db.execute(
                "INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (tid, "room:7599", "7599", "u7", "777", "finished", str(outside_dir), 0, t0 + 60),
            )

        lan_client = TestClient(client.app, client=("192.168.1.88", 54321))
        lan_headers = {"Host": "192.168.1.10:8000"}
        for url in (
            "/api/companion/rooms",
            f"/api/companion/rooms/{tid}/7500/summary",
            f"/api/companion/rooms/{tid}/7500/messages",
            f"/api/companion/rooms/{tid}/7500/ranks/thousand",
        ):
            r = lan_client.get(url, headers=lan_headers)
            assert r.status_code == 200
            assert "SUPER_SECRET_COOKIE_TOKEN_987654" not in r.text

        # 非回环调用本机打开目录被 local_only 拒绝
        r_lan_open = lan_client.post(f"/api/local/companion/rooms/{tid}/7500/open-folder", headers=lan_headers)
        assert r_lan_open.status_code == 403
        assert r_lan_open.json()["code"] == "local_only"

        # 本机合法打开目录成功调用 reveal_in_file_manager
        opened: list[tuple[Path, bool]] = []
        monkeypatch.setattr(
            "src.orchestrator.companion_api.reveal_in_file_manager",
            lambda path, is_file=False: opened.append((Path(path), bool(is_file))),
        )
        local_client = TestClient(client.app, client=("127.0.0.1", 50000))
        local_headers = {
            "Host": "127.0.0.1:8000",
            "Origin": "http://127.0.0.1:8000",
            "Sec-Fetch-Site": "same-origin",
        }
        r_local_open = local_client.post(f"/api/local/companion/rooms/{tid}/7500/open-folder", headers=local_headers)
        assert r_local_open.status_code == 200
        assert r_local_open.json()["revealed"] is True
        assert opened == [(writer.directory, False)]

        # 路径越出录像根被 path_forbidden 拒绝
        r_escape = local_client.post(f"/api/local/companion/rooms/{tid}/7599/open-folder", headers=local_headers)
        assert r_escape.status_code == 403
        assert r_escape.json()["code"] == "path_forbidden"
    finally:
        store.close()


def test_combo_end_frame_priority_and_corrupt_middle_line_persists_flag(tmp_path: Path):
    store, media_dir, client = _setup_app(tmp_path)
    try:
        t0 = 1765405000.0
        tid = _add_live_target(store, "https://live.douyin.com/888", "888", "u8", "乱序测试", "7600", t0, live=False)
        formal_dir = media_dir / "乱序测试" / "2026-12-11_2110_7600"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7600",
            session_key="room:7600",
            anchor_uid="u8",
            web_rid="888",
            nickname="乱序测试",
            formal_session_dir=formal_dir,
            started_at=t0,
        )
        # 先到结束帧（combo=4, repeat_end=1, t0+15），后到乱序非结束帧（combo=6, repeat_end=0, t0+18）
        writer.append_messages([
            _msg("gift", t0 + 15, uid="301", nick="乱序粉", content="钻戒", detail={"gift_id": 700, "gift_name": "钻戒", "diamond_count": 100, "group_id": 9999, "combo_count": 4, "repeat_count": 4, "repeat_end": 1}, room_id="7600"),
            _msg("gift", t0 + 18, uid="301", nick="乱序粉", content="钻戒", detail={"gift_id": 700, "gift_name": "钻戒", "diamond_count": 100, "group_id": 9999, "combo_count": 6, "repeat_count": 6, "repeat_end": 0}, room_id="7600"),
        ])
        # 写入一行带换行符的损坏 JSON 再追加一条正常聊天
        with (writer.directory / "messages.jsonl").open("ab") as fh:
            fh.write(b"{broken-json-line\n")
        writer.append_messages([_msg("chat", t0 + 20, uid="302", nick="正常粉", content="继续聊", room_id="7600")])
        writer.write_meta(state="finished", ended_at=t0 + 60)

        with store.transaction() as db:
            db.execute(
                "INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (tid, "room:7600", "7600", "u8", "888", "finished", str(writer.directory), 3, t0 + 60),
            )

        # 首次读取：有效次数优先取 repeat_end=1 的 4（400 钻），展示时间取最新帧 t0+18
        s1 = client.get(f"/api/companion/rooms/{tid}/7600/summary").json()
        assert s1["metrics"]["standard_gift_diamonds"] == 400
        assert s1["metrics"]["chat_count"] == 1
        assert s1["room"]["has_partial_line_skipped"] is True

        m1 = client.get(f"/api/companion/rooms/{tid}/7600/messages?types=gift&collapse_gifts=true").json()
        assert m1["total"] == 1
        assert m1["items"][0]["received_at"] == t0 + 18
        assert m1["items"][0]["gift_summary"]["effective_count"] == 4
        assert m1["items"][0]["gift_summary"]["combo_finalized"] is True

        # 再次追加并读取：之前跳过的中间损坏行标记不被误清零
        writer.append_messages([_msg("chat", t0 + 25, uid="302", nick="正常粉", content="第二句", room_id="7600")])
        s2 = client.get(f"/api/companion/rooms/{tid}/7600/summary").json()
        assert s2["metrics"]["chat_count"] == 2
        assert s2["room"]["has_partial_line_skipped"] is True
    finally:
        store.close()
