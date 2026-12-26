"""T116～T126 后端高层接缝测试（伴随解析、原始流定位、游客排序/卡片、单人筛选与手动投稿默认简介）。"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
import json

from fastapi.testclient import TestClient

from console_helpers import TestRuntime, observe_room
from src.companion.archive_writer import CompanionArchiveWriter
from src.companion.parser import (
    ParsedRank,
    parse_audience34_rank,
    parse_webcast_message,
    valid_name,
)
from src.companion.visitor_archive import advance as advance_visitors
from src.companion.protocol import load_webcast_proto
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import recording_archive
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store


def _make_member_raw(
    *,
    room_id: int = 7722024675286928168,
    uid: int = 1004,
    nickname: str = "青春的救赎.",
    action: str = "1",
    display_pattern: str = "",
    action_description: str = "",
):
    proto = load_webcast_proto()
    mem = proto.get("MemberMessage")()
    mem.common.room_id = room_id
    mem.common.create_time = 1797938000000
    if display_pattern:
        mem.common.display_text.default_pattern = display_pattern
    mem.user.id = str(uid)
    mem.user.sec_uid = f"MS4wLjAB_u{uid}"
    mem.user.nickname = nickname
    if action:
        mem.action = action
    if action_description:
        mem.action_description = action_description
    mem.member_count = "55"
    return SimpleNamespace(method="WebcastMemberMessage", msg_id=101, payload=mem.SerializeToString())


def test_t118_member_message_preserves_display_text_recommendation():
    """T118：即使 action=1，WebcastMemberMessage 也应保留 common.display_text 里的进场来源原文案。"""
    rec = parse_webcast_message(
        _make_member_raw(display_pattern="{0:user} 通过用户推荐来了", action="1"),
        room_id="7722024675286928168",
        received_at=1797938000.5,
    )
    assert rec is not None
    assert rec["event_type"] == "member"
    assert rec["content"] == "通过用户推荐来了"

    plain = parse_webcast_message(
        _make_member_raw(display_pattern="{0:user} 来了", action="1"),
        room_id="7722024675286928168",
        received_at=1797938001.5,
    )
    assert plain is not None
    assert plain["content"] == "来了"

    fallback = parse_webcast_message(
        _make_member_raw(display_pattern="", action="1"),
        room_id="7722024675286928168",
        received_at=1797938002.5,
    )
    assert fallback is not None
    assert fallback["content"] == "来了"


def test_t122_placeholder_privacy_signals_cover_any_prefix_without_polluting_real_names():
    """T122：dou+数字、王者开头等任意前缀占位隐身按物理信号统一标 placeholder_privacy 并禁入真名，不误杀普通 is_hidden。"""
    body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "total": "4",
                "has_more": False,
                "ranks": [
                    {
                        "rank": 1,
                        "score": 999,
                        "is_hidden": False,
                        "user": {
                            "id_str": "111111",
                            "sec_uid": "111111",
                            "webcast_uid": "MS4wLj_dou6",
                            "nickname": "dou1909707",
                            "mystery_man": 1,
                            "is_anonymous": False,
                            "avatar_thumb": {"uri": "webcast/private/private_v1_3.png"},
                            "pay_grade": {
                                "level": 0,
                                "new_im_icon_with_level": {"uri": "webcast/hide_paygrade_badge_v2.png"},
                            },
                        },
                    },
                    {
                        "rank": 2,
                        "score": 888,
                        "is_hidden": False,
                        "user": {
                            "id_str": "111111",
                            "sec_uid": "111111",
                            "webcast_uid": "MS4wLj_king",
                            "nickname": "王者9527",
                            "mystery_man": 1,
                            "is_anonymous": False,
                            "avatar_thumb": {"uri": "webcast/private/private_v1_2.png"},
                        },
                    },
                    {
                        "rank": 3,
                        "score": 0,
                        "is_hidden": False,
                        "user": {
                            "id_str": "88001234",
                            "sec_uid": "MS4wLjAB_real_king",
                            "webcast_uid": "MS4wLj_king",
                            "nickname": "真实大佬",
                            "mystery_man": 1,
                            "is_anonymous": False,
                        },
                    },
                    {
                        "rank": 4,
                        "score": 500,
                        "is_hidden": True,
                        "user": {
                            "id_str": "88005678",
                            "sec_uid": "MS4wLjAB_normal_hid",
                            "webcast_uid": "MS4wLj_normal_hid",
                            "nickname": "普通榜隐真名",
                            "mystery_man": 1,
                            "is_anonymous": False,
                            "avatar_thumb": {"uri": "aweme/100x100/real_avatar.jpeg"},
                        },
                    },
                    {
                        "rank": 5,
                        "score": 400,
                        "is_hidden": False,
                        "user": {
                            "id_str": "967162042003518",
                            "sec_uid": "MS4wLjABAAAA_real_hide_badge",
                            "webcast_uid": "MS4wLj_real_hide_badge",
                            "nickname": "仅隐荣耀标实名观众",
                            "mystery_man": 1,
                            "is_anonymous": False,
                            "avatar_thumb": {"uri": "aweme-avatar/tos-cn-avt-0015_real.jpeg"},
                            "pay_grade": {
                                "level": 0,
                                "new_im_icon_with_level": {"uri": "webcast/hide_paygrade_badge_v2.png"},
                            },
                        },
                    },
                ],
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")

    parsed = parse_audience34_rank(body, observed_at=1797938100.0)
    assert len(parsed.entries) == 4

    dou_row = next(r for r in parsed.entries if r["webcast_uid"] == "MS4wLj_dou6")
    assert dou_row.get("placeholder_privacy") is True
    assert dou_row.get("rank_hidden") is False
    assert valid_name(dou_row) is None

    # 王者9527 占位行与真实行按同 webcast_uid 整合：现场马甲留 display_name，真名进 nickname，且保留 placeholder_privacy 供醒目标示
    king_row = next(r for r in parsed.entries if r["webcast_uid"] == "MS4wLj_king")
    assert king_row.get("placeholder_privacy") is True
    assert king_row["display_name"] == "王者9527"
    assert king_row["nickname"] == "真实大佬"
    assert king_row["uid"] == "88001234"
    assert valid_name(king_row) == "真实大佬"

    # 普通行级 is_hidden=True 仅标 rank_hidden，不误判为 placeholder_privacy，真名正常保留
    normal_hid = next(r for r in parsed.entries if r["webcast_uid"] == "MS4wLj_normal_hid")
    assert not normal_hid.get("placeholder_privacy")
    assert normal_hid["rank_hidden"] is True
    assert valid_name(normal_hid) == "普通榜隐真名"

    # 仅隐藏荣耀等级图标（hide_paygrade_badge_v2.png）但持真实账号与真实头像的普通观众，绝不误判为神秘人/占位隐身
    hide_badge_real = next(r for r in parsed.entries if r["webcast_uid"] == "MS4wLj_real_hide_badge")
    assert not hide_badge_real.get("placeholder_privacy")
    assert hide_badge_real.get("rank_hidden") is False
    assert hide_badge_real["nickname"] == "仅隐荣耀标实名观众"
    assert valid_name(hide_badge_real) == "仅隐荣耀标实名观众"

    # 独立检测仅靠隐身头像/隐藏等级图标且未合并真名的王者皮肤（无 id=111111 占位时也能兜住）
    solo_king = {
        "nickname": "王者荣耀888",
        "uid": "999000111",
        "placeholder_privacy": True,
        "mystery_man": 1,
    }
    assert valid_name(solo_king) is None
    # 旧档无 placeholder_privacy、仅带 id_placeholder=True 的非 dou 前缀也必须拦截真名
    assert valid_name({"nickname": "王者888", "id_placeholder": True, "mystery_man": 1}) is None
    # 匿名房 *** 脱敏普通观众不误打 placeholder_privacy
    from src.companion.parser import _has_placeholder_privacy_signal
    assert _has_placeholder_privacy_signal(
        {"nickname": "甲***", "is_anonymous": False},
        uid=None, sec_uid=None, has_id_placeholder=True,
    ) is False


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


def _make_chat_msg(ts: float, text: str, *, msg_id: str, room_id: str = "7001", uid: str = "1001", nickname: str = "小张", event_type: str = "chat"):
    return {
        "schema_version": 1,
        "event_type": event_type,
        "method": "WebcastChatMessage" if event_type == "chat" else "WebcastMemberMessage",
        "message_id": msg_id,
        "room_id": room_id,
        "platform_time": int(ts * 1000),
        "platform_time_unit": "ms",
        "received_at": ts,
        "received_at_bj": "2026-12-22T19:13:20.000+08:00",
        "sender": {
            "uid": uid,
            "sec_uid": f"MS4wLjAB_{uid}",
            "webcast_uid": f"w_{uid}",
            "nickname": nickname,
            "desensitized_nickname": None,
            "mystery_man": 1,
        },
        "recipient": None,
        "content": text,
        "detail": {},
    }


def test_t120_room_messages_locate_origin_stream_volumes_and_respect_reconnect_gaps(tmp_path: Path):
    """T120：纯原始流场次自动定位至已发布原始流分卷并准确跳过多段重连空档；双开时模拟器优先、缺口自动兜底原始流。"""
    store, media_dir, client = _setup_app(tmp_path)
    try:
        base_ts = 1797938000.0
        tid = store.add_target("https://live.douyin.com/555", auto_record=True, now=base_ts)
        observe_room(
            store,
            tid,
            ResolvedRoom(
                web_rid="555",
                room_id="7001",
                anchor_uid="anchor_555",
                nickname="测试主播",
                status=RoomStatus.LIVE,
                title="少爷 少奶奶终于开播了",
            ),
            base_ts,
        )
        session_dir = media_dir / "测试主播" / "2026-12-22_1913_7001"
        origin_file = session_dir / "原始流" / "001.mp4"
        origin_file.parent.mkdir(parents=True, exist_ok=True)
        origin_file.write_bytes(b"fake-origin-mp4-data")
        origin_ident = recording_archive.identity(origin_file)

        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7001",
            session_key="room:7001",
            anchor_uid="anchor_555",
            web_rid="555",
            nickname="测试主播",
            formal_session_dir=session_dir,
            started_at=base_ts,
        )
        writer.append_messages([
            _make_chat_msg(base_ts + 15.0, "第一段消息", msg_id="m1"),
            _make_chat_msg(base_ts + 75.0, "重连空档消息", msg_id="m2"),
            _make_chat_msg(base_ts + 105.0, "第二段消息", msg_id="m3"),
        ])
        writer.write_meta(state="finished", ended_at=base_ts + 140.0)

        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(
                    target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", "7001", "anchor_555", "555", "finished", str(session_dir / "伴随数据"),
                 3, None, 0, None, 0, 0, base_ts + 140.0),
            )
            db.execute(
                """INSERT OR IGNORE INTO recording_sessions(
                    target_id, session_key, started_at, room_id, anchor_uid, nickname, web_rid,
                    title, recording_root, recording_directory
                ) VALUES (?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", base_ts, "7001", "anchor_555", "测试主播", "555",
                 "少爷 少奶奶终于开播了", str(media_dir), str(session_dir)),
            )
            db.execute(
                """INSERT INTO origin_stream_sessions(
                    target_id, session_key, stage_id, recording_root, room_id, anchor_uid, web_rid,
                    epoch, target_min_tier, target_max_tier, state, directory, started_at, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", "stage1", str(media_dir), "7001", "anchor_555", "555",
                 1, 5, 5, "finished", str(session_dir), base_ts, base_ts + 140.0),
            )
            db.execute(
                """INSERT INTO origin_stream_volumes(
                    target_id, session_key, volume_index, recording_root, anchor_uid, room_id, epoch,
                    file_name, file_path, file_identity, size_bytes, duration_sec, has_audio, actual_label,
                    source_manifest, source_count, state, sources_cleaned, work_dir, planned_peak_bytes, published_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", 1, str(media_dir), "anchor_555", "7001", 1,
                 "001.mp4", str(origin_file), json.dumps(origin_ident), origin_file.stat().st_size, 100.0, 1, "原画",
                 json.dumps([{"run_seq": 1, "part_seq": 1}, {"run_seq": 2, "part_seq": 1}]), 2,
                 "published", 1, str(media_dir / "_录制中" / "origin_work" / "w1"), 1024, base_ts + 135.0),
            )
            db.execute(
                """INSERT INTO origin_stream_segments(
                    target_id, session_key, run_seq, part_seq, epoch, raw_path, size_bytes, protocol,
                    has_media, state, volume_index, started_at, ended_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", 1, 1, 1, str(media_dir / "_录制中" / "origin" / "p1.flv"), 512, "flv",
                 1, "published", 1, base_ts, base_ts + 60.0),
            )
            db.execute(
                """INSERT INTO origin_stream_segments(
                    target_id, session_key, run_seq, part_seq, epoch, raw_path, size_bytes, protocol,
                    has_media, state, volume_index, started_at, ended_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7001", 2, 1, 1, str(media_dir / "_录制中" / "origin" / "p2.flv"), 512, "flv",
                 1, "published", 1, base_ts + 90.0, base_ts + 130.0),
            )

        resp = client.get(f"/api/companion/rooms/{tid}/7001/messages?order=asc")
        assert resp.status_code == 200
        items = resp.json()["items"]
        assert len(items) == 3

        # 第 1 段内 15 秒
        assert items[0]["segment_ref"] is not None
        assert items[0]["segment_ref"]["media_source"] == "origin_stream"
        assert items[0]["segment_ref"]["file_name"] == "原始流-001.mp4"
        assert abs(items[0]["segment_ref"]["offset_sec"] - 15.0) < 0.1

        # 重连 30 秒空档内不得误标位置
        assert items[1]["segment_ref"] is None
        assert items[1]["position_unavailable_reason"] is not None

        # 第 2 段内 15 秒 → 累计偏移应为 60 + 15 = 75 秒
        assert items[2]["segment_ref"] is not None
        assert items[2]["segment_ref"]["media_source"] == "origin_stream"
        assert items[2]["segment_ref"]["file_name"] == "原始流-001.mp4"
        assert abs(items[2]["segment_ref"]["offset_sec"] - 75.0) < 0.1
    finally:
        store.close()


def test_t123_messages_with_user_key_returns_user_type_counts_while_filtering_types(tmp_path: Path):
    """T123：按 user_key 与 types 同时筛选时，仅返回匹配该人与该类型的消息，同时附带该人本场全类型 user_type_counts。"""
    store, media_dir, client = _setup_app(tmp_path)
    try:
        base_ts = 1797938500.0
        tid = store.add_target("https://live.douyin.com/556", auto_record=True, now=base_ts)
        observe_room(
            store,
            tid,
            ResolvedRoom(
                web_rid="556", room_id="7002", anchor_uid="anchor_556",
                nickname="测试主播B", status=RoomStatus.LIVE, title="测试标题",
            ),
            base_ts,
        )
        session_dir = media_dir / "测试主播B" / "2026-12-22_1920_7002"
        writer = CompanionArchiveWriter(
            recording_root=media_dir, room_id="7002", session_key="room:7002",
            anchor_uid="anchor_556", web_rid="556", nickname="测试主播B",
            formal_session_dir=session_dir, started_at=base_ts,
        )
        writer.append_messages([
            _make_chat_msg(base_ts + 1.0, "来了", msg_id="u1", room_id="7002", uid="1001", nickname="阿远哥哥", event_type="member"),
            _make_chat_msg(base_ts + 2.0, "你好", msg_id="u2", room_id="7002", uid="1001", nickname="阿远哥哥", event_type="chat"),
            _make_chat_msg(base_ts + 3.0, "再聊一句", msg_id="u3", room_id="7002", uid="1001", nickname="阿远哥哥", event_type="chat"),
            _make_chat_msg(base_ts + 4.0, "旁人发言", msg_id="u4", room_id="7002", uid="2002", nickname="路人乙", event_type="chat"),
        ])
        writer.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(
                    target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7002", "7002", "anchor_556", "556", "collecting", str(session_dir / "伴随数据"),
                 4, None, 0, None, 0, 0, base_ts + 10.0),
            )

        resp = client.get(f"/api/companion/rooms/{tid}/7002/messages?user_key=uid:1001&types=chat&order=asc")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 2
        assert [m["content"] for m in body["items"]] == ["你好", "再聊一句"]
        assert body["user_type_counts"]["chat"] == 2
        assert body["user_type_counts"]["member"] == 1
        assert body["user_type_counts"]["gift"] == 0
    finally:
        store.close()


def _make_gift_msg(ts: float, *, msg_id: str, room_id: str, uid: str, nickname: str, diamonds: int, group_id: int = 1):
    return {
        "schema_version": 1,
        "event_type": "gift",
        "method": "WebcastGiftMessage",
        "message_id": msg_id,
        "room_id": room_id,
        "platform_time": int(ts * 1000),
        "platform_time_unit": "ms",
        "received_at": ts,
        "received_at_bj": "2026-12-22T19:25:00.000+08:00",
        "sender": {
            "uid": uid,
            "sec_uid": f"MS4wLjAB_{uid}",
            "webcast_uid": f"w_{uid}",
            "nickname": nickname,
            "desensitized_nickname": None,
            "mystery_man": 1,
            "fans_club_level": 8,
            "pay_grade_level": 35,
        },
        "recipient": None,
        "content": "嘉年华",
        "detail": {
            "gift_id": 99,
            "gift_name": "嘉年华",
            "diamond_count": diamonds,
            "group_id": group_id,
            "group_count": 1,
            "repeat_count": 1,
            "combo_count": 1,
            "repeat_end": 1,
        },
    }


def test_t119_t121_visitors_weight_recent_active_only_and_visitor_card(tmp_path: Path):
    """T119/T121：验证游客权重排序（30榜无权重）、最近活动排序（真实互动优先于纯入榜）、仅看活跃筛选及单场游客信息卡片。"""
    store, media_dir, client = _setup_app(tmp_path)
    try:
        base_ts = 1797939000.0
        tid = store.add_target("https://live.douyin.com/557", auto_record=True, now=base_ts)
        observe_room(
            store,
            tid,
            ResolvedRoom(
                web_rid="557", room_id="7003", anchor_uid="anchor_557",
                nickname="测试主播C", status=RoomStatus.LIVE, title="直播间C",
            ),
            base_ts,
        )
        session_dir = media_dir / "测试主播C" / "2026-12-22_1930_7003"
        writer = CompanionArchiveWriter(
            recording_root=media_dir, room_id="7003", session_key="room:7003",
            anchor_uid="anchor_557", web_rid="557", nickname="测试主播C",
            formal_session_dir=session_dir, started_at=base_ts,
        )
        writer.append_messages([
            _make_gift_msg(base_ts + 10.0, msg_id="g1", room_id="7003", uid="1001", nickname="送礼大佬", diamonds=500),
            _make_chat_msg(base_ts + 35.0, "第一句", msg_id="c1", room_id="7003", uid="1004", nickname="活跃发言", event_type="chat"),
            _make_chat_msg(base_ts + 40.0, "第二句", msg_id="c2", room_id="7003", uid="1004", nickname="活跃发言", event_type="chat"),
            _make_chat_msg(base_ts + 50.0, "来了", msg_id="m1", room_id="7003", uid="1005", nickname="纯进场围观", event_type="member"),
        ])
        writer.record_rank(
            ParsedRank(
                source="thousand",
                observed_at=base_ts + 20.0,
                observed_at_bj="2026-12-22T19:30:20.000+08:00",
                capture_phase="live",
                entries=[{
                    "rank": "2", "uid": "1002", "sec_uid": "MS4wLjAB_1002", "webcast_uid": "w_1002",
                    "nickname": "千钻榜友", "hidden": False, "rank_hidden": False,
                    "is_anonymous": False, "mystery_man": 1, "score": "1200", "online": True,
                }],
            )
        )
        writer.record_rank(
            ParsedRank(
                source="audience34",
                observed_at=base_ts + 25.0,
                observed_at_bj="2026-12-22T19:30:25.000+08:00",
                capture_phase="live",
                entries=[{
                    "rank": "1", "uid": "1003", "sec_uid": "MS4wLjAB_1003", "webcast_uid": "w_1003",
                    "nickname": "34榜友", "hidden": False, "rank_hidden": False,
                    "is_anonymous": False, "mystery_man": 1, "score": "300",
                }],
            )
        )
        writer.record_rank(
            ParsedRank(
                source="audience30",
                observed_at=base_ts + 100.0,
                observed_at_bj="2026-12-22T19:31:40.000+08:00",
                capture_phase="live",
                entries=[{
                    "rank": "1", "uid": "1006", "sec_uid": "MS4wLjAB_1006", "webcast_uid": "w_1006",
                    "nickname": "仅30榜路人", "hidden": False, "rank_hidden": False,
                    "is_anonymous": False, "mystery_man": 1, "score": None,
                }],
            )
        )
        # 补充点赞游客（like_visitors.jsonl 格式：{schema_version, observed_at, user}）与千钻达标消息（绝不泄漏 999999 哨兵）
        from src.companion.archive_writer import LIKE_VISITORS_FILE
        like_line = json.dumps(
            {
                "schema_version": 1,
                "observed_at": base_ts + 95.0,
                "user": {"uid": "1006", "sec_uid": "MS4wLjAB_1006", "webcast_uid": "w_1006", "nickname": "仅30榜路人"},
            },
            ensure_ascii=False,
        )
        (writer.directory / LIKE_VISITORS_FILE).write_text(like_line + "\n", encoding="utf-8")
        writer.append_messages([
            {
                **_make_chat_msg(base_ts + 45.0, "达标", msg_id="ms1", room_id="7003", uid="1007", nickname="千钻达标王", event_type="thousand_milestone"),
                "detail": {"milestone_no": "88"},
            },
        ])
        token = "a" * 32
        data_dir = tmp_path / "data"
        meta_extra = advance_visitors(session_dir / "伴随数据", data_dir, token, "anchor_557", "7003", final=False)
        writer.extra_meta.update(meta_extra)
        writer.extra_meta.setdefault("visitor_generation", token)
        writer.extra_meta.setdefault("visitors_sealed", False)
        writer.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(
                    target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, "room:7003", "7003", "anchor_557", "557", "collecting", str(session_dir / "伴随数据"),
                 5, base_ts + 20.0, 1, base_ts + 25.0, 1, 0, base_ts + 100.0),
            )

        # 1. 权重排序：送礼 > 千钻榜 > 千钻达标(无 999999 哨兵) > 34榜 > 发言 > 纯围观（30榜无权重）
        r_weight = client.get(f"/api/companion/rooms/{tid}/7003/visitors?sort=weight")
        assert r_weight.status_code == 200
        w_body = r_weight.json()
        assert w_body["total"] == 7
        assert w_body["room_total"] == 7
        assert w_body["active_total"] == 5
        assert [it["uid"] for it in w_body["items"]] == ["1001", "1002", "1007", "1003", "1004", "1006", "1005"]
        assert w_body["items"][0]["activity"]["gift_diamonds"] == 500
        assert w_body["items"][0]["activity"]["is_active"] is True
        assert w_body["items"][2]["activity"]["thousand_rank"] is None
        assert w_body["items"][2]["activity"]["thousand_milestone"] is True
        assert w_body["items"][5]["activity"]["is_active"] is False

        # 2. 仅看活跃：隐藏纯进场和仅30榜路人，同时保留 room_total=7
        r_active = client.get(f"/api/companion/rooms/{tid}/7003/visitors?sort=weight&active_only=true")
        assert r_active.status_code == 200
        a_body = r_active.json()
        assert a_body["total"] == 5
        assert a_body["room_total"] == 7
        assert [it["uid"] for it in a_body["items"]] == ["1001", "1002", "1007", "1003", "1004"]

        # 3. 最近活动排序：点赞(95s) > 进场(50s) > 达标(45s) > 发言(40s) > 送礼(10s) > 仅入榜快照(34榜 25s / 千钻榜 20s)
        r_recent = client.get(f"/api/companion/rooms/{tid}/7003/visitors?sort=recent")
        assert r_recent.status_code == 200
        rec_uids = [it["uid"] for it in r_recent.json()["items"]]
        assert rec_uids[:5] == ["1006", "1005", "1007", "1004", "1001"]
        assert rec_uids[5:] == ["1003", "1002"]

        # 4. 单场游客信息卡片接口
        r_card = client.get(f"/api/companion/rooms/{tid}/7003/visitor-card?user_key=uid:1001")
        assert r_card.status_code == 200
        card = r_card.json()
        assert card["user"]["uid"] == "1001"
        assert card["user"]["nickname"] == "送礼大佬"
        assert card["user"]["fans_club_level"] == 8
        assert card["user"]["pay_grade_level"] == 35
        assert card["activity"]["gift_diamonds"] == 500
        assert card["activity"]["gift_count"] == 1
        assert card["activity"]["is_active"] is True
    finally:
        store.close()


def test_t126_manual_upload_contexts_prefill_description_with_room_title(tmp_path: Path, valid_media):
    """T126：模拟器单片与原始流单卷手动投稿 context 默认把本场直播间标题预填进 description。"""
    from dataclasses import replace
    from test_t112_origin_bilibili_submission import LOCAL, _make_env, _seed_origin_volume
    from test_session_deliveries import STARTED, add_job, capture, finish_worker, room
    from test_session_grading import archive as grade_archive, handoff as grade_handoff, start as grade_start
    from src.origin_stream import ledger as origin_ledger

    store, root, platform, runtime, _uploads, _deliveries, origin_mgr = _make_env(tmp_path)
    try:
        target = store.add_target("t126_anchor", auto_record=True, now=STARTED)
        origin_ledger.configure(store, target, enabled=True, min_tier=5, max_tier=5, now=STARTED)
        assert observe_room(store, target, room(), STARTED)
        key = (target, store.row("SELECT session_key FROM targets WHERE id=?", (target,))["session_key"])
        job = add_job(store, target, room(), STARTED)
        cap_dir = capture(store, job, root, first_media=STARTED + 2)
        fields = grade_start(store, job, cap_dir, valid_media, 1)
        grade_handoff(store, job, fields)
        grade_archive(store, job, 1)
        _seed_origin_volume(store, key, 1, published_at=STARTED + 30)
        with store.transaction() as db:
            db.execute(
                "UPDATE recording_sessions SET title='少爷 少奶奶终于开播了', title_step='done' WHERE target_id=? AND session_key=?",
                key,
            )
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
            sim_ctx = client.get(f"/api/uploads/simulator-volumes/context/{target}/{key[1]}/1", headers=LOCAL)
            assert sim_ctx.status_code == 200, sim_ctx.text
            assert sim_ctx.json()["defaults"]["description"] == "少爷 少奶奶终于开播了"

            org_ctx = client.get(f"/api/uploads/origin-volumes/context/{target}/{key[1]}/1", headers=LOCAL)
            assert org_ctx.status_code == 200, org_ctx.text
            assert org_ctx.json()["defaults"]["description"] == "少爷 少奶奶终于开播了"

            # T125：本机可只读回放已发布模拟器成片与已发布原始流分卷
            sim_media = client.get(f"/api/uploads/simulator-volumes/media/{target}/{key[1]}/1", headers=LOCAL)
            assert sim_media.status_code == 200
            assert sim_media.headers.get("content-type", "").startswith("video/mp4")
            assert len(sim_media.content) > 0
            org_media = client.get(f"/api/uploads/origin-volumes/media/{target}/{key[1]}/1", headers=LOCAL)
            assert org_media.status_code == 200
            assert org_media.headers.get("content-type", "").startswith("video/mp4")
    finally:
        store.close()


