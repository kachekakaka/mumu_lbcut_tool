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
    FrameTiming,
    MESSAGES_FILE,
    META_FILE,
    THOUSAND_HISTORY_FILE,
    THOUSAND_LATEST_FILE,
)
from src.companion.config import CompanionConfig, CompanionItems, save_companion_config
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
    # ADR 0032：榜单变更仅看去重后的人员名单集合，无有效标识且仅 mystery_man 枚举变动不触发快照变更
    assert not rank_entries_changed(entries, [dict(entries[0], mystery_man=4), *entries[1:]])
    assert rank_entries_changed(entries, [dict(entries[0], uid="900999"), *entries[1:]])


def test_thousand_ignores_placeholder_accounts():
    seats = [{"user_info": {"user_id": "0", "sec_id": "111111", "webcast_uid": " w1 "}}]
    body = json.dumps({"status_code": 0, "data": {"stalls": [{"seats": seats}]}}).encode()
    entry, = parse_thousand_rank(body, observed_at=1).entries
    assert (entry["uid"], entry["sec_uid"], entry["webcast_uid"]) == (None, None, "w1")


def test_rank_privacy_flags_separate_rank_hidden_from_mystery_and_anonymous():
    rows = [
        {"rank": "1", "is_hidden": True, "user": {"id_str": "101", "sec_uid": "MS4wLjAB_101", "webcast_uid": "w1", "nickname": "明文榜隐", "mystery_man": 1, "is_anonymous": False}},
        {"rank": "2", "is_hidden": False, "user": {"id_str": "111111", "sec_uid": "", "webcast_uid": "w2", "nickname": "奇特马甲", "mystery_man": 2, "is_anonymous": False}},
        {"rank": "3", "is_hidden": False, "user": {"id_str": "103", "sec_uid": "MS4wLjAB_103", "webcast_uid": "w3", "nickname": "匿名马甲", "mystery_man": 1, "is_anonymous": True}},
        {"rank": "4", "is_hidden": False, "user": {"id_str": "104", "sec_uid": "MS4wLjAB_104", "webcast_uid": "w4", "nickname": "普通观众", "mystery_man": 1, "is_anonymous": False}},
    ]
    body = json.dumps({"status_code": 0, "data": {"ranks": rows, "has_more": False}}).encode()
    entries = parse_audience34_rank(body, observed_at=1).entries
    assert [(e["rank_hidden"], e["is_anonymous"], e["mystery_man"], e["hidden"]) for e in entries] == [
        (True, False, 1, True),
        (False, False, 2, True),
        (False, True, 1, True),
        (False, False, 1, False),
    ]


def test_audience34_consolidates_duplicate_webcast_uid_on_parse_and_preserves_raw(tmp_path):
    from src.companion.archive_writer import CompanionArchiveWriter

    rows_v1 = [
        {"rank": "1", "score": "1", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_anon_1", "nickname": "懒***",
            "mystery_man": 1, "pay_grade": {"level": 49}, "fans_club": {"data": {"level": 5, "anchor_id": "9001"}},
        }},
        {"rank": "2", "score": "1", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_level", "nickname": "甲***", "mystery_man": 1,
        }},
        {"rank": "3", "score": "1", "is_hidden": False, "user": {
            "id_str": "8001", "sec_uid": "MS4wLjAB_8001", "webcast_uid": "w_conflict", "nickname": "冲突甲", "mystery_man": 1,
        }},
        {"rank": "4", "score": "0", "is_hidden": False, "user": {
            "id_str": "8002", "sec_uid": "MS4wLjAB_8002", "webcast_uid": "w_conflict", "nickname": "冲突乙", "mystery_man": 1,
        }},
        {"rank": "18", "score": "0", "is_hidden": False, "user": {
            "id_str": "1001", "sec_uid": "MS4wLjAB_1001", "webcast_uid": "w_anon_1", "nickname": "懒***",
            "mystery_man": 1, "pay_grade": {"level": 49}, "fans_club": {"data": {"level": 5, "anchor_id": "9001"}},
        }},
        {"rank": "19", "score": "0", "is_hidden": False, "user": {
            "id_str": "1002", "sec_uid": "MS4wLjAB_1002", "webcast_uid": "w_level", "nickname": "甲***",
            "mystery_man": 1, "pay_grade": {"level": 35}, "fans_club": {"data": {"level": 8, "anchor_id": "9001"}},
        }},
        {"rank": "20", "score": "0", "is_hidden": False, "user": {
            "id_str": "1003", "sec_uid": "MS4wLjAB_1003", "webcast_uid": "w_tail", "nickname": "尾排", "mystery_man": 1,
        }},
    ]
    raw_v1 = json.dumps({"status_code": 0, "data": {"ranks": rows_v1, "has_more": False, "total": 7}}).encode()
    parsed_v1 = parse_audience34_rank(raw_v1, observed_at=100.0, anchor_uid="9001")
    # 7 条输入中 2 组无冲突重复合并为各 1 条、1 组冲突保留 2 条 → 最终 5 条，且保留平台原 rank 不重排
    assert [e["rank"] for e in parsed_v1.entries] == ["1", "2", "3", "4", "20"]
    first, second = parsed_v1.entries[0], parsed_v1.entries[1]
    assert (first["uid"], first["sec_uid"], first["webcast_uid"], first["score"]) == ("1001", "MS4wLjAB_1001", "w_anon_1", "1")
    assert not first.get("id_placeholder")
    assert (second["uid"], second["sec_uid"], second["pay_grade_level"], second["fans_club_level"]) == ("1002", "MS4wLjAB_1002", 35, 8)
    assert [(parsed_v1.entries[2]["uid"], parsed_v1.entries[3]["uid"])] == [("8001", "8002")]

    # 写盘验证：业务文件 rank_34_latest / history 落盘即整合，raw/ 保留平台原始 7 行 JSON
    session_dir = tmp_path / "主播" / "2026-12-21_2000_1200"
    writer = CompanionArchiveWriter(
        recording_root=tmp_path,
        room_id="1200",
        session_key="room:1200",
        anchor_uid="9001",
        web_rid="live-a",
        nickname="主播",
        formal_session_dir=session_dir,
        raw_enabled=lambda: True,
    )
    try:
        assert writer.record_rank(parsed_v1, raw_body=raw_v1) is True
        # 下一轮同人改为单行有效返回，整合后人员集合完全一致，不刷出第 2 版假变动
        rows_v2 = [
            {"rank": "1", "score": "1", "is_hidden": False, "user": {
                "id_str": "1001", "sec_uid": "MS4wLjAB_1001", "webcast_uid": "w_anon_1", "nickname": "懒***", "mystery_man": 1,
            }},
            {"rank": "2", "score": "1", "is_hidden": False, "user": {
                "id_str": "1002", "sec_uid": "MS4wLjAB_1002", "webcast_uid": "w_level", "nickname": "甲***", "mystery_man": 1,
            }},
            rows_v1[2], rows_v1[3], rows_v1[6],
        ]
        raw_v2 = json.dumps({"status_code": 0, "data": {"ranks": rows_v2, "has_more": False}}).encode()
        parsed_v2 = parse_audience34_rank(raw_v2, observed_at=200.0, anchor_uid="9001")
        assert writer.record_rank(parsed_v2, raw_body=raw_v2) is False
        assert writer.audience34_changes == 1
    finally:
        writer.close()

    comp_dir = session_dir / COMPANION_SUBDIR
    latest = json.loads((comp_dir / AUDIENCE34_LATEST_FILE).read_text(encoding="utf-8"))
    assert len(latest["entries"]) == 5
    hist_lines = [json.loads(line) for line in (comp_dir / AUDIENCE34_HISTORY_FILE).read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(hist_lines) == 1 and len(hist_lines[0]["entries"]) == 5
    raw_files = list((comp_dir / "raw").glob("rank_34_*.jsonl.gz"))
    assert len(raw_files) == 1
    with gzip.open(raw_files[0], "rt", encoding="utf-8") as fh:
        raw_rec = json.loads(fh.readline())
    assert len(raw_rec["body"]["data"]["ranks"]) == 7


def test_audience34_same_snapshot_complementary_real_name_preserves_primary_alias():
    from src.companion.visitors import public_user, valid_name

    rows = [
        {"rank": "1", "score": "10", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_swap", "nickname": "神秘人七阶", "mystery_man": 2,
            "pay_grade": {"level": 30},
        }},
        {"rank": "15", "score": "0", "is_hidden": False, "user": {
            "id_str": "5001", "sec_uid": "MS4wLjAB_5001", "webcast_uid": "w_swap", "nickname": "张三", "mystery_man": 1,
            "pay_grade": {"level": 45},
        }},
        # 仅 sec_uid 冲突（uid 均缺失）必须触发冲突护栏拒并
        {"rank": "2", "score": "9", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "MS4wLjAB_SEC_A", "webcast_uid": "w_sec_conflict", "nickname": "甲", "mystery_man": 1,
        }},
        {"rank": "16", "score": "0", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "MS4wLjAB_SEC_B", "webcast_uid": "w_sec_conflict", "nickname": "乙", "mystery_man": 1,
        }},
        # 空昵称 mystery_man=2 主行 + 真实昵称次行：补齐兜底现场名，经过 valid_name/public_user 不丢真名
        {"rank": "3", "score": "8", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_blank_myst", "nickname": "", "mystery_man": 2,
        }},
        {"rank": "17", "score": "0", "is_hidden": False, "user": {
            "id_str": "5002", "sec_uid": "MS4wLjAB_5002", "webcast_uid": "w_blank_myst", "nickname": "李四", "mystery_man": 1,
        }},
        # 空昵称 is_anonymous=True 主行 + 默认 dou+数字 真名次行：保留兜底“匿名用户”且真名 dou+数字 不被反向误杀
        {"rank": "4", "score": "7", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_blank_anon", "nickname": "", "mystery_man": 1, "is_anonymous": True,
        }},
        {"rank": "18", "score": "0", "is_hidden": False, "user": {
            "id_str": "5003", "sec_uid": "MS4wLjAB_5003", "webcast_uid": "w_blank_anon", "nickname": "dou9876543", "mystery_man": 1,
        }},
        # dou+数字 占位同快照配对：合并有效号但保留 id_placeholder 防止 dou+数字 误入真名
        {"rank": "5", "score": "6", "is_hidden": False, "user": {
            "id_str": "111111", "sec_uid": "", "webcast_uid": "w_dou_pair", "nickname": "dou2171743", "mystery_man": 1,
        }},
        {"rank": "19", "score": "0", "is_hidden": False, "user": {
            "id_str": "5004", "sec_uid": "MS4wLjAB_5004", "webcast_uid": "w_dou_pair", "nickname": "dou2171743", "mystery_man": 1,
        }},
    ]
    body = json.dumps({"status_code": 0, "data": {"ranks": rows, "has_more": False}}).encode()
    entries = parse_audience34_rank(body, observed_at=1).entries
    assert [e["rank"] for e in entries] == ["1", "2", "16", "3", "4", "5"]

    swap, sec_a, sec_b, blank_myst, blank_anon, dou_pair = entries
    assert (swap["uid"], swap["sec_uid"], swap["pay_grade_level"]) == ("5001", "MS4wLjAB_5001", 45)
    assert swap["display_name"] == "神秘人七阶" and swap["nickname"] == "张三" and swap["mystery_man"] == 2
    assert not swap.get("id_placeholder")
    assert (sec_a["sec_uid"], sec_b["sec_uid"]) == ("MS4wLjAB_SEC_A", "MS4wLjAB_SEC_B")

    assert (blank_myst["display_name"], blank_myst["nickname"], blank_myst["uid"]) == ("神秘人", "李四", "5002")
    assert valid_name(blank_myst) == "李四" and public_user(blank_myst)["nickname"] == "李四"

    assert (blank_anon["display_name"], blank_anon["nickname"], blank_anon["uid"]) == ("匿名用户", "dou9876543", "5003")
    assert valid_name(blank_anon) == "dou9876543" and public_user(blank_anon)["nickname"] == "dou9876543"

    assert (dou_pair["uid"], dou_pair["sec_uid"], dou_pair.get("id_placeholder")) == ("5004", "MS4wLjAB_5004", True)
    assert valid_name(dou_pair) is None
    # 已分离的真实 dou+数字 昵称即使遇到现场 id_placeholder=True 也不被反向误杀
    assert valid_name({"display_name": "dou2171743", "nickname": "dou9876543", "id_placeholder": True}) == "dou9876543"


def test_audience30_consolidates_duplicate_webcast_uid_prefers_valid_non_mystery():
    from src.companion.parser import parse_audience30_rank

    rows = [
        {"rank": "5", "score": "10", "user": {"id_str": "111111", "sec_uid": "", "webcast_uid": "w30", "nickname": "占位", "mystery_man": 2}},
        {"rank": "5", "score": "0", "user": {"id_str": "3001", "sec_uid": "MS4wLjAB_3001", "webcast_uid": "w30", "nickname": "有效人", "mystery_man": 1}},
    ]
    body = json.dumps({"status_code": 0, "data": {"ranks": rows, "has_more": False}}).encode()
    entries = parse_audience30_rank(body, observed_at=1).entries
    assert len(entries) == 1
    assert entries[0]["uid"] == "3001" and entries[0]["sec_uid"] == "MS4wLjAB_3001"
    assert entries[0]["nickname"] == "有效人" and entries[0]["mystery_man"] == 1
    assert entries[0]["score"] is None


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

    def fetch_guest_ttwid(self) -> str:
        return "guest-ttwid-synthetic"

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
    manager.guest_gate.min_interval_sec = 0.0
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


@pytest.mark.parametrize("seconds,recovered", [(1.677, True), (10, False)])
def test_gap_endpoint_is_not_a_reconnection(tmp_path, seconds, recovered):
    from src.companion.manager import _SessionRunner

    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        now = [STARTED]
        mgr.clock = lambda: now[0]
        runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        tx.ws_hold_open = False
        async def retry(delay):
            now[0] += seconds
            tx.ws_hold_open = True
            if not recovered:
                runner.stop_event.set()
            return recovered
        runner._sleep_or_stop = retry
        try:
            task = asyncio.create_task(runner._ws_loop())
            if recovered:
                await _until(lambda: runner.writer.gaps or task.done())
                runner.stop_event.set()
            await asyncio.wait_for(task, 4)
            gap, = runner.writer.gaps
            assert gap["reason"] == "ws_disconnected" and gap["recovered"] is recovered
            assert gap["ended_at"] - gap["started_at"] == pytest.approx(seconds)
        finally:
            mgr.store.close()

    asyncio.run(run())


def test_only_companion_disabled_preserves_sealed_archive(tmp_path):
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: tx.sockets and tx.sockets[0].sent)
            with mgr.store.transaction() as db:
                db.execute("UPDATE companion_settings SET enabled=0,updated_at=?", (mgr.clock(),))
            await mgr.sync_once()
            await asyncio.wait_for(runner.task, 5)
            meta = json.loads((runner.writer.directory / META_FILE).read_bytes())
            assert meta["state"] == "stopped" and meta["capture_end_reason"] == "manual_disabled"
            assert meta["visitors_sealed"] and meta["message_count"]
            assert not mgr.store.row("SELECT 1 FROM companion_visitor_work")
            assert mgr.store.row("SELECT trusted_status FROM targets")["trusted_status"] == "live"
        finally:
            await mgr.shutdown()
            mgr.store.close()
    asyncio.run(run())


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
            target_t = now[0] + seconds
            paused.set()
            await release.wait()
            if now[0] < target_t:
                now[0] = target_t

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
            mgr.guest_gate.monotonic = lambda: now[0]
            mgr.guest_gate._sleep = wait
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


@pytest.mark.parametrize("winerror", [None, 5, 32, 33])
def test_atomic_json_retries_only_replace_once_per_temp(tmp_path, monkeypatch, winerror):
    from src.companion import archive_writer as writer
    dest = tmp_path / META_FILE
    dest.write_bytes(b"old")
    replace = writer.os.replace
    attempts, commits, waits = [], [], []

    def busy(src, dst):
        attempts.append(src)
        assert dst.read_bytes() == b"old"
        if len(attempts) < 3:
            exc = PermissionError(13, "busy") if winerror is None else OSError("busy")
            exc.winerror = winerror
            raise exc
        replace(src, dst)

    monkeypatch.setattr(writer, "_WINDOWS", True)
    monkeypatch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
    monkeypatch.setattr(writer.os, "replace", busy)
    writer._atomic_write_json(dest, {"version": 2}, before_replace=lambda: commits.append(1))
    assert len(attempts) == 3 and len(set(attempts)) == 1
    assert commits == [1] and waits == [.01, .02]
    assert json.loads(dest.read_bytes()) == {"version": 2} and not list(tmp_path.glob("*.tmp"))


@pytest.mark.parametrize("case", ["cancel", "deadline", "other_os", "disk_full", "callback"])
def test_atomic_json_never_publishes_after_cancellation_or_nonretryable_error(tmp_path, monkeypatch, case):
    from src.companion import archive_writer as writer
    dest = tmp_path / META_FILE
    dest.write_bytes(b"old")
    calls, waits = [], []
    error = PermissionError(13, "busy")
    if case == "disk_full":
        error.winerror = 112

    def fail(*args):
        calls.append(bool(args))
        raise error

    monkeypatch.setattr(writer, "_WINDOWS", case != "other_os")
    monkeypatch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: len(waits), sleep=waits.append))
    monkeypatch.setattr(writer.os, "replace", fail)
    if case == "cancel":
        writer._atomic_write_json(dest, {}, current=lambda: not waits)
    else:
        with pytest.raises(PermissionError) as caught:
            writer._atomic_write_json(dest, {}, before_replace=fail if case == "callback" else None)
        assert caught.value is error
    assert calls == [case != "callback"]
    assert waits == ([.01] if case in ("deadline", "cancel") else [])
    assert dest.read_bytes() == b"old" and not list(tmp_path.glob("*.tmp"))


@pytest.mark.parametrize("step", ["replace", "fsync", "mkstemp"])
def test_summary_write_failure_reports_safe_step_then_recovers(tmp_path, monkeypatch, caplog, step):
    from src.companion import archive_writer as writer
    from src.companion.manager import _SessionRunner

    async def run():
        mgr, _, _ = _capture_env(tmp_path)
        try:
            runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
            runner.writer.append_messages([dict(event_type="chat", received_at=STARTED)])
            runner.summary_needed.set()
            calls, waits = [], []

            def fail(*args, **kwargs):
                calls.append(1)
                exc = PermissionError(13, "private_marker", "sensitive_path")
                exc.winerror = 32
                if step == "mkstemp":
                    exc.errno = exc.winerror = "private_marker"
                raise exc

            async def stop_after_failure(seconds):
                assert seconds == 1
                return False

            with monkeypatch.context() as patch:
                patch.setattr(writer, "_WINDOWS", True)
                patch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=waits.append))
                patch.setattr(writer.tempfile if step == "mkstemp" else writer.os, step, fail)
                patch.setattr(runner, "_sleep_or_stop", stop_after_failure)
                await asyncio.wait_for(runner._summary_loop(), 3)
            assert len(calls) == (4 if step == "replace" else 1)
            assert waits == ([.01, .02, .04] if step == "replace" else [])
            codes = "errno=None winerror=None" if step == "mkstemp" else "errno=13 winerror=32"
            assert f"PermissionError step={step} {codes}" in caplog.text
            assert caplog.text.count("summary_failed") == 1
            assert "private_marker" not in caplog.text and "sensitive_path" not in caplog.text
            row = mgr.store.row("SELECT * FROM companion_sessions")
            assert (row["last_error_code"], row["last_error_detail"]) == ("summary_failed", "PermissionError")
            assert not list(runner.writer.directory.glob("*.tmp"))
            await asyncio.to_thread(runner._persist_summary)
            row = mgr.store.row("SELECT * FROM companion_sessions")
            assert row["message_count"] == 1 and row["last_error_code"] is None
        finally:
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
    clients = []
    orig = httpx.AsyncClient.__init__
    def init(self, *args, **kw):
        seen.append(kw["verify"])
        clients.append(self)
        orig(self, *args, **kw)
        assert not self.cookies
        self.cookies.set("test", "test")
    async def get(*args, **kw):
        raise ssl.SSLCertVerificationError("无效证书")
    monkeypatch.setattr(httpx.AsyncClient, "__init__", init)
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    async def run():
        transport = protocol.DefaultCompanionTransport()
        transport2 = protocol.DefaultCompanionTransport()
        request = PreparedRequest("https://example.test", {})
        try:
            results = await asyncio.gather(*(transport.http_get(request) for _ in range(5)), return_exceptions=True)
            assert all(isinstance(exc, ssl.SSLCertVerificationError) for exc in results)
            # 同一传输对象并发冷启动仅创建一个共享连接池，不覆盖泄漏旧客户端。
            assert len(clients) == 1
            with pytest.raises(ssl.SSLCertVerificationError):
                await transport2.http_get(request)
            assert len(clients) == 2
            assert len(set(seen)) == 1 and seen[0].check_hostname and seen[0].verify_mode == ssl.CERT_REQUIRED
        finally:
            await transport.aclose()
            await transport2.aclose()
        assert all(c.is_closed for c in clients)
    asyncio.run(run())


def test_verify_cookie_live_closes_owned_default_transport(monkeypatch):
    import httpx
    from src.companion.credentials import CredentialError, verify_cookie_live

    clients = []
    orig_init = httpx.AsyncClient.__init__

    def init(self, *args, **kw):
        clients.append(self)
        orig_init(self, *args, **kw)

    async def get(self, url, **kw):
        return httpx.Response(200, content=_me_ok_json("777001", "测试号"))

    async def fail_get(self, url, **kw):
        raise httpx.ConnectError("boom")

    monkeypatch.setattr(httpx.AsyncClient, "__init__", init)
    monkeypatch.setattr(httpx.AsyncClient, "get", get)
    account = asyncio.run(verify_cookie_live("sessionid=abc"))
    assert account.collector_uid == "777001"
    assert len(clients) == 1 and clients[0].is_closed

    monkeypatch.setattr(httpx.AsyncClient, "get", fail_get)
    with pytest.raises(CredentialError):
        asyncio.run(verify_cookie_live("sessionid=abc"))
    assert len(clients) == 2 and all(c.is_closed for c in clients)


def test_store_notify_wake_defers_until_outer_transaction_commits(tmp_path):
    import threading

    store = Store(tmp_path / "orchestrator.sqlite3")
    try:
        events: list[tuple[str, str | None]] = []

        def read_trusted_from_reader_thread(target_id: str) -> str | None:
            box: list[str | None] = []
            def _worker():
                row = store.row("SELECT trusted_status FROM targets WHERE id=?", (target_id,))
                box.append(row["trusted_status"] if row else None)
            t = threading.Thread(target=_worker)
            t.start()
            t.join()
            return box[0]

        target = store.add_target("live-a", auto_record=True)
        store.add_wake_listener(lambda: events.append(("wake", read_trusted_from_reader_thread(target))))

        # 回滚的外层事务不应触发唤醒
        with pytest.raises(RuntimeError):
            with store.transaction():
                store.notify_wake()
                raise RuntimeError("abort")
        assert events == []

        # 外层事务内嵌套调用 notify_wake（以及子保存点回滚），只在最外层提交后触发一次，且只读连接立即可见新快照
        meta = store.begin_observation(target, STARTED)
        with store.transaction():
            assert store.apply_observation(meta, room(number="1200"), 1)
            # 事务尚未提交，不应提前唤醒
            assert events == []
            try:
                with store.transaction():
                    store.notify_wake()
                    raise RuntimeError("inner rollback")
            except RuntimeError:
                pass
            assert events == []
        assert events == [("wake", "live")]
    finally:
        store.close()


@pytest.mark.parametrize("block", ["meta.json", "rank_34_latest.json", "database", "visitors"])
def test_ack_does_not_wait_for_summary_rank_or_database(tmp_path, monkeypatch, block):
    import threading
    from src.companion import archive_writer
    from contextlib import contextmanager
    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        ready, release = threading.Event(), threading.Event()
        original = archive_writer._atomic_write_json
        # 这里模拟摘要台账卡住。预置录像绑定，避免把首次建立绑定本身也拦截。
        if block == "database":
            archive.resolve_room_directory(mgr.store, mgr.runtime.config.output_dir, "9001", "1200",
                                           "测试主播", STARTED, "room:1200")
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
        if block == "visitors":
            from src.companion.visitor_archive import advance

            def slow_visitors(*args, **kwargs):
                ready.set()
                release.wait(6)
                return advance(*args, **kwargs)
            monkeypatch.setattr("src.companion.manager.advance", slow_visitors)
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


@pytest.mark.parametrize("video_first", [False, True])
def test_no_credential_or_valid_data_keeps_ledger_without_creating_directory(tmp_path, video_first):
    from src.companion.manager import _SessionRunner

    async def run():
        manager, _, tx = _capture_env(tmp_path)
        store, root = manager.store, manager.runtime.config.output_dir
        try:
            if video_first:
                formal = archive.resolve_room_directory(store, root, "9001", "1200", "测试主播", STARTED, "room:1200")
            # 仅启用需登录项且无凭据时（无可降级纯游客项），零请求且不建伴随目录。
            save_companion_config(
                manager.runtime.config.data_dir,
                CompanionConfig(
                    default_items=CompanionItems(
                        chat=False, member=False, social=False, fansclub=False, pk=False,
                        rank_34=False, rank_30=False, like_visitors=False,
                        gift=True, rank_thousand=True,
                    )
                ),
            )
            manager.credentials.clear()
            manager.notify_credential_updated()
            await manager.sync_once()
            runner, = manager._runners.values()
            await _until(lambda: store.row("SELECT 1 FROM companion_sessions WHERE last_error_code='credential_unconfigured'"))
            assert not tx.http_calls and not tx.ws_calls
            await manager.shutdown()
            assert runner.writer.directory is None
            assert store.row("SELECT directory FROM companion_sessions") == {"directory": None}
            assert not store.row("SELECT 1 FROM companion_visitor_work")
            assert not list(root.rglob(COMPANION_SUBDIR))
            if video_first:
                assert formal.is_dir() and not list(formal.iterdir())
            else:
                assert not root.exists() and not store.row("SELECT 1 FROM session_room_bindings")

            # 有凭据但只收到过滤项、过时结果和无效榜单时也不写目录。
            _set_account(manager, "777001")
            runner = _SessionRunner(manager, runner.spec)
            await runner._append_batch([SimpleNamespace(method="WebcastLikeMessage")],
                                       manager.gate.credential_version, FrameTiming())
            assert not runner.writer.record_rank(parse_thousand_rank(_thousand_json(), observed_at=STARTED),
                                                 current=lambda: False)
            async def invalid(_):
                return HttpResponse(200, {}, b'{"status_code":0,"data":{}}')
            tx.http_handler = invalid
            assert not await runner._fetch_rank_once("thousand", capture_phase="live")
            await asyncio.to_thread(runner._persist_summary, STARTED + 1)
            assert runner.writer.directory is None and not list(root.rglob(COMPANION_SUBDIR))
            assert not store.row("SELECT 1 FROM companion_visitor_work")
            assert len(store.rows("SELECT 1 FROM session_room_bindings")) == int(video_first)
        finally:
            await manager.shutdown()
            store.close()
    asyncio.run(run())


@pytest.mark.parametrize("source", ["thousand", "audience34"])
def test_rank_alone_binds_once_and_restart_without_video_preserves_archive(tmp_path, source):
    from src.companion.manager import _SessionRunner

    async def run():
        manager, _, _ = _capture_env(tmp_path)
        store = manager.store
        try:
            spec, = manager._discover_active_targets().values()
            runner = _SessionRunner(manager, spec)
            assert await runner._fetch_rank_once(source, capture_phase="live")
            directory = runner.writer.directory
            assert directory == Path(store.row("SELECT directory FROM session_room_bindings")["directory"]) / COMPANION_SUBDIR
            assert not (directory / MESSAGES_FILE).exists()
            await asyncio.to_thread(runner._persist_summary)
            first = json.loads((directory / META_FILE).read_text("utf8"))
            history, = directory.glob("*_history.jsonl")
            original = history.read_bytes()
            resumed = _SessionRunner(manager, spec)
            assert resumed.token == runner.token == first["visitor_generation"]
            assert resumed.writer.directory == directory
            assert await resumed._fetch_rank_once(source, capture_phase="live")
            await asyncio.to_thread(resumed._persist_summary, STARTED + 3)
            assert history.read_bytes() == original
            assert json.loads((directory / META_FILE).read_text("utf8"))["visitors_sealed"]
            assert (directory / "visitors.jsonl").stat().st_size > 0
            assert not store.row("SELECT 1 FROM recording_sessions")
            assert not store.row("SELECT 1 FROM companion_visitor_work")
            assert len(store.rows("SELECT 1 FROM session_room_bindings")) == 1
        finally:
            store.close()
    asyncio.run(run())


def test_first_message_rank_and_recording_share_one_directory_then_append_avoids_store_and_serial(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from src.companion.manager import _SessionRunner

    manager, target, _ = _capture_env(tmp_path)
    store, root = manager.store, manager.runtime.config.output_dir
    try:
        job = add_job(store, target, room(), STARTED)
        raw = capture(store, job, root) / "part_000001.mp4"
        start_clip(store, job, 1, raw, STARTED)
        row = store.row("SELECT * FROM jobs WHERE id=?", (job,))
        spec, = manager._discover_active_targets().values()
        writer = _SessionRunner(manager, spec).writer
        rank = parse_thousand_rank(_thousand_json(), observed_at=STARTED)
        batch = [dict(event_type="chat", received_at=STARTED, room_id="1200")]
        barrier = Barrier(3, timeout=5)
        def start(fn, *args):
            barrier.wait()
            return fn(*args)
        with ThreadPoolExecutor(max_workers=3) as pool:
            video = pool.submit(start, archive.directory_for, store, row)
            message = pool.submit(start, writer.append_messages, batch)
            board = pool.submit(start, writer.record_rank, rank)
            assert message.result(5) == 1 and board.result(5)
            parent = video.result(5)
            assert writer.directory == parent / COMPANION_SUBDIR
            assert store.rows("SELECT directory FROM session_room_bindings") == [{"directory": str(parent)}]
            assert store.row("SELECT recording_directory FROM recording_sessions")["recording_directory"] == str(parent)
            assert list(parent.parent.iterdir()) == [parent]
            assert (writer.directory / THOUSAND_LATEST_FILE).is_file()

            def forbidden(*args, **kwargs):
                pytest.fail("热写不得重新绑定目录或访问数据库")
            with monkeypatch.context() as patch, writer.serial:
                for name in ("row", "rows", "transaction", "read_snapshot"):
                    patch.setattr(store, name, forbidden)
                patch.setattr(writer, "_resolve_session_dir", forbidden)
                patch.setattr(writer, "_ensure_directory", forbidden)
                assert pool.submit(writer.append_messages, batch * 10).result(2) == 10
            assert len((writer.directory / MESSAGES_FILE).read_bytes().splitlines()) == 11
    finally:
        store.close()


def test_directory_error_does_not_ack_or_cache_failing_path_and_can_retry(tmp_path, monkeypatch):
    from src.companion.manager import _SessionRunner

    async def run():
        manager, _, tx = _capture_env(tmp_path)
        try:
            runner = _SessionRunner(manager, next(iter(manager._discover_active_targets().values())))
            version = manager.gate.credential_version
            with monkeypatch.context() as patch:
                patch.setattr(runner.writer, "_resolve_session_dir", lambda *_: tmp_path / "越界" / "1200")
                with pytest.raises(ValueError, match="目录"):
                    await runner._prepare_ack(tx.ws_frames[0], version)
            assert runner.writer.directory is None and not (tmp_path / "越界").exists()
            assert runner.writer.message_count == 0 and runner._first_batch
            assert await runner._prepare_ack(tx.ws_frames[0], version)
            assert runner.writer.message_count == 8 and not runner._first_batch
            await asyncio.to_thread(runner._persist_summary)
            file = runner.writer.directory / MESSAGES_FILE
            before = file.read_bytes()
            meta = runner.writer.directory / META_FILE
            meta.write_text('{"room_id":"1201","anchor_uid":"9001"}', encoding="utf8")
            with pytest.raises(ValueError, match="归属"):
                _SessionRunner(manager, runner.spec)
            assert file.read_bytes() == before
        finally:
            manager.store.close()
    asyncio.run(run())


@pytest.mark.parametrize("elapsed", [499, 500])
def test_frame_diagnostics_exact_threshold_and_private_stage_times(tmp_path, monkeypatch, caplog, elapsed):
    from contextlib import contextmanager
    from src.companion import archive_writer, manager as capture_manager

    mgr, _, tx = _capture_env(tmp_path)
    save_companion_config(
        mgr.runtime.config.data_dir,
        CompanionConfig(default_items=CompanionItems(like_visitors=False)),
    )
    try:
        runner = capture_manager._SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        ticks = [0]
        timer = SimpleNamespace(perf_counter=lambda: ticks[0] / 1000)
        monkeypatch.setattr(capture_manager, "time", timer)
        monkeypatch.setattr(archive_writer, "time", timer)

        def delay(obj, name, ms):
            original = getattr(obj, name)
            def timed(*args, **kwargs):
                ticks[0] += ms
                return original(*args, **kwargs)
            monkeypatch.setattr(obj, name, timed)

        delay(capture_manager, "decode_push_frame", 10)
        delay(capture_manager, "_disk", 20)
        delay(capture_manager, "parse_webcast_message", 1)
        delay(runner.writer, "_resolve_session_dir", 100)
        delay(archive_writer, "separate_partial_line", 60)
        delay(capture_manager, "build_ack_frame", elapsed - 399)
        original_lock, original_open = runner.writer._lock, Path.open

        @contextmanager
        def lock():
            ticks[0] += 50
            with original_lock:
                yield

        class _SlowWriteStream:
            def __init__(self, inner):
                self._inner = inner

            def write(self, data):
                return self._inner.write(data)

            def flush(self):
                self._inner.flush()
                ticks[0] += 150

            def __getattr__(self, name):
                return getattr(self._inner, name)

        def slow_open(path, *args, **kwargs):
            return _SlowWriteStream(original_open(path, *args, **kwargs))

        monkeypatch.setattr(runner.writer, "_lock", lock())
        monkeypatch.setattr(Path, "open", slow_open)
        with caplog.at_level("WARNING", logger=capture_manager.__name__):
            assert asyncio.run(runner._prepare_ack(tx.ws_frames[0], mgr.gate.credential_version))
        assert ticks == [elapsed]
        logs = [r for r in caplog.records if r.name == capture_manager.__name__]
        if elapsed < 500:
            assert not logs
        else:
            record, = logs
            assert record.levelname == "WARNING"
            assert record.getMessage() == (
                "伴随慢帧 room_id=1200 messages=9 written=8 first_dir=True decode_ms=10.000 queue_ms=20.000 "
                "parse_ms=9.000 resolve_ms=100.000 lock_wait_ms=50.000 io_open_ms=60.000 "
                "io_write_ms=150.000 total_ms=500.000"
            )
    finally:
        runner.writer._lock = original_lock
        runner.writer.close()
        mgr.store.close()


def test_rank_10014_without_natural_evidence_is_deferred_even_in_final_refresh(tmp_path):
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
            pending = runner.health.sources["thousand"]["pending"]
            assert pending["deadline"] - pending["at"] == 70
            assert runner.health.reconcile({}, pending["deadline"], runner.scan, closing=True)
            assert "10014" in runner.health.error()[1]
        finally:
            mgr.store.close()
    asyncio.run(run())


def test_restart_reconciles_only_complete_valid_messages(tmp_path):
    from src.companion.archive_writer import CompanionArchiveWriter
    from src.companion.reader import _ParsedRoomCache
    args = dict(recording_root=tmp_path, room_id="1200", session_key="room:1200",
                anchor_uid="9001", web_rid="live-a", nickname="主播", formal_session_dir=tmp_path / "主播" / "1200")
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
    assert writer.message_count == len(cache.offsets) == 2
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
    third_same_users = parse_thousand_rank(_thousand_json(score="1500", avatar_sig="sig-2"), observed_at=1120.0)
    fourth_new_user = parse_thousand_rank(
        json.dumps({"status_code": 0, "data": {"stalls": [{"online": True, "seats": [{"rank": "1", "score": "1500", "user_info": {"user_id": "999001", "nick_name": "新上榜"}}]}]}}).encode("utf-8"),
        observed_at=1180.0,
    )
    assert not rank_entries_changed(first.entries, second.entries)
    assert not rank_entries_changed(second.entries, third_same_users.entries)
    assert rank_entries_changed(second.entries, fourth_new_user.entries)
    assert first.groups == [{"index": 0, "online": True, "count": 1}, {"index": 1, "online": False, "count": 1}]

    a1 = parse_audience34_rank(_audience34_json(score="800", avatar_sig="x1"), observed_at=1000.0)
    a2 = parse_audience34_rank(_audience34_json(score="800", avatar_sig="x2"), observed_at=1120.0)
    a3_same_users = parse_audience34_rank(_audience34_json(score="900", avatar_sig="x2"), observed_at=1240.0)
    a4_new_user = parse_audience34_rank(
        json.dumps({"status_code": 0, "data": {"total": "21", "has_more": False, "ranks": [{"rank": "1", "score": "900", "user": {"id_str": "999002", "nickname": "新人34"}}]}}).encode("utf-8"),
        observed_at=1300.0,
    )
    assert not rank_entries_changed(a1.entries, a2.entries)
    assert not rank_entries_changed(a2.entries, a3_same_users.entries)
    assert rank_entries_changed(a2.entries, a4_new_user.entries)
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
        formal_session_dir=tmp_path / "主播甲" / "1200",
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
                    # 若误补拉千钻，分数变更会暴露在历史档案中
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

            # 1) 首片尚未产生，伴随已按房间独立绑定正式目录。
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

            bound = store.row("SELECT * FROM session_room_bindings")
            assert (bound["recording_root"], bound["anchor_uid"], bound["room_id"]) == (str(root), "9001", "1200")
            formal = Path(bound["directory"])
            assert formal.name == "2026-11-20_2009_1200" and Path(row["directory"]) == formal / COMPANION_SUBDIR
            messages = formal / COMPANION_SUBDIR / MESSAGES_FILE
            file_id = messages.stat().st_ino
            assert not (root / "_录制中").exists()
            assert not store.row("SELECT 1 FROM recording_sessions")

            # 2) 首片和退出后续录都使用原目录，片号连续，消息文件不重建。
            job1 = add_job(store, target, room(number="1200"), STARTED + 1)
            dir1 = capture(store, job1, root, first_media=STARTED + 2)
            raw1 = dir1 / "part_000001.mp4"
            from test_session_deliveries import publish_volumes
            start_clip(store, job1, 1, raw1, STARTED + 2)
            finish_clip(store, job1, 1, raw1, STARTED + 4)
            publish_volumes(store, now=STARTED + 5)
            finish_worker(store, job1, STARTED + 6, code=20)
            await mgr.sync_once()

            session_dir = Path(store.row("SELECT recording_directory FROM recording_sessions WHERE target_id=?", (target,))["recording_directory"])
            comp_dir = session_dir / COMPANION_SUBDIR
            assert session_dir == formal and (formal / "001.mp4").is_file()
            with store.read_snapshot() as db:
                current = db.execute("SELECT * FROM targets WHERE id=?", (target,)).fetchone()
                previous = archive.continuation_rows(db, current)
            assert len(previous) == 1 and archive.continuation_problem(previous, current) is None
            job2 = add_job(store, target, room(number="1200"), STARTED + 7)
            assert job2 and job2 != job1
            raw2 = capture(store, job2, root, first_media=STARTED + 8) / "part_000001.mp4"
            start_clip(store, job2, 1, raw2, STARTED + 8)
            finish_clip(store, job2, 1, raw2, STARTED + 10)
            publish_volumes(store, now=STARTED + 11)
            finish_worker(store, job2, STARTED + 12, code=20)
            assert (formal / "002.mp4").is_file()
            assert [p for p in formal.parent.iterdir() if p.is_dir()] == [formal]
            assert messages.stat().st_ino == file_id and len(store.rows("SELECT * FROM session_room_bindings")) == 1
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

            assert messages.stat().st_ino == file_id and meta_mid["message_count"] >= 10
            assert Path(row["directory"]) == comp_dir
            # 4) 自然下播只补 34 榜。
            before_end = thousand_calls[0], aud34_calls[0]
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
            assert len(t_hist) == 1 and t_hist[0]["capture_phase"] == "live"
            assert (thousand_calls[0], aud34_calls[0]) == (before_end[0], before_end[1] + 1)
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
            live_dir = Path(r1500["directory"])
            assert (live_dir / MESSAGES_FILE).is_file() and live_dir.parent != formal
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
            assert no_video_dir == live_dir
            assert (no_video_dir / "visitors.jsonl").is_file()
            assert json.loads((no_video_dir / META_FILE).read_text(encoding="utf8"))["visitors_sealed"]
            assert not store.row("SELECT 1 FROM jobs WHERE room_id='1500'")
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
            # 非本机回环来源拒绝（不重入 lifespan，避免同 app 重复启停清除主客户端唤醒监听）
            lan_client = TestClient(app, base_url="http://127.0.0.1:8000", client=("192.168.1.9", 50000))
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


@pytest.mark.parametrize("reason", ["natural", "manual", "shutdown", "other_room", "yield"])
def test_only_current_natural_end_requests_one_final_audience34(tmp_path, reason):
    from src.companion.manager import _SessionRunner

    async def replay():
        manager, target, _ = _capture_env(tmp_path)
        try:
            runner = _SessionRunner(manager, next(iter(manager._discover_active_targets().values())))
            requests = []

            async def record(source, *, capture_phase, timeout):
                requests.append((source, capture_phase, timeout))
                return True

            runner._fetch_rank_once = record
            runner.natural_end = reason != "yield"
            runner.manual_disabled = reason == "manual"
            runner.shutdown_requested = reason == "shutdown"
            for tick in (20, 35):
                observe_room(manager.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED + tick)
            if reason == "other_room":
                with manager.store.transaction() as db:
                    db.execute("UPDATE targets SET room_id='1201' WHERE id=?", (target,))
            runner.stop_event.set()
            await runner.run()
            assert requests == ([("audience34", "after_end", 10)] if reason == "natural" else [])
            assert not manager.store.row("SELECT 1 FROM companion_visitor_work")
            assert runner.writer.directory is None
            assert not manager.store.row("SELECT 1 FROM session_room_bindings")
            assert not manager.runtime.config.output_dir.exists()
        finally:
            manager.store.close()

    asyncio.run(replay())


@pytest.mark.parametrize("interrupt", [None, RoomStatus.UNKNOWN, RoomStatus.LIVE])
def test_10014_uses_intervening_observations_without_a_recording_job(tmp_path, monkeypatch, interrupt):
    from src.companion import rank_health
    from src.orchestrator import storage
    import time

    manager, target, _ = _capture_env(tmp_path)
    try:
        now = [STARTED + 1]
        monkeypatch.setattr(storage, "time", SimpleNamespace(time=lambda: now[0], monotonic=time.monotonic))
        spec = next(iter(manager._discover_active_targets().values()))
        observe_room(manager.store, target, room(), STARTED + .1, ended_interval=10)
        live = rank_health.snapshot(manager.store, spec)
        assert live["last_live"] == STARTED + 1
        health = rank_health.RankHealth()
        health.defer("thousand", STARTED + 20, live, scan=30)
        # 即使两次伴随巡检之间已经再次确认下播，也不能略过中途的未知或复播。
        if interrupt is not None:
            now[0] = STARTED + 24
            sample = room() if interrupt == RoomStatus.LIVE else ResolvedRoom("live-a", interrupt)
            observe_room(manager.store, target, sample, STARTED + 23, ended_interval=10)
        for at in (30, 60):
            now[0] = STARTED + at + .5
            observe_room(manager.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"),
                         STARTED + at, ended_interval=10)
        observed = rank_health.snapshot(manager.store, spec)
        assert observed["natural"] and observed["first_end"] == STARTED + 30
        assert observed["confirmed"] == STARTED + 60.5
        assert health.reconcile(observed, STARTED + 61, 30, closing=True)
        assert health.error()[0] == ("thousand_parse_failed" if interrupt is not None else None)
        assert not manager.store.row("SELECT 1 FROM jobs")
    finally:
        manager.store.close()


@pytest.mark.parametrize(
    "stop_reason,expect_natural",
    [
        ("preempted", True),
        ("rebind_switch", True),
        ("scheduler_shutdown", True),
        ("simulator_disabled", True),
        ("manual_stop", False),
    ],
)
def test_t159_rank_health_natural_exempts_handoff_and_shutdown_stops(
    tmp_path, monkeypatch, stop_reason, expect_natural
):
    """T159：中途经历抢占、换绑、主控重启或单关模拟器后自然下播时，10014 榜单响应正常豁免不误报。"""
    from src.companion import rank_health
    from src.orchestrator import storage
    import time

    manager, target, _ = _capture_env(tmp_path)
    try:
        now = [STARTED + 1]
        monkeypatch.setattr(storage, "time", SimpleNamespace(time=lambda: now[0], monotonic=time.monotonic))
        spec = next(iter(manager._discover_active_targets().values()))
        observe_room(manager.store, target, room(), STARTED + .1, ended_interval=10)
        with manager.store.transaction() as db:
            db.execute(
                """INSERT INTO jobs(id,target_id,session_key,room_id,status,stop_reason,exit_code,created_at,ended_at)
                   VALUES('job-handoff',?,?,'1200','finished',?,0,?,?)""",
                (target, spec.session_key, stop_reason, STARTED + 2, STARTED + 10),
            )
        live = rank_health.snapshot(manager.store, spec)
        health = rank_health.RankHealth()
        health.defer("thousand", STARTED + 20, live, scan=30)
        for at in (30, 60):
            now[0] = STARTED + at + .5
            observe_room(
                manager.store,
                target,
                ResolvedRoom("live-a", RoomStatus.ENDED, "1200"),
                STARTED + at,
                ended_interval=10,
            )
        observed = rank_health.snapshot(manager.store, spec)
        assert bool(observed["natural"]) is expect_natural
        assert health.reconcile(observed, STARTED + 61, 30, closing=True)
        if expect_natural:
            assert health.error() == (None, None)
        else:
            assert health.error()[0] == "thousand_parse_failed"
    finally:
        manager.store.close()


def test_fansclub_and_social_extract_common_display_text():
    """粉丝团与关注/分享优先提取平台 common.display_text 原话，缺失时回退默认文案。"""
    from src.companion.parser import parse_webcast_message

    proto = load_webcast_proto()

    def _raw(method: str, msg_id: int, payload_msg) -> object:
        raw = proto.Message()
        raw.method = method
        raw.msg_id = msg_id
        raw.payload = payload_msg.SerializeToString()
        return raw

    # 1. 粉丝团：content 为空时读取 common.display_text
    fc = proto.FansclubMessage()
    fc.common.room_id = 1200
    fc.common.create_time = 1700000001000
    fc.common.display_text.default_pattern = "{0:user}升级到 {1:string} 级粉丝团"
    p0 = fc.common.display_text.pieces.add()
    p0.user_value.user.nickname = "蝉鸣半夏"
    p1 = fc.common.display_text.pieces.add()
    p1.string_value = "9"
    fc.user.id = "8801"
    fc.user.nickname = "蝉鸣半夏"
    fc.action = 2
    parsed_fc = parse_webcast_message(_raw("WebcastFansclubMessage", 901, fc), room_id="1200", received_at=100.0)
    assert parsed_fc is not None
    assert parsed_fc["content"] == "升级到 9 级粉丝团"

    # 2. 粉丝团：首段为纯 string 占位符时不误删
    fc_str = proto.FansclubMessage()
    fc_str.common.room_id = 1200
    fc_str.common.display_text.default_pattern = "点亮了 {0:string} 级粉丝灯牌"
    ps = fc_str.common.display_text.pieces.add()
    ps.string_value = "5"
    fc_str.user.id = "8802"
    fc_str.user.nickname = "灯牌观众"
    parsed_fc_str = parse_webcast_message(_raw("WebcastFansclubMessage", 902, fc_str), room_id="1200", received_at=101.0)
    assert parsed_fc_str is not None
    assert parsed_fc_str["content"] == "点亮了 5 级粉丝灯牌"

    # 3. 粉丝团：content 有值优先用 content；两者都空回退「粉丝团通知」
    fc_direct = proto.FansclubMessage()
    fc_direct.common.room_id = 1200
    fc_direct.user.id = "8803"
    fc_direct.user.nickname = "直出观众"
    fc_direct.content = "加入粉丝团"
    assert parse_webcast_message(_raw("WebcastFansclubMessage", 903, fc_direct), room_id="1200", received_at=102.0)["content"] == "加入粉丝团"

    fc_empty = proto.FansclubMessage()
    fc_empty.common.room_id = 1200
    fc_empty.user.id = "8804"
    fc_empty.user.nickname = "空文案观众"
    assert parse_webcast_message(_raw("WebcastFansclubMessage", 904, fc_empty), room_id="1200", received_at=103.0)["content"] == "粉丝团通知"

    # 4. 关注/分享：优先提取 common.display_text，缺失时回退 action 默认文案
    soc = proto.SocialMessage()
    soc.common.room_id = 1200
    soc.common.display_text.default_pattern = "{0:user}把直播间分享给了好友"
    sp0 = soc.common.display_text.pieces.add()
    sp0.user_value.user.nickname = "分享粉"
    soc.user.id = "8805"
    soc.user.nickname = "分享粉"
    soc.action = 3
    parsed_soc = parse_webcast_message(_raw("WebcastSocialMessage", 905, soc), room_id="1200", received_at=104.0)
    assert parsed_soc is not None
    assert parsed_soc["content"] == "把直播间分享给了好友"

    soc_fallback = proto.SocialMessage()
    soc_fallback.common.room_id = 1200
    soc_fallback.user.id = "8806"
    soc_fallback.user.nickname = "关注粉"
    soc_fallback.action = 1
    assert parse_webcast_message(_raw("WebcastSocialMessage", 906, soc_fallback), room_id="1200", received_at=105.0)["content"] == "关注了主播"


def test_companion_error_diagnostics_include_integer_codes_and_never_leak_paths(tmp_path, monkeypatch, caplog):
    from src.companion import archive_repair, raw_archive

    bad = PermissionError(13, "private_marker", r"E:\secret\raw.bin.gz")
    bad.winerror = 32
    assert archive_repair.failure(bad) == ("temporary", "PermissionError_32")

    spoofed = PermissionError(13, "private_marker", r"E:\secret\raw.bin.gz")
    spoofed.winerror = "private_marker"
    spoofed.errno = "private_marker"
    assert archive_repair.failure(spoofed) == ("temporary", "PermissionError")

    writer = raw_archive.RawArchiveWriter(disk_floor_bytes=1024)
    monkeypatch.setattr(raw_archive.shutil, "disk_usage", lambda _p: (_ for _ in ()).throw(bad))
    with caplog.at_level("WARNING"):
        assert writer.write_ws(tmp_path, 1, b"payload", 100.0) is False
    assert "PermissionError(winerror=32, errno=13)" in caplog.text
    assert "private_marker" not in caplog.text and "secret" not in caplog.text

    # companion/manager 的游客封口异常携带 sqlite_errorcode 且不泄露路径或自定义正文。
    from src.companion import manager as comp_mgr
    from src.companion.manager import _SessionRunner
    mgr, _, _ = _capture_env(tmp_path / "mgr")
    try:
        runner = _SessionRunner(mgr, next(iter(mgr._discover_active_targets().values())))
        sql_exc = sqlite3.OperationalError("private_marker E:\\secret\\db.sqlite")
        sql_exc.sqlite_errorcode = 5
        monkeypatch.setattr(comp_mgr, "advance", lambda *a, **kw: (_ for _ in ()).throw(sql_exc))
        runner._advance_visitors(True)
        assert "OperationalError(sqlite=5)" in (runner.visitor_error or "")
        assert "private_marker" not in (runner.visitor_error or "") and "secret" not in (runner.visitor_error or "")
    finally:
        mgr.store.close()


def test_t151_single_pass_wire_decode_equivalence_and_zero_reflection(monkeypatch):
    """T151：全类型互动消息与点赞提取走单遍 wire 解码，不触发动态 Protobuf ParseFromString，输出逐字段等价。"""
    from src.companion import parser as comp_parser
    from src.companion.parser import decode_push_frame, parse_like_visitor, parse_webcast_message
    from src.companion.protocol import load_webcast_proto

    proto = load_webcast_proto()
    frame_bytes = _build_all_message_types_frame(1200)
    decoded_frame = decode_push_frame(frame_bytes)

    # 额外构造含 emoji_content 模板、GiftMessage to_user、LightGiftMessage gift_info 与 Member display_text 的边界消息
    extra_msgs = []
    emoji = proto.EmojiChatMessage()
    emoji.common.room_id = 1200
    emoji.common.create_time = 1763640551000
    emoji.user.CopyFrom(_make_user(proto, 3001, "MS4wLjAB_em", "表情观众"))
    emoji.emoji_id = 778899
    emoji.emoji_content.default_pattern = "发送了{0:string}给{1:user}"
    p0 = emoji.emoji_content.pieces.add()
    p0.string_value = "[比心]"
    p1 = emoji.emoji_content.pieces.add()
    p1.user_value.user.nickname = "主播小美"
    em_raw = proto.Message()
    em_raw.method = "WebcastEmojiChatMessage"
    em_raw.msg_id = 9101
    em_raw.payload = emoji.SerializeToString()
    extra_msgs.append(em_raw)

    lg = proto.LightGiftMessage()
    lg.common.room_id = 1200
    lg.common.create_time = 1763640552000
    lg.group_count = 1
    lg.repeat_count = 3
    lg.combo_count = 3
    lg.to_user_id = 9001
    lg.count = 3
    lg.gift_info.gift_id = 606
    lg.gift_struct.id = 505
    lg.gift_struct.name = "轻量玫瑰"
    lg.gift_struct.diamond_count = 10
    lg_raw = proto.Message()
    lg_raw.method = "WebcastLightGiftMessage"
    lg_raw.msg_id = 9102
    lg_raw.payload = lg.SerializeToString()
    extra_msgs.append(lg_raw)

    like = proto.LikeMessage()
    like.common.room_id = 1200
    like.user.CopyFrom(_make_user(proto, 3002, "MS4wLjAB_lk", "点赞用户"))
    like.count = 5
    lk_raw = proto.Message()
    lk_raw.method = "WebcastLikeMessage"
    lk_raw.msg_id = 9103
    lk_raw.payload = like.SerializeToString()

    # 封堵 parse_webcast_message / parse_like_visitor 内部的 load_webcast_proto，确保零动态反射调用
    monkeypatch.setattr(
        comp_parser,
        "load_webcast_proto",
        lambda: (_ for _ in ()).throw(AssertionError("高频消息解析不得调用 load_webcast_proto 反射")),
    )

    all_parsed = [
        parse_webcast_message(m, room_id="1200", received_at=1763640555.0, anchor_uid="9001")
        for m in (*decoded_frame.messages, *extra_msgs)
    ]
    non_none = [m for m in all_parsed if m is not None]
    types_seen = {m["event_type"] for m in non_none}
    assert {"chat", "emoji_chat", "gift", "light_gift", "member", "social", "fansclub"} <= types_seen

    em_out = next(m for m in non_none if m["message_id"] == "9101")
    assert em_out["content"] == "发送了[比心]给主播小美"
    assert em_out["detail"] == {"emoji_id": "778899"}
    assert em_out["sender"]["uid"] == "3001" and em_out["sender"]["nickname"] == "表情观众"

    lg_out = next(m for m in non_none if m["message_id"] == "9102")
    assert lg_out["content"] == "轻量玫瑰"
    assert lg_out["detail"]["gift_id"] == 606
    assert lg_out["detail"]["diamond_count"] == 10
    assert lg_out["detail"]["to_user_id"] == "9001"
    assert lg_out["detail"]["sender_unavailable"] is True

    lk_out = parse_like_visitor(lk_raw, received_at=1763640556.0, anchor_uid="9001")
    assert lk_out is not None
    assert lk_out["user"]["uid"] == "3002" and lk_out["user"]["nickname"] == "点赞用户"


def test_t151_dedicated_write_pool_coalesced_frames_lockfree_raw_and_zero_stat_config(tmp_path, monkeypatch):
    """T151：默认读线程池满载阻塞下 WS 落盘与 ACK 不卡死；积压帧合并写盘并有序回 ACK；锁外 gzip 完整回读；配置零 stat。"""
    import concurrent.futures
    import threading
    from src.companion import config as comp_config
    from src.companion.raw_archive import RawArchiveWriter, iter_raw_ws_records

    # 1) 锁外 gzip 分块压缩（超过 64 KiB 阈值 + 并发 flush/close）逐字节完整回读
    raw_writer = RawArchiveWriter(disk_floor_bytes=0)
    raw_dir_parent = tmp_path / "raw_case"
    raw_dir_parent.mkdir()
    chunks = [bytes([i % 251]) * 20_000 for i in range(6)]  # 120 KiB -> 触发多次锁外压缩
    for idx, ch in enumerate(chunks):
        assert raw_writer.write_ws(raw_dir_parent, 1, ch, 1000.0 + idx)
    raw_writer.flush()
    raw_writer.close()
    ws_files = list((raw_dir_parent / "raw").glob("ws_*.bin.gz"))
    assert len(ws_files) == 1
    recovered = [rec.payload for rec in iter_raw_ws_records(ws_files[0])]
    assert recovered == chunks

    # 2) 默认读线程池完全阻塞时，CompanionManager 仍能在专用写池上完成 WS 多帧合并落盘与有序 ACK，且每帧零 stat
    async def check_isolation():
        mgr, _, tx = _capture_env(tmp_path / "iso")
        # 预置 5 帧积压消息
        tx.ws_frames = [_build_all_message_types_frame(1200) for _ in range(5)]
        # 配置读取先预热一次，随后统计后续 50 次 current_config 触发的 stat 次数应为 0
        _ = mgr.current_config()
        stat_calls = 0
        orig_stat = comp_config._stat_stamp

        def spy_stat(p):
            nonlocal stat_calls
            stat_calls += 1
            return orig_stat(p)

        monkeypatch.setattr(comp_config, "_stat_stamp", spy_stat)
        for _ in range(50):
            _ = mgr.current_config()
        assert stat_calls == 0

        # 更新配置后无需 stat 即可感知新配置，notify_config_updated 后亦立即生效
        updated = comp_config.CompanionConfig(thousand_interval_sec=45)
        comp_config.save_companion_config(mgr.runtime.config.data_dir, updated)
        assert mgr.current_config().thousand_interval_sec == 45

        # 先让伴随采集建连就绪（使用与 websockets 12 一致的 .messages 队列协议），再把默认读池彻底占满阻塞
        from collections import deque
        from contextlib import asynccontextmanager

        class _QueuedWS:
            def __init__(self):
                self.messages: deque[bytes] = deque()
                self.sent: list[bytes] = []
                self._ready = asyncio.Event()
                self._closed = False

            def push_batch(self, frames: list[bytes]) -> None:
                self.messages.extend(frames)
                self._ready.set()

            async def recv(self) -> bytes:
                while not self.messages:
                    if self._closed:
                        raise ConnectionResetError("closed")
                    self._ready.clear()
                    await self._ready.wait()
                return self.messages.popleft()

            async def send(self, data: bytes) -> None:
                self.sent.append(data)

        live_ws = _QueuedWS()
        connected = asyncio.Event()

        @asynccontextmanager
        async def queued_ws_connect(req, *, timeout: float = 15.0):
            connected.set()
            try:
                yield live_ws
            finally:
                live_ws._closed = True
                live_ws._ready.set()

        tx.ws_connect = queued_ws_connect
        await mgr.sync_once()
        await asyncio.wait_for(connected.wait(), timeout=3.0)

        loop = asyncio.get_running_loop()
        tiny_default = concurrent.futures.ThreadPoolExecutor(max_workers=2, thread_name_prefix="fake-read-pool")
        loop.set_default_executor(tiny_default)
        release_blockers = threading.Event()
        started_blockers = threading.Event()
        entered = {"n": 0}
        entered_lock = threading.Lock()

        def blocker():
            with entered_lock:
                entered["n"] += 1
                if entered["n"] >= 2:
                    started_blockers.set()
            release_blockers.wait(8.0)

        blocker_futs = [loop.run_in_executor(None, blocker) for _ in range(2)]
        await _until(started_blockers.is_set)
        try:
            # 此时默认线程池已 100% 卡死，一次性推入 5 帧积压 WS，专用写池仍应毫秒级合并落盘并按序回齐 5 个 ACK
            runner = next(iter(mgr._runners.values()))
            append_calls = 0
            orig_append = runner.writer.append_messages

            def spy_append(*args, **kwargs):
                nonlocal append_calls
                append_calls += 1
                return orig_append(*args, **kwargs)

            monkeypatch.setattr(runner.writer, "append_messages", spy_append)
            sample_frame = _build_all_message_types_frame(1200)
            live_ws.push_batch([sample_frame for _ in range(5)])
            await _until(lambda: len(live_ws.sent) == 5, timeout=3.0)
            assert runner.writer.message_count >= 40
            assert len(live_ws.sent) == 5
            assert append_calls == 1  # 5 帧积压合并为单次 .jsonl 落盘！
        finally:
            release_blockers.set()
            await asyncio.gather(*blocker_futs, return_exceptions=True)
            await mgr.shutdown()
            tiny_default.shutdown(wait=True)
            mgr.store.close()

    asyncio.run(check_isolation())

