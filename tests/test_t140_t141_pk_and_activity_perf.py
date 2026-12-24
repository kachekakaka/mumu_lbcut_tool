"""T140（PK 写端去重防倒退节流 + 读端增量投影）与 T141（消息活跃度增量追尾）端到端测试。"""
from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.companion.archive_writer import CompanionArchiveWriter, MESSAGES_FILE, PK_EVENTS_FILE
from src.companion.config import CompanionItems
from src.companion.manager import _SessionRunner
from src.companion.parser import ParsedRank
from src.companion.pk_parser import pk_dedupe_signature
from src.companion.pk_projection import build_battles_from_records
from src.companion.reader import CompanionRoomReader
from src.companion.visitors import book_path, connect, observe
from test_companion_rooms_api import _add_live_target, _setup_app
from test_t134_pk_companion import _build_battle_start_payload, _build_scores_payload


def test_pk_dedupe_signature_ignores_anchor_order():
    pk_a = {
        "kind": "scores",
        "scores": [
            {"anchor_id": "200", "value": "50", "display": "50", "battle_rank": 2, "team_id": None, "team_score": None},
            {"anchor_id": "100", "value": "80", "display": "80", "battle_rank": 1, "team_id": None, "team_score": None},
        ],
    }
    pk_b = {
        "kind": "scores",
        "scores": list(reversed(pk_a["scores"])),
    }
    assert pk_dedupe_signature(pk_a) == pk_dedupe_signature(pk_b)


def test_runner_pk_write_drops_order_dupes_and_rollbacks_and_throttles_scores(tmp_path: Path):
    """验证写端：排序等价去重、乱序倒退丢弃、1.5s 节流（大额跳变/名次翻转/里程碑直通并冲刷挂起最新分）。"""
    writer = CompanionArchiveWriter(
        recording_root=tmp_path,
        room_id="77001",
        session_key="room:77001",
        anchor_uid="100",
        web_rid="77001",
        nickname="主房主播",
        formal_session_dir=tmp_path / "主房主播" / "2026-12-25_0000_77001",
        started_at=1766500000.0,
    )
    clock = [1766500010.0]
    runner = _SessionRunner.__new__(_SessionRunner)
    runner.writer = writer
    runner.spec = SimpleNamespace(room_id="77001", anchor_uid="100", target_id="t1")
    runner.manager = SimpleNamespace(clock=lambda: clock[0])
    runner._items = lambda: CompanionItems()
    runner._pk_lock = __import__("threading").Lock()
    runner._pk_active_battle_id = None
    runner._pk_active_channel_id = None
    runner._pk_battle_channels = __import__("collections").OrderedDict()
    runner._pk_anchors = __import__("collections").OrderedDict()
    runner._pk_has_meta = __import__("collections").OrderedDict()
    runner._pk_dedupe = __import__("collections").OrderedDict()
    runner._pk_cold_done = __import__("collections").OrderedDict()
    runner._pk_finish_done = __import__("collections").OrderedDict()
    runner._pk_inflight = set()
    runner._pk_max_scores = __import__("collections").OrderedDict()
    runner._pk_last_written_scores = __import__("collections").OrderedDict()
    runner._pk_pending_scores = __import__("collections").OrderedDict()
    runner.pk_scores_min_interval_sec = 1.5

    anchors = [
        {"anchor_id": "100", "nickname": "甲"},
        {"anchor_id": "200", "nickname": "乙"},
    ]
    start_raw = SimpleNamespace(
        method="WebcastLinkMicBattleMethod",
        msg_id="1",
        payload=_build_battle_start_payload(battle_id=9001, channel_id=8001, anchors=anchors),
    )

    def score_raw(msg_id: int, s1: int, s2: int, *, reverse: bool = False, r1: int = 1, r2: int = 2):
        items = [
            {"anchor_id": "100", "value": s1, "battle_rank": r1},
            {"anchor_id": "200", "value": s2, "battle_rank": r2},
        ]
        if reverse:
            items.reverse()
        return SimpleNamespace(
            method="WebcastLinkMicMethod",
            msg_id=str(msg_id),
            payload=_build_scores_payload(battle_id=9001, channel_id=8001, scores=items),
        )

    from src.companion.archive_writer import FrameTiming

    # 1. 开打里程碑直通
    runner._parse_and_append_messages([start_raw], clock[0], FrameTiming(), parse_started=0.0)
    # 2. 首帧比分直通（100:50）
    clock[0] += 0.2
    runner._parse_and_append_messages([score_raw(2, 100, 50)], clock[0], FrameTiming(), parse_started=0.0)
    # 3. 仅顺序颠倒的等价重复帧 -> 丢弃
    clock[0] += 0.2
    runner._parse_and_append_messages([score_raw(3, 100, 50, reverse=True)], clock[0], FrameTiming(), parse_started=0.0)
    # 4. 乱序回退帧（90:50 < 100:50）-> 丢弃
    clock[0] += 0.2
    runner._parse_and_append_messages([score_raw(4, 90, 50)], clock[0], FrameTiming(), parse_started=0.0)
    # 5. 1.5s 节流窗内连来 3 笔小额涨分 -> 合并挂起，不立刻落盘
    for mid, v1 in ((5, 110), (6, 120), (7, 130)):
        clock[0] += 0.2
        runner._parse_and_append_messages([score_raw(mid, v1, 50)], clock[0], FrameTiming(), parse_started=0.0)
    # 6. 大额跳变（+1500 >= 1000）-> 立即突破节流直通！
    clock[0] += 0.1
    runner._parse_and_append_messages([score_raw(8, 1630, 50)], clock[0], FrameTiming(), parse_started=0.0)
    # 7. 名次翻转（乙反超 1700 > 1630，rank 交换）-> 立即突破节流直通！
    clock[0] += 0.1
    runner._parse_and_append_messages([score_raw(9, 1630, 1700, r1=2, r2=1)], clock[0], FrameTiming(), parse_started=0.0)
    # 8. 再次 0.2s 后小涨分（挂起），等待满 1.5s 再来小涨分 -> 落盘最新分
    clock[0] += 0.2
    runner._parse_and_append_messages([score_raw(10, 1640, 1700, r1=2, r2=1)], clock[0], FrameTiming(), parse_started=0.0)
    clock[0] += 1.6
    runner._parse_and_append_messages([score_raw(11, 1650, 1700, r1=2, r2=1)], clock[0], FrameTiming(), parse_started=0.0)

    lines = [json.loads(line) for line in (tmp_path / "主房主播" / "2026-12-25_0000_77001" / "伴随数据" / PK_EVENTS_FILE).read_text(encoding="utf-8").splitlines()]
    kinds = [row["pk"]["kind"] for row in lines]
    assert kinds[0] == "start"
    score_rows = [row["pk"]["scores"] for row in lines if row["pk"]["kind"] == "scores"]
    # 仅保留：首帧(100:50)、大额跳变(1630:50)、名次翻转(1630:1700)、满间隔帧(1650:1700) — 共 4 条（砍掉 6 条噪音！）
    vals = [({s["anchor_id"]: s["value"] for s in sc}) for sc in score_rows]
    assert vals == [
        {"100": "100", "200": "50"},
        {"100": "1630", "200": "50"},
        {"100": "1630", "200": "1700"},
        {"100": "1650", "200": "1700"},
    ]


def test_pk_reader_incremental_tail_matches_full_projection_and_bounds_memory(tmp_path: Path):
    """验证读端增量追尾 pk_events.jsonl：不回头重读旧字节，内存不随行数暴涨，且投影结果与全量重建等价。"""
    store, media_dir, client = _setup_app(tmp_path)
    try:
        tid = _add_live_target(store, "https://live.douyin.com/9001", "9001", "100", "热房PK", "77001", 1766500000.0, live=True)
        sess_dir = media_dir / "热房PK" / "2026-12-25_0000_77001"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="77001",
            session_key="room:77001",
            anchor_uid="100",
            web_rid="9001",
            nickname="热房PK",
            formal_session_dir=sess_dir,
            started_at=1766500000.0,
        )
        # 写入 1 局含 600 条高频跳分的 PK
        batch = [
            {
                "schema_version": 1,
                "received_at": 1766500001.0,
                "received_at_bj": "2026-12-25T00:00:01+08:00",
                "method": "WebcastLinkMicBattleMethod",
                "message_id": "m0",
                "pk": {
                    "kind": "start",
                    "milestone": "start",
                    "battle_id": "b1",
                    "channel_id": "c1",
                    "mode_label": "PK",
                    "start_time_ms": 1766500001000,
                    "anchors": [{"anchor_id": "100", "nickname": "主房"}, {"anchor_id": "200", "nickname": "对面"}],
                    "scores": [],
                    "contributors": [],
                },
            }
        ]
        for i in range(1, 601):
            batch.append(
                {
                    "schema_version": 1,
                    "received_at": 1766500001.0 + i * 0.2,
                    "received_at_bj": "2026-12-25T00:00:02+08:00",
                    "method": "WebcastLinkMicMethod",
                    "message_id": f"ms{i}",
                    "pk": {
                        "kind": "scores",
                        "battle_id": "b1",
                        "channel_id": "c1",
                        "source_time_ms": int((1766500001.0 + i * 0.2) * 1000),
                        "scores": [
                            {"anchor_id": "100", "value": str(i * 10), "display": str(i * 10), "quality": "observed", "battle_rank": 1},
                            {"anchor_id": "200", "value": str(i * 5), "display": str(i * 5), "quality": "observed", "battle_rank": 2},
                        ],
                        "contributors": [],
                    },
                }
            )
        writer.append_pk_events(batch)
        writer.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(target_id,session_key,anchor_uid,room_id,state,directory,started_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?)""",
                (tid, "room:77001", "100", "77001", "collecting", str(writer.directory), 1766500000.0, 1766500001.0),
            )

        r1 = client.get(f"/api/companion/rooms/{tid}/77001/summary")
        assert r1.status_code == 200
        assert r1.json()["pk_summary"]["battle_count"] == 1
        assert r1.json()["pk_summary"]["active_battle"]["anchors"][0]["value"] == "6000"

        # 再追加 1 条外房贡献者与 finish 结束帧，验证增量尾读仅追读新增字节且外部卡片仍能查到外房贡献者。
        tail = [
            {
                "schema_version": 1,
                "received_at": 1766500200.0,
                "received_at_bj": "2026-12-25T00:03:20+08:00",
                "method": "WebcastLinkMicArmiesMethod",
                "message_id": "ma1",
                "pk": {
                    "kind": "contributors",
                    "battle_id": "b1",
                    "channel_id": "c1",
                    "source_time_ms": 1766500200000,
                    "scores": [],
                    "contributors": [
                        {
                            "anchor_id": "200",
                            "scope": "ws_top20",
                            "users": [{"uid": "88888", "nickname": "外房大哥", "position": 1, "value": "3000", "is_anonymous": False}],
                        }
                    ],
                },
            },
            {
                "schema_version": 1,
                "received_at": 1766500210.0,
                "received_at_bj": "2026-12-25T00:03:30+08:00",
                "method": "WebcastLinkMicBattleFinishMethod",
                "message_id": "mf1",
                "pk": {
                    "kind": "finish",
                    "milestone": "finish",
                    "battle_id": "b1",
                    "channel_id": "c1",
                    "status_raw": 2,
                    "source_time_ms": 1766500210000,
                    "scores": [
                        {"anchor_id": "100", "value": "6000", "display": "6000", "quality": "observed", "battle_rank": 1},
                        {"anchor_id": "200", "value": "3000", "display": "3000", "quality": "observed", "battle_rank": 2},
                    ],
                    "contributors": [],
                },
            },
        ]
        writer.append_pk_events(tail)

        pk_resp = client.get(f"/api/companion/rooms/{tid}/77001/pk")
        assert pk_resp.status_code == 200
        body = pk_resp.json()
        assert body["battle_count"] == 1
        selected = body["selected_battle"]
        assert selected["phase"] == "punish"
        assert len(selected["score_changes"]) == 120
        # 与全量 build_battles_from_records 对照核心投影一致。
        full_records = [json.loads(l) for l in (writer.directory / PK_EVENTS_FILE).read_text(encoding="utf-8").splitlines()]
        expected = build_battles_from_records(full_records, host_anchor_id="100")[0]
        assert selected["anchors"] == expected["anchors"]
        assert len(selected["score_changes"]) == len(expected["score_changes"])
        assert selected["score_changes"][-1]["scores"] == expected["score_changes"][-1]["scores"]

        # 外房贡献者卡片仍可直接查询。
        card = client.get(f"/api/companion/rooms/{tid}/77001/visitor-card", params={"user_key": "uid:88888"})
        assert card.status_code == 200
        assert card.json()["user"]["nickname"] == "外房大哥"

        # 断言内部缓存确实采用增量投影器而非全量原始列表。
        reader = client.app.state.companion_reader if hasattr(client.app.state, "companion_reader") else None
        if reader is not None:
            entry = next(iter(reader._cache.values()))
            assert getattr(entry, "pk_projector", None) is not None
            assert entry.pk_bytes < (writer.directory / PK_EVENTS_FILE).stat().st_size
    finally:
        store.close()


def test_activity_index_incremental_tail_avoids_rescanning_old_messages(tmp_path: Path, monkeypatch):
    """T141：播期追加新消息后，/visitors?sort=weight 仅增量解析新增尾行，不再从第 0 行全扫历史消息。"""
    store, media_dir, client = _setup_app(tmp_path)
    try:
        tid = _add_live_target(store, "https://live.douyin.com/9002", "9002", "200", "大房测试", "77002", 1766500000.0, live=True)
        sess_dir = media_dir / "大房测试" / "2026-12-25_0000_77002"
        writer = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="77002",
            session_key="room:77002",
            anchor_uid="200",
            web_rid="9002",
            nickname="大房测试",
            formal_session_dir=sess_dir,
            started_at=1766500000.0,
        )
        from src.companion import visitor_archive

        token = "a" * 32
        msgs = []
        for i in range(1, 501):
            uid = str(100000 + (i % 50))
            user = {"uid": uid, "nickname": f"观众{i % 50}"}
            msgs.append(
                {
                    "schema_version": 1,
                    "event_type": "chat",
                    "method": "WebcastChatMessage",
                    "message_id": f"c{i}",
                    "room_id": "77002",
                    "received_at": 1766500000.0 + i,
                    "received_at_bj": "2026-12-25T00:00:01+08:00",
                    "sender": user,
                    "recipient": None,
                    "content": f"弹幕{i}",
                    "detail": {},
                }
            )
        writer.append_messages(msgs)
        state = visitor_archive.advance(writer.directory, tmp_path / "data", token, "200", "77002", final=False)
        writer.extra_meta.update({**state, "visitor_generation": token, "visitors_sealed": False})
        writer.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(target_id,session_key,anchor_uid,room_id,state,directory,started_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?)""",
                (tid, "room:77002", "200", "77002", "collecting", str(writer.directory), 1766500000.0, 1766500501.0),
            )

        # 首次调用建初始活跃度索引
        r1 = client.get(f"/api/companion/rooms/{tid}/77002/visitors", params={"sort": "weight", "limit": 10})
        assert r1.status_code == 200
        assert r1.json()["total"] == 50

        # 统计二次调用时 _ParsedRoomCache._record 被调用了多少次（增量尾读应仅解析新追加的 5 条，而非 505 条！）
        from src.companion.reader import _ParsedRoomCache

        record_calls = [0]
        orig_record = _ParsedRoomCache._record

        def spy_record(self, stream, index):
            record_calls[0] += 1
            return orig_record(self, stream, index)

        monkeypatch.setattr(_ParsedRoomCache, "_record", spy_record)

        # 追加 5 条新发言（给观众 100007 额外刷 5 条发言）
        extra = []
        for j in range(5):
            extra.append(
                {
                    "schema_version": 1,
                    "event_type": "chat",
                    "method": "WebcastChatMessage",
                    "message_id": f"extra{j}",
                    "room_id": "77002",
                    "received_at": 1766500600.0 + j,
                    "received_at_bj": "2026-12-25T00:10:00+08:00",
                    "sender": {"uid": "100007", "nickname": "观众7"},
                    "recipient": None,
                    "content": f"新弹幕{j}",
                    "detail": {},
                }
            )
        writer.append_messages(extra)

        r2 = client.get(f"/api/companion/rooms/{tid}/77002/visitors", params={"sort": "weight", "limit": 10})
        assert r2.status_code == 200
        items = r2.json()["items"]
        assert items[0]["uid"] == "100007"
        assert items[0]["activity"]["chat_count"] == 15
        # 核心断言：只解析新增 5 行，绝不回扫前 500 行！
        assert record_calls[0] <= 10

        # 再次验证：当千钻最新榜变动时，刷新榜单名次同样不回扫 messages.jsonl！
        record_calls[0] = 0
        writer.record_rank(
            ParsedRank(
                source="thousand",
                observed_at=1766500700.0,
                observed_at_bj="2026-12-25T00:11:40+08:00",
                capture_phase="live",
                entries=[{"rank": "1", "uid": "100009", "nickname": "观众9"}],
            )
        )
        r3 = client.get(f"/api/companion/rooms/{tid}/77002/visitors", params={"sort": "weight", "limit": 10})
        assert r3.status_code == 200
        assert r3.json()["items"][0]["uid"] == "100009"
        assert r3.json()["items"][0]["activity"]["thousand_rank"] == 1
        assert record_calls[0] == 0
    finally:
        store.close()
