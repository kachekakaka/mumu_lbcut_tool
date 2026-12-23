"""T134 端到端与契约测试：多人多玩法 PK 解析、双通道完整榜、本／外房观众同库分表与网盘闭环。"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest

from console_helpers import observe_room
from src.companion.archive_writer import MESSAGES_FILE, PK_EVENTS_FILE
from src.companion.config import CompanionConfig, CompanionItems, save_companion_config
from src.companion.manager import CompanionManager
from src.companion.message_log import ALL_EVENT_TYPES, message_key, parse_line
from src.companion.pk_parser import (
    PK_METHODS,
    build_pk_milestone_message,
    decode_linkmic_list_json,
    decode_ranklist_armies_json,
    decode_ws_pk,
    summary_text,
)
from src.companion.pk_projection import build_battles_from_records
from src.companion.protocol import HttpResponse, battle_ranklist_armies_request, linkmic_list_request, load_webcast_proto
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.server import ServerConfig
from src.orchestrator.storage import Store
from test_companion_capture import (
    SyntheticTransport,
    _build_im_fetch_body,
    _me_ok_json,
    _set_account,
    _until,
)


def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _wf_varint(field: int, value: int) -> bytes:
    return _encode_varint((field << 3) | 0) + _encode_varint(value)


def _wf_bytes(field: int, payload: bytes) -> bytes:
    return _encode_varint((field << 3) | 2) + _encode_varint(len(payload)) + payload


def _wf_str(field: int, text: str) -> bytes:
    return _wf_bytes(field, text.encode("utf-8"))


def _common(room_id: int, msg_id: int, create_time_ms: int) -> bytes:
    return _wf_bytes(
        1,
        _wf_varint(2, msg_id) + _wf_varint(3, room_id) + _wf_varint(4, create_time_ms),
    )


def _build_battle_start_payload(
    *,
    room_id: int = 77001,
    msg_id: int = 1001,
    battle_id: int = 9001,
    channel_id: int = 8001,
    start_ms: int = 1_766_400_000_000,
    duration: int = 300,
    punish_duration: int = 180,
    anchors: list[dict],
    shell_name: str | None = None,
    play_mode: int | None = None,
    team_mode: int | None = None,
) -> bytes:
    cfg: dict = {"battle_config_setting": {}}
    if shell_name:
        cfg["battle_config_setting"]["shell_config"] = {"name": shell_name}
    if play_mode is not None:
        cfg["battle_config_setting"]["play_mode"] = play_mode
    if team_mode is not None:
        cfg["battle_config_setting"]["team_mode"] = team_mode
    settings = (
        _wf_varint(2, battle_id)
        + _wf_varint(3, start_ms)
        + _wf_varint(4, duration)
        + _wf_varint(6, channel_id)
        + _wf_varint(19, punish_duration)
        + _wf_str(39, json.dumps(cfg, ensure_ascii=False))
        + _wf_varint(40, 1)
    )
    out = _common(room_id, msg_id, start_ms) + _wf_bytes(2, settings)
    for a in anchors:
        user_wire = _wf_varint(1, int(a["anchor_id"])) + _wf_str(2, a["nickname"])
        if a.get("sec_anchor_id"):
            user_wire += _wf_str(6, a["sec_anchor_id"])
        detail = _wf_bytes(1, user_wire)
        if a.get("team_id"):
            detail += _wf_varint(10, int(a["team_id"]))
        if a.get("room_id"):
            detail += _wf_str(13, str(a["room_id"]))
        entry = _wf_varint(1, int(a["anchor_id"])) + _wf_bytes(2, detail)
        out += _wf_bytes(6, entry)
    return out


def _build_scores_payload(
    *,
    room_id: int = 77001,
    msg_id: int = 1002,
    ts_ms: int = 1_766_400_020_000,
    battle_id: int = 9001,
    channel_id: int = 8001,
    scores: list[dict],
) -> bytes:
    out = (
        _common(room_id, msg_id, ts_ms)
        + _wf_varint(2, 202)
        + _wf_varint(8, channel_id)
        + _wf_varint(104, battle_id)
    )
    for sc in scores:
        item = _wf_varint(1, int(sc["value"])) + _wf_varint(2, int(sc["anchor_id"]))
        if sc.get("rank") is not None:
            item += _wf_varint(8, int(sc["rank"]))
        if sc.get("team_id") is not None:
            item += _wf_varint(12, int(sc["team_id"]))
        out += _wf_bytes(17, item)
    return out


def _build_armies_payload(
    *,
    room_id: int = 77001,
    msg_id: int = 1003,
    ts_ms: int = 1_766_400_021_000,
    armies: dict[int, list[tuple[int, str, int]]],
) -> bytes:
    out = _common(room_id, msg_id, ts_ms)
    for anchor_id, users in armies.items():
        army_wire = b""
        for uid, nick, score_val in users:
            u_wire = _wf_varint(1, uid) + _wf_varint(2, score_val) + _wf_str(3, nick)
            army_wire += _wf_bytes(1, u_wire)
        entry = _wf_varint(1, anchor_id) + _wf_bytes(2, army_wire)
        out += _wf_bytes(2, entry)
    return out


def _build_finish_payload(
    *,
    room_id: int = 77001,
    msg_id: int = 1004,
    ts_ms: int = 1_766_400_300_000,
    battle_id: int = 9001,
    channel_id: int = 8001,
    status_raw: int = 2,
    scores: list[dict],
    armies: dict[int, list[tuple[int, str, int]]],
) -> bytes:
    settings = _wf_varint(2, battle_id) + _wf_varint(6, channel_id) + _wf_varint(40, status_raw)
    out = _common(room_id, msg_id, ts_ms) + _wf_bytes(2, settings)
    for aid, users in armies.items():
        grp = _wf_varint(1, aid)
        for uid, nick, val in users:
            u_wire = _wf_varint(1, uid) + _wf_str(2, nick) + _wf_varint(4, val)
            grp += _wf_bytes(2, u_wire)
        out += _wf_bytes(3, grp)
    for sc in scores:
        item = _wf_varint(1, int(sc["value"])) + _wf_varint(2, int(sc["anchor_id"]))
        if sc.get("rank") is not None:
            item += _wf_varint(16, int(sc["rank"]))
        out += _wf_bytes(4, item)
    return out


def test_message_log_supports_pk_without_message_key_collision():
    assert "pk" in ALL_EVENT_TYPES
    # 9 类事件必须至少占 4 位，防止 pk(code=8) 与 chat(code=0) 在相邻 mid 上碰撞
    assert message_key("pk", "100") != message_key("chat", "101")
    keys = {message_key(t, str(mid)) for t in ALL_EVENT_TYPES for mid in (1, 2, 100, 101, 999999)}
    assert len(keys) == len(ALL_EVENT_TYPES) * 5

    raw = (
        json.dumps(
            {
                "schema_version": 1,
                "event_type": "pk",
                "method": "WebcastLinkMicBattleMethod",
                "message_id": "1001",
                "room_id": "77001",
                "received_at": 1766400000.0,
                "received_at_bj": "2026-12-22T18:40:00.000+08:00",
                "sender": None,
                "recipient": None,
                "content": "巅峰赛 开打（主播A vs 主播B）",
                "detail": {"battle_id": "9001", "kind": "start", "milestone": "start"},
            },
            ensure_ascii=False,
        )
        + "\n"
    ).encode("utf-8")
    parsed = parse_line(raw)
    assert parsed is not None
    assert parsed["event_type"] == "pk"


def test_pk_parser_and_projection_cover_9_anchor_team_modes_and_anonymity():
    assert "LinkMicBattleMethod" in PK_METHODS
    # 9 人混战巅峰赛开打 + 实时比分 + 助力榜（含 111111 匿名位）+ BattleStatus 反序 + 惩罚结束 + 装饰帧忽略
    nine_anchors = [
        {"anchor_id": str(500 + i), "nickname": f"主播{i}", "sec_anchor_id": f"SEC_A_{i}", "room_id": str(77000 + i)}
        for i in range(1, 10)
    ]
    start_wire = _build_battle_start_payload(anchors=nine_anchors, shell_name="巅峰赛")
    start_pk = decode_ws_pk("WebcastLinkMicBattleMethod", start_wire)
    assert start_pk is not None
    assert start_pk["kind"] == "start"
    assert start_pk["milestone"] == "start"
    assert start_pk["mode_label"] == "巅峰赛"
    assert start_pk["anchor_count"] == 9
    assert len(start_pk["anchors"]) == 9
    assert "9人巅峰赛 开打" in summary_text(start_pk)

    milestone_msg = build_pk_milestone_message(start_pk, method="WebcastLinkMicBattleMethod", message_id="1001", room_id="77001", received_at=1766400000.0)
    assert milestone_msg is not None
    assert milestone_msg["event_type"] == "pk"
    assert milestone_msg["detail"]["milestone"] == "start"
    assert "anchors" not in milestone_msg["detail"]  # 公屏里程碑保持极简，不塞大数组

    # 装饰帧静音忽略
    assert decode_ws_pk("WebcastProfitInteractionScoreMessage", b"\x08\x01") is None
    assert decode_ws_pk("WebcastLinkMicMethod", _wf_varint(2, 100)) is None

    # BattleStatusMessage f2=channel_id, f3=battle_id 反序验证
    status_wire = _common(77001, 1005, 1_766_400_100_000) + _wf_str(2, "8001") + _wf_str(3, "9001") + _wf_varint(4, 2)
    status_pk = decode_ws_pk("WebcastBattleStatusMessage", status_wire)
    assert status_pk is not None
    assert status_pk["channel_id"] == "8001"
    assert status_pk["battle_id"] == "9001"
    assert status_pk["status_raw"] == 2

    # 9 人比分更新与涨分 + 助力榜（含 111111 匿名位）
    scores1 = decode_ws_pk(
        "WebcastLinkMicMethod",
        _build_scores_payload(
            ts_ms=1_766_400_010_000,
            scores=[{"anchor_id": 500 + i, "value": i * 100, "rank": 10 - i} for i in range(1, 10)],
        ),
    )
    scores2 = decode_ws_pk(
        "WebcastLinkMicMethod",
        _build_scores_payload(
            ts_ms=1_766_400_040_000,
            scores=[
                {"anchor_id": 500 + i, "value": 2000 if i == 1 else i * 100, "rank": 1 if i == 1 else 11 - i}
                for i in range(1, 10)
            ],
        ),
    )
    armies = decode_ws_pk(
        "WebcastLinkMicArmiesMethod",
        _build_armies_payload(
            ts_ms=1_766_400_041_000,
            armies={
                501: [(90001, "本房大哥", 500), (111111, "神秘人", 200)],
                502: [(90002, "外房大哥", 300)],
            },
        ),
    )
    assert armies is not None
    assert armies["contributors"][0]["users"][1]["is_anonymous"] is True
    assert armies["contributors"][0]["users"][0]["is_anonymous"] is False

    # HTTP linkmic/list 与 ranklist_armies 精简解析
    list_body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "user": [{"id_str": "501", "sec_uid": "SEC_A_1", "nickname": "主播1", "room_id": "77001"}],
                "battle_stats": {
                    "battle_id": "9001",
                    "channel_id": "8001",
                    "battle_settings": {
                        "battle_id": "9001",
                        "channel_id": "8001",
                        "duration": 300,
                        "battle_config_setting": {"shell_config": {"name": "巅峰赛"}},
                    },
                    "battle_scores": [{"user_id_str": "501", "score": 600, "battle_rank": 1}],
                    "battle_armies": [
                        {
                            "anchor_id_str": "501",
                            "user_count": 3,
                            "rank_list": [{"user_id_str": "90001", "nickname": "本房大哥", "score": 500}],
                        }
                    ],
                },
            },
        }
    ).encode("utf-8")
    http_snap = decode_linkmic_list_json(list_body, room_id="77001", battle_id="9001", channel_id="8001", received_at=1766400015.0)
    assert http_snap is not None
    assert http_snap["kind"] == "http_snapshot"
    assert http_snap["ranklist_scope"] == "guest_top3"

    rank_body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "contributer_total_uv": 128,
                "anchor_relative_score": "领先 300",
                "anchor_rank": 1,
                "battle_config_setting": {"shell_config": {"name": "巅峰赛"}},
                "users": [
                    {
                        "score": 500,
                        "user": {
                            "id_str": "90001",
                            "sec_uid": "SEC_U1",
                            "nickname": "本房大哥",
                            "pay_grade": {"level": 45},
                            "fans_club": {"data": {"level": 12}},
                        },
                    },
                    {
                        "score": 200,
                        "user": {"id_str": "111111", "sec_uid": "SEC_ANON", "nickname": "匿名"},
                    },
                ],
                "anchor_users_map": {
                    "502": {
                        "users": [
                            {
                                "score": 300,
                                "user": {
                                    "id_str": "90002",
                                    "sec_uid": "SEC_U2",
                                    "nickname": "外房大哥",
                                    "pay_grade": {"level": 38},
                                    "fans_club": {"data": {"level": 15}},
                                },
                            }
                        ]
                    }
                },
            },
        }
    ).encode("utf-8")
    rank_snap = decode_ranklist_armies_json(
        rank_body,
        room_id="77001",
        battle_id="9001",
        channel_id="8001",
        target_anchor_id="501",
        received_at=1766400305.0,
    )
    assert rank_snap is not None
    assert rank_snap["kind"] == "ranklist_snapshot"
    assert rank_snap["contributer_total_uv"] == 128
    # 111111 强制匿名且清空 sec_uid
    assert rank_snap["contributors"][0]["users"][1]["is_anonymous"] is True
    assert rank_snap["contributors"][0]["users"][1]["sec_uid"] is None

    # 战局投影：9 主播完整保留、权威榜优先 full_top100、分值跳变 +Δ 与录像时间定位生效
    records = [
        {"received_at": 1766400000.0, "pk": start_pk},
        {"received_at": 1766400010.0, "pk": scores1},
        {"received_at": 1766400015.0, "pk": http_snap},
        {"received_at": 1766400040.0, "pk": scores2},
        {"received_at": 1766400041.0, "pk": armies},
        {"received_at": 1766400305.0, "pk": rank_snap},
    ]
    segments = [
        {
            "session_index": 1,
            "file_name": "001.mp4",
            "segment_kind": "normal",
            "started_at": 1766399990.0,
            "ended_at": 1766400600.0,
            "duration_sec": 610.0,
        }
    ]
    battles = build_battles_from_records(records, host_anchor_id="501", segments=segments)
    assert len(battles) == 1
    b = battles[0]
    assert b["battle_id"] == "9001"
    assert len(b["anchors"]) == 9
    assert b["anchors"][0]["anchor_id"] == "501"
    assert b["anchors"][0]["is_host"] is True
    assert b["contributors_by_anchor"]["501"]["source_scope"] == "full_top100"
    assert b["contributors_by_anchor"]["501"]["total_uv"] == 128
    # 502 在 WS 实时助力榜与 anchor_users_map 均有数据，严格遵循 Spec 三.2：ws_top20 > anchor_map
    assert b["contributors_by_anchor"]["502"]["source_scope"] == "ws_top20"
    assert len(b["score_changes"]) == 2
    assert b["score_changes"][-1]["segment_ref"]["file_name"] == "001.mp4"
    assert b["score_changes"][-1]["recent_helpers"]


def test_protocol_builds_pk_http_requests():
    req1 = linkmic_list_request("123456", "77001", "501", "8001", "ttwid=guest_only")
    parsed1 = urlparse(req1.url)
    qs1 = parse_qs(parsed1.query)
    assert parsed1.path == "/webcast/linkmic/list/"
    assert qs1["room_id"] == ["77001"]
    assert qs1["anchor_id"] == ["501"]
    assert qs1["channel_id"] == ["8001"]
    assert "a_bogus" in qs1
    assert req1.headers["Cookie"] == "ttwid=guest_only"

    req2 = battle_ranklist_armies_request("123456", "77001", "501", "SEC_A_1", "8001", "9001", "sessionid=auth")
    parsed2 = urlparse(req2.url)
    qs2 = parse_qs(parsed2.query)
    assert parsed2.path == "/webcast/linkmic/battle/ranklist_armies/"
    assert qs2["battle_id"] == ["9001"]
    assert qs2["sec_anchor_id"] == ["SEC_A_1"]
    assert qs2["channel_id"] == ["8001"]
    assert "a_bogus" in qs2


def _wrap_push_frame(entries: list[tuple[str, int, bytes]], *, ext: str = "ext-pk") -> bytes:
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.need_ack = True
    resp.internal_ext = ext
    resp.cursor = "c-pk"
    for method, msg_id, payload in entries:
        msg = resp.messages.add()
        msg.method = method
        msg.msg_id = msg_id
        msg.payload = payload
    frame = proto.PushFrame()
    frame.logId = 101
    frame.payloadType = "msg"
    frame.payload = gzip.compress(resp.SerializeToString())
    return frame.SerializeToString()


def _pk_env(tmp_path: Path, *, room_id: str = "77001", anchor_uid: str = "501", nickname: str = "本房主播"):
    tmp_path.mkdir(parents=True, exist_ok=True)
    store = Store(tmp_path / "orchestrator.sqlite3")
    tid = store.add_target(f"live-{anchor_uid}")
    with store.transaction() as db:
        db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (tid, 1766400000.0))
    observe_room(
        store,
        tid,
        ResolvedRoom(
            web_rid=f"live-{anchor_uid}",
            status=RoomStatus.LIVE,
            room_id=room_id,
            title="PK测试直播间",
            nickname=nickname,
            anchor_uid=anchor_uid,
        ),
        1766400000.0,
    )
    runtime = SimpleNamespace(
        store=store,
        config=ServerConfig(data_dir=tmp_path, output_dir=tmp_path / "录像"),
    )
    return runtime, store, tid


@pytest.mark.asyncio
async def test_pk_guest_cold_start_and_auth_finish_retry_and_manual_fetch(tmp_path):
    # 场景 A：纯游客模式（关闭礼物与千钻榜、开启 pk，未配置凭据）-> 中途进房触发游客 linkmic/list，终局平滑降级无告警
    runtime, store, tid = _pk_env(tmp_path / "guest_pk", room_id="77001", anchor_uid="501")
    save_companion_config(
        runtime.config.data_dir,
        CompanionConfig(
            save_raw_archive=True,
            default_items=CompanionItems(
                chat=False, member=False, gift=False, social=False, fansclub=False,
                rank_thousand=False, rank_34=False, rank_30=False, like_visitors=False, pk=True,
            ),
        ),
    )
    list_calls: list[str] = []
    list_body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "user": [
                    {"id_str": "501", "sec_uid": "SEC_501", "nickname": "本房主播", "room_id": "77001"},
                    {"id_str": "502", "sec_uid": "SEC_502", "nickname": "对面主播", "room_id": "77002"},
                ],
                "battle_stats": {
                    "battle_id": "9101",
                    "channel_id": "8101",
                    "battle_settings": {
                        "battle_id": "9101",
                        "channel_id": "8101",
                        "duration": 300,
                        "battle_config_setting": {"shell_config": {"name": "巅峰赛"}},
                    },
                    "battle_scores": [
                        {"user_id_str": "501", "score": 100, "battle_rank": 1},
                        {"user_id_str": "502", "score": 80, "battle_rank": 2},
                    ],
                    "battle_armies": [],
                },
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")

    class GuestPkTransport(SyntheticTransport):
        async def http_get(self, request, *, timeout: float = 10.0) -> HttpResponse:
            if "/webcast/linkmic/list/" in request.url:
                list_calls.append(request.headers.get("Cookie", ""))
                return HttpResponse(200, {}, list_body)
            return await super().http_get(request, timeout=timeout)

    tx = GuestPkTransport()
    scores_wire = _build_scores_payload(
        room_id=77001, msg_id=2001, ts_ms=1_766_400_020_000, battle_id=9101, channel_id=8101,
        scores=[{"anchor_id": 501, "value": 100, "rank": 1}, {"anchor_id": 502, "value": 80, "rank": 2}],
    )
    finish_wire = _build_finish_payload(
        room_id=77001, msg_id=2002, ts_ms=1_766_400_300_000, battle_id=9101, channel_id=8101,
        scores=[{"anchor_id": 501, "value": 500, "rank": 1}, {"anchor_id": 502, "value": 300, "rank": 2}],
        armies={501: [(90001, "本房大哥", 500)], 502: [(90002, "外房大哥", 300)]},
    )
    # 同一份 scores_wire 连发两次验证去重，再发结算触发无凭据降级
    tx.ws_frames = [
        _wrap_push_frame([
            ("WebcastLinkMicMethod", 2001, scores_wire),
            ("WebcastLinkMicMethod", 2001, scores_wire),
            ("WebcastLinkMicBattleFinishMethod", 2002, finish_wire),
        ])
    ]
    mgr = CompanionManager(
        runtime,
        transport=tx,
        sign_ws=lambda _r, _u: "sig",
        ttwid_provider=lambda: "ttwid_guest_only",
        poll_interval_sec=0.05,
    )
    mgr.guest_gate.min_interval_sec = 0.0
    try:
        await mgr.sync_once()
        await _until(lambda: len(list_calls) >= 1)
        assert list_calls == ["ttwid=ttwid_guest_only"]
        runner = next(iter(mgr._runners.values()))
        await _until(
            lambda: runner.writer.directory is not None
            and (runner.writer.directory / PK_EVENTS_FILE).is_file()
            and {
                json.loads(line)["pk"].get("kind")
                for line in (runner.writer.directory / PK_EVENTS_FILE).read_text("utf-8").splitlines()
                if line.strip()
            } >= {"scores", "finish", "http_snapshot", "ranklist_status"}
        )
        # 确认纯游客开 pk 不报凭据错误，也不进入 degraded
        assert runner.state == "collecting"
        assert runner.last_error_code is None
        pk_lines = [json.loads(line) for line in (runner.writer.directory / PK_EVENTS_FILE).read_text("utf-8").splitlines() if line.strip()]
        # 重复的 scores_wire 被去重为 1 条
        assert sum(1 for r in pk_lines if r["pk"]["kind"] == "scores") == 1
        assert any(r["pk"]["kind"] == "http_snapshot" for r in pk_lines)
        assert any(r["pk"]["kind"] == "ranklist_status" and r["pk"]["reason"] == "no_credential" for r in pk_lines)
        msg_lines = [json.loads(line) for line in (runner.writer.directory / MESSAGES_FILE).read_text("utf-8").splitlines() if line.strip()]
        assert len(msg_lines) == 1 and msg_lines[0]["event_type"] == "pk" and msg_lines[0]["detail"]["milestone"] == "finish"
        raw_pk_files = list((runner.writer.directory / "raw").glob("pk_http_*.jsonl.gz"))
        assert len(raw_pk_files) == 1
    finally:
        await mgr.shutdown()
        store.close()

    # 场景 B：登录模式终局百人榜首次 502 临时失败 -> 自动补试 1 次成功 + 本机手动查榜 5 秒防抖
    runtime2, store2, tid2 = _pk_env(tmp_path / "auth_pk", room_id="77001", anchor_uid="501")
    save_companion_config(
        runtime2.config.data_dir,
        CompanionConfig(
            save_raw_archive=True,
            default_items=CompanionItems(
                chat=True, member=False, gift=True, social=False, fansclub=False,
                rank_thousand=False, rank_34=False, rank_30=False, like_visitors=False, pk=True,
            ),
        ),
    )
    rank_attempts: list[str] = []
    rank_body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "contributer_total_uv": 99,
                "anchor_relative_score": "领先 200",
                "anchor_rank": 1,
                "users": [
                    {
                        "score": 500,
                        "user": {"id_str": "90001", "sec_uid": "SEC_90001", "nickname": "本房大哥", "pay_grade": {"level": 40}, "fans_club": {"data": {"level": 10}}},
                    }
                ],
                "anchor_users_map": {
                    "502": {
                        "users": [
                            {
                                "score": 300,
                                "user": {"id_str": "90002", "sec_uid": "SEC_90002", "nickname": "外房大哥", "pay_grade": {"level": 35}, "fans_club": {"data": {"level": 12}}},
                            }
                        ]
                    }
                },
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")

    class AuthPkTransport(SyntheticTransport):
        async def http_get(self, request, *, timeout: float = 10.0) -> HttpResponse:
            if "/webcast/user/me/" in request.url:
                return HttpResponse(200, {}, _me_ok_json())
            if "/webcast/im/fetch/" in request.url:
                return HttpResponse(200, {}, _build_im_fetch_body(77001))
            if "/webcast/linkmic/battle/ranklist_armies/" in request.url:
                qs = parse_qs(urlparse(request.url).query)
                aid = (qs.get("anchor_id") or [""])[0]
                rank_attempts.append(aid)
                if len(rank_attempts) == 1:
                    return HttpResponse(502, {}, b"bad gateway")
                return HttpResponse(200, {}, rank_body)
            return await super().http_get(request, timeout=timeout)

    tx2 = AuthPkTransport()
    start_wire = _build_battle_start_payload(
        room_id=77001, msg_id=3001, battle_id=9201, channel_id=8201,
        anchors=[
            {"anchor_id": "501", "nickname": "本房主播", "sec_anchor_id": "SEC_501", "room_id": "77001"},
            {"anchor_id": "502", "nickname": "对面主播", "sec_anchor_id": "SEC_502", "room_id": "77002"},
        ],
        shell_name="比拼",
    )
    finish_wire2 = _build_finish_payload(
        room_id=77001, msg_id=3002, ts_ms=1_766_400_300_000, battle_id=9201, channel_id=8201,
        scores=[{"anchor_id": 501, "value": 500, "rank": 1}, {"anchor_id": 502, "value": 300, "rank": 2}],
        armies={501: [(90001, "本房大哥", 500)], 502: [(90002, "外房大哥", 300)]},
    )
    tx2.ws_frames = [
        _wrap_push_frame([
            ("WebcastLinkMicBattleMethod", 3001, start_wire),
            ("WebcastLinkMicBattleFinishMethod", 3002, finish_wire2),
        ])
    ]
    mgr2 = CompanionManager(
        runtime2,
        transport=tx2,
        sign_ws=lambda _r, _u: "sig",
        poll_interval_sec=0.05,
        pk_finish_retry_delay_sec=0.05,
    )
    mgr2.gate.min_interval_provider = lambda: 0.0
    mgr2.guest_gate.min_interval_sec = 0.0
    _set_account(mgr2, "888001")
    try:
        await mgr2.sync_once()
        # 终局首次 502 -> 自动补试 1 次成功（共 2 次本房调用）
        await _until(lambda: len(rank_attempts) >= 2)
        assert rank_attempts == ["501", "501"]
        runner2 = next(iter(mgr2._runners.values()))
        await _until(
            lambda: any(
                json.loads(line)["pk"].get("kind") == "ranklist_snapshot"
                for line in (runner2.writer.directory / PK_EVENTS_FILE).read_text("utf-8").splitlines()
                if line.strip()
            )
        )
        # 手动查询对面主播 502 的完整榜成功，且 5 秒内重复点击触发防抖
        res_manual = await mgr2.fetch_pk_ranklist(tid2, "77001", battle_id="9201", anchor_id="502")
        assert res_manual["ok"] is True
        assert rank_attempts == ["501", "501", "502"]
        with pytest.raises(Exception) as exc_info:
            await mgr2.fetch_pk_ranklist(tid2, "77001", battle_id="9201", anchor_id="502")
        assert getattr(exc_info.value, "code", None) == "rate_limited"
    finally:
        await mgr2.shutdown()
        store2.close()


def test_pk_host_vs_external_visitors_same_year_index_and_baidu_bundle(tmp_path):
    from contextlib import closing
    from src.companion.visitor_archive import advance
    from src.companion.visitor_index import (
        beijing_year,
        connect_year,
        ingest_session,
        list_session_visitors,
        list_visitor_appearances,
        rebuild_index,
        search_visitors,
        year_db_path,
    )
    from src.orchestrator.baidu_evidence import _sealed_files

    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    try:
        tid_a = store.add_target("anchor-a")
        tid_b = store.add_target("anchor-b")
        sess_a = tmp_path / "录像" / "主播A" / "2026-12-22_18-40-00" / "伴随数据"
        sess_b = tmp_path / "录像" / "主播B" / "2026-12-22_18-40-00" / "伴随数据"
        sess_a.mkdir(parents=True, exist_ok=True)
        sess_b.mkdir(parents=True, exist_ok=True)

        # 构造场次 A（本房主播 501 vs 对面主播 502）的 pk_events.jsonl：
        # - 局 9301：本房大哥 90001（含本房粉丝牌 10 级、财富 40 级）+ 平台匿名位 111111 + 外房纯路人 90003（对面粉丝牌 18 级、财富 36 级）
        # - 局 9302：本房大哥 90001 也出现在对面主播 502 榜（对面粉丝牌 19 级绝不能污染本房，但财富等级 48 级更新 person）
        pk_records_a = [
            {
                "schema_version": 1,
                "received_at": 1766400000.0,
                "received_at_bj": "2026-12-22T18:40:00.000+08:00",
                "method": "WebcastLinkMicBattleMethod",
                "message_id": "101",
                "pk": {
                    "kind": "start",
                    "battle_id": "9301",
                    "channel_id": "8301",
                    "mode_label": "巅峰赛",
                    "anchors": [
                        {"anchor_id": "501", "nickname": "主播A", "room_id": "77001"},
                        {"anchor_id": "502", "nickname": "主播B", "room_id": "77002"},
                    ],
                },
            },
            {
                "schema_version": 1,
                "received_at": 1766400305.0,
                "received_at_bj": "2026-12-22T18:45:05.000+08:00",
                "method": "HttpRanklistArmies",
                "message_id": None,
                "pk": {
                    "kind": "ranklist_snapshot",
                    "battle_id": "9301",
                    "channel_id": "8301",
                    "target_anchor_id": "501",
                    "source_time_ms": 1766400305000,
                    "contributors": [
                        {
                            "anchor_id": "501",
                            "scope": "full_top100",
                            "total_uv": 50,
                            "users": [
                                {
                                    "uid": "90001",
                                    "sec_uid": "SEC_90001",
                                    "nickname": "本房大哥",
                                    "position": 1,
                                    "value": "500",
                                    "is_anonymous": False,
                                    "pay_grade_level": 40,
                                    "fans_club_level": 10,
                                },
                                {
                                    "uid": "111111",
                                    "sec_uid": None,
                                    "nickname": "神秘人",
                                    "position": 2,
                                    "value": "200",
                                    "is_anonymous": True,
                                },
                            ],
                        },
                        {
                            "anchor_id": "502",
                            "scope": "anchor_map",
                            "total_uv": None,
                            "users": [
                                {
                                    "uid": "90003",
                                    "sec_uid": "SEC_90003",
                                    "nickname": "纯外房大哥",
                                    "position": 1,
                                    "value": "888",
                                    "is_anonymous": False,
                                    "pay_grade_level": 36,
                                    "fans_club_level": 18,
                                },
                            ],
                        },
                    ],
                },
            },
            {
                "schema_version": 1,
                "received_at": 1766400900.0,
                "received_at_bj": "2026-12-22T18:55:00.000+08:00",
                "method": "HttpRanklistArmies",
                "message_id": None,
                "pk": {
                    "kind": "ranklist_snapshot",
                    "battle_id": "9302",
                    "channel_id": "8302",
                    "target_anchor_id": "502",
                    "mode_label": "比拼",
                    "source_time_ms": 1766400900000,
                    "anchors": [
                        {"anchor_id": "501", "nickname": "主播A", "room_id": "77001"},
                        {"anchor_id": "502", "nickname": "主播B", "room_id": "77002"},
                    ],
                    "contributors": [
                        {
                            "anchor_id": "502",
                            "scope": "full_top100",
                            "total_uv": 30,
                            "users": [
                                {
                                    "uid": "90001",
                                    "sec_uid": "SEC_90001",
                                    "nickname": "本房大哥改名",
                                    "position": 1,
                                    "value": "1200",
                                    "is_anonymous": False,
                                    "pay_grade_level": 48,
                                    "fans_club_level": 19,
                                },
                            ],
                        },
                    ],
                },
            },
        ]
        (sess_a / PK_EVENTS_FILE).write_text(
            "\n".join(json.dumps(r, ensure_ascii=False) for r in pk_records_a) + "\n",
            encoding="utf-8",
        )
        # 写入一个空的 raw/pk_http_001.jsonl.gz 验证网盘自动纳入
        (sess_a / "raw").mkdir(exist_ok=True)
        (sess_a / "raw" / "pk_http_001.jsonl.gz").write_bytes(gzip.compress(b'{"schema_version":1}\n'))

        # 场次 B（互录被监主播 502 也抓到同局 9301，对 502 而言 501 侧的 90001 是外房 PK 贡献者）
        pk_records_b = [
            {
                "schema_version": 1,
                "received_at": 1766400310.0,
                "received_at_bj": "2026-12-22T18:45:10.000+08:00",
                "method": "HttpRanklistArmies",
                "message_id": None,
                "pk": {
                    "kind": "ranklist_snapshot",
                    "battle_id": "9301",
                    "channel_id": "8301",
                    "target_anchor_id": "502",
                    "mode_label": "巅峰赛",
                    "source_time_ms": 1766400310000,
                    "anchors": [
                        {"anchor_id": "501", "nickname": "主播A", "room_id": "77001"},
                        {"anchor_id": "502", "nickname": "主播B", "room_id": "77002"},
                    ],
                    "contributors": [
                        {
                            "anchor_id": "502",
                            "scope": "full_top100",
                            "users": [
                                {"uid": "90003", "sec_uid": "SEC_90003", "nickname": "纯外房大哥", "position": 1, "value": "888", "is_anonymous": False}
                            ],
                        },
                        {
                            "anchor_id": "501",
                            "scope": "anchor_map",
                            "users": [
                                {"uid": "90001", "sec_uid": "SEC_90001", "nickname": "本房大哥", "position": 1, "value": "500", "is_anonymous": False}
                            ],
                        },
                    ],
                },
            }
        ]
        (sess_b / PK_EVENTS_FILE).write_text(
            "\n".join(json.dumps(r, ensure_ascii=False) for r in pk_records_b) + "\n",
            encoding="utf-8",
        )

        # 1) 游客封口：本房 90001 进入 visitors.jsonl，111111 与纯外房 90003 绝不进入场次 A 的 visitors.jsonl
        token_a = "a" * 32
        info_a = advance(sess_a, data_dir, token_a, "501", "77001", final=True, current=lambda: True)
        assert info_a["visitors_sealed"] is True
        visitors_a = [
            json.loads(line)
            for line in (sess_a / "visitors.jsonl").read_text("utf-8").splitlines()
            if line.strip()
        ]
        assert [v["uid"] for v in visitors_a] == ["90001"]
        assert visitors_a[0]["fans_club_level"] == 10  # 绝不被外房 19 级覆盖

        # 2) 入自然年库：单场幂等入库（重复调用一次确认计数不翻倍）
        for _ in range(2):
            ingest_session(
                data_dir,
                target_id=tid_a,
                room_id="77001",
                anchor_uid="501",
                anchor_nickname="主播A",
                session_started_at=1766400000.0,
                visitor_generation=token_a,
                visitors_path=sess_a / "visitors.jsonl",
                pk_events_path=sess_a / PK_EVENTS_FILE,
            )

        db_path = year_db_path(data_dir, beijing_year(1766400000.0))
        with closing(connect_year(db_path, readonly=True)) as db:
            sess_items, sess_total = list_session_visitors(db, tid_a, "77001")
            assert sess_total == 1
            assert [it["uid"] for it in sess_items] == ["90001"]
            assert sess_items[0]["fans_club_level"] == 10

        # 默认 scope="room" 检索不混入纯外房路人 90003
        res_room_90003 = search_visitors(data_dir, q="纯外房大哥")
        assert res_room_90003["total"] == 0
        # scope="all" 和 scope="pk_external" 能查到纯外房 90003，且 session_count=0, external_pk_count=1
        res_all_90003 = search_visitors(data_dir, q="纯外房大哥", scope="all")
        assert res_all_90003["total"] == 1
        p90003 = res_all_90003["items"][0]
        assert p90003["session_count"] == 0
        assert p90003["external_pk_count"] == 1
        assert search_visitors(data_dir, q="90003", scope="pk_external")["total"] == 1

        # 本房大哥 90001 跨场出场（默认 scope="all"）：同时有 1 条 room 和 1 条 pk_external，通用财富 48 级更新但本房场次仍为 1
        res_90001 = search_visitors(data_dir, q="本房大哥")
        assert res_90001["total"] == 1
        p90001 = res_90001["items"][0]
        assert p90001["session_count"] == 1
        assert p90001["external_pk_count"] == 1
        assert p90001["pay_grade_level"] == 48
        assert p90001["latest_nickname"] == "本房大哥改名"

        app_all = list_visitor_appearances(data_dir, uid="90001")
        assert app_all["total"] == 2
        assert {it["appearance_kind"] for it in app_all["items"]} == {"room", "pk_external"}
        assert app_all["profile"]["session_count"] == 1
        assert app_all["profile"]["external_pk_count"] == 1
        assert list_visitor_appearances(data_dir, uid="90001", scope="room")["total"] == 1
        assert list_visitor_appearances(data_dir, uid="90001", scope="pk_external")["total"] == 1

        # 3) 双被监主播互录 PK：两场均如实入库不隐式合并
        token_b = "b" * 32
        info_b = advance(sess_b, data_dir, token_b, "502", "77002", final=True, current=lambda: True)
        assert info_b["visitors_sealed"] is True
        ingest_session(
            data_dir,
            target_id=tid_b,
            room_id="77002",
            anchor_uid="502",
            anchor_nickname="主播B",
            session_started_at=1766400000.0,
            visitor_generation=token_b,
            visitors_path=sess_b / "visitors.jsonl",
            pk_events_path=sess_b / PK_EVENTS_FILE,
        )
        app_mutual = list_visitor_appearances(data_dir, uid="90001")
        # 90001 在 A 房有 1 条 room + 1 条 pk_external(9302)，在 B 房有 1 条 pk_external(9301)
        assert app_mutual["total"] == 3
        ext_rows = [it for it in app_mutual["items"] if it["appearance_kind"] == "pk_external"]
        assert {(it["target_id"], it["battle_id"], it["peer_anchor_id"]) for it in ext_rows} == {
            (tid_a, "9302", "502"),
            (tid_b, "9301", "501"),
        }

        # 4) 重建索引 rebuild_index 同步恢复 pk_external_appearance
        meta_a = {"started_at": 1766400000.0, "anchor_uid": "501", "nickname": "主播A", **info_a}
        meta_b = {"started_at": 1766400000.0, "anchor_uid": "502", "nickname": "主播B", **info_b}
        (sess_a / "meta.json").write_text(json.dumps(meta_a, ensure_ascii=False), encoding="utf-8")
        (sess_b / "meta.json").write_text(json.dumps(meta_b, ensure_ascii=False), encoding="utf-8")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, started_at, updated_at)
                   VALUES(?,?,?,?,?,'finished',?,?,?)""",
                (tid_a, "s-a", "77001", "501", "anchor-a", str(sess_a), 1766400000.0, 1766401000.0),
            )
            db.execute(
                """INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, started_at, updated_at)
                   VALUES(?,?,?,?,?,'finished',?,?,?)""",
                (tid_b, "s-b", "77002", "502", "anchor-b", str(sess_b), 1766400000.0, 1766401000.0),
            )
        rebuilt = rebuild_index(store, data_dir)
        assert rebuilt["rebuilt_sessions"] == 2
        assert list_visitor_appearances(data_dir, uid="90001")["total"] == 3

        # 5) 网盘直传自动纳入非空 pk_events.jsonl 与 raw/pk_http_*.jsonl.gz
        files, raw_files = _sealed_files(sess_a, {"fault": None}, meta_a, include_raw=True)
        assert PK_EVENTS_FILE in files
        assert "pk_http_001.jsonl.gz" in raw_files
    finally:
        store.close()


def test_pk_rooms_api_and_local_ranklist_and_visitor_scope_contracts(tmp_path):
    from console_helpers import TestRuntime
    from fastapi.testclient import TestClient
    from src.companion.visitor_archive import advance
    from src.companion.visitor_index import ingest_session
    from src.orchestrator.server import create_app
    from test_companion_capture import LOCAL_HEADERS

    data_dir = tmp_path / "data"
    root = tmp_path / "recordings"
    store = Store(data_dir / "state.sqlite3")
    config = ServerConfig(data_dir=data_dir, output_dir=root)
    runtime = TestRuntime(store)

    rank_calls: list[str] = []
    rank_body = json.dumps(
        {
            "status_code": 0,
            "data": {
                "contributer_total_uv": 88,
                "anchor_relative_score": "领先 150",
                "anchor_rank": 1,
                "users": [
                    {
                        "score": 900,
                        "user": {
                            "id_str": "91002",
                            "sec_uid": "SEC_91002",
                            "nickname": "对面百人榜大哥",
                            "pay_grade": {"level": 42},
                            "fans_club": {"data": {"level": 14, "anchor_id": "502"}},
                        },
                    }
                ],
                "anchor_users_map": {},
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")

    tx = SyntheticTransport()

    async def http_handler(req):
        if "/webcast/user/me/" in req.url:
            return HttpResponse(200, {}, _me_ok_json())
        if "/webcast/im/fetch/" in req.url:
            return HttpResponse(200, {}, _build_im_fetch_body(77010))
        if "/webcast/linkmic/battle/ranklist_armies/" in req.url:
            qs = parse_qs(urlparse(req.url).query)
            rank_calls.append((qs.get("anchor_id") or [""])[0])
            return HttpResponse(200, {}, rank_body)
        return HttpResponse(200, {}, b'{"status_code":0,"data":{}}')

    tx.http_handler = http_handler
    start_wire = _build_battle_start_payload(
        room_id=77010, msg_id=4001, battle_id=9401, channel_id=8401,
        anchors=[
            {"anchor_id": "501", "nickname": "本房主播", "sec_anchor_id": "SEC_501", "room_id": "77010"},
            {"anchor_id": "502", "nickname": "对面主播", "sec_anchor_id": "SEC_502", "room_id": "77020"},
        ],
        shell_name="巅峰赛",
    )
    armies_wire = _build_armies_payload(
        room_id=77010, msg_id=4002, ts_ms=1_766_400_020_000,
        armies={501: [(91001, "本房观众", 300)], 502: [(91002, "对面观众", 400)]},
    )
    tx.ws_frames = [
        _wrap_push_frame([
            ("WebcastLinkMicBattleMethod", 4001, start_wire),
            ("WebcastLinkMicArmiesMethod", 4002, armies_wire),
        ])
    ]

    app = create_app(config, runtime=runtime, companion_transport=tx)
    try:
        tid = store.add_target("live-501")
        with store.transaction() as db:
            db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (tid, 1766400000.0))
        observe_room(
            store,
            tid,
            ResolvedRoom("live-501", RoomStatus.LIVE, "77010", "PK测试", "本房主播", "501"),
            1766400000.0,
        )

        # 同时准备一个已结束的历史场次用于验证 409 room_not_live 与跨场检索 scope
        hist_dir = root / "本房主播" / "2026-12-21_10-00-00" / "伴随数据"
        hist_dir.mkdir(parents=True, exist_ok=True)
        hist_pk = [
            {
                "schema_version": 1,
                "received_at": 1766300100.0,
                "received_at_bj": "2026-12-21T10:01:40.000+08:00",
                "method": "HttpRanklistArmies",
                "message_id": None,
                "pk": {
                    "kind": "ranklist_snapshot",
                    "battle_id": "9399",
                    "channel_id": "8399",
                    "target_anchor_id": "502",
                    "mode_label": "比拼",
                    "anchors": [
                        {"anchor_id": "501", "nickname": "本房主播", "room_id": "77009"},
                        {"anchor_id": "502", "nickname": "对面主播", "room_id": "77019"},
                    ],
                    "contributors": [
                        {
                            "anchor_id": "502",
                            "scope": "full_top100",
                            "users": [
                                {"uid": "92002", "sec_uid": "SEC_92002", "nickname": "历史外房路人", "position": 1, "value": "777", "is_anonymous": False, "pay_grade_level": 33}
                            ],
                        }
                    ],
                },
            }
        ]
        (hist_dir / PK_EVENTS_FILE).write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in hist_pk) + "\n", encoding="utf-8")
        tok_hist = "c" * 32
        info_hist = advance(hist_dir, data_dir, tok_hist, "501", "77009", final=True, current=lambda: True)
        meta_hist = {"session_key": "hist-s1", "room_id": "77009", "anchor_uid": "501", "nickname": "本房主播", "started_at": 1766300000.0, "ended_at": 1766301000.0, "state": "finished", **info_hist}
        (hist_dir / "meta.json").write_text(json.dumps(meta_hist, ensure_ascii=False), encoding="utf-8")
        ingest_session(
            data_dir,
            target_id=tid,
            room_id="77009",
            anchor_uid="501",
            anchor_nickname="本房主播",
            session_started_at=1766300000.0,
            visitor_generation=tok_hist,
            visitors_path=hist_dir / "visitors.jsonl",
            pk_events_path=hist_dir / PK_EVENTS_FILE,
        )
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, started_at, updated_at)
                   VALUES(?,?,?,?,?,'finished',?,?,?)""",
                (tid, "hist-s1", "77009", "501", "live-501", str(hist_dir), 1766300000.0, 1766301000.0),
            )

        with TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50200)) as local_client:
            mgr = app.state.companion_manager
            mgr.gate.min_interval_provider = lambda: 0.0
            mgr.guest_gate.min_interval_sec = 0.0
            _set_account(mgr, "888002")

            # 1) 10 项默认设置 & 缺项提交返回 422（不做旧版 9 项兼容层）
            r_set = local_client.get("/api/local/companion/settings", headers=LOCAL_HEADERS)
            assert r_set.status_code == 200
            assert len(r_set.json()["default_items"]) == 10
            assert r_set.json()["default_items"]["pk"] is True

            missing_pk = {k: v for k, v in r_set.json()["default_items"].items() if k != "pk"}
            r_bad_put = local_client.put(
                "/api/local/companion/settings",
                headers=LOCAL_HEADERS,
                json={
                    "thousand_interval_sec": 60,
                    "audience34_interval_sec": 120,
                    "audience30_interval_sec": 30,
                    "http_min_interval_sec": 1.5,
                    "merge_grace_sec": 300,
                    "save_raw_archive": True,
                    "default_items": missing_pk,
                },
            )
            assert r_bad_put.status_code == 422

            # 等待直播房 77010 采集落盘
            import time as _time
            deadline = _time.monotonic() + 4.0
            while _time.monotonic() < deadline:
                resp_pk = local_client.get(f"/api/companion/rooms/{tid}/77010/pk")
                if resp_pk.status_code == 200 and resp_pk.json().get("battle_count", 0) >= 1:
                    break
                _time.sleep(0.05)

            # 2) /summary 返回 pk_summary 与 type_counts.pk
            r_sum = local_client.get(f"/api/companion/rooms/{tid}/77010/summary")
            assert r_sum.status_code == 200
            sum_body = r_sum.json()
            assert sum_body["type_counts"]["pk"] == 1
            assert sum_body["pk_summary"]["battle_count"] == 1
            assert sum_body["pk_summary"]["active_battle"]["battle_id"] == "9401"

            # 3) /messages?types=pk 返回里程碑
            r_msgs = local_client.get(f"/api/companion/rooms/{tid}/77010/messages", params={"types": "pk"})
            assert r_msgs.status_code == 200
            assert r_msgs.json()["total"] == 1
            assert r_msgs.json()["items"][0]["event_type"] == "pk"

            # 4) /pk 局域网只读可访问；/api/local/.../pk/ranklist 局域网 403 local_only（不嵌套 with 避免二次关闭 lifespan）
            lan_client = TestClient(app, base_url="http://192.168.1.9:8000", client=("192.168.1.9", 50201))
            r_lan_pk = lan_client.get(f"/api/companion/rooms/{tid}/77010/pk")
            assert r_lan_pk.status_code == 200
            assert r_lan_pk.json()["selected_battle"]["battle_id"] == "9401"
            r_lan_post = lan_client.post(
                f"/api/local/companion/rooms/{tid}/77010/pk/ranklist",
                json={"battle_id": "9401", "anchor_id": "502"},
            )
            assert r_lan_post.status_code == 403
            assert r_lan_post.json()["code"] == "local_only"

            # 5) 历史结束场次手动补查返回 409 room_not_live
            r_hist_post = local_client.post(
                f"/api/local/companion/rooms/{tid}/77009/pk/ranklist",
                headers=LOCAL_HEADERS,
                json={"battle_id": "9399", "anchor_id": "502"},
            )
            assert r_hist_post.status_code == 409
            assert r_hist_post.json()["code"] == "room_not_live"

            # 6) 本机直播房手动查对面 502 百人完整榜成功，立即刷新 /pk，5 秒内重复点击返回 429
            r_live_post = local_client.post(
                f"/api/local/companion/rooms/{tid}/77010/pk/ranklist",
                headers=LOCAL_HEADERS,
                json={"battle_id": "9401", "anchor_id": "502"},
            )
            assert r_live_post.status_code == 200
            post_body = r_live_post.json()
            assert post_body["ok"] is True
            assert post_body["total_uv"] == 88
            assert post_body["pk"]["selected_battle"]["contributors_by_anchor"]["502"]["source_scope"] == "full_top100"
            assert rank_calls == ["502"]

            r_repeat = local_client.post(
                f"/api/local/companion/rooms/{tid}/77010/pk/ranklist",
                headers=LOCAL_HEADERS,
                json={"battle_id": "9401", "anchor_id": "502"},
            )
            assert r_repeat.status_code == 429

            # 7) 外房贡献者点开 visitor-card 正常返回资料且 in_visitor_archive=False
            r_card = local_client.get(f"/api/companion/rooms/{tid}/77009/visitor-card", params={"user_key": "uid:92002"})
            assert r_card.status_code == 200
            assert r_card.json()["in_visitor_archive"] is False
            assert r_card.json()["user"]["nickname"] == "历史外房路人"

            # 8) /api/companion/visitors/search 与 /appearances 的 scope 契约
            r_s_def = local_client.get("/api/companion/visitors/search", params={"q": "历史外房路人"})
            assert r_s_def.status_code == 200
            assert r_s_def.json()["total"] == 0
            r_s_all = local_client.get("/api/companion/visitors/search", params={"q": "历史外房路人", "scope": "all"})
            assert r_s_all.status_code == 200
            assert r_s_all.json()["total"] == 1
            assert r_s_all.json()["items"][0]["external_pk_count"] == 1
            r_app = local_client.get("/api/companion/visitors/appearances", params={"uid": "92002"})
            assert r_app.status_code == 200
            assert r_app.json()["total"] == 1
            assert r_app.json()["items"][0]["appearance_kind"] == "pk_external"
            assert r_app.json()["items"][0]["battle_id"] == "9399"
    finally:
        store.close()


def test_decode_linkmic_list_real_nested_user_and_user_infos() -> None:
    """实测线上 /webcast/linkmic/list/ 将主播包在 data.user[*].user 与 battle_stats.user_infos[*].user 中。"""
    payload = {
        "status_code": 0,
        "data": {
            "user": [
                {
                    "linker_id": 7722468843205465138,
                    "user": {
                        "id": 93954576533,
                        "id_str": "93954576533",
                        "nickname": "睡懵的小七",
                        "sec_uid": "MS4wLjABAAAA_HOST",
                        "own_room": {"room_ids_str": ["7722460221731490569"]},
                    },
                },
                {
                    "linker_id": 7722468843205465138,
                    "user": {
                        "id": 61716340436,
                        "id_str": "61716340436",
                        "nickname": "米琪",
                        "sec_uid": "MS4wLjABAAAA_PEER",
                    },
                },
            ],
            "battle_stats": {
                "battle_id": 7722469758164177939,
                "channel_id": 7722468843205465138,
                "battle_settings": {
                    "battle_id": 7722469758164177939,
                    "channel_id": 7722468843205465138,
                    "duration": 300,
                    "finished": 0,
                },
                "user_infos": {
                    "61716340436": {
                        "room_id": "7722365259318676233",
                        "multi_pk_team_id": 2,
                        "user": {
                            "user_id_str": "61716340436",
                            "nick_name": "米琪",
                            "sec_uid": "MS4wLjABAAAA_PEER",
                        },
                    },
                    "93954576533": {
                        "room_id": "7722460221731490569",
                        "multi_pk_team_id": 1,
                        "user": {
                            "user_id_str": "93954576533",
                            "nick_name": "睡懵的小七",
                            "sec_uid": "MS4wLjABAAAA_HOST",
                        },
                    },
                },
                "battle_scores": [
                    {
                        "user_id_str": "93954576533",
                        "score": 1200,
                        "battle_rank": 1,
                        "multi_pk_team_score": 1200,
                    },
                    {
                        "user_id_str": "61716340436",
                        "score": 800,
                        "battle_rank": 2,
                        "multi_pk_team_score": 800,
                    },
                ],
                "battle_armies": [],
            },
        },
    }
    snap = decode_linkmic_list_json(
        json.dumps(payload).encode("utf-8"),
        room_id="7722460221731490569",
        received_at=1798026000.0,
    )
    assert snap is not None
    assert snap["battle_id"] == "7722469758164177939"
    assert snap["is_team_mode"] is True
    by_aid = {a["anchor_id"]: a for a in snap["anchors"]}
    assert by_aid["93954576533"]["nickname"] == "睡懵的小七"
    assert by_aid["93954576533"]["room_id"] == "7722460221731490569"
    assert by_aid["93954576533"]["team_id"] == 1
    assert by_aid["61716340436"]["nickname"] == "米琪"
    assert by_aid["61716340436"]["room_id"] == "7722365259318676233"
    assert by_aid["61716340436"]["team_id"] == 2
    s_by_aid = {s["anchor_id"]: s for s in snap["scores"]}
    assert s_by_aid["93954576533"]["team_id"] == 1
    assert s_by_aid["93954576533"]["team_score"] == "1200"




