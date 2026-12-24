"""离线双档大热房合成夹具生成器（供 T145 后端压测与 T146 浏览器互动性能护栏共用）。"""
from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from src.companion import visitor_archive, visitor_index
from src.companion.archive_writer import CompanionArchiveWriter, MESSAGES_FILE, PK_EVENTS_FILE
from src.companion.parser import ParsedRank
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.storage import Store


def heavy_mode_enabled() -> bool:
    return str(os.environ.get("MUMU_HEAVY_STRESS", "")).strip().lower() in ("1", "true", "yes", "on")


def _write_jsonl_fast(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as fh:
        fh.write("".join(lines).encode("utf-8"))


def build_hot_room_dataset(
    store: Store,
    data_dir: Path,
    media_dir: Path,
    *,
    message_count: int = 20_000,
    visitor_count: int = 5_000,
    pk_battles: int = 5,
    pk_scores_per_battle: int = 180,
    extra_sealed_rooms: int = 1,
    include_failed_origin: bool = True,
) -> dict[str, Any]:
    """在隔离目录内快速合成真实结构的在播热房 + 已封口历史房 + 每主播自然年观众库 + 失败原始流分卷。"""
    base_ts = 1798128000.0  # 2026-12-25 00:00:00 +08:00
    media_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    # 1. 主在播热房（默认 2 万消息 / 5 千游客 / 5 局 5 人 PK；高压档 20 万消息 / 5 万游客 / 20 局 PK）
    live_tid = store.add_target("https://live.douyin.com/990001", auto_record=True, now=base_ts)
    live_room_id = "7990001"
    live_anchor_uid = "58295419229"
    live_session_key = f"room:{live_room_id}"
    with store.transaction() as db:
        db.execute(
            "INSERT INTO companion_settings(target_id, enabled, updated_at) VALUES(?,1,?)",
            (live_tid, base_ts),
        )
        db.execute(
            """UPDATE targets SET nickname=?, anchor_uid=?, trusted_status='live',
               room_id=?, session_key=?, record_session_key=?, updated_at=? WHERE id=?""",
            ("压测热房小好", live_anchor_uid, live_room_id, live_session_key, live_session_key, base_ts, live_tid),
        )
        db.execute(
            """INSERT INTO recording_sessions(target_id, session_key, started_at, room_id, anchor_uid,
               nickname, web_rid, recording_root, recording_directory)
               VALUES(?,?,?,?,?,?,?,?,?)""",
            (
                live_tid,
                live_session_key,
                base_ts,
                live_room_id,
                live_anchor_uid,
                "压测热房小好",
                "990001",
                str(media_dir),
                str(media_dir / "压测热房小好" / f"2026-12-25_0000_{live_room_id}"),
            ),
        )

    live_sess_dir = media_dir / "压测热房小好" / f"2026-12-25_0000_{live_room_id}"
    writer = CompanionArchiveWriter(
        recording_root=media_dir,
        room_id=live_room_id,
        session_key=live_session_key,
        anchor_uid=live_anchor_uid,
        web_rid="990001",
        nickname="压测热房小好",
        formal_session_dir=live_sess_dir,
        started_at=base_ts,
    )
    # 写入三榜（thousand / audience34 / audience30）各若干版本，同时由公有接口初始化正式伴随目录
    for rev in range(6):
        obs_ts = base_ts + 120.0 * (rev + 1)
        t_entries = [
            {"rank": str(k + 1), "uid": str(800_000_000 + k), "sec_uid": f"MS4wLjABAAAA_stress_{k:06d}", "nickname": f"热房大哥{k}", "score": str(50000 - k * 1000 + rev * 100), "online": True, "pay_grade_level": 45}
            for k in range(min(30, visitor_count))
        ]
        writer.record_rank(ParsedRank(source="thousand", observed_at=obs_ts, observed_at_bj="2026-12-25T00:05:00+08:00", capture_phase="live", entries=t_entries))
        a34_entries = [
            {"rank": str(k + 1), "uid": str(800_000_000 + k + rev), "sec_uid": f"MS4wLjABAAAA_stress_{k + rev:06d}", "nickname": f"观众_{k + rev:05d}", "score": str(2000 - k * 10)}
            for k in range(min(60, visitor_count - 10))
        ]
        writer.record_rank(ParsedRank(source="audience34", observed_at=obs_ts, observed_at_bj="2026-12-25T00:05:00+08:00", capture_phase="live", entries=a34_entries))
        a30_entries = [
            {"rank": str(k + 1), "uid": str(800_000_000 + k + rev * 2), "sec_uid": f"MS4wLjABAAAA_stress_{k + rev * 2:06d}", "nickname": f"观众_{k + rev * 2:05d}"}
            for k in range(min(80, visitor_count - 20))
        ]
        writer.record_rank(ParsedRank(source="audience30", observed_at=obs_ts, observed_at_bj="2026-12-25T00:05:00+08:00", capture_phase="live", entries=a30_entries))

    comp_dir = writer.directory
    assert comp_dir is not None

    # 高速生成 messages.jsonl（混合 chat / gift / member / social / thousand_milestone）
    msg_lines: list[str] = []
    step_sec = 3600.0 / max(1, message_count)
    for i in range(message_count):
        v_idx = i % visitor_count
        uid = str(800_000_000 + v_idx)
        sec = f"MS4wLjABAAAA_stress_{v_idx:06d}"
        nick = f"热房大哥{v_idx}" if v_idx < 20 else f"观众_{v_idx:05d}"
        ts = base_ts + i * step_sec
        mod = i % 20
        if mod == 0:
            etype = "gift"
            method = "WebcastGiftMessage"
            content = "送出 嘉年华 x1" if v_idx < 5 else "送出 玫瑰 x5"
            detail = {
                "gift_id": "g_big" if v_idx < 5 else "g_rose",
                "gift_name": "嘉年华" if v_idx < 5 else "玫瑰",
                "diamond_count": 3000 if v_idx < 5 else 10,
                "repeat_count": 1 if v_idx < 5 else 5,
                "combo_count": 1 if v_idx < 5 else 5,
                "group_id": str(500000 + i),
                "repeat_end": 1,
            }
        elif mod == 1:
            etype = "member"
            method = "WebcastMemberMessage"
            content = "来了"
            detail = {"member_count": 1200 + (i % 800)}
        elif mod == 2 and v_idx < 15:
            etype = "thousand_milestone"
            method = "WebcastChatMessage"
            content = "达到千钻里程碑"
            detail = {"milestone_no": str(v_idx + 1)}
        else:
            etype = "chat"
            method = "WebcastChatMessage"
            content = f"666主播加油 弹幕编号{i}" if v_idx % 3 == 0 else f"欢迎光临 {i}"
            detail = {}
        rec = {
            "schema_version": 1,
            "event_type": etype,
            "method": method,
            "message_id": str(10_000_000 + i),
            "room_id": live_room_id,
            "platform_time": int(ts * 1000),
            "platform_time_unit": "ms",
            "received_at": round(ts, 3),
            "received_at_bj": "2026-12-25T00:00:01+08:00",
            "sender": {
                "uid": uid,
                "sec_uid": sec,
                "webcast_uid": None,
                "nickname": nick,
                "display_name": nick,
                "pay_grade_level": 45 if v_idx < 10 else (20 if v_idx < 100 else 5),
                "fans_club_level": 18 if v_idx < 30 else None,
            },
            "recipient": None,
            "content": content,
            "detail": detail,
        }
        msg_lines.append(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
    _write_jsonl_fast(comp_dir / MESSAGES_FILE, msg_lines)
    writer.message_count = message_count

    # 写入多局 5 人 PK（含高频 scores 与双方贡献者）
    pk_lines: list[str] = []
    for b_idx in range(pk_battles):
        bid = f"battle_{b_idx + 1}"
        cid = f"chan_{b_idx + 1}"
        b_start = base_ts + 180.0 * b_idx + 60.0
        anchors = [
            {"anchor_id": live_anchor_uid, "nickname": "压测热房小好"},
            {"anchor_id": f"6000{b_idx}1", "nickname": f"对手甲{b_idx}"},
            {"anchor_id": f"6000{b_idx}2", "nickname": f"对手乙{b_idx}"},
            {"anchor_id": f"6000{b_idx}3", "nickname": f"对手丙{b_idx}"},
            {"anchor_id": f"6000{b_idx}4", "nickname": f"对手丁{b_idx}"},
        ]
        pk_lines.append(
            json.dumps(
                {
                    "schema_version": 1,
                    "received_at": b_start,
                    "received_at_bj": "2026-12-25T00:01:00+08:00",
                    "method": "WebcastLinkMicBattleMethod",
                    "message_id": f"pks_{b_idx}",
                    "pk": {
                        "kind": "start",
                        "milestone": "start",
                        "battle_id": bid,
                        "channel_id": cid,
                        "mode_label": "巅峰赛",
                        "start_time_ms": int(b_start * 1000),
                        "duration_seconds": 180,
                        "anchors": anchors,
                        "scores": [],
                        "contributors": [],
                    },
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
            + "\n"
        )
        for s_idx in range(1, pk_scores_per_battle + 1):
            st = b_start + s_idx * 0.8
            scores = [
                {
                    "anchor_id": a["anchor_id"],
                    "value": str(s_idx * (100 - pos * 12)),
                    "display": str(s_idx * (100 - pos * 12)),
                    "quality": "observed",
                    "battle_rank": pos + 1,
                }
                for pos, a in enumerate(anchors)
            ]
            pk_lines.append(
                json.dumps(
                    {
                        "schema_version": 1,
                        "received_at": st,
                        "received_at_bj": "2026-12-25T00:02:00+08:00",
                        "method": "WebcastLinkMicMethod",
                        "message_id": f"pksc_{b_idx}_{s_idx}",
                        "pk": {
                            "kind": "scores",
                            "battle_id": bid,
                            "channel_id": cid,
                            "source_time_ms": int(st * 1000),
                            "scores": scores,
                            "contributors": [],
                        },
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                + "\n"
            )
        # 贡献者与结算（最后一局保持 running 供顶部实时 PK 条展示）
        pk_lines.append(
            json.dumps(
                {
                    "schema_version": 1,
                    "received_at": b_start + pk_scores_per_battle * 0.8 + 1.0,
                    "received_at_bj": "2026-12-25T00:04:00+08:00",
                    "method": "WebcastLinkMicArmiesMethod",
                    "message_id": f"pka_{b_idx}",
                    "pk": {
                        "kind": "contributors",
                        "battle_id": bid,
                        "channel_id": cid,
                        "source_time_ms": int((b_start + pk_scores_per_battle * 0.8 + 1.0) * 1000),
                        "scores": [],
                        "contributors": [
                            {
                                "anchor_id": live_anchor_uid,
                                "scope": "ws_top20",
                                "users": [
                                    {"uid": str(800_000_000 + u), "sec_uid": f"MS4wLjABAAAA_stress_{u:06d}", "nickname": f"热房大哥{u}", "position": u + 1, "value": str(9000 - u * 500), "is_anonymous": False}
                                    for u in range(10)
                                ],
                            },
                            {
                                "anchor_id": f"6000{b_idx}1",
                                "scope": "ws_top20",
                                "users": [
                                    {"uid": str(950_000_000 + b_idx * 10 + u), "nickname": f"外房榜一大哥{b_idx}_{u}", "position": u + 1, "value": str(7000 - u * 400), "is_anonymous": False}
                                    for u in range(5)
                                ],
                            },
                        ],
                    },
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
            + "\n"
        )
        if b_idx < pk_battles - 1:
            pk_lines.append(
                json.dumps(
                    {
                        "schema_version": 1,
                        "received_at": b_start + pk_scores_per_battle * 0.8 + 2.0,
                        "received_at_bj": "2026-12-25T00:04:05+08:00",
                        "method": "WebcastLinkMicBattleFinishMethod",
                        "message_id": f"pkf_{b_idx}",
                        "pk": {
                            "kind": "finish",
                            "milestone": "finish",
                            "battle_id": bid,
                            "channel_id": cid,
                            "status_raw": 3,
                            "source_time_ms": int((b_start + pk_scores_per_battle * 0.8 + 2.0) * 1000),
                            "scores": [
                                {"anchor_id": a["anchor_id"], "value": str(pk_scores_per_battle * (100 - pos * 12)), "display": str(pk_scores_per_battle * (100 - pos * 12)), "quality": "observed", "battle_rank": pos + 1}
                                for pos, a in enumerate(anchors)
                            ],
                            "contributors": [],
                        },
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                + "\n"
            )
    _write_jsonl_fast(comp_dir / PK_EVENTS_FILE, pk_lines)

    # 通过真实 visitor_archive.advance 驱动完整工作库构建（同时可测播期批量提交耗时）
    live_token = "a" * 32
    wb = visitor_archive.VisitorWorkbook(data_dir, live_token)
    try:
        while True:
            state = visitor_archive.advance(
                comp_dir, data_dir, live_token, live_anchor_uid, live_room_id, final=False, workbook=wb
            )
            if not state.get("visitor_pending"):
                break
    finally:
        wb.close()
    writer.extra_meta.update({**state, "visitor_generation": live_token, "visitors_sealed": False})
    writer.write_meta(state="collecting")

    with store.transaction() as db:
        db.execute(
            """INSERT INTO companion_sessions
               (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                message_count, thousand_changes, audience34_changes, gap_count, started_at, updated_at)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (
                live_tid,
                live_session_key,
                live_room_id,
                live_anchor_uid,
                "990001",
                "collecting",
                str(comp_dir),
                message_count,
                6,
                6,
                0,
                base_ts,
                base_ts + 3600.0,
            ),
        )

    # 可选：为热房挂载 1 卷已发布 + 1 卷失败的原始流分卷，供任务详情 UI 交互验证
    if include_failed_origin:
        stage_id = "e" * 32
        stage_dir = media_dir / "_录制中" / "origin" / stage_id
        stage_dir.mkdir(parents=True, exist_ok=True)
        failed_raw = stage_dir / "r0001_p0002.flv"
        failed_raw.write_bytes(b"FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00" + b"\x00" * 4096)
        st_f = failed_raw.stat()
        ident_f = json.dumps([st_f.st_dev, st_f.st_ino, st_f.st_size, st_f.st_mtime_ns])
        owner_f = json.dumps([st_f.st_dev, st_f.st_ino])
        manifest_f = json.dumps([{"run_seq": 1, "part_seq": 2, "protocol": "flv", "raw_path": str(failed_raw), "file_identity": ident_f}])
        with store.transaction() as db:
            db.execute(
                """INSERT INTO origin_stream_sessions
                   (target_id, session_key, stage_id, recording_root, room_id, anchor_uid, web_rid, epoch,
                    target_min_tier, target_max_tier, actual_tier, actual_label, actual_resolution, state, directory,
                    permanent_error_code, permanent_error_detail, started_at, updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    live_tid, live_session_key, stage_id, str(media_dir), live_room_id, live_anchor_uid, "990001", 1,
                    1, 2, 1, "原画", "1080x1920", "finished", str(live_sess_dir),
                    "media_invalid", "音视频时钟复位不一致", base_ts, base_ts + 3600.0,
                ),
            )
            db.execute(
                """INSERT INTO origin_stream_segments
                   (target_id, session_key, run_seq, part_seq, epoch, raw_path, file_owner, file_identity,
                    size_bytes, protocol, has_media, state, volume_index, started_at, ended_at, error_detail)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    live_tid, live_session_key, 1, 2, 1, str(failed_raw), owner_f, ident_f,
                    st_f.st_size, "flv", 1, "failed", 2, base_ts + 600.0, base_ts + 1100.0, "media_invalid",
                ),
            )
            db.execute(
                """INSERT INTO origin_stream_volumes
                   (target_id, session_key, volume_index, recording_root, anchor_uid, room_id, epoch,
                    file_name, file_path, size_bytes, duration_sec, has_audio, actual_label, source_manifest,
                    source_count, state, sources_cleaned, work_dir, planned_peak_bytes, published_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    live_tid, live_session_key, 1, str(media_dir), live_anchor_uid, live_room_id, 1,
                    "001.mp4", str(live_sess_dir / "原始流" / "001.mp4"), 512 * 1024 * 1024, 600.0, 1, "原画",
                    "[]", 1, "published", 1, str(media_dir / "_录制中" / "origin_work" / ("1" * 32)), 1024, base_ts + 605.0,
                ),
            )
            db.execute(
                """INSERT INTO origin_stream_volumes
                   (target_id, session_key, volume_index, recording_root, anchor_uid, room_id, epoch,
                    file_name, file_path, actual_label, source_manifest, source_count, state, sources_cleaned,
                    work_dir, planned_peak_bytes, error_code, error_detail)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    live_tid, live_session_key, 2, str(media_dir), live_anchor_uid, live_room_id, 1,
                    "002.mp4", str(live_sess_dir / "原始流" / "002.mp4"), "原画", manifest_f, 1, "failed", 0,
                    str(media_dir / "_录制中" / "origin_work" / ("2" * 32)), 1024, "media_invalid", "音视频时钟复位不一致",
                ),
            )

    # 2. 额外已封口历史房并写入每主播自然年观众库（user_version=2）供跨主播搜人与 SQLite 计划核验
    sealed_rooms: list[dict[str, str]] = []
    for idx in range(extra_sealed_rooms):
        h_tid = store.add_target(f"https://live.douyin.com/99100{idx}", auto_record=False, now=base_ts - 7200.0)
        h_room_id = f"799100{idx}"
        h_anchor_uid = f"58295499{idx}"
        h_skey = f"room:{h_room_id}"
        h_nick = f"历史压测主播{idx}"
        h_dir = media_dir / h_nick / f"2026-12-24_2000_{h_room_id}"
        hw = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id=h_room_id,
            session_key=h_skey,
            anchor_uid=h_anchor_uid,
            web_rid=f"99100{idx}",
            nickname=h_nick,
            formal_session_dir=h_dir,
            started_at=base_ts - 7200.0,
        )
        h_msgs = [
            {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": str(90_000_000 + idx * 10000 + j),
                "room_id": h_room_id,
                "received_at": base_ts - 7200.0 + j * 2.0,
                "received_at_bj": "2026-12-24T20:00:01+08:00",
                "sender": {
                    "uid": str(800_000_000 + (j % min(visitor_count, 2000))),
                    "sec_uid": f"MS4wLjABAAAA_stress_{j % min(visitor_count, 2000):06d}",
                    "nickname": f"热房大哥{j % min(visitor_count, 2000)}" if (j % min(visitor_count, 2000)) < 20 else f"观众_{j % min(visitor_count, 2000):05d}",
                    "pay_grade_level": 45 if (j % min(visitor_count, 2000)) < 10 else 8,
                },
                "recipient": None,
                "content": f"历史弹幕{j}",
                "detail": {},
            }
            for j in range(min(visitor_count, 2000))
        ]
        hw.append_messages(h_msgs)
        h_token = f"{idx + 1:032x}"
        h_state = visitor_archive.advance(hw.directory, data_dir, h_token, h_anchor_uid, h_room_id, final=True)
        hw.extra_meta.update({**h_state, "visitor_generation": h_token, "visitors_sealed": True})
        hw.write_meta(state="finished", ended_at=base_ts - 3600.0)
        visitor_index.ingest_session(
            data_dir,
            target_id=h_tid,
            room_id=h_room_id,
            anchor_uid=h_anchor_uid,
            anchor_nickname=h_nick,
            session_started_at=base_ts - 7200.0,
            visitor_generation=h_token,
            visitors_path=hw.directory / "visitors.jsonl",
        )
        with store.transaction() as db:
            db.execute("UPDATE targets SET nickname=?, anchor_uid=? WHERE id=?", (h_nick, h_anchor_uid, h_tid))
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_changes, audience34_changes, gap_count, started_at, updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (h_tid, h_skey, h_room_id, h_anchor_uid, f"99100{idx}", "finished", str(hw.directory), len(h_msgs), 0, 0, 0, base_ts - 7200.0, base_ts - 3600.0),
            )
        sealed_rooms.append({"target_id": h_tid, "room_id": h_room_id, "session_key": h_skey, "anchor_uid": h_anchor_uid})

    return {
        "live": {
            "target_id": live_tid,
            "room_id": live_room_id,
            "session_key": live_session_key,
            "anchor_uid": live_anchor_uid,
            "companion_dir": comp_dir,
            "token": live_token,
        },
        "sealed": sealed_rooms,
        "sample_uid": "800000000",
        "sample_sec_uid": "MS4wLjABAAAA_stress_000000",
    }
