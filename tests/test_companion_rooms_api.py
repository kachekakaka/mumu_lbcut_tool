"""房间数据可视化读模型与 HTTP 接口端到端测试（真实 SQLite + 真实磁盘伴随档案）。"""

from __future__ import annotations

import json
import os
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
        t1 = _add_live_target(store, "https://live.douyin.com/111", "111", "101", "在播主播", "7001", 1765400100.0, live=True)
        t2 = _add_live_target(store, "https://live.douyin.com/222", "222", "u2", "历史主播", "7002", 1765400000.0, live=False)

        # t1 在播期间已经直写正式场次目录
        w1 = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7001",
            session_key="room:7001",
            anchor_uid="101",
            web_rid="111",
            nickname="在播主播",
            formal_session_dir=media_dir / "在播主播" / "2026-12-11_2000_7001",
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
        w2.append_messages([_msg("chat", 1765390000.0 + i, room_id="7002") for i in range(35)])
        w2.write_meta(state="finished", ended_at=1765393600.0)

        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, thousand_updated_at, thousand_changes, audience34_updated_at,
                    audience34_changes, gap_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (t1, "room:7001", "7001", "101", "111", "collecting", str(w1.directory), 1, None, 0, None, 0, 0, 1765400120.0),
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


def _attach_evidence(db, job, directory, uid, rid):
    from src.orchestrator.recording_archive import identity
    jrow = db.execute("SELECT target_id, session_key, recording_root FROM jobs WHERE id=?", (job,)).fetchone()
    tid = jrow["target_id"]
    skey = jrow["session_key"] or ("room:" + rid)
    rec_root = jrow["recording_root"] or str(directory.parent.parent)
    db.execute("UPDATE jobs SET worker_run_id=? WHERE id=?", (job, job))
    db.execute("INSERT OR IGNORE INTO recording_admissions VALUES(?,?,?,?,?,?)", (job, rid, uid, "主播", "111", 1))
    db.execute(
        """INSERT OR IGNORE INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,
           nickname,web_rid,title_step,status,recording_root,recording_directory)
           VALUES(?,?,?,1,?,?,'主播','111','done','only_record',?,?)""",
        (tid, skey, job, rid, uid, rec_root, str(directory)),
    )
    db.execute("INSERT OR IGNORE INTO session_room_bindings VALUES(?,?,?,?,?,?,?)",
               (rec_root, uid, rid, str(directory), skey, 1, 1))
    for row in db.execute("SELECT * FROM segments WHERE job_id=? ORDER BY segment_index", (job,)).fetchall():
        i = row["segment_index"]
        vol_idx = row["session_index"] or i
        path = Path(row["archive_path"] or row["file_path"])
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(b"clip")
        raw = str(Path(rec_root)/"_录制中"/job/f"part_{i:06d}.mp4")
        proof = identity(path)
        is_review = "review" in (row["archive_state"] or "")
        vol_kind = "review" if is_review else ("aborted" if row["status"] == "aborted" else "normal")
        vol_state = "review_saved" if is_review else "published"
        seg_archive = "review_saved" if is_review else "published"
        db.execute(
            "UPDATE segments SET started=1,volume_index=?,raw_path=?,terminal_path=?,archive_state=?,archive_path=?,archive_identity=? WHERE job_id=? AND segment_index=?",
            (vol_idx, raw, raw, seg_archive, str(path), json.dumps(proof), job, i),
        )
        db.execute("INSERT OR REPLACE INTO segment_playback VALUES(?,?,?)", (job, i, row["started_at"]))
        manifest = [dict(
            job_id=job,
            segment_index=i,
            started_at=row["started_at"],
            ended_at=(row["started_at"] + row["duration_sec"]) if (row["started_at"] and row["duration_sec"]) else None,
            duration_sec=row["duration_sec"],
            playable_duration_sec=row["duration_sec"],
            written_duration_sec=row["duration_sec"],
            media_offset=0.0,
            reason="画面身份未确认" if is_review else None,
        )]
        db.execute(
            """INSERT OR REPLACE INTO simulator_volumes(
               target_id,session_key,volume_index,room_id,anchor_uid,recording_root,
               kind,state,file_name,file_path,file_identity,size_bytes,duration_sec,
               has_audio,source_count,contains_interrupted,degraded_from_merge,
               source_manifest,quality_flags_json,sources_cleaned,created_at,updated_at,published_at)
               VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,1,1,?,0,?,'[]',1,1,1,1)""",
            (tid, skey, vol_idx, rid, uid, rec_root, vol_kind, vol_state, path.name, str(path),
             json.dumps(proof), proof[2], row["duration_sec"], int(vol_kind == "aborted"),
             json.dumps(manifest, ensure_ascii=False)),
        )
        for kind in ("segment_started", "segment_"+row["status"]):
            event = dict(event=kind, run_id=job, job_id=job, segment_index=i, file_path=raw,
                         room_identity_status="verified" if not is_review else "unconfirmed",
                         decoded_file=proof, duration_sec=row["duration_sec"], generation_id=1)
            db.execute("INSERT INTO events(job_id,event_id,kind,payload,received_at) VALUES(?,?,?,?,?)", (job, f"{kind}:{i}", kind, json.dumps(event), 1))


def test_room_all_saved_files_and_strict_position_evidence(tmp_path):
    store, root, client = _setup_app(tmp_path)
    try:
        tid = _add_live_target(store, "111", "111", "321", "主播", "7100", 100, live=False)
        directory = root/"主播"/"场次"
        writer = CompanionArchiveWriter(recording_root=root, room_id="7100", session_key="room:7100",
            anchor_uid="321", web_rid="111", nickname="主播", formal_session_dir=directory)
        writer.append_messages([_msg("chat", ts) for ts in (100, 107.99, 108, 109, 110, 118, 120)])
        writer.write_meta(state="finished", ended_at=250)
        with store.transaction() as db:
            db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,directory,updated_at) VALUES(?,?,?,?,?,?,?)",
                       (tid, "room:7100", "7100", "321", "finished", str(writer.directory), 250))
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,recording_root,created_at) VALUES('j',?,'room:7100','7100','finished',?,100)",
                       (tid, str(root)))
            for i in range(1, 14):
                is_review = 8 <= i <= 12
                name = f"{i:03d}-中断.mp4" if i < 8 else f"{i:03d}.mp4"
                path = directory/"待核对"/f"{i:03d}-待核对.mp4" if is_review else directory/name
                state = ("review_saved" if i < 12 else "review_published") if is_review else "archived"
                db.execute("""INSERT INTO segments(job_id,segment_index,session_index,status,archive_state,file_path,archive_path,
                    duration_sec,started_at,ended_at,created_at,updated_at) VALUES('j',?,?,?,?,?,?,8,?,300,100,300)""",
                    (i, i, "finished" if i == 13 else "aborted", state, None if is_review else str(path), str(path), 90+i*10))
            _attach_evidence(db, "j", directory, "321", "7100")
        base = f"/api/companion/rooms/{tid}/7100"
        def segments():
            return client.get(base+"/summary").json()["segments"]
        def refs():
            return [x["segment_ref"] for x in client.get(base+"/messages?order=asc").json()["items"]]
        assert client.get("/api/companion/rooms").json()["items"][0]["segment_count"] == 13
        parts = segments()
        assert [s["segment_kind"] for s in parts] == ["aborted"]*7+["review"]*5+["normal"]
        # 重启不复播也要按原始消息修正计数。迟到的尾片由归档通知，读取端不写文件。
        import asyncio
        from types import SimpleNamespace
        from src.companion.manager import CompanionManager
        runtime = SimpleNamespace(store=store, config=SimpleNamespace(data_dir=store.path.parent, output_dir=root))
        manager = CompanionManager(runtime)
        meta = writer.directory / "meta.json"
        with (writer.directory / "messages.jsonl").open("ab") as out:
            out.write(b'bad\n' + json.dumps(_msg("chat", 235)).encode() + b'\n{"truncated"')
        with store.transaction() as db:
            db.execute("UPDATE companion_sessions SET state='collecting' WHERE target_id=? AND room_id='7100'", (tid,))
            db.execute("UPDATE segments SET archive_state='staged' WHERE segment_index=13")
            db.execute("UPDATE simulator_volumes SET state='planned' WHERE target_id=? AND volume_index=13", (tid,))
        assert json.loads(meta.read_text(encoding="utf8"))["segments"] == []
        asyncio.run(manager.sync_once())
        corrected = json.loads(meta.read_text(encoding="utf8"))
        assert corrected["message_count"] == 8 and len(corrected["segments"]) == 12
        with store.transaction() as db:
            db.execute("UPDATE segments SET archive_state='published' WHERE segment_index=13")
            db.execute("UPDATE simulator_volumes SET state='published' WHERE target_id=? AND volume_index=13", (tid,))
        asyncio.run(manager.sync_once())
        assert json.loads(meta.read_text(encoding="utf8"))["segments"] == parts
        assert store.row("SELECT message_count FROM companion_sessions")["message_count"] == 8
        assert parts[7]["position_unavailable_reason"] == "画面身份未确认"
        assert parts[12]["started_at"] == 220 and parts[12]["ended_at"] == 228
        assert str(root) not in str(parts)
        r = refs()
        assert r[0]["offset_sec"] == 0 and 7 < r[1]["offset_sec"] < 8
        assert r[2:4] == [None, None] and r[4]["session_index"] == 2 and r[5] is None
        with store.transaction() as db:
            def _set_manifest_start(vol_idx, started_val):
                m = json.loads(db.execute("SELECT source_manifest FROM simulator_volumes WHERE target_id=? AND volume_index=?", (tid, vol_idx)).fetchone()[0])
                m[0]["started_at"] = started_val
                db.execute("UPDATE simulator_volumes SET source_manifest=? WHERE target_id=? AND volume_index=?", (json.dumps(m), tid, vol_idx))
            _set_manifest_start(2, 108)
            _set_manifest_start(3, 109)
            _set_manifest_start(4, None)
            db.execute("UPDATE simulator_volumes SET duration_sec=0 WHERE target_id=? AND volume_index=5", (tid,))
            db.execute("UPDATE simulator_volumes SET file_path=? WHERE target_id=? AND volume_index=6", (str(directory / "missing.mp4"), tid))
        assert refs()[2]["session_index"] == 2 and refs()[3] is None
        (directory/"007-中断.mp4").write_bytes(b"changed")
        parts = segments()
        assert [p["position_unavailable_reason"] for p in parts[3:7]] == [
            "缺少可核对的媒体起点或时长", "可播时长无效", "文件缺失", "文件已变化"]
        assert all(p["started_at"] is None for p in parts[3:12])
    finally:
        store.close()


def test_room_history_page_and_finalization(tmp_path):
    store, root, client = _setup_app(tmp_path)
    try:
        tid = store.add_target("111")
        with store.transaction() as db:
            for i in range(101):
                db.execute("INSERT INTO companion_sessions(target_id,session_key,room_id,state,updated_at) VALUES(?,?,?,?,?)",
                           (tid, str(i), str(i), "closing" if i == 0 else "finished", 100+i))
        base = "/api/companion/rooms"
        page = client.get(base+"?limit=100&offset=100").json()
        assert page["total"] == 101 and page["items"][0]["room_id"] == "0"
        def finalizing():
            return client.get(f"{base}/{tid}/0/summary").json()["room"]["finalizing"]
        assert finalizing()
        with store.transaction() as db:
            db.execute("UPDATE companion_sessions SET state='finished'")
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at) VALUES('tail',?,'0','0','archive_failed',1)", (tid,))
        assert finalizing()
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished'")
        assert not finalizing()
    finally:
        store.close()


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
                """INSERT INTO segments(job_id, segment_index, session_index, volume_index, status, archive_state, file_path, duration_sec, started_at, ended_at, created_at, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                ("a" * 32, 1, 1, 1, "finished", "published", str(formal_dir / "001.mp4"), 90.0, t0, t0 + 90, t0, t0 + 90),
            )
            db.execute(
                """INSERT OR IGNORE INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,anchor_uid,
                   nickname,web_rid,title_step,status,recording_root,recording_directory)
                   VALUES(?,'room:7100',?,?,'7100','u3','汇总主播','333','done','only_record',?,?)""",
                (tid, "a" * 32, t0, str(media_dir), str(formal_dir)),
            )
            db.execute(
                "INSERT OR IGNORE INTO session_room_bindings VALUES(?,'u3','7100',?,'room:7100',1,1)",
                (str(media_dir), str(formal_dir)),
            )
            db.execute(
                """INSERT INTO simulator_volumes(
                   target_id,session_key,volume_index,room_id,anchor_uid,recording_root,
                   kind,state,file_name,file_path,duration_sec,has_audio,source_count,
                   source_manifest,quality_flags_json,sources_cleaned,created_at,updated_at,published_at)
                   VALUES(?,'room:7100',1,'7100','u3',?,'normal','published','001.mp4',?,90.0,1,1,?,'[]',1,?,?,?)""",
                (tid, str(media_dir), str(formal_dir / "001.mp4"),
                 json.dumps([dict(job_id="a"*32, segment_index=1, started_at=t0, duration_sec=90.0, media_offset=0.0)]),
                 t0, t0 + 90, t0 + 90),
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
        assert body["segments"][0]["started_at"] is None
        assert body["segments"][0]["position_unavailable_reason"] == "文件缺失"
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


def test_room_summary_incremental_append_partial_line_and_video_binding(tmp_path: Path, monkeypatch):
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
            formal_session_dir=media_dir / "增量主播" / "2026-12-11_2010_7200",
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
        original_open = Path.open

        def busy(path, *args, **kwargs):
            if path == msg_file:
                raise PermissionError("档案被临时占用")
            return original_open(path, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(Path, "open", busy)
            unavailable = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()["metrics"]
            assert unavailable["total_messages"] == 1 and unavailable["effective_messages"] is None
        restored = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()["metrics"]
        assert restored["total_messages"] == restored["effective_messages"] == 2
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

        # 断线重送的一行分两次到达，完整后只增加采集数。
        with msg_file.open("ab") as fh:
            fh.write(third_raw[:split_at].encode())
        assert client.get(f"/api/companion/rooms/{tid}/7200/summary").json()["metrics"]["total_messages"] == 3
        with msg_file.open("ab") as fh:
            fh.write(third_raw[split_at:].encode())
        metrics = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()["metrics"]
        assert (metrics["total_messages"], metrics["effective_messages"]) == (4, 3)

        # 录像归档也指向原目录，追加消息时已构建的增量缓存继续有效。
        with store.transaction() as db:
            db.execute("INSERT INTO session_room_bindings VALUES(?,?,?,?,?,?,?)",
                       (str(media_dir), "u4", "7200", str(writer.directory.parent), "room:7200", t0, t0))
        writer.append_messages([_msg("chat", t0 + 15, uid="4", nick="丁", content="第四条", room_id="7200")])
        assert msg_file == writer.directory / "messages.jsonl"

        r4 = client.get(f"/api/companion/rooms/{tid}/7200/summary").json()
        assert r4["metrics"]["chat_count"] == 4
        listed = client.get("/api/companion/rooms").json()["items"][0]
        assert r4["metrics"]["total_messages"] == listed["message_count"] == 5
        assert r4["metrics"]["effective_messages"] == 4
        reader = client.app.state.companion_reader
        reader._cache.clear()
        assert reader.get_summary(tid, "7200")["metrics"] == r4["metrics"]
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

            _attach_evidence(db, "b"*32, formal_dir, "u5", "7300")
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


@pytest.fixture
def rank_room(tmp_path):
    store, media, client = _setup_app(tmp_path)
    try:
        def create(rid="7100", *, live=False):
            uid = "106" if live else "u6"
            tid = _add_live_target(store, rid, rid, uid, "榜单主播", rid, 1000, live=live)
            # 只读接口夹具也覆盖已有空档案，写者本身不预建目录。
            (media / "榜单主播" / rid / "伴随数据").mkdir(parents=True)
            writer = CompanionArchiveWriter(
                recording_root=media, room_id=rid, session_key=f"room:{rid}", anchor_uid=uid,
                web_rid=rid, nickname="榜单主播", formal_session_dir=media / "榜单主播" / rid, started_at=1000,
            )
            state = "collecting" if live else "finished"
            writer.write_meta(state=state, ended_at=None if live else 2000)
            with store.transaction() as db:
                db.execute("""INSERT INTO companion_sessions
                    (target_id,session_key,room_id,anchor_uid,web_rid,state,directory,updated_at)
                    VALUES(?,?,?,?,?,?,?,?)""",
                    (tid, f"room:{rid}", rid, uid, rid, state, str(writer.directory), 2000))

            def get(path, **params):
                response = client.get(f"/api/companion/rooms/{tid}/{rid}/{path}", params=params)
                assert response.status_code == 200, response.text
                return response.json()

            get.reader = client.app.state.companion_reader
            return writer, get

        yield create
    finally:
        store.close()


@pytest.mark.skipif(os.name != "nt", reason="Windows 打开的普通读句柄阻止替换")
def test_meta_replace_waits_for_windows_reader(rank_room, monkeypatch):
    from types import SimpleNamespace
    from src.companion import archive_writer
    writer, get = rank_room(live=True)
    writer.append_messages([_msg("chat", 1001, uid="42")])
    writer.write_meta(state="collecting")
    meta = writer.directory / "meta.json"
    writer.append_messages([_msg("chat", 1002, uid="43")])
    waits = []
    with meta.open("rb") as previous:
        def release(delay):
            waits.append(delay)
            assert json.load(previous)["message_count"] == 1
            previous.close()

        # 用真实文件句柄阻挡首次替换。只接管退避时钟，避免按调度时机猜测读者何时关闭。
        monkeypatch.setattr(archive_writer, "time", SimpleNamespace(monotonic=lambda: sum(waits), sleep=release))
        writer.write_meta(state="collecting")
    assert waits == [.01] and json.loads(meta.read_bytes())["message_count"] == 2
    assert get("messages")["total"] == 2 and not list(meta.parent.glob("*.tmp"))


def test_live_room_list_retries_missing_meta_on_next_read(rank_room, monkeypatch):
    writer, get = rank_room(live=True)
    writer.append_messages([_msg("chat", 1001, uid="42")])
    writer.write_meta(state="collecting")
    meta = writer.directory / "meta.json"
    read = Path.read_text
    attempts = []

    def unavailable_once(path, *args, **kwargs):
        if path == meta:
            attempts.append(1)
            if len(attempts) == 1:
                raise PermissionError(13, "busy")
        return read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", unavailable_once)
    first = get.reader.list_rooms()["items"][0]
    assert first["is_live"] and first["message_count"] == 1 and first["started_at"] == 2000
    assert get.reader.list_rooms()["items"][0]["started_at"] == 1000
    assert len(attempts) == 2


def test_replayed_messages_keep_first_time_and_original_sequence(rank_room):
    writer, get = rank_room()
    chat = _msg("chat", 1001, uid="42", content="再来一首")
    member = _msg("member", 1001, uid="42", detail={"member_count": 7})
    assert chat["message_id"] == member["message_id"]
    writer.append_messages([chat, member])
    before = get("summary")
    writer.append_messages([dict(chat, received_at=1090), dict(member, received_at=1091, detail={"member_count": 20}),
                            dict(chat, received_at=1120), dict(chat, received_at=1121)])
    after = get("summary")
    assert after["buckets"] == before["buckets"] and after["highlights"] == before["highlights"]
    assert after["metrics"] == dict(before["metrics"], total_messages=6)
    assert after["metrics"]["member_events"] == after["metrics"]["unique_member_users"] == 1
    assert get("messages", from_time=1080)["total"] == 0
    writer.append_messages([dict(chat, received_at=1180, message_id="9007199254740993")])
    assert [item["seq"] for item in get("messages", order="asc")["items"]] == [0, 1, 6]
    assert [item["seq"] for item in get("messages", order="desc", limit=2)["items"]] == [6, 1]
    assert get("messages", user_key="uid:42", limit=1, offset=2)["items"][0]["received_at"] == 1001
    other, get_other = rank_room("7200")
    other.append_messages([dict(chat, room_id="7200")])
    assert get_other("summary")["metrics"]["effective_messages"] == 1


def test_replay_cannot_extend_first_or_last_timestamp(tmp_path):
    from src.companion.reader import _ParsedRoomCache

    cache = _ParsedRoomCache(tmp_path)
    msg = _msg("member", 1050, uid="42")
    for received_at in (1050, 1000, 1300):
        cache._ingest_record(dict(msg, received_at=received_at))
    assert cache.collected_count == 3
    assert cache.first_msg_ts == cache.last_msg_ts == 1050


def test_replayed_gifts_are_removed_before_combo_and_light_gift_sum(rank_room):
    writer, get = rank_room()
    detail = {"gift_id": 7, "group_id": 19, "diamond_count": 10, "repeat_count": 2, "repeat_end": 0}
    first = _msg("gift", 1001, uid="42", detail=detail)
    end = _msg("gift", 1002, uid="42", detail=dict(detail, repeat_count=5, repeat_end=1))
    single = _msg("gift", 1003, uid="42", detail={"gift_id": 8, "diamond_count": 4})
    light = _msg("light_gift", 1004, detail={"gift_id": 9, "diamond_count": 2, "count": 3})
    batch = [first, end, single, light]
    writer.append_messages(batch)
    before = get("summary")
    writer.append_messages([dict(row, received_at=1200) for row in reversed(batch)])
    snapshot = (writer.directory / "messages.jsonl").read_bytes()
    after = get("summary")
    for key in ("buckets", "highlights", "top_gifters", "type_counts"):
        assert before[key] == after[key]
    assert after["metrics"] == dict(before["metrics"], total_messages=8)
    assert sum(after["type_counts"].values()) == after["metrics"]["effective_messages"] == 4
    assert after["metrics"]["estimated_total_diamonds"] == 60
    unfolded = get("messages", collapse_gifts="false", order="asc")
    assert [r["seq"] for r in unfolded["items"]] == [0, 1, 2, 3]
    combo, one = get("messages", types="gift", order="asc")["items"]
    assert combo["seq"] == 1 and combo["gift_summary"]["frame_count"] == 2
    assert combo["gift_summary"]["effective_count"] == 5 and combo["gift_summary"]["combo_finalized"]
    assert one["gift_summary"]["estimated_diamonds"] == 4
    assert (writer.directory / "messages.jsonl").read_bytes() == snapshot


def test_missing_or_invalid_message_ids_and_archive_reset(rank_room):
    writer, get = rank_room()
    assert get("summary")["metrics"]["effective_messages"] is None
    path = writer.directory / "messages.jsonl"
    path.touch()
    assert get("summary")["metrics"]["effective_messages"] == 0
    chat = _msg("chat", 1001, uid="42")
    bad = [dict(chat, message_id=v) for v in (None, "", "0", "-1", "01", "x", True, [], {})]
    unknown = chat.copy()
    del unknown["message_id"]
    batch = [unknown, *bad]
    writer.append_messages([chat, chat, *batch, *batch])
    assert get("summary")["metrics"]["effective_messages"] == 1 + len(batch) * 2
    path.write_text(json.dumps(chat) + "\n", encoding="utf-8")
    assert get("messages")["items"][0]["seq"] == 0
    assert get("summary")["metrics"]["total_messages"] == 1


def _rank_row(wuid, rank, score, **fields):
    return dict(webcast_uid=wuid, rank=str(rank), score=str(score), nickname="同名", hidden=False,
                uid=None, sec_uid=None, mystery_man=1) | fields


def _rank_snapshot(writer, rows, offset=1, source="audience34"):
    writer.record_rank(ParsedRank(source, 1000 + offset, "2026-12-13T20:00:00+08:00", "live", rows))


def test_rank_deduplicates_before_diff_keeps_winner_and_raw_files(rank_room):
    writer, get = rank_room()
    _rank_snapshot(writer, [_rank_row("a", 5, 1), _rank_row("a", 12, 0, uid="81", sec_uid="sec81")])
    _rank_snapshot(writer, [
        _rank_row("a", 9, 3), _rank_row("b", 2, 8), _rank_row("a", 1, 5, nickname="前排"),
        _rank_row("a", 3, 5), _rank_row("a", 1, 5, nickname="后到"),
    ], 2)
    original = {p: p.read_bytes() for p in writer.directory.glob("rank_34*")}
    data = get("ranks/audience34")
    assert [(r["entry_count"], r["added_count"], r["moved_count"]) for r in data["timeline"]] == [
        (1, 0, 0), (2, 1, 1)]
    b, a = data["snapshot"]["entries"]
    assert b["user_key"] == "wuid:b"
    assert (a["rank"], a["score"], a["nickname"], a["rank_delta"], a["score_delta"]) == ("1", "5", "前排", 4, 4)
    assert (a["uid"], a["sec_uid"], a["user_key"]) == ("81", "sec81", "wuid:a")
    first, = get("ranks/audience34", change_seq=1)["snapshot"]["entries"]
    assert (first["uid"], first["rank"], first["score"]) == ("81", "5", "1")
    assert get("summary")["metrics"]["audience34_count"] == 2
    other, read_other = rank_room("7200")
    _rank_snapshot(other, [_rank_row("a", 1, 2)])
    assert read_other("ranks/audience34")["snapshot"]["entries"][0]["uid"] is None
    assert len(json.loads((writer.directory / "rank_34_latest.json").read_bytes())["entries"]) == 5
    assert len(original) == 2 and all(p.read_bytes() == before for p, before in original.items())


def test_conflicting_rank_ids_and_placeholders_never_merge_or_match_by_position(rank_room):
    writer, get = rank_room()
    _rank_snapshot(writer, [_rank_row("conflict", 1, 7), _rank_row(None, 2, 0), _rank_row("changed", 3, 0, uid="7")])
    rows = [_rank_row("conflict", 1, 8, uid="1"), _rank_row("conflict", 2, 9, uid="2"),
            _rank_row("changed", 3, 0, uid="8")]
    for placeholder in ("0", "-1", "111111", None, " "):
        rows.extend([_rank_row(placeholder, 4, 3, sec_uid="111111"), _rank_row(placeholder, 5, 0)])
    _rank_snapshot(writer, rows, 2)
    data = get("ranks/audience34")
    entries = data["snapshot"]["entries"]
    assert len(entries) == len(rows) == get("summary")["metrics"]["audience34_count"]
    assert [e["user_key"] for e in entries[:3]] == ["uid:1", "uid:2", "uid:8"]
    assert all(e["diff_status"] == "new" for e in entries)
    first = get("ranks/audience34", change_seq=1)["snapshot"]["entries"][0]
    assert not first.get("uid") and not first["user_key"]
    assert not any((e["user_key"] or "").startswith(("sec:", "wuid:")) for e in entries[3:])


def test_hidden_rank_does_not_hide_another_account_with_conflicting_webcast_id(rank_room):
    writer, get = rank_room()
    _rank_snapshot(writer, [_rank_row("conflict", 1, 7, uid="51", hidden=True, nickname="私密"),
                            _rank_row("conflict", 2, 6, uid="52", nickname="普通")])
    private, public = get("ranks/audience34")["snapshot"]["entries"]
    assert private["hidden"] and (private["user_key"], private["uid"]) == ("uid:51", "51")
    assert not public["hidden"] and (public["user_key"], public["nickname"]) == ("uid:52", "普通")


def test_hidden_secondary_preserves_observed_names_and_account_in_home_network(rank_room):
    writer, get = rank_room()
    _rank_snapshot(writer, [_rank_row("secret", 1, 10, nickname="真实昵称", uid="551", sec_uid="private-sec")])
    _rank_snapshot(writer, [_rank_row("secret", 1, 11, nickname="真实昵称", uid="551"),
                            _rank_row("secret", 10, 0, mystery_man=2, hidden=True),
                            _rank_row(None, 11, 0, nickname="真实昵称", hidden=True, uid="551")], 2)
    for seq in (1, 2):
        data = get("ranks/audience34", change_seq=seq)
        rows = data["snapshot"]["entries"]
        assert rows[0]["display_name"] == rows[0]["nickname"] == "真实昵称"
        assert not rows[0]["hidden"] and rows[0]["user_key"] == "wuid:secret"
        assert rows[0]["uid"] == "551" and rows[0]["sec_uid"] == "private-sec"
        if seq == 2:
            assert len(rows) == 2 and rows[1]["user_key"] == "uid:551" and rows[1]["hidden"]


def test_rank_filters_collapsed_gift_without_changing_message_statistics(rank_room):
    writer, get = rank_room()
    for source in ("audience34", "thousand"):
        _rank_snapshot(writer, [_rank_row("a", 2, 10, sec_uid="111111")], source=source)
        _rank_snapshot(writer, [_rank_row("a", 1, 11, uid="101")], 2, source)

    def event(kind, ts, uid, wuid, count=None):
        detail = dict(gift_id=9, group_id=1, diamond_count=10, repeat_count=count, repeat_end=int(count != 1))
        row = _msg(kind, ts, uid=uid, nick="同名", detail=detail if count else {})
        row["sender"].update(webcast_uid=wuid, sec_uid="111111")
        return row

    writer.append_messages([
        event("chat", 1001, "111111", "a"), event("chat", 1002, "111111", "b"),
        event("member", 1003, "101", "a"), event("member", 1004, "101", None),
        event("member", 1005, "102", "b"), event("gift", 1006, "101", "a", 1),
        event("gift", 1007, "101", None, 5), event("gift", 1008, "102", "b", 3),
    ])
    for source in ("audience34", "thousand"):
        item, = get(f"ranks/{source}")["snapshot"]["entries"]
        assert item["user_key"] == "wuid:a" and item["rank_delta"] == 1
        hits = get("messages", user_key=item["user_key"], order="asc")["items"]
        assert [r["received_at"] for r in hits] == [1001, 1003, 1007]
        assert hits[-1]["gift_summary"]["estimated_diamonds"] == 50
        raw = get("messages", user_key="wuid:a", order="asc", collapse_gifts="false")["items"]
        assert [r["received_at"] for r in raw] == [1001, 1003, 1006]
    assert get("messages", user_key="sec:111111")["total"] == 0
    assert get("messages", user_key="uid:111111")["total"] == 0
    summary = get("summary")
    metrics = summary["metrics"]
    assert (metrics["standard_gift_groups"], metrics["estimated_total_diamonds"],
            metrics["gift_sender_count"], metrics["unique_member_users"]) == (2, 80, 2, 2)
    assert [(r["user_key"], r["estimated_diamonds"]) for r in summary["top_gifters"]] == [("uid:101", 50), ("uid:102", 30)]


def test_mystery_message_and_gifter_have_same_observed_name_and_key(rank_room):
    writer, get = rank_room()
    gift = _msg("gift", 1010, nick="保密名字", uid="551", detail={"gift_id": 3, "diamond_count": 20})
    gift["sender"].update(sec_uid="private-sec", webcast_uid="abc", mystery_man=2)
    writer.append_messages([gift])
    message, = get("messages", user_key="wuid:abc")["items"]
    gifter, = get("summary")["top_gifters"]
    assert message["user_key"] == gifter["user_key"] == "uid:551"
    assert gifter["display_name"] == message["sender"]["display_name"] == "保密名字"
    assert gifter["nickname"] is None and message["sender"]["nickname"] is None
    assert message["sender"]["mystery_man"] == 2 and message["sender"]["sec_uid"] == "private-sec"
    assert get("messages", user_key="uid:551")["total"] == get("messages", q="保密名字")["total"] == 1


def test_later_conflict_stops_enrichment_and_refreshes_cached_rank_count(rank_room):
    writer, get = rank_room()
    _rank_snapshot(writer, [_rank_row("a", 1, 9), _rank_row("a", 3, 0, uid="51")])
    assert get("summary")["metrics"]["audience34_count"] == 1
    _rank_snapshot(writer, [_rank_row("a", 1, 10), _rank_row("a", 4, 0, uid="52")], 2)
    data = get("ranks/audience34")
    assert [t["entry_count"] for t in data["timeline"]] == [2, 2]
    assert get("summary")["metrics"]["audience34_count"] == len(data["snapshot"]["entries"]) == 2
    assert get("ranks/audience34", change_seq=1)["snapshot"]["entries"][0]["uid"] is None


def test_t114_audience34_cross_snapshot_skin_backfill_levels_and_privacy_flags(rank_room, tmp_path):
    from src.companion.parser import parse_audience34_rank
    from src.companion.visitor_archive import advance

    writer, get = rank_room()
    # 快照 #1：同场戴神秘人马甲占位、dou+数字占位、rank_hidden 明文、匿名用户
    snap1_body = json.dumps({
        "status_code": 0,
        "data": {
            "total": "4",
            "has_more": False,
            "ranks": [
                {"rank": "1", "score": "500", "is_hidden": False, "user": {
                    "id_str": "111111", "sec_uid": "", "webcast_uid": "w_myst", "nickname": "奇特神秘甲", "mystery_man": 2,
                }},
                {"rank": "2", "score": "300", "is_hidden": False, "user": {
                    "id_str": "111111", "sec_uid": "", "webcast_uid": "w_dou", "nickname": "dou2171743", "mystery_man": 1,
                }},
                {"rank": "3", "score": "100", "is_hidden": True, "user": {
                    "id_str": "1003", "sec_uid": "MS4wLjAB_1003", "webcast_uid": "w_hid", "nickname": "明文榜隐", "mystery_man": 1,
                }},
                {"rank": "4", "score": "50", "is_hidden": False, "user": {
                    "id_str": "1004", "sec_uid": "MS4wLjAB_1004", "webcast_uid": "w_anon", "nickname": "匿名风筝", "mystery_man": 1, "is_anonymous": True,
                }},
            ],
        },
    }).encode()
    # 快照 #2：w_myst 与 w_dou 脱皮露出真实账号、真名与等级
    snap2_body = json.dumps({
        "status_code": 0,
        "data": {
            "total": "4",
            "has_more": False,
            "ranks": [
                {"rank": "1", "score": "800", "is_hidden": False, "user": {
                    "id_str": "1001", "sec_uid": "MS4wLjAB_1001", "webcast_uid": "w_myst", "nickname": "张三",
                    "mystery_man": 1, "pay_grade": {"level": 45}, "fans_club": {"data": {"level": 12, "anchor_id": "u6"}},
                }},
                {"rank": "2", "score": "400", "is_hidden": False, "user": {
                    "id_str": "1002", "sec_uid": "MS4wLjAB_1002", "webcast_uid": "w_dou", "nickname": "李四",
                    "mystery_man": 1, "pay_grade": {"level": 32},
                }},
                {"rank": "3", "score": "100", "is_hidden": True, "user": {
                    "id_str": "1003", "sec_uid": "MS4wLjAB_1003", "webcast_uid": "w_hid", "nickname": "明文榜隐", "mystery_man": 1,
                }},
                {"rank": "4", "score": "50", "is_hidden": False, "user": {
                    "id_str": "1004", "sec_uid": "MS4wLjAB_1004", "webcast_uid": "w_anon", "nickname": "匿名风筝", "mystery_man": 1, "is_anonymous": True,
                }},
            ],
        },
    }).encode()

    writer.record_rank(parse_audience34_rank(snap1_body, observed_at=1010.0, anchor_uid="u6"))
    writer.record_rank(parse_audience34_rank(snap2_body, observed_at=1020.0, anchor_uid="u6"))
    info = advance(writer.directory, tmp_path / "data", "9" * 32, "u6", "7100", final=True)
    writer.extra_meta.update(info)
    writer.write_meta(state="finished", ended_at=1100.0)

    # 回看快照 #1：保留当时马甲/状态标记，同时通过同场 webcast_uid 回填真实 uid/sec_uid、等级与真名
    hist1 = get("ranks/audience34", change_seq=1)["snapshot"]["entries"]
    e_myst, e_dou, e_hid, e_anon = hist1
    assert (e_myst["display_name"], e_myst["nickname"], e_myst["mystery_man"]) == ("奇特神秘甲", "张三", 2)
    assert (e_myst["uid"], e_myst["sec_uid"], e_myst["pay_grade_level"], e_myst["fans_club_level"]) == ("1001", "MS4wLjAB_1001", 45, 12)
    assert e_myst["rank_hidden"] is False and e_myst["is_anonymous"] is False and e_myst["hidden"] is True

    assert (e_dou["display_name"], e_dou["nickname"], e_dou["uid"], e_dou["pay_grade_level"]) == ("dou2171743", "李四", "1002", 32)
    assert e_dou.get("id_placeholder") is True

    assert (e_hid["display_name"], e_hid["nickname"], e_hid["rank_hidden"], e_hid["is_anonymous"], e_hid["hidden"]) == ("明文榜隐", "明文榜隐", True, False, True)
    assert (e_anon["display_name"], e_anon["nickname"], e_anon["rank_hidden"], e_anon["is_anonymous"], e_anon["hidden"]) == ("匿名风筝", None, False, True, True)

    # 游客列表确认匿名马甲未污染真名，rank_hidden 明文正常入档，且默认排序与活跃排序都完整保留隐私标记
    visitors = {v["uid"]: v for v in get("visitors")["items"]}
    assert visitors["1001"]["nickname"] == "张三"
    assert visitors["1002"]["nickname"] == "李四"
    assert visitors["1003"]["nickname"] == "明文榜隐"
    assert visitors["1003"]["rank_hidden"] is True and visitors["1003"]["is_anonymous"] is False
    assert visitors["1004"]["nickname"] is None and visitors["1004"]["display_name"] == "匿名风筝"
    assert visitors["1004"]["is_anonymous"] is True and visitors["1004"]["rank_hidden"] is False

    visitors_weight = {v["uid"]: v for v in get("visitors", sort="weight")["items"]}
    assert visitors_weight["1003"]["rank_hidden"] is True and visitors_weight["1003"]["is_anonymous"] is False
    assert visitors_weight["1004"]["is_anonymous"] is True and visitors_weight["1004"]["rank_hidden"] is False


def test_visitor_privacy_flags_survive_rank_drop_and_annual_seal(rank_room, tmp_path):
    """榜隐与占位隐身即使掉出最新快照并封口入年库，在默认/权重游客列表仍完整保留，不误标房间匿名。"""
    from src.companion.parser import parse_audience34_rank
    from src.companion.visitor_archive import advance

    writer, get = rank_room()
    snap1_body = json.dumps({
        "status_code": 0,
        "data": {
            "total": "3",
            "has_more": False,
            "ranks": [
                {"rank": "1", "score": "300", "is_hidden": True, "user": {
                    "id_str": "2001", "sec_uid": "MS4wLjAB_2001", "webcast_uid": "w_drop_hid", "nickname": "早先榜隐", "mystery_man": 1,
                }},
                {"rank": "2", "score": "200", "is_hidden": False, "user": {
                    "id_str": "2002", "sec_uid": "MS4wLjAB_2002", "webcast_uid": "w_drop_anon", "nickname": "房间匿名", "mystery_man": 1, "is_anonymous": True,
                }},
                {"rank": "3", "score": "100", "is_hidden": False, "user": {
                    "id_str": "2003", "sec_uid": "MS4wLjAB_2003", "webcast_uid": "w_drop_pp", "nickname": "王者9527", "mystery_man": 1,
                    "avatar_thumb": {"url_list": ["https://p3.douyinpic.com/webcast/private/avatar.png"]},
                }},
            ],
        },
    }).encode()
    # 快照 #2：三位全部掉榜，仅剩普通观众
    snap2_body = json.dumps({
        "status_code": 0,
        "data": {
            "total": "1",
            "has_more": False,
            "ranks": [
                {"rank": "1", "score": "500", "is_hidden": False, "user": {
                    "id_str": "2099", "sec_uid": "MS4wLjAB_2099", "webcast_uid": "w_norm", "nickname": "普通观众", "mystery_man": 1,
                }},
            ],
        },
    }).encode()
    writer.record_rank(parse_audience34_rank(snap1_body, observed_at=1010.0, anchor_uid="u6"))
    writer.record_rank(parse_audience34_rank(snap2_body, observed_at=1020.0, anchor_uid="u6"))
    info = advance(writer.directory, tmp_path / "data", "a" * 32, "u6", "7100", final=True)
    writer.extra_meta.update(info)
    writer.write_meta(state="finished", ended_at=1100.0)
    # 删除活动工作库，强制封口后走 visitors.jsonl -> 自然年库（session_appearance）路径
    from src.companion.visitors import book_path, remove_book
    remove_book(book_path(tmp_path / "data", "a" * 32))

    for sort_mode in ("default", "weight"):
        by_uid = {v["uid"]: v for v in get("visitors", sort=sort_mode)["items"]}
        assert by_uid["2001"]["rank_hidden"] is True and by_uid["2001"]["is_anonymous"] is False
        assert by_uid["2002"]["is_anonymous"] is True and by_uid["2002"]["rank_hidden"] is False
        assert by_uid["2003"].get("placeholder_privacy") is True and by_uid["2003"]["nickname"] is None
        assert by_uid["2099"]["rank_hidden"] is False and by_uid["2099"]["is_anonymous"] is False


def test_t114_legacy_unmerged_rank_fallback_flags_and_blank_mystery_cross_backfill(rank_room):
    writer, get = rank_room()
    # 模拟升级前遗留旧档（缺少 rank_hidden / is_anonymous 字段，且含空昵称神秘人与未合并重复行）
    _rank_snapshot(writer, [
        _rank_row("w_legacy_hid", 1, 50, uid="901", nickname="旧明文榜隐", hidden=True, mystery_man=1),
        _rank_row("w_legacy_myst", 2, 40, uid=None, nickname="", hidden=True, mystery_man=2, id_placeholder=True),
        _rank_row("w_legacy_dou", 3, 30, uid=None, nickname="dou2171743", hidden=False, mystery_man=1, id_placeholder=True),
    ], offset=1)
    _rank_snapshot(writer, [
        _rank_row("w_legacy_myst", 2, 45, uid="902", sec_uid="sec902", nickname="空昵称脱皮真名", hidden=False, mystery_man=1),
        _rank_row("w_legacy_dou", 3, 35, uid="903", sec_uid="sec903", nickname="dou9876543", hidden=False, mystery_man=1),
    ], offset=2)

    hist1 = get("ranks/audience34", change_seq=1)["snapshot"]["entries"]
    hid, myst, dou = hist1
    # 旧档缺 rank_hidden/is_anonymous 时：非神秘人 hidden=True 回推 rank_hidden=True；mystery_man=2 回推 rank_hidden=False
    assert (hid["rank_hidden"], hid["is_anonymous"], hid["hidden"], hid["nickname"]) == (True, False, True, "旧明文榜隐")
    assert (myst["rank_hidden"], myst["is_anonymous"], myst["hidden"]) == (False, False, True)
    assert (myst["display_name"], myst["nickname"], myst["uid"]) == ("神秘人", "空昵称脱皮真名", "902")
    # dou+数字 占位跨快照回填到另一默认 dou+数字 真名时，保留现场马甲且不被 id_placeholder 反向误杀真名
    assert (dou["display_name"], dou["nickname"], dou["uid"], dou.get("id_placeholder")) == ("dou2171743", "dou9876543", "903", True)


def test_conflicting_combo_webcast_ids_do_not_attribute_whole_gift_to_last_frame(rank_room):
    writer, get = rank_room()
    frames = []
    for i, wuid in enumerate(("a", "b", "a"), 1):
        gift = _msg("gift", 1000 + i, uid="123", nick="甲",
                    detail=dict(group_id=7, gift_id=9, diamond_count=5, repeat_count=i, repeat_end=int(i == 3)))
        gift["sender"]["webcast_uid"] = wuid
        frames.append(gift)
    writer.append_messages(frames)
    assert get("messages", user_key="wuid:a")["total"] == get("messages", user_key="wuid:b")["total"] == 0
    assert get("messages", user_key="wuid:a", collapse_gifts="false")["total"] == 2
    assert get("messages", user_key="uid:123")["items"][0]["gift_summary"]["estimated_diamonds"] == 15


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
        from src.companion.visitor_archive import advance

        first = _msg("chat", t0 + 5, uid="1", nick="甲", content="测试", room_id="7500")
        first["sender"].update(fans_club_level=12, pay_grade_level=35)
        masked = _msg("chat", t0 + 6, uid="1", nick="神秘人六阶", room_id="7500")
        masked["sender"].update(hidden=True, mystery_man=2)
        writer.append_messages([first, masked])
        writer.extra_meta.update(advance(writer.directory, store.path.parent, "3"*32, "u7", "7500", final=True))
        writer.write_meta(state="finished", ended_at=t0 + 60)

        # 另建一条路径越界记录用于测试 path_forbidden
        outside_dir = tmp_path / "outside_secret"
        outside_dir.mkdir(parents=True, exist_ok=True)
        with store.transaction() as db:
            db.execute(
                "INSERT INTO companion_sessions(target_id, session_key, room_id, anchor_uid, web_rid, state, directory, message_count, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (tid, "room:7500", "7500", "u7", "777", "finished", str(writer.directory), 2, t0 + 60),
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
            f"/api/companion/rooms/{tid}/7500/ranks/audience34",
            f"/api/companion/rooms/{tid}/7500/visitors",
        ):
            r = lan_client.get(url, headers=lan_headers)
            assert r.status_code == 200
            assert "SUPER_SECRET_COOKIE_TOKEN_987654" not in r.text
            if url.endswith(("/visitors", "/messages")):
                assert r.json()["items"] == client.get(url).json()["items"]
                item = r.json()["items"][0]
                person = item.get("sender", item)
                assert (person["display_name"], person["nickname"]) == ("神秘人六阶", "甲")
                assert (person["fans_club_level"], person["pay_grade_level"]) == (12, 35)
                assert person["hidden"] and item["user_key"] == "uid:1"
        assert client.get(f"/api/companion/rooms/{tid}/7500/visitors?limit=101").status_code == 422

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
        with store.transaction() as db:
            db.execute("UPDATE companion_sessions SET directory=? WHERE room_id='7599'", (str(writer.directory),))
        bad_room = local_client.post(f"/api/local/companion/rooms/{tid}/7599/open-folder", headers=local_headers)
        assert bad_room.status_code == 403 and len(opened) == 1
        with store.transaction() as db:
            db.execute("UPDATE companion_sessions SET directory=? WHERE room_id='7599'", (str(outside_dir),))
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
