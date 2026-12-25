"""T148（单遍扫描 + 工作区私有按需读索引）与 T149（活跃子集增量排序 + 有界只读连接池）专项测试。"""

from __future__ import annotations

from array import array
import json
import os
from pathlib import Path
import time

from src.companion import visitor_archive, visitor_index
from src.companion.archive_writer import (
    CompanionArchiveWriter,
    LIKE_VISITORS_FILE,
    MESSAGES_FILE,
    META_FILE,
    PK_EVENTS_FILE,
)
from src.companion.parser import ParsedRank
from src.companion.reader import CompanionRoomReader
from src.companion.readonly_pool import ReadOnlySQLitePool, SHARED_READONLY_POOL
from src.companion.sealed_read_cache import (
    cache_dir_for,
    cache_file_path,
    enforce_cache_budget,
    save_sealed_cache,
)
from src.companion.visitors import book_path, connect, observe, remove_book
from test_companion_rooms_api import _add_live_target, _setup_app


def _build_room_fixture(
    tmp_path: Path,
    *,
    sealed: bool = True,
    silent_visitors: int = 240,
    active_visitors: int = 20,
    room_id: str = "78148",
    token: str = "b" * 32,
):
    store, media_dir, client = _setup_app(tmp_path)
    data_dir = tmp_path / "data"
    tid = _add_live_target(
        store,
        f"https://live.douyin.com/{room_id}",
        room_id,
        "100",
        "测试主播148",
        room_id,
        1766500000.0,
        live=not sealed,
    )
    sess_dir = media_dir / "测试主播148" / f"2026-12-25_0000_{room_id}"
    writer = CompanionArchiveWriter(
        recording_root=media_dir,
        room_id=room_id,
        session_key=f"room:{room_id}",
        anchor_uid="100",
        web_rid=room_id,
        nickname="测试主播148",
        formal_session_dir=sess_dir,
        started_at=1766500000.0,
    )

    t0 = 1766500010.0
    msgs: list[dict] = []
    # 静默进房访客（纯 member 消息 + 仅在 visitors 工作库里但无 member 消息的访客）
    extra_silent_only_db: list[dict] = []
    for i in range(silent_visitors):
        uid = f"200{i:05d}"
        sec = f"MS4wLjABAAAA_silent_{i:05d}"
        wuid = f"900{i:05d}"
        ts = t0 + i * 0.5
        user = {
            "uid": uid,
            "sec_uid": sec,
            "webcast_uid": wuid,
            "nickname": f"静默{i}",
            "display_name": f"静默{i}",
        }
        if i % 2 == 0:
            msgs.append({
                "schema_version": 1,
                "event_type": "member",
                "method": "WebcastMemberMessage",
                "message_id": f"m_sil_{i}",
                "room_id": room_id,
                "received_at": ts,
                "received_at_bj": "2026-12-25T00:00:10+08:00",
                "sender": user,
                "recipient": None,
                "content": "来了",
                "detail": {"member_count": 100 + i},
            })
        else:
            extra_silent_only_db.append((user, ts))

    # 活跃访客（聊天 / 送礼 / 榜单）
    rank34_entries: list[dict] = []
    for i in range(active_visitors):
        uid = f"100{i:05d}"
        sec = f"MS4wLjABAAAA_active_{i:05d}"
        wuid = f"800{i:05d}"
        ts = t0 + 500.0 + i * 2.0
        user = {
            "uid": uid,
            "sec_uid": sec,
            "webcast_uid": wuid,
            "nickname": f"活跃{i}",
            "display_name": f"活跃{i}",
            "pay_grade_level": (i % 15) + 1,
            "fans_club_level": (i % 10) + 1,
        }
        for c in range((i % 4) + 1):
            msgs.append({
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": f"m_chat_{i}_{c}",
                "room_id": room_id,
                "received_at": ts + c * 0.2,
                "received_at_bj": "2026-12-25T00:08:20+08:00",
                "sender": user,
                "recipient": None,
                "content": f"加油 {i}-{c}",
                "detail": {},
            })
        if i < 10:
            msgs.append({
                "schema_version": 1,
                "event_type": "gift",
                "method": "WebcastGiftMessage",
                "message_id": f"m_gift_{i}",
                "room_id": room_id,
                "received_at": ts + 1.0,
                "received_at_bj": "2026-12-25T00:08:21+08:00",
                "sender": user,
                "recipient": None,
                "content": "小心心",
                "detail": {
                    "gift_id": "1",
                    "gift_name": "小心心",
                    "group_id": f"g_{i}",
                    "diamond_count": (10 - i) * 10,
                    "combo_count": 2,
                    "repeat_end": 1,
                },
            })
            rank34_entries.append({
                "rank": str(i + 1),
                "uid": uid,
                "sec_uid": sec,
                "webcast_uid": wuid,
                "nickname": f"活跃{i}",
                "score": str((10 - i) * 20),
                "pay_grade_level": user["pay_grade_level"],
                "fans_club_level": user["fans_club_level"],
            })

    writer.append_messages(msgs)
    writer.record_rank(
        ParsedRank(
            source="audience34",
            observed_at=t0 + 950.0,
            observed_at_bj="2026-12-25T00:15:50+08:00",
            capture_phase="live",
            entries=rank34_entries,
        )
    )
    with (writer.directory / LIKE_VISITORS_FILE).open("w", encoding="utf-8") as fh:
        fh.write(json.dumps({
            "schema_version": 1,
            "received_at": t0 + 900.0,
            "sender": {
                "uid": "10000012",
                "sec_uid": "MS4wLjABAAAA_active_00012",
                "webcast_uid": "80000012",
                "nickname": "活跃12",
            },
            "count": 15,
        }, ensure_ascii=False) + "\n")
    writer.append_pk_events([
        {
            "schema_version": 1,
            "received_at": t0 + 400.0,
            "received_at_bj": "2026-12-25T00:06:40+08:00",
            "method": "WebcastLinkMicBattleMethod",
            "message_id": "pk1",
            "pk": {
                "kind": "open",
                "milestone": "open",
                "battle_id": "b148",
                "channel_id": "c148",
                "mode_label": "双人PK",
                "source_time_ms": int((t0 + 400.0) * 1000),
                "anchors": [
                    {"anchor_id": "100", "nickname": "测试主播148"},
                    {"anchor_id": "200", "nickname": "对手主播"},
                ],
                "scores": [],
                "contributors": [],
            },
        },
        {
            "schema_version": 1,
            "received_at": t0 + 700.0,
            "received_at_bj": "2026-12-25T00:11:40+08:00",
            "method": "WebcastLinkMicBattleFinishMethod",
            "message_id": "pk2",
            "pk": {
                "kind": "finish",
                "milestone": "finish",
                "battle_id": "b148",
                "channel_id": "c148",
                "status_raw": 2,
                "source_time_ms": int((t0 + 700.0) * 1000),
                "scores": [
                    {"anchor_id": "100", "value": "500", "display": "500", "quality": "observed", "battle_rank": 1},
                    {"anchor_id": "200", "value": "300", "display": "300", "quality": "observed", "battle_rank": 2},
                ],
                "contributors": [],
            },
        },
    ])

    # 构建 visitors 工作库（并写入无 member 消息的纯 DB 静默访客，同步更新 progress.visitor_count）
    state = visitor_archive.advance(writer.directory, data_dir, token, "100", room_id, final=False)
    bpath = book_path(data_dir, token)
    db = connect(bpath)
    try:
        added = 0
        for user, ts in extra_silent_only_db:
            added += observe(db, user, ts, "100")
        if added:
            row = db.execute("SELECT state FROM progress WHERE id=1").fetchone()
            if row is not None:
                pstate = json.loads(row["state"])
                pstate["visitor_count"] = int(pstate.get("visitor_count") or 0) + added
                db.execute("UPDATE progress SET state=? WHERE id=1", (json.dumps(pstate),))
        db.commit()
    finally:
        db.close()
    if sealed:
        state = visitor_archive.advance(writer.directory, data_dir, token, "100", room_id, final=True)
        writer.extra_meta.update({**state, "visitor_generation": token, "visitors_sealed": True})
        writer.write_meta(state="closed")
    else:
        writer.extra_meta.update({**state, "visitor_generation": token, "visitors_sealed": False})
        writer.write_meta(state="collecting")

    with store.transaction() as db_main:
        db_main.execute(
            """INSERT INTO companion_sessions(target_id,session_key,anchor_uid,room_id,state,directory,started_at,updated_at)
               VALUES(?,?,?,?,?,?,?,?)""",
            (
                tid,
                f"room:{room_id}",
                "100",
                room_id,
                "closed" if sealed else "collecting",
                str(writer.directory),
                1766500000.0,
                1766503600.0,
            ),
        )
    return store, data_dir, writer, client, tid, room_id, token


def test_t148_single_pass_lazy_sealed_cache_physical_isolation_and_invalidation(tmp_path, monkeypatch):
    store, data_dir, writer, client, tid, room_id, _token = _build_room_fixture(tmp_path, sealed=True)
    runtime = client.app.state.runtime
    try:
        room_dir = writer.directory
        before_session_files = sorted(p.name for p in room_dir.iterdir())
        cdir = cache_dir_for(data_dir)
        # 严格 A2：封口完成但尚未回看前，工作区私有缓存目录为空
        assert not cdir.exists()

        msg_path = (room_dir / MESSAGES_FILE).resolve()
        open_count = [0]
        real_open = Path.open

        def _counting_open(self: Path, *args, **kwargs):
            try:
                if self.resolve() == msg_path:
                    open_count[0] += 1
            except OSError:
                pass
            return real_open(self, *args, **kwargs)

        monkeypatch.setattr(Path, "open", _counting_open)

        # 1) 首次冷开：summary + visitors(weight) + visitors(recent) + pk 仅单遍扫盘 1 次 messages.jsonl
        rdr1 = CompanionRoomReader(runtime)
        s1 = rdr1.get_summary(tid, room_id)
        v1_w = rdr1.get_visitors(tid, room_id, sort="weight", limit=50, offset=0)
        v1_r = rdr1.get_visitors(tid, room_id, sort="recent", limit=50, offset=0)
        pk1 = rdr1.get_pk(tid, room_id)
        assert open_count[0] == 1, f"T148 单遍扫描预期打开 messages.jsonl 仅 1 次，实际 {open_count[0]}"

        # 物理隔离：场次伴随目录内零新增文件
        assert sorted(p.name for p in room_dir.iterdir()) == before_session_files

        # 工作区私有目录懒生成了 .rcache
        rcache_path = cache_file_path(data_dir, tid, room_id)
        assert rcache_path.is_file() and rcache_path.stat().st_size > 0

        # 2) 新建 Reader 冷重开：直接命中 .rcache，messages.jsonl 读取次数为 0，所有核心结果 100% 一致
        open_count[0] = 0
        t_reopen = time.perf_counter()
        rdr2 = CompanionRoomReader(runtime)
        s2 = rdr2.get_summary(tid, room_id)
        v2_w = rdr2.get_visitors(tid, room_id, sort="weight", limit=50, offset=0)
        v2_r = rdr2.get_visitors(tid, room_id, sort="recent", limit=50, offset=0)
        pk2 = rdr2.get_pk(tid, room_id)
        reopen_ms = (time.perf_counter() - t_reopen) * 1000.0
        assert open_count[0] == 0, f"命中封口读索引不应再打开 messages.jsonl，实际 {open_count[0]}"
        assert reopen_ms < 500.0
        assert s2["metrics"]["total_messages"] == s1["metrics"]["total_messages"]
        assert s2["metrics"]["estimated_total_diamonds"] == s1["metrics"]["estimated_total_diamonds"]
        assert s2["type_counts"] == s1["type_counts"]
        assert [it["user_key"] for it in v2_w["items"]] == [it["user_key"] for it in v1_w["items"]]
        assert [it["user_key"] for it in v2_r["items"]] == [it["user_key"] for it in v1_r["items"]]
        assert pk2["battle_count"] == pk1["battle_count"] == 1

        # 3) 缓存损坏（破坏 CRC32）：透明清理并回退原 .jsonl，不报错且自愈重建
        raw = bytearray(rcache_path.read_bytes())
        raw[-1] ^= 0xFF
        rcache_path.write_bytes(bytes(raw))
        open_count[0] = 0
        rdr3 = CompanionRoomReader(runtime)
        s3 = rdr3.get_summary(tid, room_id)
        assert open_count[0] == 1
        assert s3["metrics"]["total_messages"] == s1["metrics"]["total_messages"]
        assert rcache_path.is_file()

        # 4) 源文件发生变化（追加消息）：(size, mtime_ns) 失配自动失效并重建
        writer.append_messages([{
            "schema_version": 1,
            "event_type": "chat",
            "method": "WebcastChatMessage",
            "message_id": "m_extra_after_seal",
            "room_id": room_id,
            "received_at": 1766503599.0,
            "received_at_bj": "2026-12-25T00:59:59+08:00",
            "sender": {"uid": "10000000", "nickname": "活跃0"},
            "recipient": None,
            "content": "补录一条",
            "detail": {},
        }])
        open_count[0] = 0
        rdr4 = CompanionRoomReader(runtime)
        s4 = rdr4.get_summary(tid, room_id)
        assert open_count[0] == 1
        assert s4["metrics"]["total_messages"] == s1["metrics"]["total_messages"] + 1
    finally:
        store.close()


def test_t148_live_room_never_writes_sealed_cache_and_lru_eviction(tmp_path):
    store, data_dir, _writer, client, tid, room_id, _token = _build_room_fixture(
        tmp_path, sealed=False, silent_visitors=30, active_visitors=5, room_id="78149"
    )
    runtime = client.app.state.runtime
    try:
        rdr = CompanionRoomReader(runtime)
        rdr.get_summary(tid, room_id)
        assert not cache_file_path(data_dir, tid, room_id).exists()
    finally:
        store.close()

    # 验证 LRU 总容量淘汰
    c_data = tmp_path / "lru_data"
    r_dir = tmp_path / "lru_room"
    r_dir.mkdir(parents=True)
    (r_dir / META_FILE).write_text("{}", encoding="utf-8")
    paths: list[Path] = []
    for idx in range(3):
        p = save_sealed_cache(
            c_data,
            "t1",
            f"r_{idx}",
            r_dir,
            offsets=array("Q", range(1000)),
            types=array("B", [0] * 1000),
            sequences=array("I", range(1000)),
            times=array("d", [float(i) for i in range(1000)]),
            body={"pad": "x" * 4096},
            max_bytes=50 * 1024 * 1024,
        )
        assert p is not None and p.is_file()
        ts = 1700000000.0 + idx * 100.0
        os.utime(p, (ts, ts))
        paths.append(p)
    single_size = paths[2].stat().st_size
    removed = enforce_cache_budget(c_data, max_bytes=single_size + 512, keep=paths[2])
    assert removed == 2
    assert not paths[0].exists() and not paths[1].exists() and paths[2].exists()


def test_t149_active_subset_incremental_sort_equivalence_and_live_mutations(tmp_path):
    store, data_dir, writer, client, tid, room_id, token = _build_room_fixture(
        tmp_path, sealed=False, silent_visitors=180, active_visitors=20, room_id="78150"
    )
    runtime = client.app.state.runtime
    try:
        rdr = CompanionRoomReader(runtime)

        def _assert_matches_fresh(label: str) -> None:
            fresh = CompanionRoomReader(runtime)
            for sort_mode in ("weight", "recent"):
                for active_only in (False, True):
                    for offset in (0, 15, 60):
                        got = rdr.get_visitors(
                            tid, room_id, sort=sort_mode, active_only=active_only, limit=30, offset=offset
                        )
                        ref = fresh.get_visitors(
                            tid, room_id, sort=sort_mode, active_only=active_only, limit=30, offset=offset
                        )
                        assert got["total"] == ref["total"], f"{label} total mismatch ({sort_mode}, {active_only})"
                        got_keys = [
                            (it["user_key"], it["activity"]["is_active"], it["activity"]["chat_count"], it["activity"]["gift_diamonds"])
                            for it in got["items"]
                        ]
                        ref_keys = [
                            (it["user_key"], it["activity"]["is_active"], it["activity"]["chat_count"], it["activity"]["gift_diamonds"])
                            for it in ref["items"]
                        ]
                        assert got_keys == ref_keys, f"{label} order mismatch ({sort_mode}, {active_only}, offset={offset})"

        _assert_matches_fresh("initial")

        # 增量变化 1：新增 3 位静默访客（2 位带进房消息 + 1 位纯 DB），同时原静默访客 静默4 发言升级为活跃
        bpath = book_path(data_dir, token)
        db = connect(bpath)
        try:
            for j in range(3):
                observe(
                    db,
                    {
                        "uid": f"3000000{j}",
                        "sec_uid": f"MS4wLjABAAAA_new_{j}",
                        "webcast_uid": f"7000000{j}",
                        "nickname": f"新来{j}",
                    },
                    1766504000.0 + j,
                    "100",
                )
            db.commit()
        finally:
            db.close()

        writer.append_messages([
            {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": "m_promote_sil4",
                "room_id": room_id,
                "received_at": 1766504010.0,
                "received_at_bj": "2026-12-25T01:06:50+08:00",
                "sender": {
                    "uid": "20000004",
                    "sec_uid": "MS4wLjABAAAA_silent_00004",
                    "webcast_uid": "90000004",
                    "nickname": "静默4",
                },
                "recipient": None,
                "content": "我也说一句",
                "detail": {},
            },
            *[
                {
                    "schema_version": 1,
                    "event_type": "member",
                    "method": "WebcastMemberMessage",
                    "message_id": f"m_new_sil_{j}",
                    "room_id": room_id,
                    "received_at": 1766504000.0 + j,
                    "received_at_bj": "2026-12-25T01:06:40+08:00",
                    "sender": {
                        "uid": f"3000000{j}",
                        "sec_uid": f"MS4wLjABAAAA_new_{j}",
                        "webcast_uid": f"7000000{j}",
                        "nickname": f"新来{j}",
                    },
                    "recipient": None,
                    "content": "来了",
                    "detail": {"member_count": 300 + j},
                }
                for j in range(2)
            ],
        ])
        _assert_matches_fresh("after_live_promote_and_new_silent")

        # 增量变化 2：34 榜更新，原本第 1 名掉榜、静默 20 登上第 1 名
        writer.record_rank(
            ParsedRank(
                source="audience34",
                observed_at=1766504100.0,
                observed_at_bj="2026-12-25T01:08:20+08:00",
                capture_phase="live",
                entries=[{
                    "rank": "1",
                    "uid": "20000020",
                    "sec_uid": "MS4wLjABAAAA_silent_00020",
                    "webcast_uid": "90000020",
                    "nickname": "静默20",
                    "score": "9999",
                }],
            )
        )
        _assert_matches_fresh("after_rank_change")
    finally:
        store.close()


def test_t149_readonly_pool_reuse_and_windows_safe_eviction_on_delete_and_rebuild(tmp_path):
    # 1) 验证单池连接复用与驱逐后 Windows 下可立即删库
    db_path = tmp_path / "book1.sqlite3"
    db = connect(db_path)
    try:
        observe(db, {"uid": "101", "nickname": "甲"}, 1766500000.0, "999")
        db.commit()
    finally:
        db.close()

    pool = ReadOnlySQLitePool(max_per_path=2, max_total=4, idle_sec=60.0)
    opens = [0]

    def _opener(p: Path):
        opens[0] += 1
        return connect(p, readonly=True, check_same_thread=False)

    for _ in range(10):
        with pool.acquire(db_path, kind="vb", opener=_opener) as conn:
            assert conn.execute("SELECT COUNT(*) FROM visitor").fetchone()[0] == 1
    assert opens[0] == 1
    assert pool.stats()["idle_connections"] == 1

    assert pool.evict_path(db_path) == 1
    db_path.unlink()
    assert not db_path.exists()

    # 2) 验证真实 SHARED_READONLY_POOL + remove_book 自动驱逐且 0 PermissionError
    db_path2 = tmp_path / "book2.sqlite3"
    db2 = connect(db_path2)
    try:
        observe(db2, {"uid": "202", "nickname": "乙"}, 1766500001.0, "999")
        db2.commit()
    finally:
        db2.close()

    with SHARED_READONLY_POOL.acquire(
        db_path2,
        kind="visitor_book",
        opener=lambda p: connect(p, readonly=True, check_same_thread=False),
    ) as conn:
        assert conn.execute("SELECT COUNT(*) FROM visitor").fetchone()[0] == 1
    remove_book(db_path2)
    assert not db_path2.exists()

    # 3) 验证年度访客库经只读池查询后调用 rebuild_index 在 Windows 上 0 PermissionError
    store, data_dir, writer, _client, tid, room_id, token = _build_room_fixture(
        tmp_path / "idx_case", sealed=True, silent_visitors=6, active_visitors=4, room_id="78151"
    )
    try:
        db_p = visitor_index.ensure_session_indexed(
            data_dir,
            target_id=tid,
            room_id=room_id,
            anchor_uid="100",
            anchor_nickname="测试主播148",
            session_started_at=1766500000.0,
            visitor_generation=token,
            visitors_path=writer.directory / "visitors.jsonl",
        )
        assert db_p is not None and db_p.is_file()
        apps = visitor_index.list_visitor_appearances(data_dir, target_id=tid, uid="10000000")
        assert apps["total"] == 1
        # 重建该主播索引（内部会删库重建），在 Windows 上必须 0 PermissionError
        res_reb = visitor_index.rebuild_index(store, data_dir, target_id=tid)
        assert res_reb["rebuilt_sessions"] == 1
        assert visitor_index.list_visitor_appearances(data_dir, target_id=tid, uid="10000000")["total"] == 1
    finally:
        store.close()
