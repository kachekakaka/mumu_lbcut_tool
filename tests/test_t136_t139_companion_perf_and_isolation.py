"""T136～T139 伴随读缓存、榜单增量历史、每主播自然年观众库与双通道连接池隔离测试。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from src.companion.account_gate import AccountGate, GateError, GuestGate, SharedRateLimiter
from src.companion.credentials import CredentialStore, VerifiedAccount
from src.companion.manager import CompanionManager
from src.companion.protocol import DefaultCompanionTransport, PreparedRequest


# =============================================================================
# 切口 3：T139 双通道连接池物理隔离与零自动 CookieJar
# =============================================================================


def test_t139_default_transport_disables_cookie_jar_and_resets_pool():
    seen_cookies: list[str | None] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen_cookies.append(req.headers.get("cookie"))
        if "/auth" in str(req.url):
            return httpx.Response(
                200,
                headers={"Set-Cookie": "sessionid=SECRET_LOGIN; Path=/; Domain=live.douyin.com"},
                content=b'{"ok":true}',
            )
        return httpx.Response(200, content=b'{"ok":true}')

    async def scenario():
        tx = DefaultCompanionTransport(http_transport=httpx.MockTransport(handler))
        try:
            await tx.http_get(PreparedRequest("https://live.douyin.com/auth", {"Cookie": "sessionid=AUTH_HDR"}))
            # 登录响应返回 Set-Cookie 后，内部客户端绝不留存 Cookie
            client1 = await tx._get_client()
            assert len(client1.cookies) == 0

            # 后续不带显式 Cookie 头的请求绝不能悄悄带上登录态 Set-Cookie
            await tx.http_get(PreparedRequest("https://live.douyin.com/no_cookie", {}))
            assert seen_cookies == ["sessionid=AUTH_HDR", None]

            # reset_http_pool 必须关闭旧客户端并在下次请求创建全新连接池实例
            await tx.reset_http_pool()
            assert client1.is_closed
            await tx.http_get(PreparedRequest("https://live.douyin.com/after_reset", {"Cookie": "sessionid=NEW_AUTH"}))
            client2 = await tx._get_client()
            assert client2 is not client1
            assert not client2.is_closed
            assert len(client2.cookies) == 0
        finally:
            await tx.aclose()

    asyncio.run(scenario())


def test_t139_manager_isolates_auth_and_guest_pools_and_resets_auth_on_swap_or_401(tmp_path: Path):
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    runtime = SimpleNamespace(config=SimpleNamespace(data_dir=data_dir), store=None)

    # 1. 生产默认初始化必须给登录通道与游客通道分配物理独立的传输池
    mgr_prod = CompanionManager(runtime)
    assert mgr_prod.auth_transport is not mgr_prod.guest_transport
    assert mgr_prod.gate.transport is mgr_prod.auth_transport
    assert mgr_prod.guest_gate.transport is mgr_prod.guest_transport

    # 2. 注入两套 MockTransport，验证登录 Set-Cookie 不串号，且热切换凭据／401 仅重建 Auth 池而不影响 Guest 池
    auth_calls: list[dict[str, str | None]] = []
    guest_calls: list[dict[str, str | None]] = []
    auth_status = [200]

    def auth_handler(req: httpx.Request) -> httpx.Response:
        auth_calls.append({"url": str(req.url), "cookie": req.headers.get("cookie")})
        return httpx.Response(
            auth_status[0],
            headers={"Set-Cookie": "sessionid=LEAK_ME; Path=/; Domain=live.douyin.com"},
            content=b'{"status_code":0}',
        )

    def guest_handler(req: httpx.Request) -> httpx.Response:
        guest_calls.append({"url": str(req.url), "cookie": req.headers.get("cookie")})
        return httpx.Response(200, content=b'{"status_code":0}')

    async def scenario():
        auth_tx = DefaultCompanionTransport(http_transport=httpx.MockTransport(auth_handler))
        guest_tx = DefaultCompanionTransport(http_transport=httpx.MockTransport(guest_handler))
        mgr = CompanionManager(
            runtime,
            transport=auth_tx,
            guest_transport=guest_tx,
            ttwid_provider=lambda: "GUEST_TTWID_1",
        )
        # 写入一个有效凭据供 AccountGate 发请求
        mgr.gate.min_interval_provider = lambda: 0.0
        mgr.credentials.save_verified(
            mode="inline",
            cookie="sessionid=OLD_ACC",
            source_path=None,
            account=VerifiedAccount(collector_uid="1001", sec_user_id="MS4w", nickname="甲"),
        )
        mgr.gate.notify_credential_updated()
        try:
            await mgr.gate.http_get(PreparedRequest("https://live.douyin.com/webcast/ranklist/paygrade_seats/", {"Cookie": "sessionid=OLD_ACC"}))
            await mgr.guest_gate.http_get(lambda c: PreparedRequest("https://live.douyin.com/webcast/ranklist/audience/", {"Cookie": c}))

            auth_c1 = await auth_tx._get_client()
            guest_c1 = await guest_tx._get_client()
            assert auth_c1 is not guest_c1
            assert guest_calls[-1]["cookie"] == "ttwid=GUEST_TTWID_1"

            # T51 热切换凭据：必须重建 Auth 连接池，Guest 连接池保持原实例存活
            mgr._loop = asyncio.get_running_loop()
            mgr.credentials.save_verified(
                mode="inline",
                cookie="sessionid=NEW_ACC",
                source_path=None,
                account=VerifiedAccount(collector_uid="1002", sec_user_id="MS4w2", nickname="乙"),
            )
            mgr.notify_credential_updated()
            await asyncio.sleep(0)
            assert auth_c1.is_closed
            assert not guest_c1.is_closed

            # 切后发请求拿到新 Auth 客户端；接着遇 401 失效，再次重建 Auth 连接池且 Guest 池不受影响
            await mgr.gate.http_get(PreparedRequest("https://live.douyin.com/webcast/ranklist/paygrade_seats/", {"Cookie": "sessionid=NEW_ACC"}))
            auth_c2 = await auth_tx._get_client()
            assert auth_c2 is not auth_c1
            auth_status[0] = 401
            with pytest.raises(GateError) as exc_info:
                await mgr.gate.http_get(PreparedRequest("https://live.douyin.com/webcast/ranklist/paygrade_seats/", {"Cookie": "sessionid=NEW_ACC"}))
            assert exc_info.value.code == "credential_invalid"
            assert auth_c2.is_closed
            assert not guest_c1.is_closed
        finally:
            await mgr.shutdown()
            assert guest_c1.is_closed

    asyncio.run(scenario())


# =============================================================================
# 切口 1（T137）：30/34 榜关键帧＋增量补丁＋去空字段 与 播期 *_latest.json 免 fsync
# =============================================================================


def test_t137_rank_keyframe_delta_roundtrip_restart_and_live_no_fsync(tmp_path: Path, monkeypatch):
    import json
    import os
    from src.companion.archive_writer import (
        AUDIENCE30_HISTORY_FILE,
        AUDIENCE30_LATEST_FILE,
        AUDIENCE34_HISTORY_FILE,
        AUDIENCE34_LATEST_FILE,
        CompanionArchiveWriter,
        THOUSAND_HISTORY_FILE,
    )
    from src.companion.parser import ParsedRank, format_bj_iso
    from src.companion import reader as reader_mod
    from src.companion import visitor_archive

    rec_root = tmp_path / "recordings"
    session_dir = rec_root / "主播甲" / "2026-12-24_1400_7722999001"
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)

    # 统计直播期 os.fsync 调用次数（播期 record_rank 应为 0，封口 write_meta 才刷盘）
    fsync_calls: list[int] = []
    real_fsync = os.fsync

    def spy_fsync(fd: int):
        fsync_calls.append(fd)
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", spy_fsync)

    writer = CompanionArchiveWriter(
        recording_root=rec_root,
        room_id="7722999001",
        session_key="sk-t137",
        anchor_uid="99001",
        web_rid="123456",
        nickname="主播甲",
        formal_session_dir=session_dir,
        started_at=1766556000.0,
        raw_enabled=lambda: False,
    )

    # 构造 120 人基准名单，连续 40 版（每版换 2 人 + 含非连续 rank 与等级升级），验证跨重启续写
    def make_entry(uid_num: int, rank_val: str, *, score: str | None = None, pay: int = 10, fans: int = 5):
        return {
            "rank": rank_val,
            "uid": str(uid_num),
            "sec_uid": f"MS4wLjABAAAA{uid_num:056d}",
            "webcast_uid": f"wuid_{uid_num:064d}",
            "nickname": f"观众{uid_num}",
            "hidden": False,
            "rank_hidden": False,
            "is_anonymous": False,
            "mystery_man": None,
            "score": score,
            "exactly_score": score,
            "score_description": score,
            "gap_description": None,
            "pay_grade_level": pay,
            "fans_club_level": fans,
        }

    expected_30: dict[int, list[dict]] = {}
    expected_34: dict[int, list[dict]] = {}
    all_expected_uids: set[str] = set()

    base_ids = list(range(100001, 100121))  # 120 人
    for seq in range(1, 41):
        # 模拟第 20 版后进程重启续写，验证重启后首版强制关键帧不破坏增量链
        if seq == 21:
            writer.close()
            writer = CompanionArchiveWriter(
                recording_root=rec_root,
                room_id="7722999001",
                session_key="sk-t137",
                anchor_uid="99001",
                web_rid="123456",
                nickname="主播甲",
                formal_session_dir=session_dir,
                started_at=1766556000.0,
                raw_enabled=lambda: False,
            )

        # 每版换掉末尾 2 人，并在第 5 版把第 1 人的财富等级从 10 升到 42，且制造非连续 rank（ADR 0035）
        ids = list(base_ids[:-2]) + [200000 + seq * 2, 200001 + seq * 2]
        entries_30 = []
        entries_34 = []
        for pos, uid_num in enumerate(ids, start=1):
            all_expected_uids.add(str(uid_num))
            # 第 3 位故意使用非连续 rank="5" 检验不重排原平台 rank
            r_str = "5" if (pos == 3 and seq % 2 == 0) else str(pos)
            pay_lvl = 42 if (uid_num == 100001 and seq >= 5) else 10
            entries_30.append(make_entry(uid_num, r_str, score=None, pay=pay_lvl))
            entries_34.append(make_entry(uid_num, r_str, score=str(10000 - pos * 10 + seq), pay=pay_lvl))

        ts = 1766556000.0 + seq * 30.0
        assert writer.record_rank(
            ParsedRank("audience30", ts, format_bj_iso(ts), "live", entries_30, platform_total="120", has_more=False)
        )
        assert writer.record_rank(
            ParsedRank("audience34", ts, format_bj_iso(ts), "live", entries_34, platform_total="120", has_more=False)
        )
        expected_30[seq] = entries_30
        expected_34[seq] = entries_34

    # 千钻榜同步写入，验证保留 online=False 且剔除 null/false 默认空键
    t_entry_offline = {
        "rank": "1",
        "uid": "888001",
        "sec_uid": "MS4wLjABAAAA" + "8" * 56,
        "webcast_uid": "wuid_" + "8" * 64,
        "nickname": "千钻离线大哥",
        "hidden": False,
        "rank_hidden": False,
        "is_anonymous": False,
        "mystery_man": None,
        "score": "1000",
        "exactly_score": None,
        "score_description": None,
        "gap_description": None,
        "online": False,
    }
    all_expected_uids.add("888001")
    assert writer.record_rank(
        ParsedRank("thousand", 1766557000.0, format_bj_iso(1766557000.0), "live", [t_entry_offline], groups=[{"index": 0, "online": False, "count": 1}])
    )

    # 播期 81 次榜单变动，*_latest.json 绝不触发 fsync
    assert len(fsync_calls) == 0

    # 封口收尾必须刷盘
    writer.write_meta(state="finished", ended_at=1766557500.0)
    assert len(fsync_calls) >= 3  # 至少三榜 latest + meta

    comp_dir = writer.directory
    assert comp_dir is not None

    # 1. 验证磁盘文件格式与大幅瘦身效果
    r30_path = comp_dir / AUDIENCE30_HISTORY_FILE
    r34_path = comp_dir / AUDIENCE34_HISTORY_FILE
    t_path = comp_dir / THOUSAND_HISTORY_FILE
    r30_lines = [json.loads(line) for line in r30_path.read_text(encoding="utf-8").splitlines()]
    r34_lines = [json.loads(line) for line in r34_path.read_text(encoding="utf-8").splitlines()]
    t_lines = [json.loads(line) for line in t_path.read_text(encoding="utf-8").splitlines()]

    assert len(r30_lines) == 40
    assert r30_lines[0]["kind"] == "keyframe"
    assert r30_lines[1]["kind"] == "delta"
    assert r30_lines[20]["kind"] == "keyframe"  # 重启后首版必须为关键帧
    # 关键帧中不出现冗余默认空键
    first_entry = r30_lines[0]["entries"][0]
    assert "hidden" not in first_entry
    assert "score" not in first_entry
    assert "gap_description" not in first_entry

    # 千钻榜保留 online=False 且去掉默认空键
    assert t_lines[0]["entries"][0]["online"] is False
    assert "hidden" not in t_lines[0]["entries"][0]
    assert "exactly_score" not in t_lines[0]["entries"][0]

    # 30 榜体积对比全量基线应压降 75% 以上
    full_baseline_bytes = sum(
        len(json.dumps({"change_seq": s, "entries": expected_30[s]}, ensure_ascii=False, separators=(",", ":")).encode("utf-8"))
        for s in range(1, 41)
    )
    assert r30_path.stat().st_size < full_baseline_bytes * 0.25
    assert r34_path.stat().st_size < full_baseline_bytes * 0.35

    # 2. 验证读层 _RankIndex 对任意历史 change_seq 无损还原（含非连续 rank 与等级变更）
    cache = reader_mod._ParsedRoomCache(comp_dir, target_id="t1", room_id="7722999001")
    for source, expected_map in (("audience30", expected_30), ("audience34", expected_34)):
        idx = reader_mod._RankIndex(comp_dir, source)
        for check_seq in (1, 2, 5, 20, 21, 22, 40):
            snap = idx.read(cache, {}, seq=check_seq)
            assert snap is not None
            got_entries = snap["entries"]
            exp_entries = expected_map[check_seq]
            assert len(got_entries) == len(exp_entries)
            assert [e["uid"] for e in got_entries] == [e["uid"] for e in exp_entries]
            assert [e["rank"] for e in got_entries] == [e["rank"] for e in exp_entries]
            # ADR 0035 跨快照身份回填会取同场最高财富等级 42；底层逐版解码则精确保留当版等级
            assert got_entries[0]["pay_grade_level"] == 42
            raw_snap = idx._read(check_seq, raw_cache={})
            assert raw_snap["entries"][0]["pay_grade_level"] == exp_entries[0]["pay_grade_level"]
            assert got_entries[0]["hidden"] is False
            if source == "audience34":
                assert [e["score"] for e in got_entries] == [e["score"] for e in exp_entries]

    # 3. 验证 visitor_archive.advance 封口能完整提取关键帧与增量行中的全部访客及等级升级
    token = "a" * 32
    res = visitor_archive.advance(comp_dir, data_dir, token, "99001", "7722999001", final=True)
    assert res["visitors_sealed"] is True
    exported = [json.loads(line) for line in (comp_dir / "visitors.jsonl").read_text(encoding="utf-8").splitlines()]
    exported_by_uid = {row["uid"]: row for row in exported}
    assert set(exported_by_uid.keys()) == all_expected_uids
    assert exported_by_uid["100001"]["pay_grade_level"] == 42


# =============================================================================
# 切口 2（T138）：每主播自然年观众库、极瘦表结构、查询计划与跨主播合并
# =============================================================================


def test_t138_per_streamer_visitor_index_schema_query_plan_and_cross_anchor_merge(tmp_path: Path):
    import json
    import sqlite3
    from contextlib import closing
    from src.companion.visitor_index import (
        VISITOR_INDEX_SUBDIR,
        connect_year,
        ingest_session,
        list_session_visitors,
        list_visitor_appearances,
        lookup_session_profiles,
        search_visitors,
        year_db_path,
    )

    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    # 故意放置一个旧版全站根目录 visitors_2026.sqlite3，新版必须忽略不读也不崩溃
    legacy_root_db = data_dir / VISITOR_INDEX_SUBDIR / "visitors_2026.sqlite3"
    legacy_root_db.parent.mkdir(parents=True, exist_ok=True)
    legacy_root_db.write_bytes(b"not-a-v2-db")

    tid_a = "target_anchor_a"
    tid_b = "target_anchor_b"

    def write_visitors(folder: Path, rows: list[dict]) -> Path:
        folder.mkdir(parents=True, exist_ok=True)
        vp = folder / "visitors.jsonl"
        vp.write_text(
            "\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows) + "\n",
            encoding="utf-8",
        )
        return vp

    # 主播 A 第 1 场：大哥 10000000001（初名「老王」）、未改名观众「小李」、神秘人露真名
    vp_a1 = write_visitors(
        tmp_path / "a1",
        [
            {
                "uid": "10000000001",
                "sec_uid": "MS4wLjABAAAA" + "1" * 56,
                "webcast_uid": "wuid_a1_1",
                "display_name": "老王",
                "nickname": "老王",
                "hidden": False,
                "rank_hidden": False,
                "is_anonymous": False,
                "pay_grade_level": 20,
                "fans_club_level": 5,
            },
            {
                "uid": "10000000002",
                "sec_uid": "MS4wLjABAAAA" + "2" * 56,
                "webcast_uid": "wuid_a1_2",
                "display_name": "小李",
                "nickname": "小李",
                "hidden": False,
                "rank_hidden": True,
                "is_anonymous": False,
                "pay_grade_level": 12,
            },
        ],
    )
    ingest_session(
        data_dir,
        target_id=tid_a,
        room_id="77001",
        anchor_uid="9001",
        anchor_nickname="爆走猪头肉",
        session_started_at=1767225600.0,  # 2026-01-01 08:00 BJ
        visitor_generation="a" * 32,
        visitors_path=vp_a1,
    )

    # 主播 A 第 2 场：大哥 10000000001 改名为「新王」且升到 35 级
    vp_a2 = write_visitors(
        tmp_path / "a2",
        [
            {
                "uid": "10000000001",
                "sec_uid": "MS4wLjABAAAA" + "1" * 56,
                "webcast_uid": "wuid_a2_1",
                "display_name": "新王",
                "nickname": "新王",
                "hidden": False,
                "rank_hidden": False,
                "is_anonymous": False,
                "pay_grade_level": 35,
                "fans_club_level": 8,
            },
        ],
    )
    ingest_session(
        data_dir,
        target_id=tid_a,
        room_id="77002",
        anchor_uid="9001",
        anchor_nickname="爆走猪头肉",
        session_started_at=1767312000.0,  # 2026-01-02 08:00 BJ
        visitor_generation="b" * 32,
        visitors_path=vp_a2,
    )

    # 主播 B 第 1 场：同一大哥 10000000001 串门，验证按主播物理分库 + 全局跨主播归并
    vp_b1 = write_visitors(
        tmp_path / "b1",
        [
            {
                "uid": "10000000001",
                "sec_uid": "MS4wLjABAAAA" + "1" * 56,
                "webcast_uid": "wuid_b1_1",
                "display_name": "新王",
                "nickname": "新王",
                "hidden": False,
                "rank_hidden": False,
                "is_anonymous": False,
                "pay_grade_level": 36,
            },
        ],
    )
    ingest_session(
        data_dir,
        target_id=tid_b,
        room_id="88001",
        anchor_uid="9002",
        anchor_nickname="主播乙",
        session_started_at=1767398400.0,
        visitor_generation="c" * 32,
        visitors_path=vp_b1,
    )

    # 1. 验证按主播物理分库路径与 user_version == 2
    db_a = year_db_path(data_dir, 2026, tid_a)
    db_b = year_db_path(data_dir, 2026, tid_b)
    assert db_a.is_file() and db_b.is_file()
    assert db_a.parent.name == tid_a
    assert db_b.parent.name == tid_b

    # 2. 验证极瘦表结构：无 webcast_uid/target_id/room_id、无 person_alias_lower 死索引、正常行不冗余存 uid/sec_uid、person_alias 只存真实改名
    with closing(connect_year(db_a, readonly=True)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 2
        sa_cols = {r["name"] for r in db.execute("PRAGMA table_info(session_appearance)")}
        assert "webcast_uid" not in sa_cols
        assert "target_id" not in sa_cols
        assert "room_id" not in sa_cols
        assert "session_id" in sa_cols

        idx_names = {
            r[0]
            for r in db.execute("SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL")
        }
        assert "person_alias_lower" not in idx_names
        assert "sa_room_wuid" not in idx_names
        assert "sa_room_uid" not in idx_names
        assert "sa_room_sec" not in idx_names
        assert "person_nick_lower" in idx_names

        # 正常关联的 session_appearance 行不冗余存储 uid/sec_uid
        dup_cnt = db.execute(
            "SELECT COUNT(*) FROM session_appearance WHERE person_id IS NOT NULL AND (uid IS NOT NULL OR sec_uid IS NOT NULL)"
        ).fetchone()[0]
        assert dup_cnt == 0

        # person_alias 仅包含真正改过名的「老王」（1 行），未改名的「小李」与现用名「新王」均不入表
        aliases = [(r["name"],) for r in db.execute("SELECT name FROM person_alias")]
        assert aliases == [("老王",)]

        # EXPLAIN QUERY PLAN 验证：精确 UID 走 person_uid，模糊昵称走窄覆盖索引 person_nick_lower
        plan_uid = [
            r[3]
            for r in db.execute("EXPLAIN QUERY PLAN SELECT id FROM person WHERE uid = ?", ("10000000001",))
        ]
        assert any("person_uid" in step for step in plan_uid)
        plan_nick = [
            r[3]
            for r in db.execute(
                "EXPLAIN QUERY PLAN SELECT id FROM person INDEXED BY person_nick_lower WHERE nick_lower IS NOT NULL AND instr(nick_lower, ?) > 0",
                ("王",),
            )
        ]
        assert any("COVERING INDEX person_nick_lower" in step for step in plan_nick)

        # 验证单场列表与批量回源还原三态 flags（rank_hidden=True 等）
        items_a1, total_a1 = list_session_visitors(db, "77001")
        assert total_a1 == 2
        by_uid_a1 = {it["uid"]: it for it in items_a1}
        assert by_uid_a1["10000000001"]["display_name"] == "老王"  # 历史场次保留当时旧名，不被后期改名覆盖
        assert by_uid_a1["10000000002"]["rank_hidden"] is True
        assert by_uid_a1["10000000002"]["hidden"] is False

        profs = lookup_session_profiles(db, "77001", [{"uid": "10000000001"}, {"sec_uid": "MS4wLjABAAAA" + "2" * 56}])
        assert profs[0] is not None and profs[0]["nickname"] == "老王"
        assert profs[1] is not None and profs[1]["rank_hidden"] is True

    # 3. 验证精确 UID / 曾用名 / 单字单主播 / 全局跨主播归并查询
    r_uid = search_visitors(data_dir, q="10000000001")
    assert r_uid["total"] == 1
    assert r_uid["items"][0]["session_count"] == 3  # 主播 A 2 场 + 主播 B 1 场
    assert r_uid["items"][0]["pay_grade_level"] == 36
    assert r_uid["items"][0]["latest_nickname"] == "新王"
    assert "老王" in r_uid["items"][0]["aliases"]

    # 单主播限定：仅查主播 A
    r_a = search_visitors(data_dir, q="老王", target_id=tid_a)
    assert r_a["total"] == 1 and r_a["items"][0]["session_count"] == 2

    # 跨主播历史出场记录
    apps = list_visitor_appearances(data_dir, uid="10000000001")
    assert apps["total"] == 3
    assert {it["target_id"] for it in apps["items"]} == {tid_a, tid_b}


# =============================================================================
# 切口 1 & 2（T136 + T138 读层联调）：256 MiB 读预算、万人场权重排序不锁死 503、
# summary 懒读最新榜、本房自回收与旧场次蒙面行懒读 visitors.jsonl
# =============================================================================


def test_t136_large_room_weight_sort_compact_cache_self_evict_and_lazy_summary(tmp_path: Path, monkeypatch):
    import json
    from src.companion.archive_writer import (
        AUDIENCE30_HISTORY_FILE,
        AUDIENCE30_LATEST_FILE,
        AUDIENCE34_HISTORY_FILE,
        AUDIENCE34_LATEST_FILE,
        COMPANION_SUBDIR,
        MESSAGES_FILE,
        META_FILE,
    )
    from src.companion.reader import CompanionRoomReader
    from src.companion.visitor_index import ingest_session
    from src.orchestrator.storage import Store

    data_dir = tmp_path / "data"
    out_dir = tmp_path / "recordings"
    data_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    tid = store.add_target("https://live.douyin.com/999001", auto_record=True, now=1766556000.0)
    with store.transaction() as db:
        db.execute(
            "UPDATE targets SET canonical=?, anchor_uid=?, nickname=? WHERE id=?",
            ("999001", "999001", "简爱压测", tid),
        )
    rid = "7722746164113705754"
    sess_dir = out_dir / "简爱压测" / f"2026-12-24_1359_{rid}"
    comp_dir = sess_dir / COMPANION_SUBDIR
    comp_dir.mkdir(parents=True, exist_ok=True)

    # 1. 造一个 12,500 访客的已封口大场（含 1 条缺 uid/sec_uid 的蒙面神秘人发言，测试懒读 visitors.jsonl）
    n_visitors = 12_500
    visitors_lines = []
    for i in range(1, n_visitors + 1):
        visitors_lines.append(
            json.dumps(
                {
                    "version": 1,
                    "uid": str(100000000 + i),
                    "sec_uid": f"MS4wLjABAAAA{i:056d}",
                    "webcast_uid": f"wuid_{i:020d}",
                    "display_name": f"访客{i}",
                    "nickname": f"访客{i}",
                    "hidden": False,
                    "rank_hidden": False,
                    "is_anonymous": False,
                    "pay_grade_level": (i % 40) + 1,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            )
        )
    vp = comp_dir / "visitors.jsonl"
    vp.write_text("\n".join(visitors_lines) + "\n", encoding="utf-8")

    # 写少量真实互动：100000005 送大礼（应排第一）、100000003 发言、100000002 蒙面神秘人发言（无 uid/sec_uid 仅带 webcast_uid）
    msg_lines = [
        json.dumps(
            {
                "event_type": "gift",
                "message_id": "m1",
                "room_id": rid,
                "received_at": 1766556100.0,
                "content": "嘉年华",
                "sender": {"uid": "100000005", "sec_uid": f"MS4wLjABAAAA{5:056d}", "nickname": "访客5"},
                "detail": {"gift_id": "g1", "gift_name": "嘉年华", "diamond_count": 30000, "combo_count": 1, "group_id": "1"},
            },
            ensure_ascii=False,
        ),
        json.dumps(
            {
                "event_type": "chat",
                "message_id": "m2",
                "room_id": rid,
                "received_at": 1766556120.0,
                "content": "哈哈哈",
                "sender": {"uid": "100000003", "sec_uid": f"MS4wLjABAAAA{3:056d}", "nickname": "访客3"},
            },
            ensure_ascii=False,
        ),
        json.dumps(
            {
                "event_type": "chat",
                "message_id": "m3",
                "room_id": rid,
                "received_at": 1766556130.0,
                "content": "蒙面发言",
                "sender": {"webcast_uid": f"wuid_{2:020d}", "nickname": "神秘人五阶", "mystery_man": 2, "hidden": True},
            },
            ensure_ascii=False,
        ),
    ]
    (comp_dir / MESSAGES_FILE).write_text("\n".join(msg_lines) + "\n", encoding="utf-8")

    # 写入轻量 *_latest.json，同时故意放置一个巨大的 rank_30_history.jsonl / rank_34_history.jsonl 探测 summary 不应去扫历史文件
    latest_entries_30 = [{"rank": "1", "uid": "100000001", "nickname": "访客1"}, {"rank": "2", "uid": "100000002", "nickname": "访客2"}]
    latest_entries_34 = [{"rank": "1", "uid": "100000004", "nickname": "访客4", "score": "500"}]
    (comp_dir / AUDIENCE30_LATEST_FILE).write_text(
        json.dumps({"source": "audience30", "change_seq": 50, "last_checked_at": 1766556500.0, "last_changed_at": 1766556500.0, "entries": latest_entries_30}, ensure_ascii=False),
        encoding="utf-8",
    )
    (comp_dir / AUDIENCE34_LATEST_FILE).write_text(
        json.dumps({"source": "audience34", "change_seq": 20, "last_checked_at": 1766556500.0, "last_changed_at": 1766556500.0, "entries": latest_entries_34}, ensure_ascii=False),
        encoding="utf-8",
    )
    # 故意写非法/占位大历史文件，如果 get_summary 去解析 history.jsonl 会被抓到
    (comp_dir / AUDIENCE30_HISTORY_FILE).write_text('{"v":2,"kind":"keyframe","change_seq":1,"observed_at":1766556000.0,"entries":[]}\n', encoding="utf-8")
    (comp_dir / AUDIENCE34_HISTORY_FILE).write_text('{"v":2,"kind":"keyframe","change_seq":1,"observed_at":1766556000.0,"entries":[]}\n', encoding="utf-8")

    vp_st = vp.stat()
    meta = {
        "schema_version": 1,
        "room_id": rid,
        "session_key": f"room:{rid}",
        "anchor_uid": "999001",
        "nickname": "简爱压测",
        "started_at": 1766556000.0,
        "ended_at": 1766556600.0,
        "state": "finished",
        "message_count": 3,
        "visitor_generation": "d" * 32,
        "visitors_sealed": True,
        "visitor_pending": False,
        "visitor_incomplete": False,
        "visitor_count": n_visitors,
        "visitor_stamp": [vp_st.st_ino, vp_st.st_size, vp_st.st_mtime_ns],
    }
    (comp_dir / META_FILE).write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")

    with store.transaction() as db:
        db.execute(
            """INSERT INTO companion_sessions(
                   target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                   message_count, thousand_updated_at, thousand_changes,
                   audience34_updated_at, audience34_changes, gap_count, updated_at
               ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (tid, f"room:{rid}", rid, "999001", "999001", "finished", str(comp_dir), 3, None, 0, None, 0, 0, 1766556600.0),
        )

    ingest_session(
        data_dir,
        target_id=tid,
        room_id=rid,
        anchor_uid="999001",
        anchor_nickname="简爱压测",
        session_started_at=1766556000.0,
        visitor_generation="d" * 32,
        visitors_path=vp,
    )

    runtime = SimpleNamespace(config=SimpleNamespace(data_dir=data_dir, output_dir=out_dir), store=store)
    reader = CompanionRoomReader(runtime)
    # 1. 验证默认预算放宽至 256 MiB
    assert reader.budget == 256 * 1024 * 1024

    # 2. 验证 get_summary 懒读最新榜，不打开 rank_30_history.jsonl / rank_34_history.jsonl
    opened_files: list[str] = []
    real_open = Path.open

    def spy_open(self_p: Path, *args, **kwargs):
        opened_files.append(self_p.name)
        return real_open(self_p, *args, **kwargs)

    monkeypatch.setattr(Path, "open", spy_open)
    summary = reader.get_summary(tid, rid)
    assert summary["metrics"]["audience30_count"] == 2
    assert summary["metrics"]["audience34_count"] == 1
    assert AUDIENCE30_HISTORY_FILE not in opened_files
    assert AUDIENCE34_HISTORY_FILE not in opened_files
    # 正常 top_gifters 含 uid，0 次触碰 visitors.jsonl
    assert "visitors.jsonl" not in opened_files

    # 3. 12,500 访客按权重排序、按最近活跃排序与 active_only 过滤：紧凑 ID 数组缓存远小于 1 MiB
    res_w = reader.get_visitors(tid, rid, limit=10, offset=0, sort="weight")
    assert res_w["total"] == n_visitors
    assert res_w["active_total"] == 4
    top_uids = [it["uid"] for it in res_w["items"][:4]]
    assert top_uids[0] == "100000005"  # 送礼 30000 钻排第 1
    assert top_uids[1] == "100000004"  # 34 榜第 1 排第 2
    assert "100000003" in top_uids[2:4]  # 普通发言
    assert "100000002" in top_uids[2:4]  # 蒙面发言经 wuid 懒桥接后同样计入活跃发言！
    entry = reader._cache[(tid, rid)]
    assert entry.sorted_visitors_bytes < 256 * 1024  # 12,500 人紧凑数组仅 ~50 KiB，绝非 24 MiB！

    res_active = reader.get_visitors(tid, rid, limit=10, offset=0, sort="recent", active_only=True)
    assert res_active["total"] == 4
    # 最近互动时间：m3 (130) > m2 (120) > m1 (100)，34榜仅入榜时间排在真实互动之后
    assert [it["uid"] for it in res_active["items"]] == ["100000002", "100000003", "100000005", "100000004"]

    # 4. 验证公屏蒙面神秘人行通过懒读 visitors.jsonl 双显真实昵称「访客2」，且第二次翻页命中内存缓存不再读盘
    opened_files.clear()
    msgs = reader.get_messages(tid, rid, limit=10)
    myst_msg = next(m for m in msgs["items"] if m["message_id"] == "m3")
    assert myst_msg["sender"]["display_name"] == "神秘人五阶"
    assert myst_msg["sender"]["nickname"] == "访客2"
    assert "visitors.jsonl" not in opened_files  # 已在步骤 3 懒加载进内存缓存，零重复读盘！

    # 5. 验证本房自回收 + 极端触顶触发真实 503 后绝不污染账本锁死同场轻端点
    from src.orchestrator.storage import ControlError

    # 此时 entry 持有 wuid_map (~6.4 MiB) + activity + sorted_visitors + visitor_page + page
    assert entry.wuid_bytes > 1024 * 1024
    # 将预算压到一个小于「已有基础 + wuid_map」但大于「仅基础 + messages」的极限值，再发一个需新分配页缓存的轻请求
    base_without_wuid = entry.size() - entry.wuid_bytes
    reader.budget = base_without_wuid + 512 * 1024
    # 未缓存排序方向的新消息页需要 _charge，会触发本房自回收（自动释放未 pin 的 wuid_map 等闲置子缓存），照常 200 成功！
    m_asc = reader.get_messages(tid, rid, limit=10, order="asc")
    assert len(m_asc["items"]) == 3
    assert entry.wuid_bytes == 0  # 证实本房闲置子缓存确实被自回收

    # 再把预算进一步压紧，令一次需要懒读 6.4 MiB wuid_map 的重请求触发真实 503，随后同预算下 summary/messages 仍立即可用
    entry.sorted_visitors_cache = None
    entry.sorted_visitors_bytes = 0
    entry.visitor_page = None
    entry.visitor_bytes = 0
    entry.activity_stamp = None
    entry.activity_by_key.clear()
    entry.activity_bytes = 0
    entry.profiles.clear()
    entry.profile_bytes = 0
    entry.reserved = entry.size()
    # T141 排序瘦身后 12,500 人临时数组仅 ~100 KiB，将极限预算压至 +16 KiB 以触发真实 503 检验账本不污染。
    tight_budget = entry.size() + 16 * 1024
    reader.budget = tight_budget
    with pytest.raises(ControlError) as exc_info:
        reader.get_visitors(tid, rid, limit=10, offset=0, sort="weight")
    assert exc_info.value.status == 503
    assert entry.reserved <= tight_budget  # 账本绝不被失败请求污染！
    assert entry.projecting == 0
    # 同一紧预算下，同场 summary 与 messages 均立即正常响应，绝不整场锁死 503
    assert reader.get_summary(tid, rid)["metrics"]["audience30_count"] == 2
    assert len(reader.get_messages(tid, rid, limit=10)["items"]) == 3


def test_t138_http_rebuild_target_id_isolation_and_baidu_delta_manifest(tmp_path: Path):
    """验证 /api/local/companion/visitor-index/rebuild 可按 target_id 单主播重建，且新增量榜单文件与百度网盘清单核实兼容。"""
    import json
    from fastapi.testclient import TestClient
    from console_helpers import TestRuntime
    from src.companion.archive_writer import (
        AUDIENCE30_HISTORY_FILE,
        AUDIENCE30_LATEST_FILE,
        AUDIENCE34_HISTORY_FILE,
        AUDIENCE34_LATEST_FILE,
        COMPANION_SUBDIR,
        CompanionArchiveWriter,
        META_FILE,
    )
    from src.companion.parser import ParsedRank
    from src.companion.visitor_index import beijing_year, search_visitors, year_db_path
    from src.orchestrator.baidu_evidence import APPEND, ATOMIC
    from src.orchestrator.server import ServerConfig, create_app
    from src.orchestrator.storage import Store

    # 1. 验证百度网盘清单常量仍完整覆盖增量 30/34 榜历史与最新文件（文件名未变）
    assert AUDIENCE30_HISTORY_FILE in APPEND
    assert AUDIENCE34_HISTORY_FILE in APPEND
    assert AUDIENCE30_LATEST_FILE in ATOMIC
    assert AUDIENCE34_LATEST_FILE in ATOMIC

    # 2. 验证按 target_id 仅重建主播 A，不触碰主播 B 年库
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    tid_a = store.add_target("https://live.douyin.com/111111", auto_record=True, now=1766556000.0)
    tid_b = store.add_target("https://live.douyin.com/222222", auto_record=True, now=1766556000.0)
    with store.transaction() as db:
        db.execute("UPDATE targets SET canonical='111111', anchor_uid='a1', nickname='主播甲' WHERE id=?", (tid_a,))
        db.execute("UPDATE targets SET canonical='222222', anchor_uid='b1', nickname='主播乙' WHERE id=?", (tid_b,))

    def _seed_room(tid: str, anchor_uid: str, nick: str, rid: str, visitor_uid: str, visitor_name: str):
        w = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id=rid,
            session_key=f"room:{rid}",
            anchor_uid=anchor_uid,
            web_rid=anchor_uid,
            nickname=nick,
            formal_session_dir=media_dir / nick / f"2026-12-24_1200_{rid}",
            started_at=1766556000.0,
        )
        # 写入两版 30 榜（关键帧 + 增量）验证落盘与重读兼容
        w.record_rank(
            ParsedRank(
                source="audience30",
                observed_at=1766556010.0,
                observed_at_bj="2026-12-24T12:00:10+08:00",
                capture_phase="live",
                entries=[{"rank": "1", "uid": visitor_uid, "nickname": visitor_name}],
            )
        )
        w.record_rank(
            ParsedRank(
                source="audience30",
                observed_at=1766556040.0,
                observed_at_bj="2026-12-24T12:00:40+08:00",
                capture_phase="live",
                entries=[
                    {"rank": "1", "uid": visitor_uid, "nickname": visitor_name},
                    {"rank": "2", "uid": "9999999999", "nickname": "路人"},
                ],
            )
        )
        vp = w.directory / "visitors.jsonl"
        vp.write_text(
            json.dumps({"version": 1, "uid": visitor_uid, "display_name": visitor_name, "nickname": visitor_name}, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        st = vp.stat()
        w.write_meta(state="finished", ended_at=1766556600.0)
        meta_path = w.directory / META_FILE
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        meta.update(
            visitor_generation=f"{rid:0>32}"[-32:],
            visitors_sealed=True,
            visitor_count=1,
            visitor_stamp=[st.st_ino, st.st_size, st.st_mtime_ns],
        )
        meta_path.write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions(
                       target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                       message_count, thousand_updated_at, thousand_changes,
                       audience34_updated_at, audience34_changes, gap_count, updated_at
                   ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (tid, f"room:{rid}", rid, anchor_uid, anchor_uid, "finished", str(w.directory), 0, None, 0, None, 0, 0, 1766556600.0),
            )
        return w.directory

    dir_a = _seed_room(tid_a, "a1", "主播甲", "88001", "5000000001", "铁粉甲")
    _seed_room(tid_b, "b1", "主播乙", "88002", "5000000002", "铁粉乙")

    runtime = TestRuntime(store)
    cfg = ServerConfig(data_dir=data_dir, output_dir=media_dir, instances=[0])
    app = create_app(cfg, runtime=runtime)
    client = TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50000))
    local_headers = {"Origin": "http://127.0.0.1:8000"}
    try:
        # 先全量重建
        r_all = client.post("/api/local/companion/visitor-index/rebuild", json={}, headers=local_headers)
        assert r_all.status_code == 200
        yr = beijing_year(1766556000.0)
        db_a = year_db_path(data_dir, yr, tid_a)
        db_b = year_db_path(data_dir, yr, tid_b)
        assert db_a.is_file() and db_b.is_file()
        b_mtime_before = db_b.stat().st_mtime_ns

        # 修改主播甲原档昵称，再仅按 target_id=tid_a 单主播重建
        vp_a = dir_a / "visitors.jsonl"
        vp_a.write_text(
            json.dumps({"version": 1, "uid": "5000000001", "display_name": "铁粉甲改名", "nickname": "铁粉甲改名"}, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        r_one = client.post("/api/local/companion/visitor-index/rebuild", json={"target_id": tid_a}, headers=local_headers)
        assert r_one.status_code == 200
        assert r_one.json()["rebuilt_sessions"] == 1
        assert db_b.stat().st_mtime_ns == b_mtime_before  # 主播乙年库丝毫未动
        found_a = search_visitors(data_dir, q="铁粉甲改名", target_id=tid_a)
        assert found_a["total"] == 1
        found_b = search_visitors(data_dir, q="铁粉乙", target_id=tid_b)
        assert found_b["total"] == 1
    finally:
        store.close()


def test_review_regressions_v0_reset_conflict_lookup_and_delta_full_resume(tmp_path: Path):
    """覆盖双轴代码审查抓出的 3 个边界缺陷：user_version=0 旧库自动重置、uid 跨场冲突行检出、增量榜中途 _Full 续读不丢快照。"""
    import json
    import sqlite3
    from contextlib import closing
    from src.companion.archive_writer import CompanionArchiveWriter
    from src.companion.parser import ParsedRank
    from src.companion.reader import _Full, _ParsedRoomCache, _RankIndex
    from src.companion.visitor_index import (
        SCHEMA_VERSION,
        connect_year,
        ingest_session,
        lookup_session_profiles,
        year_db_path,
    )

    # 1. user_version == 0 且含旧表的残留文件必须自动重置为 v2，不可静默沿用旧结构
    data_dir = tmp_path / "data"
    tid = "target_v0_reset"
    db_path = year_db_path(data_dir, 2026, tid)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    legacy = sqlite3.connect(db_path)
    legacy.execute("CREATE TABLE person(id INTEGER PRIMARY KEY, uid TEXT)")  # 缺 nick_lower 且 user_version=0
    legacy.commit()
    legacy.close()

    with closing(connect_year(db_path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION
        cols = {r["name"] for r in db.execute("PRAGMA table_info(person)")}
        assert "nick_lower" in cols

    # 2. 跨场冲突行（uid 已在 person 表中，但本场带不同 sec_uid 写入 person_id IS NULL 冲突行）必须被 lookup_session_profiles 检出为 conflict
    ts = 1798092000.0  # 2026-12-24
    v1 = tmp_path / "r1_visitors.jsonl"
    v1.write_text(
        json.dumps({"version": 1, "uid": "8800000001", "sec_uid": "MS4wLjABAAAA" + "a" * 56, "display_name": "甲", "nickname": "甲"}) + "\n",
        encoding="utf-8",
    )
    ingest_session(data_dir, target_id=tid, room_id="r1", anchor_uid="a1", anchor_nickname="主播", session_started_at=ts, visitor_generation="1" * 32, visitors_path=v1)

    v2 = tmp_path / "r2_visitors.jsonl"
    v2.write_text(
        json.dumps({"version": 1, "uid": "8800000001", "sec_uid": "MS4wLjABAAAA" + "b" * 56, "display_name": "乙冲突", "nickname": "乙冲突"}) + "\n",
        encoding="utf-8",
    )
    ingest_session(data_dir, target_id=tid, room_id="r2", anchor_uid="a1", anchor_nickname="主播", session_started_at=ts + 3600, visitor_generation="2" * 32, visitors_path=v2)

    with closing(connect_year(db_path, readonly=True)) as db:
        hit = lookup_session_profiles(db, "r2", [{"uid": "8800000001"}, {"sec_uid": "MS4wLjABAAAA" + "b" * 56}])
        assert hit[0] == {"conflict": True}
        assert hit[1] == {"conflict": True}

    # 3. _RankIndex._update 增量扫描第 2 条 delta 时遭遇 _Full 中断，恢复预算后续读不丢失任何 delta 快照
    media_dir = tmp_path / "media"
    w = CompanionArchiveWriter(
        recording_root=media_dir,
        room_id="r_delta_full",
        session_key="room:r_delta_full",
        anchor_uid="a1",
        web_rid="a1",
        nickname="主播",
        formal_session_dir=media_dir / "主播" / "2026-12-24_1200_r_delta_full",
        started_at=ts,
    )
    for step in range(1, 6):
        w.record_rank(
            ParsedRank(
                source="audience30",
                observed_at=ts + step * 30,
                observed_at_bj="2026-12-24T12:00:00+08:00",
                capture_phase="live",
                entries=[
                    {"rank": "1", "uid": "1001", "nickname": "固定老粉"},
                    {"rank": "2", "uid": str(2000 + step), "nickname": f"新粉{step}"},
                ],
            )
        )
    w.write_meta(state="finished", ended_at=ts + 300)

    calls = {"n": 0, "allow": False}

    def flaky_reserve(owner, needed):
        calls["n"] += 1
        if not calls["allow"] and calls["n"] >= 3:
            return False
        owner.reserved = needed
        return True

    cache = _ParsedRoomCache(w.directory, reserve=flaky_reserve, target_id=tid, room_id="r_delta_full")
    idx = _RankIndex(w.directory, "audience30")
    orig_include = idx._include

    def tight_include(data, offset, c):
        c.allowance = 0
        return orig_include(data, offset, c)

    idx._include = tight_include  # type: ignore[method-assign]
    with pytest.raises(_Full):
        idx.read(cache, {})
    assert len(idx.offsets) >= 1 and len(idx.offsets) < 5
    calls["allow"] = True
    snap_last = idx.read(cache, {})
    assert len(idx.offsets) == 5
    assert snap_last is not None and snap_last["change_seq"] == 5
    assert [e["uid"] for e in snap_last["entries"]] == ["1001", "2005"]



