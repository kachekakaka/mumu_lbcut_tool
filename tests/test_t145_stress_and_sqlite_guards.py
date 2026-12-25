"""T145 双档离线高负载混压、SQLite 零 ANALYZE 执行计划与 WAL 写放大守卫测试。

默认运行快速档（~20,000 消息 / 5,000 游客 / 5 局 5 人 PK，约 10～25 秒）；
设置环境变量 MUMU_HEAVY_STRESS=1 时自动切换至全量高压档（200,000 消息 / 50,000 游客 / 20 局 PK / 3 房并发）。
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sqlite3
import time

import psutil
import pytest
from fastapi.testclient import TestClient

from console_helpers import TestRuntime
from fixtures.stress_room_builder import build_hot_room_dataset, heavy_mode_enabled
from src.companion import visitor_archive, visitor_index, visitors
from src.companion.archive_writer import MESSAGES_FILE, PK_EVENTS_FILE
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store


def _p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, int(len(ordered) * 0.95))
    return ordered[idx]


def test_t145_hot_room_concurrent_read_write_stress_and_rss_budget(tmp_path: Path):
    """双档热房并发读写压测：零 503/5xx/OperationalError、增量查询 P95 受控、RSS 无双份暴涨。"""
    heavy = heavy_mode_enabled()
    msg_n = 200_000 if heavy else 20_000
    vis_n = 50_000 if heavy else 5_000
    pk_n = 20 if heavy else 5
    pk_scores = 240 if heavy else 180
    sealed_n = 2 if heavy else 1

    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = TestRuntime(store)
    cfg = ServerConfig(data_dir=data_dir, output_dir=media_dir, instances=[0])
    app = create_app(cfg, runtime=runtime)
    client = TestClient(app)

    proc = psutil.Process(os.getpid())
    rss_before = proc.memory_info().rss
    try:
        ds = build_hot_room_dataset(
            store,
            data_dir,
            media_dir,
            message_count=msg_n,
            visitor_count=vis_n,
            pk_battles=pk_n,
            pk_scores_per_battle=pk_scores,
            extra_sealed_rooms=sealed_n,
        )
        live = ds["live"]
        tid, rid = live["target_id"], live["room_id"]
        comp_dir: Path = live["companion_dir"]

        # 1. 冷启动预热首次构建增量索引，确保后续增量尾读不回扫全量。
        assert client.get(f"/api/companion/rooms/{tid}/{rid}/summary").status_code == 200
        assert client.get(f"/api/companion/rooms/{tid}/{rid}/pk").status_code == 200
        r_vis_cold = client.get(f"/api/companion/rooms/{tid}/{rid}/visitors", params={"sort": "weight", "limit": 50})
        assert r_vis_cold.status_code == 200 and r_vis_cold.json()["total"] == vis_n

        # 2. 并发执行：写线程持续追加实时消息／PK 跳分并推进临时游客工作库，读线程高频轮询核心接口。
        errors: list[str] = []
        latencies: dict[str, list[float]] = {
            "summary": [],
            "pk": [],
            "visitors_weight": [],
            "messages": [],
            "search": [],
            "search_fuzzy": [],
        }
        commit_ms: list[float] = []

        def writer_loop() -> None:
            wb = visitor_archive.VisitorWorkbook(data_dir, live["token"])
            try:
                for step in range(8):
                    base_t = 1798132000.0 + step * 3.0
                    new_msgs = []
                    for j in range(40):
                        uid = str(800_000_000 + ((step * 40 + j) % vis_n))
                        new_msgs.append(
                            json.dumps(
                                {
                                    "schema_version": 1,
                                    "event_type": "chat",
                                    "method": "WebcastChatMessage",
                                    "message_id": str(50_000_000 + step * 100 + j),
                                    "room_id": rid,
                                    "received_at": base_t + j * 0.05,
                                    "received_at_bj": "2026-12-25T01:06:40+08:00",
                                    "sender": {"uid": uid, "nickname": f"观众_{(step * 40 + j) % vis_n:05d}"},
                                    "recipient": None,
                                    "content": f"实时压测弹幕{step}_{j}",
                                    "detail": {},
                                },
                                ensure_ascii=False,
                                separators=(",", ":"),
                            )
                            + "\n"
                        )
                    with (comp_dir / MESSAGES_FILE).open("ab") as fh:
                        fh.write("".join(new_msgs).encode("utf-8"))
                    new_pk = (
                        json.dumps(
                            {
                                "schema_version": 1,
                                "received_at": base_t + 1.0,
                                "received_at_bj": "2026-12-25T01:06:41+08:00",
                                "method": "WebcastLinkMicMethod",
                                "message_id": f"pk_live_{step}",
                                "pk": {
                                    "kind": "scores",
                                    "battle_id": f"battle_{pk_n}",
                                    "channel_id": f"chan_{pk_n}",
                                    "source_time_ms": int((base_t + 1.0) * 1000),
                                    "scores": [
                                        {"anchor_id": live["anchor_uid"], "value": str(99000 + step * 200), "display": str(99000 + step * 200), "quality": "observed", "battle_rank": 1}
                                    ],
                                    "contributors": [],
                                },
                            },
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        + "\n"
                    )
                    with (comp_dir / PK_EVENTS_FILE).open("ab") as fh:
                        fh.write(new_pk.encode("utf-8"))
                    t0 = time.perf_counter()
                    visitor_archive.advance(comp_dir, data_dir, live["token"], live["anchor_uid"], rid, final=False, workbook=wb)
                    commit_ms.append((time.perf_counter() - t0) * 1000.0)
                    time.sleep(0.02)
            except Exception as exc:
                errors.append(f"writer:{exc!r}")
            finally:
                wb.close()

        def reader_loop() -> None:
            endpoints = [
                ("summary", f"/api/companion/rooms/{tid}/{rid}/summary", None),
                ("pk", f"/api/companion/rooms/{tid}/{rid}/pk", None),
                ("visitors_weight", f"/api/companion/rooms/{tid}/{rid}/visitors", {"sort": "weight", "limit": 50}),
                ("messages", f"/api/companion/rooms/{tid}/{rid}/messages", {"limit": 50, "offset": 0}),
                ("search", "/api/companion/visitors/search", {"q": ds["sample_uid"], "limit": 20}),
                ("search_fuzzy", "/api/companion/visitors/search", {"q": "观众", "limit": 20}),
            ]
            # 同步覆盖已封口历史房（高压档合计 3 房并发读），验证跨房读槽隔离与 LRU 预算稳定。
            sealed_endpoints = [
                (
                    f"sealed_{idx}_summary",
                    f"/api/companion/rooms/{sr['target_id']}/{sr['room_id']}/summary",
                    None,
                )
                for idx, sr in enumerate(ds["sealed"])
            ]
            for round_idx in range(10):
                for name, url, params in endpoints:
                    t0 = time.perf_counter()
                    resp = client.get(url, params=params)
                    elapsed_ms = (time.perf_counter() - t0) * 1000.0
                    if resp.status_code != 200:
                        errors.append(f"{name}:status={resp.status_code}:{resp.text[:160]}")
                    else:
                        latencies[name].append(elapsed_ms)
                if sealed_endpoints:
                    s_name, s_url, s_params = sealed_endpoints[round_idx % len(sealed_endpoints)]
                    s_resp = client.get(s_url, params=s_params)
                    if s_resp.status_code != 200:
                        errors.append(f"{s_name}:status={s_resp.status_code}:{s_resp.text[:160]}")

        with ThreadPoolExecutor(max_workers=2) as pool:
            wf = pool.submit(writer_loop)
            rf = pool.submit(reader_loop)
            wf.result()
            rf.result()

        # 3. T149 稳态只读采样（无并发写干扰时，验证万人热房活跃子集增量排序延迟 P50 < 25ms / P95 < 60ms）
        steady_vis_ms: list[float] = []
        for _ in range(10):
            t0 = time.perf_counter()
            r_sv = client.get(f"/api/companion/rooms/{tid}/{rid}/visitors", params={"sort": "weight", "limit": 50})
            steady_vis_ms.append((time.perf_counter() - t0) * 1000.0)
            assert r_sv.status_code == 200
        steady_vis_p50 = sorted(steady_vis_ms)[len(steady_vis_ms) // 2]
        steady_vis_p95 = _p95(steady_vis_ms)

        # 4. T148 已封口历史场次按需读索引冷重开耗时（换全新应用实例模拟重启冷开）
        sr0 = ds["sealed"][0]
        r_warm_s = client.get(f"/api/companion/rooms/{sr0['target_id']}/{sr0['room_id']}/summary")
        assert r_warm_s.status_code == 200
        app2 = create_app(cfg, runtime=TestRuntime(store))
        client2 = TestClient(app2)
        assert client2.get("/api/system").status_code == 200  # 预热 TestClient 端口与路由，仅测真实读索引冷重开耗时
        t_reopen = time.perf_counter()
        r_reopen = client2.get(f"/api/companion/rooms/{sr0['target_id']}/{sr0['room_id']}/summary")
        sealed_reopen_ms = (time.perf_counter() - t_reopen) * 1000.0
        assert r_reopen.status_code == 200
        assert r_reopen.json()["metrics"]["total_messages"] == r_warm_s.json()["metrics"]["total_messages"]

        rss_delta_mib = (proc.memory_info().rss - rss_before) / (1024 * 1024)
        tier = "HEAVY" if heavy else "FAST"
        print(
            f"\n[T145-{tier}] msgs={msg_n} visitors={vis_n} pk={pk_n} "
            f"summary_p95={_p95(latencies['summary']):.1f}ms pk_p95={_p95(latencies['pk']):.1f}ms "
            f"visitors_p95={_p95(latencies['visitors_weight']):.1f}ms "
            f"steady_vis_p50={steady_vis_p50:.1f}ms steady_vis_p95={steady_vis_p95:.1f}ms "
            f"sealed_reopen={sealed_reopen_ms:.1f}ms "
            f"messages_p95={_p95(latencies['messages']):.1f}ms "
            f"search_p95={_p95(latencies['search']):.1f}ms "
            f"fuzzy_p95={_p95(latencies['search_fuzzy']):.1f}ms "
            f"wb_commit_p95={_p95(commit_ms):.1f}ms rss_delta=+{rss_delta_mib:.1f}MiB"
        )
        assert not errors, f"并发压测出现异常: {errors[:5]}"

        p95_budget_ms = 650.0 if heavy else 300.0
        assert _p95(latencies["summary"]) < p95_budget_ms, f"summary P95={_p95(latencies['summary']):.1f}ms"
        assert _p95(latencies["pk"]) < p95_budget_ms, f"pk P95={_p95(latencies['pk']):.1f}ms"
        assert _p95(latencies["visitors_weight"]) < p95_budget_ms, f"visitors_weight P95={_p95(latencies['visitors_weight']):.1f}ms"
        assert steady_vis_p95 < 60.0, f"T149 稳态 visitors_weight P95 超限: {steady_vis_p95:.1f}ms"
        assert sealed_reopen_ms < 100.0, f"T148 封口读索引冷重开超限: {sealed_reopen_ms:.1f}ms"
        assert _p95(latencies["search"]) < 120.0, f"UID search P95={_p95(latencies['search']):.1f}ms"
        assert _p95(latencies["search_fuzzy"]) < (300.0 if heavy else 150.0), f"T150 fuzzy search P95={_p95(latencies['search_fuzzy']):.1f}ms"
        assert _p95(commit_ms) < 250.0, f"visitor workbook commit P95={_p95(commit_ms):.1f}ms"
        rss_limit_mib = 550.0 if heavy else 260.0
        assert rss_delta_mib < rss_limit_mib, f"RSS 增量超预算: +{rss_delta_mib:.1f} MiB"
    finally:
        store.close()


def test_t145_sqlite_zero_analyze_eqp_and_wal_guards(tmp_path: Path):
    """零 ANALYZE 冷库执行计划与 WAL 写放大守卫：覆盖主调度库、每主播年库与临时游客工作库。"""
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    try:
        ds = build_hot_room_dataset(
            store,
            data_dir,
            media_dir,
            message_count=2_000,
            visitor_count=1_000,
            pk_battles=2,
            pk_scores_per_battle=40,
            extra_sealed_rooms=1,
        )

        # 1. 主调度库（orchestrator.sqlite3，零 ANALYZE）核心索引计划核验
        def eqp(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> str:
            return " | ".join(str(row["detail"]) for row in conn.execute("EXPLAIN QUERY PLAN " + sql, params))

        with store.read_snapshot() as db:
            p_vol = eqp(db, "SELECT * FROM origin_stream_volumes WHERE target_id=? AND session_key=? AND state='failed'", ("a" * 32, "room:1"))
            assert "USING INDEX" in p_vol or "USING PRIMARY KEY" in p_vol, p_vol
            p_seg = eqp(db, "SELECT * FROM origin_stream_segments WHERE state='ready' AND volume_index IS NULL")
            assert "USING INDEX origin_pending" in p_seg, p_seg

        # 2. 每主播自然年观众库（user_version=2，零 ANALYZE）索引与覆盖索引核验
        sealed = ds["sealed"][0]
        year_db_path = data_dir / "visitor_index" / sealed["target_id"] / "visitors_2026.sqlite3"
        assert year_db_path.is_file()
        ydb = visitor_index.connect_year(year_db_path, readonly=True)
        try:
            assert ydb.execute("PRAGMA user_version").fetchone()[0] == 2
            p_uid = eqp(ydb, "SELECT id FROM person WHERE uid=?", (ds["sample_uid"],))
            assert "USING COVERING INDEX person_uid" in p_uid or "USING INDEX person_uid" in p_uid, p_uid
            p_sec = eqp(ydb, "SELECT id FROM person WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=?", (ds["sample_sec_uid"][-12:], ds["sample_sec_uid"]))
            assert "USING INDEX person_sec_suf" in p_sec, p_sec
            p_nick = eqp(ydb, "SELECT id FROM person INDEXED BY person_nick_lower WHERE nick_lower IS NOT NULL AND instr(nick_lower, ?) > 0", ("大哥",))
            assert "USING COVERING INDEX person_nick_lower" in p_nick, p_nick
            p_sa = eqp(ydb, "SELECT * FROM session_appearance WHERE session_id=? AND person_id=?", (1, 1))
            assert "USING INDEX sa_sess_person" in p_sa, p_sa
        finally:
            ydb.close()

        # 3. 播期临时游客工作库：零 ANALYZE 索引、pragma 护栏与退场零 WAL 清理
        wpath = visitors.book_path(data_dir, ds["live"]["token"])
        assert wpath.is_file()
        wdb = visitors.connect(wpath, readonly=False)
        try:
            assert wdb.execute("PRAGMA synchronous").fetchone()[0] == 0
            assert wdb.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 4000
            p_wuid = eqp(wdb, "SELECT * FROM visitor WHERE uid=? LIMIT 2", (ds["sample_uid"],))
            assert "USING INDEX by_uid" in p_wuid, p_wuid
            p_wsec = eqp(wdb, "SELECT * FROM visitor WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12)=? AND +sec_uid=? LIMIT 2", (ds["sample_sec_uid"][-12:], ds["sample_sec_uid"]))
            assert "USING INDEX by_sec" in p_wsec, p_wsec
            wal_file = wpath.with_name(wpath.name + "-wal")
            if wal_file.exists():
                assert wal_file.stat().st_size < 32 * 1024 * 1024
            wdb.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        finally:
            wdb.close()

        visitors.remove_book(wpath)
        assert not wpath.exists()
        assert not wpath.with_name(wpath.name + "-wal").exists()
        assert not wpath.with_name(wpath.name + "-shm").exists()
    finally:
        store.close()
