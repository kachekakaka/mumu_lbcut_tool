"""T79 Step 5：房间列表局部聚合与历史免扫盘、轻重读槽隔离、游客批量 IN 查询与增量缓存测试。"""
from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from src.companion.archive_writer import COMPANION_SUBDIR, MESSAGES_FILE, CompanionArchiveWriter
from src.companion.parser import ParsedRank
from src.companion import reader as reader_mod
from src.companion.reader import CompanionRoomReader
from src.companion.visitor_archive import advance
from src.companion.visitors import book_path, connect, observe, profile_for, profiles_for_batch
from src.orchestrator.storage import Store
from test_companion_rooms_api import _add_live_target, _msg


def _make_reader_env(tmp_path: Path):
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True, exist_ok=True)
    media_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "orchestrator.sqlite3")
    runtime = SimpleNamespace(
        store=store,
        config=SimpleNamespace(data_dir=data_dir, output_dir=media_dir),
    )
    reader = CompanionRoomReader(runtime)
    return store, data_dir, media_dir, reader


def test_list_rooms_skips_disk_stat_for_finished_rooms_and_aggregates_locally(tmp_path: Path, monkeypatch):
    store, _, media_dir, reader = _make_reader_env(tmp_path)
    try:
        t_hist = _add_live_target(store, "https://live.douyin.com/111", "111", "101", "历史主播", "7001", 1765400000.0, live=False)
        t_live = _add_live_target(store, "https://live.douyin.com/222", "222", "202", "在播主播", "7002", 1765400100.0, live=True)

        # 构造 12 个已结束且无收尾任务的历史房间
        for i in range(12):
            rid = f"80{i:02d}"
            fdir = media_dir / "历史主播" / f"2026-12-18_00{i:02d}_{rid}"
            w = CompanionArchiveWriter(
                recording_root=media_dir,
                room_id=rid,
                session_key=f"room:{rid}",
                anchor_uid="u1",
                web_rid="111",
                nickname="历史主播",
                formal_session_dir=fdir,
                started_at=1000.0 + i * 10,
            )
            w.append_messages([_msg("chat", 1001.0 + i * 10, uid="101", nick="甲", room_id=rid)])
            w.write_meta(state="finished", ended_at=1005.0 + i * 10)
            w.close()
            with store.transaction() as db:
                db.execute(
                    """INSERT INTO companion_sessions
                       (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                        message_count, thousand_changes, audience34_changes, gap_count, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (t_hist, f"room:{rid}", rid, "u1", "111", "finished", str(w.directory), 1, 2, 1, 0, 1005.0 + i * 10),
                )
                db.execute(
                    """INSERT OR IGNORE INTO recording_sessions
                       (target_id,session_key,room_id,anchor_uid,nickname,web_rid,started_at,status,recording_root)
                       VALUES(?,?,?,?,?,?,?,'only_record',?)""",
                    (t_hist, f"room:{rid}", rid, "u1", "历史主播", "111", 1000.0 + i, str(media_dir)),
                )
                db.execute(
                    "INSERT INTO jobs(id,target_id,session_key,room_id,status,recording_root,created_at,ended_at) VALUES(?,?,?,?,?,?,?,?)",
                    (f"job-{rid}", t_hist, f"room:{rid}", rid, "finished", str(media_dir), 1000.0 + i, 1005.0 + i),
                )
                db.execute(
                    """INSERT INTO segments(job_id,segment_index,session_index,volume_index,status,archive_state,
                       started_at,ended_at,duration_sec,created_at,updated_at)
                       VALUES(?,1,1,1,'finished','published',?,?,10.0,?,?)""",
                    (f"job-{rid}", 1000.0 + i, 1010.0 + i, 1000.0 + i, 1010.0 + i),
                )
                db.execute(
                    """INSERT INTO simulator_volumes
                       (target_id,session_key,volume_index,recording_root,anchor_uid,room_id,kind,
                        file_name,file_path,size_bytes,duration_sec,has_audio,source_manifest,source_count,
                        state,sources_cleaned,published_at,created_at,updated_at)
                       VALUES(?,?,1,?,?,?,'normal','001.mp4',?,1024,10.0,1,'[]',1,'published',1,?,?,?)""",
                    (t_hist, f"room:{rid}", str(media_dir), "u1", rid, str(fdir / "001.mp4"),
                     1010.0 + i, 1000.0 + i, 1010.0 + i),
                )

        # 构造 1 个正在直播的活动房间（使用 targets.session_key 确保被识别为在播场次）
        live_session_key = store.row("SELECT session_key FROM targets WHERE id=?", (t_live,))["session_key"]
        live_dir = media_dir / "在播主播" / "2026-12-18_0100_7002"
        w_live = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7002",
            session_key=live_session_key,
            anchor_uid="u2",
            web_rid="222",
            nickname="在播主播",
            formal_session_dir=live_dir,
            started_at=1100.0,
        )
        w_live.append_messages([_msg("chat", 1101.0, uid="201", nick="乙", room_id="7002")])
        w_live.write_meta(state="collecting")
        w_live.close()
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?)""",
                (t_live, live_session_key, "7002", "u2", "222", "collecting", str(w_live.directory), 1, 1105.0),
            )

        # 仅查历史主播列表（全是 finished 房间）：冷热两次调用都不应触碰房间目录 _file_stamp 或 is_dir
        stamp_calls = 0
        orig_file_stamp = reader_mod._file_stamp

        def counted_file_stamp(directory):
            nonlocal stamp_calls
            stamp_calls += 1
            return orig_file_stamp(directory)

        room_dir_stats = 0
        orig_stat = Path.stat

        def counted_stat(self, *args, **kwargs):
            nonlocal room_dir_stats
            if COMPANION_SUBDIR in self.parts:
                room_dir_stats += 1
            return orig_stat(self, *args, **kwargs)

        monkeypatch.setattr(reader_mod, "_file_stamp", counted_file_stamp)
        monkeypatch.setattr(Path, "stat", counted_stat)

        res1 = reader.list_rooms(target_id=t_hist, limit=50)
        res2 = reader.list_rooms(target_id=t_hist, limit=50)
        assert res1["total"] == 12 and res2["total"] == 12
        assert all(item["has_directory"] is True and item["segment_count"] == 1 and item["message_count"] == 1 for item in res2["items"])
        assert stamp_calls == 0
        assert room_dir_stats == 0

        # 查活动房间（live_only=True）仍实时读取磁盘最新状态
        res_live = reader.list_rooms(live_only=True, limit=50)
        assert res_live["total"] == 1
        assert res_live["items"][0]["room_id"] == "7002"
        assert res_live["items"][0]["is_live"] is True
        assert res_live["items"][0]["has_directory"] is True
        assert room_dir_stats > 0
    finally:
        store.close()


def test_heavy_keyword_search_does_not_block_light_room_queries(tmp_path: Path, monkeypatch):
    store, _, media_dir, reader = _make_reader_env(tmp_path)
    try:
        t1 = _add_live_target(store, "https://live.douyin.com/111", "111", "u1", "主播A", "7001", 1000.0, live=False)
        t2 = _add_live_target(store, "https://live.douyin.com/222", "222", "u2", "主播B", "7002", 1000.0, live=False)
        for tid, rid, uid, nick in ((t1, "7001", "u1", "主播A"), (t2, "7002", "u2", "主播B")):
            fdir = media_dir / nick / f"2026-12-18_0001_{rid}"
            w = CompanionArchiveWriter(
                recording_root=media_dir,
                room_id=rid,
                session_key=f"room:{rid}",
                anchor_uid=uid,
                web_rid=rid,
                nickname=nick,
                formal_session_dir=fdir,
                started_at=1000.0,
            )
            w.append_messages([_msg("chat", 1001.0, uid="101", nick="甲", content="关键词测试", room_id=rid)])
            w.write_meta(state="finished", ended_at=1010.0)
            w.close()
            with store.transaction() as db:
                db.execute(
                    "INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,directory,message_count,updated_at) VALUES(?,?,?,?,?,?,?,?)",
                    (tid, f"room:{rid}", rid, uid, "finished", str(w.directory), 1, 1010.0),
                )

        # 确认存在独立的轻/重读槽且容量分别为 4 和 1
        assert hasattr(reader, "_light_readers") and hasattr(reader, "_heavy_readers")
        assert reader._light_readers._value == 4
        assert reader._heavy_readers._value == 1

        entered_heavy = threading.Event()
        release_heavy = threading.Event()
        orig_search = reader_mod._ParsedRoomCache._search

        def slow_search(self, *args, **kwargs):
            entered_heavy.set()
            release_heavy.wait(5.0)
            return orig_search(self, *args, **kwargs)

        monkeypatch.setattr(reader_mod._ParsedRoomCache, "_search", slow_search)

        heavy_err = []
        heavy_thread = threading.Thread(
            target=lambda: heavy_err.append(reader.get_messages(t1, "7001", q="关键词")),
            daemon=True,
        )
        heavy_thread.start()
        assert entered_heavy.wait(3.0), "重搜索未进入 _search"

        # 重槽被占满期间，4 个轻查询并发仍可立即完成不被阻塞
        light_results = {}

        def run_light(name, fn):
            light_results[name] = fn()

        threads = [
            threading.Thread(target=run_light, args=("summary", lambda: reader.get_summary(t2, "7002"))),
            threading.Thread(target=run_light, args=("messages", lambda: reader.get_messages(t2, "7002"))),
            threading.Thread(target=run_light, args=("ranks", lambda: reader.get_ranks(t2, "7002", "thousand"))),
            threading.Thread(target=run_light, args=("visitors", lambda: reader.get_visitors(t2, "7002"))),
        ]
        t0 = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=2.0)
            assert not th.is_alive(), "轻查询被重搜索阻塞"
        elapsed = time.perf_counter() - t0
        assert elapsed < 1.5
        assert light_results["summary"]["metrics"]["chat_count"] == 1
        assert light_results["messages"]["total"] == 1

        release_heavy.set()
        heavy_thread.join(timeout=3.0)
        assert heavy_err and heavy_err[0]["total"] == 1
    finally:
        store.close()


def test_profiles_for_batch_matches_profile_for_and_incremental_cache_retained(tmp_path: Path):
    # 1) 验证 profiles_for_batch 与 profile_for 在所有边界场景 100% 等价
    db_path = tmp_path / "visitors_equiv.sqlite3"
    with closing(connect(db_path)) as db:
        with db:
            observe(db, dict(uid="100", sec_uid="sec_long_suffix_000100", webcast_uid="wuid_long_000100", nickname="张三", pay_grade_level=30), 10, "9001")
            observe(db, dict(uid="100", fans_club_level=12), 11, "9001")
            observe(db, dict(uid="200", sec_uid="sec_long_suffix_000200", webcast_uid="wuid_shared_999999", nickname="李四"), 12, "9001")
            observe(db, dict(uid="300", sec_uid="sec_long_suffix_000300", webcast_uid="wuid_shared_999999", nickname="王五"), 13, "9001")
            # 制造 uid/sec 冲突
            observe(db, dict(uid="400", sec_uid="sec_long_suffix_000400", nickname="甲冲突"), 14, "9001")
            observe(db, dict(uid="400", sec_uid="sec_long_suffix_000401", nickname="乙冲突"), 15, "9001")
            # 只有 sec_uid 没有 uid
            observe(db, dict(sec_uid="sec_only_suffix_000500", webcast_uid="wuid_only_000500", nickname="纯Sec"), 16, "9001")

        probes = [
            {"uid": "100"},
            {"sec_uid": "sec_long_suffix_000100"},
            {"webcast_uid": "wuid_long_000100"},
            {"uid": "100", "sec_uid": "sec_long_suffix_000100"},
            {"uid": "100", "sec_uid": "sec_mismatch_000999"},
            {"webcast_uid": "wuid_shared_999999"},
            {"uid": "200", "webcast_uid": "wuid_shared_999999"},
            {"uid": "400"},
            {"sec_uid": "sec_only_suffix_000500"},
            {"webcast_uid": "wuid_only_000500"},
            {"uid": "99999999"},
            {"uid": "111111", "sec_uid": None, "webcast_uid": None},
            {},
        ]
        expected = [profile_for(db, p) for p in probes]
        actual = profiles_for_batch(db, probes)
        assert actual == expected

        # 验证批量 sec_uid / webcast_uid 查询走索引而非全表 SCAN
        plan_sec = " | ".join(
            r[3] for r in db.execute(
                "EXPLAIN QUERY PLAN SELECT * FROM visitor WHERE sec_uid IS NOT NULL AND substr(sec_uid,-12) IN (?,?)",
                ("suffix_000100"[-12:], "suffix_000200"[-12:]),
            ).fetchall()
        )
        assert "by_sec" in plan_sec and "SCAN visitor" not in plan_sec

    # 2) 验证 Reader 增量推进（同 visitor_generation）保留已缓存正向资料，且批量查询减少逐条调用
    store, data_dir, media_dir, reader = _make_reader_env(tmp_path / "env")
    try:
        tid = _add_live_target(store, "https://live.douyin.com/333", "333", "u3", "主播C", "7003", 1000.0, live=True)
        fdir = media_dir / "主播C" / "2026-12-18_0001_7003"
        w = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7003",
            session_key="room:7003",
            anchor_uid="u3",
            web_rid="333",
            nickname="主播C",
            formal_session_dir=fdir,
            started_at=1000.0,
        )
        token = "c" * 32
        w.append_messages([_msg("chat", 1001.0 + i, uid=str(500 + i), nick=f"观众{i}", room_id="7003") for i in range(10)])
        w.extra_meta.update(advance(w.directory, data_dir, token, "u3", "7003", final=False))
        w.write_meta(state="collecting")
        with store.transaction() as db:
            db.execute(
                "INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,directory,message_count,updated_at) VALUES(?,?,?,?,?,?,?,?)",
                (tid, "room:7003", "7003", "u3", "collecting", str(w.directory), 10, 1015.0),
            )

        # 1) 稳态轮询（同 profile_version）：复用 entry.profiles，不重复查询游客库
        res1 = reader.get_messages(tid, "7003", limit=20)
        assert res1["total"] == 10
        entry = reader._cache[(tid, "7003")]
        assert len(entry.profiles) == 10

        # 2) 同代次推进 visitor_sources 且老用户补齐新昵称/等级：失效旧缓存并经批量 IN 一次刷新，确保实名与冲突即时可见
        msg_upgrade = _msg("chat", 1020.0, uid="500", nick="全新实名", room_id="7003")
        msg_upgrade["sender"]["pay_grade_level"] = 45
        w.append_messages([msg_upgrade, _msg("chat", 1021.0, uid="600", nick="新观众", room_id="7003")])
        w.extra_meta.update(advance(w.directory, data_dir, token, "u3", "7003", final=False))
        w.write_meta(state="collecting")
        w.close()

        res2 = reader.get_messages(tid, "7003", limit=20)
        assert res2["total"] == 12
        item_500 = next(m for m in res2["items"] if m["sender"]["uid"] == "500")
        assert item_500["sender"]["nickname"] == "全新实名"
        assert item_500["sender"]["pay_grade_level"] == 45
        assert ("600", None, None) in entry.profiles
        assert entry.reserved == entry.size()

        # 3) 验证无变化榜单跳过 latest.json 重写时，reader.get_ranks() 仍从 meta.json 取最新检查时间
        w_rank = CompanionArchiveWriter(
            recording_root=media_dir,
            room_id="7003",
            session_key="room:7003",
            anchor_uid="u3",
            web_rid="333",
            nickname="主播C",
            formal_session_dir=fdir,
            started_at=1000.0,
        )
        entries = [{"rank": "1", "uid": "500", "nickname": "全新实名", "score": "1000"}]
        w_rank.record_rank(ParsedRank("thousand", 1030.0, "2026-12-18T10:00:30+08:00", "live", entries))
        w_rank.record_rank(ParsedRank("thousand", 1090.0, "2026-12-18T10:01:30+08:00", "live", entries))
        w_rank.write_meta(state="collecting")
        w_rank.close()
        rank_res = reader.get_ranks(tid, "7003", "thousand")
        assert rank_res["latest_checked_at"] == 1090.0
        assert rank_res["latest_changed_at"] == 1030.0
    finally:
        store.close()
