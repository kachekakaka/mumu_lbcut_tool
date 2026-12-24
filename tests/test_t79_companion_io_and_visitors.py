"""T79 Step 3 & Step 4：伴随长句柄微合批、无变化榜单跳重写、游客工作库 WAL/256MiB 与坏行阈值封口测试。"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from src.companion.archive_writer import (
    AUDIENCE34_LATEST_FILE,
    COMPANION_SUBDIR,
    MESSAGES_FILE,
    META_FILE,
    THOUSAND_HISTORY_FILE,
    THOUSAND_LATEST_FILE,
    CompanionArchiveWriter,
)
from src.companion.parser import ParsedRank, format_bj_iso
from src.companion import visitor_archive
from src.companion.visitors import VISITORS, connect as connect_visitors
from src.orchestrator import baidu_evidence


def _make_writer(tmp_path: Path):
    rec_root = tmp_path / "recordings"
    session_dir = rec_root / "主播甲" / "2026-12-18_0001_70001"
    session_dir.mkdir(parents=True, exist_ok=True)
    return CompanionArchiveWriter(
        recording_root=rec_root,
        room_id="70001",
        session_key="room:70001",
        anchor_uid="80001",
        web_rid="10001",
        nickname="主播甲",
        formal_session_dir=session_dir,
        started_at=1000.0,
    ), rec_root, session_dir / COMPANION_SUBDIR


def test_messages_long_handle_reuses_single_open_and_stays_immediately_visible(tmp_path, monkeypatch):
    writer, _, comp_dir = _make_writer(tmp_path)

    orig_open = Path.open
    open_count = 0

    def counted_open(self, mode="r", *args, **kwargs):
        nonlocal open_count
        if self.name == MESSAGES_FILE and ("a" in mode or "w" in mode):
            open_count += 1
        return orig_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", counted_open)
    try:
        # 50 帧连续写入：只打开 1 次长句柄，且写后立即进 OS 页缓存供读者与崩溃恢复可见
        for i in range(50):
            writer.append_messages([{"event_type": "chat", "room_id": "70001", "received_at": 1000.0 + i, "content": f"m{i}"}])
        assert open_count == 1
        assert writer.message_count == 50
        lines = (comp_dir / MESSAGES_FILE).read_text(encoding="utf-8").splitlines()
        assert len(lines) == 50

        # 关闭后再次追加可平滑重建句柄，不丢数据
        writer.close()
        writer.append_messages([{"event_type": "chat", "room_id": "70001", "received_at": 1051.0, "content": "m50"}])
        assert open_count == 2
        lines = (comp_dir / MESSAGES_FILE).read_text(encoding="utf-8").splitlines()
        assert len(lines) == 51
    finally:
        writer.close()


def test_unchanged_rank_skips_latest_fsync_and_flushes_on_finalize_and_restart(tmp_path, monkeypatch):
    writer, rec_root, comp_dir = _make_writer(tmp_path)
    orig_fsync = os.fsync
    fsync_calls = 0

    def counted_fsync(fd):
        nonlocal fsync_calls
        fsync_calls += 1
        return orig_fsync(fd)

    monkeypatch.setattr(os, "fsync", counted_fsync)
    try:
        entries = [{"rank": "1", "uid": "1001", "nickname": "大哥A", "score": "5000"}]
        # 第 1 次必须落盘 latest.json + history.jsonl；T137 播期 latest.json 免 fsync 仅封口刷盘
        assert writer.record_rank(ParsedRank("thousand", 1010.0, format_bj_iso(1010.0), "live", entries)) is True
        assert fsync_calls == 0
        assert (comp_dir / THOUSAND_LATEST_FILE).is_file()
        assert (comp_dir / THOUSAND_HISTORY_FILE).is_file()

        # 连续 10 次内容完全未变：0 次额外 fsync，内存检查次数与时间正常递增
        for i in range(1, 11):
            ts = 1010.0 + i * 15
            assert writer.record_rank(ParsedRank("thousand", ts, format_bj_iso(ts), "live", entries)) is False
        assert fsync_calls == 0
        assert writer.thousand_checks == 11
        assert writer.thousand_updated_at == 1160.0

        # 期间写 meta.json 保留最新检查时间，重启后不回退
        writer.write_meta(state="collecting")
        restarted = CompanionArchiveWriter(
            recording_root=rec_root,
            room_id="70001",
            session_key="room:70001",
            anchor_uid="80001",
            web_rid="10001",
            nickname="主播甲",
            formal_session_dir=comp_dir.parent,
        )
        assert restarted.thousand_updated_at == 1160.0
        restarted.close()

        # 场次封口 write_meta(state="finished") 时把脏的 latest.json 刷齐到磁盘
        fsync_before_seal = fsync_calls
        writer.write_meta(state="finished", ended_at=1200.0)
        assert fsync_calls >= fsync_before_seal + 2  # latest.json + meta.json
        latest = json.loads((comp_dir / THOUSAND_LATEST_FILE).read_text(encoding="utf-8"))
        assert latest["last_checked_at"] == 1160.0
        assert latest["last_changed_at"] == 1010.0
    finally:
        writer.close()


def test_visitor_db_uses_wal_and_256mib_cap(tmp_path):
    db_path = tmp_path / "v.sqlite3"
    db = connect_visitors(db_path)
    ro = None
    try:
        assert db.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert db.execute("PRAGMA max_page_count").fetchone()[0] == 65536
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 0  # OFF（T144：播期临时工作库，丢弃可全量重算）
        assert db.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 4000
        assert db.execute("PRAGMA cache_size").fetchone()[0] == -8192
        # WAL 模式下写事务进行中，只读连接可并发读取不阻塞
        db.execute("BEGIN IMMEDIATE")
        db.execute("INSERT OR REPLACE INTO progress VALUES(1, '{}')")
        ro = connect_visitors(db_path, readonly=True)
        assert ro.execute("SELECT count(*) FROM visitor").fetchone()[0] == 0
        db.commit()
    finally:
        if ro is not None:
            ro.close()
        db.close()


def test_visitor_archive_invalid_rows_threshold_partial_tail_and_baidu_warning(tmp_path):
    rec_root = tmp_path / "recordings"
    data_dir = tmp_path / "data"
    comp_dir = rec_root / "主播甲" / "2026-12-18_0001_70001" / COMPANION_SUBDIR
    comp_dir.mkdir(parents=True, exist_ok=True)
    token = "a" * 32

    # 1) 阈值内：10 条正常消息 + 2 条损坏行 + 1 条断电半截尾行（共 3 条 <= 5），允许带告警正常封口
    lines = [
        json.dumps({"event_type": "chat", "room_id": "70001", "received_at": 1000.0 + i, "sender": {"uid": str(100 + i), "nickname": f"u{i}"}}) + "\n"
        for i in range(10)
    ]
    lines.append("{corrupt json line 1\n")
    lines.append("not-a-dict\n")
    raw = "".join(lines) + '{"event_type":"chat","room_id":"70001","content":"truncated_tail'  # 无换行半截尾行
    (comp_dir / MESSAGES_FILE).write_bytes(raw.encode("utf-8"))

    info = visitor_archive.advance(comp_dir, data_dir, token, "80001", "70001", final=True)
    assert info["visitors_sealed"] is True
    assert info["visitor_incomplete"] is False
    assert info["invalid_rows"] == 3
    assert info["visitor_count"] == 10
    assert (comp_dir / VISITORS).is_file()

    # 核实 baidu_evidence._capture 遇到 meta["invalid_rows"] > 0 时追加清晰提示而非报错
    meta = {
        "anchor_uid": "80001",
        "room_id": "70001",
        "session_key": "room:70001",
        "visitor_generation": token,
        "state": "finished",
        "started_at": 990.0,
        "ended_at": 1100.0,
        "capture_end_reason": "anchor_offline",
        "gaps": [],
        "invalid_rows": 3,
    }
    comp_row = {
        "anchor_uid": "80001",
        "room_id": "70001",
        "session_key": "room:70001",
        "visitor_generation": token,
        "state": "finished",
        "updated_at": 1105.0,
        "gap_count": 0,
        "last_error_code": None,
        "stopped_at": None,
    }
    session_info = {
        "companion": comp_row,
        "started": 990.0,
        "ended": 1090.0,
        "rounds": [{"start": 990.0, "ended": 1090.0, "queued": None, "usable": True}],
        "history": [],
        "origin": None,
    }
    warnings = baidu_evidence._capture(session_info, meta)
    assert any("跳过 3 条无效" in w for w in warnings), warnings

    # 2) 超过阈值（10 条正常 + 6 条损坏 > 5 且占比 > 0.1%）：仍拒绝封口报错
    comp_dir2 = rec_root / "主播甲" / "2026-12-18_0002_70002" / COMPANION_SUBDIR
    comp_dir2.mkdir(parents=True, exist_ok=True)
    bad_lines = [
        json.dumps({"event_type": "chat", "room_id": "70002", "received_at": 1000.0 + i, "sender": {"uid": str(200 + i), "nickname": f"v{i}"}}) + "\n"
        for i in range(10)
    ] + ["{bad}\n"] * 6
    (comp_dir2 / MESSAGES_FILE).write_text("".join(bad_lines), encoding="utf-8")
    with pytest.raises(ValueError, match="无效行"):
        visitor_archive.advance(comp_dir2, data_dir, "b" * 32, "80001", "70002", final=True)

    # 3) 比例阈值边界：< 0.1%（6 / 6506）允许封口，>= 0.1%（6 / 6000）拒绝
    assert visitor_archive.invalid_rows_allowed(6, 6500) is True
    assert visitor_archive.invalid_rows_allowed(6, 5994) is False
    comp_dir3 = rec_root / "主播甲" / "2026-12-18_0003_70003" / COMPANION_SUBDIR
    comp_dir3.mkdir(parents=True, exist_ok=True)
    large_lines = [
        json.dumps({"event_type": "chat", "room_id": "70003", "received_at": 1000.0 + i, "sender": {"uid": str(1000 + (i % 50)), "nickname": f"u{i % 50}"}}) + "\n"
        for i in range(6100)
    ] + ["{corrupt}\n"] * 6
    (comp_dir3 / MESSAGES_FILE).write_text("".join(large_lines), encoding="utf-8")
    info3 = visitor_archive.advance(comp_dir3, data_dir, "c" * 32, "80001", "70003", final=True)
    assert info3["visitors_sealed"] is True and info3["invalid_rows"] == 6 and info3["visitor_incomplete"] is False
