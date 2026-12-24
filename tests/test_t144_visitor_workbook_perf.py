"""T144 播期可重建临时游客工作库调优、跳过空 PK scores 行、批内去重与封口严格 fsync 测试。"""
from __future__ import annotations

import json
import os
from pathlib import Path

from src.companion import visitor_archive, visitors
from src.companion.archive_writer import CompanionArchiveWriter, PK_EVENTS_FILE


def test_visitor_workbook_pragmas_optimized_for_rebuildable_temp_store(tmp_path: Path):
    path = tmp_path / "companion_visitors" / ("b" * 32 + ".sqlite3")
    wdb = visitors.connect(path, readonly=False)
    try:
        assert wdb.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert wdb.execute("PRAGMA synchronous").fetchone()[0] == 0  # OFF
        assert wdb.execute("PRAGMA wal_autocheckpoint").fetchone()[0] == 4000
        assert wdb.execute("PRAGMA cache_size").fetchone()[0] == -8192
    finally:
        wdb.close()

    rdb = visitors.connect(path, readonly=True)
    try:
        assert rdb.execute("PRAGMA cache_size").fetchone()[0] == -2048
    finally:
        rdb.close()


def test_visitor_archive_skips_empty_pk_scores_coalesces_batch_and_fsyncs_seal(tmp_path: Path, monkeypatch):
    assert visitor_archive.BATCH_ROWS >= 2048
    assert visitor_archive.BATCH_BYTES >= 2 * 1024 * 1024

    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    sess_dir = media_dir / "热房主播" / "2026-12-25_0000_78001"
    writer = CompanionArchiveWriter(
        recording_root=media_dir,
        room_id="78001",
        session_key="room:78001",
        anchor_uid="500",
        web_rid="78001",
        nickname="热房主播",
        formal_session_dir=sess_dir,
        started_at=1766500000.0,
    )

    # 1. 同一批写入同一用户 50 条完全相同的发言 + 10 个新用户，验证批内合并大幅减少 SQLite observe 调用。
    msgs = []
    for i in range(50):
        msgs.append(
            {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": str(1000 + i),
                "room_id": "78001",
                "received_at": 1766500000.0 + i,
                "received_at_bj": "2026-12-25T00:00:01+08:00",
                "sender": {"uid": "700001", "nickname": "话痨观众", "pay_grade_level": 12},
                "recipient": None,
                "content": f"刷屏{i}",
                "detail": {},
            }
        )
    for j in range(10):
        msgs.append(
            {
                "schema_version": 1,
                "event_type": "chat",
                "method": "WebcastChatMessage",
                "message_id": str(2000 + j),
                "room_id": "78001",
                "received_at": 1766500100.0 + j,
                "received_at_bj": "2026-12-25T00:01:40+08:00",
                "sender": {"uid": str(700100 + j), "nickname": f"路人{j}"},
                "recipient": None,
                "content": "打卡",
                "detail": {},
            }
        )
    writer.append_messages(msgs)

    # 2. 写入 1,000 条无 contributors 的高频 PK scores 行 + 1 条含本房/外房贡献者的 contributors 行。
    pk_rows = []
    for k in range(1000):
        pk_rows.append(
            {
                "schema_version": 1,
                "received_at": 1766500200.0 + k * 0.5,
                "received_at_bj": "2026-12-25T00:03:20+08:00",
                "method": "WebcastLinkMicMethod",
                "message_id": f"s{k}",
                "pk": {
                    "kind": "scores",
                    "battle_id": "b1",
                    "channel_id": "c1",
                    "scores": [{"anchor_id": "500", "value": str(k * 10)}],
                    "contributors": [],
                },
            }
        )
    pk_rows.append(
        {
            "schema_version": 1,
            "received_at": 1766500800.0,
            "received_at_bj": "2026-12-25T00:13:20+08:00",
            "method": "WebcastLinkMicArmiesMethod",
            "message_id": "c_armies",
            "pk": {
                "kind": "contributors",
                "battle_id": "b1",
                "channel_id": "c1",
                "scores": [],
                "contributors": [
                    {
                        "anchor_id": "500",
                        "users": [{"uid": "799999", "nickname": "本房PK大哥", "value": "5000", "position": 1, "is_anonymous": False}],
                    },
                    {
                        "anchor_id": "600",
                        "users": [{"uid": "899999", "nickname": "外房PK大哥", "value": "8000", "position": 1, "is_anonymous": False}],
                    },
                ],
            },
        }
    )
    writer.append_pk_events(pk_rows)

    json_loads_calls = [0]
    orig_loads = visitor_archive.json.loads

    def spy_loads(raw, *args, **kwargs):
        json_loads_calls[0] += 1
        return orig_loads(raw, *args, **kwargs)

    observe_calls = [0]
    orig_observe = visitor_archive.observe

    def spy_observe(db, user, at, anchor):
        observe_calls[0] += 1
        return orig_observe(db, user, at, anchor)

    fsync_calls = [0]
    orig_fsync = os.fsync

    def spy_fsync(fd):
        fsync_calls[0] += 1
        return orig_fsync(fd)

    monkeypatch.setattr(visitor_archive.json, "loads", spy_loads)
    monkeypatch.setattr(visitor_archive, "observe", spy_observe)
    monkeypatch.setattr(os, "fsync", spy_fsync)

    token = "c" * 32
    state = visitor_archive.advance(writer.directory, data_dir, token, "500", "78001", final=True)
    assert state["visitors_sealed"] is True
    assert state["visitor_count"] == 12  # 1 话痨 + 10 路人 + 1 本房PK大哥（外房大哥不混入）
    # 1,000 条空 PK scores 行被零反序列化快速跳过，json.loads 仅处理 60 条消息 + 1 条贡献者 PK + 进度态（<< 1060）！
    assert json_loads_calls[0] <= 70
    # 同一用户 50 条重复观察批内去重为 1 次 SQLite observe（总共仅 12 次 observe 而非 61 次）！
    assert observe_calls[0] <= 15
    # 封口导出权威 visitors.jsonl 必须严格执行 fsync！
    assert fsync_calls[0] >= 1

    exported = [json.loads(line) for line in (writer.directory / visitors.VISITORS).read_text(encoding="utf-8").splitlines()]
    uids = {row["uid"] for row in exported}
    assert "700001" in uids and "799999" in uids and "899999" not in uids
