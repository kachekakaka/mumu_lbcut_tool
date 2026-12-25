"""T150：跨主播搜人两阶段 Top-K 延迟别名水合与封口批量入年库专项测试。"""

from __future__ import annotations

import json
from pathlib import Path
import time

from src.companion import visitor_index


def _write_visitors_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")


def test_t150_search_defers_alias_hydration_to_final_page_only(tmp_path, monkeypatch):
    """单字模糊检索跨 3 主播命中 900+ 人时，仅对最终分页 limit=15 人执行 person_alias IN 查询，且跨库改名曾用名准确。"""
    data_dir = tmp_path / "data"
    t0 = 1766500000.0

    # 3 个主播，每人 320 位昵称均带"星"字的观众，且每人都改过一次名（在 person_alias 产生真实曾用名）
    for s_idx in range(3):
        tid = f"anchor_{s_idx}"
        v1 = tmp_path / f"v_{s_idx}_1.jsonl"
        v2 = tmp_path / f"v_{s_idx}_2.jsonl"
        rows1 = []
        rows2 = []
        for i in range(320):
            uid = f"{s_idx + 1}0000{i:04d}"
            sec = f"MS4wLjABAAAA_t150_{s_idx}_{i:04d}"
            rows1.append({"uid": uid, "sec_uid": sec, "nickname": f"旧星_{s_idx}_{i}", "pay_grade_level": (i % 10) + 1})
            rows2.append({"uid": uid, "sec_uid": sec, "nickname": f"新星_{s_idx}_{i}", "pay_grade_level": (i % 10) + 2})
        # 额外加入一个跨两个主播都出场且改过名的 VIP 观众（在 anchor_0 叫"星河旧名"，在 anchor_1 叫"星河最新"）
        if s_idx == 0:
            rows2.append({"uid": "999888777", "sec_uid": "MS4wLjABAAAA_vip_999888777", "nickname": "星河旧名", "pay_grade_level": 40})
        if s_idx == 1:
            rows2.append({"uid": "999888777", "sec_uid": "MS4wLjABAAAA_vip_999888777", "nickname": "星河最新", "pay_grade_level": 45})

        _write_visitors_jsonl(v1, rows1)
        _write_visitors_jsonl(v2, rows2)
        visitor_index.ingest_session(
            data_dir,
            target_id=tid,
            room_id=f"r_{s_idx}_1",
            anchor_uid=f"a_{s_idx}",
            anchor_nickname=f"主播{s_idx}",
            session_started_at=t0 + s_idx * 100,
            visitor_generation=f"g{s_idx}1",
            visitors_path=v1,
        )
        visitor_index.ingest_session(
            data_dir,
            target_id=tid,
            room_id=f"r_{s_idx}_2",
            anchor_uid=f"a_{s_idx}",
            anchor_nickname=f"主播{s_idx}",
            session_started_at=t0 + 10000 + s_idx * 100,
            visitor_generation=f"g{s_idx}2",
            visitors_path=v2,
        )

    # 通过 monkeypatch 记录 person_alias IN 查询实际拉取的 person_id 数量
    orig_open = visitor_index.open_year_readonly
    alias_in_counts: list[int] = []

    class _TracingConn:
        def __init__(self, inner):
            self._inner = inner

        def execute(self, sql: str, params=()):
            if "FROM person_alias WHERE person_id IN" in sql:
                alias_in_counts.append(len(params))
            return self._inner.execute(sql, params)

        def __getattr__(self, name: str):
            return getattr(self._inner, name)

    from contextlib import contextmanager

    @contextmanager
    def _traced_open(db_path):
        with orig_open(db_path) as db:
            yield _TracingConn(db)

    monkeypatch.setattr(visitor_index, "open_year_readonly", _traced_open)

    # 1) 全站跨 3 主播模糊搜索单字"星"，共命中 961 人，分页 limit=15
    res = visitor_index.search_visitors(data_dir, q="星", limit=15, offset=0)
    assert res["total"] == 3 * 320 + 1
    assert len(res["items"]) == 15
    # 关键断言：person_alias IN 查询总人数不超过本页涉及的跨分片引用数（远小于总命中 961 人）
    assert sum(alias_in_counts) <= 30, f"预期只为本页 15 人查 person_alias，实际查了 {sum(alias_in_counts)} 人"
    for item in res["items"]:
        assert "_source_refs" not in item and "_alias_map" not in item
        assert len(item["aliases"]) >= 1

    # 2) 按跨主播旧名搜索 VIP，验证跨分库标量补全 + 最终别名合并准确
    alias_in_counts.clear()
    vip_res = visitor_index.search_visitors(data_dir, q="星河旧名", limit=10, offset=0)
    assert vip_res["total"] == 1
    vip = vip_res["items"][0]
    assert vip["uid"] == "999888777"
    assert vip["latest_nickname"] == "星河最新"
    assert "星河旧名" in vip["aliases"]
    assert vip["session_count"] == 2
    assert vip["pay_grade_level"] == 45
    assert sum(alias_in_counts) <= 2


def test_t150_batch_ingest_merges_conflicts_idempotency_and_scale(tmp_path):
    """验证批量 ingest_session 的跨键合并、冲突隔离、幂等覆写、外房 PK 及 6000 人入库速度。"""
    data_dir = tmp_path / "data"
    t0 = 1766500000.0

    # 场次 1：分别只有 uid 和只有 sec_uid 的两条独立人物，加上一个普通人
    s1 = tmp_path / "s1.jsonl"
    _write_visitors_jsonl(s1, [
        {"uid": "5001", "nickname": "合并甲旧名", "pay_grade_level": 10},
        {"sec_uid": "MS4wLjABAAAA_merge_5001", "nickname": "合并乙旧名", "pay_grade_level": 20},
        {"uid": "6001", "sec_uid": "MS4wLjABAAAA_conflict_A", "nickname": "原主6001", "pay_grade_level": 5},
    ])
    c1 = visitor_index.ingest_session(
        data_dir,
        target_id="t150",
        room_id="room_1",
        anchor_uid="100",
        anchor_nickname="主播150",
        session_started_at=t0,
        visitor_generation="g1",
        visitors_path=s1,
    )
    assert c1 == 3

    # 场次 2：双键同时出现触发老库双键合并（5001 + sec_merge_5001），同时触发 6001 跨场 sec_uid 冲突，并附带 5000 名新观众
    s2 = tmp_path / "s2.jsonl"
    rows2 = [
        {"uid": "5001", "sec_uid": "MS4wLjABAAAA_merge_5001", "nickname": "合并新名", "pay_grade_level": 35},
        # 同场内部先只有 sec_uid 后双键合并（新建人物间合并）
        {"sec_uid": "MS4wLjABAAAA_intra_7001", "nickname": "同场旧名", "pay_grade_level": 8},
        {"uid": "7001", "sec_uid": "MS4wLjABAAAA_intra_7001", "nickname": "同场新名", "pay_grade_level": 12},
        # 与 6001 冲突的 sec_uid（不得错并到 6001）
        {"uid": "6001", "sec_uid": "MS4wLjABAAAA_conflict_B", "nickname": "冲突人", "pay_grade_level": 99},
    ]
    for i in range(5000):
        rows2.append({
            "uid": f"8800{i:05d}",
            "sec_uid": f"MS4wLjABAAAA_bulk_{i:05d}",
            "nickname": f"大批量观众{i}",
            "pay_grade_level": (i % 20) + 1,
        })
    _write_visitors_jsonl(s2, rows2)

    t_start = time.perf_counter()
    c2 = visitor_index.ingest_session(
        data_dir,
        target_id="t150",
        room_id="room_2",
        anchor_uid="100",
        anchor_nickname="主播150",
        session_started_at=t0 + 3600,
        visitor_generation="g2",
        visitors_path=s2,
    )
    elapsed_ms = (time.perf_counter() - t_start) * 1000.0
    assert c2 == len(rows2)
    assert elapsed_ms < 5000.0, f"5000 人批量入库预期远低于 5s，实际 {elapsed_ms:.1f}ms"

    # 校验老库双键合并后：只剩 1 个 5001，session_count=2，aliases 含旧名，等级取最大 35
    r_merge = visitor_index.search_visitors(data_dir, q="uid:5001", target_id="t150")
    assert r_merge["total"] == 1
    p_merge = r_merge["items"][0]
    assert p_merge["sec_uid"] == "MS4wLjABAAAA_merge_5001"
    assert p_merge["latest_nickname"] == "合并新名"
    assert p_merge["session_count"] == 2
    assert p_merge["pay_grade_level"] == 35
    assert "合并甲旧名" in p_merge["aliases"] and "合并乙旧名" in p_merge["aliases"]

    # 校验同场内新建人物合并后：7001 只有 1 条 person，session_count=1，等级 12
    r_intra = visitor_index.search_visitors(data_dir, q="uid:7001", target_id="t150")
    assert r_intra["total"] == 1
    assert r_intra["items"][0]["sec_uid"] == "MS4wLjABAAAA_intra_7001"
    assert r_intra["items"][0]["session_count"] == 1
    assert r_intra["items"][0]["pay_grade_level"] == 12

    # 校验冲突未污染 6001（pay_grade 仍为 5，session_count 仍为 1）
    r_conf = visitor_index.search_visitors(data_dir, q="uid:6001", target_id="t150")
    assert r_conf["total"] == 1
    assert r_conf["items"][0]["pay_grade_level"] == 5
    assert r_conf["items"][0]["session_count"] == 1

    # 校验幂等重入 room_2：计数不翻倍、结果恒等
    c2_again = visitor_index.ingest_session(
        data_dir,
        target_id="t150",
        room_id="room_2",
        anchor_uid="100",
        anchor_nickname="主播150",
        session_started_at=t0 + 3600,
        visitor_generation="g2",
        visitors_path=s2,
    )
    assert c2_again == len(rows2)
    r_merge2 = visitor_index.search_visitors(data_dir, q="uid:5001", target_id="t150")
    assert r_merge2["items"][0]["session_count"] == 2
    r_bulk = visitor_index.search_visitors(data_dir, q="uid:880000123", target_id="t150")
    assert r_bulk["total"] == 1 and r_bulk["items"][0]["session_count"] == 1
