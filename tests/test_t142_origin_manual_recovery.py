"""T142 失败原始流分卷与未分卷源段的手动重试合卷、本机安全清理与百度网盘核验联动回归。"""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from test_baidu_deliveries import case
from test_origin_stream_delivery import add_raw, end, origin, publish, setup_case
from test_origin_stream_finalizer import media
from src.orchestrator import baidu_evidence as evidence
from src.orchestrator.api import install_api
from src.origin_stream.finalization import Finalization, recover
from src.origin_stream.volumes import _mark, reserve


def _make_client(c, *, host: str = "127.0.0.1") -> TestClient:
    app = FastAPI()
    install_api(app, c.runtime)
    return TestClient(app, base_url=f"http://{host}:8000", client=(host, 50000))


def _mark_volume_failed(c, seg_row, code: str = "media_invalid", detail: str = "音视频时钟复位不一致"):
    pk = reserve(c.store, c.key, [seg_row])
    _mark(c.store, pk, code, detail)
    c.manager._finish(c.key, origin(c)["epoch"])
    return pk[2]


@pytest.mark.asyncio
async def test_failed_volume_never_auto_deleted_retry_publishes_and_guards_permissions(case, media, monkeypatch):
    c = case
    setup_case(c, companion=False, auto=False, authorize=True)
    raw_path = add_raw(c, media, monkeypatch)
    end(c)
    seg = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw_path),))
    vol_index = _mark_volume_failed(c, seg)

    # 1. 重启恢复绝不自动删除失败源段。
    recover(c.store, c.key)
    assert raw_path.is_file()

    # 2. 任务详情正确暴露 can_retry / can_cleanup。
    local_client = _make_client(c, host="127.0.0.1")
    lan_client = _make_client(c, host="192.168.1.55")
    detail_resp = local_client.get("/api/tasks/detail", params={"target_id": c.target, "session_key": c.key[1]})
    assert detail_resp.status_code == 200
    orig_detail = detail_resp.json()["origin_detail"]
    assert orig_detail["failed_volumes"] == 1
    assert orig_detail["volumes"][0]["can_retry"] is True
    assert orig_detail["volumes"][0]["can_cleanup"] is True

    # 3. 局域网无权调用本机清理源段接口（403），源片安然无恙。
    lan_clean = lan_client.post(
        "/api/local/origin-stream/volumes/cleanup-sources",
        json={"target_id": c.target, "session_key": c.key[1], "volume_index": vol_index},
    )
    assert lan_clean.status_code == 403
    assert raw_path.is_file()

    # 4. 百度网盘正在准备或发单中时拒绝并发重试与清理（409）。
    with c.store.transaction() as db:
        db.execute(
            "UPDATE baidu_deliveries SET phase='prepared' WHERE target_id=? AND session_key=?",
            c.key,
        )
    busy_retry = lan_client.post(
        "/api/origin-stream/volumes/retry",
        json={"target_id": c.target, "session_key": c.key[1], "volume_index": vol_index},
    )
    assert busy_retry.status_code == 409
    assert busy_retry.json()["code"] == "baidu_delivery_busy"

    busy_clean = local_client.post(
        "/api/local/origin-stream/volumes/cleanup-sources",
        json={"target_id": c.target, "session_key": c.key[1], "volume_index": vol_index},
    )
    assert busy_clean.status_code == 409
    assert busy_clean.json()["code"] == "baidu_delivery_busy"

    # 5. 已发出的百度原单保持锁定不改写；局域网允许触发「重试合卷」并真正发布成片与清源。
    with c.store.transaction() as db:
        db.execute(
            "UPDATE baidu_deliveries SET phase='succeeded', request_key='frozen-req-1' WHERE target_id=? AND session_key=?",
            c.key,
        )
    retry_resp = lan_client.post(
        "/api/origin-stream/volumes/retry",
        json={"target_id": c.target, "session_key": c.key[1], "volume_index": vol_index},
    )
    assert retry_resp.status_code == 200
    assert retry_resp.json()["retried"] is True

    # 复用既有单写者 Finalization 完成真实合卷与发布。
    published_path = await publish(c)
    assert published_path.is_file()
    assert not raw_path.exists()
    sess_after = origin(c)
    assert sess_after["state"] == "finished"
    assert sess_after["permanent_error_code"] is None
    # 已冻结百度单不受影响。
    delivery_after = c.store.row("SELECT phase, request_key FROM baidu_deliveries WHERE target_id=? AND session_key=?", c.key)
    assert delivery_after["phase"] == "succeeded" and delivery_after["request_key"] == "frozen-req-1"


@pytest.mark.asyncio
async def test_local_cleanup_failed_volume_allows_baidu_inspect(case, media, monkeypatch):
    c = case
    setup_case(c, companion=False, auto=False, authorize=True)
    raw1 = add_raw(c, media, monkeypatch)
    raw2 = add_raw(c, media, monkeypatch)
    end(c)

    seg1 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw1),))
    seg2 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw2),))
    # 第 1 卷正常发布，第 2 卷标记失败留源。
    pk1 = reserve(c.store, c.key, [seg1])
    assert await Finalization(c.store).step(c.key, False)
    assert c.store.row("SELECT state FROM origin_stream_volumes WHERE volume_index=?", (pk1[2],))["state"] == "published"
    vol2 = _mark_volume_failed(c, seg2)
    assert raw2.is_file()

    local_client = _make_client(c, host="127.0.0.1")
    clean_resp = local_client.post(
        "/api/local/origin-stream/volumes/cleanup-sources",
        json={"target_id": c.target, "session_key": c.key[1], "volume_index": vol2},
    )
    assert clean_resp.status_code == 200
    assert clean_resp.json()["cleaned"] is True
    assert not raw2.exists()

    # 任务详情中 can_retry / can_cleanup 均为 False。
    detail = local_client.get("/api/tasks/detail", params={"target_id": c.target, "session_key": c.key[1]}).json()
    v2_item = next(v for v in detail["origin_detail"]["volumes"] if v["volume_index"] == vol2)
    assert v2_item["sources_cleaned"] is True
    assert v2_item["can_retry"] is False and v2_item["can_cleanup"] is False

    # 百度网盘核验跳过已人工清理的失败源段，正常纳入第 1 卷并记录人工清理提示。
    v1 = c.store.row("SELECT published_at FROM origin_stream_volumes WHERE volume_index=?", (pk1[2],))
    row = c.store.row("SELECT * FROM baidu_deliveries WHERE target_id=? AND session_key=?", c.key)
    proof = evidence.inspect(c.store, row, max(c.now, float(v1["published_at"]) + 10))
    assert list(proof["origin"].keys()) == ["001.mp4"]
    assert any("人工清理" in w for w in proof["warnings"])


@pytest.mark.asyncio
async def test_unvolumed_failed_segment_manual_retry_and_cleanup(case, media, monkeypatch):
    c = case
    setup_case(c, companion=False, auto=False, authorize=True)
    raw1 = add_raw(c, media, monkeypatch)
    raw2 = add_raw(c, media, monkeypatch)
    end(c)

    seg1 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw1),))
    seg2 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw2),))
    # seg1 与 seg2 均置为未分卷探测失败（模拟 probe 失败留源）。
    with c.store.transaction() as db:
        for seg in (seg1, seg2):
            db.execute(
                """UPDATE origin_stream_segments SET state='failed', error_detail='media_invalid: 探测失败'
                   WHERE target_id=? AND session_key=? AND run_seq=? AND part_seq=?""",
                (*c.key, seg["run_seq"], seg["part_seq"]),
            )
        db.execute(
            "UPDATE origin_stream_sessions SET state='finished', permanent_error_code='media_invalid' WHERE target_id=? AND session_key=?",
            c.key,
        )

    local_client = _make_client(c, host="127.0.0.1")
    detail = local_client.get("/api/tasks/detail", params={"target_id": c.target, "session_key": c.key[1]}).json()
    failed_segs = detail["origin_detail"]["failed_segments"]
    assert len(failed_segs) == 2
    assert all(s["can_retry"] and s["can_cleanup"] for s in failed_segs)

    # 1. 对 seg1 发起重试合卷 -> 成功发布 001.mp4。
    r_retry = local_client.post(
        "/api/origin-stream/segments/retry",
        json={"target_id": c.target, "session_key": c.key[1], "run_seq": seg1["run_seq"], "part_seq": seg1["part_seq"]},
    )
    assert r_retry.status_code == 200
    assert (await publish(c)).name == "001.mp4"
    assert not raw1.exists()

    # 2. 对 seg2 发起本机清理源段 -> 物理删盘，百度核验正常通过并仅保留提示。
    r_clean = local_client.post(
        "/api/local/origin-stream/segments/cleanup",
        json={"target_id": c.target, "session_key": c.key[1], "run_seq": seg2["run_seq"], "part_seq": seg2["part_seq"]},
    )
    assert r_clean.status_code == 200
    assert not raw2.exists()

    row = c.store.row("SELECT * FROM baidu_deliveries WHERE target_id=? AND session_key=?", c.key)
    proof = evidence.inspect(c.store, row, c.now + 120)
    assert list(proof["origin"].keys()) == ["001.mp4"]
    assert any("人工清理" in w for w in proof["warnings"])


@pytest.mark.asyncio
async def test_retry_earlier_failed_segment_after_later_volume_published_passes_baidu_inspect(case, media, monkeypatch):
    """seg1（早段）先未分卷失败、seg2（晚段）已发布为 001.mp4 后，再手动重试 seg1 发布为 002.mp4 不破坏百度核验。"""
    c = case
    setup_case(c, companion=False, auto=False, authorize=True)
    raw1 = add_raw(c, media, monkeypatch)
    raw2 = add_raw(c, media, monkeypatch)
    end(c)

    seg1 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw1),))
    seg2 = c.store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(raw2),))
    with c.store.transaction() as db:
        db.execute(
            """UPDATE origin_stream_segments SET state='failed', error_detail='media_invalid: 探测失败'
               WHERE target_id=? AND session_key=? AND run_seq=? AND part_seq=?""",
            (*c.key, seg1["run_seq"], seg1["part_seq"]),
        )
    # 先把后段 seg2 发布为 001.mp4
    pk1 = reserve(c.store, c.key, [seg2])
    assert await Finalization(c.store).step(c.key, False)
    c.manager._finish(c.key, origin(c)["epoch"])
    assert pk1[2] == 1

    # 再对早段 seg1 发起手动重试，发布为 002.mp4
    local_client = _make_client(c, host="127.0.0.1")
    r_retry = local_client.post(
        "/api/origin-stream/segments/retry",
        json={"target_id": c.target, "session_key": c.key[1], "run_seq": seg1["run_seq"], "part_seq": seg1["part_seq"]},
    )
    assert r_retry.status_code == 200
    v2_path = await publish(c)
    assert v2_path.name == "002.mp4"

    # 百度网盘核验应同时安全收录 001.mp4 与 002.mp4，不因卷号顺序误报跨坏段。
    v2 = c.store.row("SELECT published_at FROM origin_stream_volumes WHERE volume_index=2")
    row = c.store.row("SELECT * FROM baidu_deliveries WHERE target_id=? AND session_key=?", c.key)
    proof = evidence.inspect(c.store, row, max(c.now, float(v2["published_at"]) + 10))
    assert sorted(proof["origin"].keys()) == ["001.mp4", "002.mp4"]
