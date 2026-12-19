"""第 4 批：百度网盘伴随零复制直传、include_companion_raw 默认勾选、去 1 GiB/1000 上限与去防篡改测试。"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil

import pytest
import yaml

from src.companion.raw_archive import RAW_SUBDIR, RECORD_WS_FRAME, RawArchiveWriter
from src.orchestrator import baidu_evidence as evidence, baidu_ledger as ledger
from test_baidu_deliveries import BIND, advance, case, local, record
from test_session_deliveries import STARTED


@pytest.mark.asyncio
async def test_baidu_direct_zero_copy_includes_raw_by_default_and_respects_toggle(case, valid_media):
    """T82/百度直传：默认勾选 include_companion_raw，直接引用原路径，网盘交付目录零伴随副本复制。"""
    c = case
    record(c, valid_media, include=True, capture_data=True)
    # 写入真实按段只读原始报文到 伴随数据/raw/
    raw_writer = RawArchiveWriter(disk_floor_bytes=0)
    assert raw_writer.write_ws(c.archive, RECORD_WS_FRAME, b"raw-ws-frame-bytes", STARTED + 5)
    assert raw_writer.write_rank(
        c.archive,
        source="thousand",
        change_seq=1,
        capture_phase="live",
        observed_at=STARTED + 10,
        observed_at_bj="2026-12-19T10:00:10+08:00",
        raw_body=b'{"status_code":0,"data":{"stalls":[]}}',
    )
    raw_writer.close()

    # 默认设置未显式传 include_companion_raw 时也默认为 True
    assert ledger.includes_companion_raw(c.row()) is True

    row = await advance(c, "prepared")
    manifest_path = Path(json.loads(row["request"])["manifest_path"])
    snap_dir = manifest_path.parent
    # 交付目录只包含 upload.yaml，绝不再复制或硬链接 伴随数据/ 副本
    assert [p.name for p in snap_dir.iterdir()] == ["upload.yaml"]

    manifest = yaml.safe_load(manifest_path.read_bytes())
    assets = {a["id"]: a["path"] for a in manifest["assets"]["files"]}
    unit = manifest["upload_units"][0]
    rel_paths = [f["relative_path"] for f in unit["files"]]
    dir_paths = [d["relative_path"] for d in unit["directories"]]

    assert "伴随数据" in dir_paths
    assert "伴随数据/raw" in dir_paths
    assert "伴随数据/messages.jsonl" in rel_paths
    assert "伴随数据/raw/ws_001.bin.gz" in rel_paths
    assert "伴随数据/raw/rank_thousand_001.jsonl.gz" in rel_paths
    # 所有素材路径均直接指向场次目录下原文件，无 网盘交付/ 前缀
    assert all(not p.startswith("网盘交付/") for p in assets.values())
    assert set(assets.values()) == set(rel_paths)

    await advance(c, "tracking")
    c.now += 30
    done = await advance(c, "succeeded")
    assert done["phase"] == "succeeded"
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_baidu_can_disable_companion_raw_independently(case, valid_media):
    """通过本机 HTTP 接口关闭 include_companion_raw 后，保留结构化伴随、不上传 raw/。"""
    c = case
    record(c, valid_media, include=True, capture_data=True)
    raw_writer = RawArchiveWriter(disk_floor_bytes=0)
    assert raw_writer.write_ws(c.archive, RECORD_WS_FRAME, b"raw-ws-frame-bytes", STARTED + 5)
    raw_writer.close()

    # 重置设置改为 include_companion=True, include_companion_raw=False
    async with local(c) as client:
        cur = (await client.get(c.route + "/baidu-settings")).json()
        resp = await client.post(
            c.route + "/baidu-settings",
            json={
                "enabled": True,
                "revision": cur["revision"],
                "preview": cur["preview"],
                "deployment": cur["deployment"],
                "account_id": cur["accounts"][0]["id"],
                "remote_user_id": cur["accounts"][0]["remote_user_id"],
                "parent": "/回放",
                "confirmed": True,
                "include_companion": True,
                "include_companion_raw": False,
                "include_origin_stream": True,
            },
        )
        assert resp.status_code == 200
        assert resp.json()["saved"]["include_companion_raw"] is False

    # 将测试交付行更新为新的 binding 以验证准备阶段过滤 raw
    with c.store.transaction() as db:
        s = db.execute("SELECT revision,binding FROM baidu_settings WHERE target_id=?", (c.target,)).fetchone()
        db.execute(
            "UPDATE baidu_deliveries SET revision=?,binding=?,phase='waiting',due=?,work_id=NULL,request=NULL,proof=NULL WHERE target_id=?",
            (s["revision"], s["binding"], c.now, c.target),
        )
    row = await advance(c, "prepared")
    manifest = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    unit = manifest["upload_units"][0]
    rel_paths = [f["relative_path"] for f in unit["files"]]
    dir_paths = [d["relative_path"] for d in unit["directories"]]
    assert "伴随数据/messages.jsonl" in rel_paths
    assert "伴随数据/raw" not in dir_paths
    assert not any(p.startswith("伴随数据/raw/") for p in rel_paths)


@pytest.mark.asyncio
async def test_baidu_removes_1000_files_cap_and_anti_tamper_blocks(case, valid_media):
    """去掉 1 GiB / 1,000 文件硬限制及 inode/mtime 防篡改误拦截，超过 1,000 文件仍正常直传。"""
    c = case
    record(c, valid_media, include=True, capture_data=True)
    # 1) 改写 meta.json 与 messages.jsonl 的 inode/mtime（模拟替换或触碰），不应触发防篡改拦截
    meta_path = c.archive / "meta.json"
    tmp_copy = c.archive / ".meta_rewrite"
    shutil.copyfile(meta_path, tmp_copy)
    tmp_copy.replace(meta_path)
    os.utime(c.archive / "messages.jsonl", None)

    # 2) 在 伴随数据/raw/ 下放 1,005 个合法 .gz 文件，突破原 1,000 文件硬上限
    raw_dir = c.archive / RAW_SUBDIR
    raw_dir.mkdir(parents=True, exist_ok=True)
    for i in range(1, 1006):
        (raw_dir / f"ws_{i:04d}.bin.gz").write_bytes(b"gz")

    proof = evidence.inspect(c.store, c.row(), c.now)
    assert len(proof["raw_files"]) == 1005
    row = await advance(c, "prepared")
    assert row["phase"] == "prepared"
    manifest = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    assert len(manifest["upload_units"][0]["files"]) > 1005
