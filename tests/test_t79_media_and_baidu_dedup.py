"""T79 Step 6：media_queue 归档清理去重校验与 BaiduDeliveries 30 秒短窗复用测试。"""
from __future__ import annotations

from contextlib import closing
import json
from pathlib import Path

import pytest

from src.orchestrator import (
    baidu_deliveries,
    baidu_evidence as evidence,
    baidu_platform as platform,
    baidu_snapshots as snapshots,
    media_queue,
    recording_archive,
    segment_checks as checks,
)
from src.orchestrator.storage import Store
from test_baidu_deliveries import advance, case, record
from test_media_queue import sample, step
from test_session_deliveries import STARTED


def test_media_queue_publish_and_cleanup_deduplicate_checks_and_keep_identity_guard(tmp_path, valid_media, monkeypatch):
    db = tmp_path / "ledger.db"
    with closing(Store(db)) as store:
        _, job, _ = sample(store, tmp_path, valid_media, n=1, grace=0)
        assert step(store, job, 1, STARTED + 62)["phase"] == "validated"

        # 统计 publish() 中 source_path / publication_error / work_identity 调用次数
        counts = {"source_path": 0, "publication_error": 0, "proof_error": 0, "work_identity": 0}
        orig_source_path = media_queue.source_path
        orig_pub_err = checks.publication_error
        orig_proof_err = checks.proof_error
        orig_work_id = media_queue.work_identity

        def counted_source(row):
            counts["source_path"] += 1
            return orig_source_path(row)

        def counted_pub(db_conn, row):
            counts["publication_error"] += 1
            return orig_pub_err(db_conn, row)

        def counted_proof(db_conn, row, **kw):
            counts["proof_error"] += 1
            return orig_proof_err(db_conn, row, **kw)

        def counted_work_id(row):
            counts["work_identity"] += 1
            return orig_work_id(row)

        monkeypatch.setattr(media_queue, "source_path", counted_source)
        monkeypatch.setattr(checks, "publication_error", counted_pub)
        monkeypatch.setattr(checks, "proof_error", counted_proof)
        monkeypatch.setattr(media_queue, "work_identity", counted_work_id)

        # 1) publish() -> staged：健康文件就地零拷贝核验，source_path=1, publication_error=1, work_identity=0
        staged = step(store, job, 1, STARTED + 65)
        assert staged["phase"] == "staged"
        assert counts["source_path"] == 1
        assert counts["publication_error"] == 1
        assert counts["work_identity"] == 0

        # 2) cleanup(staged): 不再调用 proof_error，且保留暂存源片待收尾合卷
        counts.update(source_path=0, publication_error=0, proof_error=0, work_identity=0)
        cleaned = step(store, job, 1, STARTED + 66)
        assert cleaned["phase"] == "staged"
        assert Path(cleaned["source"]).is_file()
        assert counts["proof_error"] == 0
        assert counts["work_identity"] == 0

    # 3) simulator_volumes._clean_published() 若已发布正式文件身份被篡改，仍拒绝删除来源并记录异常
    from src.orchestrator import session_ledger, simulator_volumes
    case2_dir = tmp_path / "case2"
    case2_dir.mkdir(parents=True, exist_ok=True)
    with closing(Store(tmp_path / "ledger2.db")) as store2:
        _, job2, _ = sample(store2, case2_dir, valid_media, n=1, grace=0)
        assert step(store2, job2, 1, STARTED + 62)["phase"] == "validated"
        staged2 = step(store2, job2, 1, STARTED + 65)
        assert staged2["phase"] == "staged"
        src_file = Path(staged2["source"])
        key2 = (staged2["target_id"], staged2["session_key"])
        with store2.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',stop_reason='manual_stop',ended_at=? WHERE id=?", (STARTED + 66, job2))
            session_ledger.close_session(db, *key2, "manual_stop", now=STARTED + 66, merge_grace_sec=0)
        # 先发布但暂不执行清源，篡改正式成片后再执行 _try_cleanup 验证保护
        orig_clean = simulator_volumes._try_cleanup
        with monkeypatch.context() as mp:
            mp.setattr(simulator_volumes, "_try_cleanup", lambda *a, **k: None)
            mgr2 = simulator_volumes.SimulatorVolumeManager(store2, clock=lambda: STARTED + 67)
            mgr2.step_once()
        vol = store2.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key2)
        assert vol and vol["state"] == "published" and vol["sources_cleaned"] == 0
        Path(vol["file_path"]).write_bytes(b"tampered")
        orig_clean(store2, (*key2, 1), vol, STARTED + 68)
        vol_after = store2.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key2)
        assert vol_after["sources_cleaned"] == 0
        assert vol_after["error_code"] == "sources_cleanup_anomaly"
        assert src_file.is_file()

    # 4) publish() 遇到 AWAIT_IDENTITY 时，不得提前进入 staged 或写正式目录，且保持 phase='validated' 允许 mark-review
    case3_dir = tmp_path / "case3"
    case3_dir.mkdir(parents=True, exist_ok=True)
    with closing(Store(tmp_path / "ledger3.db")) as store3:
        _, job3, _ = sample(store3, case3_dir, valid_media, n=1, grace=0)
        assert step(store3, job3, 1, STARTED + 62)["phase"] == "validated"
        with monkeypatch.context() as mp:
            mp.setattr(checks, "publication_error", lambda db_conn, r: checks.AWAIT_IDENTITY)
            held_await = step(store3, job3, 1, STARTED + 65)
        assert held_await["phase"] == "validated"
        assert held_await["publish_path"] is None
        assert not list(case3_dir.rglob("001.mp4"))


@pytest.mark.asyncio
async def test_baidu_deliveries_30s_short_window_reuses_prepare_and_falls_back_on_expiry_or_change(case, valid_media, monkeypatch):
    c = case
    record(c, valid_media, include=True, capture_data=True, grace=0)

    inspect_calls = 0
    account_calls = 0
    verify_calls = 0
    orig_inspect = evidence.inspect
    orig_check_account = platform.check_account
    orig_verify = snapshots.verify

    def counted_inspect(*args, **kwargs):
        nonlocal inspect_calls
        inspect_calls += 1
        return orig_inspect(*args, **kwargs)

    async def counted_check_account(*args, **kwargs):
        nonlocal account_calls
        account_calls += 1
        return await orig_check_account(*args, **kwargs)

    def counted_verify(*args, **kwargs):
        nonlocal verify_calls
        verify_calls += 1
        return orig_verify(*args, **kwargs)

    monkeypatch.setattr(evidence, "inspect", counted_inspect)
    monkeypatch.setattr(platform, "check_account", counted_check_account)
    monkeypatch.setattr(snapshots, "verify", counted_verify)

    # 1) 正常短窗路径（prepare -> 5s 后 send）：账号检查与全盘 inspect 各只执行 1 次，且跳过二次全扫快照 verify
    await advance(c, "prepared")
    assert inspect_calls == 1 and account_calls == 1 and verify_calls == 0
    c.now += 5
    row = await advance(c, "tracking")
    assert inspect_calls == 1 and account_calls == 1 and verify_calls == 0
    assert len(c.sim.posts) == 1
    assert row["batch_id"] == c.sim.accepted["batch_id"]


@pytest.mark.asyncio
async def test_baidu_deliveries_short_window_falls_back_after_30s(case, valid_media, monkeypatch):
    c = case
    record(c, valid_media, include=False, capture_data=False, grace=0)

    inspect_calls = 0
    account_calls = 0
    verify_calls = 0
    orig_inspect = evidence.inspect
    orig_check_account = platform.check_account
    orig_verify = snapshots.verify

    def counted_inspect(*args, **kwargs):
        nonlocal inspect_calls
        inspect_calls += 1
        return orig_inspect(*args, **kwargs)

    async def counted_check_account(*args, **kwargs):
        nonlocal account_calls
        account_calls += 1
        return await orig_check_account(*args, **kwargs)

    def counted_verify(*args, **kwargs):
        nonlocal verify_calls
        verify_calls += 1
        return orig_verify(*args, **kwargs)

    monkeypatch.setattr(evidence, "inspect", counted_inspect)
    monkeypatch.setattr(platform, "check_account", counted_check_account)
    monkeypatch.setattr(snapshots, "verify", counted_verify)

    # 超 30 秒退回完整重验（prepare 1 次 + send 1 次 = 2 次，且执行完整 snapshots.verify）
    await advance(c, "prepared")
    assert inspect_calls == 1 and account_calls == 1 and verify_calls == 0
    c.now += 31
    await advance(c, "tracking")
    assert inspect_calls == 2 and account_calls == 2 and verify_calls == 1
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_baidu_deliveries_short_window_falls_back_on_restart_and_session_checks_bump(case, valid_media, monkeypatch):
    c = case
    record(c, valid_media, include=False, capture_data=False, grace=0)

    inspect_calls = 0
    account_calls = 0
    orig_inspect = evidence.inspect
    orig_check_account = platform.check_account

    def counted_inspect(*args, **kwargs):
        nonlocal inspect_calls
        inspect_calls += 1
        return orig_inspect(*args, **kwargs)

    async def counted_check_account(*args, **kwargs):
        nonlocal account_calls
        account_calls += 1
        return await orig_check_account(*args, **kwargs)

    monkeypatch.setattr(evidence, "inspect", counted_inspect)
    monkeypatch.setattr(platform, "check_account", counted_check_account)

    await advance(c, "prepared")
    assert inspect_calls == 1 and account_calls == 1
    # 模拟服务重启（全新 BaiduDeliveries 实例，内存缓存为空）+ session_checks 变更：退回完整重验
    c.cloud = baidu_deliveries.BaiduDeliveries(c.uploads, lambda: c.now)
    with c.store.transaction() as db:
        db.execute("UPDATE session_checks SET version=version+1 WHERE target_id=? AND session_key=?", c.key)
    c.now += 2
    await advance(c, "tracking")
    assert inspect_calls == 2 and account_calls == 2
    assert len(c.sim.posts) == 1
