"""T80：百度网盘录中即时生效、场次预览防翻转、短断复播承诺与待核对／原单保护测试。"""
from __future__ import annotations

import json
from pathlib import Path
import shutil

import pytest

from src.orchestrator import recording_archive, session_ledger
from test_baidu_deliveries import ACCOUNT, DEPLOYMENT, advance, case, local
from test_baidu_partial_backup import manifest_names, round_clips
from test_media_queue import step
from test_origin_stream_delivery import add_raw, configure, setup_case
from test_origin_stream_finalizer import media
from test_session_deliveries import STARTED, add_job, capture, emit, finish_worker, room


def _start_live_sim_clip(c, valid_media, stamp=STARTED):
    job = add_job(c.store, c.target, room(), stamp)
    directory = capture(c.store, job, c.root, first_media=stamp + 2)
    path = directory / "part_000001.mp4"
    shutil.copyfile(valid_media, path)
    fields = dict(segment_index=1, file_path=str(path), generation_id=1,
                  room_identity_status="verified", playback_started_at=stamp + 2)
    emit(c.store, job, "segment_started", stamp + 2, **fields)
    c.key = c.target, c.store.row("SELECT session_key FROM jobs WHERE id=?", (job,))["session_key"]
    return job, path, fields


def _finish_live_sim_clip(c, job, path, fields, ended):
    emit(c.store, job, "segment_handed_off", ended - 1, **fields,
         start_identity={"room_identity_status": "verified"}, interruption_reason=None,
         closed=True, source_identity=recording_archive.identity(path), is_final=True)
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET trusted_status='ended' WHERE id=?", (c.target,))
        db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
        session_ledger.close_session(db, *c.key, "anchor_offline", now=ended, merge_grace_sec=0)
    finish_worker(c.store, job, ended + 1)
    for dt in (2, 3, 5):
        row = step(c.store, job, 1, ended + dt)
    assert row["phase"] == "staged"
    from src.orchestrator import simulator_volumes
    mgr = simulator_volumes.SimulatorVolumeManager(c.store, clock=lambda: ended + 6)
    while mgr.step_once():
        pass
    c.folder = Path(c.store.row(
        "SELECT recording_directory FROM recording_sessions WHERE target_id=? AND session_key=?", c.key
    )["recording_directory"])
    c.now = ended + 10


def _baidu_post_body(settings_resp, *, enabled=True, parent="/回放", include_companion=False, include_origin_stream=True):
    body = dict(
        enabled=enabled,
        revision=settings_resp["revision"],
        preview=settings_resp["preview"],
    )
    if enabled:
        body.update(
            deployment=DEPLOYMENT,
            account_id=ACCOUNT["id"],
            remote_user_id=ACCOUNT["remote_user_id"],
            parent=parent,
            confirmed=True,
            include_companion=include_companion,
            include_origin_stream=include_origin_stream,
        )
    return body


@pytest.mark.asyncio
async def test_live_session_enable_edit_and_revive_before_offline(case, valid_media):
    c = case
    p = c.route + "/baidu-settings"
    job, path, fields = _start_live_sim_clip(c, valid_media, STARTED)
    assert c.row() is None
    assert c.store.row("SELECT authorized FROM baidu_session_freeze")["authorized"] == 0

    async with local(c) as client:
        info = (await client.get(p)).json()
        assert info["preview"]["session_key"] == c.key[1]
        assert info["preview"]["session_started"] is True
        assert info["preview"]["clip_count"] == 1
        assert info["preview"]["locked"] is False

        # 1) 录中首次开启 -> 立即为当前在录场次建单
        res1 = (await client.post(p, json=_baidu_post_body(info, parent="/目录A"))).raise_for_status().json()
        assert res1["enabled"] is True and res1["revision"] == 1
        assert c.row()["phase"] == "recording"
        assert json.loads(c.row()["binding"])["parent"] == "/目录A"
        assert c.store.row("SELECT authorized FROM baidu_session_freeze")["authorized"] == 1

        # 2) 录中修改父目录 -> 原地更新，不标 paused
        info2 = (await client.get(p)).json()
        assert info2["preview"]["delivery_phase"] == "recording"
        res2 = (await client.post(p, json=_baidu_post_body(info2, parent="/目录B"))).raise_for_status().json()
        assert res2["revision"] == 2
        assert c.row()["phase"] == "recording"
        assert json.loads(c.row()["binding"])["parent"] == "/目录B"

        # 3) 录中关闭 -> cancelled；下播前重新开启 -> 恢复 recording 并使用新目录
        info3 = (await client.get(p)).json()
        (await client.post(p, json=_baidu_post_body(info3, enabled=False))).raise_for_status()
        assert c.row()["phase"] == "cancelled"
        info4 = (await client.get(p)).json()
        assert info4["preview"]["delivery_phase"] == "cancelled" and info4["preview"]["locked"] is False
        (await client.post(p, json=_baidu_post_body(info4, parent="/目录C"))).raise_for_status()
        assert c.row()["phase"] == "recording"
        assert json.loads(c.row()["binding"])["parent"] == "/目录C"

    # 自然下播后按最新设置 /目录C 顺利交付一单
    _finish_live_sim_clip(c, job, path, fields, STARTED + 60)
    await advance(c, "prepared")
    await advance(c, "tracking")
    c.now += 30
    await advance(c, "succeeded")
    assert len(c.sim.posts) == 1
    assert json.loads(c.row()["binding"])["parent"] == "/目录C"


@pytest.mark.asyncio
async def test_ended_and_merge_window_sessions_are_never_retroactively_uploaded_and_preview_blocks_flip(case, valid_media):
    c = case
    p = c.route + "/baidu-settings"
    job, path, fields = _start_live_sim_clip(c, valid_media, STARTED)

    async with local(c) as client:
        # 直播中打开弹窗拿到 preview
        live_info = (await client.get(p)).json()
        assert live_info["preview"]["session_key"] == c.key[1]

        # 保存前主播刚好自然下播（进入 300 秒合场静默等待期）
        emit(c.store, job, "segment_handed_off", STARTED + 59, **fields,
             start_identity={"room_identity_status": "verified"}, interruption_reason=None,
             closed=True, source_identity=recording_archive.identity(path), is_final=True)
        with c.store.transaction() as db:
            db.execute("UPDATE targets SET trusted_status='ended' WHERE id=?", (c.target,))
            db.execute("UPDATE jobs SET stop_reason='anchor_offline' WHERE id=?", (job,))
            session_ledger.close_session(db, *c.key, "anchor_offline", now=STARTED + 60, merge_grace_sec=300)
        finish_worker(c.store, job, STARTED + 61)

        # 用旧的在播 preview 保存 -> 返回 409 baidu_preview_changed
        stale = await client.post(p, json=_baidu_post_body(live_info))
        assert stale.status_code == 409 and stale.json()["code"] == "baidu_preview_changed"
        assert c.row() is None

        # 刷新后在静默期保存开启 -> 明确无活跃场次，绝不补传已下播场次
        offline_info = (await client.get(p)).json()
        assert offline_info["preview"]["session_key"] is None
        (await client.post(p, json=_baidu_post_body(offline_info))).raise_for_status()
        assert c.row() is None
        assert c.store.row("SELECT authorized FROM baidu_session_freeze")["authorized"] == 0


@pytest.mark.asyncio
async def test_offline_gap_save_honors_next_session_promise_on_reopen_and_round2_same_params_activates(case, valid_media):
    c = case
    p = c.route + "/baidu-settings"
    # 第 1 轮直播期间未开百度网盘，自然下播
    round_clips(c, valid_media, STARTED, ["ok"])
    with c.store.transaction() as db:
        db.execute("UPDATE targets SET trusted_status='ended' WHERE id=?", (c.target,))
    assert c.row() is None

    async with local(c) as client:
        # 下播空档期开启网盘（弹窗告知将从下一场生效）
        gap_info = (await client.get(p)).json()
        assert gap_info["preview"]["session_key"] is None
        (await client.post(p, json=_baidu_post_body(gap_info, parent="/回放"))).raise_for_status()
        assert c.row() is None

        # 几分钟内同房号复播（第 2 轮开播）-> 严守承诺不自动补接本场，但复播历史已登记
        with c.store.transaction() as db:
            db.execute("UPDATE targets SET trusted_status='live' WHERE id=?", (c.target,))
            session_ledger.reopen(db, c.key, c.now + 10)
        assert c.row() is None
        assert c.store.row("SELECT COUNT(*) AS n FROM baidu_reopen_history")["n"] == 1

        # 第 2 轮在播中，用户改主意用完全相同的参数再次点击保存 -> 不被幂等早退吞掉，立即纳入本场
        job2, path2, fields2 = _start_live_sim_clip(c, valid_media, c.now + 12)

        r2_info = (await client.get(p)).json()
        assert r2_info["preview"]["session_key"] == c.key[1] and r2_info["preview"]["delivery_phase"] is None
        (await client.post(p, json=_baidu_post_body(r2_info, parent="/回放"))).raise_for_status()
        assert c.row()["phase"] == "recording"

    # 第 2 轮自然下播后，两轮录像完整合并上传成功，无复播历史次数不符错误
    _finish_live_sim_clip(c, job2, path2, fields2, c.now + 70)
    prepared = await advance(c, "prepared")
    assert manifest_names(prepared) == ["001.mp4", "002.mp4"]
    await advance(c, "tracking")
    c.now += 30
    await advance(c, "succeeded")
    assert len(c.sim.posts) == 1


@pytest.mark.asyncio
async def test_live_review_is_never_cleared_by_settings_edit(case, media, valid_media, monkeypatch):
    c = case
    p = c.route + "/baidu-settings"
    setup_case(c, auto=True, enabled=True, include=True, authorize=True)
    add_raw(c, media, monkeypatch)
    # 录中手停已选中的原始流 -> 本场转 review
    configure(c, False, now=STARTED + 5)
    assert c.row()["phase"] == "review"

    async with local(c) as client:
        info = (await client.get(p)).json()
        assert info["preview"]["session_key"] == c.key[1]
        assert info["preview"]["locked"] is True and info["preview"]["lock_reason"] == "review"
        # 哪怕取消勾选「包含原始流」，也不得自动洗白本场 review
        (await client.post(p, json=_baidu_post_body(info, parent="/新目录", include_origin_stream=False))).raise_for_status()
        assert c.row()["phase"] == "review"
        assert "手" in (c.row()["reason"] or "")

        # 关掉开关再重新开启，也不得把在录 review 洗白为 recording
        info_off = (await client.get(p)).json()
        assert info_off["preview"]["locked"] is True and info_off["preview"]["lock_reason"] == "review"
        (await client.post(p, json=_baidu_post_body(info_off, enabled=False))).raise_for_status()
        assert c.row()["phase"] == "review"
        info_re = (await client.get(p)).json()
        assert info_re["preview"]["locked"] is True and info_re["preview"]["lock_reason"] == "review"
        (await client.post(p, json=_baidu_post_body(info_re, parent="/再开", include_origin_stream=False))).raise_for_status()
        assert c.row()["phase"] == "review"
        assert "手" in (c.row()["reason"] or "")
