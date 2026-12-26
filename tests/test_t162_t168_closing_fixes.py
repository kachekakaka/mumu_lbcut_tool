"""T162～T168 收口修复四高层接缝自动化验收测试。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing
import json
from pathlib import Path
import shutil
import threading
import time
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import httpx
import pytest
import yaml

from src.companion.archive_writer import COMPANION_SUBDIR, MESSAGES_FILE, CompanionArchiveWriter
from src.companion.http_context import shared_context
from src.companion.protocol import DefaultCompanionTransport, PreparedRequest
from src.companion.reader import (
    COMBO_COMPACT_AGE_SEC,
    MAX_SEEN_MSG_IDS,
    CompanionRoomReader,
)
from src.mvp.mumu_client import (
    InstanceProcessMetrics,
    PRELAUNCH_REBOOT_MEMORY_BYTES,
    PRELAUNCH_REBOOT_UPTIME_SEC,
    _cmdline_matches_vmindex,
)
from src.mvp.room_resolver import ResolvedRoom, RoomResolver, RoomStatus
from src.orchestrator import baidu_evidence, baidu_ledger, recording_archive, session_ledger
from src.orchestrator.models import WorkerLaunchSpec
from src.orchestrator.storage import Store
from src.orchestrator.upload_manifest import baidu_manifest, baidu_remote_directory
from src.origin_stream.recorder import MediaHTTP
from src.worker.cli import build_arg_parser
from src.worker.continuous_session import ContinuousSession
from src.worker.controller import EXIT_PREFLIGHT_STALL, WorkerConfig
from src.worker.room_locator import LandingResult, RoomEvidence
from src.worker.identity_verifier import IdentityStatus
from test_baidu_deliveries import (
    BIND,
    STARTED,
    advance,
    case,
    record,
    room as baidu_room,
)
from test_companion_rooms_api import _add_live_target, _msg
from test_continuous_and_overlay import _make_surface_session, _poll_until_done
from test_session_deliveries import add_job, capture, emit, finish_clip, finish_worker, start_clip
from test_t154_t155_worker_reboot_and_scheduler_isolation import _make_scheduled_worker
from test_t78_binding_priority import live_room, make_env, ticks


@pytest.fixture(autouse=True)
def _isolate_locks(tmp_path, monkeypatch):
    monkeypatch.setenv("MUMU_LBCUT_INSTANCE_LOCK_DIR", str(tmp_path / "instance-locks"))


# =============================================================================
# 接缝四（T162）：MediaHTTP 与伴随 WS 复用全局共享 SSL 证书上下文
# =============================================================================


@pytest.mark.asyncio
async def test_t162_media_http_and_companion_ws_share_ssl_context(monkeypatch):
    created_transports: list[dict] = []

    class FakeAsyncHTTPTransport:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            created_transports.append(kwargs)
            self.closed = False

        async def handle_async_request(self, req):
            return httpx.Response(200, stream=httpx.ByteStream(b"ok"))

        async def aclose(self):
            self.closed = True

    monkeypatch.setattr(httpx, "AsyncHTTPTransport", FakeAsyncHTTPTransport)

    # 1) MediaHTTP 构造期不立即创建底层传输；首次请求懒加载复用 shared_context 且 trust_env=False
    http = MediaHTTP()
    assert http.transport is None
    assert created_transports == []
    expected_ctx = await shared_context()
    try:
        actual, body = await http.get("https://cdn.invalid/live.flv", 512)
        assert actual == "https://cdn.invalid/live.flv"
        assert body == b"ok"
        assert len(created_transports) == 1
        assert created_transports[0]["retries"] == 0
        assert created_transports[0]["trust_env"] is False
        assert created_transports[0]["verify"] is expected_ctx
    finally:
        await http.close()
    assert http.transport is None

    # 2) DefaultCompanionTransport.ws_connect 对 wss:// 注入同一 shared_context，对 ws:// 不注入 ssl
    import websockets

    ws_calls: list[tuple[str, dict]] = []

    @asynccontextmanager
    async def fake_ws_connect(url, **kwargs):
        ws_calls.append((url, kwargs))
        yield SimpleNamespace(url=url)

    monkeypatch.setattr(websockets, "connect", fake_ws_connect)
    tx = DefaultCompanionTransport()
    async with tx.ws_connect(PreparedRequest("wss://webcast5-ws-web-hl.douyin.com/webcast/im/push/v2/", {"Cookie": "a=1"})):
        pass
    async with tx.ws_connect(PreparedRequest("ws://127.0.0.1:9999/test", {})):
        pass
    assert len(ws_calls) == 2
    assert ws_calls[0][1]["ssl"] is expected_ctx
    assert "ssl" not in ws_calls[1][1]


# =============================================================================
# 接缝一（T163 / T164 / T168）：排队取消收口、百度网盘放行对齐与主播二级目录
# =============================================================================


def _publish_origin_volume(c, valid_media, *, idx=1, epoch=1, stopped_by_user=False, failed_vol=False):
    """在测试库和场次目录下写入一卷完整已发布（或失败）原始流分卷。"""
    sess = c.store.row(
        "SELECT recording_root, recording_directory, room_id, anchor_uid FROM recording_sessions WHERE target_id=? AND session_key=?",
        c.key,
    )
    root_dir = Path(sess["recording_directory"])
    rec_root = sess["recording_root"]
    room_id = sess["room_id"]
    anchor_uid = sess["anchor_uid"]
    origin_dir = root_dir / "原始流"
    origin_dir.mkdir(parents=True, exist_ok=True)
    vol_name = f"{idx:03d}.mp4"
    vol_path = origin_dir / vol_name
    shutil.copyfile(valid_media, vol_path)
    ident = list(baidu_evidence.identity(vol_path.stat()))
    size = ident[2]
    verif = json.dumps({
        "duration_sec": 12.0,
        "has_audio": True,
        "kept_counts": {"video": 30, "audio": 40},
        "parts": [{"kept_counts": {"video": 30, "audio": 40}}],
    })
    src_ident = [ident[0], ident[1] + 9999 + idx, size, ident[3]]
    manifest = json.dumps([{
        "run_seq": 1, "part_seq": idx, "protocol": "flv",
        "raw_path": str(origin_dir / f"src_{idx}.flv"), "file_identity": json.dumps(src_ident),
    }])
    with c.store.transaction() as db:
        db.execute(
            """INSERT OR REPLACE INTO origin_stream_sessions
               (target_id,session_key,stage_id,recording_root,room_id,anchor_uid,web_rid,epoch,
                target_min_tier,target_max_tier,state,directory,hls_missing_segments,disk_stopped,
                permanent_error_code,started_at,updated_at,writer_epoch)
               VALUES (?,?,?,?,?,?,?,?,3,5,'finished',?,0,0,?,?,?,NULL)""",
            (*c.key, f"stage-{idx}", rec_root, room_id, anchor_uid, "live-a", epoch,
             str(root_dir), "stopped_by_user" if stopped_by_user else None, STARTED, STARTED + 60),
        )
        db.execute(
            """INSERT OR REPLACE INTO origin_stream_segments
               (target_id,session_key,run_seq,part_seq,epoch,protocol,raw_path,file_owner,file_identity,
                size_bytes,started_at,ended_at,has_media,state,volume_index)
               VALUES (?,?,1,?,?,'flv',?,?,?,?,?,?,1,?,?)""",
            (*c.key, idx, epoch, str(origin_dir / f"src_{idx}.flv"), json.dumps(src_ident[:2]),
             json.dumps(src_ident), size, STARTED + 5, STARTED + 55,
             "failed" if failed_vol else "published", idx),
        )
        if failed_vol:
            vol_path.unlink(missing_ok=True)
            db.execute(
                """INSERT OR REPLACE INTO origin_stream_volumes
                   (target_id,session_key,volume_index,room_id,anchor_uid,recording_root,epoch,file_name,
                    file_path,candidate_identity,file_identity,size_bytes,duration_sec,has_audio,
                    source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,
                    io_attempts,error_code,published_at,verification)
                   VALUES (?,?,?,?,?,?,?,?,?,NULL,NULL,NULL,NULL,NULL,?,1,'failed',0,?,0,0,'media_invalid',NULL,NULL)""",
                (*c.key, idx, room_id, anchor_uid, rec_root, epoch, vol_name,
                 str(vol_path), manifest, str(origin_dir / f"_work_{idx}")),
            )
        else:
            db.execute(
                """INSERT OR REPLACE INTO origin_stream_volumes
                   (target_id,session_key,volume_index,room_id,anchor_uid,recording_root,epoch,file_name,
                    file_path,candidate_identity,file_identity,size_bytes,duration_sec,has_audio,
                    source_manifest,source_count,state,sources_cleaned,work_dir,planned_peak_bytes,
                    io_attempts,published_at,verification)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,12.0,1,?,1,'published',1,?,0,0,?,?)""",
                (*c.key, idx, room_id, anchor_uid, rec_root, epoch, vol_name,
                 str(vol_path), json.dumps(ident), json.dumps(ident), size, manifest,
                 str(origin_dir / f"_work_{idx}"), STARTED + 60, verif),
            )
        db.execute(
            "UPDATE baidu_deliveries SET origin_stream=1 WHERE target_id=? AND session_key=?",
            c.key,
        )


def test_t163_pending_cancelled_after_preempt_immediately_closes_session(tmp_path, valid_media):
    """T163：被抢占退回排队期间主播自然下播／换场／移除目标，取消 pending 任务后场次立即收口脱离 recording。"""
    for terminal_reason in ("anchor_offline", "live_session_changed", "target_removed"):
        sub = tmp_path / terminal_reason
        sub.mkdir(parents=True, exist_ok=True)
        with closing(Store(sub / "orch.db")) as store:
            store.recording_root = sub / "录像"
            target = store.add_target(f"live-{terminal_reason}")
            job_a = add_job(store, target, baidu_room(), STARTED)
            session_key = store.row("SELECT session_key FROM jobs WHERE id=?", (job_a,))["session_key"]
            root = sub / "录像" / "主播甲" / "2026-12-26_1000_1200"
            clip_path = root / "001.mp4"
            start_clip(store, job_a, 1, clip_path, STARTED + 2)
            finish_clip(store, job_a, 1, clip_path, STARTED + 20)
            with store.transaction() as db:
                db.execute(
                    "UPDATE segments SET session_index=1,archive_state='archived' WHERE job_id=? AND segment_index=1",
                    (job_a,),
                )
                db.execute(
                    "UPDATE recording_sessions SET recording_root=?,recording_directory=? WHERE target_id=? AND session_key=?",
                    (str(sub / "录像"), str(root), target, session_key),
                )
                db.execute("UPDATE jobs SET stop_reason='preempted' WHERE id=?", (job_a,))
            finish_worker(store, job_a, STARTED + 25, code=0)
            assert store.row(
                "SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?",
                (target, session_key),
            )["status"] == "recording"

            # 抢占后创建排队续录任务 B（pending）
            job_b = store.create_pending(target, STARTED + 30)
            assert job_b and store.row("SELECT status FROM jobs WHERE id=?", (job_b,))["status"] == "pending"

            # 上游观测在任务 B 仍为 pending 时先调用 close_session（会因 pending 提前返回）
            with store.transaction() as db:
                session_ledger.close_session(
                    db, target, session_key, terminal_reason, now=STARTED + 60, merge_grace_sec=0,
                )
            assert store.row(
                "SELECT status FROM recording_sessions WHERE target_id=? AND session_key=?",
                (target, session_key),
            )["status"] == "recording"

            # 取消 pending 任务 B：必须立即推进场次收口，绝不永久卡在 recording
            store.request_stop(job_b, terminal_reason, now=STARTED + 61)
            row_b = store.row("SELECT status, stop_reason FROM jobs WHERE id=?", (job_b,))
            assert row_b["status"] == "cancelled" and row_b["stop_reason"] == terminal_reason
            sess = store.row(
                "SELECT status, problem FROM recording_sessions WHERE target_id=? AND session_key=?",
                (target, session_key),
            )
            assert sess["status"] == "review"
            assert "未续录" in (sess["problem"] or "")


@pytest.mark.asyncio
async def test_t164_queued_simulator_disabled_pure_origin_baidu_succeeds(case, valid_media):
    """T164①：排队中未起录即关闭模拟器切纯原始流，自然下播后百度网盘不转 review 并顺利上传原始流。"""
    c = case
    baidu_ledger.save_settings(c.store, c.target, 0, dict(BIND, include_companion=False, include_origin_stream=True))
    from console_helpers import observe_room
    observe_room(c.store, c.target, baidu_room(), STARTED)
    job_pending = c.store.create_pending(c.target, STARTED)
    assert job_pending and c.store.row("SELECT status FROM jobs WHERE id=?", (job_pending,))["status"] == "pending"
    session_key = c.store.row("SELECT session_key FROM jobs WHERE id=?", (job_pending,))["session_key"]
    c.key = (c.target, session_key)
    c.root = c.runtime.config.output_dir / "主播甲" / "2026-12-26_1000_1200"
    c.root.mkdir(parents=True, exist_ok=True)
    # 建纯原始流场次台账并先绑定正式目录
    with c.store.transaction() as db:
        db.execute(
            """INSERT INTO recording_sessions
               (target_id,session_key,first_job_id,started_at,room_id,anchor_uid,nickname,web_rid,
                recording_root,recording_directory,status)
               VALUES (?,?,NULL,?,'1200','9001','主播甲','live-a',?,?,'recording')""",
            (*c.key, STARTED, str(c.runtime.config.output_dir), str(c.root)),
        )
        db.execute(
            """INSERT OR REPLACE INTO session_room_bindings
               (recording_root,anchor_uid,room_id,directory,primary_session_key,first_started_at,created_at)
               VALUES (?,?,?,?,?,?,?)""",
            (str(c.runtime.config.output_dir), "9001", "1200", str(c.root), session_key, STARTED, STARTED),
        )
        baidu_ledger.opened(db, c.key, origin=True)
    # 排队中热切关闭模拟器：产生空取消记录 stop_reason='simulator_disabled'
    c.store.request_stop(job_pending, "simulator_disabled", now=STARTED + 10)
    _publish_origin_volume(c, valid_media, idx=1, epoch=1, stopped_by_user=False)
    with c.store.transaction() as db:
        session_ledger.close_session(db, *c.key, "anchor_offline", now=STARTED + 65, merge_grace_sec=0)
    c.now = STARTED + 100
    row = await advance(c, "prepared")
    manifest = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    rels = [f["relative_path"] for f in manifest["upload_units"][0]["files"]]
    assert rels == ["原始流/001.mp4"]
    await advance(c, "tracking")
    c.now += 30
    done = await advance(c, "succeeded")
    assert done["phase"] == "succeeded"


@pytest.mark.asyncio
async def test_t164_dual_channel_single_side_manual_disable_aligned_with_bilibili(case, valid_media):
    """T164②：双开中途仅手动关闭模拟器，关前切片与原始流完好且原始流至自然下播 -> 百度网盘自动放行并附温和提示。"""
    c = case
    record(c, valid_media, include=False, grace=0)
    _publish_origin_volume(c, valid_media, idx=1, epoch=1, stopped_by_user=False)
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='simulator_disabled' WHERE target_id=? AND session_key=?", c.key)
    row = await advance(c, "prepared")
    assert "模拟器录制已在本场中途手动关闭" in (row["backup_warning"] or "")
    manifest = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    rels = sorted(f["relative_path"] for f in manifest["upload_units"][0]["files"])
    assert rels == ["001.mp4", "原始流/001.mp4"]
    await advance(c, "tracking")
    c.now += 30
    done = await advance(c, "succeeded")
    assert done["phase"] == "succeeded"


@pytest.mark.asyncio
async def test_t164_dual_channel_origin_manual_disable_and_both_disabled_guard(case, valid_media):
    """T164③：双开仅手关原始流自动放行；两路均手关则严格转 review。"""
    # 1) 仅手关原始流（模拟器正常至自然下播）-> 放行并备份双边合格文件
    c = case
    record(c, valid_media, include=False, grace=0)
    _publish_origin_volume(c, valid_media, idx=1, epoch=1, stopped_by_user=True)
    row = await advance(c, "prepared")
    assert "原始流录制已在本场中途手动关闭" in (row["backup_warning"] or "")
    manifest = yaml.safe_load(Path(json.loads(row["request"])["manifest_path"]).read_bytes())
    rels = sorted(f["relative_path"] for f in manifest["upload_units"][0]["files"])
    assert rels == ["001.mp4", "原始流/001.mp4"]

    # 2) 若两路在中途均被手动关闭 -> 严格拦截转 review
    with c.store.transaction() as db:
        db.execute("UPDATE jobs SET stop_reason='simulator_disabled' WHERE target_id=? AND session_key=?", c.key)
        db.execute(
            "UPDATE baidu_deliveries SET phase='waiting',due=?,work_id=NULL,request=NULL,proof=NULL,version=version+1",
            (c.now,),
        )
    reviewed = await advance(c, "review")
    assert reviewed["phase"] == "review"


def test_t168_baidu_manifest_streamer_subdir_and_anti_nesting(tmp_path):
    """T168：网盘目录自动按 /<父目录>/<主播目录>/<场次目录> 拼接，父目录末尾同名时不重复套娃。"""
    rec_root = tmp_path / "recordings"
    session_root = rec_root / "爆走猪头肉" / "2026-12-26_1200_直播"
    session_root.mkdir(parents=True)

    assert baidu_remote_directory(session_root, "/mumuCut", recording_root=rec_root) == (
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播"
    )
    assert baidu_remote_directory(session_root, "/", recording_root=rec_root) == (
        "/爆走猪头肉/2026-12-26_1200_直播"
    )
    assert baidu_remote_directory(session_root, "/mumuCut/爆走猪头肉", recording_root=rec_root) == (
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播"
    )

    # 大小写不敏感防套娃
    case_root = rec_root / "AlphaLive" / "2026-12-26_1300_场次"
    case_root.mkdir(parents=True)
    assert baidu_remote_directory(case_root, "/mumuCut/alphalive", recording_root=rec_root) == (
        "/mumuCut/alphalive/2026-12-26_1300_场次"
    )

    # 实机暴露的 4 字节表情符号过滤（百度网盘 mkdir 拒绝 U+10000 以上字符），且支持清洗后同名防套娃与纯表情兜底
    emoji_root = rec_root / "蓉荣🎤（下午3_50）" / "2026-12-26_1625_7723516819113265946"
    emoji_root.mkdir(parents=True)
    assert baidu_remote_directory(emoji_root, "/mumuCut", recording_root=rec_root) == (
        "/mumuCut/蓉荣（下午3_50）/2026-12-26_1625_7723516819113265946"
    )
    pig_root = rec_root / "简爱DIDI🐷" / "2026-12-26_1630_1001"
    pig_root.mkdir(parents=True)
    assert baidu_remote_directory(pig_root, "/mumuCut/简爱DIDI", recording_root=rec_root) == (
        "/mumuCut/简爱DIDI/2026-12-26_1630_1001"
    )
    zwj_root = rec_root / "呦呦🎙️（经典老歌）" / "2026-12-26_1635_1002"
    zwj_root.mkdir(parents=True)
    assert baidu_remote_directory(zwj_root, "/mumuCut", recording_root=rec_root) == (
        "/mumuCut/呦呦（经典老歌）/2026-12-26_1635_1002"
    )
    only_emoji_root = rec_root / "🎤🔥" / "2026-12-26_1640_1003"
    only_emoji_root.mkdir(parents=True)
    assert baidu_remote_directory(only_emoji_root, "/mumuCut", recording_root=rec_root) == (
        "/mumuCut/主播/2026-12-26_1640_1003"
    )

    # 整场 file_set 清单保留原始流、伴随与伴随/raw，且绝不含 网盘交付/
    content, paths = baidu_manifest(
        session_root,
        "work-t168",
        dict(BIND, parent="/mumuCut"),
        videos={"001.mp4": [1, 2, 3, 4]},
        companions={"meta.json": 100, "messages.jsonl": 200},
        origin={"001.mp4": [1, 3, 4, 5]},
        companion_raw={"ws_001.bin.gz": 50},
        recording_root=rec_root,
    )
    manifest = yaml.safe_load(content)
    unit = manifest["upload_units"][0]
    assert unit["mode"] == "file_set"
    assert unit["targets"][0]["options"]["remote_directory"] == "/mumuCut/爆走猪头肉/2026-12-26_1200_直播"
    assert paths == [
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播",
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播/伴随数据",
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播/伴随数据/raw",
        "/mumuCut/爆走猪头肉/2026-12-26_1200_直播/原始流",
    ]
    rels = [f["relative_path"] for f in unit["files"]]
    assert "001.mp4" in rels
    assert "原始流/001.mp4" in rels
    assert "伴随数据/meta.json" in rels
    assert "伴随数据/raw/ws_001.bin.gz" in rels
    assert all("网盘交付" not in r for r in rels)


# =============================================================================
# 接缝二（T165 / T167）：查房纯语音分类、视频层停播豁免与实例高内存／连败原地重启
# =============================================================================


def _mock_enter_payload(room_dict: dict) -> dict:
    return {
        "status_code": 0,
        "data": {
            "data": [room_dict],
            "user": {"id_str": "9001", "nickname": "测试主播"},
        },
    }


def test_t165_room_resolver_classifies_audio_only_vs_video_precisely(monkeypatch):
    """T165：查房精准区分纯语音聊天室与带视频源流房间，绝不误豁免 H.264/H.265 视频房。"""
    resolver = RoomResolver()
    monkeypatch.setattr(resolver, "_guest_ttwid", lambda stale=None: "ttwid-test")

    def run_with(room_dict: dict) -> ResolvedRoom:
        payload = json.dumps(_mock_enter_payload(room_dict)).encode("utf-8")
        resp = SimpleNamespace(status_code=200, content=payload, json=lambda: json.loads(payload))
        monkeypatch.setattr(resolver, "_enter", lambda web_rid, ttwid: resp)
        return resolver.resolve("123456")

    base = {"id_str": "77001", "status": 2, "owner": {"id_str": "9001", "nickname": "甲"}}

    # 1) 仅有纯音频流（only_audio=1 / ao）-> 纯语音房
    r_audio_stream = run_with({
        **base,
        "stream_url": {
            "flv_pull_url": {"FULL_HD1": "https://pull.douyin.com/live/s.flv?only_audio=1"},
            "hls_pull_url_map": {"AO": "https://pull.douyin.com/live/s.m3u8"},
        },
    })
    assert r_audio_stream.is_audio_only is True
    assert r_audio_stream.stream_candidates == []

    # 2) 显式语音房标记且无视频流 -> 纯语音房
    r_flag = run_with({**base, "live_type_audio": True, "stream_url": {}})
    assert r_flag.is_audio_only is True

    # 3) 即使携带 live_type_audio 但存在有效视频流候选 -> 严格判为视频房（零误豁免）
    r_flag_with_video = run_with({
        **base,
        "live_type_audio": True,
        "stream_url": {"flv_pull_url": {"HD1": "https://pull.douyin.com/live/video.flv"}},
    })
    assert r_flag_with_video.is_audio_only is False
    assert len(r_flag_with_video.stream_candidates) == 1

    # 4) 仅含 H.265 视频流（被 H.264 过滤器排掉）+ ao 伴音 -> 仍有非音频视频地址，绝不误判纯语音房
    r_hevc = run_with({
        **base,
        "stream_url": {
            "live_core_sdk_data": {
                "pull_data": {
                    "options": {"qualities": [{"sdk_key": "uhd", "vcodec": "h265"}]},
                    "stream_data": json.dumps({
                        "data": {
                            "uhd": {"main": {"flv": "https://pull.douyin.com/live/hevc.flv", "sdk_params": '{"vcodec":"h265"}'}},
                            "ao": {"main": {"flv": "https://pull.douyin.com/live/audio.flv?only_audio=1"}},
                        }
                    }),
                }
            }
        },
    })
    assert r_hevc.is_audio_only is False

    # 5) 缺少流信息且无语音标记 -> 默认 False（宁可保留保护）
    r_empty = run_with({**base, "stream_url": {}})
    assert r_empty.is_audio_only is False


def test_t165_audio_only_exempts_player_video_stall_and_video_room_keeps_first_frame_lock():
    """T165：纯语音房对恒定占位图层零误报；普通视频房从首帧起锁死仍在 20s+5s 准时触发 player_video_stalled。"""
    live = lambda layers, t: {
        "activity": "com.ss.android.ugc.aweme.live.LivePlayActivity",
        "douyin_home": False,
        "overlay": None,
        "ui_available": True,
        "video_layers": layers,
        "observed_at": 1000.0 + t,
    }

    # 1) 纯语音房：固定 {'#484': 4} 超过 80 秒，零误报
    clock_a = [100.0]
    sess_a, rec_a, _ = _make_surface_session(
        [live({"#484": 4}, t) for t in (120.0, 140.0, 160.0, 180.0, 200.0)],
        clock_box=clock_a,
    )
    sess_a.c.config.audio_only_room = True
    try:
        sess_a._seed_video_layer_baseline(live({"#484": 4}, 100.0), 100.0)
        assert sess_a.video_layers_baseline is None
        for t in (120.0, 140.0, 160.0, 180.0, 200.0):
            clock_a[0] = t
            _poll_until_done(sess_a)
        assert rec_a == []
    finally:
        sess_a.identity_probes.shutdown(wait=True)
        sess_a.probes.shutdown(wait=True)

    # 2) 普通视频房（audio_only_room=False）：刚进房 before_recording 即锁死在 {'#484': 4} 从未涨帧，20s+5s 准时触发
    clock_v = [100.0]
    sess_v, rec_v, _ = _make_surface_session(
        [live({"#484": 4}, 120.0), live({"#484": 4}, 125.0)],
        clock_box=clock_v,
    )
    sess_v.c.config.audio_only_room = False
    try:
        sess_v._seed_video_layer_baseline(live({"#484": 4}, 100.0), 100.0)
        clock_v[0] = 120.0
        _poll_until_done(sess_v)
        assert rec_v == []
        clock_v[0] = 125.0
        _poll_until_done(sess_v)
        assert len(rec_v) == 1
        assert rec_v[0][0] == "player_video_stalled" and rec_v[0][1] is True
    finally:
        sess_v.identity_probes.shutdown(wait=True)
        sess_v.probes.shutdown(wait=True)

    # 3) CLI 参数解析与 WorkerConfig 字段透传
    args = build_arg_parser().parse_args([
        "--vmindex", "0", "--target", "77001", "--output-dir", ".", "--audio-only-room",
        "--prelaunch-reboot-reason", "switch_streamer_high_memory", "--preflight-probe-retry",
    ])
    assert args.audio_only_room is True
    assert args.prelaunch_reboot_reason == "switch_streamer_high_memory"
    assert args.preflight_probe_retry is True


def test_t167_cmdline_matcher_and_switch_streamer_prelaunch_reboot_decision(tmp_path):
    """T167①：宿主机进程匹配精确；换新主播按高内存／长开机触发预重启，清爽或同主播重试不误触发。"""
    assert _cmdline_matches_vmindex([r"C:\Program Files\Netease\MuMu\nx_device\12.0\shell\MuMuNxDevice.exe", r"D:\vms\MuMuPlayer-15.0-0\vm"], 0)
    assert not _cmdline_matches_vmindex([r"C:\Program Files\Netease\MuMu\nx_device\12.0\shell\MuMuNxDevice.exe", r"D:\vms\MuMuPlayer-15.0-1\vm"], 0)
    assert _cmdline_matches_vmindex(["MuMuNxDevice.exe", "-v", "2"], 2)
    assert _cmdline_matches_vmindex(["MuMuNxDevice.exe", "-v=1"], 1)

    env = make_env(tmp_path, {0: True})
    try:
        t1 = env.store.add_target("https://live.douyin.com/10001")
        t2 = env.store.add_target("https://live.douyin.com/10002")
        now = env.clock()
        metrics_box = [InstanceProcessMetrics(pid=100, rss_bytes=int(5.5 * 1024**3), create_time=now - 1000)]
        env.pool.get_instance_metrics = lambda vm: metrics_box[0]

        # 首次在该实例开录（无历史任务）-> 不触发换人预重启
        assert env.scheduler._prelaunch_reboot_decision({"id": "j1", "vmindex": 0, "target_id": t1}) == ("", False)

        # 登记 t1 已在 vm0 运行过
        with env.store.transaction() as db:
            db.execute(
                """INSERT INTO jobs(id,target_id,session_key,room_id,status,vmindex,pid,created_at,ended_at)
                   VALUES ('j-prev',?,'s1','r1','finished',0,999,?,?)""",
                (t1, now - 600, now - 60),
            )
        # 同主播重试（t1 -> t1），即使内存 5.5 GiB 也不触发换人洗内存
        assert env.scheduler._prelaunch_reboot_decision({"id": "j2", "vmindex": 0, "target_id": t1}) == ("", False)

        # 换新主播（t1 -> t2），清爽态（3.2 GiB / 1h）-> 不重启
        metrics_box[0] = InstanceProcessMetrics(pid=100, rss_bytes=int(3.2 * 1024**3), create_time=now - 3600)
        assert env.scheduler._prelaunch_reboot_decision({"id": "j3", "vmindex": 0, "target_id": t2}) == ("", False)

        # 换新主播（t1 -> t2），物理内存 >= 5.0 GiB -> switch_streamer_high_memory
        metrics_box[0] = InstanceProcessMetrics(pid=100, rss_bytes=PRELAUNCH_REBOOT_MEMORY_BYTES, create_time=now - 600)
        assert env.scheduler._prelaunch_reboot_decision({"id": "j4", "vmindex": 0, "target_id": t2}) == (
            "switch_streamer_high_memory", False
        )

        # 换新主播（t1 -> t2），内存清爽但连续开机 >= 4 小时 -> switch_streamer_long_uptime
        metrics_box[0] = InstanceProcessMetrics(
            pid=100, rss_bytes=int(3.0 * 1024**3), create_time=now - PRELAUNCH_REBOOT_UPTIME_SEC - 10,
        )
        assert env.scheduler._prelaunch_reboot_decision({"id": "j5", "vmindex": 0, "target_id": t2}) == (
            "switch_streamer_long_uptime", False
        )
    finally:
        env.scheduler.close()
        env.store.close()


def test_t167_worker_prelaunch_reboot_and_consecutive_preflight_probe_reboot(monkeypatch, tmp_path, valid_media):
    """T167②：换主播预重启不耗运行期故障额度；开录探针连败第 2 次直接持锁原地重启自愈并成功录片。"""
    import src.worker.controller as cm

    monkeypatch.setattr(
        cm,
        "AdbDeviceClient",
        lambda serial, adb_exe=None: SimpleNamespace(
            current_serial=serial,
            is_device_ready=lambda: True,
            ensure_connected=lambda: True,
            force_stop_package=lambda pkg: None,
        ),
    )

    # 1) 换新主播前高内存预重启：先原地重启再进房录片，且不消耗 _in_place_rebooted 故障额度
    h1 = _make_scheduled_worker(monkeypatch, tmp_path / "switch_reboot", valid_media, total=2, segment=2)
    h1.controller.config.prelaunch_reboot_reason = "switch_streamer_high_memory"
    actions_1: list[tuple] = []
    monkeypatch.setattr(
        cm,
        "MuMuClient",
        lambda **kw: SimpleNamespace(
            confirmed_serial=lambda *a, **kw: "127.0.0.1:16384",
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: True,
            shutdown_player=lambda idx, **kw: actions_1.append(("shutdown", idx)) or True,
            apply_recording_preset=lambda idx, **kw: actions_1.append(("preset", idx)) or True,
            launch_player=lambda idx, **kw: actions_1.append(("launch", idx)) or True,
            optimize_performance_for_recording=lambda idx, **kw: actions_1.append(("optimize", idx, kw.get("mute"))) or True,
        ),
    )
    assert h1.controller.run() == 0
    assert actions_1[:4] == [("shutdown", 321), ("preset", 321), ("launch", 321), ("optimize", 321, True)]
    assert h1.controller._in_place_rebooted is False
    assert h1.controller._instance_reboot_count == 1
    assert [(e["action"], e["reason"]) for e in h1.events() if e["event"] == "instance_reboot"] == [
        ("started", "switch_streamer_high_memory"),
        ("succeeded", "switch_streamer_high_memory"),
    ]

    # 2) 连续第 2 次命中 picture_probe_unavailable（preflight_probe_retry=True）：直接持锁原地重启后重试定位成功
    h2 = _make_scheduled_worker(monkeypatch, tmp_path / "probe_reboot", valid_media, total=2, segment=2)
    h2.controller.config.preflight_probe_retry = True
    actions_2: list[tuple] = []
    monkeypatch.setattr(
        cm,
        "MuMuClient",
        lambda **kw: SimpleNamespace(
            confirmed_serial=lambda *a, **kw: "127.0.0.1:16384",
            verify_serial=lambda *a, **kw: None,
            check_stop=lambda *a: None,
            is_android_started=lambda idx: True,
            shutdown_player=lambda idx, **kw: actions_2.append(("shutdown", idx)) or True,
            apply_recording_preset=lambda idx, **kw: actions_2.append(("preset", idx)) or True,
            launch_player=lambda idx, **kw: actions_2.append(("launch", idx)) or True,
            optimize_performance_for_recording=lambda idx, **kw: actions_2.append(("optimize", idx)) or True,
        ),
    )
    orig_locate = h2.controller._locate_target_room
    locate_attempts = [0]

    def flaky_locate(*, force_reset=False):
        locate_attempts[0] += 1
        if locate_attempts[0] == 1:
            return LandingResult(False, "picture_probe_unavailable", IdentityStatus.UNCONFIRMED, None, 1)
        assert force_reset is True
        return orig_locate(force_reset=force_reset)

    monkeypatch.setattr(h2.controller, "_locate_target_room", flaky_locate)
    assert h2.controller.run() == 0
    assert locate_attempts[0] == 2
    assert ("shutdown", 321) in actions_2 and ("launch", 321) in actions_2
    assert [(e["action"], e["reason"]) for e in h2.events() if e["event"] == "instance_reboot"] == [
        ("started", "preflight_picture_probe_unavailable"),
        ("succeeded", "preflight_picture_probe_unavailable"),
    ]


# =============================================================================
# 接缝三（T166）：20 万弹幕在播热房跨 5 分钟空闲增量追尾与有界去重窗口
# =============================================================================


def test_t166_live_hot_room_retains_cursor_across_idle_and_bounds_memory(tmp_path):
    """T166：20 万弹幕在播热房跨 300s 空闲仅释放展示缓存、保留增量游标；去重窗与完结连击受控；下播后整槽回收。"""
    data_dir = tmp_path / "data"
    media_dir = tmp_path / "media"
    data_dir.mkdir(parents=True)
    media_dir.mkdir(parents=True)
    now_box = [20000.0]

    with closing(Store(data_dir / "orch.sqlite3")) as store:
        target_id = _add_live_target(
            store, "https://live.douyin.com/88888", "88888", "90088", "超热主播", "77888", 1000.0, live=True
        )
        session_key = store.row("SELECT session_key FROM targets WHERE id=?", (target_id,))["session_key"]
        room_dir = media_dir / "超热主播" / "2026-12-26_0746_77888"
        comp_dir = room_dir / COMPANION_SUBDIR
        comp_dir.mkdir(parents=True)
        msg_path = comp_dir / MESSAGES_FILE

        # 构造 200,000 条真实格式 JSONL（跨越 5 小时：含聊天、进房与 5,000 组完结礼物连击）
        total_initial = 200_000
        gift_groups_total = 5_000
        base_ts = 1000.0
        lines: list[bytes] = []
        for i in range(total_initial):
            ts = base_ts + (i * 18000.0 / total_initial)
            uid = str(100000 + (i % 5000))
            if i < gift_groups_total:
                rec = {
                    "event_type": "gift",
                    "message_id": f"m-{i}",
                    "received_at": ts,
                    "received_at_bj": "2026-12-26T08:00:00+08:00",
                    "sender": {"uid": uid, "nickname": f"豪客{i % 50}"},
                    "content": "嘉年华" if i % 10 == 0 else "小心心",
                    "detail": {
                        "gift_id": str(100 + (i % 10)),
                        "group_id": str(500000 + i),
                        "diamond_count": 100 if i % 10 == 0 else 1,
                        "combo_count": 2,
                        "repeat_end": 1,
                    },
                }
            elif i % 4 == 0:
                rec = {
                    "event_type": "member",
                    "message_id": f"m-{i}",
                    "received_at": ts,
                    "received_at_bj": "2026-12-26T08:00:00+08:00",
                    "sender": {"uid": uid, "nickname": f"观众{i % 500}"},
                    "content": "来了",
                    "detail": {"member_count": 50000},
                }
            else:
                rec = {
                    "event_type": "chat",
                    "message_id": f"m-{i}",
                    "received_at": ts,
                    "received_at_bj": "2026-12-26T08:00:00+08:00",
                    "sender": {"uid": uid, "nickname": f"观众{i % 500}"},
                    "content": f"弹幕消息{i}",
                    "detail": {},
                }
            lines.append((json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
        msg_path.write_bytes(b"".join(lines))
        (comp_dir / "meta.json").write_text(
            json.dumps({
                "room_id": "77888",
                "anchor_uid": "90088",
                "session_key": session_key,
                "state": "collecting",
                "started_at": base_ts,
                "message_count": total_initial,
            }, ensure_ascii=False),
            encoding="utf-8",
        )
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id,session_key,room_id,anchor_uid,web_rid,state,directory,message_count,updated_at)
                   VALUES (?,?,?,?,?,'collecting',?,?,?)""",
                (target_id, session_key, "77888", "90088", "88888", str(comp_dir), total_initial, 19000.0),
            )

        runtime = SimpleNamespace(
            store=store,
            config=SimpleNamespace(data_dir=data_dir, output_dir=media_dir),
        )
        reader = CompanionRoomReader(runtime, clock=lambda: now_box[0])

        # 1) 首次冷读 20 万条弹幕
        s1 = reader.get_summary(target_id, "77888")
        assert s1["metrics"]["total_messages"] == total_initial
        assert s1["metrics"]["standard_gift_groups"] == gift_groups_total
        assert len(s1["top_gifters"]) > 0
        key = (target_id, "77888")
        slot = reader._cache[key]
        assert slot.live is True
        assert len(slot.seen_ids) <= MAX_SEEN_MSG_IDS
        assert len(slot.seen_ids_order) <= MAX_SEEN_MSG_IDS
        initial_offset = slot.messages_offset
        assert initial_offset == msg_path.stat().st_size

        # 2) 跨过 300 秒空闲触发 release_idle：在播房间保留增量游标、释放展示缓存并封存历史完结连击
        now_box[0] += 305.0
        reader.release_idle()
        assert key in reader._cache
        assert reader._cache[key] is slot
        assert slot.messages_offset == initial_offset
        assert slot.idle_trimmed is True
        assert slot.cached_trend == {}
        assert slot.archived_combo_count > 0
        assert slot.reserved < 64 * 1024 * 1024  # 单热房驻留内存压回远低于 64 MiB

        # 3) 追加 50 条新弹幕并并发调用 summary/messages/visitors：不得从偏移 0 重扫，亚秒级增量追尾完成
        extra_lines = []
        for j in range(50):
            rec = {
                "event_type": "chat",
                "message_id": f"m-extra-{j}",
                "received_at": base_ts + 18050.0 + j,
                "received_at_bj": "2026-12-26T13:01:00+08:00",
                "sender": {"uid": "999999", "nickname": "新观众"},
                "content": f"增量弹幕{j}",
                "detail": {},
            }
            extra_lines.append((json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
        with msg_path.open("ab") as fp:
            fp.write(b"".join(extra_lines))

        results: dict[str, object] = {}
        t0 = time.perf_counter()
        threads = [
            threading.Thread(target=lambda: results.setdefault("summary", reader.get_summary(target_id, "77888"))),
            threading.Thread(target=lambda: results.setdefault("messages", reader.get_messages(target_id, "77888", limit=20))),
            threading.Thread(target=lambda: results.setdefault("visitors", reader.get_visitors(target_id, "77888", limit=20))),
        ]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=5.0)
            assert not th.is_alive()
        elapsed = time.perf_counter() - t0
        assert elapsed < 1.0, f"跨 5 分钟空闲增量追尾耗时过长: {elapsed:.3f}s"
        assert results["summary"]["metrics"]["total_messages"] == total_initial + 50
        assert results["summary"]["metrics"]["standard_gift_groups"] == gift_groups_total
        assert results["messages"]["total"] == total_initial + 50
        assert slot.messages_offset == msg_path.stat().st_size

        # 4) 场次转为已下播封口后再跨 300 秒空闲：正常整槽释放
        with store.transaction() as db:
            db.execute("UPDATE targets SET trusted_status='ended' WHERE id=?", (target_id,))
            db.execute("UPDATE companion_sessions SET state='finished' WHERE target_id=? AND room_id='77888'", (target_id,))
        now_box[0] += 305.0
        reader.release_idle()
        assert key not in reader._cache
