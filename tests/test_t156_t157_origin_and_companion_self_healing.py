"""T156 & T157 自动化验收测试：原始流分级屏蔽退避、优先级排队、低盘 12 GiB 续拉、三处断流修复与伴随自愈隔离。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import gzip
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
import yaml

import pytest

from console_helpers import observe_room
from src.companion.account_gate import AccountGate, GateError, GuestGate, SharedRateLimiter
from src.companion.archive_writer import (
    AUDIENCE34_HISTORY_FILE,
    MESSAGES_FILE,
    CompanionArchiveWriter,
)
from src.companion.config import CompanionConfig, CompanionItems, save_companion_config
from src.companion.credentials import CredentialError, CredentialStore, VerifiedAccount
from src.companion.manager import CompanionManager
from src.companion.parser import parse_audience34_rank
from src.companion.pk_parser import build_pk_milestone_message
from src.companion.protocol import HttpResponse, PreparedRequest, load_webcast_proto
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator.server import ServerConfig
from src.orchestrator.storage import Store
from src.origin_stream import GIB, ledger as origin_ledger, recorder, space
from src.origin_stream.flv_segmenter import Block, FlvSegmenter, InvalidStream
from src.origin_stream.manager import OriginStreamManager
from src.origin_stream.segments import SegmentWriter
from test_companion_capture import (
    SyntheticTransport,
    _audience34_json,
    _build_all_message_types_frame,
    _build_im_fetch_body,
    _capture_env,
    _make_user,
    _me_ok_json,
    _thousand_json,
    _until,
)
from test_origin_stream_media import AAC, AVC, DELTA, EMPTY, EXTRA, KEY, candidate, tag, ts
from test_origin_stream_storage import add_session
from test_session_deliveries import STARTED, room


class _FakeStreamHTTP:
    """可注入多响应（状态码／字节块／异常／时钟推进）的原始流传输替身。"""

    def __init__(self, responder):
        self.responder = responder
        self.calls = []

    @asynccontextmanager
    async def open(self, url):
        self.calls.append(url)
        res = self.responder(url, len(self.calls))
        if isinstance(res, BaseException):
            raise res
        yield url, res

    async def get(self, url, limit):
        async with self.open(url) as (actual, resp):
            buf = bytearray()
            async for chunk in resp.aiter_raw():
                buf.extend(chunk)
            return actual, buf

    async def close(self):
        return None


class _FakeResp:
    def __init__(self, status=200, chunks=(), *, on_chunk=None):
        self.status_code = status
        self.headers = {}
        self._chunks = list(chunks)
        self._on_chunk = on_chunk

    async def aiter_raw(self, chunk_size=None):
        for idx, chunk in enumerate(self._chunks):
            if self._on_chunk is not None:
                self._on_chunk(idx, chunk)
            yield chunk

    aiter_bytes = aiter_raw


def test_t156_unsupported_codec_blocks_candidate_and_http_error_exponential_backoff(tmp_path, monkeypatch):
    """T156：不支持的 FLV H.265 / HLS 非 AVC 候选本场永久屏蔽；HTTP 502 应用 2m->10m->30m 指数退避。"""
    store = Store(tmp_path / "test.db")
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=30 * GIB))
    try:
        session = add_session(store, tmp_path)
        with store.transaction() as db:
            db.execute("UPDATE origin_stream_sessions SET target_min_tier=2, target_max_tier=5")
        session = store.row("SELECT * FROM origin_stream_sessions")

        # 1) 高档 FLV 抛不支持编码（HEVC codec_id=12）-> 屏蔽该候选，后续 _eligible_upgrade 永久跳过
        clock = [1000.0]
        hevc_tag = tag(bytes([0x1C, 0, 0, 0, 0, 1, 2]), kind=9, stamp=0)  # codec_id=12 (HEVC)
        high_flv = dict(tier=5, protocol="flv", url="https://cdn.invalid/stream_hevc.flv", resolution="1080p", level=5, bitrate=5000)
        low_flv = dict(tier=3, protocol="flv", url="https://cdn.invalid/stream_avc.flv", resolution="720p", level=3, bitrate=2000)
        calls = []

        def responder(url, n):
            calls.append(url)
            if "hevc" in url:
                return _FakeResp(200, [b"FLV\x01\x05\x00\x00\x00\x09\x00\x00\x00\x00" + hevc_tag])
            return _FakeResp(200, [EMPTY + KEY + DELTA])

        rec = recorder.Recorder(
            store,
            session,
            lambda: True,
            lambda: [high_flv, low_flv],
            lambda: asyncio.sleep(0),
            lambda *a: None,
            peek=lambda: (1, [high_flv, low_flv]),
            http=_FakeStreamHTTP(responder),
            sleep=lambda s: asyncio.sleep(0),
            clock=lambda: clock[0],
            upgrade_check_sec=5.0,
            upgrade_stable_sec=10.0,
            upgrade_cooldown_sec=120.0,
        )
        # 模拟一次拉流尝试失败于不支持编码
        rec.started = clock[0]
        w_flv = SegmentWriter(store, session, "flv")
        try:
            with pytest.raises(InvalidStream) as exc_flv:
                asyncio.run(rec._flv(high_flv, w_flv))
        finally:
            w_flv.close()
        rec._mark_candidate_failure(high_flv, exc_flv.value)
        assert (5, "flv") in rec._blocked_candidates

        # 模拟当前稳录 low_flv，时钟推进 600s -> 绝不再尝试升档到被屏蔽的 high_flv
        rec.started = 1000.0
        rec.last_media = 1005.0
        clock[0] = 1600.0
        assert asyncio.run(rec._eligible_upgrade(low_flv)) is None

        # 2) HLS "TS 无 AVC 视频" 与加密播放列表同样本场屏蔽
        rec.last_media = None
        high_hls = dict(tier=5, protocol="hls", url="https://cdn.invalid/no_avc.m3u8", resolution="1080p", level=5, bitrate=5000)
        rec._mark_candidate_failure(high_hls, InvalidStream("TS 无 AVC 视频"))
        assert (5, "hls") in rec._blocked_candidates
        enc_hls = dict(tier=4, protocol="hls", url="https://cdn.invalid/enc.m3u8", resolution="1080p", level=4, bitrate=3000)
        rec._mark_candidate_failure(enc_hls, InvalidStream("不支持加密、索引或非 TS 播放列表"))
        assert (4, "hls") in rec._blocked_candidates

        # 3) HTTP 502 / 超时应用 120s -> 600s -> 1800s 指数退避，并在稳定出流后重置
        flaky = dict(tier=4, protocol="flv", url="https://cdn.invalid/flaky.flv", resolution="1080p", level=4, bitrate=3000)
        rec.last_media = None
        clock[0] = 2000.0
        rec._mark_candidate_failure(flaky, RuntimeError("HTTP 502"))
        assert rec._upgrade_cooldowns[(4, "flv")] == pytest.approx(2120.0)
        clock[0] = 2200.0
        rec._mark_candidate_failure(flaky, RuntimeError("HTTP 502"))
        assert rec._upgrade_cooldowns[(4, "flv")] == pytest.approx(2800.0)
        clock[0] = 3000.0
        rec._mark_candidate_failure(flaky, RuntimeError("HTTP 502"))
        assert rec._upgrade_cooldowns[(4, "flv")] == pytest.approx(4800.0)
        # 封顶 1800s
        clock[0] = 5000.0
        rec._mark_candidate_failure(flaky, RuntimeError("HTTP 502"))
        assert rec._upgrade_cooldowns[(4, "flv")] == pytest.approx(6800.0)
        # 成功出流后重置退避计数
        rec._clear_candidate_cooldown(flaky)
        assert (4, "flv") not in rec._upgrade_cooldowns
        assert (4, "flv") not in rec._upgrade_fail_counts
    finally:
        store.close()


def test_t156_priority_queue_allocates_slots_without_preempting_and_12gib_hysteresis_resumes(
    tmp_path, monkeypatch
):
    """T156：5 个待录原始流按 priority ASC 认领 4 槽位且不抢占在录低优流；低盘 11 GiB 静止、12 GiB 自动开新 epoch。"""
    store = Store(tmp_path / "state" / "orchestrator.sqlite3")
    root = tmp_path / "recordings"
    root.mkdir()
    free_bytes = [20 * GIB]
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=free_bytes[0]))
    try:
        # 1) 创建 5 个在播开启原始流的主播：前 4 个先入队为 priority=2，第 5 个晚创建但 priority=0
        tids = []
        for idx, prio in enumerate([2, 2, 2, 2, 0], start=1):
            tid = store.add_target(f"live-{idx}", auto_record=True, now=100.0 + idx)
            with store.transaction() as db:
                db.execute("UPDATE targets SET priority=? WHERE id=?", (prio, tid))
            origin_ledger.configure(store, tid, enabled=True, min_tier=2, max_tier=5, now=100.0 + idx)
            observe_room(
                store,
                tid,
                ResolvedRoom(f"live-{idx}", RoomStatus.LIVE, f"500{idx}", anchor_uid=f"700{idx}", nickname=f"主播{idx}"),
                now=200.0 + idx,
            )
            tids.append(tid)

        started_targets = []
        hold_events: dict[str, asyncio.Event] = {}

        class FakeRec:
            def __init__(self, st, sess, *args, **kwargs):
                self.tid = sess["target_id"]
                started_targets.append(self.tid)
                hold_events[self.tid] = asyncio.Event()

            async def run(self):
                await hold_events[self.tid].wait()

        async def scenario():
            rt = SimpleNamespace(store=store, config=ServerConfig(data_dir=tmp_path / "state", output_dir=root))
            mgr = OriginStreamManager(rt, capacity=4, recorder=FakeRec)
            mgr.finalization = SimpleNamespace(defer=lambda *a, **kw: None)
            await mgr.sync()
            await asyncio.sleep(0.05)
            # 高优先级（tids[4]）虽然 created_at 最晚，但必须优先抢到前 4 个槽位！
            assert tids[4] in started_targets
            assert len(mgr.writers) == 4
            queued_tid = next(t for t in tids if t not in started_targets)

            # 再新增 1 个高优先级主播 tids_extra：严禁抢占已在录的 4 路低优流
            t_vip2 = store.add_target("live-vip2", auto_record=True, now=300.0)
            with store.transaction() as db:
                db.execute("UPDATE targets SET priority=0 WHERE id=?", (t_vip2,))
            origin_ledger.configure(store, t_vip2, enabled=True, min_tier=2, max_tier=5, now=300.0)
            observe_room(
                store,
                t_vip2,
                ResolvedRoom("live-vip2", RoomStatus.LIVE, "5099", anchor_uid="7099", nickname="高优二"),
                now=305.0,
            )
            await mgr.sync()
            assert len(mgr.writers) == 4
            assert t_vip2 not in started_targets  # 不抢占已有低优流

            # 释放 1 个已完成槽位：新空出的槽位必须优先给 priority=0 的 t_vip2，而非更早排队的 priority=2 queued_tid
            done_tid = tids[0]
            with store.transaction() as db:
                db.execute(
                    "UPDATE origin_stream_sessions SET state='finished' WHERE target_id=?",
                    (done_tid,),
                )
            hold_events[done_tid].set()
            await asyncio.sleep(0.05)
            await mgr.sync()
            await asyncio.sleep(0.05)
            await mgr.sync()
            assert t_vip2 in started_targets
            assert queued_tid not in started_targets

            # 2) 低盘 12 GiB 回差续拉验证
            # 将 queued_tid 设为 disk_stopped=1, state='finished', epoch=1
            with store.transaction() as db:
                db.execute(
                    """UPDATE origin_stream_sessions
                       SET state='finished', disk_stopped=1, writer_epoch=NULL, last_error_code='disk_space_stopped'
                       WHERE target_id=?""",
                    (queued_tid,),
                )
            # 空间 11 GiB（< 12 GiB 回差线）：保持停拉
            free_bytes[0] = 11 * GIB
            assert mgr._resume_disk_stopped() == 0
            row11 = store.row("SELECT epoch, disk_stopped, state FROM origin_stream_sessions WHERE target_id=?", (queued_tid,))
            assert (row11["epoch"], row11["disk_stopped"], row11["state"]) == (1, 1, "finished")

            # 空间回升至 12 GiB：自动递增 epoch=2、清 disk_stopped=0、置 state='queued'
            free_bytes[0] = 12 * GIB
            assert mgr._resume_disk_stopped() == 1
            row12 = store.row("SELECT epoch, disk_stopped, state, last_error_code FROM origin_stream_sessions WHERE target_id=?", (queued_tid,))
            assert (row12["epoch"], row12["disk_stopped"], row12["state"], row12["last_error_code"]) == (2, 0, "queued", None)

            for ev in hold_events.values():
                ev.set()
            mgr.closing = True
            for _, task in list(mgr.writers.values()):
                task.cancel()
            await asyncio.gather(*(t for _, t in mgr.writers.values()), return_exceptions=True)

        asyncio.run(scenario())
    finally:
        store.close()


def test_t156_hls_deadline_renewal_manual_toggle_after_no_media_and_flv_paired_audio_header(
    tmp_path, monkeypatch, ts
):
    """T156：多片 HLS 耗时超 30s 不断流；无成片手停重开自愈；FLV 视频头切段紧邻音频头不丢首段 GOP。"""
    store = Store(tmp_path / "test.db")
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=30 * GIB))
    try:
        # 1) HLS 多片下载累计 40s（> IDLE_SECONDS=30s），每片下载后 progress 续期不超时
        session = add_session(store, tmp_path)
        clock = [100.0]
        live_flag = [True]
        seg_payload = ts
        playlist_calls = [0]

        def responder(url, n):
            if url.endswith(".m3u8"):
                playlist_calls[0] += 1
                if playlist_calls[0] >= 2:
                    live_flag[0] = False
                    return _FakeResp(200, [b"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-ENDLIST\n"])
                body = (
                    "#EXTM3U\n#EXT-X-TARGETDURATION:10\n#EXT-X-MEDIA-SEQUENCE:0\n"
                    "#EXTINF:10.0,\nseg0.ts\n"
                    "#EXTINF:10.0,\nseg1.ts\n"
                    "#EXTINF:10.0,\nseg2.ts\n"
                    "#EXTINF:10.0,\nseg3.ts\n"
                ).encode()
                return _FakeResp(200, [body])

            # 每个 TS 分片推进假时钟 10 秒 -> 4 片共 40 秒 > 30s IDLE_SECONDS
            def advance_clock(idx, chunk):
                clock[0] += 10.0

            return _FakeResp(200, [seg_payload], on_chunk=advance_clock)

        rec = recorder.Recorder(
            store,
            session,
            lambda: live_flag[0],
            lambda: [],
            lambda: asyncio.sleep(0),
            lambda *a: None,
            http=_FakeStreamHTTP(responder),
            sleep=lambda s: asyncio.sleep(0),
            clock=lambda: clock[0],
        )
        hls_cand = dict(tier=3, protocol="hls", url="https://cdn.invalid/live.m3u8", resolution="720p", level=3, bitrate=2000)
        reschedules = []
        rec.started = clock[0]
        rec.timeout = SimpleNamespace(reschedule=lambda when: reschedules.append(when))
        w_ts = SegmentWriter(store, session, "hls")
        try:
            asyncio.run(rec._hls(hls_cand, w_ts))
        finally:
            w_ts.close()
        assert clock[0] >= 140.0
        assert len(reschedules) >= 4
        assert rec.last_media is not None

        # 2) 无成片时关开原始流开关（last_error_code='no_media', permanent_error_code='stopped_by_user'）-> 重开新 epoch
        tid = store.add_target("toggle-origin", auto_record=True, now=100.0)
        origin_ledger.configure(store, tid, enabled=True, min_tier=2, max_tier=5, now=100.0)
        observe_room(
            store,
            tid,
            ResolvedRoom("toggle-origin", RoomStatus.LIVE, "6001", anchor_uid="8601", nickname="开关测试"),
            now=110.0,
        )
        # 手动关掉原始流 -> 写入 stopped_by_user，并模拟 _finish 无成片覆盖 last_error_code='no_media'
        origin_ledger.configure(store, tid, enabled=False, min_tier=2, max_tier=5, now=120.0)
        with store.transaction() as db:
            db.execute(
                """UPDATE origin_stream_sessions
                   SET state='finished', writer_epoch=NULL, last_error_code='no_media',
                       permanent_error_code='stopped_by_user'
                   WHERE target_id=?""",
                (tid,),
            )
        # 重新打开原始流并观测在播 -> 必须自动递增 epoch=2 且清掉旧 stopped_by_user！
        origin_ledger.configure(store, tid, enabled=True, min_tier=2, max_tier=5, now=130.0)
        observe_room(
            store,
            tid,
            ResolvedRoom("toggle-origin", RoomStatus.LIVE, "6001", anchor_uid="8601", nickname="开关测试"),
            now=135.0,
        )
        reopened = store.row(
            "SELECT epoch, state, last_error_code, permanent_error_code FROM origin_stream_sessions WHERE target_id=?",
            (tid,),
        )
        assert reopened["epoch"] == 2
        assert reopened["state"] == "recording"
        assert reopened["permanent_error_code"] is None

        # 3) FLV 视频配置头切段后紧邻新音频配置头（首个音频包前）：不二次触发 pending_change 丢首段 GOP
        seg = FlvSegmenter()
        aac_media = tag(b"\xaf\1a", kind=8, stamp=10)
        avc2 = tag(b"\x17\0\0\0\0" + EXTRA[:-1] + b"\x81", kind=9, stamp=100)
        aac2 = tag(b"\xaf\0new", kind=8, stamp=100)
        key2 = tag(b"\x17\1\0\0\0\0\0\0\2\x65\x88", kind=9, stamp=100)
        delta2 = tag(b"\x27\1\0\0\0\0\0\0\1\x41", kind=9, stamp=140)
        aac2_media = tag(b"\xaf\1b", kind=8, stamp=140)

        # 第一段建立（含音视频头 + 关键帧 + 音频包），随后新视频头 -> 关键帧切段 -> 紧邻新音频头 -> 续写同段 delta + 音频
        out1 = list(seg.feed(EMPTY + KEY + aac_media + avc2 + key2 + aac2 + delta2 + aac2_media))
        cuts = [b for b in out1 if b.cut]
        assert len(cuts) == 1 and cuts[0].cut == "codec_change"
        # 验证新段保留了完整的 key2 + aac2 + delta2 + aac2_media，没有再次被 pending_change 吞掉
        cut_idx = out1.index(cuts[0])
        new_seg_bytes = b"".join(b.data for b in out1[cut_idx:])
        assert key2 in new_seg_bytes
        assert tag(b"\xaf\0new", kind=8, stamp=0) in new_seg_bytes
        assert delta2 in new_seg_bytes
        assert aac2_media in new_seg_bytes
    finally:
        store.close()


def test_t157_guest_ws_403_refreshes_ttwid_only_and_auth_ws_403_branches_on_user_me(tmp_path):
    """T157：纯游客 WS 403 只刷游客 ttwid；登录 WS 403 调 /user/me/：实锤失效全局降级，账号仍有效则仅单房临时游客 5 分钟试回。"""

    async def scenario():
        # 1) 纯游客 WS 403：仅刷游客 ttwid（tok-1 -> tok-2），绝不触碰登录凭据
        g_dir = tmp_path / "guest_403"
        g_dir.mkdir()
        mgr_g, _, tx_g = _capture_env(g_dir)
        tokens = ["guest-tok-1", "guest-tok-2"]
        mgr_g.guest_gate._ttwid_provider = lambda: tokens.pop(0) if tokens else "guest-tok-2"
        save_companion_config(
            mgr_g.runtime.config.data_dir,
            CompanionConfig(default_items=CompanionItems(gift=False, rank_thousand=False)),
        )
        ws_cookies = []
        orig_ws_g = tx_g.ws_connect

        class _Err403(Exception):
            status_code = 403

        @asynccontextmanager
        async def ws_403_once(req: PreparedRequest, *, timeout: float = 15.0):
            ws_cookies.append(req.headers.get("Cookie", ""))
            if len(ws_cookies) == 1:
                raise _Err403("403")
            async with orig_ws_g(req, timeout=timeout) as ws:
                yield ws

        tx_g.ws_connect = ws_403_once
        try:
            await mgr_g.sync_once()
            await _until(lambda: bool(tx_g.sockets and tx_g.sockets[0].sent), timeout=5)
            assert ws_cookies == ["ttwid=guest-tok-1", "ttwid=guest-tok-2"]
            assert mgr_g.credentials.public_status()["state"] == "valid"
            assert not mgr_g.gate.is_credential_invalid
        finally:
            await mgr_g.shutdown()
            mgr_g.store.close()

        # 2) 登录 WS 403 且 /webcast/user/me/ 确认账号仍有效：仅该受阻房切单房临时游客保底，他房正常登录，到期自动切回登录 WS
        a_dir = tmp_path / "auth_valid_fallback"
        a_dir.mkdir()
        mgr, t1, tx = _capture_env(a_dir)
        mgr.room_auth_retry_sec = 0.25
        mgr.verify_cooldown_sec = 0.0
        mgr.guest_gate._ttwid_provider = lambda: "guest-fallback-tok"

        # 额外加第 2 个正常房间 t2 (room 1300)
        t2 = mgr.store.add_target("live-b")
        with mgr.store.transaction() as db:
            db.execute("INSERT INTO companion_settings VALUES(?,1,?)", (t2, STARTED))
        observe_room(
            mgr.store,
            t2,
            ResolvedRoom("live-b", RoomStatus.LIVE, "1300", None, "正常主播", "9002"),
            STARTED,
        )

        me_calls = [0]
        block_1200_auth_ws = [True]
        ws_log = []
        orig_ws = tx.ws_connect

        async def handler(req: PreparedRequest) -> HttpResponse:
            if "/webcast/user/me/" in req.url:
                me_calls[0] += 1
                return HttpResponse(200, {}, _me_ok_json("777001", "正常号"))
            if "/webcast/im/fetch/" in req.url:
                rid = 1300 if "room_id=1300" in req.url else 1200
                return HttpResponse(200, {}, _build_im_fetch_body(rid))
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, _thousand_json())
            if "/ranklist/audience/" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            raise AssertionError(req.url)

        @asynccontextmanager
        async def selective_ws(req: PreparedRequest, *, timeout: float = 15.0):
            is_auth = "sessionid=" in req.headers.get("Cookie", "")
            rid = "1300" if "room_id=1300" in req.url else "1200"
            ws_log.append((rid, "auth" if is_auth else "guest"))
            if rid == "1200" and is_auth and block_1200_auth_ws[0]:
                raise _Err403("room 1200 auth ws blocked")
            async with orig_ws(req, timeout=timeout) as ws:
                yield ws

        tx.http_handler = handler
        tx.ws_connect = selective_ws
        try:
            await mgr.sync_once()
            await _until(
                lambda: ("1200", "guest") in ws_log and ("1300", "auth") in ws_log and me_calls[0] >= 1,
                timeout=5,
            )
            r1 = next(r for r in mgr._runners.values() if r.spec.room_id == "1200")
            r2 = next(r for r in mgr._runners.values() if r.spec.room_id == "1300")
            # 全站凭据与他房完全健康不受牵连
            assert mgr.credentials.public_status()["state"] == "valid"
            assert not mgr.gate.is_credential_invalid
            assert r1.writer.extra_meta.get("room_ws_fallback") == "guest_temp"
            assert "room_ws_fallback" not in r2.writer.extra_meta

            # 解除 1200 封禁 -> 5 分钟（缩短为 0.25s）保底计时到期后自动重探并切回登录 WS！
            block_1200_auth_ws[0] = False
            await _until(
                lambda: ws_log.count(("1200", "auth")) >= 2 and "room_ws_fallback" not in r1.writer.extra_meta,
                timeout=5,
            )
            assert any(g["reason"] == "room_auth_ws_guest_fallback" and g["recovered"] for g in r1.writer.gaps)
        finally:
            await mgr.shutdown()
            mgr.store.close()

        # 3) 登录 WS 403 且 /webcast/user/me/ 返回未登录 -> 全局 credential_invalid 并切 collecting_guest
        inv_dir = tmp_path / "auth_invalid"
        inv_dir.mkdir()
        mgr_i, _, tx_i = _capture_env(inv_dir)
        mgr_i.guest_gate._ttwid_provider = lambda: "guest-deg-tok"

        async def handler_inv(req: PreparedRequest) -> HttpResponse:
            if "/webcast/user/me/" in req.url:
                return HttpResponse(200, {}, json.dumps({"status_code": 0, "data": {"id": 0}}).encode())
            if "/webcast/im/fetch/" in req.url:
                return HttpResponse(200, {}, _build_im_fetch_body(1200))
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, _thousand_json())
            if "/ranklist/audience/" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            raise AssertionError(req.url)

        orig_ws_i = tx_i.ws_connect

        @asynccontextmanager
        async def ws_inv(req: PreparedRequest, *, timeout: float = 15.0):
            if "sessionid=" in req.headers.get("Cookie", ""):
                raise _Err403("403")
            async with orig_ws_i(req, timeout=timeout) as ws:
                yield ws

        tx_i.http_handler = handler_inv
        tx_i.ws_connect = ws_inv
        try:
            await mgr_i.sync_once()
            r_inv = next(iter(mgr_i._runners.values()))
            await _until(lambda: mgr_i.gate.is_credential_invalid and r_inv.state == "collecting_guest", timeout=5)
            assert mgr_i.credentials.public_status()["state"] == "invalid"
        finally:
            await mgr_i.shutdown()
            mgr_i.store.close()

    asyncio.run(scenario())


def test_t157_im_fetch_and_thousand_2x_biz_errors_trigger_user_me_verification(tmp_path):
    """T157：im/fetch 与千钻榜连续 2 次 HTTP 200 业务异常触发 /webcast/user/me/ 实锤并按结果分流。"""

    async def scenario():
        # 千钻榜连续 2 次非 10014 业务解析失败 -> 调 /user/me/ 确认失效 -> 全局 credential_invalid
        d1 = tmp_path / "thousand_2x"
        d1.mkdir()
        mgr, _, tx = _capture_env(d1)
        mgr.guest_gate._ttwid_provider = lambda: "guest-tok"
        me_hits = [0]

        async def handler(req: PreparedRequest) -> HttpResponse:
            if "/webcast/user/me/" in req.url:
                me_hits[0] += 1
                return HttpResponse(401, {}, b"")
            if "/webcast/im/fetch/" in req.url:
                return HttpResponse(200, {}, _build_im_fetch_body(1200))
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, json.dumps({"status_code": 20003, "data": {}}).encode())
            if "/ranklist/audience/" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            raise AssertionError(req.url)

        tx.http_handler = handler
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: runner.writer.audience34_changes >= 1, timeout=5)
            # 再补拉 1 次触发第 2 次业务错误
            await runner._fetch_rank_once("thousand", capture_phase="live")
            await _until(lambda: me_hits[0] >= 1 and mgr.gate.is_credential_invalid, timeout=5)
            assert runner.state == "collecting_guest"
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(scenario())


def test_t157_external_yaml_transient_lock_and_sqlite_busy_never_overwrite_invalid(tmp_path, monkeypatch):
    """T157：external_yaml 遇文件 PermissionError 或 directory.sqlite3 忙锁绝不覆写本机 invalid，优先复用内存缓存。"""
    data_dir = tmp_path / "data"
    lab_dir = tmp_path / "lab"
    lab_dir.mkdir(parents=True)
    ext_yaml = lab_dir / "A1-v1.yaml"
    ext_yaml.write_text(
        yaml.safe_dump({"version": 2, "account": {"cookie": "sessionid=EXT_COOKIE_OK;"}}, allow_unicode=True),
        encoding="utf-8",
    )
    dir_db = lab_dir / "directory.sqlite3"
    conn = sqlite3.connect(dir_db)
    conn.execute("CREATE TABLE credential(slot TEXT, number INT, version INT, path TEXT, state TEXT)")
    conn.execute("INSERT INTO credential VALUES('A', 1, 1, ?, 'verified')", (str(ext_yaml),))
    conn.commit()
    conn.close()

    store = CredentialStore(data_dir)
    store.save_verified(
        mode="external_yaml",
        cookie=None,
        source_path=str(lab_dir),
        account=VerifiedAccount(collector_uid="888001", sec_user_id="sec8", nickname="外部号"),
    )
    # 预热内存缓存
    warm = store.load_active()
    assert warm is not None and warm.state == "valid" and "EXT_COOKIE_OK" in warm.cookie

    # 1) 注入外部 YAML PermissionError：有热缓存时直接复用缓存，绝不覆写磁盘 YAML
    import src.companion.credentials as cred_mod

    orig_read_text = Path.read_text

    def deny_ext_yaml(self, *args, **kwargs):
        if self.resolve() == ext_yaml.resolve():
            raise PermissionError(13, "sharing violation")
        return orig_read_text(self, *args, **kwargs)

    # 改变外部文件 mtime 触发重读分支
    monkeypatch.setattr(store, "_external_stamps", lambda s, y: ("changed",))
    monkeypatch.setattr(Path, "read_text", deny_ext_yaml)
    cached_again = store.load_active()
    assert cached_again is not None and cached_again.state == "valid" and "EXT_COOKIE_OK" in cached_again.cookie
    assert yaml.safe_load(store.path.read_text(encoding="utf-8"))["state"] == "valid"

    # 冷启动新实例（无内存缓存）遇 PermissionError -> 抛 transient=True 异常，仍不覆写本机 YAML
    cold_store = CredentialStore(data_dir)
    with pytest.raises(CredentialError) as exc_info:
        cold_store.load_active()
    assert exc_info.value.transient is True
    assert yaml.safe_load(store.path.read_text(encoding="utf-8"))["state"] == "valid"

    # 2) 注入 directory.sqlite3 SQLITE_BUSY：同样 transient=True，不覆写本机 YAML
    monkeypatch.setattr(Path, "read_text", orig_read_text)
    monkeypatch.setattr(
        cred_mod.sqlite3,
        "connect",
        lambda *a, **kw: (_ for _ in ()).throw(sqlite3.OperationalError("database is locked")),
    )
    with pytest.raises(CredentialError) as exc_info2:
        cold_store.load_active()
    assert exc_info2.value.transient is True
    assert yaml.safe_load(store.path.read_text(encoding="utf-8"))["state"] == "valid"


def test_t157_gate_timeout_counts_only_after_lock_and_cooldown_sleep(tmp_path):
    """T157：门禁 15s 限流冷却 + 2s 实际 HTTP 耗时在 timeout=10s 下正常成功；真实 HTTP 挂超 10s 才报 TimeoutError。"""

    async def scenario():
        clock = [100.0]

        async def fake_sleep(sec):
            clock[0] += sec

        limiter = SharedRateLimiter(monotonic=lambda: clock[0])
        # 预置 15 秒限流冷却
        limiter.trigger(15.0, now=clock[0])

        cred_store = CredentialStore(tmp_path)
        cred_store.save_verified(
            mode="inline",
            cookie="sessionid=OK",
            source_path=None,
            account=VerifiedAccount("777", None, "号"),
        )
        tx = SyntheticTransport()

        async def fast_2s(req, *, timeout=10.0):
            await asyncio.sleep(0.05)
            return HttpResponse(200, {}, b'{"ok":true}')

        tx.http_handler = fast_2s
        gate = AccountGate(
            cred_store,
            tx,
            rate_limiter=limiter,
            min_interval_provider=lambda: 1.5,
            monotonic=lambda: clock[0],
            sleep=fake_sleep,
        )
        guest = GuestGate(
            tx,
            rate_limiter=limiter,
            ttwid_provider=lambda: "tok-1",
            min_interval_sec=0.5,
            monotonic=lambda: clock[0],
            sleep=fake_sleep,
        )

        # Auth 门禁：15s 冷却睡眠不计入 10s HTTP 超时 -> 成功！
        r1 = await gate.http_get(PreparedRequest("https://example.invalid/a", {}), timeout=0.5)
        assert r1.status == 200 and clock[0] >= 115.0

        # Guest 门禁：再设 15s 冷却睡眠 -> 同样不计入 0.5s HTTP 超时 -> 成功！
        limiter.trigger(15.0, now=clock[0])
        r2 = await guest.http_get(lambda c: PreparedRequest("https://example.invalid/g", {"Cookie": c}), timeout=0.5)
        assert r2.status == 200 and clock[0] >= 130.0

        # 真实 HTTP 卡死超过 timeout -> 必须准确抛出 TimeoutError
        async def hang(req, *, timeout=10.0):
            await asyncio.sleep(2.0)
            return HttpResponse(200, {}, b"{}")

        tx.http_handler = hang
        with pytest.raises(TimeoutError):
            await gate.http_get(PreparedRequest("https://example.invalid/hang", {}), timeout=0.1)

    asyncio.run(scenario())


def test_t157_t151_batch_corrupt_gzip_frame_isolation_rank_partial_line_and_pk_milestone_room_id(tmp_path):
    """T157：16 帧合并批第 5 帧损坏 gzip 仅跳过坏帧、其余 15 帧落盘回 ACK；历史榜残行换行隔离；PK 里程碑顶层 room_id 固定本房。"""
    proto = load_webcast_proto()

    def make_chat_frame(seq: int) -> bytes:
        resp = proto.Response()
        resp.need_ack = True
        resp.internal_ext = f"ext-{seq}"
        resp.cursor = f"cur-{seq}"
        m = resp.messages.add()
        m.method = "WebcastChatMessage"
        m.msg_id = 1000 + seq
        chat = proto.ChatMessage()
        chat.common.room_id = 1200
        chat.common.create_time = 1763640550000 + seq * 10
        chat.user.CopyFrom(_make_user(proto, 6000 + seq, f"MS4wLjAB_{seq}", f"观众{seq}"))
        chat.content = f"消息-{seq}"
        m.payload = chat.SerializeToString()

        frame = proto.PushFrame()
        frame.logId = 500 + seq
        frame.payloadType = "msg"
        frame.payload = gzip.compress(resp.SerializeToString())
        return frame.SerializeToString()

    def make_corrupt_gzip_frame() -> bytes:
        frame = proto.PushFrame()
        frame.logId = 999
        frame.payloadType = "msg"
        frame.payload = b"\x1f\x8b\x08\x00CORRUPT_GZIP_GARBAGE"
        return frame.SerializeToString()

    async def scenario():
        d = tmp_path / "batch_iso"
        d.mkdir()
        mgr, _, tx = _capture_env(d)
        frames = [make_corrupt_gzip_frame() if i == 5 else make_chat_frame(i) for i in range(1, 17)]
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: bool(tx.sockets and tx.sockets[0].sent) and runner.writer.directory is not None, timeout=5)
            before_count = runner.writer.message_count
            acks = await runner._prepare_acks_batch(frames, None)
            # 16 帧中第 5 帧损坏被隔离，其余 15 帧全部落盘且返回 15 个 ACK
            assert len(acks) == 15
            assert runner.writer.message_count == before_count + 15
            runner.writer.flush_messages()
            lines = (runner.writer.directory / MESSAGES_FILE).read_text(encoding="utf-8").splitlines()
            contents = {json.loads(ln)["content"] for ln in lines}
            for i in range(1, 17):
                if i == 5:
                    assert f"消息-{i}" not in contents
                else:
                    assert f"消息-{i}" in contents
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(scenario())

    # 2) rank_34_history.jsonl 末尾断电无换行残行 -> 追加新快照前自动换行隔离
    comp_dir = tmp_path / "rank_partial"
    session_dir = comp_dir / "anchor" / "2026-12-25_1200_1200"
    writer = CompanionArchiveWriter(
        recording_root=comp_dir,
        room_id="1200",
        session_key="room:1200",
        anchor_uid="9001",
        web_rid="live-a",
        nickname="主播",
        formal_session_dir=session_dir,
        started_at=STARTED,
    )
    hist_path = session_dir / "伴随数据" / AUDIENCE34_HISTORY_FILE
    hist_path.parent.mkdir(parents=True, exist_ok=True)
    hist_path.write_bytes(b'{"partial_broken_line": true')  # 无尾随换行
    snap = parse_audience34_rank(_audience34_json(score="900"), observed_at=STARTED + 10, capture_phase="live")
    assert writer.record_rank(snap) is True
    writer.flush_ranks()
    raw_lines = hist_path.read_text(encoding="utf-8").splitlines()
    assert len(raw_lines) == 2
    assert raw_lines[0].startswith('{"partial_broken_line": true')
    parsed_new = json.loads(raw_lines[1])
    assert parsed_new["change_seq"] == 1 and parsed_new["capture_phase"] == "live"

    # 3) PK 公屏里程碑顶层 room_id 恒等于录制主播本房 room_id，异房号记入 detail.source_room_id
    milestone = build_pk_milestone_message(
        {
            "kind": "start",
            "milestone": "start",
            "battle_id": "b-1",
            "channel_id": "c-1",
            "room_id": "999999",
            "anchors": [{"anchor_id": "9001", "nickname": "本房主播"}],
        },
        method="WebcastLinkMicBattle",
        message_id="m-1",
        room_id="1200",
        received_at=STARTED,
    )
    assert milestone is not None
    assert milestone["room_id"] == "1200"
    assert milestone["detail"]["source_room_id"] == "999999"
