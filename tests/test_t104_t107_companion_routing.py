"""T104 + T107 伴随采集 9 项开关、30 在线榜、点赞游客提取与游客／登录双通道分流端到端集成测试。"""

from __future__ import annotations

import asyncio
import gzip
import json
from pathlib import Path
from types import SimpleNamespace
import uuid

from fastapi.testclient import TestClient
import pytest

from console_helpers import TestRuntime, observe_room
from src.companion.account_gate import AccountGate, GateError, GuestGate, SharedRateLimiter
from src.companion.archive_writer import (
    AUDIENCE30_HISTORY_FILE,
    AUDIENCE30_LATEST_FILE,
    AUDIENCE34_HISTORY_FILE,
    LIKE_VISITORS_FILE,
    MESSAGES_FILE,
    META_FILE,
    THOUSAND_HISTORY_FILE,
)
from src.companion.config import (
    CompanionConfig,
    CompanionItems,
    load_companion_config,
    save_companion_config,
    set_target_companion_items,
)
from src.companion.credentials import CredentialStore
from src.companion.manager import CompanionManager
from src.companion.protocol import HttpResponse, PreparedRequest, load_webcast_proto
from src.companion.visitor_index import search_visitors
from src.mvp.room_resolver import ResolvedRoom, RoomStatus
from src.orchestrator import baidu_evidence, baidu_rounds, recording_archive as archive
from src.orchestrator.server import ServerConfig, create_app
from src.orchestrator.storage import Store
from test_companion_capture import (
    LOCAL_HEADERS,
    SyntheticTransport,
    _audience34_json,
    _build_all_message_types_frame,
    _build_im_fetch_body,
    _capture_env,
    _make_user,
    _me_ok_json,
    _set_account,
    _thousand_json,
    _until,
)
from test_session_deliveries import STARTED, add_job, room


def _audience30_json(uid: str = "4001", nickname: str = "在线观众甲") -> bytes:
    return json.dumps(
        {
            "status_code": 0,
            "data": {
                "total": 0,
                "has_more": False,
                "ranks": [
                    {
                        "rank": 1,
                        "score": "0",
                        "exactly_score": "0",
                        "score_description": "0",
                        "user": {
                            "id_str": uid,
                            "sec_uid": f"MS4wLjAB_{uid}",
                            "nickname": nickname,
                            "pay_grade": {"level": 28},
                            "fans_club": {"data": {"level": 9, "anchor_id": "9001"}},
                        },
                    }
                ],
            },
        },
        ensure_ascii=False,
    ).encode("utf-8")


def _build_likes_and_chat_frame(room_id: int) -> bytes:
    """构造含 1 条聊天 + 4 条点赞（3 条来自同一人，1 条来自另一人）的 PushFrame。"""
    proto = load_webcast_proto()
    resp = proto.Response()
    resp.need_ack = True
    resp.internal_ext = "ext-like-1"
    resp.cursor = "cur-like-1"

    chat = proto.ChatMessage()
    chat.common.room_id = room_id
    chat.common.create_time = 1763640550000
    chat.user.CopyFrom(_make_user(proto, 5000, "MS4wLjAB_chat", "发言观众"))
    chat.content = "纯聊天消息"
    m0 = resp.messages.add()
    m0.method = "WebcastChatMessage"
    m0.msg_id = 100
    m0.payload = chat.SerializeToString()

    for idx, (uid, sec, nick) in enumerate(
        [
            (5001, "MS4wLjAB_like1", "点赞大佬"),
            (5001, "MS4wLjAB_like1", "点赞大佬"),
            (5001, "MS4wLjAB_like1", "点赞大佬"),
            (5002, "MS4wLjAB_like2", "路过点赞"),
        ],
        start=1,
    ):
        like = proto.LikeMessage()
        like.common.room_id = room_id
        like.common.create_time = 1763640550000 + idx * 100
        like.user.CopyFrom(_make_user(proto, uid, sec, nick))
        like.count = 10 * idx
        ml = resp.messages.add()
        ml.method = "WebcastLikeMessage"
        ml.msg_id = 100 + idx
        ml.payload = like.SerializeToString()

    frame = proto.PushFrame()
    frame.logId = 99
    frame.payloadType = "msg"
    frame.payload = gzip.compress(resp.SerializeToString())
    return frame.SerializeToString()


def test_intentional_pure_guest_mode_and_rank30_no_score_and_no_after_end(tmp_path):
    """主动关闭礼物与千钻榜：无登录凭据下零告警、零 im/fetch、34/30 榜走纯游客，30 榜无分值且下播不补拉。"""

    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        mgr.credentials.clear()
        mgr.notify_credential_updated()
        mgr.guest_gate._ttwid_provider = lambda: "guest-tok-1"
        save_companion_config(
            mgr.runtime.config.data_dir,
            CompanionConfig(
                audience30_interval_sec=30,
                default_items=CompanionItems(gift=False, rank_thousand=False),
            ),
        )
        rank_requests: list[tuple[str, str]] = []

        async def handler(req: PreparedRequest) -> HttpResponse:
            cookie = req.headers.get("Cookie", "")
            if "/webcast/ranklist/audience/" in req.url:
                if "rank_type=30" in req.url:
                    rank_requests.append(("30", cookie))
                    return HttpResponse(200, {}, _audience30_json())
                if "rank_type=34" in req.url:
                    rank_requests.append(("34", cookie))
                    return HttpResponse(200, {}, _audience34_json())
            raise AssertionError(f"纯游客模式不应发出该请求: {req.url}")

        tx.http_handler = handler
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(
                lambda: tx.sockets
                and tx.sockets[0].sent
                and runner.writer.audience34_changes >= 1
                and runner.writer.audience30_changes >= 1
            )
            assert runner.state == "collecting"
            assert runner.last_error_code is None
            assert runner.writer.extra_meta["channel_mode"] == "guest_only"
            # WS 直连：不经 im/fetch，空 cursor/internal_ext，仅带游客 ttwid
            assert len(tx.ws_calls) == 1
            assert "ttwid=guest-tok-1" in tx.ws_calls[0].headers["Cookie"]
            assert "sessionid=" not in tx.ws_calls[0].headers["Cookie"]
            assert "cursor=&" in tx.ws_calls[0].url
            assert all(c == "ttwid=guest-tok-1" for _, c in rank_requests)
            assert not any("im/fetch" in r.url or "paygrade_seats" in r.url for r in tx.http_calls)

            # 30 榜落盘不含分值，且原始报文按段归档
            comp_dir = runner.writer.directory
            assert comp_dir is not None
            r30_latest = json.loads((comp_dir / AUDIENCE30_LATEST_FILE).read_text(encoding="utf-8"))
            assert len(r30_latest["entries"]) == 1
            row30 = r30_latest["entries"][0]
            assert row30["uid"] == "4001" and row30["nickname"] == "在线观众甲"
            assert row30["pay_grade_level"] == 28 and row30["fans_club_level"] == 9
            assert row30["score"] is None and row30["exactly_score"] is None
            assert row30["score_description"] is None and row30["gap_description"] is None
            assert list((comp_dir / "raw").glob("rank_30_*.jsonl.gz"))

            # 自然下播：仅 34 榜补拉 after_end，30 榜绝不补拉
            before_30 = sum(1 for k, _ in rank_requests if k == "30")
            before_34 = sum(1 for k, _ in rank_requests if k == "34")
            for dt in (20, 35):
                observe_room(mgr.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED + dt)
            await mgr.sync_once()
            await asyncio.wait_for(runner.task, 5)
            after_30 = sum(1 for k, _ in rank_requests if k == "30")
            after_34 = sum(1 for k, _ in rank_requests if k == "34")
            assert after_34 == before_34 + 1
            assert after_30 == before_30
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


def test_hybrid_mode_keeps_rank34_and_rank30_strictly_on_guest_channel(tmp_path):
    """全 9 项开启且本机有有效登录凭据：34 榜与 30 榜依然始终走纯游客，绝不携带登录 Cookie。"""

    async def run():
        mgr, _, tx = _capture_env(tmp_path)
        mgr.guest_gate._ttwid_provider = lambda: "guest-only-cookie"
        seen: list[tuple[str, str]] = []

        async def handler(req: PreparedRequest) -> HttpResponse:
            cookie = req.headers.get("Cookie", "")
            if "/im/fetch/" in req.url:
                seen.append(("im_fetch", cookie))
                return HttpResponse(200, {}, _build_im_fetch_body(1200))
            if "/paygrade_seats/" in req.url:
                seen.append(("thousand", cookie))
                return HttpResponse(200, {}, _thousand_json())
            if "rank_type=34" in req.url:
                seen.append(("rank34", cookie))
                return HttpResponse(200, {}, _audience34_json())
            if "rank_type=30" in req.url:
                seen.append(("rank30", cookie))
                return HttpResponse(200, {}, _audience30_json())
            raise AssertionError(req.url)

        tx.http_handler = handler
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(
                lambda: runner.writer.thousand_changes >= 1
                and runner.writer.audience34_changes >= 1
                and runner.writer.audience30_changes >= 1
                and tx.sockets
                and tx.sockets[0].sent
            )
            by_kind = {}
            for kind, cookie in seen:
                by_kind.setdefault(kind, []).append(cookie)
            assert all("sessionid=test_777001" in c for c in by_kind["im_fetch"])
            assert all("sessionid=test_777001" in c for c in by_kind["thousand"])
            assert all(c == "ttwid=guest-only-cookie" for c in by_kind["rank34"])
            assert all(c == "ttwid=guest-only-cookie" for c in by_kind["rank30"])
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


def test_guest_never_falls_back_to_login_and_bidirectional_429_503_cooldown(tmp_path):
    """游客刷新失败绝不借登录 Cookie；Auth 与 Guest 任一侧遇 429 或带 Retry-After 的 503 双向联动冷却。"""

    async def run():
        now = [100.0]
        limiter = SharedRateLimiter(monotonic=lambda: now[0])
        tx = SyntheticTransport()
        store = CredentialStore(tmp_path)
        store.save_verified(
            mode="inline",
            cookie="sessionid=SECRET_LOGIN_ONLY",
            source_path=None,
            account=SimpleNamespace(collector_uid="777001", nickname="登录号", sec_user_id=None),
        )
        auth_gate = AccountGate(store, tx, rate_limiter=limiter, min_interval_provider=lambda: 0.0, monotonic=lambda: now[0])
        tokens = iter(["tok-1", "tok-2"])
        guest_gate = GuestGate(
            tx,
            rate_limiter=limiter,
            ttwid_provider=lambda: next(tokens),
            min_interval_sec=0.0,
            monotonic=lambda: now[0],
        )

        # 1) 游客遇 403 -> 仅刷新内存 ttwid 重试，绝不借用登录 Cookie，也不污染登录凭据状态
        guest_cookies: list[str] = []

        async def handle_guest_refresh(req: PreparedRequest) -> HttpResponse:
            guest_cookies.append(req.headers.get("Cookie", ""))
            if len(guest_cookies) == 1:
                return HttpResponse(403, {}, b"")
            return HttpResponse(200, {}, b'{"status_code":0}')

        tx.http_handler = handle_guest_refresh
        resp = await guest_gate.http_get(lambda c: PreparedRequest("https://live.douyin.com/r34", {"Cookie": c}))
        assert resp.status == 200
        assert guest_cookies == ["ttwid=tok-1", "ttwid=tok-2"]
        assert all("SECRET_LOGIN_ONLY" not in c for c in guest_cookies)
        assert not auth_gate.is_credential_invalid

        # 2) Guest 遇 429 -> Auth 同步进入冷却
        async def handle_429(_: PreparedRequest) -> HttpResponse:
            return HttpResponse(429, {"Retry-After": "8"}, b"")

        tx.http_handler = handle_429
        with pytest.raises(GateError) as err429:
            await guest_gate.http_get(lambda c: PreparedRequest("https://live.douyin.com/r34", {"Cookie": c}))
        assert err429.value.code == "rate_limited"
        assert auth_gate.is_rate_limited and auth_gate.cooldown_remaining() == pytest.approx(8.0)

        # 冷却结束后，Auth 遇带 Retry-After 的 503 -> Guest 同步冷却
        now[0] += 10.0
        assert not guest_gate.is_rate_limited

        async def handle_503_ra(_: PreparedRequest) -> HttpResponse:
            return HttpResponse(503, {"Retry-After": "15"}, b"")

        tx.http_handler = handle_503_ra
        with pytest.raises(GateError) as err503:
            await auth_gate.http_get(PreparedRequest("https://live.douyin.com/pay", {"Cookie": "sessionid=SECRET_LOGIN_ONLY"}))
        assert err503.value.code == "rate_limited"
        assert guest_gate.is_rate_limited and guest_gate.cooldown_remaining() == pytest.approx(15.0)

        # 冷却结束后，无 Retry-After 的普通 503 不触发全局冷却
        now[0] += 20.0

        async def handle_plain_503(_: PreparedRequest) -> HttpResponse:
            return HttpResponse(503, {}, b"")

        tx.http_handler = handle_plain_503
        with pytest.raises(GateError) as plain503:
            await auth_gate.http_get(PreparedRequest("https://live.douyin.com/pay", {"Cookie": "sessionid=SECRET_LOGIN_ONLY"}))
        assert plain503.value.code == "http_error"
        assert not guest_gate.is_rate_limited and not auth_gate.is_rate_limited

    asyncio.run(run())


def test_credential_expiry_degrades_to_collecting_guest_and_auto_upgrades(tmp_path):
    """开全 9 项但中途 401：自动降级 collecting_guest 保住非登录项，更新凭据后自动回升 collecting 并闭合缺口。"""

    async def run():
        mgr, _, tx = _capture_env(tmp_path)
        mgr.guest_gate._ttwid_provider = lambda: "guest-fallback-tok"
        auth_ok = [False]
        tx.ws_frames = [_build_all_message_types_frame(1200), _build_all_message_types_frame(1200)]

        async def handler(req: PreparedRequest) -> HttpResponse:
            if "/im/fetch/" in req.url:
                if not auth_ok[0]:
                    return HttpResponse(401, {}, b"")
                return HttpResponse(200, {}, _build_im_fetch_body(1200))
            if "/paygrade_seats/" in req.url:
                if not auth_ok[0]:
                    return HttpResponse(401, {}, b"")
                return HttpResponse(200, {}, _thousand_json())
            if "rank_type=30" in req.url:
                return HttpResponse(200, {}, _audience30_json())
            if "rank_type=34" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            raise AssertionError(req.url)

        tx.http_handler = handler
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(
                lambda: runner.state == "collecting_guest"
                and runner.writer.audience34_changes >= 1
                and runner.writer.audience30_changes >= 1
                and runner.writer.message_count >= 8
            )
            assert runner.writer.thousand_changes == 0
            assert runner.writer.extra_meta["channel_mode"] == "guest_degraded"
            assert "ttwid=guest-fallback-tok" in tx.ws_calls[0].headers["Cookie"]

            # 本机更新有效凭据 -> 自动回升登录态，千钻榜与登录 WS 恢复，credential_degraded 缺口闭合
            auth_ok[0] = True
            _set_account(mgr, "777002")
            await _until(
                lambda: runner.state == "collecting"
                and runner.writer.thousand_changes >= 1
                and len(tx.ws_calls) >= 2
                and "sessionid=test_777002" in tx.ws_calls[-1].headers["Cookie"]
            )
            assert runner.writer.extra_meta["channel_mode"] == "hybrid"
            degraded_gaps = [g for g in runner.writer.gaps if g["reason"] == "credential_degraded"]
            assert len(degraded_gaps) == 1 and degraded_gaps[0]["recovered"] is True
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


def test_like_visitors_deduped_into_visitors_and_annual_index_without_polluting_messages(tmp_path):
    """点赞游客经去重轻档入本场 visitors.jsonl 与自然年索引库，messages.jsonl 绝不含点赞。"""

    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        mgr.credentials.clear()
        mgr.notify_credential_updated()
        mgr.guest_gate._ttwid_provider = lambda: "guest-like-tok"
        save_companion_config(
            mgr.runtime.config.data_dir,
            CompanionConfig(default_items=CompanionItems(gift=False, rank_thousand=False, rank_34=False, rank_30=False)),
        )
        tx.ws_frames = [_build_likes_and_chat_frame(1200)]
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: runner.writer.message_count >= 1 and runner.writer.like_visitor_count >= 2)
            comp_dir = runner.writer.directory
            assert comp_dir is not None

            # 4 条点赞（3 条重复 + 1 条新人）在 like_visitors.jsonl 仅落盘 2 行，messages.jsonl 仅 1 行聊天
            msg_lines = [json.loads(line) for line in (comp_dir / MESSAGES_FILE).read_text(encoding="utf-8").splitlines() if line]
            assert len(msg_lines) == 1 and msg_lines[0]["event_type"] == "chat"
            like_lines = [json.loads(line) for line in (comp_dir / LIKE_VISITORS_FILE).read_text(encoding="utf-8").splitlines() if line]
            assert len(like_lines) == 2
            assert {row["user"]["uid"] for row in like_lines} == {"5001", "5002"}

            # 自然下播封口 -> 汇入 visitors.jsonl 与自然年观众索引库
            for dt in (20, 35):
                observe_room(mgr.store, target, ResolvedRoom("live-a", RoomStatus.ENDED, "1200"), STARTED + dt)
            await mgr.sync_once()
            await asyncio.wait_for(runner.task, 5)

            visitors = [json.loads(line) for line in (comp_dir / "visitors.jsonl").read_text(encoding="utf-8").splitlines() if line]
            uids = {v.get("uid"): v for v in visitors}
            assert "5001" in uids and uids["5001"]["nickname"] == "点赞大佬"
            assert "5002" in uids and uids["5002"]["nickname"] == "路过点赞"
            found = search_visitors(mgr.runtime.config.data_dir, q="点赞大佬")
            assert found["total"] == 1 and found["items"][0]["uid"] == "5001"
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


def test_all_ws_disabled_runs_ranks_only_and_midstream_hot_reload_switches_ws_mode(tmp_path):
    """全关 WS 项不开 WS 仍靠榜单推进至 collecting；录中开启礼物平滑重连切至登录 WS 并记缺口。"""

    async def run():
        mgr, target, tx = _capture_env(tmp_path)
        mgr.guest_gate._ttwid_provider = lambda: "guest-hot-tok"
        # 阶段 1：全部 6 个 WS 项关闭，仅开启 34 榜与 30 榜
        set_target_companion_items(
            mgr.runtime.config.data_dir,
            target,
            CompanionItems(
                chat=False, member=False, gift=False, social=False, fansclub=False, pk=False, like_visitors=False,
                rank_thousand=False, rank_34=True, rank_30=True,
            ),
        )

        async def handler(req: PreparedRequest) -> HttpResponse:
            if "/im/fetch/" in req.url:
                return HttpResponse(200, {}, _build_im_fetch_body(1200))
            if "rank_type=30" in req.url:
                return HttpResponse(200, {}, _audience30_json())
            if "rank_type=34" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, _thousand_json())
            raise AssertionError(req.url)

        tx.http_handler = handler
        tx.ws_frames = [_build_all_message_types_frame(1200), _build_all_message_types_frame(1200)]
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: runner.state == "collecting" and runner.writer.audience34_changes >= 1 and runner.writer.audience30_changes >= 1)
            assert not tx.ws_calls
            assert not any("im/fetch" in r.url for r in tx.http_calls)

            # 阶段 2：录中启用纯游客弹幕（不开礼物）-> 立刻建纯游客 WS，且过滤掉进场/礼物
            set_target_companion_items(
                mgr.runtime.config.data_dir,
                target,
                CompanionItems(
                    chat=True, member=False, gift=False, social=False, fansclub=False, like_visitors=False,
                    rank_thousand=False, rank_34=True, rank_30=True,
                ),
            )
            mgr.notify_config_updated()
            await _until(lambda: len(tx.ws_calls) == 1 and runner.writer.message_count >= 2)
            assert "ttwid=guest-hot-tok" in tx.ws_calls[0].headers["Cookie"]
            msg_types = [
                json.loads(line)["event_type"]
                for line in (runner.writer.directory / MESSAGES_FILE).read_text(encoding="utf-8").splitlines()
                if line
            ]
            assert set(msg_types) <= {"chat", "emoji_chat"}

            # 阶段 3：录中再开启礼物 -> 平滑重连切换为登录态 WS 并记录 ws_mode_switched 缺口
            set_target_companion_items(
                mgr.runtime.config.data_dir,
                target,
                CompanionItems(
                    chat=True, member=False, gift=True, social=False, fansclub=False, like_visitors=False,
                    rank_thousand=False, rank_34=True, rank_30=True,
                ),
            )
            mgr.notify_config_updated()
            await _until(
                lambda: len(tx.ws_calls) >= 2
                and "sessionid=test_777001" in tx.ws_calls[-1].headers["Cookie"]
                and any(g["reason"] == "ws_mode_switched" and g["recovered"] is True for g in runner.writer.gaps)
            )
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(run())


def test_api_contracts_global_target_overrides_rank30_and_collecting_guest_tasks(tmp_path):
    """Seam 2：FastAPI TestClient 验证全局设置、局域网单主播覆盖、422 全关拦截、30 榜读取与 collecting_guest 聚合。"""
    data_dir = tmp_path / "data"
    root = tmp_path / "recordings"
    store = Store(data_dir / "state.sqlite3")
    config = ServerConfig(data_dir=data_dir, output_dir=root)
    runtime = TestRuntime(store)
    tx = SyntheticTransport()
    app = create_app(config, runtime=runtime, companion_transport=tx)
    try:
        with TestClient(app, base_url="http://127.0.0.1:8000", client=("127.0.0.1", 50100)) as local_client:
            # 1) 默认设置包含 audience30_interval_sec=30 与 9 项全开 default_items
            res = local_client.get("/api/local/companion/settings", headers=LOCAL_HEADERS)
            assert res.status_code == 200
            body = res.json()
            assert body["audience30_interval_sec"] == 30
            assert all(body["default_items"].values()) and len(body["default_items"]) == 10

            # 2) 全关 9 项被 422 拒绝，周期 < 10 被 422 拒绝
            all_off = {k: False for k in body["default_items"]}
            bad_off = local_client.put(
                "/api/local/companion/settings",
                headers=LOCAL_HEADERS,
                json={
                    "thousand_interval_sec": 60,
                    "audience34_interval_sec": 120,
                    "audience30_interval_sec": 30,
                    "http_min_interval_sec": 1.5,
                    "merge_grace_sec": 300,
                    "save_raw_archive": True,
                    "default_items": all_off,
                },
            )
            assert bad_off.status_code == 422

            bad_int = local_client.put(
                "/api/local/companion/settings",
                headers=LOCAL_HEADERS,
                json={
                    "thousand_interval_sec": 60,
                    "audience34_interval_sec": 120,
                    "audience30_interval_sec": 5,
                    "http_min_interval_sec": 1.5,
                    "merge_grace_sec": 300,
                    "save_raw_archive": True,
                    "default_items": body["default_items"],
                },
            )
            assert bad_int.status_code == 422

            # 3) 新增主播并经由局域网口径设置单主播覆盖（纯游客模式，不重入 lifespan）
            tid = store.add_target("live-guest", auto_record=True)
            guest_items = {**body["default_items"], "gift": False, "rank_thousand": False}
            lan_client = TestClient(app, base_url="http://192.168.1.9:8000", client=("192.168.1.9", 50200))
            # 局域网全关仍 422
            assert lan_client.patch(
                f"/api/targets/{tid}",
                headers={"Idempotency-Key": str(uuid.uuid4())},
                json={"companion_items_override": all_off},
            ).status_code == 422

            cmd_id = lan_client.patch(
                f"/api/targets/{tid}",
                headers={"Idempotency-Key": str(uuid.uuid4())},
                json={"companion_items_override": guest_items},
            ).json()["command_id"]
            with store.transaction() as db:
                cmd = store.row("SELECT * FROM commands WHERE id=?", (cmd_id,))
                db.execute("UPDATE commands SET status='running',started_at=10 WHERE id=?", (cmd_id,))
                store.complete_command(cmd_id, store.apply_control(cmd, 10), now=10)

            listed = lan_client.get("/api/targets").json()["items"]
            t_row = next(x for x in listed if x["id"] == tid)
            assert t_row["companion_items_override"] == guest_items
            assert t_row["effective_companion_items"] == guest_items
            assert t_row["companion_needs_login"] is False

            # 4) 保存全局设置不丢失单主播覆盖
            upd = local_client.put(
                "/api/local/companion/settings",
                headers=LOCAL_HEADERS,
                json={
                    "thousand_interval_sec": 45,
                    "audience34_interval_sec": 90,
                    "audience30_interval_sec": 20,
                    "http_min_interval_sec": 1.5,
                    "merge_grace_sec": 300,
                    "save_raw_archive": True,
                    "default_items": body["default_items"],
                },
            )
            assert upd.status_code == 200 and upd.json()["audience30_interval_sec"] == 20
            assert load_companion_config(data_dir).target_items[tid].needs_login() is False

            # 5) 写入带 rank_30 与 collecting_guest 的场次档案 -> 验证 ranks/audience30 与 /api/tasks 聚合
            session_dir = archive.resolve_room_directory(store, root, "9001", "2200", "主播甲", STARTED, "room:2200")
            comp_dir = session_dir / "伴随数据"
            comp_dir.mkdir(parents=True, exist_ok=True)
            (comp_dir / META_FILE).write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "room_id": "2200",
                        "session_key": "room:2200",
                        "anchor_uid": "9001",
                        "started_at": STARTED,
                        "state": "collecting_guest",
                        "channel_mode": "guest_degraded",
                        "effective_items": body["default_items"],
                        "message_count": 3,
                        "audience30_changes": 1,
                        "audience30_updated_at": STARTED + 30,
                        "gaps": [],
                        "segments": [],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            r30_snap = {
                "source": "audience30",
                "capture_phase": "live",
                "change_seq": 1,
                "observed_at": STARTED + 30,
                "observed_at_bj": "2026-12-21T09:00:30.000+08:00",
                "last_checked_at": STARTED + 30,
                "last_changed_at": STARTED + 30,
                "entries": [
                    {
                        "rank": "1",
                        "uid": "4001",
                        "sec_uid": "MS4wLjAB_4001",
                        "webcast_uid": None,
                        "nickname": "在线甲",
                        "hidden": False,
                        "mystery_man": 1,
                        "score": None,
                        "exactly_score": None,
                        "score_description": None,
                        "gap_description": None,
                        "pay_grade_level": 20,
                    }
                ],
            }
            (comp_dir / AUDIENCE30_HISTORY_FILE).write_text(json.dumps(r30_snap, ensure_ascii=False) + "\n", encoding="utf-8")
            (comp_dir / AUDIENCE30_LATEST_FILE).write_text(json.dumps(r30_snap, ensure_ascii=False) + "\n", encoding="utf-8")
            with store.transaction() as db:
                db.execute("INSERT OR REPLACE INTO companion_settings VALUES(?,1,?)", (tid, STARTED))
                db.execute(
                    """INSERT INTO companion_sessions
                       (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                        message_count, gap_count, last_error_code, last_error_detail, started_at, updated_at)
                       VALUES (?,?,?,?,?,'collecting_guest',?,3,0,'credential_unconfigured','未配置凭据',?,?)""",
                    (tid, "room:2200", "2200", "9001", "live-guest", str(comp_dir), STARTED, STARTED + 30),
                )

            ranks30 = local_client.get(f"/api/companion/rooms/{tid}/2200/ranks/audience30")
            assert ranks30.status_code == 200
            r30_data = ranks30.json()
            assert r30_data["source"] == "audience30"
            assert len(r30_data["snapshot"]["entries"]) == 1
            assert r30_data["snapshot"]["entries"][0]["score"] is None

            tasks_res = local_client.get("/api/tasks", params={"active": "true", "has_issue": "true"})
            assert tasks_res.status_code == 200
            t_items = tasks_res.json()["items"]
            assert any(x["target_id"] == tid and x["companion"]["state"] == "collecting_guest" for x in t_items)

            detail_res = local_client.get("/api/tasks/detail", params={"target_id": tid, "session_key": "room:2200"})
            assert detail_res.status_code == 200
            cd = detail_res.json()["companion_detail"]
            assert cd["state"] == "collecting_guest"
            assert cd["channel_mode"] == "guest_degraded"
            assert cd["effective_items"] == body["default_items"]
    finally:
        store.close()


def test_baidu_validation_accepts_rank30_like_visitors_and_degraded_gaps(tmp_path):
    """百度网盘交付校验接受 rank_30_*、like_visitors.jsonl、credential_degraded 与 ws_mode_switched。"""
    comp_dir = tmp_path / "伴随数据"
    comp_dir.mkdir()
    (comp_dir / META_FILE).write_text('{"schema_version":1}\n', encoding="utf-8")
    (comp_dir / AUDIENCE30_HISTORY_FILE).write_text('{"entries":[]}\n', encoding="utf-8")
    (comp_dir / AUDIENCE30_LATEST_FILE).write_text('{"entries":[]}\n', encoding="utf-8")
    (comp_dir / LIKE_VISITORS_FILE).write_text('{"observed_at":1,"user":{"uid":"5001"}}\n', encoding="utf-8")
    (comp_dir / "visitors.jsonl").write_text('{"version":1,"uid":"5001"}\n', encoding="utf-8")
    raw_dir = comp_dir / "raw"
    raw_dir.mkdir()
    (raw_dir / "rank_30_001.jsonl.gz").write_bytes(gzip.compress(b'{"body":{}}\n'))

    meta = {
        "visitors_sealed": True,
        "visitor_pending": False,
        "visitor_incomplete": False,
        "message_count": 0,
        "visitor_count": 1,
        "ended_at": 2000.0,
        "rank_health": {"thousand": {}, "audience34": {}, "audience30": {}},
        "gaps": [
            {"started_at": 1100.0, "ended_at": 1200.0, "reason": "credential_degraded", "recovered": True},
            {"started_at": 1300.0, "ended_at": 1301.0, "reason": "ws_mode_switched", "recovered": True},
        ],
    }
    files, raw_files = baidu_evidence._sealed_files(comp_dir, {"fault": None}, meta, include_raw=True)
    assert AUDIENCE30_HISTORY_FILE in files and AUDIENCE30_LATEST_FILE in files
    assert LIKE_VISITORS_FILE in files and "rank_30_001.jsonl.gz" in raw_files

    warnings: list[str] = []
    assert baidu_evidence._rank_warnings(meta, warnings) is True
    assert not warnings

    gap_warnings = baidu_rounds.check_gaps(
        {
            "companion": {"gap_count": 2},
            "ended": 2000.0,
            "rounds": [],
            "history": [],
        },
        meta,
    )
    assert any("降级纯游客采集" in w for w in gap_warnings)


def test_review_edge_cases_sorted_gaps_legacy_fallback_guest_fail_and_hot_degrade(tmp_path):
    """覆盖双轴审查补齐边界：无提供器硬报错、降级穿插缺口有序、旧场次 7 项回退、none->guest 留痕与无凭据热开礼物降级。"""
    from src.companion.account_gate import GateError, GuestGate
    from src.companion.archive_writer import CompanionArchiveWriter
    from src.companion.config import LEGACY_ITEMS
    from src.companion.reader import CompanionRoomReader

    # 1) GuestGate 缺少 ttwid_provider 与 transport.fetch_guest_ttwid 时绝不静默伪造，直接抛 guest_ttwid_failed
    async def check_guest_gate_fail():
        gate = GuestGate(transport=object())
        with pytest.raises(GateError) as exc_info:
            await gate.guest_cookie()
        assert exc_info.value.code == "guest_ttwid_failed"

    asyncio.run(check_guest_gate_fail())

    # 2) 降级跨度延后闭环时与期间断线缺口保持 started_at 单调有序，通过百度网盘核验
    writer = CompanionArchiveWriter(
        recording_root=tmp_path,
        session_key="room:3300",
        room_id="3300",
        anchor_uid="9001",
        web_rid="live-a",
        nickname="测试主播",
        formal_session_dir=None,
        started_at=1000.0,
    )
    writer.record_gap(1020.0, 1025.0, "ws_disconnected", True)
    writer.record_gap(1010.0, 1040.0, "credential_degraded", True)
    assert [g["reason"] for g in writer.gaps] == ["credential_degraded", "ws_disconnected"]
    gap_warns = baidu_rounds.check_gaps(
        {"companion": {"gap_count": 2}, "ended": 2000.0, "rounds": [], "history": []},
        {"gaps": writer.gaps, "ended_at": 2000.0},
    )
    assert any("降级纯游客采集" in w for w in gap_warns)

    # 3) 旧场次 meta.json 缺省 effective_items 时回退原 7 项（rank_30 / like_visitors 为 False）
    data_dir = tmp_path / "legacy_data"
    root = tmp_path / "legacy_rec"
    store = Store(data_dir / "orchestrator.sqlite3")
    try:
        tid = store.add_target("live-legacy")
        sdir = archive.resolve_room_directory(store, root, "9001", "3301", "旧场主播", STARTED, "room:3301")
        cdir = sdir / "伴随数据"
        cdir.mkdir(parents=True, exist_ok=True)
        (cdir / META_FILE).write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "room_id": "3301",
                    "session_key": "room:3301",
                    "anchor_uid": "9001",
                    "started_at": STARTED,
                    "ended_at": STARTED + 60,
                    "state": "finished",
                    "message_count": 0,
                    "gaps": [],
                    "segments": [],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        with store.transaction() as db:
            db.execute(
                """INSERT INTO companion_sessions
                   (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                    message_count, gap_count, started_at, updated_at)
                   VALUES (?,?,?,?,?,'finished',?,0,0,?,?)""",
                (tid, "room:3301", "3301", "9001", "live-legacy", str(cdir), STARTED, STARTED + 60),
            )
        runtime = SimpleNamespace(store=store, config=ServerConfig(data_dir=data_dir, output_dir=root))
        reader = CompanionRoomReader(runtime)
        summary = reader.get_summary(tid, "3301")
        assert summary["room"]["effective_items"] == LEGACY_ITEMS.to_dict()
        assert summary["room"]["effective_items"]["rank_30"] is False
        assert summary["room"]["effective_items"]["like_visitors"] is False
        assert summary["room"]["effective_items"]["rank_34"] is True
    finally:
        store.close()

    # 4) none -> guest 热切记 ws_mode_switched，且无凭据时从纯游客热开 gift 立即降级为 collecting_guest
    async def check_hot_none_and_degrade():
        hot_dir = tmp_path / "hot"
        hot_dir.mkdir()
        mgr, target, tx = _capture_env(hot_dir)
        mgr.credentials.clear()
        mgr.notify_credential_updated()
        mgr.guest_gate._ttwid_provider = lambda: "guest-hot-edge"
        items_ranks_only = CompanionItems(
            chat=False, member=False, gift=False, social=False, fansclub=False, pk=False,
            rank_thousand=False, rank_34=True, rank_30=False, like_visitors=False,
        )
        save_companion_config(mgr.runtime.config.data_dir, CompanionConfig(default_items=items_ranks_only))
        try:
            await mgr.sync_once()
            runner = next(iter(mgr._runners.values()))
            await _until(lambda: runner.state == "collecting" and runner.writer.audience34_changes >= 1)
            assert len(tx.ws_calls) == 0

            # none -> guest（开 chat）
            items_guest_ws = CompanionItems(
                chat=True, member=False, gift=False, social=False, fansclub=False,
                rank_thousand=False, rank_34=True, rank_30=False, like_visitors=False,
            )
            set_target_companion_items(mgr.runtime.config.data_dir, target, items_guest_ws)
            mgr.notify_config_updated()
            await _until(lambda: len(tx.ws_calls) == 1)
            await _until(lambda: any(g["reason"] == "ws_mode_switched" for g in runner.writer.gaps))

            # 无凭据下从纯游客 guest WS 热开 gift -> 保持 guest WS 并立即切 collecting_guest
            items_with_gift = CompanionItems(
                chat=True, member=False, gift=True, social=False, fansclub=False,
                rank_thousand=False, rank_34=True, rank_30=False, like_visitors=False,
            )
            set_target_companion_items(mgr.runtime.config.data_dir, target, items_with_gift)
            mgr.notify_config_updated()
            await _until(lambda: runner.state == "collecting_guest")
            assert runner.writer.extra_meta["channel_mode"] == "guest_degraded"
        finally:
            await mgr.shutdown()
            mgr.store.close()

    asyncio.run(check_hot_none_and_degrade())


def test_t147_push_server_whitelist_and_edge_fallback_for_auth_and_guest(tmp_path):
    """T147：白名单拦截非官方/带参/非法端口 push_server；登录与纯游客复用签名顺位回退，401/403 立即停退。"""
    from contextlib import asynccontextmanager
    from urllib.parse import parse_qs, urlsplit
    from src.companion.protocol import (
        WS_GUEST_PRIMARY_URL,
        WS_PUSH_URL,
        build_ws_push_candidates,
        normalize_push_server,
        parse_im_fetch_response,
    )

    # 1) 白名单正反例
    assert (
        normalize_push_server("wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/")
        == "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/"
    )
    assert (
        normalize_push_server("WSS://WEBCAST100-WS-WEB-HL.DOUYIN.COM:443/webcast/im/push/v2")
        == "wss://webcast100-ws-web-hl.douyin.com/webcast/im/push/v2/"
    )
    bad_urls = [
        "",
        None,
        "ws://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/",
        "https://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/",
        "wss://webcast100-ws-web-lf.douyin.com:8443/webcast/im/push/v2/",
        "wss://user:pass@webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/",
        "wss://evil.com/webcast/im/push/v2/",
        "wss://webcast.evil.douyin.com/webcast/im/push/v2/",
        "wss://webcast100-ws-web-lf.douyin.com.evil.com/webcast/im/push/v2/",
        "wss://webcast-.douyin.com/webcast/im/push/v2/",
        "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/?evil=1",
        "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/#frag",
        "wss://webcast100-ws-web-lf.douyin.com/other/path/",
        "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/\r\n",
    ]
    for bad in bad_urls:
        assert normalize_push_server(bad) is None, f"非法节点未被拦截: {bad!r}"

    # 候选序构造
    assert build_ws_push_candidates(
        mode="auth",
        push_server="wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/",
        recent_url="wss://webcast100-ws-web-hl.douyin.com/webcast/im/push/v2/",
    ) == (
        "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/",
        "wss://webcast100-ws-web-hl.douyin.com/webcast/im/push/v2/",
        WS_PUSH_URL,
    )
    assert build_ws_push_candidates(mode="guest", recent_url=None) == (WS_GUEST_PRIMARY_URL, WS_PUSH_URL)

    # im/fetch 解析提取白名单 push_server，非法 push_server 静默置 None
    proto = load_webcast_proto()
    r_ok = proto.Response()
    r_ok.cursor = "c1"
    r_ok.internal_ext = "e1"
    r_ok.push_server = "wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2"
    assert parse_im_fetch_response(r_ok.SerializeToString(), "1200")[3] == (
        "wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/"
    )
    r_evil = proto.Response()
    r_evil.cursor = "c2"
    r_evil.internal_ext = "e2"
    r_evil.push_server = "wss://attacker.example/webcast/im/push/v2/"
    assert parse_im_fetch_response(r_evil.SerializeToString(), "1200")[3] is None

    # 2) 登录态 WS：首选握手下发节点连接失败后顺位回退默认节点，不重发 im/fetch 也不重算签名；401 立即中止回退
    async def check_auth_fallback_and_401():
        auth_dir = tmp_path / "auth_fb"
        auth_dir.mkdir()
        mgr, _, tx = _capture_env(auth_dir)
        sign_calls = 0

        def counting_sign(room_id: str, uid: str) -> str:
            nonlocal sign_calls
            sign_calls += 1
            return f"sig-{sign_calls}"

        mgr.sign_ws = counting_sign
        im_fetch_calls = 0

        def build_fetch_with_edge(edge_url: str) -> bytes:
            raw = _build_im_fetch_body(1200)
            resp = proto.Response()
            resp.ParseFromString(gzip.decompress(raw))
            resp.push_server = edge_url
            return gzip.compress(resp.SerializeToString())

        async def handler(req: PreparedRequest) -> HttpResponse:
            nonlocal im_fetch_calls
            if "/im/fetch/" in req.url:
                im_fetch_calls += 1
                return HttpResponse(200, {}, build_fetch_with_edge("wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/"))
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, _thousand_json())
            if "rank_type=34" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            if "rank_type=30" in req.url:
                return HttpResponse(200, {}, _audience30_json())
            raise AssertionError(req.url)

        tx.http_handler = handler
        orig_ws_connect = tx.ws_connect
        attempted_hosts: list[tuple[str, str]] = []
        fail_first = {"left": 1}

        @asynccontextmanager
        async def flaky_ws_connect(req: PreparedRequest, *, timeout: float = 15.0):
            parsed = urlsplit(req.url)
            sig = parse_qs(parsed.query).get("signature", [""])[0]
            attempted_hosts.append((parsed.hostname or "", sig))
            if fail_first["left"] > 0:
                fail_first["left"] -= 1
                raise OSError("edge handshake timeout")
            async with orig_ws_connect(req, timeout=timeout) as ws:
                yield ws

        tx.ws_connect = flaky_ws_connect
        try:
            await mgr.sync_once()
            await _until(lambda: bool(tx.sockets and tx.sockets[0].sent))
            assert im_fetch_calls == 1
            assert sign_calls == 1
            assert attempted_hosts == [
                ("webcast100-ws-web-lf.douyin.com", "sig-1"),
                ("webcast5-ws-web-hl.douyin.com", "sig-1"),
            ]
            assert mgr.recent_ws_url == WS_PUSH_URL
        finally:
            await mgr.shutdown()
            mgr.store.close()

        # 401 鉴权拒绝立即停止回退（只尝试第 1 个节点，不继续尝试备用节点）
        auth_401_dir = tmp_path / "auth_401"
        auth_401_dir.mkdir()
        mgr2, _, tx2 = _capture_env(auth_401_dir)
        tried_401: list[str] = []

        class _Fake401(Exception):
            status_code = 401

        async def handler2(req: PreparedRequest) -> HttpResponse:
            if "/im/fetch/" in req.url:
                return HttpResponse(200, {}, build_fetch_with_edge("wss://webcast100-ws-web-lq.douyin.com/webcast/im/push/v2/"))
            if "/paygrade_seats/" in req.url:
                return HttpResponse(200, {}, _thousand_json())
            if "rank_type=34" in req.url:
                return HttpResponse(200, {}, _audience34_json())
            if "rank_type=30" in req.url:
                return HttpResponse(200, {}, _audience30_json())
            raise AssertionError(req.url)

        @asynccontextmanager
        async def ws_401(req: PreparedRequest, *, timeout: float = 15.0):
            tried_401.append(urlsplit(req.url).hostname or "")
            raise _Fake401("HTTP 401")
            yield  # pragma: no cover

        tx2.http_handler = handler2
        tx2.ws_connect = ws_401
        try:
            await mgr2.sync_once()
            runner2 = next(iter(mgr2._runners.values()))
            await _until(lambda: runner2.state == "reconnecting" and len(tried_401) >= 1)
            assert tried_401 == ["webcast100-ws-web-lq.douyin.com"]
        finally:
            await mgr2.shutdown()
            mgr2.store.close()

        # 3) 纯游客直连 WS：优先官方边缘 webcast100-ws-web-lf，失败顺位回退默认老节点 webcast5-ws-web-hl
        guest_dir = tmp_path / "guest_fb"
        guest_dir.mkdir()
        mgr3, _, tx3 = _capture_env(guest_dir)
        mgr3.credentials.clear()
        mgr3.notify_credential_updated()
        mgr3.guest_gate._ttwid_provider = lambda: "guest-edge-tok"
        save_companion_config(
            mgr3.runtime.config.data_dir,
            CompanionConfig(default_items=CompanionItems(gift=False, rank_thousand=False)),
        )
        guest_hosts: list[str] = []
        guest_fail = {"left": 1}
        orig_guest_ws = tx3.ws_connect

        @asynccontextmanager
        async def flaky_guest_ws(req: PreparedRequest, *, timeout: float = 15.0):
            guest_hosts.append(urlsplit(req.url).hostname or "")
            if guest_fail["left"] > 0:
                guest_fail["left"] -= 1
                raise TimeoutError("edge connect timeout")
            async with orig_guest_ws(req, timeout=timeout) as ws:
                yield ws

        tx3.ws_connect = flaky_guest_ws
        try:
            await mgr3.sync_once()
            await _until(lambda: bool(tx3.sockets and tx3.sockets[0].sent))
            assert guest_hosts == [
                "webcast100-ws-web-lf.douyin.com",
                "webcast5-ws-web-hl.douyin.com",
            ]
        finally:
            await mgr3.shutdown()
            mgr3.store.close()

    asyncio.run(check_auth_fallback_and_401())
