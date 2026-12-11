"""调度侧旁路伴随采集管理器：按直播场次运行弹幕与榜单协程，绝不干扰录播与投稿主链。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
from pathlib import Path
import time
from typing import Any, Callable

from src.orchestrator import recording_archive

from .account_gate import AccountGate, GateError
from .archive_writer import CompanionArchiveWriter
from .config import CompanionConfig, load_companion_config
from .credentials import CredentialStore
from .parser import (
    RankParseError,
    decode_push_frame,
    parse_audience34_rank,
    parse_thousand_rank,
    parse_webcast_message,
)
from .protocol import (
    CompanionTransport,
    DefaultCompanionTransport,
    ProtocolError,
    audience34_rank_request,
    build_ack_frame,
    build_heartbeat_frame,
    im_fetch_request,
    parse_im_fetch_response,
    thousand_rank_request,
    websocket_request,
    websocket_signature,
)

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS companion_settings (
 target_id TEXT PRIMARY KEY REFERENCES targets(id),
 enabled INTEGER NOT NULL DEFAULT 0,
 updated_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS companion_sessions (
 target_id TEXT NOT NULL REFERENCES targets(id),
 session_key TEXT NOT NULL,
 room_id TEXT NOT NULL,
 anchor_uid TEXT,
 web_rid TEXT,
 state TEXT NOT NULL DEFAULT 'idle',
 directory TEXT,
 message_count INTEGER NOT NULL DEFAULT 0,
 thousand_updated_at REAL,
 thousand_changes INTEGER NOT NULL DEFAULT 0,
 audience34_updated_at REAL,
 audience34_changes INTEGER NOT NULL DEFAULT 0,
 gap_count INTEGER NOT NULL DEFAULT 0,
 last_error_code TEXT,
 last_error_detail TEXT,
 updated_at REAL NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS companion_sessions_room ON companion_sessions(target_id, room_id);
"""

FINAL_RANK_TIMEOUT_SEC = 10.0


@dataclass(frozen=True)
class ActiveSessionTarget:
    target_id: str
    session_key: str
    room_id: str
    anchor_uid: str | None
    web_rid: str
    nickname: str | None
    recording_root: Path
    formal_session_dir: Path | None


class _SessionRunner:
    """单场直播的旁路伴随采集运行单元（1 条 WS 循环 + 千钻/34 榜周期轮询）。"""

    def __init__(
        self,
        manager: "CompanionManager",
        spec: ActiveSessionTarget,
        *,
        resumed_gap: tuple[float, str] | None = None,
    ):
        self.manager = manager
        self.spec = spec
        self.stop_event = asyncio.Event()
        self.manual_disabled = False
        self.shutdown_requested = False
        self.state = "connecting"
        self.last_error_code: str | None = None
        self.last_error_detail: str | None = None
        self._resumed_gap = resumed_gap
        self.writer = CompanionArchiveWriter(
            recording_root=spec.recording_root,
            room_id=spec.room_id,
            session_key=spec.session_key,
            anchor_uid=spec.anchor_uid,
            web_rid=spec.web_rid,
            nickname=spec.nickname,
            formal_session_dir=spec.formal_session_dir,
            started_at=manager.clock(),
        )
        if resumed_gap is not None:
            now = manager.clock()
            self.writer.record_gap(resumed_gap[0], now, resumed_gap[1])
        self.task: asyncio.Task[None] | None = None

    def update_formal_dir_if_available(self, formal_dir: Path | None) -> None:
        if formal_dir is not None and not self.writer.is_formal:
            try:
                self.writer.promote_to_formal(formal_dir)
                self._persist_summary()
            except OSError:
                logger.warning("伴随目录切换正式位置失败，暂留暂存目录：%s", formal_dir, exc_info=True)

    def _collect_segments(self) -> list[dict[str, Any]]:
        store = self.manager.store
        if store is None:
            return []
        rows = store.rows(
            """SELECT s.session_index, s.file_path, s.started_at, s.ended_at
               FROM segments s JOIN jobs j ON j.id=s.job_id
               WHERE j.target_id=? AND j.room_id=? AND s.session_index IS NOT NULL
                 AND s.status='finished' AND s.archive_state='archived'
               ORDER BY s.session_index ASC""",
            (self.spec.target_id, self.spec.room_id),
        )
        return [
            {
                "session_index": r["session_index"],
                "file_name": Path(r["file_path"]).name if r["file_path"] else f"{r['session_index']:03d}.mp4",
                "started_at": r["started_at"],
                "ended_at": r["ended_at"],
            }
            for r in rows
        ]

    def _persist_summary(self) -> None:
        store = self.manager.store
        if store is None:
            return
        now = self.manager.clock()
        self.writer.update_segments(self._collect_segments())
        self.writer.write_meta(state=self.state)
        try:
            with store.transaction() as db:
                db.execute(
                    """INSERT INTO companion_sessions
                       (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                        message_count, thousand_updated_at, thousand_changes,
                        audience34_updated_at, audience34_changes, gap_count,
                        last_error_code, last_error_detail, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(target_id, session_key) DO UPDATE SET
                        room_id=excluded.room_id,
                        anchor_uid=excluded.anchor_uid,
                        web_rid=excluded.web_rid,
                        state=excluded.state,
                        directory=excluded.directory,
                        message_count=excluded.message_count,
                        thousand_updated_at=excluded.thousand_updated_at,
                        thousand_changes=excluded.thousand_changes,
                        audience34_updated_at=excluded.audience34_updated_at,
                        audience34_changes=excluded.audience34_changes,
                        gap_count=excluded.gap_count,
                        last_error_code=excluded.last_error_code,
                        last_error_detail=excluded.last_error_detail,
                        updated_at=excluded.updated_at""",
                    (
                        self.spec.target_id,
                        self.spec.session_key,
                        self.spec.room_id,
                        self.spec.anchor_uid,
                        self.spec.web_rid,
                        self.state,
                        str(self.writer.directory) if (self.writer.is_formal or self.writer.has_data) else None,
                        self.writer.message_count,
                        self.writer.thousand_updated_at,
                        self.writer.thousand_changes,
                        self.writer.audience34_updated_at,
                        self.writer.audience34_changes,
                        len(self.writer.gaps),
                        self.last_error_code,
                        self.last_error_detail,
                        now,
                    ),
                )
        except Exception:
            logger.warning("写入伴随会话摘要失败", exc_info=True)

    async def _set_state_async(self, state: str, error_code: str | None = None, error_detail: str | None = None) -> None:
        self.state = state
        self.last_error_code = error_code
        self.last_error_detail = error_detail
        await asyncio.to_thread(self._persist_summary)

    async def _persist_summary_async(self) -> None:
        await asyncio.to_thread(self._persist_summary)

    async def _sleep_or_stop(self, seconds: float) -> bool:
        """等待指定秒数；若期间收到停止信号返回 False，否则返回 True。"""
        if seconds <= 0:
            return not self.stop_event.is_set()
        try:
            await asyncio.wait_for(self.stop_event.wait(), timeout=seconds)
            return False
        except TimeoutError:
            return True

    async def _load_ready_credential(self):
        """在工作线程读取凭据并按版本号同步门禁状态，避免陈旧读覆盖新核验凭据或引发忙等。"""
        for _ in range(3):
            ver = self.manager.gate.credential_version
            cred = await asyncio.to_thread(self.manager.credentials.load_active)
            if self.manager.gate.credential_version != ver:
                continue
            if cred is None:
                self.manager.gate.notify_credential_updated()
                return None
            if cred.state != "valid" or not cred.cookie or not cred.collector_uid:
                detail = cred.last_error or "网页采集凭据已失效，请在本机更新"
                self.manager.gate.mark_credential_invalid(detail, persist=False)
                return cred
            return cred
        return await asyncio.to_thread(self.manager.credentials.load_active)

    async def _fetch_rank_once(self, source: str, *, capture_phase: str, timeout: float = 10.0) -> bool:
        cred = await self._load_ready_credential()
        if cred is None or cred.state != "valid" or not cred.cookie or not cred.collector_uid or self.manager.gate.is_credential_invalid:
            if self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid"):
                await self._set_state_async(
                    "credential_invalid",
                    "credential_invalid",
                    (cred.last_error if cred and cred.last_error else "网页采集凭据已失效，请在本机更新"),
                )
            return False
        if not self.spec.anchor_uid:
            return False
        req = (
            thousand_rank_request(self.spec.web_rid, self.spec.room_id, self.spec.anchor_uid, cred.cookie)
            if source == "thousand"
            else audience34_rank_request(self.spec.web_rid, self.spec.room_id, self.spec.anchor_uid, cred.cookie)
        )
        try:
            resp = await asyncio.wait_for(self.manager.gate.http_get(req, timeout=timeout), timeout=timeout)
            now = self.manager.clock()
            parsed = (
                parse_thousand_rank(resp.body, observed_at=now, capture_phase=capture_phase)
                if source == "thousand"
                else parse_audience34_rank(resp.body, observed_at=now, capture_phase=capture_phase)
            )
            await asyncio.to_thread(self.writer.record_rank, parsed)
            if self.state in ("rate_limited", "credential_invalid"):
                self.state = "collecting"
                self.last_error_code = None
                self.last_error_detail = None
            await self._persist_summary_async()
            return True
        except TimeoutError:
            self.last_error_code = f"{source}_timeout"
            self.last_error_detail = f"拉取榜单超过 {timeout:.0f} 秒上限"
            await self._persist_summary_async()
            return False
        except GateError as exc:
            if exc.code == "credential_invalid":
                await self._set_state_async("credential_invalid", "credential_invalid", str(exc))
            elif exc.code == "rate_limited":
                await self._set_state_async("rate_limited", "rate_limited", str(exc))
            else:
                self.last_error_code = exc.code
                self.last_error_detail = str(exc)
                await self._persist_summary_async()
            return False
        except (RankParseError, OSError, ValueError) as exc:
            self.last_error_code = f"{source}_parse_failed"
            self.last_error_detail = str(exc)
            await self._persist_summary_async()
            return False

    async def _rank_loop(self, source: str) -> None:
        while not self.stop_event.is_set():
            cred = await self._load_ready_credential()
            if (
                cred is None
                or cred.state != "valid"
                or not cred.cookie
                or not cred.collector_uid
                or self.manager.gate.is_credential_invalid
            ):
                if self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid"):
                    await self._set_state_async(
                        "credential_invalid",
                        "credential_invalid",
                        (cred.last_error if cred and cred.last_error else "网页采集凭据已失效，暂停榜单轮询"),
                    )
                ready = await self.manager.gate.wait_until_credential_ready(self.stop_event)
                if not ready:
                    break
                continue
            await self._fetch_rank_once(source, capture_phase="live", timeout=FINAL_RANK_TIMEOUT_SEC)
            # 若本次拉取遇到 401/403 凭据失效，立即切回凭据就绪等待，确保本机更新后第一时间恢复。
            if self.manager.gate.is_credential_invalid:
                continue
            cfg = await asyncio.to_thread(self.manager.current_config)
            interval = cfg.thousand_interval_sec if source == "thousand" else cfg.audience34_interval_sec
            if not await self._sleep_or_stop(float(interval)):
                break

    async def _ws_heartbeat(self, ws: Any, conn_stop: asyncio.Event) -> None:
        seq = 0
        ping_fn = getattr(ws, "ping", None)
        while not conn_stop.is_set() and not self.stop_event.is_set():
            try:
                await asyncio.wait_for(conn_stop.wait(), timeout=10.0)
                break
            except TimeoutError:
                pass
            if ping_fn is None:
                continue
            seq += 1
            waiter = await asyncio.wait_for(ping_fn(build_heartbeat_frame(seq)), timeout=10.0)
            if waiter is not None:
                await asyncio.wait_for(waiter, timeout=10.0)

    def _consume_messages(self, raw_messages: Any) -> int:
        now = self.manager.clock()
        parsed_batch: list[dict[str, Any]] = []
        for raw in raw_messages:
            try:
                item = parse_webcast_message(raw, room_id=self.spec.room_id, received_at=now)
                if item is not None:
                    parsed_batch.append(item)
            except Exception:
                logger.debug("单条互动消息解析失败，跳过", exc_info=True)
        if parsed_batch:
            self.writer.append_messages(parsed_batch)
            return len(parsed_batch)
        return 0

    async def _ws_loop(self) -> None:
        backoff = 1.0
        gap_started: float | None = None
        gap_reason: str | None = None

        try:
            while not self.stop_event.is_set():
                cred = await self._load_ready_credential()
                if (
                    cred is None
                    or cred.state != "valid"
                    or not cred.cookie
                    or not cred.collector_uid
                    or self.manager.gate.is_credential_invalid
                ):
                    if self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid"):
                        if gap_started is None:
                            gap_started = self.manager.clock()
                            gap_reason = "credential_invalid"
                        await self._set_state_async(
                            "credential_invalid",
                            "credential_invalid",
                            (cred.last_error if cred and cred.last_error else "网页采集凭据已失效，等待本机更新"),
                        )
                    else:
                        await self._set_state_async("idle", "credential_unconfigured", "未配置本机网页采集凭据")
                    ready = await self.manager.gate.wait_until_credential_ready(self.stop_event)
                    if not ready:
                        break
                    continue

                await self._set_state_async("connecting")
                try:
                    fetch_req = im_fetch_request(self.spec.room_id, cred.collector_uid, cred.cookie)
                    resp = await self.manager.gate.http_get(fetch_req, timeout=10.0)
                    cursor, internal_ext, init_messages = parse_im_fetch_response(resp.body, self.spec.room_id)
                    if init_messages:
                        await asyncio.to_thread(self._consume_messages, init_messages)
                    sig = await asyncio.to_thread(self.manager.sign_ws, self.spec.room_id, cred.collector_uid)
                    ws_req = websocket_request(
                        self.spec.room_id, cred.collector_uid, cursor, internal_ext, sig, cred.cookie
                    )

                    async with self.manager.transport.ws_connect(ws_req, timeout=15.0) as ws:
                        if gap_started is not None:
                            await asyncio.to_thread(
                                self.writer.record_gap, gap_started, self.manager.clock(), gap_reason or "ws_reconnected"
                            )
                            gap_started = None
                            gap_reason = None
                        backoff = 1.0
                        await self._set_state_async("collecting")
                        conn_stop = asyncio.Event()
                        hb_task = asyncio.create_task(self._ws_heartbeat(ws, conn_stop))
                        recv_task: asyncio.Task[Any] | None = None
                        stop_task = asyncio.create_task(self.stop_event.wait())
                        try:
                            while not self.stop_event.is_set():
                                if recv_task is None:
                                    recv_task = asyncio.create_task(ws.recv())
                                done, _ = await asyncio.wait(
                                    {recv_task, hb_task, stop_task},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                if stop_task in done:
                                    break
                                if hb_task in done:
                                    hb_exc = hb_task.exception()
                                    if hb_exc is not None:
                                        raise hb_exc
                                    break
                                if recv_task in done:
                                    frame_data = recv_task.result()
                                    recv_task = None
                                    if isinstance(frame_data, str):
                                        frame_data = frame_data.encode("utf-8")
                                    decoded = decode_push_frame(frame_data)
                                    if decoded.messages:
                                        added = await asyncio.to_thread(self._consume_messages, decoded.messages)
                                        if added:
                                            await self._persist_summary_async()
                                    if decoded.need_ack and decoded.internal_ext:
                                        await ws.send(build_ack_frame(decoded.log_id, decoded.internal_ext))
                        finally:
                            conn_stop.set()
                            for task in (recv_task, hb_task, stop_task):
                                if task is not None and not task.done():
                                    task.cancel()
                            await asyncio.gather(
                                *(t for t in (recv_task, hb_task, stop_task) if t is not None),
                                return_exceptions=True,
                            )
                except GateError as exc:
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = exc.code
                    if exc.code == "credential_invalid":
                        await self._set_state_async("credential_invalid", "credential_invalid", str(exc))
                        ready = await self.manager.gate.wait_until_credential_ready(self.stop_event)
                        if not ready:
                            break
                        continue
                    if exc.code == "rate_limited":
                        await self._set_state_async("rate_limited", "rate_limited", str(exc))
                        wait_sec = max(backoff, self.manager.gate.cooldown_remaining())
                        if not await self._sleep_or_stop(wait_sec):
                            break
                        continue
                    await self._set_state_async("reconnecting", exc.code, str(exc))
                except (ProtocolError, OSError, ValueError, RuntimeError) as exc:
                    if self.stop_event.is_set():
                        break
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = "ws_disconnected"
                    await self._set_state_async("reconnecting", "ws_disconnected", f"{type(exc).__name__}: {exc}")
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self.stop_event.is_set():
                        break
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = "ws_disconnected"
                    await self._set_state_async("reconnecting", "ws_disconnected", f"{type(exc).__name__}: {exc}")

                if not await self._sleep_or_stop(backoff):
                    break
                backoff = min(30.0, backoff * 2)
        finally:
            if gap_started is not None:
                self.writer.record_gap(gap_started, self.manager.clock(), gap_reason or "session_ended_during_gap")

    async def run(self) -> None:
        await self._persist_summary_async()
        ws_task = asyncio.create_task(self._ws_loop())
        thousand_task = asyncio.create_task(self._rank_loop("thousand"))
        audience34_task = asyncio.create_task(self._rank_loop("audience34"))
        try:
            await self.stop_event.wait()
        finally:
            self.stop_event.set()
            for task in (ws_task, thousand_task, audience34_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(ws_task, thousand_task, audience34_task, return_exceptions=True)

        # 收尾阶段：补拉一次有界终版榜单（单榜总耗时 ≤ 10 秒），并将暂存目录归口至正式场次目录（含无视频场次兜底）。
        await self._set_state_async("closing")
        if not self.manual_disabled and not self.shutdown_requested:
            await self._fetch_rank_once("thousand", capture_phase="after_end", timeout=FINAL_RANK_TIMEOUT_SEC)
            await self._fetch_rank_once("audience34", capture_phase="after_end", timeout=FINAL_RANK_TIMEOUT_SEC)

        await asyncio.to_thread(self._finalize_directory)
        end_state = "stopped" if (self.manual_disabled or self.shutdown_requested) else "finished"
        self.state = end_state
        if self.shutdown_requested:
            self.last_error_code = "scheduler_shutdown"
            self.last_error_detail = "主控服务关闭中断伴随采集"
        await asyncio.to_thread(self.writer.write_meta, state=end_state, ended_at=self.manager.clock())
        await self._persist_summary_async()

    def _finalize_directory(self) -> None:
        formal = self.manager.lookup_formal_session_dir(
            self.spec.target_id,
            self.spec.session_key,
            self.spec.room_id,
            self.spec.anchor_uid,
            recording_root=self.spec.recording_root,
        )
        if formal is not None:
            self.writer.promote_to_formal(formal)
            return
        if not self.writer.has_data:
            self.writer.cleanup_empty_staging()
            return
        # 无正式视频切片但已采到伴随数据时，同样归口到 `<主播>/<YYYY-MM-DD_HHMM>_<room_id>/伴随数据/`（不建 recording_sessions、不触发投稿）。
        store = self.manager.store
        if store is not None and self.spec.anchor_uid:
            try:
                resolved = recording_archive.resolve_room_directory(
                    store,
                    self.spec.recording_root,
                    self.spec.anchor_uid,
                    self.spec.room_id,
                    self.spec.nickname,
                    self.writer.started_at,
                    self.spec.session_key,
                )
                self.writer.promote_to_formal(resolved)
            except (OSError, ValueError):
                logger.warning("无视频场次伴随目录归口失败，保留暂存目录", exc_info=True)


class CompanionManager:
    """挂载在 FastAPI lifespan 中的场次伴随采集管理器。"""

    def __init__(
        self,
        runtime: Any,
        *,
        transport: CompanionTransport | None = None,
        sign_ws: Callable[[str, str], str] = websocket_signature,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        poll_interval_sec: float = 1.0,
    ):
        self.runtime = runtime
        self.transport: CompanionTransport = transport or DefaultCompanionTransport()
        self.sign_ws = sign_ws
        self.clock = clock
        self.monotonic = monotonic
        self.poll_interval_sec = poll_interval_sec
        self.credentials = CredentialStore(runtime.config.data_dir)
        self.gate = AccountGate(
            self.credentials,
            self.transport,
            min_interval_provider=lambda: self.current_config().http_min_interval_sec,
            monotonic=monotonic,
        )
        self._runners: dict[tuple[str, str], _SessionRunner] = {}
        self._wake = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def store(self):
        return self.runtime.store

    def current_config(self) -> CompanionConfig:
        return load_companion_config(self.runtime.config.data_dir)

    def _set_wake_threadsafe(self) -> None:
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is not loop:
                loop.call_soon_threadsafe(self._wake.set)
                return
        self._wake.set()

    def wake(self) -> None:
        self._set_wake_threadsafe()

    def notify_credential_updated(self) -> None:
        self.gate.notify_credential_updated()
        self._set_wake_threadsafe()

    def lookup_formal_session_dir(
        self,
        target_id: str,
        session_key: str,
        room_id: str,
        anchor_uid: str | None,
        *,
        recording_root: Path | None = None,
    ) -> Path | None:
        store = self.store
        if store is None:
            return None
        root = Path(recording_root or self.runtime.config.output_dir).resolve()
        row = store.row(
            "SELECT recording_directory FROM recording_sessions WHERE target_id=? AND session_key=? AND recording_directory IS NOT NULL",
            (target_id, session_key),
        )
        if row and row["recording_directory"]:
            candidate = Path(row["recording_directory"])
            if candidate.is_relative_to(root):
                return candidate
        if anchor_uid:
            binding = store.row(
                "SELECT directory FROM session_room_bindings WHERE recording_root=? AND anchor_uid=? AND room_id=? LIMIT 1",
                (str(root), anchor_uid, room_id),
            )
            if binding and binding["directory"]:
                candidate = Path(binding["directory"])
                if candidate.is_relative_to(root):
                    return candidate
        return None

    def _discover_active_targets(self) -> dict[tuple[str, str], ActiveSessionTarget]:
        store = self.store
        if store is None:
            return {}
        rows = store.rows(
            """SELECT t.id AS target_id, t.session_key, t.room_id, t.anchor_uid, t.canonical, t.nickname,
                      t.auto_record, t.record_session_key, t.suppressed_session, t.note,
                      EXISTS(SELECT 1 FROM jobs j WHERE j.target_id=t.id AND j.session_key=t.session_key
                             AND j.status IN ('pending','starting','running','stopping','needs_reconcile')) AS has_active_job,
                      (SELECT rs.recording_root FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.session_key=t.session_key LIMIT 1) AS session_root,
                      (SELECT rs.recording_directory FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.session_key=t.session_key LIMIT 1) AS session_dir,
                      (SELECT rs.status FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.session_key=t.session_key LIMIT 1) AS session_status
               FROM targets t
               JOIN companion_settings cs ON cs.target_id=t.id
               WHERE t.enabled=1 AND cs.enabled=1
                 AND t.trusted_status='live'
                 AND t.room_id IS NOT NULL AND t.session_key IS NOT NULL"""
        )
        active: dict[tuple[str, str], ActiveSessionTarget] = {}
        default_root = Path(self.runtime.config.output_dir).resolve()
        for r in rows:
            suppressed = r["suppressed_session"] == r["session_key"]
            needs_fix = (r["note"] or "").startswith("needs_fix: ")
            has_intent = bool(
                r["has_active_job"]
                or r["session_status"] == "recording"
                or (r["record_session_key"] == r["session_key"])
                or (r["auto_record"] and not suppressed and not needs_fix)
            )
            if not has_intent:
                continue
            key = (r["target_id"], r["session_key"])
            root = Path(r["session_root"]).resolve() if r["session_root"] else default_root
            formal_dir = Path(r["session_dir"]).resolve() if r["session_dir"] else self.lookup_formal_session_dir(
                r["target_id"], r["session_key"], r["room_id"], r["anchor_uid"], recording_root=root
            )
            active[key] = ActiveSessionTarget(
                target_id=r["target_id"],
                session_key=r["session_key"],
                room_id=r["room_id"],
                anchor_uid=r["anchor_uid"],
                web_rid=r["canonical"],
                nickname=r["nickname"],
                recording_root=root,
                formal_session_dir=formal_dir,
            )
        return active

    async def sync_once(self) -> None:
        if self.store is None:
            return
        desired = await asyncio.to_thread(self._discover_active_targets)

        # 清理已完成的 runner
        for key, runner in list(self._runners.items()):
            if runner.task is not None and runner.task.done():
                self._runners.pop(key, None)

        # 停止不再活跃的会话
        for key, runner in list(self._runners.items()):
            if key not in desired:
                setting = self.store.row("SELECT enabled FROM companion_settings WHERE target_id=?", (key[0],))
                if not setting or not setting["enabled"]:
                    runner.manual_disabled = True
                runner.stop_event.set()

        # 启动新发现的活跃会话，或刷新已分配的正式场次目录
        for key, spec in desired.items():
            existing = self._runners.get(key)
            if existing is not None:
                if spec.formal_session_dir is not None:
                    await asyncio.to_thread(existing.update_formal_dir_if_available, spec.formal_session_dir)
                continue
            prev_row = self.store.row(
                "SELECT state, directory, last_error_code, updated_at FROM companion_sessions WHERE target_id=? AND session_key=?",
                key,
            )
            resumed_gap: tuple[float, str] | None = None
            if prev_row is not None:
                prev_state = prev_row["state"]
                prev_time = float(prev_row["updated_at"] or self.clock())
                if (
                    prev_state in ("connecting", "collecting", "reconnecting", "rate_limited", "credential_invalid")
                    or (prev_state == "stopped" and prev_row["last_error_code"] == "scheduler_shutdown")
                ):
                    resumed_gap = (prev_time, "host_restart")
                elif prev_state == "finished":
                    resumed_gap = (prev_time, "session_reopened")
                elif prev_state == "stopped":
                    resumed_gap = (prev_time, "manual_resumed")
                if spec.formal_session_dir is None and prev_row["directory"]:
                    prev_path = Path(prev_row["directory"])
                    if prev_path.name == "伴随数据" and prev_path.parent.is_relative_to(spec.recording_root):
                        spec = ActiveSessionTarget(**{**spec.__dict__, "formal_session_dir": prev_path.parent})
            runner = _SessionRunner(self, spec, resumed_gap=resumed_gap)
            runner.task = asyncio.create_task(runner.run())
            self._runners[key] = runner

    async def run(self, stop: asyncio.Event) -> None:
        self._loop = asyncio.get_running_loop()
        self.gate.bind_loop(self._loop)
        try:
            while not stop.is_set():
                if self.store is not None:
                    try:
                        await self.sync_once()
                    except Exception:
                        logger.exception("伴随采集巡检异常（不影响录播主链）")
                self._wake.clear()
                wait_stop = asyncio.create_task(stop.wait())
                wait_wake = asyncio.create_task(self._wake.wait())
                try:
                    await asyncio.wait(
                        {wait_stop, wait_wake},
                        timeout=self.poll_interval_sec,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for t in (wait_stop, wait_wake):
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(wait_stop, wait_wake, return_exceptions=True)
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        tasks = []
        for runner in list(self._runners.values()):
            runner.shutdown_requested = True
            runner.stop_event.set()
            if runner.task is not None:
                tasks.append(runner.task)
        if tasks:
            try:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=5.0)
            except TimeoutError:
                for t in tasks:
                    t.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        self._runners.clear()
