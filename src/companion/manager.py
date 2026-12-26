"""调度侧旁路伴随采集管理器：按直播场次运行弹幕与榜单协程，绝不干扰录播与投稿主链。"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
import gzip
import json
import logging
import sqlite3
import sys
import threading
from uuid import uuid4
from pathlib import Path
import time
from typing import Any, Callable
import zlib

from google.protobuf.message import DecodeError

from src.mvp.command import format_exc_code
from src.orchestrator import baidu_ledger, recording_archive, playback
from src.orchestrator.storage import ControlError

from . import archive_repair, rank_health
from .visitor_archive import LOCK_DELAYS, VisitorWorkbook, advance, lock_conflict, log_sqlite, stamp
from .visitor_index import ingest_session as ingest_visitor_index
from .visitors import VISITORS, book_path, remove_book
from .account_gate import AccountGate, GateError, GuestGate, SharedRateLimiter
from .archive_writer import (
    META_FILE, MESSAGES_FILE, PK_EVENTS_FILE, CompanionArchiveWriter, FrameTiming, _atomic_write_json, _read_json,
)
from .message_log import count_messages
from .raw_archive import RECORD_IM_FETCH, RECORD_WS_FRAME
from .config import CompanionConfig, CompanionItems, config_path, get_config_memory_revision, load_companion_config
from .credentials import CredentialError, CredentialStore, _extract_id
from .parser import (
    RankParseError,
    format_bj_iso,
    decode_push_frame,
    parse_audience30_rank,
    parse_audience34_rank,
    parse_like_visitor,
    parse_thousand_rank,
    parse_webcast_message,
)
from .pk_parser import (
    PK_METHODS,
    build_pk_milestone_message,
    decode_linkmic_list_json,
    decode_ranklist_armies_json,
    decode_ws_pk,
    pk_dedupe_signature,
)
from .protocol import (
    CompanionTransport,
    DefaultCompanionTransport,
    ProtocolError,
    account_me_request,
    audience30_rank_request,
    audience34_rank_request,
    battle_ranklist_armies_request,
    build_ack_frame,
    build_heartbeat_frame,
    build_ws_push_candidates,
    generate_guest_uid,
    im_fetch_request,
    linkmic_list_request,
    normalize_push_server,
    parse_im_fetch_response,
    thousand_rank_request,
    websocket_request,
    websocket_signature,
)

logger = logging.getLogger(__name__)

SCHEMA = rank_health.SCHEMA + """
CREATE TABLE IF NOT EXISTS companion_visitor_work(
 target_id TEXT NOT NULL, room_id TEXT NOT NULL, token TEXT NOT NULL, retry_at REAL NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id,room_id));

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
 started_at REAL NOT NULL DEFAULT 0,
 updated_at REAL NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS companion_sessions_room ON companion_sessions(target_id, room_id);
CREATE INDEX IF NOT EXISTS companion_sessions_state_updated ON companion_sessions(state, updated_at);
CREATE INDEX IF NOT EXISTS companion_sessions_started ON companion_sessions(started_at DESC, target_id, session_key);
CREATE TABLE IF NOT EXISTS companion_refresh (
 target_id TEXT NOT NULL, room_id TEXT NOT NULL, version INTEGER NOT NULL, retry_at REAL NOT NULL DEFAULT 0,
 PRIMARY KEY(target_id, room_id)
);
CREATE TRIGGER IF NOT EXISTS companion_archive_saved AFTER UPDATE OF archive_state ON segments
WHEN NEW.archive_state IN ('published','archived','review_published','review_saved') AND NEW.archive_state IS NOT OLD.archive_state
BEGIN
 INSERT INTO companion_refresh(target_id,room_id,version)
 SELECT j.target_id,j.room_id,1 FROM jobs j WHERE j.id=NEW.job_id AND j.room_id IS NOT NULL
 AND EXISTS (SELECT 1 FROM companion_sessions c WHERE c.target_id=j.target_id AND c.room_id=j.room_id)
 ON CONFLICT(target_id,room_id) DO UPDATE SET version=version+1,retry_at=0;
END;
""" + archive_repair.SCHEMA

FINAL_RANK_TIMEOUT_SEC = 10.0
SUMMARY_INTERVAL_SEC = 15.0
META_WRITE_INTERVAL_SEC = 60.0
SLOW_FRAME_SEC = 0.5
PK_HTTP_TIMEOUT_SEC = 10.0
PK_STOP_WAIT_SEC = 5.0
PK_TRACK_LIMIT = 128
WS_CONNECT_BUDGET_SEC = 18.0
WS_COALESCE_MAX_FRAMES = 16
WS_COALESCE_MAX_BYTES = 512 * 1024
COMPANION_WS_WRITE_WORKERS = 4
COMPANION_AUX_WRITE_WORKERS = 6
ROOM_AUTH_RETRY_SEC = 300.0
VERIFY_COOLDOWN_SEC = 10.0
AUTH_BIZ_ERROR_THRESHOLD = 2
BAD_WS_FRAME_LOG_INTERVAL_SEC = 60.0


def _ws_has_buffered_frame(ws: Any) -> bool:
    """非阻塞探测 WS 连接是否已有积压就绪帧（兼容 websockets 12/13+ 与合成测试队列）。"""
    msgs = getattr(ws, "messages", None)
    if msgs is not None:
        try:
            return len(msgs) > 0
        except TypeError:
            pass
    recv_msgs = getattr(ws, "recv_messages", None)
    if recv_msgs is not None:
        inner = getattr(recv_msgs, "messages", None)
        if inner is not None:
            try:
                return len(inner) > 0
            except TypeError:
                pass
    incoming = getattr(ws, "incoming", None)
    if incoming is not None and hasattr(incoming, "empty"):
        try:
            return not incoming.empty()
        except Exception:
            pass
    return False


def _ws_handshake_status(exc: Exception) -> int | None:
    for attr in ("status_code", "http_status"):
        val = getattr(exc, attr, None)
        if isinstance(val, int):
            return val
    resp = getattr(exc, "response", None)
    if resp is not None:
        val = getattr(resp, "status_code", None)
        if isinstance(val, int):
            return val
    return None


def _is_retryable_ws_connect_error(exc: Exception) -> bool:
    if isinstance(exc, GateError):
        return exc.code not in ("credential_changed", "credential_invalid", "rate_limited")
    status = _ws_handshake_status(exc)
    if status is not None:
        if status in (401, 403):
            return False
        return status >= 500 or status == 408
    return True


async def _disk(fn, *args, executor: ThreadPoolExecutor | None = None, **kwargs):
    """取消协程不等于已结束写盘。优先使用专用伴随写线程池，等待实际操作完成后才交还目录。"""
    if executor is not None:
        loop = asyncio.get_running_loop()
        call = partial(fn, *args, **kwargs) if (args or kwargs) else fn
        task = loop.run_in_executor(executor, call)
    else:
        task = asyncio.create_task(asyncio.to_thread(fn, *args, **kwargs))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


@dataclass(frozen=True)
class ActiveSessionTarget:
    target_id: str
    session_key: str
    room_id: str
    anchor_uid: str | None
    web_rid: str
    nickname: str | None
    recording_root: Path

    @property
    def identity(self):
        return self.recording_root, self.anchor_uid, self.room_id


class _SessionRunner:
    """单场直播的旁路伴随采集运行单元（1 条 WS 循环 + 千钻/34 榜周期轮询）。"""

    def __init__(
        self,
        manager: "CompanionManager",
        spec: ActiveSessionTarget,
        *,
        resumed_gap: tuple[float, str] | None = None,
        writer: CompanionArchiveWriter | None = None,
    ):
        self.manager = manager
        self.spec = spec
        self.stop_event = asyncio.Event()
        self.manual_disabled = False
        self.capture_end_reason = None
        self.shutdown_requested = False
        self.state = "connecting"
        self.last_error_code: str | None = None
        self.last_error_detail: str | None = None
        self.summary_needed = asyncio.Event()
        self.summary_needed.set()
        self.final_rank = None
        self._first_batch = True
        self._write_error = None
        self.writer = writer or CompanionArchiveWriter(
            recording_root=spec.recording_root,
            room_id=spec.room_id,
            session_key=spec.session_key,
            anchor_uid=spec.anchor_uid,
            web_rid=spec.web_rid,
            nickname=spec.nickname,
            formal_session_dir=manager.lookup_formal_session_dir(spec),
            resolve_session_dir=partial(recording_archive.resolve_room_directory, manager.store,
                                        spec.recording_root, spec.anchor_uid, spec.room_id, spec.nickname),
            started_at=manager.clock(),
            raw_enabled=lambda: manager.current_config().save_raw_archive,
        )
        self.writer.take_over(self, spec.session_key)
        self.natural_end = False
        self.scan = getattr(manager.store, "scan_interval", getattr(manager.runtime.config, "scan_interval", 30.0))
        self.health = rank_health.RankHealth(self.writer.extra_meta.get("rank_health"))
        self.token = self.writer.extra_meta.get("visitor_generation")
        if not self.token or self.writer.extra_meta.get("visitors_sealed"):
            self.token = uuid4().hex
        if self.token != self.writer.extra_meta.get("visitor_generation"):
            self.writer.extra_meta = {}
        self.writer.extra_meta.update(visitor_generation=self.token, visitors_sealed=False)
        self.visitor_error = None
        self._visitor_retry = 0.0
        self._visitor_locks = 0
        self._registered = False
        self._indexed_generation: str | None = None
        self._reopen_gap = None
        self._visitor_book = VisitorWorkbook(manager.runtime.config.data_dir, self.token)
        self._last_meta_written_at: float | None = None
        self._last_meta_sig: tuple[Any, ...] | None = None
        self._degraded: bool = False
        self._degraded_code: str | None = None
        self._degraded_detail: str | None = None
        self._degraded_gap_started: float | None = None
        # T157：单房临时游客 WS 保底（全站凭据仍 valid 时绝不误杀其他房间，每 5 分钟试回登录 WS）
        self._room_guest_fallback_until: float = 0.0
        self._room_guest_fallback_reason: str | None = None
        self._room_guest_fallback_gap_started: float | None = None
        self._ws_auth_inconclusive_failures: int = 0
        self._im_fetch_proto_failures: int = 0
        self._thousand_parse_failures: int = 0
        self._bad_ws_frame_count: int = 0
        self._last_bad_ws_frame_log_mono: float = 0.0
        # T134：有界 PK 运行态（跨线程读取/写入均通过 _pk_lock 保护）
        self._pk_lock = threading.Lock()
        self._pk_dedupe: OrderedDict[tuple[str, str], Any] = OrderedDict()
        self._pk_anchors: OrderedDict[str, dict[str, dict[str, Any]]] = OrderedDict()
        self._pk_battle_channels: OrderedDict[str, str] = OrderedDict()
        self._pk_has_meta: OrderedDict[str, bool] = OrderedDict()
        self._pk_active_battle_id: str | None = None
        self._pk_active_channel_id: str | None = None
        self._pk_cold_done: OrderedDict[str, bool] = OrderedDict()
        self._pk_finish_done: OrderedDict[str, bool] = OrderedDict()
        self._pk_inflight: set[tuple[str, str]] = set()
        self._pk_manual_recent: OrderedDict[tuple[str, str], float] = OrderedDict()
        self._pk_manual_inflight: set[tuple[str, str]] = set()
        self._pk_tasks: set[asyncio.Task[Any]] = set()
        # T140：高频 scores 防乱序倒退与 1.5s 轻节流（里程碑／大额跳变／名次翻转／贡献者变更直通）
        self._pk_max_scores: OrderedDict[str, dict[str, int]] = OrderedDict()
        self._pk_last_written_scores: OrderedDict[str, tuple[float, dict[str, int], tuple[tuple[str, int | None], ...]]] = OrderedDict()
        self._pk_pending_scores: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self.pk_scores_min_interval_sec: float = 1.5
        self._sync_meta_channel(self._items())
        if resumed_gap is not None:
            now = manager.clock()
            self.writer.record_gap(resumed_gap[0], now, resumed_gap[1])
            if resumed_gap[1] == "session_reopened":
                self._reopen_gap = (resumed_gap[0], now)
        self.task: asyncio.Task[None] | None = None

    def _items(self) -> CompanionItems:
        return self.manager.current_config().resolve_items(self.spec.target_id)

    async def _disk(self, fn, *args, **kwargs):
        return await self.manager.run_aux_write(fn, *args, **kwargs)

    async def _ws_disk(self, fn, *args, **kwargs):
        return await self.manager.run_ws_write(fn, *args, **kwargs)

    def _channel_mode(self, items: CompanionItems) -> str:
        if not items.needs_login():
            return "guest_only"
        if self._degraded:
            return "guest_degraded" if items.any_guest_capable() else "auth_waiting"
        return "hybrid" if items.any_guest_capable() else "auth_only"

    def _sync_meta_channel(self, items: CompanionItems | None = None) -> None:
        resolved = items if items is not None else self._items()
        self.writer.extra_meta["effective_items"] = resolved.to_dict()
        self.writer.extra_meta["channel_mode"] = self._channel_mode(resolved)

    async def _enter_degraded(self, code: str, detail: str, items: CompanionItems) -> None:
        if not items.needs_login():
            return
        if not items.any_guest_capable():
            self._degraded = False
            self._sync_meta_channel(items)
            state = "credential_invalid" if code == "credential_invalid" else "idle"
            await self._set_state_async(state, code, detail)
            return
        if not self._degraded:
            self._degraded = True
            self._degraded_gap_started = self.manager.clock()
        self._degraded_code = code
        self._degraded_detail = detail
        self._sync_meta_channel(items)
        await self._set_state_async("collecting_guest", code, detail)

    async def _exit_degraded(self, items: CompanionItems, *, record_recovered: bool = True) -> None:
        if not self._degraded:
            self._sync_meta_channel(items)
            return
        started = self._degraded_gap_started
        self._degraded = False
        self._degraded_code = None
        self._degraded_detail = None
        self._degraded_gap_started = None
        self._sync_meta_channel(items)
        if record_recovered and started is not None:
            await self._disk(self.writer.record_gap, started, self.manager.clock(), "credential_degraded", True)
            self.summary_needed.set()

    def _is_room_guest_fallback_active(self) -> bool:
        return self._room_guest_fallback_until > 0.0 and self.manager.monotonic() < self._room_guest_fallback_until

    async def _enter_room_guest_fallback(self, reason: str, *, inconclusive: bool = False) -> None:
        """单房登录通道受阻但账号未实锤失效：仅本房临时切纯游客 WS 保底 5 分钟。"""
        now_mono = self.manager.monotonic()
        self._room_guest_fallback_until = now_mono + self.manager.room_auth_retry_sec
        self._room_guest_fallback_reason = reason
        if self._room_guest_fallback_gap_started is None:
            self._room_guest_fallback_gap_started = self.manager.clock()
        self.writer.extra_meta["room_ws_fallback"] = "guest_temp"
        self.writer.extra_meta["room_ws_fallback_reason"] = reason
        if inconclusive:
            logger.warning(
                "单房登录 WS 连续受阻且账号核验无结论，本房临时切换纯游客 WS 保底 %.0fs（不标死全站凭据）room_id=%s reason=%s",
                self.manager.room_auth_retry_sec, self.spec.room_id, reason,
            )
        else:
            logger.warning(
                "单房登录 WS 受阻但全站凭据有效，本房临时切换纯游客 WS 保底 %.0fs（不影响其他房间与千钻榜）room_id=%s reason=%s",
                self.manager.room_auth_retry_sec, self.spec.room_id, reason,
            )
        self.summary_needed.set()

    async def _exit_room_guest_fallback(self, *, recovered: bool = True) -> None:
        started = self._room_guest_fallback_gap_started
        had_state = (
            self._room_guest_fallback_until > 0.0
            or started is not None
            or "room_ws_fallback" in self.writer.extra_meta
        )
        self._room_guest_fallback_until = 0.0
        self._room_guest_fallback_reason = None
        self._room_guest_fallback_gap_started = None
        if started is not None:
            await self._disk(
                self.writer.record_gap,
                started,
                self.manager.clock(),
                "room_auth_ws_guest_fallback",
                recovered,
            )
        self.writer.extra_meta.pop("room_ws_fallback", None)
        self.writer.extra_meta.pop("room_ws_fallback_reason", None)
        if had_state:
            self.summary_needed.set()

    async def _mark_active_collecting(self) -> None:
        items = self._items()
        if self._degraded and not items.needs_login():
            await self._exit_degraded(items, record_recovered=True)
        self._sync_meta_channel(items)
        if self._degraded and items.needs_login() and items.any_guest_capable():
            await self._set_state_async("collecting_guest", self._degraded_code, self._degraded_detail)
        else:
            await self._set_state_async("collecting", None, None)

    async def _wait_events(self, timeout: float | None, *events: asyncio.Event) -> bool:
        """等待 stop_event、任一唤醒事件或超时；收到停止信号返回 False，否则 True。"""
        if self.stop_event.is_set():
            return False
        stop_task = asyncio.create_task(self.stop_event.wait())
        wait_tasks = [asyncio.create_task(ev.wait()) for ev in events]
        all_tasks = {stop_task, *wait_tasks}
        try:
            done, pending = await asyncio.wait(
                all_tasks,
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
            return not self.stop_event.is_set()
        finally:
            for task in all_tasks:
                if not task.done():
                    task.cancel()

    def current(self):
        return self.writer.owner is self

    def close_resources(self) -> None:
        self._visitor_book.close()

    def supersede(self):
        self.stop_event.set()
        if self.final_rank and not self.final_rank.done():
            self.final_rank.cancel()
        for task in list(self._pk_tasks):
            if not task.done():
                task.cancel()

    def _collect_segments(self) -> list[dict[str, Any]]:
        store = self.manager.store
        if store is None:
            return []
        with store.read_snapshot() as db:
            return playback.room_segments(db, self.spec.target_id, self.spec.room_id, self.spec.anchor_uid)

    def _persist_summary(self, ended_at=None):
        with self.writer.serial:
            if not self.current():
                return
            self.writer.flush_messages()
            if ended_at is not None:
                self.writer.flush_ranks(current=self.current)
            if self.writer.has_data:
                if not self._registered:
                    self._commit_summary(None)
                self._advance_visitors(ended_at is not None)
            self._commit_summary(ended_at)

    def _advance_visitors(self, final):
        if not final and self.manager.clock() < self._visitor_retry:
            return
        try:
            directory = self.writer.directory
            info = advance(directory, self.manager.runtime.config.data_dir, self.token, self.spec.anchor_uid,
                           self.spec.room_id, final=final, current=self.current, single=not final,
                           workbook=self._visitor_book)
            if self.current():
                self.writer.extra_meta.update(info)
                if self._visitor_locks:
                    logger.info("游客工作库争锁已恢复 连续争锁=%d", self._visitor_locks)
                self._visitor_locks = 0
                self._visitor_retry = 0.0
                self.visitor_error = None
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            self.visitor_error = "游客档案尚未封口，将重试：" + format_exc_code(exc)
            self._visitor_locks = self._visitor_locks + 1 if lock_conflict(exc) else 0
            delay = LOCK_DELAYS[min(self._visitor_locks, len(LOCK_DELAYS))-1] if self._visitor_locks else 60
            self._visitor_retry = self.manager.clock() + delay
            if isinstance(exc, sqlite3.Error):
                log_sqlite(exc, self._visitor_locks)
            else:
                logger.warning("%s", self.visitor_error)

    def _commit_summary(self, ended_at):
        store = self.manager.store
        if store is None:
            return
        now = self.manager.clock()
        state, code, detail = self.state, self.last_error_code, self.last_error_detail
        if not code:
            code, detail = self.health.error()
        if not code and self.visitor_error:
            code, detail = "visitor_archive_failed", self.visitor_error
        self.writer.extra_meta["rank_health"] = {k: dict(v) for k, v in self.health.sources.items()}
        if ended_at is not None:
            reason = self.capture_end_reason
            if self.shutdown_requested:
                reason = "scheduler_shutdown"
            elif self.natural_end and not self.manual_disabled:
                reason = "anchor_offline"
            elif not reason and self.last_error_code == "credential_invalid":
                reason = "credential_invalid"
            self.writer.extra_meta["capture_end_reason"] = reason or "interrupted"
        queue = store.row("SELECT version FROM companion_refresh WHERE target_id=? AND room_id=?",
                          (self.spec.target_id, self.spec.room_id))
        segments = self._collect_segments()
        self.writer.update_segments(segments)
        meta_sig = (
            state,
            code,
            detail,
            len(segments),
            bool(self.writer.extra_meta.get("visitors_sealed")),
            self.writer.extra_meta.get("visitor_generation"),
            self.writer.extra_meta.get("channel_mode"),
            len(self.writer.gaps),
        )
        closing = ended_at is not None or state in ("finished", "stopped")
        state_changed = self._last_meta_sig != meta_sig
        first_or_closing = self._last_meta_written_at is None or closing
        periodic_due = (
            self._last_meta_written_at is None
            or (now - self._last_meta_written_at) >= META_WRITE_INTERVAL_SEC
        )
        write_disk = first_or_closing or state_changed or periodic_due
        sync_disk = first_or_closing or state_changed
        result = self.writer.write_meta(
            state=state,
            ended_at=ended_at,
            current=self.current,
            sync=sync_disk,
            write_disk=write_disk,
        )
        if result is None or not self.current():
            return
        revision, meta, directory = result
        if directory is not None and write_disk:
            self._last_meta_written_at = now
            self._last_meta_sig = meta_sig
        try:
            with store.transaction() as db:
                if not self.current():
                    return
                db.execute(
                    """INSERT INTO companion_sessions
                       (target_id, session_key, room_id, anchor_uid, web_rid, state, directory,
                        message_count, thousand_updated_at, thousand_changes,
                        audience34_updated_at, audience34_changes, gap_count,
                        last_error_code, last_error_detail, started_at, updated_at)
                       VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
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
                        started_at=CASE WHEN companion_sessions.started_at>0 THEN companion_sessions.started_at ELSE excluded.started_at END,
                        updated_at=excluded.updated_at""",
                    (
                        self.spec.target_id,
                        self.spec.session_key,
                        self.spec.room_id,
                        self.spec.anchor_uid,
                        self.spec.web_rid,
                        state,
                        str(directory) if directory is not None else None,
                        meta["message_count"],
                        meta["thousand_updated_at"],
                        meta["thousand_changes"],
                        meta["audience34_updated_at"],
                        meta["audience34_changes"],
                        len(meta["gaps"]),
                        code,
                        detail,
                        self.writer.started_at or now,
                        now,
                    ),
                )
                visitor_key = (self.spec.target_id, self.spec.room_id)
                if ended_at is not None and directory is not None:
                    baidu_ledger.sealed(db, self.spec, self.token)
                if self._reopen_gap:
                    start, end = self._reopen_gap
                    db.execute("""UPDATE baidu_reopen_history SET resumed_at=?
                        WHERE target_id=? AND session_key=? AND room_id=? AND anchor_uid=?
                        AND previous_at=? AND reopened_at<=? AND resumed_at IS NULL
                        AND seq=(SELECT MAX(seq) FROM baidu_reopen_history WHERE target_id=? AND session_key=?)""",
                        (end, self.spec.target_id, self.spec.session_key, self.spec.room_id, self.spec.anchor_uid,
                         start, end, self.spec.target_id, self.spec.session_key))
                if not self._registered and directory is not None:
                    db.execute("DELETE FROM companion_repair_faults WHERE target_id=? AND room_id=?", visitor_key)
                if meta.get("visitors_sealed"):
                    db.execute("DELETE FROM companion_visitor_work WHERE target_id=? AND room_id=? AND token=?",
                               (*visitor_key, self.token))
                elif directory is not None and (not self._registered or self.visitor_error):
                    db.execute("INSERT OR REPLACE INTO companion_visitor_work VALUES(?,?,?,?)",
                               (*visitor_key, self.token, self._visitor_retry))
                if queue:
                    db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=? AND version=?",
                               (self.spec.target_id, self.spec.room_id, queue["version"]))
                if ended_at is not None and directory is not None and self._visitor_locks:
                    # 交给历史补导时保留本代退避档，重启也不能绕过到期时间。
                    reason = f"visitor_lock_{min(self._visitor_locks, len(LOCK_DELAYS))}"
                    db.execute("""INSERT OR REPLACE INTO companion_repair_faults
                        VALUES(?,?,?,NULL,?,'temporary',?)""", (*visitor_key, self.spec.session_key, self.token, reason))
            self._registered = directory is not None
            self._reopen_gap = None
            self.writer.saved_revision = revision
            if meta.get("visitors_sealed"):
                gen = meta.get("visitor_generation")
                if gen and self._indexed_generation != gen:
                    self.manager._index_sealed_visitors(
                        self.spec.target_id,
                        self.spec.room_id,
                        self.spec.anchor_uid,
                        self.spec.nickname,
                        directory,
                        meta,
                    )
                    self._indexed_generation = gen
                self.manager._retire_book(visitor_key, directory, meta)
        except Exception as exc:
            exc.companion_step = "summary_db"
            logger.warning("写入伴随会话摘要失败，将重试")
            raise

    async def _set_state_async(self, state: str, error_code: str | None = None, error_detail: str | None = None) -> None:
        if (state, error_code, error_detail) != (self.state, self.last_error_code, self.last_error_detail):
            self.state = state
            self.last_error_code = error_code
            self.last_error_detail = error_detail
            self.summary_needed.set()

    async def _persist_summary_async(self) -> None:
        self.summary_needed.set()

    async def _summary_loop(self):
        while not self.stop_event.is_set():
            try:
                delay = SUMMARY_INTERVAL_SEC
                if self.visitor_error:
                    delay = min(delay, max(.01, self._visitor_retry - self.manager.clock()))
                await asyncio.wait_for(self.summary_needed.wait(), delay)
            except TimeoutError:
                if self.writer.saved_revision == self.writer.revision and not self.visitor_error:
                    continue
            self.summary_needed.clear()
            if self.stop_event.is_set():
                break
            try:
                await self._disk(self._persist_summary)
                self._write_error = None
                if self.writer.extra_meta.get("visitor_pending") and not self.visitor_error:
                    # 追赶批只写游客事务，追平或到下一次摘要时才一起发布进度。
                    deadline = self.manager.monotonic() + SUMMARY_INTERVAL_SEC
                    while (not self.stop_event.is_set() and not self.summary_needed.is_set()
                           and self.manager.monotonic() < deadline and self.current()):
                        await self._disk(self._catch_up)
                        if self.visitor_error or not self.writer.extra_meta.get("visitor_pending"):
                            break
                    self.summary_needed.set()
            except Exception as exc:
                self._write_error = type(exc).__name__
                await self._report_error("summary_failed", exc)
                if not await self._sleep_or_stop(1):
                    break
                self.summary_needed.set()

    def _catch_up(self):
        with self.writer.serial:
            if self.current():
                self._advance_visitors(False)

    async def _report_error(self, code, exc):
        detail = type(exc).__name__
        if code == "summary_failed":
            # 台账仍只存类型。异常正文和文件路径可能含有私人信息。
            errno = getattr(exc, "errno", None)
            winerror = getattr(exc, "winerror", None)
            logger.warning("伴随采集异常 %s，正在恢复：%s step=%s errno=%s winerror=%s",
                           code, detail, getattr(exc, "companion_step", "summary"),
                           errno if type(errno) is int else None, winerror if type(winerror) is int else None)
        else:
            logger.warning("伴随采集异常 %s，正在恢复：%s", code, format_exc_code(exc))
        def report():
            now = self.manager.clock()
            with self.manager.store.transaction() as db:
                if self.current():
                    db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,state,
                        last_error_code,last_error_detail,started_at,updated_at) VALUES(?,?,?,'reconnecting',?,?,?,?)
                        ON CONFLICT(target_id,session_key) DO UPDATE SET state='reconnecting',
                        started_at=CASE WHEN companion_sessions.started_at>0 THEN companion_sessions.started_at ELSE excluded.started_at END,
                        last_error_code=excluded.last_error_code,last_error_detail=excluded.last_error_detail,
                        updated_at=excluded.updated_at""",
                        (self.spec.target_id, self.spec.session_key, self.spec.room_id, code, detail, self.writer.started_at or now, now))
        try:
            await self._disk(report)
        except Exception:
            logger.warning("伴随异常暂时无法记入台账")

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
            try:
                cred = await asyncio.to_thread(self.manager.credentials.load_active)
            except CredentialError as exc:
                if exc.transient:
                    logger.warning("读取网页采集凭据遇瞬时锁冲突，稍后重试（绝不覆写本机失效状态）: %s", exc)
                    raise GateError("transient_credential_io", str(exc)) from None
                raise
            if self.manager.gate.credential_version != ver or (cred and cred.version != ver):
                continue
            if cred is None:
                return None
            if cred.state != "valid" or not cred.cookie or not cred.collector_uid:
                detail = cred.last_error or "网页采集凭据已失效，请在本机更新"
                self.manager.gate.mark_credential_invalid(detail, persist=False, version=ver)
                return cred
            return cred
        return None

    async def _fetch_rank_once(self, source: str, *, capture_phase: str, timeout: float = 10.0, cred=None) -> bool:
        if not self.spec.anchor_uid:
            return False
        if source in ("audience34", "audience30"):
            return await self._fetch_guest_rank_once(source, capture_phase=capture_phase, timeout=timeout)

        items = self._items()
        if cred is None:
            try:
                cred = await self._load_ready_credential()
            except GateError as exc:
                if exc.code == "transient_credential_io":
                    self.health.failure(source, exc.code, str(exc), self.manager.clock())
                    await self._persist_summary_async()
                    return False
                raise
        if cred is None or cred.state != "valid" or not cred.cookie or not cred.collector_uid or self.manager.gate.is_credential_invalid:
            is_invalid = self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid")
            code = "credential_invalid" if is_invalid else "credential_unconfigured"
            detail = (
                cred.last_error
                if cred and cred.last_error
                else ("网页采集凭据已失效，请在本机更新" if is_invalid else "未配置本机网页采集凭据")
            )
            await self._enter_degraded(code, detail, items)
            return False

        req = thousand_rank_request(self.spec.web_rid, self.spec.room_id, self.spec.anchor_uid, cred.cookie)
        req_stop = None if capture_phase == "after_end" else self.stop_event
        try:
            resp = await self.manager.gate.http_get(
                req, timeout=timeout, version=cred.version, stop_event=req_stop
            )
            now = self.manager.clock()
            parsed = parse_thousand_rank(resp.body, observed_at=now, capture_phase=capture_phase)

            def current():
                return self.current() and cred.version == self.manager.gate.credential_version

            if not current():
                return False
            self._thousand_parse_failures = 0
            had_error = bool(self.health.sources.get(source, {}).get("error"))
            changed = await self._disk(self.writer.record_rank, parsed, current=current, raw_body=resp.body)
            if not current():
                return False
            self.health.success(source)
            state_recovered = False
            if self._degraded and not self.manager.gate.is_credential_invalid:
                await self._exit_degraded(self._items(), record_recovered=True)
                state_recovered = True
            if self.state in ("connecting", "rate_limited", "credential_invalid", "collecting_guest"):
                await self._mark_active_collecting()
                state_recovered = True
            if changed or had_error or state_recovered:
                await self._persist_summary_async()
            return True
        except TimeoutError:
            if not self.current() or cred.version != self.manager.gate.credential_version:
                return False
            self.health.failure(source, f"{source}_timeout", f"拉取榜单超过 {timeout:.0f} 秒上限", self.manager.clock())
            await self._persist_summary_async()
            return False
        except GateError as exc:
            if not self.current() or cred.version != self.manager.gate.credential_version or exc.code in ("credential_changed", "stopped"):
                return False
            if exc.code == "credential_invalid":
                await self._enter_degraded("credential_invalid", str(exc), self._items())
            elif exc.code == "rate_limited":
                await self._set_state_async("rate_limited", "rate_limited", str(exc))
            else:
                self.health.failure(source, exc.code, str(exc), self.manager.clock())
                await self._persist_summary_async()
            return False
        except (RankParseError, OSError, ValueError) as exc:
            if cred.version != self.manager.gate.credential_version or not self.current():
                return False
            now = self.manager.clock()
            if isinstance(exc, RankParseError) and exc.status_code == 10014:
                self._thousand_parse_failures = 0
                observed = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
                if not self.current() or cred.version != self.manager.gate.credential_version:
                    return False
                if not (observed.get("natural") and not self.shutdown_requested and not self.manual_disabled
                        and now >= observed["confirmed"]):
                    self.health.defer(source, now, observed, self.scan)
            else:
                if isinstance(exc, RankParseError):
                    self._thousand_parse_failures += 1
                    if self._thousand_parse_failures >= AUTH_BIZ_ERROR_THRESHOLD:
                        self._thousand_parse_failures = 0
                        try:
                            outcome = await self.manager.verify_auth_credential_live(
                                cred, stop_event=self.stop_event
                            )
                        except GateError as v_exc:
                            if v_exc.code in ("credential_changed", "stopped"):
                                return False
                            outcome = "inconclusive"
                        if outcome == "invalid":
                            await self._enter_degraded(
                                "credential_invalid",
                                "千钻榜连续异常且经账号核验确认凭据已失效，请在本机更新",
                                self._items(),
                            )
                            return False
                self.health.failure(
                    source,
                    f"{source}_parse_failed",
                    str(exc) if isinstance(exc, RankParseError) else type(exc).__name__,
                    now,
                )
            await self._persist_summary_async()
            return False

    async def _fetch_guest_rank_once(self, source: str, *, capture_phase: str, timeout: float = 10.0) -> bool:
        """34 榜与 30 榜始终走纯游客通道（GuestGate），绝不接触登录 Cookie。"""
        if not self.spec.anchor_uid:
            return False

        def build_req(cookie: str):
            if source == "audience30":
                return audience30_rank_request(self.spec.web_rid, self.spec.room_id, self.spec.anchor_uid, cookie)
            return audience34_rank_request(self.spec.web_rid, self.spec.room_id, self.spec.anchor_uid, cookie)

        req_stop = None if capture_phase == "after_end" else self.stop_event
        try:
            resp = await self.manager.guest_gate.http_get(
                build_req, timeout=timeout, stop_event=req_stop
            )
            now = self.manager.clock()
            parsed = (
                parse_audience30_rank(resp.body, observed_at=now, capture_phase=capture_phase, anchor_uid=self.spec.anchor_uid)
                if source == "audience30"
                else parse_audience34_rank(resp.body, observed_at=now, capture_phase=capture_phase, anchor_uid=self.spec.anchor_uid)
            )
            if not self.current():
                return False
            had_error = bool(self.health.sources.get(source, {}).get("error"))
            changed = await self._disk(self.writer.record_rank, parsed, current=self.current, raw_body=resp.body)
            if not self.current():
                return False
            self.health.success(source)
            state_recovered = False
            if self.state in ("connecting", "rate_limited") or (self.state == "idle" and self._items().any_guest_capable()):
                await self._mark_active_collecting()
                state_recovered = True
            if changed or had_error or state_recovered:
                await self._persist_summary_async()
            return True
        except TimeoutError:
            if not self.current():
                return False
            self.health.failure(source, f"{source}_timeout", f"拉取榜单超过 {timeout:.0f} 秒上限", self.manager.clock())
            await self._persist_summary_async()
            return False
        except GateError as exc:
            if not self.current() or exc.code == "stopped":
                return False
            if exc.code == "rate_limited":
                await self._set_state_async("rate_limited", "rate_limited", str(exc))
            else:
                self.health.failure(source, exc.code, str(exc), self.manager.clock())
                await self._persist_summary_async()
            return False
        except (RankParseError, OSError, ValueError) as exc:
            if not self.current():
                return False
            now = self.manager.clock()
            if isinstance(exc, RankParseError) and exc.status_code == 10014:
                observed = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
                if not self.current():
                    return False
                if not (observed.get("natural") and not self.shutdown_requested and not self.manual_disabled
                        and now >= observed["confirmed"]):
                    self.health.defer(source, now, observed, self.scan)
            else:
                self.health.failure(
                    source,
                    f"{source}_parse_failed",
                    str(exc) if isinstance(exc, RankParseError) else type(exc).__name__,
                    now,
                )
            await self._persist_summary_async()
            return False

    async def _rank_loop(self, source: str) -> None:
        while not self.stop_event.is_set():
            cfg_evt = self.manager.config_changed
            gate_evt = self.manager.gate.changed
            cfg = await asyncio.to_thread(self.manager.current_config)
            items = cfg.resolve_items(self.spec.target_id)

            if not items.rank_enabled(source):
                if source == "thousand" and not items.needs_login() and self._degraded:
                    await self._exit_degraded(items, record_recovered=True)
                    await self._mark_active_collecting()
                if not await self._wait_events(None, cfg_evt):
                    break
                continue

            if source == "thousand":
                try:
                    cred = await self._load_ready_credential()
                except GateError as exc:
                    if exc.code == "transient_credential_io":
                        if not await self._wait_events(5.0, gate_evt, cfg_evt):
                            break
                        continue
                    raise
                if (
                    cred is None
                    or cred.state != "valid"
                    or not cred.cookie
                    or not cred.collector_uid
                    or self.manager.gate.is_credential_invalid
                ):
                    is_invalid = self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid")
                    code = "credential_invalid" if is_invalid else "credential_unconfigured"
                    detail = (
                        cred.last_error
                        if cred and cred.last_error
                        else ("网页采集凭据已失效，暂停千钻榜轮询" if is_invalid else "未配置本机网页采集凭据")
                    )
                    await self._enter_degraded(code, detail, items)
                    await self.manager.gate.wait_until_credential_ready(self.stop_event, cfg_evt)
                    if self.stop_event.is_set():
                        break
                    continue
                await self._fetch_rank_once(source, capture_phase="live", timeout=FINAL_RANK_TIMEOUT_SEC, cred=cred)
                if self.manager.gate.is_credential_invalid or cred.version != self.manager.gate.credential_version:
                    continue
                cfg = await asyncio.to_thread(self.manager.current_config)
                interval = float(cfg.rank_interval(source))
                if not await self._wait_events(interval, gate_evt, cfg_evt):
                    break
            else:
                await self._fetch_rank_once(source, capture_phase="live", timeout=FINAL_RANK_TIMEOUT_SEC)
                if self.manager.guest_gate.is_rate_limited:
                    wait_sec = max(1.0, self.manager.guest_gate.cooldown_remaining())
                    if not await self._wait_events(wait_sec, cfg_evt):
                        break
                    continue
                cfg = await asyncio.to_thread(self.manager.current_config)
                interval = float(cfg.rank_interval(source))
                if not await self._wait_events(interval, cfg_evt):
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

    @staticmethod
    def _pk_mark_bounded(store: OrderedDict[str, bool], key: str) -> None:
        store[key] = True
        store.move_to_end(key)
        while len(store) > PK_TRACK_LIMIT:
            store.popitem(last=False)

    def _pk_remember_locked(self, pk: dict[str, Any]) -> None:
        bid = pk.get("battle_id")
        cid = pk.get("channel_id")
        if bid:
            self._pk_active_battle_id = bid
            if cid:
                self._pk_battle_channels[bid] = cid
                self._pk_battle_channels.move_to_end(bid)
                while len(self._pk_battle_channels) > PK_TRACK_LIMIT:
                    self._pk_battle_channels.popitem(last=False)
        if cid:
            self._pk_active_channel_id = cid
        anchors = pk.get("anchors") or []
        if bid and anchors:
            entry = self._pk_anchors.setdefault(bid, {})
            self._pk_anchors.move_to_end(bid)
            for item in anchors:
                aid = item.get("anchor_id")
                if not aid:
                    continue
                merged = dict(entry.get(aid) or {"anchor_id": aid})
                for key in ("sec_anchor_id", "nickname", "room_id", "team_id", "is_host"):
                    if item.get(key) is not None:
                        merged[key] = item[key]
                entry[aid] = merged
            self._pk_mark_bounded(self._pk_has_meta, bid)
            if cid:
                self._pk_mark_bounded(self._pk_has_meta, f"ch:{cid}")
            while len(self._pk_anchors) > PK_TRACK_LIMIT:
                self._pk_anchors.popitem(last=False)
        elif pk.get("kind") in ("start", "http_snapshot"):
            if bid:
                self._pk_mark_bounded(self._pk_has_meta, bid)
            if cid:
                self._pk_mark_bounded(self._pk_has_meta, f"ch:{cid}")
        if pk.get("kind") == "punish_end" and bid and bid == self._pk_active_battle_id:
            self._pk_active_battle_id = None

    @staticmethod
    def _pk_extract_score_state(pk: dict[str, Any]) -> tuple[dict[str, int], tuple[tuple[str, int | None], ...]]:
        nums: dict[str, int] = {}
        ranks: list[tuple[str, int | None]] = []
        for s in pk.get("scores") or ():
            if not isinstance(s, dict):
                continue
            aid = s.get("anchor_id")
            if not aid:
                continue
            aid_str = str(aid)
            raw_val = s.get("value")
            if isinstance(raw_val, int) and not isinstance(raw_val, bool):
                nums[aid_str] = raw_val
            elif isinstance(raw_val, str) and raw_val.strip().isdigit():
                nums[aid_str] = int(raw_val.strip())
            br = s.get("battle_rank")
            ranks.append((aid_str, br if isinstance(br, int) and not isinstance(br, bool) else None))
        ranks.sort(key=lambda item: item[0])
        score_order = tuple(a for a, _ in sorted(nums.items(), key=lambda kv: (-kv[1], kv[0])))
        return nums, (tuple(ranks), score_order)

    def _pk_drain_pending_locked(self, bid: str | None = None, *, exclude: str | None = None) -> list[dict[str, Any]]:
        if not self._pk_pending_scores:
            return []
        if bid is not None:
            rec = self._pk_pending_scores.pop(bid, None)
            return [rec] if rec is not None else []
        if exclude is not None:
            out: list[dict[str, Any]] = []
            for k in list(self._pk_pending_scores):
                if k != exclude:
                    rec = self._pk_pending_scores.pop(k, None)
                    if rec is not None:
                        out.append(rec)
            return out
        out = list(self._pk_pending_scores.values())
        self._pk_pending_scores.clear()
        return out

    def _pk_filter_scores_locked(
        self, bid: str, pk: dict[str, Any], now: float, record: dict[str, Any]
    ) -> tuple[bool, dict[str, Any] | None]:
        """对纯 scores 帧做防乱序倒退与轻节流；返回 (should_skip, flushed_record_or_current)。"""
        max_scores = self._pk_max_scores
        last_written_map = self._pk_last_written_scores
        pending_map = self._pk_pending_scores
        cur_nums, cur_ranks = self._pk_extract_score_state(pk)
        if cur_nums:
            prev_max = max_scores.get(bid)
            if prev_max is not None:
                any_lower = any(cur_nums[a] < prev_max[a] for a in cur_nums if a in prev_max)
                any_higher = any(cur_nums[a] > prev_max.get(a, -1) for a in cur_nums)
                if any_lower and not any_higher:
                    # 乱序过期回退包：直接丢弃，不更新高水位也不污染轨迹。
                    return True, None
                for a, v in cur_nums.items():
                    if v > prev_max.get(a, -1):
                        prev_max[a] = v
                max_scores.move_to_end(bid)
            else:
                max_scores[bid] = dict(cur_nums)
                while len(max_scores) > PK_TRACK_LIMIT:
                    max_scores.popitem(last=False)

        min_interval = float(self.pk_scores_min_interval_sec)
        last = last_written_map.get(bid)
        bypass = last is None
        if last is not None:
            last_at, last_nums, last_ranks = last
            if (now - last_at) >= min_interval:
                bypass = True
            elif cur_ranks != last_ranks:
                bypass = True
            elif any((v - last_nums.get(a, 0)) >= 1000 for a, v in cur_nums.items()):
                bypass = True
            elif not cur_nums:
                bypass = True

        if not bypass:
            pending_map[bid] = record
            pending_map.move_to_end(bid)
            while len(pending_map) > PK_TRACK_LIMIT:
                pending_map.popitem(last=False)
            return True, None

        pending_map.pop(bid, None)
        last_written_map[bid] = (now, dict(cur_nums), cur_ranks)
        last_written_map.move_to_end(bid)
        while len(last_written_map) > PK_TRACK_LIMIT:
            last_written_map.popitem(last=False)
        return False, record

    def _pk_flush_pending(self) -> int:
        with self._pk_lock:
            flushed = self._pk_drain_pending_locked()
        if flushed:
            return self.writer.append_pk_events(flushed)
        return 0

    def _pk_lookup_anchor_meta(self, battle_id: str, anchor_id: str) -> tuple[str | None, str | None]:
        with self._pk_lock:
            anchor = (self._pk_anchors.get(battle_id) or {}).get(anchor_id) or {}
            sec_anchor_id = anchor.get("sec_anchor_id")
            channel_id = self._pk_battle_channels.get(battle_id) or self._pk_active_channel_id
            return sec_anchor_id, channel_id

    def _schedule_pk_actions(self, actions: list[tuple[str, str, str | None]]) -> None:
        if not actions or self.stop_event.is_set() or not self.current():
            return
        for action, track_key, channel_id in actions:
            key = (action, track_key)
            with self._pk_lock:
                if key in self._pk_inflight:
                    continue
                self._pk_inflight.add(key)
            battle_id = None if track_key.startswith("ch:") else track_key
            coro = (
                self._run_pk_cold_start(track_key, battle_id, channel_id)
                if action == "cold"
                else self._run_pk_finish_ranklist(track_key, channel_id)
            )
            task = asyncio.create_task(coro)
            self._pk_tasks.add(task)
            task.add_done_callback(self._pk_tasks.discard)

    async def _record_pk_ranklist_status(
        self,
        battle_id: str,
        channel_id: str | None,
        anchor_id: str,
        *,
        status: str,
        reason: str,
        attempts: int,
    ) -> None:
        if not self.current():
            return
        now = self.manager.clock()
        rec = {
            "schema_version": 1,
            "received_at": now,
            "received_at_bj": format_bj_iso(now),
            "method": "HttpRanklistStatus",
            "message_id": None,
            "pk": {
                "kind": "ranklist_status",
                "battle_id": battle_id,
                "channel_id": channel_id,
                "target_anchor_id": anchor_id,
                "status": status,
                "reason": reason,
                "attempts": attempts,
            },
        }
        try:
            await self._disk(self.writer.append_pk_events, [rec])
            self.summary_needed.set()
        except Exception:
            logger.debug("记录 PK 终榜状态失败，忽略", exc_info=True)

    async def _run_pk_cold_start(self, track_key: str, battle_id: str | None, channel_id: str | None) -> None:
        """中途进房低频游客补查（纯 GuestGate，单局最多 1 次，绝不回退登录 Cookie）。"""
        try:
            if not self.spec.anchor_uid or not self.current() or self.stop_event.is_set():
                return
            _, cached_cid = self._pk_lookup_anchor_meta(battle_id or "", self.spec.anchor_uid)
            eff_channel_id = channel_id or cached_cid or ""

            def build_req(cookie: str):
                return linkmic_list_request(
                    self.spec.web_rid,
                    self.spec.room_id,
                    self.spec.anchor_uid,
                    eff_channel_id,
                    cookie,
                )

            resp = await self.manager.guest_gate.http_get(
                build_req, timeout=PK_HTTP_TIMEOUT_SEC, stop_event=self.stop_event
            )
            if not self.current():
                return
            now = self.manager.clock()
            await self._disk(
                self.writer.record_raw_pk_http,
                source="pk_linkmic_list",
                battle_id=battle_id,
                channel_id=eff_channel_id or None,
                target_anchor_id=self.spec.anchor_uid,
                observed_at=now,
                raw_body=resp.body,
            )
            snap = await self._disk(
                decode_linkmic_list_json,
                resp.body,
                room_id=self.spec.room_id,
                battle_id=battle_id,
                channel_id=eff_channel_id or None,
                received_at=now,
            )
            if snap is not None and self.current():
                with self._pk_lock:
                    self._pk_remember_locked(snap)
                rec = {
                    "schema_version": 1,
                    "received_at": now,
                    "received_at_bj": format_bj_iso(now),
                    "method": "HttpLinkMicList",
                    "message_id": None,
                    "pk": snap,
                }
                await self._disk(self.writer.append_pk_events, [rec])
                self.summary_needed.set()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("PK 游客冷启动补查失败，已忽略降级 track_key=%s", track_key, exc_info=True)
        finally:
            with self._pk_lock:
                self._pk_inflight.discard(("cold", track_key))

    async def _run_pk_finish_ranklist(self, battle_id: str, channel_id: str | None) -> None:
        """单局 PK 结算后低频自动查本房主播百人完整榜（单局仅 1 锚点；临时异常自动补试 1 次；绝不发总览告警）。"""
        try:
            anchor_id = self.spec.anchor_uid
            if not anchor_id or not self.current() or self.stop_event.is_set():
                return
            cred = await self._load_ready_credential()
            if (
                cred is None
                or cred.state != "valid"
                or not cred.cookie
                or not cred.collector_uid
                or self.manager.gate.is_credential_invalid
            ):
                await self._record_pk_ranklist_status(
                    battle_id, channel_id, anchor_id, status="unavailable", reason="no_credential", attempts=0
                )
                return
            if self.manager.rate_limiter.is_rate_limited_at(self.manager.monotonic()):
                await self._record_pk_ranklist_status(
                    battle_id, channel_id, anchor_id, status="unavailable", reason="rate_limited", attempts=0
                )
                return

            last_reason = "unknown"
            for attempt in (1, 2):
                if attempt == 2:
                    if self.stop_event.is_set() or not self.current():
                        return
                    if not await self._sleep_or_stop(self.manager.pk_finish_retry_delay_sec):
                        return
                    if not self.current():
                        return
                    cred = await self._load_ready_credential()
                    if (
                        cred is None
                        or cred.state != "valid"
                        or not cred.cookie
                        or not cred.collector_uid
                        or self.manager.gate.is_credential_invalid
                    ):
                        await self._record_pk_ranklist_status(
                            battle_id, channel_id, anchor_id, status="unavailable", reason="no_credential", attempts=1
                        )
                        return
                    if self.manager.rate_limiter.is_rate_limited_at(self.manager.monotonic()):
                        await self._record_pk_ranklist_status(
                            battle_id, channel_id, anchor_id, status="unavailable", reason="rate_limited", attempts=1
                        )
                        return

                sec_anchor_id, cached_cid = self._pk_lookup_anchor_meta(battle_id, anchor_id)
                eff_channel_id = channel_id or cached_cid or ""
                req = battle_ranklist_armies_request(
                    self.spec.web_rid,
                    self.spec.room_id,
                    anchor_id,
                    sec_anchor_id or "",
                    eff_channel_id,
                    battle_id,
                    cred.cookie,
                )
                transient = False
                try:
                    resp = await self.manager.gate.http_get(
                        req, timeout=PK_HTTP_TIMEOUT_SEC, version=cred.version, stop_event=None
                    )
                    if not self.current() or cred.version != self.manager.gate.credential_version:
                        return
                    now = self.manager.clock()
                    await self._disk(
                        self.writer.record_raw_pk_http,
                        source="pk_ranklist_armies",
                        battle_id=battle_id,
                        channel_id=eff_channel_id or None,
                        target_anchor_id=anchor_id,
                        observed_at=now,
                        raw_body=resp.body,
                    )
                    snap = await self._disk(
                        decode_ranklist_armies_json,
                        resp.body,
                        room_id=self.spec.room_id,
                        battle_id=battle_id,
                        channel_id=eff_channel_id or None,
                        target_anchor_id=anchor_id,
                        received_at=now,
                    )
                    if snap is not None and self.current():
                        with self._pk_lock:
                            self._pk_remember_locked(snap)
                        rec = {
                            "schema_version": 1,
                            "received_at": now,
                            "received_at_bj": format_bj_iso(now),
                            "method": "HttpRanklistArmies",
                            "message_id": None,
                            "pk": snap,
                        }
                        await self._disk(self.writer.append_pk_events, [rec])
                        self.summary_needed.set()
                        return
                    last_reason = "parse_failed"
                    transient = True
                except TimeoutError:
                    last_reason = "timeout"
                    transient = True
                except GateError as exc:
                    if exc.code == "rate_limited":
                        last_reason = "rate_limited"
                        transient = False
                    elif exc.code in ("credential_invalid", "credential_changed"):
                        last_reason = "credential_invalid"
                        transient = False
                    elif exc.code == "http_error":
                        status_code = getattr(exc, "http_status", None)
                        last_reason = f"http_{status_code}" if status_code else "http_error"
                        transient = status_code is None or status_code >= 500
                    else:
                        last_reason = exc.code or "network_error"
                        transient = True
                except (OSError, ValueError):
                    last_reason = "network_error"
                    transient = True

                if not transient or attempt == 2:
                    if self.current() and not self.stop_event.is_set():
                        await self._record_pk_ranklist_status(
                            battle_id,
                            eff_channel_id or None,
                            anchor_id,
                            status="unavailable",
                            reason=last_reason,
                            attempts=attempt,
                        )
                    return
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug("PK 终局完整榜拉取异常，已平滑降级 battle_id=%s", battle_id, exc_info=True)
        finally:
            with self._pk_lock:
                self._pk_inflight.discard(("finish", battle_id))

    def _parse_and_append_messages(
        self, raw_messages: Any, now: float, timing: FrameTiming, *, parse_started: float
    ) -> tuple[int, list[tuple[str, str, str | None]]]:
        items = self._items()
        enabled_types = items.enabled_message_types()
        want_likes = items.like_visitors
        want_pk = items.pk
        parsed_batch: list[dict[str, Any]] = []
        like_batch: list[dict[str, Any]] = []
        pk_batch: list[dict[str, Any]] = []
        pk_actions: list[tuple[str, str, str | None]] = []
        for raw in raw_messages:
            try:
                method = str(getattr(raw, "method", "") or "")
                short_method = method[7:] if method.startswith("Webcast") else method
                if short_method in PK_METHODS:
                    if want_pk:
                        pk = decode_ws_pk(method, bytes(getattr(raw, "payload", b"") or b""))
                        if pk is not None:
                            duplicate = False
                            pk_for_milestone = pk
                            with self._pk_lock:
                                if not pk.get("battle_id") and self._pk_active_battle_id:
                                    pk["battle_id"] = self._pk_active_battle_id
                                bid = pk.get("battle_id")
                                if not pk.get("channel_id"):
                                    cached_cid = (
                                        self._pk_battle_channels.get(bid)
                                        if bid
                                        else None
                                    ) or self._pk_active_channel_id
                                    if cached_cid:
                                        pk["channel_id"] = cached_cid
                                self._pk_remember_locked(pk)
                                sig = pk_dedupe_signature(pk)
                                if sig is not None:
                                    dkey = (bid or "_", str(pk.get("kind") or ""))
                                    if self._pk_dedupe.get(dkey) == sig:
                                        self._pk_dedupe.move_to_end(dkey)
                                        duplicate = True
                                    else:
                                        self._pk_dedupe[dkey] = sig
                                        self._pk_dedupe.move_to_end(dkey)
                                        while len(self._pk_dedupe) > PK_TRACK_LIMIT * 4:
                                            self._pk_dedupe.popitem(last=False)
                                cid = pk.get("channel_id") or (
                                    self._pk_battle_channels.get(bid) if bid else None
                                ) or self._pk_active_channel_id
                                cold_key = bid or (f"ch:{cid}" if cid else None)
                                has_meta = (
                                    (bid in self._pk_has_meta if bid else False)
                                    or (f"ch:{cid}" in self._pk_has_meta if cid else False)
                                )
                                if (
                                    cold_key
                                    and pk.get("kind") in ("scores", "status", "contributors")
                                    and not has_meta
                                    and cold_key not in self._pk_cold_done
                                    and ("cold", cold_key) not in self._pk_inflight
                                ):
                                    self._pk_mark_bounded(self._pk_cold_done, cold_key)
                                    pk_actions.append(("cold", cold_key, cid))
                                if (
                                    bid
                                    and (
                                        pk.get("kind") == "finish"
                                        or (pk.get("kind") == "status" and pk.get("status_raw") in (2, 3))
                                    )
                                    and bid not in self._pk_finish_done
                                    and ("finish", bid) not in self._pk_inflight
                                ):
                                    self._pk_mark_bounded(self._pk_finish_done, bid)
                                    pk_actions.append(("finish", bid, cid))
                                if pk.get("milestone") and not pk.get("anchors") and bid and bid in self._pk_anchors:
                                    pk_for_milestone = {**pk, "anchors": list(self._pk_anchors[bid].values())}
                            if not duplicate:
                                msg_id = str(getattr(raw, "msg_id", "") or "")
                                wrapped = {
                                    "schema_version": 1,
                                    "received_at": now,
                                    "received_at_bj": format_bj_iso(now),
                                    "method": method,
                                    "message_id": msg_id or None,
                                    "pk": pk,
                                }
                                battle_bucket = str(bid or cid or "_")
                                kind = pk.get("kind")
                                if kind == "scores":
                                    with self._pk_lock:
                                        skip_score, out_rec = self._pk_filter_scores_locked(battle_bucket, pk, now, wrapped)
                                    if not skip_score and out_rec is not None:
                                        pk_batch.append(out_rec)
                                else:
                                    with self._pk_lock:
                                        if kind == "start":
                                            # 战局切换：先冲刷此前其他战局挂起的最新比分，再重置新局节流水位。
                                            flushed_prev = self._pk_drain_pending_locked(exclude=battle_bucket)
                                            self._pk_max_scores.pop(battle_bucket, None)
                                            self._pk_last_written_scores.pop(battle_bucket, None)
                                            self._pk_pending_scores.pop(battle_bucket, None)
                                        else:
                                            flushed_prev = self._pk_drain_pending_locked(battle_bucket)
                                    if flushed_prev:
                                        pk_batch.extend(flushed_prev)
                                    pk_batch.append(wrapped)
                                if pk.get("milestone"):
                                    milestone = build_pk_milestone_message(
                                        pk_for_milestone,
                                        method=method,
                                        message_id=msg_id,
                                        room_id=self.spec.room_id,
                                        received_at=now,
                                    )
                                    if milestone is not None:
                                        parsed_batch.append(milestone)
                    continue
                if method == "WebcastLikeMessage" and want_likes:
                    like_item = parse_like_visitor(raw, received_at=now, anchor_uid=self.spec.anchor_uid)
                    if like_item is not None:
                        like_batch.append(like_item)
                    continue
                if not enabled_types:
                    continue
                item = parse_webcast_message(
                    raw,
                    room_id=self.spec.room_id,
                    received_at=now,
                    anchor_uid=self.spec.anchor_uid,
                    enabled_types=enabled_types,
                )
                if item is not None:
                    parsed_batch.append(item)
            except Exception:
                logger.debug("单条互动消息解析失败，跳过", exc_info=True)
        timing.parse = time.perf_counter() - parse_started
        if parsed_batch:
            added = self.writer.append_messages(
                parsed_batch,
                timing=timing,
                like_visitors=like_batch,
                pk_events=pk_batch,
            )
            return added, pk_actions
        if like_batch:
            try:
                self.writer.append_like_visitors(like_batch)
            except OSError as exc:
                logger.warning("写入次要副档 like_visitors.jsonl 失败，已局部跳过本批（不影响健康 WS）: %s", exc)
        if pk_batch:
            try:
                self.writer.append_pk_events(pk_batch)
            except OSError as exc:
                logger.warning("写入次要副档 pk_events.jsonl 失败，已局部跳过本批（不影响健康 WS）: %s", exc)
        return 0, pk_actions

    def _consume_messages(
        self, raw_messages: Any, queued_at: float, timing: FrameTiming
    ) -> tuple[int, list[tuple[str, str, str | None]]]:
        started = time.perf_counter()
        timing.queue = started - queued_at
        return self._parse_and_append_messages(raw_messages, self.manager.clock(), timing, parse_started=started)

    async def _append_batch(self, batch, version, timing):
        if version is not None:
            self.manager.gate.check_version(version)
        added, pk_actions = await self._ws_disk(self._consume_messages, batch, time.perf_counter(), timing)
        if pk_actions:
            self._schedule_pk_actions(pk_actions)
        if (added or self.writer.has_data) and self._first_batch:
            self._first_batch = False
            self.summary_needed.set()
        return added

    def _log_bad_ws_frame(self, exc: Exception) -> None:
        self._bad_ws_frame_count += 1
        now_mono = self.manager.monotonic()
        if (
            self._last_bad_ws_frame_log_mono <= 0.0
            or (now_mono - self._last_bad_ws_frame_log_mono) >= BAD_WS_FRAME_LOG_INTERVAL_SEC
        ):
            self._last_bad_ws_frame_log_mono = now_mono
            logger.warning(
                "伴随 WS 批内检测到损坏帧已逐帧隔离跳过（不连坐同批正常帧、不断连）room_id=%s count=%d err=%s",
                self.spec.room_id, self._bad_ws_frame_count, format_exc_code(exc),
            )

    def _process_ws_frames(self, frames: list[bytes], queued_at: float, timing: FrameTiming):
        """在独立写线程池中批量解压多帧 WS、逐帧隔离坏包、合并单次 .jsonl 落盘并按序收集 ACK（T151/T157）。"""
        started = time.perf_counter()
        timing.queue = started - queued_at
        now = self.manager.clock()
        decoded_list = []
        merged_messages: list[Any] = []
        for frame_data in frames:
            try:
                decoded = decode_push_frame(frame_data)
            except (gzip.BadGzipFile, zlib.error, DecodeError, ProtocolError, ValueError, OSError) as exc:
                self._log_bad_ws_frame(exc)
                continue
            decoded_list.append(decoded)
            if decoded.messages:
                merged_messages.extend(decoded.messages)
        unpacked = time.perf_counter()
        if merged_messages:
            added, pk_actions = self._parse_and_append_messages(merged_messages, now, timing, parse_started=unpacked)
        else:
            added, pk_actions = 0, []
        for frame_data in frames:
            if frame_data:
                self.writer.record_raw_ws(RECORD_WS_FRAME, frame_data, now)
        acks = [
            build_ack_frame(dec.log_id, dec.internal_ext)
            for dec in decoded_list
            if dec.need_ack and dec.internal_ext
        ]
        return len(merged_messages), added, pk_actions, acks, unpacked - started

    async def _prepare_acks_batch(self, frames: list[bytes], version: int | None) -> list[bytes]:
        """在专用写线程池批量处理积压 WS 帧并返回有序 ACK 列表；快帧零日志开销。"""
        timing = FrameTiming()
        started = time.perf_counter()
        msg_count = -1
        added = 0
        decode_sec = 0.0
        try:
            if version is not None:
                self.manager.gate.check_version(version)
            msg_count, added, pk_actions, acks, decode_sec = await self._ws_disk(
                self._process_ws_frames, frames, started, timing
            )
            if pk_actions:
                self._schedule_pk_actions(pk_actions)
            if (added or self.writer.has_data) and self._first_batch:
                self._first_batch = False
                self.summary_needed.set()
            return acks
        finally:
            total = time.perf_counter() - started
            if total >= SLOW_FRAME_SEC:
                decode = total if msg_count < 0 else decode_sec
                logger.warning(
                    "伴随慢帧 room_id=%s messages=%d written=%d first_dir=%s decode_ms=%.3f queue_ms=%.3f "
                    "parse_ms=%.3f resolve_ms=%.3f lock_wait_ms=%.3f io_open_ms=%.3f io_write_ms=%.3f total_ms=%.3f",
                    self.spec.room_id, max(0, msg_count), added, timing.first_dir, decode * 1000,
                    timing.queue * 1000, timing.parse * 1000, timing.resolve * 1000, timing.lock_wait * 1000,
                    timing.io_open * 1000, timing.io_write * 1000, total * 1000,
                )

    async def _prepare_ack(self, frame_data: bytes, version: int | None) -> bytes | None:
        acks = await self._prepare_acks_batch([frame_data], version)
        return acks[0] if acks else None

    def _compute_ws_mode(self, items: CompanionItems, cred_ready: bool) -> str:
        if not items.needs_ws():
            return "none"
        if items.needs_auth_ws():
            if cred_ready:
                return "auth"
            return "guest" if items.needs_guest_ws_if_degraded() else "none"
        return "guest"

    async def _ws_loop(self) -> None:
        backoff = 1.0
        gap_started: float | None = None
        gap_reason: str | None = None
        ws_was_disabled = False

        try:
            while not self.stop_event.is_set():
                # 在读取配置、凭据与异步签名建连前先抓取事件句柄，避免建连途中触发的凭据回升或热更新边沿信号丢失。
                cfg_evt = self.manager.config_changed
                gate_evt = self.manager.gate.changed
                items = self._items()
                cred = None
                cred_ready = False

                if not items.needs_ws():
                    ws_was_disabled = True
                    if not items.needs_login() and self._degraded:
                        await self._exit_degraded(items, record_recovered=True)
                        await self._mark_active_collecting()
                    else:
                        self._sync_meta_channel(items)
                    if not await self._wait_events(None, cfg_evt):
                        break
                    continue
                if ws_was_disabled:
                    ws_was_disabled = False
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = "ws_mode_switched"

                if items.needs_auth_ws():
                    try:
                        cred = await self._load_ready_credential()
                    except GateError as exc:
                        if exc.code == "transient_credential_io":
                            if not await self._wait_events(2.0, gate_evt, cfg_evt):
                                break
                            continue
                        raise
                    cred_ready = bool(
                        cred is not None
                        and cred.state == "valid"
                        and cred.cookie
                        and cred.collector_uid
                        and not self.manager.gate.is_credential_invalid
                    )
                    if cred_ready:
                        await self._exit_degraded(items, record_recovered=True)
                    else:
                        is_invalid = self.manager.gate.is_credential_invalid or (cred and cred.state == "invalid")
                        code = "credential_invalid" if is_invalid else "credential_unconfigured"
                        detail = (
                            cred.last_error
                            if cred and cred.last_error
                            else ("网页采集凭据已失效，等待本机更新" if is_invalid else "未配置本机网页采集凭据")
                        )
                        if not items.any_guest_capable():
                            if is_invalid and gap_started is None:
                                gap_started = self.manager.clock()
                                gap_reason = "credential_invalid"
                            await self._enter_degraded(code, detail, items)
                            await self.manager.gate.wait_until_credential_ready(self.stop_event, cfg_evt)
                            if self.stop_event.is_set():
                                break
                            continue
                        await self._enter_degraded(code, detail, items)
                        if not items.needs_guest_ws_if_degraded():
                            # 仅开了礼物（无其他 WS 项）但仍有 34/30 榜走纯游客：暂不开 WS，等凭据或配置变化。
                            await self.manager.gate.wait_until_credential_ready(self.stop_event, cfg_evt)
                            if self.stop_event.is_set():
                                break
                            continue
                else:
                    if not items.needs_login() and self._degraded:
                        await self._exit_degraded(items, record_recovered=True)
                    if self._room_guest_fallback_until > 0.0:
                        await self._exit_room_guest_fallback(recovered=True)

                room_temp_guest = False
                if cred_ready and self._room_guest_fallback_until > 0.0:
                    if gate_evt.is_set():
                        self._room_guest_fallback_until = 0.0
                    elif self.manager.monotonic() < self._room_guest_fallback_until:
                        room_temp_guest = items.needs_guest_ws_if_degraded()
                    else:
                        self._room_guest_fallback_until = 0.0

                mode = "guest" if room_temp_guest else self._compute_ws_mode(items, cred_ready)
                if mode == "none":
                    if not await self._wait_events(None, cfg_evt, gate_evt):
                        break
                    continue

                if self.state != "collecting_guest":
                    await self._set_state_async("connecting")
                immediate_reconnect = False
                try:
                    cred_version: int | None = None
                    fetch_push_server: str | None = None
                    if mode == "auth":
                        assert cred is not None and cred.collector_uid is not None
                        cred_version = cred.version
                        fetch_req = im_fetch_request(self.spec.room_id, cred.collector_uid, cred.cookie)
                        resp = await self.manager.gate.http_get(
                            fetch_req, timeout=10.0, version=cred_version, stop_event=self.stop_event
                        )
                        try:
                            cursor, internal_ext, init_messages, fetch_push_server = parse_im_fetch_response(
                                resp.body, self.spec.room_id
                            )
                        except ProtocolError as proto_exc:
                            self._im_fetch_proto_failures += 1
                            if self._im_fetch_proto_failures >= AUTH_BIZ_ERROR_THRESHOLD:
                                self._im_fetch_proto_failures = 0
                                outcome = await self.manager.verify_auth_credential_live(
                                    cred, stop_event=self.stop_event
                                )
                                if outcome == "invalid":
                                    raise GateError("credential_invalid", "im/fetch 连续异常且账号核验已失效") from None
                                if items.needs_guest_ws_if_degraded():
                                    await self._enter_room_guest_fallback(
                                        "im_fetch_protocol_error",
                                        inconclusive=(outcome != "valid"),
                                    )
                                    immediate_reconnect = True
                                    continue
                            raise proto_exc
                        self._im_fetch_proto_failures = 0
                        if resp.body:
                            await self._ws_disk(self.writer.record_raw_ws, RECORD_IM_FETCH, resp.body, self.manager.clock())
                        if init_messages:
                            if await self._append_batch(init_messages, cred_version, FrameTiming()):
                                self.summary_needed.set()
                        sig = await asyncio.to_thread(self.manager.sign_ws, self.spec.room_id, cred.collector_uid)
                        ws_uid = cred.collector_uid
                        ws_cursor = cursor
                        ws_internal_ext = internal_ext
                        ws_cookie = cred.cookie
                        self.manager.gate.check_version(cred_version)
                    else:
                        # 纯游客直连 WS：跳过 /webcast/im/fetch/，仅携带内存 ttwid 与随机 19 位 user_unique_id。
                        guest_cookie = await self.manager.guest_gate.guest_cookie()
                        guest_uid = generate_guest_uid()
                        sig = await asyncio.to_thread(self.manager.sign_ws, self.spec.room_id, guest_uid)
                        if (
                            items.needs_auth_ws()
                            and not room_temp_guest
                            and gate_evt.is_set()
                            and not self.manager.gate.is_credential_invalid
                        ):
                            immediate_reconnect = True
                            continue
                        ws_uid = guest_uid
                        ws_cursor = ""
                        ws_internal_ext = ""
                        ws_cookie = guest_cookie

                    ws_transport = self.manager.auth_transport if mode == "auth" else self.manager.guest_transport
                    candidates = build_ws_push_candidates(
                        mode=mode,
                        push_server=fetch_push_server,
                        recent_url=self.manager.recent_ws_url,
                    )
                    budget_deadline = self.manager.monotonic() + WS_CONNECT_BUDGET_SEC
                    last_connect_exc: Exception | None = None
                    for idx, candidate_url in enumerate(candidates):
                        if self.stop_event.is_set():
                            break
                        if cred_version is not None:
                            self.manager.gate.check_version(cred_version)
                        remaining = budget_deadline - self.manager.monotonic()
                        if idx > 0 and remaining <= 0.05:
                            if last_connect_exc is not None:
                                raise last_connect_exc
                            break
                        nodes_left = len(candidates) - idx
                        node_timeout = (
                            min(15.0, max(1.0, remaining))
                            if nodes_left == 1
                            else min(10.0, max(1.0, remaining / nodes_left))
                        )
                        ws_req = websocket_request(
                            self.spec.room_id,
                            ws_uid,
                            ws_cursor,
                            ws_internal_ext,
                            sig,
                            ws_cookie,
                            push_server=candidate_url,
                        )
                        ws_cm = ws_transport.ws_connect(ws_req, timeout=node_timeout)
                        try:
                            ws = await ws_cm.__aenter__()
                        except asyncio.CancelledError:
                            raise
                        except Exception as connect_exc:
                            last_connect_exc = connect_exc
                            can_fallback = (
                                idx + 1 < len(candidates)
                                and not self.stop_event.is_set()
                                and _is_retryable_ws_connect_error(connect_exc)
                                and (self.manager.monotonic() < budget_deadline - 0.05)
                            )
                            if can_fallback:
                                if cred_version is not None:
                                    self.manager.gate.check_version(cred_version)
                                logger.info(
                                    "伴随 WS 边缘节点建连失败，顺位回退下一节点 room_id=%s node=%s err=%s",
                                    self.spec.room_id,
                                    candidate_url,
                                    type(connect_exc).__name__,
                                )
                                continue
                            raise

                        self.manager.remember_ws_url(candidate_url)
                        ws_exc_info: tuple[Any, Any, Any] = (None, None, None)
                        try:
                            if cred_version is not None:
                                self.manager.gate.check_version(cred_version)
                            if mode == "auth":
                                self._ws_auth_inconclusive_failures = 0
                                if self._room_guest_fallback_gap_started is not None or "room_ws_fallback" in self.writer.extra_meta:
                                    await self._exit_room_guest_fallback(recovered=True)
                            if gap_started is not None:
                                await self._disk(
                                    self.writer.record_gap,
                                    gap_started,
                                    self.manager.clock(),
                                    gap_reason or "ws_reconnected",
                                    True,
                                )
                                self.summary_needed.set()
                                gap_started = None
                                gap_reason = None
                            backoff = 1.0
                            await self._mark_active_collecting()
                            conn_stop = asyncio.Event()
                            hb_task = asyncio.create_task(self._ws_heartbeat(ws, conn_stop))
                            recv_task: asyncio.Task[Any] | None = None
                            stop_task = asyncio.create_task(self.stop_event.wait())
                            cfg_task = asyncio.create_task(cfg_evt.wait())
                            cred_task: asyncio.Task[Any] | None = (
                                asyncio.create_task(gate_evt.wait())
                                if (mode == "auth" or self._degraded or room_temp_guest or items.needs_auth_ws())
                                else None
                            )
                            fallback_retry_task: asyncio.Task[Any] | None = None
                            if room_temp_guest and self._room_guest_fallback_until > 0.0:
                                wait_retry = max(0.01, self._room_guest_fallback_until - self.manager.monotonic())
                                fallback_retry_task = asyncio.create_task(self._sleep_or_stop(wait_retry))
                            try:
                                while not self.stop_event.is_set():
                                    if recv_task is None:
                                        recv_task = asyncio.create_task(ws.recv())
                                    watch = {recv_task, hb_task, stop_task, cfg_task}
                                    if cred_task is not None:
                                        watch.add(cred_task)
                                    if fallback_retry_task is not None:
                                        watch.add(fallback_retry_task)
                                    done, _ = await asyncio.wait(watch, return_when=asyncio.FIRST_COMPLETED)
                                    if stop_task in done and recv_task not in done:
                                        break
                                    if fallback_retry_task is not None and fallback_retry_task in done:
                                        if self.stop_event.is_set():
                                            break
                                        # 单房临时游客保底满 5 分钟：平滑退出并自动试回登录 WS。
                                        self._room_guest_fallback_until = 0.0
                                        immediate_reconnect = True
                                        break
                                    if cred_task is not None and cred_task in done:
                                        if mode == "auth":
                                            raise GateError("credential_changed", "采集凭据已变化")
                                        # 处于降级或单房保底纯游客 WS 时凭据发生更新：立即平滑退出重估并回升至登录态。
                                        if self._items().needs_auth_ws() and not self.manager.gate.is_credential_invalid:
                                            self._room_guest_fallback_until = 0.0
                                            immediate_reconnect = True
                                            break
                                        cred_task = asyncio.create_task(self.manager.gate.changed.wait())
                                    if cfg_task in done:
                                        new_items = self._items()
                                        now_cred_ready = self.manager.gate.credential_ready.is_set() and not self.manager.gate.is_credential_invalid
                                        if new_items.needs_login() and not now_cred_ready:
                                            is_invalid = self.manager.gate.is_credential_invalid
                                            deg_code = "credential_invalid" if is_invalid else "credential_unconfigured"
                                            deg_detail = (
                                                "网页采集凭据已失效，等待本机更新"
                                                if is_invalid
                                                else "未配置本机网页采集凭据"
                                            )
                                            await self._enter_degraded(deg_code, deg_detail, new_items)
                                        elif not new_items.needs_login() and self._degraded:
                                            await self._exit_degraded(new_items, record_recovered=True)
                                            await self._mark_active_collecting()
                                        else:
                                            self._sync_meta_channel(new_items)
                                        new_mode = "guest" if (room_temp_guest and new_items.needs_guest_ws_if_degraded()) else self._compute_ws_mode(new_items, now_cred_ready)
                                        if new_mode != mode:
                                            now_ts = self.manager.clock()
                                            if new_mode == "none":
                                                await self._disk(self.writer.record_gap, now_ts, now_ts, "ws_mode_switched", True)
                                                self.summary_needed.set()
                                            elif gap_started is None:
                                                gap_started = now_ts
                                                gap_reason = "ws_mode_switched"
                                            immediate_reconnect = True
                                            break
                                        cfg_task = asyncio.create_task(self.manager.config_changed.wait())
                                        if cred_task is None and (self._degraded or new_items.needs_auth_ws()):
                                            cred_task = asyncio.create_task(self.manager.gate.changed.wait())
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
                                        batch = [frame_data]
                                        total_bytes = len(frame_data)
                                        drain_exc: Exception | None = None
                                        while (
                                            len(batch) < WS_COALESCE_MAX_FRAMES
                                            and total_bytes < WS_COALESCE_MAX_BYTES
                                            and not self.stop_event.is_set()
                                            and _ws_has_buffered_frame(ws)
                                        ):
                                            try:
                                                extra = await ws.recv()
                                            except Exception as exc:
                                                drain_exc = exc
                                                break
                                            if isinstance(extra, str):
                                                extra = extra.encode("utf-8")
                                            batch.append(extra)
                                            total_bytes += len(extra)
                                        acks = await self._prepare_acks_batch(batch, cred_version)
                                        for ack in acks:
                                            await ws.send(ack)
                                        if drain_exc is not None:
                                            raise drain_exc
                            finally:
                                conn_stop.set()
                                for task in (recv_task, hb_task, stop_task, cfg_task, cred_task, fallback_retry_task):
                                    if task is not None and not task.done():
                                        task.cancel()
                                await asyncio.gather(
                                    *(t for t in (recv_task, hb_task, stop_task, cfg_task, cred_task, fallback_retry_task) if t is not None),
                                    return_exceptions=True,
                                )
                        except BaseException:
                            ws_exc_info = sys.exc_info()
                            raise
                        finally:
                            await ws_cm.__aexit__(*ws_exc_info)
                        break
                except GateError as exc:
                    if exc.code == "stopped":
                        break
                    if exc.code == "credential_changed":
                        immediate_reconnect = True
                        continue
                    if exc.code == "credential_invalid":
                        cur_items = self._items()
                        if cur_items.any_guest_capable():
                            await self._enter_degraded("credential_invalid", str(exc), cur_items)
                            immediate_reconnect = True
                            continue
                        if gap_started is None:
                            gap_started = self.manager.clock()
                            gap_reason = "credential_invalid"
                        await self._enter_degraded("credential_invalid", str(exc), cur_items)
                        await self.manager.gate.wait_until_credential_ready(self.stop_event, self.manager.config_changed)
                        if self.stop_event.is_set():
                            break
                        continue
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = exc.code if exc.code in ("network_error", "http_error", "rate_limited") else "ws_disconnected"
                    if exc.code == "rate_limited":
                        await self._set_state_async("rate_limited", "rate_limited", str(exc))
                        wait_sec = max(backoff, self.manager.rate_limiter.cooldown_remaining())
                        if not await self._wait_events(wait_sec, self.manager.config_changed):
                            break
                        continue
                    await self._set_state_async("reconnecting", exc.code, str(exc))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self.stop_event.is_set():
                        break
                    ws_status = _ws_handshake_status(exc)
                    if mode == "auth" and ws_status in (401, 403) and cred is not None:
                        # T157：登录 WS 握手 401/403 先调 1 次 /webcast/user/me/ 实锤；
                        # 真掉线才标全站 credential_invalid 切 collecting_guest，账号仍有效则仅本房临时游客保底 5 分钟。
                        try:
                            outcome = await self.manager.verify_auth_credential_live(
                                cred, stop_event=self.stop_event
                            )
                        except GateError as v_exc:
                            if v_exc.code == "credential_changed":
                                immediate_reconnect = True
                                continue
                            if v_exc.code == "stopped":
                                break
                            outcome = "inconclusive"
                        cur_items = self._items()
                        if outcome == "invalid":
                            if cur_items.any_guest_capable():
                                await self._enter_degraded(
                                    "credential_invalid",
                                    f"登录弹幕握手被拒（HTTP {ws_status}）且经账号核验确认凭据已失效",
                                    cur_items,
                                )
                                immediate_reconnect = True
                                continue
                            if gap_started is None:
                                gap_started = self.manager.clock()
                                gap_reason = "credential_invalid"
                            await self._enter_degraded(
                                "credential_invalid",
                                f"登录弹幕握手被拒（HTTP {ws_status}）且经账号核验确认凭据已失效",
                                cur_items,
                            )
                            await self.manager.gate.wait_until_credential_ready(
                                self.stop_event, self.manager.config_changed
                            )
                            if self.stop_event.is_set():
                                break
                            continue
                        if outcome == "valid":
                            self._ws_auth_inconclusive_failures = 0
                            if cur_items.needs_guest_ws_if_degraded():
                                await self._enter_room_guest_fallback(f"ws_handshake_http_{ws_status}")
                                immediate_reconnect = True
                                continue
                        else:
                            # /webcast/user/me/ 因瞬时网络异常无结论：仅在连续受阻后才切单房临时游客保底，避免首次无结论立即抢切。
                            self._ws_auth_inconclusive_failures += 1
                            if (
                                self._ws_auth_inconclusive_failures >= AUTH_BIZ_ERROR_THRESHOLD
                                and cur_items.needs_guest_ws_if_degraded()
                            ):
                                self._ws_auth_inconclusive_failures = 0
                                await self._enter_room_guest_fallback(
                                    f"ws_handshake_http_{ws_status}",
                                    inconclusive=True,
                                )
                                immediate_reconnect = True
                                continue
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = "ws_disconnected"
                    if mode == "guest":
                        # 游客 WS 连接异常（含 401/403）仅刷新一次匿名游客 ttwid，绝不触碰或影响登录凭据。
                        try:
                            await self.manager.guest_gate.guest_cookie(force_refresh=True)
                        except GateError:
                            pass
                    await self._set_state_async("reconnecting", "ws_disconnected", type(exc).__name__)

                if immediate_reconnect:
                    backoff = 1.0
                    continue
                sleep_task = asyncio.create_task(self._sleep_or_stop(backoff))
                cfg_wake = asyncio.create_task(cfg_evt.wait())
                cred_wake = asyncio.create_task(gate_evt.wait())
                try:
                    done, pending = await asyncio.wait(
                        {sleep_task, cfg_wake, cred_wake},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                    if sleep_task in done and not sleep_task.result():
                        break
                    if self.stop_event.is_set():
                        break
                finally:
                    for task in (sleep_task, cfg_wake, cred_wake):
                        if not task.done():
                            task.cancel()
                backoff = min(30.0, backoff * 2)
        finally:
            if gap_started is not None:
                await self._disk(
                    self.writer.record_gap,
                    gap_started,
                    self.manager.clock(),
                    gap_reason or "session_ended_during_gap",
                    False,
                )

    async def _supervise(self, name, work, *args):
        delay = 1
        while not self.stop_event.is_set():
            try:
                await work(*args)
                if self.stop_event.is_set():
                    return
                raise RuntimeError("伴随子任务意外结束")
            except Exception as exc:
                await self._disk(self.writer.record_gap, self.manager.clock(), None, name, False)
                await self._set_state_async("reconnecting", name, type(exc).__name__)
                await self._report_error(name, exc)
                if not await self._sleep_or_stop(delay):
                    return
                delay = min(delay * 2, 30)

    async def run(self) -> None:
        children = [
            asyncio.create_task(self._supervise("ws_disconnected", self._ws_loop)),
            asyncio.create_task(self._supervise("thousand_failed", self._rank_loop, "thousand")),
            asyncio.create_task(self._supervise("audience34_failed", self._rank_loop, "audience34")),
            asyncio.create_task(self._supervise("audience30_failed", self._rank_loop, "audience30")),
            asyncio.create_task(self._supervise("summary_failed", self._summary_loop)),
        ]
        try:
            await self.stop_event.wait()
        finally:
            self.stop_event.set()
            for task in children:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*children, return_exceptions=True)
        try:
            if not self.current():
                return
            if self._pk_tasks:
                pending_pk = [t for t in list(self._pk_tasks) if not t.done()]
                if pending_pk:
                    if self.shutdown_requested:
                        for t in pending_pk:
                            t.cancel()
                        await asyncio.gather(*pending_pk, return_exceptions=True)
                    else:
                        _, still_pk = await asyncio.wait(pending_pk, timeout=PK_STOP_WAIT_SEC)
                        for t in still_pk:
                            t.cancel()
                        if still_pk:
                            await asyncio.gather(*still_pk, return_exceptions=True)
            if self._degraded_gap_started is not None:
                started = self._degraded_gap_started
                self._degraded_gap_started = None
                await self._disk(self.writer.record_gap, started, self.manager.clock(), "credential_degraded", False)
            if self._room_guest_fallback_gap_started is not None:
                await self._exit_room_guest_fallback(recovered=False)
            await self._disk(self._pk_flush_pending)
            self.state = "closing"
            try:
                await self._disk(self._persist_summary)
            except Exception as exc:
                await self._report_error("summary_failed", exc)
            if self.natural_end and self.current():
                latest = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
                self.natural_end = bool(latest.get("natural"))
            if (
                self.natural_end
                and not self.manual_disabled
                and not self.shutdown_requested
                and self.current()
                and self._items().rank_34
            ):
                self.final_rank = asyncio.create_task(
                    self._fetch_rank_once("audience34", capture_phase="after_end", timeout=FINAL_RANK_TIMEOUT_SEC)
                )
                try:
                    await self.final_rank
                except asyncio.CancelledError:
                    if self.current() and not self.shutdown_requested:
                        raise
                finally:
                    self.final_rank = None
            if self.current():
                obs = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
                if not self.natural_end or self.manual_disabled or self.shutdown_requested:
                    obs["natural"] = False
                self.health.reconcile(obs, self.manager.clock(), self.scan, closing=True)
            if not self.current():
                return
            end_state = "stopped" if (self.manual_disabled or self.shutdown_requested) else "finished"
            self.state = end_state
            if self.shutdown_requested:
                self.last_error_code = "scheduler_shutdown"
                self.last_error_detail = "主控服务关闭中断伴随采集"
            await self._disk(self._persist_summary, self.manager.clock())
        finally:
            await self._disk(self.close_resources)
            if self.current():
                await self._disk(self.writer.close)


class CompanionManager:
    """挂载在 FastAPI lifespan 中的场次伴随采集管理器。"""

    def __init__(
        self,
        runtime: Any,
        *,
        transport: CompanionTransport | None = None,
        guest_transport: CompanionTransport | None = None,
        sign_ws: Callable[[str, str], str] = websocket_signature,
        ttwid_provider: Callable[[], Any] | None = None,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.perf_counter,
        poll_interval_sec: float = 1.0,
        idle_poll_interval_sec: float | None = None,
        pk_finish_retry_delay_sec: float = 4.0,
        pk_manual_cooldown_sec: float = 5.0,
        room_auth_retry_sec: float = ROOM_AUTH_RETRY_SEC,
        verify_cooldown_sec: float = VERIFY_COOLDOWN_SEC,
    ):
        self.runtime = runtime
        # T139：生产默认分别为登录与游客通道创建物理隔离的传输池；单注入测试替身时保持兼容。
        if transport is None and guest_transport is None:
            self.auth_transport: CompanionTransport = DefaultCompanionTransport()
            self.guest_transport: CompanionTransport = DefaultCompanionTransport()
        elif transport is not None and guest_transport is None:
            self.auth_transport = transport
            self.guest_transport = transport
        else:
            self.auth_transport = transport or DefaultCompanionTransport()
            self.guest_transport = guest_transport or DefaultCompanionTransport()
        self.sign_ws = sign_ws
        self.clock = clock
        self.monotonic = monotonic
        self.poll_interval_sec = poll_interval_sec
        self.pk_finish_retry_delay_sec = max(0.0, float(pk_finish_retry_delay_sec))
        self.pk_manual_cooldown_sec = max(0.0, float(pk_manual_cooldown_sec))
        self.room_auth_retry_sec = max(0.05, float(room_auth_retry_sec))
        self.verify_cooldown_sec = max(0.0, float(verify_cooldown_sec))
        self._verify_lock = asyncio.Lock()
        self._verify_cache: tuple[int, float, str] | None = None
        self.idle_poll_interval_sec = (
            idle_poll_interval_sec
            if idle_poll_interval_sec is not None
            else (5.0 if poll_interval_sec >= 1.0 else min(5.0, poll_interval_sec * 5.0))
        )
        self._last_sync_idle = False
        self._last_repair_worked = False
        self.credentials = CredentialStore(runtime.config.data_dir)
        self.rate_limiter = SharedRateLimiter(monotonic=monotonic)
        self.gate = AccountGate(
            self.credentials,
            self.auth_transport,
            rate_limiter=self.rate_limiter,
            min_interval_provider=lambda: self.current_config().http_min_interval_sec,
            monotonic=monotonic,
        )
        self.guest_gate = GuestGate(
            self.guest_transport,
            rate_limiter=self.rate_limiter,
            ttwid_provider=ttwid_provider,
            min_interval_sec=0.5,
            monotonic=monotonic,
        )
        self._pool_reset_tasks: set[asyncio.Task[Any]] = set()
        self.config_changed = asyncio.Event()
        self._runners: dict[tuple[str, str], _SessionRunner] = {}
        self._retired = set()
        self._retry_after = {}
        self._sync_lock = asyncio.Lock()
        self._history_started = False
        self._repair_db_retry = 0.0
        self._deferred_repair = None
        self._wake = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._recent_ws_url: str | None = None
        # T151：伴随采集专用有界写线程池（WS 帧落盘与摘要/榜单写池分离，均与 FastAPI 默认查询读池物理隔离）与事件驱动内存配置缓存
        self._ws_write_executor: ThreadPoolExecutor | None = ThreadPoolExecutor(
            max_workers=COMPANION_WS_WRITE_WORKERS,
            thread_name_prefix="companion-ws-write",
        )
        self._aux_write_executor: ThreadPoolExecutor | None = ThreadPoolExecutor(
            max_workers=COMPANION_AUX_WRITE_WORKERS,
            thread_name_prefix="companion-aux-write",
        )
        self._write_executor_lock = threading.Lock()
        self._config_path = config_path(runtime.config.data_dir).resolve()
        self._config_lock = threading.Lock()
        self._cached_config: CompanionConfig | None = None
        self._cached_config_rev: int = -1

    def _ensure_ws_write_executor(self) -> ThreadPoolExecutor:
        executor = self._ws_write_executor
        if executor is not None:
            return executor
        with self._write_executor_lock:
            if self._ws_write_executor is None:
                self._ws_write_executor = ThreadPoolExecutor(
                    max_workers=COMPANION_WS_WRITE_WORKERS,
                    thread_name_prefix="companion-ws-write",
                )
            return self._ws_write_executor

    def _ensure_aux_write_executor(self) -> ThreadPoolExecutor:
        executor = self._aux_write_executor
        if executor is not None:
            return executor
        with self._write_executor_lock:
            if self._aux_write_executor is None:
                self._aux_write_executor = ThreadPoolExecutor(
                    max_workers=COMPANION_AUX_WRITE_WORKERS,
                    thread_name_prefix="companion-aux-write",
                )
            return self._aux_write_executor

    async def run_ws_write(self, fn, *args, **kwargs):
        """在伴随 WS 专用写线程池执行帧解码、消息落盘与 ACK 准备，绝不被读查询或摘要/榜单慢盘饿死。"""
        return await _disk(fn, *args, executor=self._ensure_ws_write_executor(), **kwargs)

    async def run_aux_write(self, fn, *args, **kwargs):
        """在伴随辅助写线程池执行摘要、榜单、PK 与历史核对落盘，与 FastAPI 默认查询读池隔离。"""
        return await _disk(fn, *args, executor=self._ensure_aux_write_executor(), **kwargs)

    async def run_write(self, fn, *args, **kwargs):
        return await self.run_aux_write(fn, *args, **kwargs)

    @property
    def recent_ws_url(self) -> str | None:
        return self._recent_ws_url

    def remember_ws_url(self, url: str | None) -> None:
        normalized = normalize_push_server(url)
        if normalized is not None:
            self._recent_ws_url = normalized

    @property
    def store(self):
        return self.runtime.store

    def current_config(self) -> CompanionConfig:
        """事件驱动内存配置缓存：常规每帧零磁盘 stat，配置落盘或收到更新通知时自动刷新。"""
        rev = get_config_memory_revision(self._config_path)
        cached = self._cached_config
        if cached is not None and self._cached_config_rev == rev:
            return cached
        with self._config_lock:
            rev = get_config_memory_revision(self._config_path)
            if self._cached_config is not None and self._cached_config_rev == rev:
                return self._cached_config
            loaded = load_companion_config(self.runtime.config.data_dir)
            self._cached_config = loaded
            self._cached_config_rev = get_config_memory_revision(self._config_path)
            return loaded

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

    def notify_config_updated(self) -> None:
        """配置或单主播采集项更新落盘后立刻失效内存缓存并唤醒活跃伴随协程热生效。"""
        with self._config_lock:
            self._cached_config = None
            self._cached_config_rev = -1
        event, self.config_changed = self.config_changed, asyncio.Event()
        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is not loop:
                loop.call_soon_threadsafe(event.set)
            else:
                event.set()
        else:
            event.set()
        self._set_wake_threadsafe()

    def _schedule_auth_pool_reset(self) -> None:
        """热切换或清除凭据时在事件循环上异步关闭并重建登录通道 HTTP 连接池（T139）。"""
        reset_pool = getattr(self.auth_transport, "reset_http_pool", None)
        if not callable(reset_pool):
            return

        def _spawn() -> None:
            task = asyncio.create_task(reset_pool())
            self._pool_reset_tasks.add(task)
            task.add_done_callback(self._pool_reset_tasks.discard)

        loop = self._loop
        if loop is not None and not loop.is_closed():
            try:
                current = asyncio.get_running_loop()
            except RuntimeError:
                current = None
            if current is loop:
                _spawn()
            else:
                loop.call_soon_threadsafe(_spawn)
            return
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        _spawn()

    def notify_credential_updated(self) -> None:
        self._verify_cache = None
        self.gate.notify_credential_updated()
        self._schedule_auth_pool_reset()
        self._set_wake_threadsafe()

    async def verify_auth_credential_live(
        self,
        cred,
        *,
        stop_event: asyncio.Event | None = None,
    ) -> str:
        """经 AccountGate 调 1 次 /webcast/user/me/ 实锤登录态（进程内短冷却去重），返回 valid/invalid/inconclusive。"""
        if cred is None or not cred.cookie:
            return "invalid"
        async with self._verify_lock:
            now_mono = self.monotonic()
            cached = self._verify_cache
            if cached is not None and cached[0] == cred.version and now_mono < cached[1]:
                return cached[2]
            if self.gate.is_credential_invalid and self.gate.credential_version == cred.version:
                return "invalid"
            req = account_me_request(cred.cookie)
            outcome = "inconclusive"
            invalid_detail = "抖音网页凭据经 /webcast/user/me/ 核验已失效，请在本机更新"
            try:
                resp = await self.gate.http_get(
                    req,
                    timeout=10.0,
                    version=cred.version,
                    stop_event=stop_event,
                    mark_invalid_on_auth_error=False,
                )
            except TimeoutError:
                outcome = "inconclusive"
            except GateError as exc:
                if exc.code == "credential_changed":
                    raise
                if exc.code == "credential_invalid":
                    outcome = "invalid"
                else:
                    outcome = "inconclusive"
            except Exception:
                outcome = "inconclusive"
            else:
                if resp.status in (401, 403):
                    outcome = "invalid"
                    invalid_detail = f"抖音账号核验拒绝访问（HTTP {resp.status}），请在本机更新网页采集凭据"
                elif resp.status == 200:
                    try:
                        payload = json.loads(resp.body.decode("utf-8"))
                    except (ValueError, UnicodeError):
                        outcome = "inconclusive"
                    else:
                        if not isinstance(payload, dict) or type(payload.get("status_code")) is not int:
                            outcome = "inconclusive"
                        elif payload["status_code"] != 0:
                            outcome = "invalid"
                        else:
                            data = payload.get("data")
                            uid = _extract_id(data) if isinstance(data, dict) else ""
                            if uid and uid.isascii() and uid.isdigit() and uid not in ("0", "111111"):
                                outcome = "valid"
                            else:
                                outcome = "invalid"

            if outcome == "invalid":
                self.gate.bind_loop(asyncio.get_running_loop())
                reset_pool = getattr(self.auth_transport, "reset_http_pool", None)
                if callable(reset_pool):
                    try:
                        await reset_pool()
                    except Exception:
                        pass
                persist = cred.mode != "external_yaml"
                await asyncio.to_thread(
                    self.gate.mark_credential_invalid,
                    invalid_detail,
                    persist=persist,
                    memory_store=not persist,
                    version=cred.version,
                )
            self._verify_cache = (cred.version, self.monotonic() + self.verify_cooldown_sec, outcome)
            return outcome

    async def fetch_pk_ranklist(
        self,
        target_id: str,
        room_id: str,
        *,
        battle_id: str,
        anchor_id: str,
        sec_anchor_id: str | None = None,
        channel_id: str | None = None,
    ) -> dict[str, Any]:
        """本机显式点查直播中场次的某位主播 PK 完整贡献榜（单飞 + 5 秒防抖 + 登录通道）。"""
        bid = str(battle_id or "").strip()
        aid = str(anchor_id or "").strip()
        if not bid or not aid:
            raise ControlError("invalid_params", "缺少 battle_id 或 anchor_id", 400)
        runner = next(
            (
                r
                for r in self._runners.values()
                if r.spec.target_id == target_id
                and r.spec.room_id == room_id
                and not r.stop_event.is_set()
                and r.state != "closing"
                and r.current()
            ),
            None,
        )
        if runner is None:
            raise ControlError("room_not_live", "仅直播中且伴随采集中场次支持手动补查完整榜", 409)

        key = (bid, aid)
        now_mono = self.monotonic()
        with runner._pk_lock:
            if key in runner._pk_manual_inflight:
                raise ControlError("rate_limited", "该主播完整榜正在查询中，请稍候", 429)
            prev_mono = runner._pk_manual_recent.get(key)
            if prev_mono is not None and (now_mono - prev_mono) < self.pk_manual_cooldown_sec:
                remain = max(1, int(round(self.pk_manual_cooldown_sec - (now_mono - prev_mono))))
                raise ControlError("rate_limited", f"查询过于频繁，请 {remain} 秒后再试", 429)
            anchor_meta = (runner._pk_anchors.get(bid) or {}).get(aid) or {}
            eff_sec_anchor = (sec_anchor_id or "").strip() or str(anchor_meta.get("sec_anchor_id") or "")
            eff_channel_id = (
                (channel_id or "").strip()
                or runner._pk_battle_channels.get(bid)
                or runner._pk_active_channel_id
                or ""
            )
            runner._pk_manual_inflight.add(key)

        try:
            if self.rate_limiter.is_rate_limited_at(self.monotonic()):
                raise ControlError("rate_limited", "触发抖音限流冷却中，请稍后再试", 429)
            cred = await runner._load_ready_credential()
            if (
                cred is None
                or cred.state != "valid"
                or not cred.cookie
                or not cred.collector_uid
                or self.gate.is_credential_invalid
            ):
                raise ControlError("credential_unavailable", "未配置或已失效的本机网页采集凭据，无法查询百人完整榜", 409)

            req = battle_ranklist_armies_request(
                runner.spec.web_rid,
                runner.spec.room_id,
                aid,
                eff_sec_anchor,
                eff_channel_id,
                bid,
                cred.cookie,
            )
            try:
                resp = await self.gate.http_get(
                    req, timeout=PK_HTTP_TIMEOUT_SEC, version=cred.version, stop_event=runner.stop_event
                )
            except TimeoutError:
                raise ControlError("upstream_timeout", "查询完整榜超时，请稍后重试", 504) from None
            except GateError as exc:
                if exc.code == "stopped":
                    raise ControlError("room_not_live", "场次伴随采集已结束", 409) from None
                if exc.code == "rate_limited":
                    raise ControlError("rate_limited", str(exc), 429) from None
                if exc.code in ("credential_invalid", "credential_changed"):
                    raise ControlError("credential_unavailable", str(exc), 409) from None
                raise ControlError("upstream_failed", str(exc), 502) from None
            except (OSError, ValueError):
                raise ControlError("upstream_failed", "查询完整榜网络异常", 502) from None

            if not runner.current():
                raise ControlError("room_not_live", "场次伴随采集已结束", 409)
            now = self.clock()
            with runner._pk_lock:
                runner._pk_manual_recent[key] = self.monotonic()
                runner._pk_manual_recent.move_to_end(key)
                while len(runner._pk_manual_recent) > PK_TRACK_LIMIT * 2:
                    runner._pk_manual_recent.popitem(last=False)
            await self.run_write(
                runner.writer.record_raw_pk_http,
                source="pk_ranklist_armies",
                battle_id=bid,
                channel_id=eff_channel_id or None,
                target_anchor_id=aid,
                observed_at=now,
                raw_body=resp.body,
            )
            snap = await self.run_write(
                decode_ranklist_armies_json,
                resp.body,
                room_id=runner.spec.room_id,
                battle_id=bid,
                channel_id=eff_channel_id or None,
                target_anchor_id=aid,
                received_at=now,
            )
            if snap is None:
                raise ControlError("ranklist_empty", "平台暂未返回该主播完整榜数据", 502)
            with runner._pk_lock:
                runner._pk_remember_locked(snap)
            rec = {
                "schema_version": 1,
                "received_at": now,
                "received_at_bj": format_bj_iso(now),
                "method": "HttpRanklistArmiesManual",
                "message_id": None,
                "pk": snap,
            }
            await self.run_write(runner.writer.append_pk_events, [rec])
            runner.summary_needed.set()
            users = ((snap.get("contributors") or [{}])[0]).get("users") or []
            return {
                "ok": True,
                "battle_id": bid,
                "anchor_id": aid,
                "total_uv": snap.get("contributer_total_uv"),
                "user_count": len(users),
                "fetched_at": now,
            }
        finally:
            with runner._pk_lock:
                runner._pk_manual_inflight.discard(key)

    def lookup_formal_session_dir(self, spec: ActiveSessionTarget) -> Path | None:
        """仅在新建写者时加载已有绑定，避免巡检和热写逐次找目录。"""
        binding = self.store.row(
            "SELECT directory FROM session_room_bindings WHERE recording_root=? AND anchor_uid=? AND room_id=?",
            (str(spec.recording_root), spec.anchor_uid, spec.room_id),
        )
        return Path(binding["directory"]) if binding else None

    def _discover_active_targets(self) -> dict[tuple[str, str], ActiveSessionTarget]:
        store = self.store
        if store is None:
            return {}
        rows = store.rows(
            """SELECT t.id AS target_id, t.session_key, t.room_id, t.anchor_uid, t.canonical, t.nickname,
                      t.auto_record, t.record_session_key, t.suppressed_session, t.note, os.enabled AS origin_enabled,
                      (SELECT rs.recording_root FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.anchor_uid=t.anchor_uid AND rs.room_id=t.room_id
                       AND rs.recording_root IS NOT NULL ORDER BY rs.started_at LIMIT 1) AS session_root
               FROM targets t
               JOIN companion_settings cs ON cs.target_id=t.id
               LEFT JOIN origin_stream_settings os ON os.target_id=t.id
               WHERE t.enabled=1 AND cs.enabled=1
                 AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)
                 AND t.trusted_status='live'
                 AND t.room_id IS NOT NULL AND t.anchor_uid IS NOT NULL AND t.session_key IS NOT NULL"""
        )
        active: dict[tuple[str, str], ActiveSessionTarget] = {}
        default_root = Path(self.runtime.config.output_dir).resolve()
        for r in rows:
            suppressed = r["suppressed_session"] == r["session_key"]
            needs_fix = (r["note"] or "").startswith("needs_fix: ")
            if suppressed or needs_fix or not (r["auto_record"] or r["record_session_key"] == r["session_key"]):
                continue
            key = (r["target_id"], r["session_key"])
            root = Path(r["session_root"]).resolve() if r["session_root"] else default_root
            active[key] = ActiveSessionTarget(
                target_id=r["target_id"],
                session_key=r["session_key"],
                room_id=r["room_id"],
                anchor_uid=r["anchor_uid"],
                web_rid=r["canonical"],
                nickname=r["nickname"],
                recording_root=root,
            )
        return active

    async def sync_once(self) -> None:
        async with self._sync_lock:
            await self._sync()

    def _record_open_failure(self, spec, detail):
        now = self.clock()
        with self.store.transaction() as db:
            db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,state,
                last_error_code,last_error_detail,started_at,updated_at) VALUES(?,?,?,'reconnecting','companion_failed',?,?,?)
                ON CONFLICT(target_id,session_key) DO UPDATE SET state='reconnecting',
                started_at=CASE WHEN companion_sessions.started_at>0 THEN companion_sessions.started_at ELSE excluded.started_at END,
                last_error_code='companion_failed',last_error_detail=excluded.last_error_detail,
                updated_at=excluded.updated_at""",
                (spec.target_id, spec.session_key, spec.room_id, detail, now, now))

    async def _sync(self):
        if self.store is None:
            return
        desired = await asyncio.to_thread(self._discover_active_targets)

        for task in tuple(self._retired):
            if task.done():
                self._retired.remove(task)
                await asyncio.gather(task, return_exceptions=True)
        for key, runner in list(self._runners.items()):
            if runner.task is not None and runner.task.done():
                if not runner.task.cancelled() and (exc := runner.task.exception()) is not None:
                    await runner._report_error("companion_failed", exc)
                    if key not in desired and runner.current():
                        runner.task = asyncio.create_task(self._retry_close(runner))
                        continue
                    self._retry_after[key] = self.monotonic() + 1
                if self._runners.get(key) is runner:
                    self._runners.pop(key)

        # 停止不再活跃的会话
        for key, runner in list(self._runners.items()):
            if key not in desired or any("pending" in v for v in runner.health.sources.values()):
                obs = await asyncio.to_thread(rank_health.snapshot, self.store, runner.spec)
                if runner.health.reconcile(obs, self.clock(), runner.scan, closing=key not in desired):
                    runner.summary_needed.set()
                runner.natural_end = key not in desired and bool(obs.get("natural"))
            if key not in desired:
                switch = await asyncio.to_thread(self.store.row, """SELECT cs.enabled,cs.updated_at,
                    t.enabled AND t.session_key=? AND t.room_id=? AND t.anchor_uid=?
                        AND t.suppressed_session IS NOT t.session_key AND t.trusted_status='live' AS same_live,
                    t.suppressed_session = ? AS manual_suppressed,
                    EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL) AS yielded
                    FROM companion_settings cs JOIN targets t ON t.id=cs.target_id WHERE t.id=?""",
                    (key[1], runner.spec.room_id, runner.spec.anchor_uid, key[1], key[0]))
                if not switch or not switch["enabled"] or switch["yielded"] or switch["manual_suppressed"]:
                    runner.manual_disabled = True
                    if switch and switch["yielded"]:
                        runner.capture_end_reason = "test_yielded"
                    elif switch and switch["manual_suppressed"]:
                        runner.capture_end_reason = "manual_stop"
                    elif (switch and switch["same_live"] and not switch["enabled"]
                          and switch["updated_at"] >= runner.writer.started_at):
                        runner.capture_end_reason = "manual_disabled"
                runner.stop_event.set()

        # 同场继续使用原写者，录像首片归档无需干预伴随采集。
        for key, spec in desired.items():
            existing = self._runners.get(key)
            if (existing is not None and existing.spec.identity == spec.identity
                    and not existing.stop_event.is_set() and existing.state != "closing"):
                continue
            if self.monotonic() < self._retry_after.get(key, 0):
                continue
            prior = next((r for r in self._runners.values() if r.spec.identity == spec.identity), None)
            prev_row = await asyncio.to_thread(self.store.row,
                """SELECT state,last_error_code,updated_at FROM companion_sessions
                   WHERE target_id=? AND anchor_uid=? AND room_id=? ORDER BY updated_at DESC,rowid DESC LIMIT 1""",
                (spec.target_id, spec.anchor_uid, spec.room_id),
            )
            resumed_gap: tuple[float, str] | None = None
            if prev_row is not None:
                prev_state = prev_row["state"]
                prev_time = float(prev_row["updated_at"] or self.clock())
                if (
                    prev_state in ("connecting", "collecting", "collecting_guest", "reconnecting", "rate_limited", "credential_invalid")
                    or (prev_state == "stopped" and prev_row["last_error_code"] == "scheduler_shutdown")
                ):
                    resumed_gap = (prev_time, "host_restart")
                elif prev_state == "finished":
                    resumed_gap = (prev_time, "session_reopened")
                elif prev_state == "stopped":
                    resumed_gap = (prev_time, "manual_resumed")
            if prior is not None:
                # 接管与消息追加共用写入锁。先完成所有权移交，再取消旧任务的下播补拉。
                resumed_gap = (prev_row["updated_at"] if prev_row else self.clock(), "session_reopened")
                runner = await self.run_write(_SessionRunner, self, spec, resumed_gap=resumed_gap, writer=prior.writer)
                prior.supersede()
                self._runners.pop((prior.spec.target_id, prior.spec.session_key), None)
                self._retired.add(prior.task)
            else:
                try:
                    runner = await self.run_write(_SessionRunner, self, spec, resumed_gap=resumed_gap)
                except Exception as exc:
                    self._retry_after[key] = self.monotonic() + 2
                    await self.run_write(self._record_open_failure, spec, format_exc_code(exc))
                    continue
            self._retry_after.pop(key, None)
            runner.task = asyncio.create_task(runner.run())
            self._runners[key] = runner

        active = {(r.spec.target_id, r.spec.room_id): r for r in self._runners.values()}
        for key in await self.run_write(self._refresh_archives, set(active)):
            active[key].summary_needed.set()
        self._last_sync_idle = (
            not desired
            and not self._runners
            and not self._retired
            and not self._retry_after
            and not self._last_repair_worked
        )

    def _index_sealed_visitors(self, target_id, room_id, anchor_uid, anchor_nickname, directory, meta):
        """场次游客封口后，单事务批量写入自然年观众索引库（含外房 PK 分表）；失败仅告警不阻断封口主链。"""
        if directory is None or not meta.get("visitors_sealed"):
            return
        visitors_path = directory / VISITORS
        pk_events_path = directory / PK_EVENTS_FILE
        if not visitors_path.is_file() and not pk_events_path.is_file():
            return
        try:
            ingest_visitor_index(
                self.runtime.config.data_dir,
                target_id=target_id,
                room_id=room_id,
                anchor_uid=anchor_uid or meta.get("anchor_uid"),
                anchor_nickname=anchor_nickname or meta.get("nickname"),
                session_started_at=meta.get("started_at"),
                visitor_generation=meta.get("visitor_generation"),
                visitors_path=visitors_path,
                pk_events_path=pk_events_path,
                now=self.clock(),
            )
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.warning("写入自然年观众索引库失败 room_id=%s err=%s", room_id, format_exc_code(exc))

    def _retire_book(self, key, directory, meta):
        """仅在摘要、台账和游客文件一致后释放可重建的工作库。"""
        try:
            if (not meta.get("visitors_sealed") or stamp(directory / VISITORS) != meta.get("visitor_stamp")
                    or (_read_json(directory / META_FILE) or {}).get("visitor_generation") != meta["visitor_generation"]):
                return
            path = book_path(self.runtime.config.data_dir, meta["visitor_generation"])
            reader = getattr(self.runtime, "companion_reader", None)
            if reader:
                reader.retire_book(key, path)
            else:
                remove_book(path)
        except (OSError, ValueError):
            logger.info("游客工作库仍在使用，稍后回收")

    def _refresh_archives(self, active):
        """巡检与交接串行。活跃目录只唤醒原写入者，历史目录分批核对。"""
        store = self.store
        if reader := getattr(self.runtime, "companion_reader", None):
            reader.release_idle()
        wake = []
        self._last_repair_worked = False
        now = self.clock()
        if now < self._repair_db_retry:
            return wake
        try:
            # 共享库不可写时只保留第一件，暂停历史取件，避免其他房间逐个重复等库锁。
            if self._deferred_repair:
                work, problem = self._deferred_repair
                if work.key not in active:
                    archive_repair.defer(store, work, problem, now)
                self._deferred_repair = None
                self._last_repair_worked = True
            if not self._history_started:
                if store.row("SELECT 1 FROM companion_sessions WHERE directory IS NOT NULL LIMIT 1"):
                    with store.transaction() as db:
                        archive_repair.seed(db)
                self._history_started = True
            attempted = set()
            for query in (archive_repair.SAVED, archive_repair.VISITOR, archive_repair.HISTORY):
                if len(attempted) == 8:
                    break
                for item in store.rows(query, (now, 8 + len(active))):
                    key = item["target_id"], item["room_id"]
                    if key in active:
                        if query != archive_repair.VISITOR:
                            wake.append(key)
                        continue
                    if key in attempted:
                        continue
                    attempted.add(key)
                    with store.read_snapshot() as db:
                        work = archive_repair.Work.read(db, key)
                    if work.version is not None or work.token is not None:
                        try:
                            self._repair_archive(work)
                        except (OSError, ValueError, RuntimeError, sqlite3.Error, TypeError, LookupError,
                                AttributeError, OverflowError) as exc:
                            problem = archive_repair.failure(exc)
                            if hasattr(exc, "visitor_stage"):
                                log_sqlite(exc, int(lock_conflict(exc)))
                            self._deferred_repair = work, problem
                            archive_repair.defer(store, work, problem, self.clock())
                            self._deferred_repair = None
                    if len(attempted) == 8:
                        break
            if attempted:
                self._last_repair_worked = True
            if self._repair_db_retry:
                logger.info("伴随历史核对数据库已恢复")
                self._repair_db_retry = 0.0
        except sqlite3.Error as exc:
            if not self._repair_db_retry:
                logger.warning("伴随历史核对数据库暂不可用，稍后重试：%s", archive_repair.failure(exc)[1])
            self._repair_db_retry = self.clock() + 60
        return wake

    def _repair_archive(self, work):
        key, row = work.key, work.row
        if not row.get("directory") and work.token is None:
            # 无数据场次也可能收到归档触发器的通知，没有文件可刷新。
            with self.store.transaction() as db:
                if work.matches(db):
                    db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=?", key)
                    db.execute("DELETE FROM companion_repair_faults WHERE target_id=? AND room_id=?", key)
            return
        path, identity, meta, messages = archive_repair.read_meta(work)
        directory = path.parent
        message_path = directory / MESSAGES_FILE

        def current():
            return archive_repair.unchanged(path, identity)

        def check_publish():
            archive_repair.check_messages(message_path, messages)
            with self.store.read_snapshot() as db:
                if not work.matches(db) or not current():
                    raise archive_repair.ChangedArchive
            return True

        with self.store.read_snapshot() as db:
            segments = playback.room_segments(db, *key, row["anchor_uid"])
        meta_msg_stamp = (meta.get("visitor_sources") or {}).get(MESSAGES_FILE)
        meta_msg_count = int(meta.get("message_count") or 0)
        if messages is not None and meta_msg_count > 0 and meta_msg_stamp == list(messages[1:]):
            # T87：messages.jsonl 印记与摘要登记一致且计数有效，直接复用免全量读行。
            count = meta_msg_count
        else:
            count = count_messages(message_path)
            archive_repair.check_messages(message_path, messages)
        if not count and (row["message_count"] or meta.get("message_count")):
            # 消息消失或换代已在上面拦截。同一文件没有有效记录也不能覆盖原非零计数。
            raise archive_repair.InvalidArchive("messages_corrupt")
        changes = dict(message_count=count, segments=segments)
        interrupted = row["state"] not in ("finished", "stopped")
        if interrupted:
            ended_at = meta.get("ended_at") or row["updated_at"]
            changes.update(state="stopped", capture_end_reason="scheduler_shutdown",
                           ended_at=ended_at, ended_at_bj=format_bj_iso(ended_at))
        health = rank_health.RankHealth(meta.get("rank_health"))
        if any("pending" in item for item in health.sources.values()):
            spec = ActiveSessionTarget(key[0], row["session_key"], key[1], row["anchor_uid"],
                                       row["web_rid"], None, work.root)
            obs = rank_health.snapshot(self.store, spec)
            health.reconcile(obs, self.clock(), getattr(self.runtime.config, "scan_interval", 30), closing=True)
            changes["rank_health"] = health.sources
        if work.token is not None and not meta.get("visitors_sealed"):
            check_publish()
            changes.update(advance(directory, self.runtime.config.data_dir, work.token, row["anchor_uid"], key[1],
                                   final=True, current=current, before_publish=check_publish))
        rewritten = any(meta.get(k) != v for k, v in changes.items())
        if rewritten:
            check_publish()
            # 退避期间历史档案或工作版本可能改变，过期时必须抛错，不能继续清队列。
            _atomic_write_json(path, meta | changes, current=check_publish, create_parent=False)
        elif not current():
            raise archive_repair.ChangedArchive
        with self.store.transaction() as db:
            if not work.matches(db):
                return
            if rewritten:
                baidu_ledger.refreshed(db, (key[0], row["session_key"]))
            db.execute("""UPDATE companion_sessions SET message_count=?,
                state=CASE WHEN ? THEN 'stopped' ELSE state END,
                last_error_code=CASE WHEN ? THEN 'scheduler_shutdown' ELSE last_error_code END
                WHERE target_id=? AND session_key=?""", (count, interrupted, interrupted, key[0], row["session_key"]))
            if (work.token is not None or "rank_health" in changes) and not interrupted:
                code, detail = health.error()
                db.execute("""UPDATE companion_sessions SET last_error_code=?,last_error_detail=?
                    WHERE target_id=? AND session_key=? AND (last_error_code IS NULL
                    OR last_error_code='visitor_archive_failed' OR last_error_code LIKE 'thousand_%'
                    OR last_error_code LIKE 'audience34_%' OR last_error_code LIKE 'audience30_%')""", (code, detail, key[0], row["session_key"]))
            db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=? AND version=?", (*key, work.version))
            if work.token is not None:
                db.execute("DELETE FROM companion_visitor_work WHERE target_id=? AND room_id=? AND token=?",
                           (*key, work.token))
            recovered = db.execute("DELETE FROM companion_repair_faults WHERE target_id=? AND room_id=?", key).rowcount
        if recovered:
            logger.info("伴随历史核对已恢复 %s", work.describe())
        if (meta | changes).get("visitors_sealed"):
            merged_meta = meta | changes
            if changes.get("visitors_sealed"):
                self._index_sealed_visitors(
                    key[0],
                    key[1],
                    row.get("anchor_uid"),
                    merged_meta.get("nickname"),
                    directory,
                    merged_meta,
                )
            self._retire_book(key, directory, merged_meta)

    async def _retry_close(self, runner):
        await asyncio.sleep(1)
        if runner.current():
            runner.state = "stopped" if runner.manual_disabled or runner.shutdown_requested else "finished"
            await self.run_write(runner._persist_summary, self.clock())

    async def run(self, stop: asyncio.Event) -> None:
        self._loop = asyncio.get_running_loop()
        self.gate.bind_loop(self._loop)
        registered_store = self.store
        if registered_store is not None:
            registered_store.add_wake_listener(self.wake)
            registered_store.add_companion_config_listener(self.notify_config_updated)
        try:
            while not stop.is_set():
                # 先清唤醒标记再巡检，避免 sync_once 执行期间新到达的唤醒信号被误清而多等一个空闲周期。
                self._wake.clear()
                if self.store is not None:
                    if registered_store is not self.store:
                        if registered_store is not None:
                            registered_store.remove_wake_listener(self.wake)
                            registered_store.remove_companion_config_listener(self.notify_config_updated)
                        registered_store = self.store
                        registered_store.add_wake_listener(self.wake)
                        registered_store.add_companion_config_listener(self.notify_config_updated)
                    try:
                        await self.sync_once()
                    except Exception:
                        logger.exception("伴随采集巡检异常（不影响录播主链）")
                wait_timeout = self.idle_poll_interval_sec if self._last_sync_idle else self.poll_interval_sec
                wait_stop = asyncio.create_task(stop.wait())
                wait_wake = asyncio.create_task(self._wake.wait())
                try:
                    await asyncio.wait(
                        {wait_stop, wait_wake},
                        timeout=wait_timeout,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    for t in (wait_stop, wait_wake):
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(wait_stop, wait_wake, return_exceptions=True)
        finally:
            if registered_store is not None:
                registered_store.remove_wake_listener(self.wake)
                registered_store.remove_companion_config_listener(self.notify_config_updated)
            await self.shutdown()

    async def shutdown(self) -> None:
        tasks = list(self._retired)
        for runner in list(self._runners.values()):
            runner.shutdown_requested = True
            runner.supersede()
            if runner.task is not None:
                tasks.append(runner.task)
        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for result in results:
                if isinstance(result, Exception):
                    logger.warning("伴随停机收尾失败：%s", format_exc_code(result))
        self._retired.clear()
        self._runners.clear()
        if self._pool_reset_tasks:
            await asyncio.gather(*list(self._pool_reset_tasks), return_exceptions=True)
            self._pool_reset_tasks.clear()
        seen_tx: set[int] = set()
        for tx in (self.auth_transport, self.guest_transport):
            if id(tx) in seen_tx:
                continue
            seen_tx.add(id(tx))
            aclose = getattr(tx, "aclose", None)
            if callable(aclose):
                try:
                    await aclose()
                except Exception:
                    logger.warning("关闭伴随 HTTP 客户端失败")
        with self._write_executor_lock:
            ws_exec = self._ws_write_executor
            aux_exec = self._aux_write_executor
            self._ws_write_executor = None
            self._aux_write_executor = None
        if ws_exec is not None:
            ws_exec.shutdown(wait=True, cancel_futures=False)
        if aux_exec is not None:
            aux_exec.shutdown(wait=True, cancel_futures=False)
