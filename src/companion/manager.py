"""调度侧旁路伴随采集管理器：按直播场次运行弹幕与榜单协程，绝不干扰录播与投稿主链。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from functools import partial
import logging
import sqlite3
from uuid import uuid4
from pathlib import Path
import time
from typing import Any, Callable

from src.orchestrator import baidu_ledger, recording_archive, playback

from . import archive_repair, rank_health
from .visitor_archive import LOCK_DELAYS, VisitorWorkbook, advance, lock_conflict, log_sqlite, stamp
from .visitor_index import ingest_session as ingest_visitor_index
from .visitors import VISITORS, book_path, remove_book
from .account_gate import AccountGate, GateError
from .archive_writer import (
    META_FILE, MESSAGES_FILE, CompanionArchiveWriter, FrameTiming, _atomic_write_json, _read_json,
)
from .message_log import count_messages
from .raw_archive import RECORD_IM_FETCH, RECORD_WS_FRAME
from .config import CompanionConfig, load_companion_config
from .credentials import CredentialStore
from .parser import (
    RankParseError,
    format_bj_iso,
    decode_push_frame,
    parse_audience34_rank,
    parse_thousand_rank,
    parse_webcast_message,
)
from .protocol import (
    CompanionTransport,
    DefaultCompanionTransport,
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
WHEN NEW.archive_state IN ('archived','review_published','review_saved') AND NEW.archive_state IS NOT OLD.archive_state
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


async def _disk(fn, *args, **kwargs):
    """取消协程不等于已结束写盘。等待实际操作完成后才交还目录。"""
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
        if resumed_gap is not None:
            now = manager.clock()
            self.writer.record_gap(resumed_gap[0], now, resumed_gap[1])
            if resumed_gap[1] == "session_reopened":
                self._reopen_gap = (resumed_gap[0], now)
        self.task: asyncio.Task[None] | None = None

    def current(self):
        return self.writer.owner is self

    def close_resources(self) -> None:
        self._visitor_book.close()

    def supersede(self):
        self.stop_event.set()
        if self.final_rank and not self.final_rank.done():
            self.final_rank.cancel()
        self._visitor_book.close()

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
            self.visitor_error = "游客档案尚未封口，将重试：" + type(exc).__name__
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
                await _disk(self._persist_summary)
                self._write_error = None
                if self.writer.extra_meta.get("visitor_pending") and not self.visitor_error:
                    # 追赶批只写游客事务，追平或到下一次摘要时才一起发布进度。
                    deadline = self.manager.monotonic() + SUMMARY_INTERVAL_SEC
                    while (not self.stop_event.is_set() and not self.summary_needed.is_set()
                           and self.manager.monotonic() < deadline and self.current()):
                        await _disk(self._catch_up)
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
            logger.warning("伴随采集异常 %s，正在恢复：%s", code, detail)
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
            await _disk(report)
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
            cred = await asyncio.to_thread(self.manager.credentials.load_active)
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
        if cred is None:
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
            resp = await asyncio.wait_for(self.manager.gate.http_get(req, timeout=timeout, version=cred.version), timeout=timeout)
            now = self.manager.clock()
            parsed = (
                parse_thousand_rank(resp.body, observed_at=now, capture_phase=capture_phase)
                if source == "thousand"
                else parse_audience34_rank(resp.body, observed_at=now, capture_phase=capture_phase,
                                                anchor_uid=self.spec.anchor_uid)
            )
            def current():
                return self.current() and cred.version == self.manager.gate.credential_version
            if not current():
                return False
            had_error = bool(self.health.sources.get(source, {}).get("error"))
            changed = await _disk(self.writer.record_rank, parsed, current=current, raw_body=resp.body)
            if not current():
                return False
            self.health.success(source)
            state_recovered = False
            if self.state in ("rate_limited", "credential_invalid"):
                self.state = "collecting"
                self.last_error_code = None
                self.last_error_detail = None
                state_recovered = True
            if changed or had_error or state_recovered:
                await self._persist_summary_async()
            return True
        except TimeoutError:
            if not self.current() or cred.version != self.manager.gate.credential_version:
                return False
            self.health.failure(source, f"{source}_timeout", f"拉取榜单超过 {timeout:.0f} 秒上限",
                                self.manager.clock())
            await self._persist_summary_async()
            return False
        except GateError as exc:
            if not self.current() or cred.version != self.manager.gate.credential_version or exc.code == "credential_changed":
                return False
            if exc.code == "credential_invalid":
                await self._set_state_async("credential_invalid", "credential_invalid", str(exc))
            elif exc.code == "rate_limited":
                await self._set_state_async("rate_limited", "rate_limited", str(exc))
            else:
                self.health.failure(source, exc.code, str(exc), self.manager.clock())
                await self._persist_summary_async()
            return False
        except (RankParseError, OSError, ValueError) as exc:
            if cred.version != self.manager.gate.credential_version:
                return False
            if not self.current():
                return False
            if isinstance(exc, RankParseError) and exc.status_code == 10014:
                observed = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
                if not self.current() or cred.version != self.manager.gate.credential_version:
                    return False
                if not (observed.get("natural") and not self.shutdown_requested and not self.manual_disabled
                        and now >= observed["confirmed"]):
                    self.health.defer(source, now, observed, self.scan)
            else:
                self.health.failure(source, f"{source}_parse_failed",
                                    str(exc) if isinstance(exc, RankParseError) else type(exc).__name__,
                                    self.manager.clock())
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
            await self._fetch_rank_once(source, capture_phase="live", timeout=FINAL_RANK_TIMEOUT_SEC, cred=cred)
            # 若本次拉取遇到 401/403 凭据失效，立即切回凭据就绪等待，确保本机更新后第一时间恢复。
            if self.manager.gate.is_credential_invalid or cred.version != self.manager.gate.credential_version:
                continue
            cfg = await asyncio.to_thread(self.manager.current_config)
            interval = cfg.thousand_interval_sec if source == "thousand" else cfg.audience34_interval_sec
            try:
                await asyncio.wait_for(self.manager.gate.changed.wait(), float(interval))
            except TimeoutError:
                pass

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

    def _parse_and_append_messages(self, raw_messages: Any, now: float, timing: FrameTiming, *, parse_started: float) -> int:
        parsed_batch: list[dict[str, Any]] = []
        for raw in raw_messages:
            try:
                item = parse_webcast_message(raw, room_id=self.spec.room_id, received_at=now,
                                             anchor_uid=self.spec.anchor_uid)
                if item is not None:
                    parsed_batch.append(item)
            except Exception:
                logger.debug("单条互动消息解析失败，跳过", exc_info=True)
        timing.parse = time.perf_counter() - parse_started
        return self.writer.append_messages(parsed_batch, timing=timing)

    def _consume_messages(self, raw_messages: Any, queued_at: float, timing: FrameTiming) -> int:
        started = time.perf_counter()
        timing.queue = started - queued_at
        return self._parse_and_append_messages(raw_messages, self.manager.clock(), timing, parse_started=started)

    async def _append_batch(self, batch, version, timing):
        self.manager.gate.check_version(version)
        added = await _disk(self._consume_messages, batch, time.perf_counter(), timing)
        if added and self._first_batch:
            self._first_batch = False
            self.summary_needed.set()
        return added

    def _process_ws_frame(self, frame_data: bytes, queued_at: float, timing: FrameTiming):
        """单次工作线程内完成帧解压解码、业务消息落盘与无凭据原始帧归档。"""
        started = time.perf_counter()
        timing.queue = started - queued_at
        now = self.manager.clock()
        decoded = decode_push_frame(frame_data)
        unpacked = time.perf_counter()
        added = self._parse_and_append_messages(decoded.messages, now, timing, parse_started=unpacked) if decoded.messages else 0
        if frame_data:
            self.writer.record_raw_ws(RECORD_WS_FRAME, frame_data, now)
        return decoded, added, unpacked - started

    async def _prepare_ack(self, frame_data: bytes, version: int) -> bytes | None:
        """计时到回执就绪，不含网络发送。快帧不格式化日志，也不保留帧历史。"""
        timing = FrameTiming()
        started = time.perf_counter()
        decoded = None
        added = 0
        decode_sec = 0.0
        try:
            self.manager.gate.check_version(version)
            decoded, added, decode_sec = await _disk(self._process_ws_frame, frame_data, started, timing)
            if (added or self.writer.has_data) and self._first_batch:
                self._first_batch = False
                self.summary_needed.set()
            if decoded.need_ack and decoded.internal_ext:
                return build_ack_frame(decoded.log_id, decoded.internal_ext)
            return None
        finally:
            total = time.perf_counter() - started
            if total >= SLOW_FRAME_SEC:
                decode = total if decoded is None else decode_sec
                logger.warning(
                    "伴随慢帧 room_id=%s messages=%d written=%d first_dir=%s decode_ms=%.3f queue_ms=%.3f "
                    "parse_ms=%.3f resolve_ms=%.3f lock_wait_ms=%.3f io_open_ms=%.3f io_write_ms=%.3f total_ms=%.3f",
                    self.spec.room_id, len(decoded.messages) if decoded else 0, added, timing.first_dir, decode * 1000,
                    timing.queue * 1000, timing.parse * 1000, timing.resolve * 1000, timing.lock_wait * 1000,
                    timing.io_open * 1000, timing.io_write * 1000, total * 1000,
                )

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
                    resp = await self.manager.gate.http_get(fetch_req, timeout=10.0, version=cred.version)
                    cursor, internal_ext, init_messages = parse_im_fetch_response(resp.body, self.spec.room_id)
                    if resp.body:
                        await _disk(self.writer.record_raw_ws, RECORD_IM_FETCH, resp.body, self.manager.clock())
                    if init_messages:
                        await self._append_batch(init_messages, cred.version, FrameTiming())
                    sig = await asyncio.to_thread(self.manager.sign_ws, self.spec.room_id, cred.collector_uid)
                    ws_req = websocket_request(
                        self.spec.room_id, cred.collector_uid, cursor, internal_ext, sig, cred.cookie
                    )

                    self.manager.gate.check_version(cred.version)
                    async with self.manager.transport.ws_connect(ws_req, timeout=15.0) as ws:
                        self.manager.gate.check_version(cred.version)
                        if gap_started is not None:
                            await _disk(self.writer.record_gap, gap_started, self.manager.clock(),
                                        gap_reason or "ws_reconnected", True)
                            self.summary_needed.set()
                            gap_started = None
                            gap_reason = None
                        backoff = 1.0
                        await self._set_state_async("collecting")
                        conn_stop = asyncio.Event()
                        hb_task = asyncio.create_task(self._ws_heartbeat(ws, conn_stop))
                        recv_task: asyncio.Task[Any] | None = None
                        stop_task = asyncio.create_task(self.stop_event.wait())
                        changed = asyncio.create_task(self.manager.gate.changed.wait())
                        try:
                            while not self.stop_event.is_set():
                                if recv_task is None:
                                    recv_task = asyncio.create_task(ws.recv())
                                done, _ = await asyncio.wait(
                                    {recv_task, hb_task, stop_task, changed},
                                    return_when=asyncio.FIRST_COMPLETED,
                                )
                                if changed in done:
                                    raise GateError("credential_changed", "采集凭据已变化")
                                if stop_task in done and recv_task not in done:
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
                                    ack = await self._prepare_ack(frame_data, cred.version)
                                    if ack is not None:
                                        await ws.send(ack)
                        finally:
                            conn_stop.set()
                            for task in (recv_task, hb_task, stop_task, changed):
                                if task is not None and not task.done():
                                    task.cancel()
                            await asyncio.gather(
                                *(t for t in (recv_task, hb_task, stop_task, changed) if t is not None),
                                return_exceptions=True,
                            )
                except GateError as exc:
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = exc.code
                    if exc.code == "credential_changed":
                        continue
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
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self.stop_event.is_set():
                        break
                    if gap_started is None:
                        gap_started = self.manager.clock()
                        gap_reason = "ws_disconnected"
                    await self._set_state_async("reconnecting", "ws_disconnected", type(exc).__name__)

                if not await self._sleep_or_stop(backoff):
                    break
                backoff = min(30.0, backoff * 2)
        finally:
            if gap_started is not None:
                await _disk(self.writer.record_gap, gap_started, self.manager.clock(),
                            gap_reason or "session_ended_during_gap", False)

    async def _supervise(self, name, work, *args):
        delay = 1
        while not self.stop_event.is_set():
            try:
                await work(*args)
                if self.stop_event.is_set():
                    return
                raise RuntimeError("伴随子任务意外结束")
            except Exception as exc:
                await _disk(self.writer.record_gap, self.manager.clock(), None, name, False)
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
        if not self.current():
            return
        self.state = "closing"
        try:
            await _disk(self._persist_summary)
        except Exception as exc:
            await self._report_error("summary_failed", exc)
        if self.natural_end and self.current():
            latest = await asyncio.to_thread(rank_health.snapshot, self.manager.store, self.spec)
            self.natural_end = bool(latest.get("natural"))
        if self.natural_end and not self.manual_disabled and not self.shutdown_requested and self.current():
            self.final_rank = asyncio.create_task(self._fetch_rank_once(
                "audience34", capture_phase="after_end", timeout=FINAL_RANK_TIMEOUT_SEC))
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
        try:
            await _disk(self._persist_summary, self.manager.clock())
        finally:
            self._visitor_book.close()
            if self.current():
                await _disk(self.writer.close)


class CompanionManager:
    """挂载在 FastAPI lifespan 中的场次伴随采集管理器。"""

    def __init__(
        self,
        runtime: Any,
        *,
        transport: CompanionTransport | None = None,
        sign_ws: Callable[[str, str], str] = websocket_signature,
        clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.perf_counter,
        poll_interval_sec: float = 1.0,
        idle_poll_interval_sec: float | None = None,
    ):
        self.runtime = runtime
        self.transport: CompanionTransport = transport or DefaultCompanionTransport()
        self.sign_ws = sign_ws
        self.clock = clock
        self.monotonic = monotonic
        self.poll_interval_sec = poll_interval_sec
        self.idle_poll_interval_sec = (
            idle_poll_interval_sec
            if idle_poll_interval_sec is not None
            else (5.0 if poll_interval_sec >= 1.0 else min(5.0, poll_interval_sec * 5.0))
        )
        self._last_sync_idle = False
        self._last_repair_worked = False
        self.credentials = CredentialStore(runtime.config.data_dir)
        self.gate = AccountGate(
            self.credentials,
            self.transport,
            min_interval_provider=lambda: self.current_config().http_min_interval_sec,
            monotonic=monotonic,
        )
        self._runners: dict[tuple[str, str], _SessionRunner] = {}
        self._retired = set()
        self._retry_after = {}
        self._sync_lock = asyncio.Lock()
        self._history_started = False
        self._repair_db_retry = 0.0
        self._deferred_repair = None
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
                    prev_state in ("connecting", "collecting", "reconnecting", "rate_limited", "credential_invalid")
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
                runner = await _disk(_SessionRunner, self, spec, resumed_gap=resumed_gap, writer=prior.writer)
                prior.supersede()
                self._runners.pop((prior.spec.target_id, prior.spec.session_key), None)
                self._retired.add(prior.task)
            else:
                try:
                    runner = await _disk(_SessionRunner, self, spec, resumed_gap=resumed_gap)
                except Exception as exc:
                    self._retry_after[key] = self.monotonic() + 2
                    await _disk(self._record_open_failure, spec, type(exc).__name__)
                    continue
            self._retry_after.pop(key, None)
            runner.task = asyncio.create_task(runner.run())
            self._runners[key] = runner

        active = {(r.spec.target_id, r.spec.room_id): r for r in self._runners.values()}
        for key in await _disk(self._refresh_archives, set(active)):
            active[key].summary_needed.set()
        self._last_sync_idle = (
            not desired
            and not self._runners
            and not self._retired
            and not self._retry_after
            and not self._last_repair_worked
        )

    def _index_sealed_visitors(self, target_id, room_id, anchor_uid, anchor_nickname, directory, meta):
        """场次游客封口后，单事务批量写入自然年观众索引库；失败仅告警不阻断封口主链。"""
        if directory is None or not meta.get("visitors_sealed"):
            return
        visitors_path = directory / VISITORS
        if not visitors_path.is_file():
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
                now=self.clock(),
            )
        except (OSError, ValueError, sqlite3.Error) as exc:
            logger.warning("写入自然年观众索引库失败 room_id=%s err=%s", room_id, type(exc).__name__)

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
                    OR last_error_code LIKE 'audience34_%')""", (code, detail, key[0], row["session_key"]))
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
            await _disk(runner._persist_summary, self.clock())

    async def run(self, stop: asyncio.Event) -> None:
        self._loop = asyncio.get_running_loop()
        self.gate.bind_loop(self._loop)
        registered_store = self.store
        if registered_store is not None:
            registered_store.add_wake_listener(self.wake)
        try:
            while not stop.is_set():
                if self.store is not None:
                    if registered_store is not self.store:
                        if registered_store is not None:
                            registered_store.remove_wake_listener(self.wake)
                        registered_store = self.store
                        registered_store.add_wake_listener(self.wake)
                    try:
                        await self.sync_once()
                    except Exception:
                        logger.exception("伴随采集巡检异常（不影响录播主链）")
                self._wake.clear()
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
                    logger.warning("伴随停机收尾失败：%s", type(result).__name__)
        self._retired.clear()
        self._runners.clear()
        aclose = getattr(self.transport, "aclose", None)
        if callable(aclose):
            try:
                await aclose()
            except Exception:
                logger.warning("关闭伴随 HTTP 客户端失败")
