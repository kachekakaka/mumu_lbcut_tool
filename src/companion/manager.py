"""调度侧旁路伴随采集管理器：按直播场次运行弹幕与榜单协程，绝不干扰录播与投稿主链。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
from pathlib import Path
import time
from typing import Any, Callable

from src.orchestrator import recording_archive, playback

from .account_gate import AccountGate, GateError
from .archive_writer import CompanionArchiveWriter, COMPANION_SUBDIR, META_FILE, MESSAGES_FILE, _atomic_write_json, _read_json
from .message_log import count_messages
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
"""

FINAL_RANK_TIMEOUT_SEC = 10.0
SUMMARY_INTERVAL_SEC = 15.0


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
    formal_session_dir: Path | None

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
            formal_session_dir=spec.formal_session_dir,
            started_at=manager.clock(),
        )
        self.writer.take_over(self, spec.session_key)
        if resumed_gap is not None:
            now = manager.clock()
            self.writer.record_gap(resumed_gap[0], now, resumed_gap[1])
        self.task: asyncio.Task[None] | None = None

    def current(self):
        return self.writer.owner is self

    def supersede(self):
        self.stop_event.set()
        if self.final_rank and not self.final_rank.done():
            self.final_rank.cancel()

    def update_formal_dir_if_available(self, formal_dir: Path | None) -> None:
        with self.writer.serial:
            if self.current() and formal_dir is not None and not self.writer.is_formal:
                self.writer.promote_to_formal(formal_dir)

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
            self._commit_summary(ended_at)

    def _commit_summary(self, ended_at):
        store = self.manager.store
        if store is None:
            return
        now = self.manager.clock()
        state, code, detail = self.state, self.last_error_code, self.last_error_detail
        queue = store.row("SELECT version FROM companion_refresh WHERE target_id=? AND room_id=?",
                          (self.spec.target_id, self.spec.room_id))
        self.writer.update_segments(self._collect_segments())
        result = self.writer.write_meta(state=state, ended_at=ended_at, current=self.current)
        if result is None or not self.current():
            return
        revision, meta = result
        try:
            with store.transaction() as db:
                if not self.current():
                    return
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
                        state,
                        str(self.writer.directory) if (self.writer.is_formal or self.writer.has_data) else None,
                        meta["message_count"],
                        meta["thousand_updated_at"],
                        meta["thousand_changes"],
                        meta["audience34_updated_at"],
                        meta["audience34_changes"],
                        len(meta["gaps"]),
                        code,
                        detail,
                        now,
                    ),
                )
                if queue:
                    db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=? AND version=?",
                               (self.spec.target_id, self.spec.room_id, queue["version"]))
            self.writer.saved_revision = revision
        except Exception:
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
                await asyncio.wait_for(self.summary_needed.wait(), SUMMARY_INTERVAL_SEC)
            except TimeoutError:
                if self.writer.saved_revision == self.writer.revision:
                    continue
            self.summary_needed.clear()
            if self.stop_event.is_set():
                break
            try:
                await _disk(self._persist_summary)
                self._write_error = None
            except Exception as exc:
                self._write_error = type(exc).__name__
                await self._report_error("summary_failed", self._write_error)
                if not await self._sleep_or_stop(1):
                    break
                self.summary_needed.set()

    async def _report_error(self, code, detail):
        logger.warning("伴随采集异常 %s，正在恢复：%s", code, detail)
        def report():
            with self.manager.store.transaction() as db:
                if self.current():
                    db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,state,
                        last_error_code,last_error_detail,updated_at) VALUES(?,?,?,'reconnecting',?,?,?)
                        ON CONFLICT(target_id,session_key) DO UPDATE SET state='reconnecting',
                        last_error_code=excluded.last_error_code,last_error_detail=excluded.last_error_detail""",
                        (self.spec.target_id, self.spec.session_key, self.spec.room_id, code, detail, self.manager.clock()))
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
            resp = await asyncio.wait_for(self.manager.gate.http_get(req, timeout=timeout, version=cred.version), timeout=timeout)
            now = self.manager.clock()
            parsed = (
                parse_thousand_rank(resp.body, observed_at=now, capture_phase=capture_phase)
                if source == "thousand"
                else parse_audience34_rank(resp.body, observed_at=now, capture_phase=capture_phase)
            )
            def current():
                return self.current() and cred.version == self.manager.gate.credential_version
            if not current():
                return False
            await _disk(self.writer.record_rank, parsed, current=current)
            if not current():
                return False
            if self.state in ("rate_limited", "credential_invalid"):
                self.state = "collecting"
                self.last_error_code = None
                self.last_error_detail = None
            await self._persist_summary_async()
            return True
        except TimeoutError:
            if cred.version != self.manager.gate.credential_version:
                return False
            self.last_error_code = f"{source}_timeout"
            self.last_error_detail = f"拉取榜单超过 {timeout:.0f} 秒上限"
            await self._persist_summary_async()
            return False
        except GateError as exc:
            if exc.code == "credential_changed":
                return False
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
            if cred.version != self.manager.gate.credential_version:
                return False
            if capture_phase == "after_end" and isinstance(exc, RankParseError) and exc.status_code == 10014:
                return False
            self.last_error_code = f"{source}_parse_failed"
            self.last_error_detail = str(exc) if isinstance(exc, RankParseError) else type(exc).__name__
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

    async def _append_batch(self, batch, version):
        self.manager.gate.check_version(version)
        added = await _disk(self._consume_messages, batch)
        if added and self._first_batch:
            self._first_batch = False
            self.summary_needed.set()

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
                    if init_messages:
                        await self._append_batch(init_messages, cred.version)
                    sig = await asyncio.to_thread(self.manager.sign_ws, self.spec.room_id, cred.collector_uid)
                    ws_req = websocket_request(
                        self.spec.room_id, cred.collector_uid, cursor, internal_ext, sig, cred.cookie
                    )

                    self.manager.gate.check_version(cred.version)
                    async with self.manager.transport.ws_connect(ws_req, timeout=15.0) as ws:
                        self.manager.gate.check_version(cred.version)
                        if gap_started is not None:
                            await _disk(self.writer.record_gap, gap_started, self.manager.clock(), gap_reason or "ws_reconnected")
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
                                    decoded = decode_push_frame(frame_data)
                                    if decoded.messages:
                                        await self._append_batch(decoded.messages, cred.version)
                                    if decoded.need_ack and decoded.internal_ext:
                                        await ws.send(build_ack_frame(decoded.log_id, decoded.internal_ext))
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
                await _disk(self.writer.record_gap, gap_started, self.manager.clock(), gap_reason or "session_ended_during_gap")

    async def _supervise(self, name, work, *args):
        delay = 1
        while not self.stop_event.is_set():
            try:
                await work(*args)
                if self.stop_event.is_set():
                    return
                raise RuntimeError("伴随子任务意外结束")
            except Exception as exc:
                await _disk(self.writer.record_gap, self.manager.clock(), None, name)
                await self._set_state_async("reconnecting", name, type(exc).__name__)
                await self._report_error(name, type(exc).__name__)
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
            await self._report_error("summary_failed", type(exc).__name__)
            # 终态摘要仍将重试，不因一次摘要失败丢掉最后两份榜单。
        for source in ("thousand", "audience34"):
            if self.manual_disabled or self.shutdown_requested or not self.current():
                break
            self.final_rank = asyncio.create_task(self._fetch_rank_once(
                source, capture_phase="after_end", timeout=FINAL_RANK_TIMEOUT_SEC))
            try:
                await self.final_rank
            except asyncio.CancelledError:
                if self.current() and not self.shutdown_requested:
                    raise
                break
            finally:
                self.final_rank = None
        if not self.current():
            return
        await _disk(self._finalize_directory)
        end_state = "stopped" if (self.manual_disabled or self.shutdown_requested) else "finished"
        self.state = end_state
        if self.shutdown_requested:
            self.last_error_code = "scheduler_shutdown"
            self.last_error_detail = "主控服务关闭中断伴随采集"
        await _disk(self._persist_summary, self.manager.clock())

    def _finalize_directory(self) -> None:
        with self.writer.serial:
            if self.current():
                self._resolve_directory()

    def _resolve_directory(self):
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
            except (OSError, ValueError) as exc:
                self.last_error_code = "companion_directory_failed"
                self.last_error_detail = f"正式目录暂不可用，已保留暂存数据（{type(exc).__name__}）"
                raise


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
        self._retired = set()
        self._retry_after = {}
        self._sync_lock = asyncio.Lock()
        self._history_started = False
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
                      (SELECT rs.recording_root FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.anchor_uid=t.anchor_uid AND rs.room_id=t.room_id
                       AND rs.recording_root IS NOT NULL ORDER BY rs.started_at LIMIT 1) AS session_root,
                      (SELECT rs.recording_directory FROM recording_sessions rs
                       WHERE rs.target_id=t.id AND rs.session_key=t.session_key LIMIT 1) AS session_dir
               FROM targets t
               JOIN companion_settings cs ON cs.target_id=t.id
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
        async with self._sync_lock:
            await self._sync()

    def _record_open_failure(self, spec, detail):
        with self.store.transaction() as db:
            db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,state,
                last_error_code,last_error_detail,updated_at) VALUES(?,?,?,'reconnecting','companion_failed',?,?)
                ON CONFLICT(target_id,session_key) DO UPDATE SET state='reconnecting',
                last_error_code='companion_failed',last_error_detail=excluded.last_error_detail""",
                (spec.target_id, spec.session_key, spec.room_id, detail, self.clock()))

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
                    await runner._report_error("companion_failed", type(exc).__name__)
                    if key not in desired and runner.current():
                        runner.task = asyncio.create_task(self._retry_close(runner))
                        continue
                    self._retry_after[key] = self.monotonic() + 1
                if self._runners.get(key) is runner:
                    self._runners.pop(key)

        # 停止不再活跃的会话
        for key, runner in list(self._runners.items()):
            if key not in desired:
                enabled = await asyncio.to_thread(self.store.row, """SELECT 1 FROM companion_settings
                    WHERE target_id=? AND enabled=1
                    AND NOT EXISTS (SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)""", (key[0],))
                if not enabled:
                    runner.manual_disabled = True
                runner.stop_event.set()

        # 启动新发现的活跃会话，或刷新已分配的正式场次目录
        for key, spec in desired.items():
            existing = self._runners.get(key)
            if (existing is not None and existing.spec.identity == spec.identity
                    and not existing.stop_event.is_set() and existing.state != "closing"):
                if spec.formal_session_dir is not None and not await asyncio.to_thread(lambda: existing.writer.is_formal):
                    try:
                        await _disk(existing.update_formal_dir_if_available, spec.formal_session_dir)
                        existing.summary_needed.set()
                    except (OSError, ValueError) as exc:
                        await existing._report_error("companion_directory_failed", type(exc).__name__)
                continue
            if self.monotonic() < self._retry_after.get(key, 0):
                continue
            prior = next((r for r in self._runners.values() if r.spec.identity == spec.identity), None)
            prev_row = await asyncio.to_thread(self.store.row,
                """SELECT state,directory,last_error_code,updated_at FROM companion_sessions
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
                if spec.formal_session_dir is None and prev_row["directory"]:
                    prev_path = Path(prev_row["directory"])
                    if prev_path.name == "伴随数据" and prev_path.parent.is_relative_to(spec.recording_root):
                        spec = ActiveSessionTarget(**{**spec.__dict__, "formal_session_dir": prev_path.parent})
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

    def _refresh_archives(self, active):
        """巡检与交接串行。活跃目录只唤醒原写入者，历史目录分批核对。"""
        store = self.store
        if not self._history_started and store.row("SELECT 1 FROM companion_sessions WHERE directory IS NOT NULL LIMIT 1"):
            with store.transaction() as db:
                db.execute("""INSERT OR IGNORE INTO companion_refresh(target_id,room_id,version)
                    SELECT target_id,room_id,0 FROM companion_sessions WHERE directory IS NOT NULL""")
        self._history_started = True
        wake = []
        for item in store.rows("""SELECT * FROM companion_refresh WHERE retry_at<=?
                ORDER BY version>0 DESC,rowid LIMIT 8""", (self.clock(),)):
            key = item["target_id"], item["room_id"]
            if key in active:
                wake.append(key)
                continue
            try:
                self._repair_archive(key, item["version"])
            except (OSError, ValueError, RuntimeError) as exc:
                logger.warning("伴随档案未能核对，将重试：%s", type(exc).__name__)
                with store.transaction() as db:
                    db.execute("UPDATE companion_refresh SET retry_at=? WHERE target_id=? AND room_id=? AND version=?",
                               (self.clock() + 60, *key, item["version"]))
        return wake

    def _repair_archive(self, key, version):
        with self.store.read_snapshot() as db:
            row = db.execute("""SELECT * FROM companion_sessions WHERE target_id=? AND room_id=?
                ORDER BY updated_at DESC,rowid DESC LIMIT 1""", key).fetchone()
            if row and row["directory"] and row["anchor_uid"]:
                directory = Path(row["directory"])
                bound = db.execute("""SELECT recording_root,directory FROM session_room_bindings
                    WHERE anchor_uid=? AND room_id=? AND directory=?""",
                    (row["anchor_uid"], key[1], str(directory.parent))).fetchone()
                root = Path(bound["recording_root"] if bound else self.runtime.config.output_dir).resolve()
                path = directory / META_FILE
                if (not recording_archive.stable(path) or not directory.is_relative_to(root)
                        or (directory.name != COMPANION_SUBDIR and directory != root / "_录制中" / "_伴随" / key[1])):
                    raise ValueError("档案路径不符")
                meta = _read_json(path)
                if not meta or (meta.get("room_id"), meta.get("anchor_uid"), meta.get("session_key")) != (
                        key[1], row["anchor_uid"], row["session_key"]):
                    raise ValueError("档案归属不符")
                segments = playback.room_segments(db, *key, row["anchor_uid"])
            else:
                row = None
        if row:
            count = count_messages(directory / MESSAGES_FILE)
            changes = dict(message_count=count, segments=segments)
            interrupted = row["state"] not in ("finished", "stopped")
            if interrupted:
                ended_at = meta.get("ended_at") or row["updated_at"]
                changes.update(state="stopped", ended_at=ended_at, ended_at_bj=format_bj_iso(ended_at))
            if any(meta.get(k) != v for k, v in changes.items()):
                if _read_json(path) != meta or not recording_archive.stable(path):
                    raise ValueError("档案已变化")
                _atomic_write_json(path, meta | changes)
        with self.store.transaction() as db:
            if row:
                db.execute("""UPDATE companion_sessions SET message_count=?,
                    state=CASE WHEN ? THEN 'stopped' ELSE state END,
                    last_error_code=CASE WHEN ? THEN 'scheduler_shutdown' ELSE last_error_code END
                    WHERE target_id=? AND session_key=?""", (count, interrupted, interrupted, key[0], row["session_key"]))
            db.execute("DELETE FROM companion_refresh WHERE target_id=? AND room_id=? AND version=?", (*key, version))

    async def _retry_close(self, runner):
        await asyncio.sleep(1)
        if runner.current():
            await _disk(runner._finalize_directory)
            runner.state = "finished" if not runner.manual_disabled else "stopped"
            await _disk(runner._persist_summary, self.clock())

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
