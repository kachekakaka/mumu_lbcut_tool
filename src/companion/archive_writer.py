"""单场伴随档案首次有效写入即使用正式场次目录，重启从原档续写。"""

from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
import json
import logging
import os
from pathlib import Path
import tempfile
from src.temp_cleanup import discard_temp
import threading
import time
from typing import Any, Callable

logger = logging.getLogger(__name__)

from .parser import ParsedRank, _clean_id, format_bj_iso, rank_entries_changed
from .message_log import count_messages, separate_partial_line
from .rank_history import (
    KEYFRAME_INTERVAL,
    encode_rank_delta,
    encode_rank_keyframe,
    encode_thousand_snapshot,
)
from .raw_archive import RawArchiveWriter

COMPANION_SUBDIR = "伴随数据"
MESSAGES_FILE = "messages.jsonl"
LIKE_VISITORS_FILE = "like_visitors.jsonl"
PK_EVENTS_FILE = "pk_events.jsonl"
THOUSAND_HISTORY_FILE = "rank_thousand_history.jsonl"
THOUSAND_LATEST_FILE = "rank_thousand_latest.json"
AUDIENCE34_HISTORY_FILE = "rank_34_history.jsonl"
AUDIENCE34_LATEST_FILE = "rank_34_latest.json"
AUDIENCE30_HISTORY_FILE = "rank_30_history.jsonl"
AUDIENCE30_LATEST_FILE = "rank_30_latest.json"
META_FILE = "meta.json"
_WINDOWS = os.name == "nt"
_LIKE_DEDUPE_MAX = 50_000
_RANK_HISTORY_FILES = {
    "thousand": THOUSAND_HISTORY_FILE,
    "audience34": AUDIENCE34_HISTORY_FILE,
    "audience30": AUDIENCE30_HISTORY_FILE,
}
_RANK_LATEST_FILES = {
    "thousand": THOUSAND_LATEST_FILE,
    "audience34": AUDIENCE34_LATEST_FILE,
    "audience30": AUDIENCE30_LATEST_FILE,
}


def _like_visitor_dedupe_key(user: dict[str, Any]) -> str | None:
    uid = _clean_id(user.get("uid"))
    if uid:
        return f"uid:{uid}"
    sec = _clean_id(user.get("sec_uid"))
    if sec:
        return f"sec:{sec}"
    wuid = _clean_id(user.get("webcast_uid"))
    if wuid:
        return f"wuid:{wuid}"
    nick = str(user.get("nickname") or "").strip()
    if nick:
        return f"nick:{nick}"
    return None


def _is_win_sharing_error(exc: OSError) -> bool:
    code = getattr(exc, "winerror", None)
    return _WINDOWS and (code in (5, 32, 33) or (code is None and isinstance(exc, PermissionError)))


def _retry_win_sharing(fn: Callable[[], Any]):
    """针对 Windows 短暂共享占用（WinError 5/32/33）做 2 次毫秒级退避重试。"""
    for delay in (0.01, 0.02, None):
        try:
            return fn()
        except OSError as exc:
            if not _is_win_sharing_error(exc) or delay is None:
                raise
            time.sleep(delay)


def _replace_json(tmp_path: Path, path: Path, current: Callable[[], bool]) -> None:
    # 只重试同一份已刷盘的临时文件，不能重放榜单历史或再次推进序号。
    deadline = None
    for delay in (0.01, 0.02, 0.04, None):
        try:
            os.replace(tmp_path, path)
            return
        except OSError as exc:
            code = getattr(exc, "winerror", None)
            conflict = code in (5, 32, 33) or (code is None and isinstance(exc, PermissionError))
            if not _WINDOWS or not conflict or delay is None:
                raise
            if deadline is None:
                deadline = time.monotonic() + 0.1
            if not current():
                return
            if time.monotonic() + delay > deadline:
                raise
            time.sleep(delay)
            if not current():
                return
            if time.monotonic() >= deadline:
                raise


def _atomic_write_json(path: Path, data: dict[str, Any], *, current=lambda: True, before_replace=None,
                       create_parent=True, sync: bool = True) -> None:
    step = "mkdir"
    try:
        if create_parent:
            path.parent.mkdir(parents=True, exist_ok=True)
        step = "serialize"
        text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
        step = "mkstemp"
        fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}-", suffix=".tmp")
        tmp_path = Path(tmp_name)
        try:
            step = "write"
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                stream.write(text)
                step = "flush"
                stream.flush()
                if sync:
                    step = "fsync"
                    os.fsync(stream.fileno())
                step = "close"
            step = "current"
            if current():
                if before_replace is not None:
                    step = "before_replace"
                    before_replace()
                step = "replace"
                _replace_json(tmp_path, path, current)
            step = "cleanup"
        finally:
            discard_temp(tmp_path)
    except Exception as exc:
        exc.companion_step = step
        raise


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def _count_jsonl_lines(path: Path) -> int:
    try:
        with path.open("r", encoding="utf-8") as stream:
            return sum(1 for line in stream if line.strip())
    except OSError:
        return 0


@dataclass(slots=True)
class FrameTiming:
    """单帧跨线程传递的秒数，只在慢帧写日志时转为毫秒。"""

    queue: float = 0.0
    parse: float = 0.0
    resolve: float = 0.0
    lock_wait: float = 0.0
    io_open: float = 0.0
    io_write: float = 0.0
    first_dir: bool = False


class CompanionArchiveWriter:
    """单场单写者。首次写入确定目录，之后消息追加不经过榜单和摘要的串行锁。"""

    def __init__(
        self,
        *,
        recording_root: Path,
        room_id: str,
        session_key: str,
        anchor_uid: str | None,
        web_rid: str | None,
        nickname: str | None,
        formal_session_dir: Path | None = None,
        resolve_session_dir: Callable[[float, str], Path] | None = None,
        started_at: float | None = None,
        raw_enabled: Callable[[], bool] | None = None,
    ):
        self._lock = threading.RLock()
        self.serial = threading.RLock()
        self.owner = None
        self.revision = 0
        self.saved_revision = -1
        self.recording_root = Path(recording_root).resolve()
        self.room_id = str(room_id)
        self.session_key = session_key
        self.anchor_uid = anchor_uid
        self.web_rid = web_rid
        self.nickname = nickname
        self._formal_session_dir = formal_session_dir
        self._resolve_session_dir = resolve_session_dir
        self._dir: Path | None = None
        self._msg_stream = None
        self._msg_stream_path: Path | None = None
        self._like_stream = None
        self._like_stream_path: Path | None = None
        self._pk_stream = None
        self._pk_stream_path: Path | None = None
        self._seen_like_visitors: OrderedDict[str, tuple[Any, ...]] = OrderedDict()
        self._raw_enabled = raw_enabled or (lambda: True)
        self._raw = RawArchiveWriter()

        self.started_at: float = time.time() if started_at is None else started_at
        self.ended_at: float | None = None
        self.state: str = "connecting"
        self.message_count: int = 0
        self.like_visitor_count: int = 0
        self.pk_event_count: int = 0
        self.thousand_checks: int = 0
        self.thousand_changes: int = 0
        self.thousand_updated_at: float | None = None
        self.audience34_checks: int = 0
        self.audience34_changes: int = 0
        self.audience34_updated_at: float | None = None
        self.audience30_checks: int = 0
        self.audience30_changes: int = 0
        self.audience30_updated_at: float | None = None
        self.gaps: list[dict[str, Any]] = []
        self.segments: list[dict[str, Any]] = []

        self._prev_thousand_entries: list[dict[str, Any]] | None = None
        self._prev_audience34_entries: list[dict[str, Any]] | None = None
        self._prev_audience30_entries: list[dict[str, Any]] | None = None
        self._latest_written: dict[str, bool] = {"thousand": False, "audience34": False, "audience30": False}
        self._last_changed_at: dict[str, float] = {}
        self._dirty_latest: dict[str, dict[str, Any]] = {}
        self._unsynced_latest: set[str] = set()
        self._last_latest: dict[str, dict[str, Any]] = {}
        self._rank_since_keyframe: dict[str, int] = {"audience34": 0, "audience30": 0}
        self._force_rank_keyframe: dict[str, bool] = {"audience34": True, "audience30": True}
        self._has_written_data: bool = False

        self.extra_meta = {}
        if formal_session_dir is not None:
            directory = self._checked_directory(formal_session_dir)
            if directory.is_dir():
                self._dir = directory
                self._load_existing_state()

    @property
    def directory(self) -> Path | None:
        with self._lock:
            return self._dir

    @property
    def has_data(self) -> bool:
        with self._lock:
            return (
                self._has_written_data
                or self.message_count > 0
                or self.like_visitor_count > 0
                or self.pk_event_count > 0
                or self.thousand_checks > 0
                or self.audience34_checks > 0
                or self.audience30_checks > 0
            )

    def _load_existing_state(self) -> None:
        meta = _read_json(self._dir / META_FILE)
        if meta:
            if meta.get("room_id") != self.room_id or (meta.get("anchor_uid") and meta["anchor_uid"] != self.anchor_uid):
                raise ValueError("伴随档案归属不符")
            self.extra_meta = {
                k: v
                for k, v in meta.items()
                if k.startswith(("visitor", "milestone_", "rank_health"))
                or k in ("invalid_rows", "channel_mode", "effective_items")
            }
            if isinstance(meta.get("started_at"), (int, float)):
                self.started_at = float(meta["started_at"])
            self.message_count = int(meta.get("message_count") or 0)
            self.like_visitor_count = int(meta.get("like_visitor_count") or 0)
            self.pk_event_count = int(meta.get("pk_event_count") or 0)
            self.thousand_checks = int(meta.get("thousand_checks") or 0)
            self.thousand_changes = int(meta.get("thousand_changes") or 0)
            if isinstance(meta.get("thousand_updated_at"), (int, float)):
                self.thousand_updated_at = float(meta["thousand_updated_at"])
            self.audience34_checks = int(meta.get("audience34_checks") or 0)
            self.audience34_changes = int(meta.get("audience34_changes") or 0)
            if isinstance(meta.get("audience34_updated_at"), (int, float)):
                self.audience34_updated_at = float(meta["audience34_updated_at"])
            self.audience30_checks = int(meta.get("audience30_checks") or 0)
            self.audience30_changes = int(meta.get("audience30_changes") or 0)
            if isinstance(meta.get("audience30_updated_at"), (int, float)):
                self.audience30_updated_at = float(meta["audience30_updated_at"])
            if isinstance(meta.get("gaps"), list):
                self.gaps = [g for g in meta["gaps"] if isinstance(g, dict)]
            if isinstance(meta.get("segments"), list):
                self.segments = [s for s in meta["segments"] if isinstance(s, dict)]

        self.message_count = count_messages(self._dir / MESSAGES_FILE)
        like_lines = _count_jsonl_lines(self._dir / LIKE_VISITORS_FILE)
        if like_lines > self.like_visitor_count:
            self.like_visitor_count = like_lines
        pk_lines = _count_jsonl_lines(self._dir / PK_EVENTS_FILE)
        if pk_lines > self.pk_event_count:
            self.pk_event_count = pk_lines

        t_latest = _read_json(self._dir / THOUSAND_LATEST_FILE)
        if t_latest and isinstance(t_latest.get("entries"), list):
            self._prev_thousand_entries = t_latest["entries"]
            self._latest_written["thousand"] = True
            if isinstance(t_latest.get("last_changed_at"), (int, float)):
                self._last_changed_at["thousand"] = float(t_latest["last_changed_at"])
            if isinstance(t_latest.get("last_checked_at"), (int, float)):
                ts = float(t_latest["last_checked_at"])
                self.thousand_updated_at = max(self.thousand_updated_at, ts) if self.thousand_updated_at is not None else ts
            t_hist = _count_jsonl_lines(self._dir / THOUSAND_HISTORY_FILE)
            if t_hist > self.thousand_changes:
                self.thousand_changes = t_hist

        a_latest = _read_json(self._dir / AUDIENCE34_LATEST_FILE)
        if a_latest and isinstance(a_latest.get("entries"), list):
            self._prev_audience34_entries = a_latest["entries"]
            self._latest_written["audience34"] = True
            if isinstance(a_latest.get("last_changed_at"), (int, float)):
                self._last_changed_at["audience34"] = float(a_latest["last_changed_at"])
            if isinstance(a_latest.get("last_checked_at"), (int, float)):
                ts = float(a_latest["last_checked_at"])
                self.audience34_updated_at = max(self.audience34_updated_at, ts) if self.audience34_updated_at is not None else ts
            a_hist = _count_jsonl_lines(self._dir / AUDIENCE34_HISTORY_FILE)
            if a_hist > self.audience34_changes:
                self.audience34_changes = a_hist

        a30_latest = _read_json(self._dir / AUDIENCE30_LATEST_FILE)
        if a30_latest and isinstance(a30_latest.get("entries"), list):
            self._prev_audience30_entries = a30_latest["entries"]
            self._latest_written["audience30"] = True
            if isinstance(a30_latest.get("last_changed_at"), (int, float)):
                self._last_changed_at["audience30"] = float(a30_latest["last_changed_at"])
            if isinstance(a30_latest.get("last_checked_at"), (int, float)):
                ts = float(a30_latest["last_checked_at"])
                self.audience30_updated_at = max(self.audience30_updated_at, ts) if self.audience30_updated_at is not None else ts
            a30_hist = _count_jsonl_lines(self._dir / AUDIENCE30_HISTORY_FILE)
            if a30_hist > self.audience30_changes:
                self.audience30_changes = a30_hist

        if (
            self.message_count > 0
            or self.like_visitor_count > 0
            or self.pk_event_count > 0
            or self._prev_thousand_entries is not None
            or self._prev_audience34_entries is not None
            or self._prev_audience30_entries is not None
        ):
            self._has_written_data = True

    def _checked_directory(self, session_dir: Path) -> Path:
        directory = session_dir / COMPANION_SUBDIR
        if (session_dir.parent.parent != self.recording_root or directory.resolve() != directory
                or session_dir.parent.name.casefold() == "_录制中"):
            raise ValueError("伴随数据目录已改变")
        return directory

    def _ensure_directory(self) -> Path:
        # 调用者持有消息锁。首次消息和两榜只有一个进入解析，失败不缓存，下一批可重试。
        if self._dir is None:
            parent = self._formal_session_dir
            if parent is None:
                if self._resolve_session_dir is None:
                    raise ValueError("缺少正式场次目录")
                parent = self._resolve_session_dir(self.started_at, self.session_key)
            directory = self._checked_directory(parent)
            directory.mkdir(parents=True, exist_ok=True)
            self._dir = directory
        return self._dir

    def _close_message_stream_locked(self) -> None:
        stream = self._msg_stream
        self._msg_stream = None
        self._msg_stream_path = None
        if stream is not None:
            try:
                stream.flush()
            except OSError:
                pass
            try:
                stream.close()
            except OSError:
                pass

    def _ensure_message_stream_locked(self, directory: Path):
        path = directory / MESSAGES_FILE
        if self._msg_stream is not None and not self._msg_stream.closed and self._msg_stream_path == path:
            return self._msg_stream
        self._close_message_stream_locked()
        try:
            stream = path.open("a+b")
        except FileNotFoundError:
            self._checked_directory(directory.parent).mkdir(parents=True, exist_ok=True)
            stream = path.open("a+b")
        try:
            separate_partial_line(stream)
        except BaseException:
            stream.close()
            raise
        self._msg_stream = stream
        self._msg_stream_path = path
        return stream

    def _close_like_stream_locked(self) -> None:
        stream = self._like_stream
        self._like_stream = None
        self._like_stream_path = None
        if stream is not None:
            try:
                stream.flush()
            except OSError:
                pass
            try:
                stream.close()
            except OSError:
                pass

    def _ensure_like_stream_locked(self, directory: Path):
        path = directory / LIKE_VISITORS_FILE
        if self._like_stream is not None and not self._like_stream.closed and self._like_stream_path == path:
            return self._like_stream
        self._close_like_stream_locked()
        def _open():
            try:
                return path.open("a+b")
            except FileNotFoundError:
                self._checked_directory(directory.parent).mkdir(parents=True, exist_ok=True)
                return path.open("a+b")
        stream = _retry_win_sharing(_open)
        try:
            separate_partial_line(stream)
        except BaseException:
            stream.close()
            raise
        self._like_stream = stream
        self._like_stream_path = path
        return stream

    def _close_pk_stream_locked(self) -> None:
        stream = self._pk_stream
        self._pk_stream = None
        self._pk_stream_path = None
        if stream is not None:
            try:
                stream.flush()
            except OSError:
                pass
            try:
                stream.close()
            except OSError:
                pass

    def _ensure_pk_stream_locked(self, directory: Path):
        path = directory / PK_EVENTS_FILE
        if self._pk_stream is not None and not self._pk_stream.closed and self._pk_stream_path == path:
            return self._pk_stream
        self._close_pk_stream_locked()
        def _open():
            try:
                return path.open("a+b")
            except FileNotFoundError:
                self._checked_directory(directory.parent).mkdir(parents=True, exist_ok=True)
                return path.open("a+b")
        stream = _retry_win_sharing(_open)
        try:
            separate_partial_line(stream)
        except BaseException:
            stream.close()
            raise
        self._pk_stream = stream
        self._pk_stream_path = path
        return stream

    def flush_messages(self) -> None:
        with self._lock:
            if self._msg_stream is not None and not self._msg_stream.closed:
                try:
                    self._msg_stream.flush()
                except OSError:
                    self._close_message_stream_locked()
                    raise
            if self._like_stream is not None and not self._like_stream.closed:
                try:
                    self._like_stream.flush()
                except OSError:
                    self._close_like_stream_locked()
                    raise
            if self._pk_stream is not None and not self._pk_stream.closed:
                try:
                    self._pk_stream.flush()
                except OSError:
                    self._close_pk_stream_locked()
                    raise
            self._raw.flush()

    def close(self) -> None:
        with self._lock:
            self._close_message_stream_locked()
            self._close_like_stream_locked()
            self._close_pk_stream_locked()
            self._raw.close()

    def record_raw_ws(self, kind: int, payload: bytes, received_at: float) -> bool:
        """按开关记录无凭据 WS 下行帧或 im/fetch 响应体；任何写入异常均降级不阻断业务伴随。"""
        if not payload or not self._raw_enabled():
            return False
        directory = self._dir
        if directory is None:
            with self._lock:
                directory = self._dir
                if directory is None:
                    try:
                        directory = self._ensure_directory()
                    except Exception:
                        return False
        written = self._raw.write_ws(directory, kind, payload, received_at)
        if written:
            self._has_written_data = True
            self.revision += 1
        return written

    def record_raw_pk_http(
        self,
        *,
        source: str,
        battle_id: str | None,
        channel_id: str | None,
        target_anchor_id: str | None,
        observed_at: float,
        raw_body: bytes,
    ) -> bool:
        """按全局原始报文开关记录无凭据 PK HTTP 原始 JSON 响应。"""
        if not raw_body or not self._raw_enabled():
            return False
        directory = self._dir
        if directory is None:
            with self._lock:
                directory = self._dir
                if directory is None:
                    try:
                        directory = self._ensure_directory()
                    except Exception:
                        return False
        written = self._raw.write_pk_http(
            directory,
            source=source,
            battle_id=battle_id,
            channel_id=channel_id,
            target_anchor_id=target_anchor_id,
            observed_at=observed_at,
            observed_at_bj=format_bj_iso(observed_at),
            raw_body=raw_body,
        )
        if written:
            with self._lock:
                self._has_written_data = True
                self.revision += 1
        return written

    def __del__(self) -> None:
        for attr in ("_msg_stream", "_like_stream", "_pk_stream"):
            try:
                stream = getattr(self, attr, None)
                if stream is not None and not stream.closed:
                    try:
                        stream.flush()
                    except OSError:
                        pass
                    stream.close()
            except Exception:
                pass

    def _append_like_visitors_locked(self, directory: Path | None, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        to_write: list[dict[str, Any]] = []
        for rec in records:
            user = rec.get("user") if isinstance(rec, dict) else None
            if not isinstance(user, dict):
                continue
            key = _like_visitor_dedupe_key(user)
            if not key:
                continue
            sig = (
                user.get("nickname"),
                user.get("pay_grade_level"),
                user.get("fans_club_level"),
                user.get("hidden"),
                user.get("mystery_man"),
            )
            prev_sig = self._seen_like_visitors.get(key)
            if prev_sig == sig:
                self._seen_like_visitors.move_to_end(key)
                continue
            self._seen_like_visitors[key] = sig
            self._seen_like_visitors.move_to_end(key)
            if len(self._seen_like_visitors) > _LIKE_DEDUPE_MAX:
                self._seen_like_visitors.popitem(last=False)
            to_write.append(rec)
        if not to_write:
            return 0
        lines = "".join(
            json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n"
            for rec in to_write
        ).encode("utf-8")
        if directory is None:
            directory = self._dir
        if directory is None:
            directory = self._ensure_directory()
        def _write_like():
            try:
                stream = self._ensure_like_stream_locked(directory)
                stream.write(lines)
                stream.flush()
            except OSError:
                self._close_like_stream_locked()
                raise

        _retry_win_sharing(_write_like)
        self.like_visitor_count += len(to_write)
        self.revision += 1
        self._has_written_data = True
        return len(to_write)

    def append_like_visitors(self, records: list[dict[str, Any]]) -> int:
        """场内按稳定身份 LRU 去重写入 like_visitors.jsonl，绝不写入 messages.jsonl。"""
        if not records:
            return 0
        with self._lock:
            return self._append_like_visitors_locked(self._dir, records)

    def _append_pk_events_locked(self, directory: Path | None, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        lines = "".join(
            json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n"
            for rec in records
        ).encode("utf-8")
        if directory is None:
            directory = self._dir
        if directory is None:
            directory = self._ensure_directory()
        def _write_pk():
            try:
                stream = self._ensure_pk_stream_locked(directory)
                stream.write(lines)
                stream.flush()
            except OSError:
                self._close_pk_stream_locked()
                raise

        _retry_win_sharing(_write_pk)
        self.pk_event_count += len(records)
        self.revision += 1
        self._has_written_data = True
        return len(records)

    def append_pk_events(self, records: list[dict[str, Any]]) -> int:
        """追加单场全量 PK 结构化观察至独立 pk_events.jsonl。"""
        if not records:
            return 0
        with self._lock:
            return self._append_pk_events_locked(self._dir, records)

    def append_messages(
        self,
        records: list[dict[str, Any]],
        *,
        timing: FrameTiming | None = None,
        like_visitors: list[dict[str, Any]] | None = None,
        pk_events: list[dict[str, Any]] | None = None,
    ) -> int:
        if not records:
            if like_visitors:
                self.append_like_visitors(like_visitors)
            if pk_events:
                self.append_pk_events(pk_events)
            return 0
        timing = timing or FrameTiming()
        encoding = time.perf_counter()
        lines = "".join(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n" for rec in records).encode()
        waiting = time.perf_counter()
        timing.parse += waiting - encoding
        with self._lock:
            opened = time.perf_counter()
            timing.lock_wait = opened - waiting
            directory = self._dir
            if directory is None:
                timing.first_dir = True
                try:
                    directory = self._ensure_directory()
                finally:
                    resolved = time.perf_counter()
                    timing.resolve = resolved - opened
                    opened = resolved
            writing = None
            try:
                stream = self._ensure_message_stream_locked(directory)
                writing = time.perf_counter()
                stream.write(lines)
                # 立刻刷到 OS 页缓存（非 fsync），兼顾 1 次打开的吞吐与 ACK 后断进程不丢消息、读模型即时可见。
                stream.flush()
            except OSError:
                self._close_message_stream_locked()
                raise
            finally:
                finished = time.perf_counter()
                timing.io_open = (finished if writing is None else writing) - opened
                if writing is not None:
                    timing.io_write = finished - writing
            self.message_count += len(records)
            self.revision += 1
            self._has_written_data = True
            if like_visitors:
                try:
                    self._append_like_visitors_locked(directory, like_visitors)
                except OSError as exc:
                    logger.warning("写入次要副档 like_visitors.jsonl 失败，已局部跳过本批（不影响主公屏与 WS）: %s", exc)
            if pk_events:
                try:
                    self._append_pk_events_locked(directory, pk_events)
                except OSError as exc:
                    logger.warning("写入次要副档 pk_events.jsonl 失败，已局部跳过本批（不影响主公屏与 WS）: %s", exc)
            return len(records)

    def flush_ranks(self, *, current=lambda: True) -> None:
        """封口前将未落盘或播期免 fsync 的最新榜单原子刷盘（T137）。"""
        with self.serial:
            if not current() or self._dir is None:
                return
            pending_sources = list(dict.fromkeys([*self._dirty_latest.keys(), *self._unsynced_latest]))
            if not pending_sources:
                return
            for source in pending_sources:
                if not current():
                    return
                latest = self._dirty_latest.get(source) or self._last_latest.get(source)
                if latest is None:
                    self._unsynced_latest.discard(source)
                    continue
                latest_file = self._dir / _RANK_LATEST_FILES[source]
                replaced = [False]
                _atomic_write_json(
                    latest_file,
                    latest,
                    current=current,
                    before_replace=lambda: replaced.__setitem__(0, True),
                    sync=True,
                )
                if replaced[0]:
                    self._dirty_latest.pop(source, None)
                    self._unsynced_latest.discard(source)

    def _get_rank_state(self, source: str):
        if source == "thousand":
            return self._prev_thousand_entries, self.thousand_changes
        if source == "audience30":
            return self._prev_audience30_entries, self.audience30_changes
        return self._prev_audience34_entries, self.audience34_changes

    def _update_rank_check(self, source: str, observed_at: float, *, changes: int | None = None, entries=None) -> None:
        if source == "thousand":
            self.thousand_checks += 1
            self.thousand_updated_at = observed_at
            if changes is not None:
                self.thousand_changes = changes
            if entries is not None:
                self._prev_thousand_entries = entries
        elif source == "audience30":
            self.audience30_checks += 1
            self.audience30_updated_at = observed_at
            if changes is not None:
                self.audience30_changes = changes
            if entries is not None:
                self._prev_audience30_entries = entries
        else:
            self.audience34_checks += 1
            self.audience34_updated_at = observed_at
            if changes is not None:
                self.audience34_changes = changes
            if entries is not None:
                self._prev_audience34_entries = entries

    def record_rank(self, rank: ParsedRank, *, current=lambda: True, raw_body: bytes | None = None) -> bool:
        """榜单与摘要共用串行锁，慢速文件同步不持有消息锁。人员集合未变时跳过历史与 latest.json 空刷。"""
        with self.serial:
            if not current():
                return False
            if self._dir is None:
                with self._lock:
                    if not current():
                        return False
                    self._ensure_directory()
            is_thousand = rank.source == "thousand"
            prev, changes = self._get_rank_state(rank.source)
            # 下播后补拉若平台已清空榜单（返回空列表），保留下播前最后一次非空有效快照，不覆盖清空。
            if rank.capture_phase == "after_end" and not rank.entries and prev:
                self.revision += 1
                self._update_rank_check(rank.source, rank.observed_at)
                return False
            changed = rank_entries_changed(prev, rank.entries)

            history_file = self._dir / _RANK_HISTORY_FILES[rank.source]
            latest_file = self._dir / _RANK_LATEST_FILES[rank.source]
            common = dict(capture_phase=rank.capture_phase, change_seq=changes+int(changed), entries=rank.entries)
            if is_thousand:
                common.update(groups=rank.groups or [])
            else:
                common.update(platform_total=rank.platform_total, has_more=rank.has_more)
            last_changed = rank.observed_at if changed else self._last_changed_at.get(rank.source, rank.observed_at)
            latest = dict(common, source=rank.source, last_checked_at=rank.observed_at,
                          last_checked_at_bj=rank.observed_at_bj,
                          last_changed_at=last_changed)

            # 榜单条目未变且 latest.json 已存在：跳过 tmp + fsync + replace，仅更新内存与检查时间，封口再补齐。
            if not changed and self._latest_written[rank.source]:
                self._update_rank_check(rank.source, rank.observed_at)
                self._dirty_latest[rank.source] = latest
                self.revision += 1
                self._has_written_data = True
                return False

            def commit():
                # 慢同步结束且来源仍然有效时才提交历史和序号。
                if changed:
                    hist_meta = {
                        "capture_phase": rank.capture_phase,
                        "change_seq": common["change_seq"],
                        "observed_at": rank.observed_at,
                        "observed_at_bj": rank.observed_at_bj,
                    }
                    if is_thousand:
                        hist_meta["groups"] = rank.groups or []
                        snapshot = encode_thousand_snapshot(hist_meta, rank.entries)
                    else:
                        hist_meta["platform_total"] = rank.platform_total
                        hist_meta["has_more"] = rank.has_more
                        need_kf = (
                            self._force_rank_keyframe.get(rank.source, True)
                            or prev is None
                            or (self._rank_since_keyframe.get(rank.source, 0) + 1) >= KEYFRAME_INTERVAL
                        )
                        if need_kf:
                            snapshot = encode_rank_keyframe(hist_meta, rank.entries)
                        else:
                            snapshot = encode_rank_delta(hist_meta, prev, rank.entries)
                    line_bytes = (json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")

                    def _append_rank_history():
                        with history_file.open("a+b") as stream:
                            separate_partial_line(stream)
                            stream.write(line_bytes)
                            stream.flush()

                    _retry_win_sharing(_append_rank_history)
                    if not is_thousand:
                        if snapshot.get("kind") == "keyframe":
                            self._force_rank_keyframe[rank.source] = False
                            self._rank_since_keyframe[rank.source] = 0
                        else:
                            self._rank_since_keyframe[rank.source] = self._rank_since_keyframe.get(rank.source, 0) + 1
                    if raw_body and self._raw_enabled():
                        self._raw.write_rank(
                            self._dir,
                            source=rank.source,
                            change_seq=common["change_seq"],
                            capture_phase=rank.capture_phase,
                            observed_at=rank.observed_at,
                            observed_at_bj=rank.observed_at_bj,
                            raw_body=raw_body,
                        )
                self._update_rank_check(
                    rank.source,
                    rank.observed_at,
                    changes=common["change_seq"],
                    entries=rank.entries,
                )
                self._latest_written[rank.source] = True
                self._last_changed_at[rank.source] = latest["last_changed_at"]
                self._last_latest[rank.source] = latest
                self._dirty_latest.pop(rank.source, None)
                self._unsynced_latest.add(rank.source)
                self.revision += 1
                self._has_written_data = True

            # T137：播期 *_latest.json 原子替换免 fsync（仅在封口 flush_ranks 时同步落盘）。
            _atomic_write_json(latest_file, latest, current=current, before_replace=commit, sync=False)
            return changed and current()

    def record_gap(self, started_at: float, ended_at: float | None, reason: str, recovered=None) -> None:
        with self._lock:
            self.gaps.append(
                {
                    "started_at": started_at,
                    "started_at_bj": format_bj_iso(started_at),
                    "ended_at": ended_at,
                    "ended_at_bj": format_bj_iso(ended_at) if ended_at is not None else None,
                    "reason": reason,
                    **({"recovered": recovered} if recovered is not None else {}),
                }
            )
            # 保持按 started_at 单调不减，避免降级跨度延后闭环时与期间短缺口逆序导致网盘时间核对失败。
            self.gaps.sort(key=lambda g: (g["started_at"], g["ended_at"] if g["ended_at"] is not None else g["started_at"]))
            self.revision += 1

    def update_segments(self, segments: list[dict[str, Any]]) -> None:
        with self._lock:
            self.segments = segments

    def take_over(self, owner, session_key):
        with self._lock:
            self._close_message_stream_locked()
            self._close_like_stream_locked()
            self._close_pk_stream_locked()
            self._raw.reset_for_new_run()
            self._force_rank_keyframe["audience34"] = True
            self._force_rank_keyframe["audience30"] = True
            self.owner = owner
            self.session_key = session_key
            self.ended_at = None
            self.extra_meta.pop("capture_end_reason", None)
            self.state = "connecting"
            self.revision += 1

    def write_meta(self, *, state=None, ended_at=None, current=lambda: True, sync: bool = True, write_disk: bool = True):
        with self.serial:
            if not current():
                return None
            self.flush_messages()
            closing = state in ("finished", "stopped") or ended_at is not None
            if closing:
                self.flush_ranks(current=current)
            try:
                return self._write_snapshot(state, ended_at, current,
                                            sync=True if closing else sync,
                                            write_disk=True if closing else write_disk)
            finally:
                if closing and current():
                    self.close()

    def _write_snapshot(self, state, ended_at, current, *, sync: bool = True, write_disk: bool = True):
        with self._lock:
            if not current():
                return None
            revision = self.revision
            if state is not None:
                self.state = state
            if ended_at is not None:
                self.ended_at = ended_at
            meta = {
                **self.extra_meta,
                "schema_version": 1,
                "room_id": self.room_id,
                "session_key": self.session_key,
                "anchor_uid": self.anchor_uid,
                "web_rid": self.web_rid,
                "nickname": self.nickname,
                "started_at": self.started_at,
                "started_at_bj": format_bj_iso(self.started_at),
                "ended_at": self.ended_at,
                "ended_at_bj": format_bj_iso(self.ended_at) if self.ended_at is not None else None,
                "state": self.state,
                "message_count": self.message_count,
                "like_visitor_count": self.like_visitor_count,
                "pk_event_count": self.pk_event_count,
                "thousand_checks": self.thousand_checks,
                "thousand_changes": self.thousand_changes,
                "thousand_updated_at": self.thousand_updated_at,
                "audience34_checks": self.audience34_checks,
                "audience34_changes": self.audience34_changes,
                "audience34_updated_at": self.audience34_updated_at,
                "audience30_checks": self.audience30_checks,
                "audience30_changes": self.audience30_changes,
                "audience30_updated_at": self.audience30_updated_at,
                "gaps": list(self.gaps),
                "segments": list(self.segments),
            }
            directory = self._dir if self._has_written_data or meta.get("visitors_sealed") else None
        if directory is not None and write_disk:
            _atomic_write_json(directory / META_FILE, meta, current=current, sync=sync)
        return revision, meta, directory
