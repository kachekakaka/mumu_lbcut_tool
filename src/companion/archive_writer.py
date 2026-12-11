"""场次伴随目录落盘与原子迁移：支持暂存切换正式目录、主控重启续写与无哈希榜单去重。"""

from __future__ import annotations

import json
import os
from pathlib import Path
import shutil
import tempfile
import threading
import time
from typing import Any

from .parser import ParsedRank, format_bj_iso, rank_entries_changed

COMPANION_SUBDIR = "伴随数据"
MESSAGES_FILE = "messages.jsonl"
THOUSAND_HISTORY_FILE = "rank_thousand_history.jsonl"
THOUSAND_LATEST_FILE = "rank_thousand_latest.json"
AUDIENCE34_HISTORY_FILE = "rank_34_history.jsonl"
AUDIENCE34_LATEST_FILE = "rank_34_latest.json"
META_FILE = "meta.json"


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}-", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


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


def _append_file_lines(source: Path, dest: Path) -> None:
    if not source.is_file():
        return
    data = source.read_bytes()
    if not data:
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    with dest.open("ab") as out:
        out.write(data)
        out.flush()
        os.fsync(out.fileno())


def _safe_room_component(room_id: str) -> str:
    cleaned = "".join(ch if ch.isalnum() or ch in ("_", "-") else "_" for ch in str(room_id).strip())
    return cleaned or "unknown"


class CompanionArchiveWriter:
    """单个直播场次的伴随档案单写者：负责暂存目录到正式目录的原子切换与续写。"""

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
        started_at: float | None = None,
    ):
        self._lock = threading.RLock()
        self.recording_root = Path(recording_root).resolve()
        self.room_id = str(room_id)
        self.session_key = session_key
        self.anchor_uid = anchor_uid
        self.web_rid = web_rid
        self.nickname = nickname
        self._staging_dir = self.recording_root / "_录制中" / "_伴随" / _safe_room_component(self.room_id)
        self._is_formal = formal_session_dir is not None
        self._dir: Path = (
            Path(formal_session_dir).resolve() / COMPANION_SUBDIR
            if formal_session_dir is not None
            else self._staging_dir
        )
        self._dir.mkdir(parents=True, exist_ok=True)

        self.started_at: float = time.time() if started_at is None else started_at
        self.ended_at: float | None = None
        self.state: str = "connecting"
        self.message_count: int = 0
        self.thousand_checks: int = 0
        self.thousand_changes: int = 0
        self.thousand_updated_at: float | None = None
        self.audience34_checks: int = 0
        self.audience34_changes: int = 0
        self.audience34_updated_at: float | None = None
        self.gaps: list[dict[str, Any]] = []
        self.segments: list[dict[str, Any]] = []

        self._prev_thousand_entries: list[dict[str, Any]] | None = None
        self._prev_audience34_entries: list[dict[str, Any]] | None = None
        self._has_written_data: bool = False

        self._load_existing_state()

    @property
    def directory(self) -> Path:
        with self._lock:
            return self._dir

    @property
    def is_formal(self) -> bool:
        with self._lock:
            return self._is_formal

    @property
    def has_data(self) -> bool:
        with self._lock:
            return (
                self._has_written_data
                or self.message_count > 0
                or self.thousand_checks > 0
                or self.audience34_checks > 0
            )

    def _load_existing_state(self) -> None:
        meta = _read_json(self._dir / META_FILE)
        if meta:
            if isinstance(meta.get("started_at"), (int, float)):
                self.started_at = float(meta["started_at"])
            self.message_count = int(meta.get("message_count") or 0)
            self.thousand_checks = int(meta.get("thousand_checks") or 0)
            self.thousand_changes = int(meta.get("thousand_changes") or 0)
            self.audience34_checks = int(meta.get("audience34_checks") or 0)
            self.audience34_changes = int(meta.get("audience34_changes") or 0)
            if isinstance(meta.get("gaps"), list):
                self.gaps = [g for g in meta["gaps"] if isinstance(g, dict)]
            if isinstance(meta.get("segments"), list):
                self.segments = [s for s in meta["segments"] if isinstance(s, dict)]

        msg_lines = _count_jsonl_lines(self._dir / MESSAGES_FILE)
        if msg_lines > self.message_count:
            self.message_count = msg_lines

        t_latest = _read_json(self._dir / THOUSAND_LATEST_FILE)
        if t_latest and isinstance(t_latest.get("entries"), list):
            self._prev_thousand_entries = t_latest["entries"]
            if isinstance(t_latest.get("last_checked_at"), (int, float)):
                self.thousand_updated_at = float(t_latest["last_checked_at"])
            t_hist = _count_jsonl_lines(self._dir / THOUSAND_HISTORY_FILE)
            if t_hist > self.thousand_changes:
                self.thousand_changes = t_hist

        a_latest = _read_json(self._dir / AUDIENCE34_LATEST_FILE)
        if a_latest and isinstance(a_latest.get("entries"), list):
            self._prev_audience34_entries = a_latest["entries"]
            if isinstance(a_latest.get("last_checked_at"), (int, float)):
                self.audience34_updated_at = float(a_latest["last_checked_at"])
            a_hist = _count_jsonl_lines(self._dir / AUDIENCE34_HISTORY_FILE)
            if a_hist > self.audience34_changes:
                self.audience34_changes = a_hist

        if self.message_count > 0 or self._prev_thousand_entries is not None or self._prev_audience34_entries is not None:
            self._has_written_data = True

    def promote_to_formal(self, formal_session_dir: Path) -> Path:
        """将暂存目录原子迁入 `<正式场次目录>/伴随数据/` 并切换为直写；目标已存在时合并续写不覆盖。"""
        with self._lock:
            target = Path(formal_session_dir).resolve() / COMPANION_SUBDIR
            if self._dir == target:
                self._is_formal = True
                return self._dir
            source = self._dir
            target.parent.mkdir(parents=True, exist_ok=True)
            if not target.exists():
                try:
                    os.replace(source, target)
                except OSError:
                    target.mkdir(parents=True, exist_ok=True)
                    for child in source.iterdir():
                        if child.is_file():
                            shutil.copy2(child, target / child.name)
                    shutil.rmtree(source, ignore_errors=True)
            else:
                # 正式目录已存在（例如同 room_id 续播或重启恢复）：逐文件合并追加，绝不覆盖历史。
                existing_meta = _read_json(target / META_FILE)
                existing_t_latest = _read_json(target / THOUSAND_LATEST_FILE)
                existing_a_latest = _read_json(target / AUDIENCE34_LATEST_FILE)

                _append_file_lines(source / MESSAGES_FILE, target / MESSAGES_FILE)
                _append_file_lines(source / THOUSAND_HISTORY_FILE, target / THOUSAND_HISTORY_FILE)
                _append_file_lines(source / AUDIENCE34_HISTORY_FILE, target / AUDIENCE34_HISTORY_FILE)

                for fname, old_latest in (
                    (THOUSAND_LATEST_FILE, existing_t_latest),
                    (AUDIENCE34_LATEST_FILE, existing_a_latest),
                ):
                    new_latest = _read_json(source / fname)
                    if new_latest and (
                        not old_latest
                        or float(new_latest.get("last_checked_at") or 0)
                        >= float(old_latest.get("last_checked_at") or 0)
                    ):
                        _atomic_write_json(target / fname, new_latest)

                if existing_meta:
                    if isinstance(existing_meta.get("started_at"), (int, float)):
                        self.started_at = min(self.started_at, float(existing_meta["started_at"]))
                    old_gaps = [g for g in existing_meta.get("gaps", []) if isinstance(g, dict)]
                    self.gaps = old_gaps + [g for g in self.gaps if g not in old_gaps]
                    self.thousand_checks += int(existing_meta.get("thousand_checks") or 0)
                    self.audience34_checks += int(existing_meta.get("audience34_checks") or 0)

                shutil.rmtree(source, ignore_errors=True)

            self._dir = target
            self._is_formal = True
            self.message_count = max(self.message_count, _count_jsonl_lines(self._dir / MESSAGES_FILE))
            self.thousand_changes = max(self.thousand_changes, _count_jsonl_lines(self._dir / THOUSAND_HISTORY_FILE))
            self.audience34_changes = max(self.audience34_changes, _count_jsonl_lines(self._dir / AUDIENCE34_HISTORY_FILE))
            t_latest = _read_json(self._dir / THOUSAND_LATEST_FILE)
            if t_latest and isinstance(t_latest.get("entries"), list):
                self._prev_thousand_entries = t_latest["entries"]
                if isinstance(t_latest.get("last_checked_at"), (int, float)):
                    self.thousand_updated_at = float(t_latest["last_checked_at"])
            a_latest = _read_json(self._dir / AUDIENCE34_LATEST_FILE)
            if a_latest and isinstance(a_latest.get("entries"), list):
                self._prev_audience34_entries = a_latest["entries"]
                if isinstance(a_latest.get("last_checked_at"), (int, float)):
                    self.audience34_updated_at = float(a_latest["last_checked_at"])
            self.write_meta()
            return self._dir

    def append_messages(self, records: list[dict[str, Any]]) -> int:
        if not records:
            return 0
        with self._lock:
            self._dir.mkdir(parents=True, exist_ok=True)
            path = self._dir / MESSAGES_FILE
            lines = "".join(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n" for rec in records)
            with path.open("a", encoding="utf-8") as stream:
                stream.write(lines)
                stream.flush()
            self.message_count += len(records)
            self._has_written_data = True
            return len(records)

    def record_rank(self, rank: ParsedRank) -> bool:
        """记录一次成功的榜单拉取；仅当业务内容变化时追加变更快照，始终原子更新最新视图。"""
        with self._lock:
            self._dir.mkdir(parents=True, exist_ok=True)
            is_thousand = rank.source == "thousand"
            prev = self._prev_thousand_entries if is_thousand else self._prev_audience34_entries
            # 下播后补拉若平台已清空榜单（返回空列表），保留下播前最后一次非空有效快照，不覆盖清空。
            if rank.capture_phase == "after_end" and not rank.entries and prev:
                if is_thousand:
                    self.thousand_checks += 1
                    self.thousand_updated_at = rank.observed_at
                else:
                    self.audience34_checks += 1
                    self.audience34_updated_at = rank.observed_at
                self.write_meta()
                return False
            changed = rank_entries_changed(prev, rank.entries)

            if is_thousand:
                self.thousand_checks += 1
                self.thousand_updated_at = rank.observed_at
                if changed:
                    self.thousand_changes += 1
                    snapshot = {
                        "observed_at": rank.observed_at,
                        "observed_at_bj": rank.observed_at_bj,
                        "capture_phase": rank.capture_phase,
                        "change_seq": self.thousand_changes,
                        "groups": rank.groups or [],
                        "entries": rank.entries,
                    }
                    with (self._dir / THOUSAND_HISTORY_FILE).open("a", encoding="utf-8") as stream:
                        stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                        stream.flush()
                    self._prev_thousand_entries = rank.entries
                    last_changed_at = rank.observed_at
                else:
                    existing = _read_json(self._dir / THOUSAND_LATEST_FILE)
                    last_changed_at = existing.get("last_changed_at") if existing else rank.observed_at
                latest = {
                    "source": "thousand",
                    "last_checked_at": rank.observed_at,
                    "last_checked_at_bj": rank.observed_at_bj,
                    "last_changed_at": last_changed_at,
                    "capture_phase": rank.capture_phase,
                    "change_seq": self.thousand_changes,
                    "groups": rank.groups or [],
                    "entries": rank.entries,
                }
                _atomic_write_json(self._dir / THOUSAND_LATEST_FILE, latest)
            else:
                self.audience34_checks += 1
                self.audience34_updated_at = rank.observed_at
                if changed:
                    self.audience34_changes += 1
                    snapshot = {
                        "observed_at": rank.observed_at,
                        "observed_at_bj": rank.observed_at_bj,
                        "capture_phase": rank.capture_phase,
                        "change_seq": self.audience34_changes,
                        "platform_total": rank.platform_total,
                        "has_more": rank.has_more,
                        "entries": rank.entries,
                    }
                    with (self._dir / AUDIENCE34_HISTORY_FILE).open("a", encoding="utf-8") as stream:
                        stream.write(json.dumps(snapshot, ensure_ascii=False, separators=(",", ":")) + "\n")
                        stream.flush()
                    self._prev_audience34_entries = rank.entries
                    last_changed_at = rank.observed_at
                else:
                    existing = _read_json(self._dir / AUDIENCE34_LATEST_FILE)
                    last_changed_at = existing.get("last_changed_at") if existing else rank.observed_at
                latest = {
                    "source": "audience34",
                    "last_checked_at": rank.observed_at,
                    "last_checked_at_bj": rank.observed_at_bj,
                    "last_changed_at": last_changed_at,
                    "capture_phase": rank.capture_phase,
                    "change_seq": self.audience34_changes,
                    "platform_total": rank.platform_total,
                    "has_more": rank.has_more,
                    "entries": rank.entries,
                }
                _atomic_write_json(self._dir / AUDIENCE34_LATEST_FILE, latest)

            self._has_written_data = True
            self.write_meta()
            return changed

    def record_gap(self, started_at: float, ended_at: float | None, reason: str) -> None:
        with self._lock:
            self.gaps.append(
                {
                    "started_at": started_at,
                    "started_at_bj": format_bj_iso(started_at),
                    "ended_at": ended_at,
                    "ended_at_bj": format_bj_iso(ended_at) if ended_at is not None else None,
                    "reason": reason,
                }
            )
            self.write_meta()

    def update_segments(self, segments: list[dict[str, Any]]) -> None:
        with self._lock:
            self.segments = segments

    def write_meta(self, *, state: str | None = None, ended_at: float | None = None) -> None:
        with self._lock:
            if state is not None:
                self.state = state
            if ended_at is not None:
                self.ended_at = ended_at
            meta = {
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
                "thousand_checks": self.thousand_checks,
                "thousand_changes": self.thousand_changes,
                "thousand_updated_at": self.thousand_updated_at,
                "audience34_checks": self.audience34_checks,
                "audience34_changes": self.audience34_changes,
                "audience34_updated_at": self.audience34_updated_at,
                "gaps": self.gaps,
                "segments": self.segments,
            }
            _atomic_write_json(self._dir / META_FILE, meta)

    def cleanup_empty_staging(self) -> None:
        with self._lock:
            if not self._is_formal and not self.has_data:
                shutil.rmtree(self._dir, ignore_errors=True)
