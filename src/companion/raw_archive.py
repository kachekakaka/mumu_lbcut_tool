"""伴随原始报文按段只读归档：标准库可拼接 gzip 流，永不落盘凭据或请求头。"""

from __future__ import annotations

from dataclasses import dataclass
import gzip
import json
import logging
from pathlib import Path
import re
import shutil
import struct
import threading
import time
from typing import Any, Iterator

from src.mvp.command import format_exc_code

from src.origin_stream.space import FLOOR as DISK_SPACE_FLOOR

logger = logging.getLogger(__name__)

RAW_SUBDIR = "raw"
MAGIC = b"MCW1"
RECORD_WS_FRAME = 1
RECORD_IM_FETCH = 2

_HEADER_STRUCT = struct.Struct(">4sBQI")
_WS_FLUSH_BYTES = 64 * 1024
_WS_FLUSH_INTERVAL_SEC = 5.0
_SPACE_CHECK_INTERVAL_SEC = 30.0
_PART_RE_CACHE: dict[str, re.Pattern[str]] = {}


@dataclass(frozen=True, slots=True)
class RawWsRecord:
    kind: int
    received_at_ms: int
    payload: bytes


def _part_pattern(prefix: str, suffix: str) -> re.Pattern[str]:
    key = f"{prefix}|{suffix}"
    pat = _PART_RE_CACHE.get(key)
    if pat is None:
        pat = re.compile(rf"^{re.escape(prefix)}_(\d+){re.escape(suffix)}$")
        _PART_RE_CACHE[key] = pat
    return pat


def _open_next_immutable_part(raw_dir: Path, prefix: str, suffix: str):
    """按目录已有最大序号递增，以独占新建打开不可变新段文件，绝不向旧段追加。"""
    raw_dir.mkdir(parents=True, exist_ok=True)
    pat = _part_pattern(prefix, suffix)
    highest = 0
    for child in raw_dir.iterdir():
        m = pat.match(child.name)
        if m:
            highest = max(highest, int(m.group(1)))
    seq = highest + 1
    while True:
        candidate = raw_dir / f"{prefix}_{seq:03d}{suffix}"
        try:
            return candidate.open("xb"), candidate
        except FileExistsError:
            seq += 1


class RawArchiveWriter:
    """单轮采集的原始报文写入器；封口或续播换代时关闭句柄，新轮分配新编号段。"""

    def __init__(self, *, disk_floor_bytes: int = DISK_SPACE_FLOOR):
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._disk_floor = max(0, int(disk_floor_bytes))
        self._disabled = False
        self._last_space_check = 0.0
        self._last_ws_flush = 0.0
        self._ws_buf = bytearray()
        self._ws_stream = None
        self._ws_path: Path | None = None
        self._ws_flush_inflight = 0
        self._ws_next_seq = 0
        self._ws_written_seq = 0
        self._rank_streams: dict[str, tuple[Any, Path]] = {}
        self._pk_http_stream: tuple[Any, Path] | None = None

    def _check_space_locked(self, target_dir: Path) -> bool:
        if self._disabled:
            return False
        now = time.monotonic()
        if self._last_space_check and (now - self._last_space_check) < _SPACE_CHECK_INTERVAL_SEC:
            return True
        self._last_space_check = now
        if self._disk_floor <= 0:
            return True
        try:
            probe = target_dir if target_dir.exists() else target_dir.parent
            free = shutil.disk_usage(probe).free
        except OSError as exc:
            logger.warning("伴随原始报文检测磁盘空间失败，本轮暂停原始报文留存：%s", format_exc_code(exc))
            self._disable_locked()
            return False
        if free < self._disk_floor:
            logger.warning("录像盘剩余空间不足，本轮暂停伴随原始报文留存（不影响业务伴随与录制）")
            self._disable_locked()
            return False
        return True

    def _disable_locked(self) -> None:
        self._disabled = True
        self._ws_buf.clear()
        self._close_handles_locked(flush_ws=False)

    def _wait_inflight_ws_locked(self) -> None:
        while self._ws_flush_inflight > 0:
            self._cond.wait()

    def _flush_ws_locked(self) -> None:
        self._wait_inflight_ws_locked()
        if not self._ws_buf or self._ws_stream is None:
            return
        member = gzip.compress(bytes(self._ws_buf), compresslevel=6)
        self._ws_buf.clear()
        self._ws_stream.write(member)
        self._ws_stream.flush()
        self._last_ws_flush = time.monotonic()

    def _write_compressed_ws_chunk(self, target_stream: Any, seq: int, chunk: bytes) -> bool:
        """在文件写锁外压缩 gzip 分块，再按严格序号回锁顺序落盘（T151）。"""
        member = gzip.compress(chunk, compresslevel=6)
        with self._cond:
            try:
                while self._ws_written_seq != seq:
                    self._cond.wait()
                if self._disabled or self._ws_stream is not target_stream:
                    return False
                try:
                    target_stream.write(member)
                    target_stream.flush()
                    return True
                except OSError as exc:
                    logger.warning("写入伴随 WS 原始报文失败，本轮降级暂停：%s", format_exc_code(exc))
                    self._disabled = True
                    self._ws_buf.clear()
                    return False
            finally:
                self._ws_written_seq = seq + 1
                self._ws_flush_inflight -= 1
                self._cond.notify_all()

    def _close_handles_locked(self, *, flush_ws: bool = True) -> None:
        if flush_ws:
            self._wait_inflight_ws_locked()
        if flush_ws and self._ws_stream is not None and self._ws_buf:
            try:
                self._flush_ws_locked()
            except OSError as exc:
                logger.warning("刷盘伴随 WS 原始报文失败：%s", format_exc_code(exc))
                self._ws_buf.clear()
        if self._ws_stream is not None:
            try:
                self._ws_stream.close()
            except OSError:
                pass
            self._ws_stream = None
            self._ws_path = None
        for stream, _ in list(self._rank_streams.values()):
            try:
                stream.flush()
            except OSError:
                pass
            try:
                stream.close()
            except OSError:
                pass
        self._rank_streams.clear()
        if self._pk_http_stream is not None:
            pk_stream, _ = self._pk_http_stream
            self._pk_http_stream = None
            try:
                pk_stream.flush()
            except OSError:
                pass
            try:
                pk_stream.close()
            except OSError:
                pass

    def write_ws(self, companion_dir: Path, kind: int, payload: bytes, received_at: float) -> bool:
        """写入一条原始 WS 下行帧或 im/fetch 响应体；达阈值时在写锁外压缩后落盘，异常内部降级。"""
        if not payload:
            return False
        chunk_to_flush: bytes | None = None
        target_stream: Any = None
        seq = -1
        with self._cond:
            if not self._check_space_locked(companion_dir):
                return False
            try:
                if self._ws_stream is None:
                    raw_dir = companion_dir / RAW_SUBDIR
                    self._ws_stream, self._ws_path = _open_next_immutable_part(raw_dir, "ws", ".bin.gz")
                    self._last_ws_flush = time.monotonic()
                ts_ms = max(0, int(received_at * 1000))
                self._ws_buf.extend(_HEADER_STRUCT.pack(MAGIC, int(kind), ts_ms, len(payload)))
                self._ws_buf.extend(payload)
                now = time.monotonic()
                if len(self._ws_buf) >= _WS_FLUSH_BYTES or (now - self._last_ws_flush) >= _WS_FLUSH_INTERVAL_SEC:
                    chunk_to_flush = bytes(self._ws_buf)
                    self._ws_buf.clear()
                    self._last_ws_flush = now
                    target_stream = self._ws_stream
                    seq = self._ws_next_seq
                    self._ws_next_seq += 1
                    self._ws_flush_inflight += 1
            except OSError as exc:
                logger.warning("写入伴随 WS 原始报文失败，本轮降级暂停：%s", format_exc_code(exc))
                self._disable_locked()
                return False
        if chunk_to_flush is not None:
            ok = self._write_compressed_ws_chunk(target_stream, seq, chunk_to_flush)
            if not ok:
                with self._cond:
                    if self._disabled and self._ws_flush_inflight == 0:
                        self._close_handles_locked(flush_ws=False)
                return False
        return True

    def write_rank(
        self,
        companion_dir: Path,
        *,
        source: str,
        change_seq: int,
        capture_phase: str,
        observed_at: float,
        observed_at_bj: str,
        raw_body: bytes,
    ) -> bool:
        """在榜单人员集合变动时写入原始 HTTP JSON 响应体；锁外序列化压缩，独立 gzip member 即时刷盘。"""
        if not raw_body or source not in ("thousand", "audience34", "audience30"):
            return False
        try:
            parsed_body: Any = json.loads(raw_body.decode("utf-8"))
        except (UnicodeError, ValueError):
            parsed_body = raw_body.decode("utf-8", errors="replace")
        line = json.dumps(
            {
                "schema_version": 1,
                "source": source,
                "change_seq": int(change_seq),
                "capture_phase": capture_phase,
                "observed_at": observed_at,
                "observed_at_bj": observed_at_bj,
                "body": parsed_body,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ) + "\n"
        compressed = gzip.compress(line.encode("utf-8"), compresslevel=6)
        with self._lock:
            if not self._check_space_locked(companion_dir):
                return False
            try:
                pair = self._rank_streams.get(source)
                if pair is None:
                    raw_dir = companion_dir / RAW_SUBDIR
                    prefix = {"thousand": "rank_thousand", "audience34": "rank_34", "audience30": "rank_30"}[source]
                    pair = _open_next_immutable_part(raw_dir, prefix, ".jsonl.gz")
                    self._rank_streams[source] = pair
                stream, _ = pair
                stream.write(compressed)
                stream.flush()
                return True
            except OSError as exc:
                logger.warning("写入伴随榜单原始 JSON 失败，本轮降级暂停：%s", format_exc_code(exc))
                self._disable_locked()
                return False

    def write_pk_http(
        self,
        companion_dir: Path,
        *,
        source: str,
        battle_id: str | None,
        channel_id: str | None,
        target_anchor_id: str | None,
        observed_at: float,
        observed_at_bj: str,
        raw_body: bytes,
    ) -> bool:
        """无损归档 PK 双通道 HTTP 原始响应（不含任何 Cookie/请求头/签名 URL）。"""
        if not raw_body or source not in ("pk_linkmic_list", "pk_ranklist_armies"):
            return False
        # 锁外完成大包 JSON 解析、序列化与 gzip 压缩，避免阻塞高频 WS 原始帧落盘。
        try:
            parsed_body: Any = json.loads(raw_body.decode("utf-8"))
        except (UnicodeError, ValueError):
            parsed_body = raw_body.decode("utf-8", errors="replace")
        line = json.dumps(
            {
                "schema_version": 1,
                "source": source,
                "battle_id": battle_id,
                "channel_id": channel_id,
                "target_anchor_id": target_anchor_id,
                "observed_at": observed_at,
                "observed_at_bj": observed_at_bj,
                "body": parsed_body,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ) + "\n"
        compressed = gzip.compress(line.encode("utf-8"), compresslevel=6)
        with self._lock:
            if not self._check_space_locked(companion_dir):
                return False
            try:
                if self._pk_http_stream is None:
                    raw_dir = companion_dir / RAW_SUBDIR
                    self._pk_http_stream = _open_next_immutable_part(raw_dir, "pk_http", ".jsonl.gz")
                stream, _ = self._pk_http_stream
                stream.write(compressed)
                stream.flush()
                return True
            except OSError as exc:
                logger.warning("写入伴随 PK 原始 HTTP JSON 失败，本轮降级暂停：%s", format_exc_code(exc))
                self._disable_locked()
                return False

    def flush(self) -> None:
        chunk_to_flush: bytes | None = None
        target_stream: Any = None
        seq = -1
        with self._cond:
            self._wait_inflight_ws_locked()
            if self._ws_stream is not None and self._ws_buf and not self._disabled:
                chunk_to_flush = bytes(self._ws_buf)
                self._ws_buf.clear()
                self._last_ws_flush = time.monotonic()
                target_stream = self._ws_stream
                seq = self._ws_next_seq
                self._ws_next_seq += 1
                self._ws_flush_inflight += 1
        if chunk_to_flush is not None:
            ok = self._write_compressed_ws_chunk(target_stream, seq, chunk_to_flush)
            if not ok:
                with self._cond:
                    if self._disabled and self._ws_flush_inflight == 0:
                        self._close_handles_locked(flush_ws=False)

    def close(self) -> None:
        with self._cond:
            self._close_handles_locked(flush_ws=not self._disabled)

    def reset_for_new_run(self) -> None:
        """同场续播接管时关闭上一轮旧段并恢复下一轮启用态，使新轮开启新编号段。"""
        with self._cond:
            self._close_handles_locked(flush_ws=not self._disabled)
            self._disabled = False
            self._last_space_check = 0.0


def iter_raw_ws_records(path: Path) -> Iterator[RawWsRecord]:
    """顺序回读 ws_NNN.bin.gz 中的原始帧记录（自动兼容拼接 gzip 多 member）。"""
    with gzip.open(path, "rb") as stream:
        while True:
            header = stream.read(_HEADER_STRUCT.size)
            if not header:
                break
            if len(header) < _HEADER_STRUCT.size:
                raise ValueError("原始 WS 归档头部截断")
            magic, kind, ts_ms, length = _HEADER_STRUCT.unpack(header)
            if magic != MAGIC:
                raise ValueError("原始 WS 归档魔数无效")
            payload = stream.read(length)
            if len(payload) < length:
                raise ValueError("原始 WS 归档载荷截断")
            yield RawWsRecord(kind=kind, received_at_ms=ts_ms, payload=payload)


def iter_raw_rank_records(path: Path) -> Iterator[dict[str, Any]]:
    """顺序回读 rank_*_NNN.jsonl.gz 中的原始榜单响应记录。"""
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        for line in stream:
            text = line.strip()
            if text:
                yield json.loads(text)
