"""已封口历史场次工作区私有按需读索引（T148 / ADR 0040）。

- 严格物理隔离：仅存放在 <data_dir>/companion_cache/，绝不向场次录像目录写入任何文件；
- 严格 A2 懒生成：下播封口时不预建，仅在用户首次点开回看并完成扫描后按需落盘；
- 零 SHA-256：凭源文件 (size, mtime_ns) 指纹与 CRC32 校验一致性；失配、损坏或删除均透明回退 .jsonl 原档；
- 有界 LRU 淘汰：默认总容量上限 512 MiB，超限时按最后访问/修改时间自动清理最旧缓存文件。
"""

from __future__ import annotations

from array import array
import json
import logging
import os
from pathlib import Path
import re
import struct
import threading
import zlib
from typing import Any

from .archive_writer import (
    AUDIENCE30_LATEST_FILE,
    AUDIENCE34_LATEST_FILE,
    LIKE_VISITORS_FILE,
    MESSAGES_FILE,
    META_FILE,
    PK_EVENTS_FILE,
    THOUSAND_LATEST_FILE,
)

logger = logging.getLogger(__name__)

CACHE_SUBDIR = "companion_cache"
CACHE_SCHEMA_VERSION = 1
DEFAULT_MAX_CACHE_BYTES = 512 * 1024 * 1024

_MAGIC = b"MCRC0001"
_HEADER_STRUCT = struct.Struct("<8s7I")  # magic, hdr_len, off_len, typ_len, seq_len, ts_len, body_len, body_crc32
_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9_-]")
_TRACKED_SOURCE_FILES: tuple[str, ...] = (
    META_FILE,
    MESSAGES_FILE,
    LIKE_VISITORS_FILE,
    PK_EVENTS_FILE,
    THOUSAND_LATEST_FILE,
    AUDIENCE34_LATEST_FILE,
    AUDIENCE30_LATEST_FILE,
)

_CACHE_IO_LOCK = threading.Lock()


def cache_dir_for(data_dir: Path) -> Path:
    return Path(data_dir) / CACHE_SUBDIR


def cache_file_path(data_dir: Path, target_id: str, room_id: str) -> Path:
    raw_name = f"{target_id}__{room_id}"
    safe = _SAFE_SEGMENT_RE.sub("_", raw_name)[:96] or "room"
    # 附加轻量 CRC32 后缀避免特殊字符归一化碰撞（零 SHA-256）
    suffix = f"{zlib.crc32(raw_name.encode('utf-8')) & 0xFFFFFFFF:08x}"
    return cache_dir_for(data_dir) / f"{safe}_{suffix}.rcache"


def collect_source_stamps(directory: Path) -> dict[str, list[int] | None]:
    """采集单场所有核心源文件的 (size, mtime_ns) 轻量指纹（零 SHA-256）。"""
    stamps: dict[str, list[int] | None] = {}
    for filename in _TRACKED_SOURCE_FILES:
        path = directory / filename
        try:
            st = path.stat()
            stamps[filename] = [int(st.st_size), int(st.st_mtime_ns)]
        except OSError:
            stamps[filename] = None
    return stamps


def _touch_lru(path: Path) -> None:
    try:
        os.utime(path, None)
    except OSError:
        pass


def enforce_cache_budget(data_dir: Path, *, max_bytes: int = DEFAULT_MAX_CACHE_BYTES, keep: Path | None = None) -> int:
    """按最后修改/访问时间 LRU 淘汰超出总容量上限的旧单场读索引文件，返回删除文件数。"""
    cdir = cache_dir_for(data_dir)
    if not cdir.is_dir():
        return 0
    limit = max(0, int(max_bytes))
    keep_resolved = keep.resolve() if keep is not None else None
    entries: list[tuple[int, int, Path]] = []
    total = 0
    try:
        for child in cdir.iterdir():
            if not child.is_file() or child.suffix != ".rcache":
                continue
            try:
                st = child.stat()
            except OSError:
                continue
            total += st.st_size
            entries.append((st.st_mtime_ns, st.st_size, child))
    except OSError:
        return 0
    if total <= limit:
        return 0
    entries.sort(key=lambda item: (item[0], item[2].name))
    removed = 0
    for _mtime, size, path in entries:
        if total <= limit:
            break
        if keep_resolved is not None:
            try:
                if path.resolve() == keep_resolved:
                    continue
            except OSError:
                pass
        try:
            path.unlink(missing_ok=True)
            total -= size
            removed += 1
        except OSError:
            continue
    return removed


def load_sealed_cache(
    data_dir: Path,
    target_id: str,
    room_id: str,
    directory: Path,
) -> dict[str, Any] | None:
    """校验头文件指纹后加载紧凑二进制读索引；缺失、过期或损坏时静默返回 None 并清理坏档。"""
    path = cache_file_path(data_dir, target_id, room_id)
    if not path.is_file():
        return None
    expected_stamps = collect_source_stamps(directory)
    try:
        with path.open("rb") as fh:
            prefix = fh.read(_HEADER_STRUCT.size)
            if len(prefix) != _HEADER_STRUCT.size:
                raise ValueError("header truncated")
            magic, hdr_len, off_len, typ_len, seq_len, ts_len, body_len, body_crc = _HEADER_STRUCT.unpack(prefix)
            if magic != _MAGIC or hdr_len <= 0 or hdr_len > 256 * 1024:
                raise ValueError("magic or header length invalid")
            header = json.loads(fh.read(hdr_len).decode("utf-8"))
            if (
                not isinstance(header, dict)
                or header.get("schema_version") != CACHE_SCHEMA_VERSION
                or header.get("target_id") != target_id
                or header.get("room_id") != room_id
                or header.get("stamps") != expected_stamps
            ):
                return None

            if (off_len % 8) != 0 or (seq_len % 4) != 0 or (ts_len % 8) != 0:
                raise ValueError("array alignment invalid")
            n_rows = typ_len
            if off_len != n_rows * 8 or seq_len != n_rows * 4 or ts_len != n_rows * 8:
                raise ValueError("array count mismatch")

            off_bytes = fh.read(off_len)
            typ_bytes = fh.read(typ_len)
            seq_bytes = fh.read(seq_len)
            ts_bytes = fh.read(ts_len)
            comp_body = fh.read(body_len)
            if (
                len(off_bytes) != off_len
                or len(typ_bytes) != typ_len
                or len(seq_bytes) != seq_len
                or len(ts_bytes) != ts_len
                or len(comp_body) != body_len
            ):
                raise ValueError("payload truncated")
            if (zlib.crc32(comp_body) & 0xFFFFFFFF) != body_crc:
                raise ValueError("crc32 mismatch")
            body = json.loads(zlib.decompress(comp_body).decode("utf-8"))
            if not isinstance(body, dict):
                raise ValueError("body invalid")

            offsets = array("Q")
            offsets.frombytes(off_bytes)
            types = array("B")
            types.frombytes(typ_bytes)
            sequences = array("I")
            sequences.frombytes(seq_bytes)
            times = array("d")
            times.frombytes(ts_bytes)
    except (OSError, ValueError, zlib.error, UnicodeError):
        try:
            path.unlink(missing_ok=True)
        except OSError:
            pass
        return None

    _touch_lru(path)
    return {
        "stamps": expected_stamps,
        "offsets": offsets,
        "types": types,
        "sequences": sequences,
        "times": times,
        "body": body,
    }


def save_sealed_cache(
    data_dir: Path,
    target_id: str,
    room_id: str,
    directory: Path,
    *,
    offsets: array,
    types: array,
    sequences: array,
    times: array,
    body: dict[str, Any],
    max_bytes: int = DEFAULT_MAX_CACHE_BYTES,
) -> Path | None:
    """原子写出已封口单场紧凑读索引（无 fsync 阻塞，异常静默降级），并执行总容量 LRU 淘汰。"""
    if max_bytes <= 0:
        return None
    stamps = collect_source_stamps(directory)
    header_bytes = json.dumps(
        {
            "schema_version": CACHE_SCHEMA_VERSION,
            "target_id": target_id,
            "room_id": room_id,
            "stamps": stamps,
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    off_bytes = offsets.tobytes()
    typ_bytes = types.tobytes()
    seq_bytes = sequences.tobytes()
    ts_bytes = times.tobytes()
    raw_body = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    comp_body = zlib.compress(raw_body, level=1)
    body_crc = zlib.crc32(comp_body) & 0xFFFFFFFF
    prefix = _HEADER_STRUCT.pack(
        _MAGIC,
        len(header_bytes),
        len(off_bytes),
        len(typ_bytes),
        len(seq_bytes),
        len(ts_bytes),
        len(comp_body),
        body_crc,
    )

    final_path = cache_file_path(data_dir, target_id, room_id)
    tmp_path = final_path.with_name(f".{final_path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    try:
        with _CACHE_IO_LOCK:
            final_path.parent.mkdir(parents=True, exist_ok=True)
            with tmp_path.open("wb") as fh:
                fh.write(prefix)
                fh.write(header_bytes)
                fh.write(off_bytes)
                fh.write(typ_bytes)
                fh.write(seq_bytes)
                fh.write(ts_bytes)
                fh.write(comp_body)
            os.replace(tmp_path, final_path)
            enforce_cache_budget(data_dir, max_bytes=max_bytes, keep=final_path)
        return final_path
    except OSError as exc:
        logger.debug("写入封口按需读索引失败（已静默忽略）: %s", type(exc).__name__)
        try:
            tmp_path.unlink(missing_ok=True)
        except OSError:
            pass
        return None
