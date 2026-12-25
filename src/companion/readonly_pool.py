"""伴随读路径有界只读 SQLite 连接池（T149）：复用只读句柄并确保删库／重建前安全驱逐。"""

from __future__ import annotations

import atexit
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import threading
import time
from typing import Callable, Iterator


def _norm_key(path: Path | str) -> str:
    try:
        return str(Path(path).resolve())
    except OSError:
        return str(Path(path))


def _file_ino(path: Path) -> int:
    try:
        return path.stat().st_ino
    except OSError:
        return 0


class ReadOnlySQLitePool:
    """线程安全的有界只读 SQLite 连接池。

    - 单文件最多缓存 max_per_path 条空闲连接，全局最多 max_total 条；
    - 借出时可开启只读快照事务（BEGIN），归还时自动 ROLLBACK 释放 WAL 读锁；
    - 删除、封口退休或重建底层库前调用 evict_path()，同步关闭该路径全部空闲句柄并阻断在途句柄回池。
    """

    def __init__(
        self,
        *,
        max_per_path: int = 4,
        max_total: int = 24,
        idle_sec: float = 60.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._max_per_path = max(1, int(max_per_path))
        self._max_total = max(self._max_per_path, int(max_total))
        self._idle_sec = max(1.0, float(idle_sec))
        self._monotonic = monotonic
        self._lock = threading.Lock()
        # key: (norm_path, kind) -> list[(conn, last_used_mono, inode)]
        self._idle: dict[tuple[str, str], list[tuple[sqlite3.Connection, float, int]]] = {}
        self._evict_epoch: dict[str, int] = {}
        self._total_idle = 0

    @staticmethod
    def _close_quietly(conns: list[sqlite3.Connection]) -> None:
        for conn in conns:
            try:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
            except Exception:
                pass
            try:
                conn.close()
            except Exception:
                pass

    def _prune_expired_locked(self, now: float) -> list[sqlite3.Connection]:
        to_close: list[sqlite3.Connection] = []
        cutoff = now - self._idle_sec
        for bucket_key in list(self._idle):
            bucket = self._idle[bucket_key]
            keep: list[tuple[sqlite3.Connection, float, int]] = []
            for item in bucket:
                if item[1] <= cutoff:
                    to_close.append(item[0])
                    self._total_idle -= 1
                else:
                    keep.append(item)
            if keep:
                self._idle[bucket_key] = keep
            else:
                self._idle.pop(bucket_key, None)
        return to_close

    def _evict_oldest_locked(self) -> list[sqlite3.Connection]:
        to_close: list[sqlite3.Connection] = []
        while self._total_idle > self._max_total and self._idle:
            oldest_key = None
            oldest_idx = 0
            oldest_ts = float("inf")
            for bkey, bucket in self._idle.items():
                for idx, item in enumerate(bucket):
                    if item[1] < oldest_ts:
                        oldest_ts = item[1]
                        oldest_key = bkey
                        oldest_idx = idx
            if oldest_key is None:
                break
            bucket = self._idle[oldest_key]
            conn, _, _ = bucket.pop(oldest_idx)
            self._total_idle -= 1
            if not bucket:
                self._idle.pop(oldest_key, None)
            to_close.append(conn)
        return to_close

    @contextmanager
    def acquire(
        self,
        path: Path,
        *,
        kind: str,
        opener: Callable[[Path], sqlite3.Connection],
        begin_read: bool = True,
    ) -> Iterator[sqlite3.Connection]:
        p = Path(path)
        norm = _norm_key(p)
        bkey = (norm, kind)
        current_ino = _file_ino(p)
        now = self._monotonic()
        conn: sqlite3.Connection | None = None
        stale_to_close: list[sqlite3.Connection] = []

        with self._lock:
            stale_to_close.extend(self._prune_expired_locked(now))
            epoch = self._evict_epoch.get(norm, 0)
            bucket = self._idle.get(bkey)
            while bucket:
                cand, _, cand_ino = bucket.pop()
                self._total_idle -= 1
                if not bucket:
                    self._idle.pop(bkey, None)
                if current_ino and cand_ino and cand_ino != current_ino:
                    stale_to_close.append(cand)
                    continue
                conn = cand
                break

        if stale_to_close:
            self._close_quietly(stale_to_close)

        if conn is None:
            conn = opener(p)

        healthy = True
        try:
            if begin_read:
                conn.execute("BEGIN")
            yield conn
        except sqlite3.Error:
            healthy = False
            raise
        finally:
            if healthy:
                try:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                except sqlite3.Error:
                    healthy = False
            discard: list[sqlite3.Connection] = []
            if healthy:
                return_now = self._monotonic()
                with self._lock:
                    if self._evict_epoch.get(norm, 0) != epoch:
                        discard.append(conn)
                    else:
                        bucket = self._idle.setdefault(bkey, [])
                        if len(bucket) >= self._max_per_path:
                            discard.append(conn)
                        else:
                            bucket.append((conn, return_now, current_ino))
                            self._total_idle += 1
                            discard.extend(self._evict_oldest_locked())
            else:
                discard.append(conn)
            if discard:
                self._close_quietly(discard)

    def evict_path(self, path: Path | str) -> int:
        """同步关闭指定路径下的全部空闲只读连接，并使在途连接归还后自动关闭（防 Windows WinError 32）。"""
        norm = _norm_key(path)
        to_close: list[sqlite3.Connection] = []
        with self._lock:
            self._evict_epoch[norm] = self._evict_epoch.get(norm, 0) + 1
            if len(self._evict_epoch) > 512:
                # 仅防无限增长，保留活跃路径计数
                for old_k in list(self._evict_epoch)[:256]:
                    if old_k != norm:
                        self._evict_epoch.pop(old_k, None)
            for bkey in [k for k in self._idle if k[0] == norm]:
                bucket = self._idle.pop(bkey)
                self._total_idle -= len(bucket)
                to_close.extend(item[0] for item in bucket)
        self._close_quietly(to_close)
        return len(to_close)

    def prune_idle(self) -> int:
        now = self._monotonic()
        with self._lock:
            to_close = self._prune_expired_locked(now)
        self._close_quietly(to_close)
        return len(to_close)

    def evict_all(self) -> int:
        to_close: list[sqlite3.Connection] = []
        with self._lock:
            for bkey in list(self._idle):
                bucket = self._idle.pop(bkey)
                self._total_idle -= len(bucket)
                to_close.extend(item[0] for item in bucket)
            for k in list(self._evict_epoch):
                self._evict_epoch[k] += 1
        self._close_quietly(to_close)
        return len(to_close)

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {"idle_connections": self._total_idle, "buckets": len(self._idle)}


SHARED_READONLY_POOL = ReadOnlySQLitePool()
atexit.register(SHARED_READONLY_POOL.evict_all)
