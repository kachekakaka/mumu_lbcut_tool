"""最小调度持久化：SQLite 事务、活跃任务/实例唯一约束、幂等事件、任务结果规则和人工命令。"""
from contextlib import contextmanager
import json
import logging
from pathlib import Path
import re
import sqlite3
import threading
import time
import uuid
import weakref

from src.companion.config import (
    CONFIG_FILENAME,
    CompanionConfig,
    CompanionItems,
    load_companion_config,
    prune_target_companion_items,
    set_target_companion_items,
)
from src.mvp.room_resolver import ResolvedRoom
from src.worker.room_locator import valid_identity_id
from . import baidu_ledger, session_ledger
from . import recording_archive
from . import recording_tail, quality_decisions
from .emulator_config import (
    _UNSET,
    load_emulator_config,
    normalize_capture_bitrate,
    prune_target_capture_settings,
    set_target_capture_settings,
    validate_capture_fps,
    validate_capture_resolution,
)


logger = logging.getLogger(__name__)


def identity_admission(target, now, freshness_sec=60):
    """准入只用同一次最近观测；不改变在播与场次事实。"""
    if target['observed_status'] != 'live':
        return 'prelaunch_not_confirmed_live'
    if not valid_identity_id(target['room_id']) or not valid_identity_id(target['anchor_uid']):
        return 'target_identity_incomplete'
    if now - target['observed_at'] > freshness_sec:
        return 'target_identity_stale'
    return None

ACTIVE = ("pending", "starting", "running", "stopping", "needs_reconcile")
NEEDS_FIX = "needs_fix: "          # 目标无效，直到显式 record 查询确认 LIVE 后解除
RETRY_BASE_SEC, RETRY_MAX_SEC = 5, 300
BOOT_RETRY_BASE_SEC, BOOT_RETRY_MAX_SEC = 30, 300
SCHEMA_VERSION = 13
INSTANCE_FAULT_REASONS = (
    "launch_failed",
    "device_offline",
    "instance_reboot_failed",
    "recovery_failed_after_instance_reboot",
)
BOOTABLE_OFFLINE_REASONS = (
    "android_not_started",
    "idle_shutdown",
    *INSTANCE_FAULT_REASONS,
)
# 这些停止原因已由目标状态或调度控制决定后续（移除、下播、换场、停服、让位、抢占、换绑、关闭模拟器），无需失败退避。
SETTLED_STOPS = (
    "target_removed", "anchor_offline", "live_session_changed", "scheduler_shutdown",
    "test_yielded", "preempted", "rebind_switch", "simulator_disabled",
)
# 这些停录原因代表整场结束或停播终态，排队任务取消后须直接以此原因推进场次台账收口（T163）。
SESSION_TERMINAL_STOPS = (
    "anchor_offline", "live_session_changed", "test_yielded", "target_removed", "manual_stop",
)
SCHEMA = """
CREATE TABLE IF NOT EXISTS targets (
 id TEXT PRIMARY KEY, raw TEXT UNIQUE NOT NULL, canonical TEXT UNIQUE NOT NULL,
 enabled INTEGER NOT NULL DEFAULT 1, auto_record INTEGER NOT NULL DEFAULT 1,
 simulator_enabled INTEGER NOT NULL DEFAULT 1 CHECK(simulator_enabled IN (0,1)),
 priority INTEGER NOT NULL DEFAULT 2 CHECK(priority IN (0,1,2)),
 bound_vmindex INTEGER CHECK(bound_vmindex IS NULL OR bound_vmindex>=0),
 allow_unconfirmed INTEGER NOT NULL DEFAULT 0, record_session_key TEXT,
 control_revision INTEGER NOT NULL DEFAULT 0, latest_observation_seq INTEGER NOT NULL DEFAULT 0,
 applied_observation_seq INTEGER NOT NULL DEFAULT 0,
 trusted_status TEXT NOT NULL DEFAULT 'unknown', observed_status TEXT NOT NULL DEFAULT 'unknown',
 observed_at REAL NOT NULL DEFAULT 0, confirmed_at REAL NOT NULL DEFAULT 0,
 room_id TEXT, anchor_uid TEXT, nickname TEXT, session_key TEXT,
 ended_count INTEGER NOT NULL DEFAULT 0, ended_since REAL NOT NULL DEFAULT 0,
 suppressed_session TEXT, attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0,
 note TEXT, created_at REAL NOT NULL, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS target_nickname_owners (
 target_id TEXT PRIMARY KEY REFERENCES targets(id), anchor_uid TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS target_original_address ON targets(rtrim(raw,'/'));
CREATE TABLE IF NOT EXISTS instances (
 vmindex INTEGER PRIMARY KEY, name TEXT NOT NULL DEFAULT '', status TEXT NOT NULL DEFAULT 'idle',
 enabled INTEGER NOT NULL DEFAULT 0, douyin_logged_in INTEGER NOT NULL DEFAULT 0 CHECK(douyin_logged_in IN (0,1)),
 login_expired_at REAL, login_expired_reason TEXT,
 job_id TEXT, reason TEXT,
 boot_attempts INTEGER NOT NULL DEFAULT 0, boot_retry_at REAL NOT NULL DEFAULT 0, updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
 id TEXT PRIMARY KEY, target_id TEXT NOT NULL REFERENCES targets(id), session_key TEXT NOT NULL,
 room_id TEXT, status TEXT NOT NULL, vmindex INTEGER, pid INTEGER, process_created REAL,
 command_json TEXT, event_log_path TEXT, created_at REAL NOT NULL, started_at REAL, ended_at REAL,
 stop_reason TEXT, error_reason TEXT, exit_code INTEGER, heartbeat_json TEXT,
 collection_complete INTEGER NOT NULL DEFAULT 0, reconcile_requested INTEGER NOT NULL DEFAULT 0,
 old_worker_deadline REAL, worker_reason TEXT, worker_run_id TEXT, launch_intent_at REAL, recording_root TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_target ON jobs(target_id)
 WHERE status IN ('pending','starting','running','stopping','needs_reconcile');
CREATE UNIQUE INDEX IF NOT EXISTS one_active_vm ON jobs(vmindex)
 WHERE vmindex IS NOT NULL AND status IN ('starting','running','stopping','needs_reconcile');
CREATE TABLE IF NOT EXISTS events (
 seq INTEGER PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id),
 event_id TEXT NOT NULL, kind TEXT NOT NULL,
 payload TEXT NOT NULL, received_at REAL NOT NULL,
 UNIQUE(job_id, event_id)
);
CREATE TABLE IF NOT EXISTS segments (
 job_id TEXT NOT NULL REFERENCES jobs(id), segment_index INTEGER NOT NULL,
 started INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'started',
 raw_path TEXT, file_path TEXT, duration_sec REAL, file_size_mb REAL,
 is_final INTEGER NOT NULL DEFAULT 0, reason TEXT, risk_json TEXT,
 created_at REAL NOT NULL, started_at REAL, ended_at REAL, updated_at REAL NOT NULL,
 session_index INTEGER, volume_index INTEGER, terminal_path TEXT, archive_path TEXT, archive_identity TEXT, archive_state TEXT,
 PRIMARY KEY(job_id, segment_index)
);
CREATE TABLE IF NOT EXISTS commands (
 id TEXT PRIMARY KEY, request_id TEXT UNIQUE NOT NULL, kind TEXT NOT NULL, subject TEXT NOT NULL,
 payload_json TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending', result_json TEXT,
 error_code TEXT, message TEXT, created_at REAL NOT NULL, started_at REAL, finished_at REAL
);
CREATE INDEX IF NOT EXISTS jobs_query ON jobs(status,target_id,created_at,id);
CREATE INDEX IF NOT EXISTS jobs_status_created ON jobs(status,created_at);
CREATE INDEX IF NOT EXISTS jobs_created_id ON jobs(created_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS jobs_reconcile_pending ON jobs(id) WHERE reconcile_requested=1;
CREATE INDEX IF NOT EXISTS jobs_target_room ON jobs(target_id,room_id);
CREATE INDEX IF NOT EXISTS targets_enabled ON targets(id) WHERE enabled=1;
CREATE INDEX IF NOT EXISTS targets_bound_enabled ON targets(bound_vmindex) WHERE enabled=1 AND bound_vmindex IS NOT NULL;
CREATE INDEX IF NOT EXISTS instances_login_expired ON instances(login_expired_at) WHERE login_expired_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS segments_time ON segments(COALESCE(started_at,created_at),job_id,segment_index);
CREATE INDEX IF NOT EXISTS segments_updated ON segments(updated_at);
CREATE INDEX IF NOT EXISTS segments_status_ended ON segments(status,ended_at);
CREATE INDEX IF NOT EXISTS events_job ON events(job_id,kind,received_at);
CREATE INDEX IF NOT EXISTS events_job_recent ON events(job_id,received_at DESC,seq DESC)
 WHERE kind<>'heartbeat' AND kind NOT LIKE 'segment_%';
CREATE INDEX IF NOT EXISTS events_clip ON events(job_id,kind,json_extract(payload,'$.segment_index'))
 WHERE kind='segment_started' OR kind='segment_handed_off' OR kind='segment_aborted' OR kind='segment_measured' OR kind='segment_tail_candidate';
CREATE INDEX IF NOT EXISTS commands_pending ON commands(status,created_at,id);
"""


class ControlError(ValueError):
    def __init__(self, code, message, status=409):
        super().__init__(message)
        self.code, self.status = code, status


def _exponential_backoff(attempts: int, base: float, cap: float, max_exp: int) -> float:
    return min(cap, base * 2 ** min(max(attempts - 1, 0), max_exp))


def retry_delay(attempts: int) -> float:
    """失败退避：5 秒起按次翻倍，最长 5 分钟，不限次数。"""
    return _exponential_backoff(attempts, RETRY_BASE_SEC, RETRY_MAX_SEC, 6)


def boot_retry_delay(attempts: int) -> float:
    """开机失败退避：30 秒起按次翻倍，最长 5 分钟，不限次数。"""
    return _exponential_backoff(attempts, BOOT_RETRY_BASE_SEC, BOOT_RETRY_MAX_SEC, 4)


def requested_total_duration(command_json: str | None) -> float:
    try:
        cmd = json.loads(command_json or "[]")
        return float(cmd[cmd.index("--total-duration") + 1])
    except (ValueError, IndexError, TypeError):
        return 0.0


def canonical_target(raw: str) -> str:
    raw = raw.strip()
    match = re.search(r"live\.douyin\.com/([\w.~-]+)", raw)
    return match.group(1) if match else raw.rstrip("/")


def validate_worker_event(job_id, event):
    if not isinstance(event, dict) or not isinstance(event.get("event"), str) or not event["event"]:
        raise ValueError("Worker 事件缺少类型")
    if not isinstance(event.get("event_id"), str) or not event["event_id"]:
        raise ValueError("Worker 事件缺少 event_id")
    if event.get("job_id") not in (None, "", job_id):
        raise ValueError("Worker 事件 job_id 不匹配")
    if event.get("run_id") is not None and not isinstance(event["run_id"], str):
        raise ValueError("Worker 运行标识无效")
    if "event_seq" in event and (
        event.get("job_id") != job_id or not isinstance(event.get("run_id"), str)
        or not event["run_id"] or type(event["event_seq"]) is not int or event["event_seq"] < 1
    ):
        raise ValueError("Worker 事件的运行归属或序号无效")
    if event["event"] in ("segment_started", "segment_finished", "segment_aborted", "segment_quality_warning", "segment_tail_candidate", "segment_measured", "segment_handed_off"):
        if type(event.get("segment_index")) is not int or not 0 < event["segment_index"] < 2**63:
            raise ValueError("Worker 事件切片编号无效")
        for key in ("file_path", "reason"):
            if event.get(key) is not None and not isinstance(event[key], str):
                raise ValueError(f"Worker 事件的 {key} 无效")
        for key in ("duration_sec", "file_size_mb"):
            if event.get(key) is not None and (type(event[key]) not in (int, float) or not abs(event[key]) < 2**63):
                raise ValueError(f"Worker 事件的 {key} 无效")
        proof = event.get('decoded_file')
        if event['event'] == 'segment_handed_off':
            proof = event.get("source_identity")
            if ("event_seq" not in event or type(event.get("generation_id")) is not int
                    or event["generation_id"] < 1 or not event.get("file_path")
                    or type(event.get("closed")) is not bool
                    or event.get("tail") is not None and not isinstance(event["tail"], dict)):
                raise ValueError("切片交接证据缺失")
        if proof is not None and (not isinstance(proof, (list, tuple)) or len(proof) != 4
                or any(type(item) is not int for item in proof) or proof[1] <= 0 or proof[2] <= 0):
            raise ValueError('切片解码文件标识无效')
        if event['event'] == 'segment_tail_candidate':
            if (not event.get('file_path') or type(event.get('generation_id')) is not int
                    or event['generation_id'] < 1 or not event.get('duration_sec')
                    or event['duration_sec'] <= 0 or event.get('file_size_mb') is None):
                raise ValueError('末片校验证据缺失')
            for key in ('last_media_at', 'last_media_mono', 'detected_at'):
                value = event.get(key)
                if value is not None and (type(value) not in (int, float) or not 0 < value < 2**63):
                    raise ValueError(f'末片时间证据 {key} 无效')
    if event["event"] in ("worker_stopped", "worker_failed"):
        code = event.get("exit_code")
        if code is not None and (type(code) is not int or not -(2**63) <= code < 2**63):
            raise ValueError("Worker 退出码无效")
        if event.get("reason") is not None and not isinstance(event["reason"], str):
            raise ValueError("Worker 停止原因无效")


class _ThreadReader:
    """线程私有只读连接包装：退出线程 GC 自动释放，Store.close() 可跨线程安全关闭。"""

    def __init__(self, conn: sqlite3.Connection):
        self.conn: sqlite3.Connection | None = conn
        self.lock = threading.RLock()

    def close(self) -> None:
        with self.lock:
            conn = self.conn
            self.conn = None
            if conn is not None:
                try:
                    conn.close()
                except sqlite3.Error:
                    pass

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass


class Store:
    def __init__(self, path: Path):
        self.path = Path(path).resolve()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._tx_local = threading.local()
        self._wake_lock = threading.Lock()
        self._wake_listeners = []
        self._companion_config_listeners = []
        self._blocked_until = {}
        self._readers_local = threading.local()
        self._readers_lock = threading.Lock()
        self._readers_all: weakref.WeakSet[_ThreadReader] = weakref.WeakSet()
        self._closed = False
        self._merge_grace_cache: tuple[tuple[int, int, int] | None, int] | None = None
        self.db = sqlite3.connect(self.path, timeout=5, isolation_level=None, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys=ON")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.execute("PRAGMA cache_size=-16384")
        tables = {r[0] for r in self.db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        version = self.db.execute("PRAGMA user_version").fetchone()[0]
        if tables and version != SCHEMA_VERSION:
            self.db.close()
            raise ValueError("数据库不是当前调度器格式；拒绝覆盖或自动迁移，请使用新的独立数据目录")
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA wal_autocheckpoint=2000")
        self.db.execute("PRAGMA synchronous=FULL")
        from .segment_upload_store import SCHEMA as DELIVERY_SCHEMA
        from .segment_checks import SCHEMA as CHECK_SCHEMA
        from .instance_priority import SCHEMA as PRIORITY_SCHEMA
        from src.companion.manager import SCHEMA as COMPANION_SCHEMA
        from src.origin_stream.segments import SCHEMA as ORIGIN_SCHEMA
        from src.origin_stream.volumes import SCHEMA as VOLUME_SCHEMA
        from .simulator_volumes import SCHEMA as SIM_VOLUME_SCHEMA
        from .room_scanner import OriginCache
        self.origin_cache = OriginCache()
        self.recording_root = self.path.parent.parent / "recordings"
        self.is_shutting_down = lambda _vm: False
        self.bypass_only = False
        self.db.executescript(
            SCHEMA + session_ledger.SCHEMA + DELIVERY_SCHEMA + recording_archive.SCHEMA + recording_tail.SCHEMA + COMPANION_SCHEMA + CHECK_SCHEMA + PRIORITY_SCHEMA
            + ORIGIN_SCHEMA + VOLUME_SCHEMA + SIM_VOLUME_SCHEMA
        )
        self.db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

    def _after_commit(self, callback):
        hooks = getattr(self._tx_local, "after_commit", None)
        if hooks is not None:
            hooks.append(callback)
        else:
            callback()

    @contextmanager
    def transaction(self):
        post_commit = None
        with self._lock:
            nested = self.db.in_transaction
            savepoint = "s" + uuid.uuid4().hex
            self.db.execute("SAVEPOINT " + savepoint if nested else "BEGIN IMMEDIATE")
            self._tx_local.depth = getattr(self._tx_local, "depth", 0) + 1
            if not nested:
                self._tx_local.after_commit = []
            saved_hooks = len(self._tx_local.after_commit) if getattr(self._tx_local, "after_commit", None) is not None else 0
            try:
                yield self.db
                if nested:
                    self.db.execute("RELEASE " + savepoint)
                else:
                    self.db.commit()
                    post_commit = self._tx_local.after_commit
            except BaseException:
                if nested:
                    self.db.execute("ROLLBACK TO " + savepoint)
                    self.db.execute("RELEASE " + savepoint)
                    if getattr(self._tx_local, "after_commit", None) is not None:
                        del self._tx_local.after_commit[saved_hooks:]
                else:
                    self.db.rollback()
                raise
            finally:
                self._tx_local.depth = max(0, getattr(self._tx_local, "depth", 1) - 1)
                if not nested:
                    self._tx_local.after_commit = None
        if post_commit:
            for callback in post_commit:
                callback()

    def _open_reader(self) -> _ThreadReader:
        if self._closed:
            raise sqlite3.ProgrammingError("数据库连接已关闭")
        # 每线程独享自己的 _ThreadReader，开启 check_same_thread=False 以便 Store.close() 跨线程安全关闭并截断 WAL。
        db = sqlite3.connect(
            self.path.as_uri() + "?mode=ro",
            uri=True,
            isolation_level=None,
            check_same_thread=False,
        )
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-4096")
        db.execute("PRAGMA busy_timeout=5000")
        holder = _ThreadReader(db)
        with self._readers_lock:
            if self._closed:
                holder.close()
                raise sqlite3.ProgrammingError("数据库连接已关闭")
            self._readers_all.add(holder)
        self._readers_local.holder = holder
        return holder

    def _get_reader(self) -> _ThreadReader:
        if self._closed:
            raise sqlite3.ProgrammingError("数据库连接已关闭")
        holder = getattr(self._readers_local, "holder", None)
        if holder is not None and holder.conn is not None:
            return holder
        return self._open_reader()

    @contextmanager
    def read_snapshot(self):
        holder = self._get_reader()
        with holder.lock:
            try:
                db = holder.conn
                if db is None:
                    raise sqlite3.ProgrammingError("只读连接已失效")
                if db.in_transaction:
                    yield db
                    return
                db.execute("BEGIN")
            except sqlite3.Error:
                holder.close()
                self._readers_local.holder = None
                holder = self._open_reader()
                with holder.lock:
                    db = holder.conn
                    db.execute("BEGIN")
                    try:
                        yield db
                    finally:
                        if holder.conn is not None and holder.conn.in_transaction:
                            try:
                                holder.conn.execute("ROLLBACK")
                            except sqlite3.Error:
                                pass
                return
            try:
                yield db
            finally:
                if holder.conn is not None:
                    try:
                        if holder.conn.in_transaction:
                            holder.conn.execute("ROLLBACK")
                    except sqlite3.Error:
                        holder.close()
                        if getattr(self._readers_local, "holder", None) is holder:
                            self._readers_local.holder = None

    def add_wake_listener(self, callback):
        with self._wake_lock:
            if callback not in self._wake_listeners:
                self._wake_listeners.append(callback)

    def remove_wake_listener(self, callback):
        with self._wake_lock:
            if callback in self._wake_listeners:
                self._wake_listeners.remove(callback)

    def _fire_wake(self):
        with self._wake_lock:
            listeners = tuple(self._wake_listeners)
        for callback in listeners:
            try:
                callback()
            except Exception:
                logger.debug("后台唤醒回调执行失败", exc_info=True)

    def notify_wake(self):
        # 在事务内调用时推迟到最外层事务提交后执行，避免只读连接抢先读到未提交的旧快照并白等空闲周期。
        hooks = getattr(self._tx_local, "after_commit", None)
        if hooks is not None:
            if self._fire_wake not in hooks:
                hooks.append(self._fire_wake)
            return
        self._fire_wake()

    def add_companion_config_listener(self, callback):
        with self._wake_lock:
            if callback not in self._companion_config_listeners:
                self._companion_config_listeners.append(callback)

    def remove_companion_config_listener(self, callback):
        with self._wake_lock:
            if callback in self._companion_config_listeners:
                self._companion_config_listeners.remove(callback)

    def _fire_companion_config_changed(self):
        with self._wake_lock:
            listeners = tuple(self._companion_config_listeners)
        for callback in listeners:
            try:
                callback()
            except Exception:
                logger.debug("伴随配置变更回调执行失败", exc_info=True)

    def notify_companion_config_changed(self):
        hooks = getattr(self._tx_local, "after_commit", None)
        if hooks is not None:
            if self._fire_companion_config_changed not in hooks:
                hooks.append(self._fire_companion_config_changed)
            return
        self._fire_companion_config_changed()

    def close(self):
        with self._readers_lock:
            self._closed = True
            holders = list(self._readers_all)
            self._readers_all.clear()
        self._readers_local.holder = None
        for holder in holders:
            holder.close()
        with self._lock:
            try:
                self.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            self.db.close()

    def rows(self, sql: str, params=()) -> list[dict]:
        if getattr(self._tx_local, "depth", 0) > 0:
            with self._lock:
                return [dict(r) for r in self.db.execute(sql, params)]
        with self.read_snapshot() as db:
            return [dict(r) for r in db.execute(sql, params)]

    def row(self, sql: str, params=()) -> dict | None:
        rows = self.rows(sql, params)
        return rows[0] if rows else None

    def merge_grace_sec(self) -> int:
        cfg_path = self.path.parent / CONFIG_FILENAME
        default_val = CompanionConfig().merge_grace_sec
        try:
            st = cfg_path.stat()
            stamp: tuple[int, int, int] | None = (st.st_ino, st.st_mtime_ns, st.st_size)
        except FileNotFoundError:
            stamp = None
        except OSError:
            # 瞬时磁盘/权限抖动返回默认值但不写缓存，避免永久误缓存默认值。
            return default_val
        cached = self._merge_grace_cache
        if cached is not None and cached[0] == stamp:
            return cached[1]
        if stamp is None:
            self._merge_grace_cache = (None, default_val)
            return default_val
        try:
            text = cfg_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            self._merge_grace_cache = (None, default_val)
            return default_val
        except OSError:
            return default_val
        try:
            raw = json.loads(text)
            if not isinstance(raw, dict):
                value = default_val
            else:
                defaults = CompanionConfig()
                value = CompanionConfig(
                    thousand_interval_sec=raw.get("thousand_interval_sec", defaults.thousand_interval_sec),
                    audience34_interval_sec=raw.get("audience34_interval_sec", defaults.audience34_interval_sec),
                    http_min_interval_sec=raw.get("http_min_interval_sec", defaults.http_min_interval_sec),
                    merge_grace_sec=raw.get("merge_grace_sec", defaults.merge_grace_sec),
                ).validate().merge_grace_sec
        except ValueError:
            value = default_val
        self._merge_grace_cache = (stamp, value)
        return value

    def posting_preview(self, target_id):
        with self.read_snapshot() as db:
            return self._posting_preview(db, target_id)

    @staticmethod
    def _posting_preview(db, target_id):
        target = db.execute("""SELECT t.id AS target_id,t.session_key,i.anchor_uid,i.room_id
            FROM targets t LEFT JOIN target_session_identity i ON i.target_id=t.id
            WHERE t.id=? AND t.enabled=1""", (target_id,)).fetchone()
        if not target:
            raise ControlError("target_not_found", "找不到启用的主播", 404)
        order = session_ledger.prior_order(db, target)
        count = db.execute("""SELECT COUNT(*) FROM segments s JOIN jobs j ON j.id=s.job_id
            WHERE j.target_id=? AND j.session_key=? AND s.started=1""", (target_id, target["session_key"])).fetchone()[0]
        origin_count = db.execute("""SELECT COUNT(*) FROM origin_stream_volumes
            WHERE target_id=? AND session_key=? AND state='published'""", (target_id, target["session_key"])).fetchone()[0]
        return dict(session_key=target["session_key"], frozen=bool(order), clip_count=count,
                    origin_volume_count=origin_count,
                    cancelled=bool(order and order["stopped"] and not order["sent"]))

    def save_posting_settings(self, target_id, enabled, binding=None, *, now=None, preview=None):
        media_source = None
        if binding is not None:
            media_source = binding.get("media_source") or "simulator"
            if media_source not in ("simulator", "origin_stream", "both"):
                raise ControlError("invalid_parameters", "投稿视频源仅支持 simulator、origin_stream 或 both", 422)
            binding = {**binding, "media_source": media_source}
        with self.transaction() as db:
            current = self._posting_preview(db, target_id)
            if preview is not None and preview != current:
                raise ControlError("posting_preview_changed", "场次、片单或冻结状态已变化，请刷新后重新确认")
            key = target_id, current["session_key"]
            if key[1]:
                session_ledger.invalidate_check(db, key)
            for item in db.execute("""SELECT target_id,session_key FROM recording_sessions WHERE target_id=?
                    AND session_key IS NOT ? AND arrangement_id IS NULL AND status IN ('review','checking','only_record')""",key):
                session_ledger.invalidate_check(db,tuple(item))
            existing_row = db.execute("SELECT media_source FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
            effective_source = media_source or (existing_row["media_source"] if existing_row else "simulator")
            db.execute("""INSERT INTO posting_settings(target_id,enabled,media_source,binding) VALUES(?,?,?,?)
                ON CONFLICT(target_id) DO UPDATE SET enabled=excluded.enabled,
                media_source=excluded.media_source,
                binding=COALESCE(excluded.binding,posting_settings.binding)""",
                       (target_id, int(enabled), effective_source, json.dumps(binding) if binding else None))
            if not enabled:
                from . import simulator_volumes
                db.execute("""UPDATE deliveries SET stopped=1,problem='原单已取消，未发出，请人工核对',
                    problem_code='posting_stopped' WHERE auto_target=? AND sent=0 AND task_id IS NULL""", (target_id,))
                # 若某场仍待模拟器收尾合卷，保留合场静默期与合卷流程，仅置 stopped=1/binding=NULL，合卷结束后再落 only_record。
                for sess_row in list(db.execute(
                    "SELECT target_id, session_key, status FROM recording_sessions WHERE target_id=? AND status='waiting_merge' AND arrangement_id IS NULL",
                    (target_id,),
                )):
                    skey = (sess_row["target_id"], sess_row["session_key"])
                    if simulator_volumes.has_pending_work(db, skey):
                        db.execute("UPDATE recording_sessions SET stopped=1, binding=NULL WHERE target_id=? AND session_key=?", skey)
                    else:
                        db.execute("DELETE FROM session_merge_windows WHERE target_id=? AND session_key=?", skey)
                        db.execute("UPDATE recording_sessions SET stopped=1, binding=NULL, status='only_record' WHERE target_id=? AND session_key=?", skey)
                db.execute("""UPDATE recording_sessions SET stopped=1,
                    binding=CASE WHEN status IN ('merging','waiting_merge') THEN NULL ELSE binding END,
                    status=CASE WHEN status IN ('checking','pending') AND arrangement_id IS NULL
                        THEN 'only_record' ELSE status END
                    WHERE target_id=? AND status NOT IN ('delivered','only_record')""", (target_id,))
                db.execute("""UPDATE recording_sessions SET status='review',problem='原单已取消，未发出，请人工核对'
                    WHERE arrangement_id IN (SELECT id FROM deliveries WHERE auto_target=? AND stopped=1 AND sent=0)""",
                    (target_id,))
            elif key[1] and not current["frozen"]:
                db.execute("""UPDATE recording_sessions SET stopped=0,
                    status=CASE WHEN status IN ('waiting_merge','merging') THEN status ELSE 'recording' END,
                    binding=CASE WHEN status IN ('waiting_merge','merging') THEN ? ELSE NULL END,
                    evidence=NULL,retry_at=0
                    WHERE target_id=? AND session_key=? AND arrangement_id IS NULL""",
                    (json.dumps(binding) if binding else None, *key))
                session_ledger.close_session(db, *key, now=now, merge_grace_sec=self.merge_grace_sec(),
                                             bypass_only=self.bypass_only)

    def add_target(self, raw: str, auto_record=True, allow_unconfirmed=False, now=None) -> str:
        with self.transaction() as db:
            key, _ = self._add_target(db, raw, auto_record, allow_unconfirmed, now, bypass_only=self.bypass_only)
            return key

    @staticmethod
    def _add_target(db, raw, auto_record, allow_unconfirmed, now, *, bypass_only=False):
        raw = raw.strip()
        if not raw:
            raise ValueError("监控目标不能为空")
        canonical = canonical_target(raw)
        now = time.time() if now is None else now
        base = raw.rstrip("/")
        old = db.execute("""SELECT * FROM targets WHERE canonical=? OR rtrim(raw,'/')=?
            ORDER BY (canonical=?) DESC LIMIT 1""", (canonical, base, canonical)).fetchone()
        visited = set()
        while old and (old["note"] or "").startswith("duplicate_of:"):
            visited.add(old["id"])
            owner = old["note"].removeprefix("duplicate_of:")
            old = db.execute("SELECT * FROM targets WHERE id=?", (owner,)).fetchone()
            if not old or owner in visited:
                raise ControlError("target_conflict", "重复主播的归属记录需要核对")
        if old:
            if old["enabled"]:
                return old["id"], "existing"
            db.execute("UPDATE targets SET enabled=1,auto_record=?,updated_at=?,control_revision=control_revision+1 WHERE id=?",
                       (int(auto_record), now, old["id"]))
            return old["id"], "restored"
        key = uuid.uuid4().hex
        sim_default = 0 if bypass_only else 1
        db.execute("INSERT INTO targets(id,raw,canonical,auto_record,simulator_enabled,allow_unconfirmed,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
                   (key, raw, canonical, int(auto_record), sim_default, int(allow_unconfirmed), now, now))
        if bypass_only:
            db.execute(
                "INSERT OR REPLACE INTO origin_stream_settings(target_id,enabled,min_tier,max_tier,updated_at) VALUES(?,1,5,5,?)",
                (key, now),
            )
        return key, "created"

    def begin_observation(self, target_id, now):
        with self.transaction() as db:
            db.execute("UPDATE targets SET latest_observation_seq=latest_observation_seq+1 WHERE id=?", (target_id,))
            t = dict(db.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone())
            return dict(target_id=target_id, seq=t["latest_observation_seq"], revision=t["control_revision"],
                        session_key=t["session_key"], observed_at=now)

    def apply_observation(self, meta, room, ended_interval_sec=10):
        with self.transaction() as db:
            t = db.execute("SELECT * FROM targets WHERE id=?", (meta["target_id"],)).fetchone()
            if not t or not t["enabled"] or t["control_revision"] != meta["revision"] or \
                    t["latest_observation_seq"] != meta["seq"] or t["applied_observation_seq"] >= meta["seq"]:
                return False
            db.execute("UPDATE targets SET applied_observation_seq=? WHERE id=?", (meta["seq"], t["id"]))
            self._observe(t["id"], room, meta["observed_at"], ended_interval_sec=ended_interval_sec)
            completed = time.time()
            recording_tail.observe(db, meta, room, completed, time.monotonic(), ended_interval_sec)
            from src.companion.rank_health import record_observation
            record_observation(db, meta, room, completed, ended_interval_sec)
            self.origin_cache.accept(db, t["id"], room, meta["observed_at"])
            return True

    def _observe(self, target_id: str, room: ResolvedRoom, now: float,
                ended_confirmations=2, ended_interval_sec=10.0):
        """未知保留可信状态；两次间隔达标的明确下播才改变可信状态。"""
        value = getattr(room.status, "value", room.status)
        value = value if value in ("live", "ended") else "unknown"
        should_wake = False
        with self.transaction() as db:
            t = db.execute("""SELECT t.*, n.anchor_uid AS nickname_owner_uid FROM targets t
                LEFT JOIN target_nickname_owners n ON n.target_id=t.id WHERE t.id=?""", (target_id,)).fetchone()
            if not t:
                return
            canonical = room.web_rid or t["canonical"]
            duplicate = db.execute("SELECT id FROM targets WHERE canonical=? AND id<>?", (canonical, target_id)).fetchone()
            if duplicate:
                session_ledger.close_session(db, target_id, t["session_key"], "target_removed", now=now,
                                             bypass_only=self.bypass_only)
                self.origin_cache.clear(target_id)
                db.execute("UPDATE targets SET enabled=0,record_session_key=NULL,note=?,updated_at=?,control_revision=control_revision+1 WHERE id=?", ("duplicate_of:" + duplicate[0], now, target_id))
                return
            db.execute("UPDATE targets SET observed_status=?,observed_at=?,canonical=?,updated_at=? WHERE id=?",
                       (value, now, canonical, now, target_id))
            if value == "unknown":
                db.execute("UPDATE targets SET ended_count=0,ended_since=0 WHERE id=?", (target_id,))
                return

            uid = room.anchor_uid if valid_identity_id(room.anchor_uid) else None
            nickname_uid = room.nickname_owner_uid or uid
            name = room.nickname.strip() if isinstance(room.nickname, str) else None
            owner_uid = t["nickname_owner_uid"]
            if owner_uid is None:
                # 先记住已知房主。最近在播观测的 UID 仍可被下一次查询清空或替换。
                owner_uid = t["anchor_uid"]
                if not valid_identity_id(owner_uid) and name:
                    owner_uid = nickname_uid
                if valid_identity_id(owner_uid):
                    db.execute("INSERT INTO target_nickname_owners(target_id,anchor_uid) VALUES(?,?)", (target_id, owner_uid))
            if name and valid_identity_id(nickname_uid) and nickname_uid == owner_uid and name != t["nickname"]:
                db.execute("UPDATE targets SET nickname=? WHERE id=?", (name, target_id))

            if value == "live":
                room_id = room.room_id if valid_identity_id(room.room_id) else None
                if not uid or not room_id:
                    db.execute("""UPDATE targets SET room_id=?,anchor_uid=?,ended_count=0,ended_since=0
                        WHERE id=?""", (room_id, uid, target_id))
                    return
                previous = db.execute("SELECT anchor_uid,room_id FROM target_session_identity WHERE target_id=?",
                                      (target_id,)).fetchone()
                identity = tuple(previous) if previous else (t["anchor_uid"], t["room_id"])
                new_session = not t["session_key"] or identity != (uid, room_id)
                session = t['session_key']
                if new_session:
                    if session and t['trusted_status'] == 'live':
                        db.execute("INSERT OR IGNORE INTO session_changes VALUES(?,?,?,?,?,?,?)",
                                   (target_id,session,*identity,uid,room_id,now))
                        db.execute("""UPDATE jobs SET stop_reason=COALESCE(stop_reason,'live_session_changed')
                            WHERE target_id=? AND session_key=? AND status IN
                            ('pending','starting','running','stopping','needs_reconcile','archive_failed')""",
                                   (target_id, session))
                        session_ledger.close_session(db, target_id, session, "live_session_changed",
                                                     now=now, merge_grace_sec=self.merge_grace_sec(),
                                                     bypass_only=self.bypass_only)
                    for waiting in db.execute(
                        "SELECT session_key FROM recording_sessions WHERE target_id=? AND status='waiting_merge' AND room_id<>?",
                        (target_id, room_id),
                    ).fetchall():
                        session_ledger.promote_merge_window(db, target_id, waiting["session_key"], now=now,
                                                            bypass_only=self.bypass_only)
                    reusable = db.execute("""SELECT session_key FROM recording_sessions
                        WHERE target_id=? AND room_id=? AND anchor_uid=?
                        ORDER BY started_at DESC, rowid DESC LIMIT 1""", (target_id, room_id, uid)).fetchone()
                    if reusable:
                        session = reusable["session_key"]
                    else:
                        session = 'room:' + room_id
                        if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
                            UNION ALL SELECT 1 FROM recording_sessions WHERE target_id=? AND session_key=? LIMIT 1""",
                                      (target_id, session, target_id, session)).fetchone():
                            session += ':' + uuid.uuid4().hex
                db.execute("INSERT OR REPLACE INTO target_session_identity VALUES(?,?,?)", (target_id, uid, room_id))
                db.execute("""UPDATE targets SET trusted_status='live',confirmed_at=?,room_id=?,anchor_uid=?,
                    session_key=?,ended_count=0,ended_since=0 WHERE id=?""",
                    (now, room_id, uid, session, target_id))
                if new_session:
                    db.execute("UPDATE targets SET record_session_key=NULL,suppressed_session=NULL,attempts=0,retry_at=0,control_revision=control_revision+1 WHERE id=?", (target_id,))
                    db.execute("DELETE FROM recording_blocks WHERE target_id=?", (target_id,))
                changed = new_session or t["trusted_status"] != "live"
                # 在身份已过期时启用开关，只存意图。下一次真实在播回包才可恢复旁路。
                missing = db.execute("""SELECT 1 FROM origin_stream_settings c
                    LEFT JOIN origin_stream_sessions o ON o.target_id=c.target_id AND o.session_key=?
                    LEFT JOIN recording_sessions s ON s.target_id=o.target_id AND s.session_key=o.session_key
                    WHERE c.target_id=? AND c.enabled=1 AND (o.target_id IS NULL OR (
                      o.state IN ('finalizing','finished') AND
                      ('stopped_by_user' IN (COALESCE(o.last_error_code,''), COALESCE(o.permanent_error_code,''))
                       OR s.close_reason='anchor_offline')))""",
                    (session, target_id)).fetchone()
                disk_stopped_waiting = db.execute("""SELECT 1 FROM origin_stream_sessions o
                    JOIN origin_stream_settings c ON c.target_id=o.target_id AND c.enabled=1
                    WHERE o.target_id=? AND o.session_key=? AND o.disk_stopped=1
                      AND o.state IN ('finalizing','finished')""",
                    (target_id, session)).fetchone()
                if changed or missing or not t["room_id"] or not t["anchor_uid"]:
                    self._accept_recording(db, target_id, now, observation=changed, origin_request=bool(missing))
                if changed or missing or disk_stopped_waiting:
                    should_wake = True
            else:
                count = t["ended_count"] + 1
                since = t["ended_since"] if t["ended_count"] else now
                db.execute("UPDATE targets SET ended_count=?,ended_since=? WHERE id=?", (count, since, target_id))
                if count >= ended_confirmations and now - since >= ended_interval_sec and t["trusted_status"] != "ended":
                    db.execute("""UPDATE targets SET trusted_status='ended',confirmed_at=?,
                        attempts=0,retry_at=0,control_revision=control_revision+1 WHERE id=?""", (now, target_id))
                    db.execute("DELETE FROM recording_blocks WHERE target_id=?", (target_id,))
                    session_ledger.close_session(db, target_id, t["session_key"], "anchor_offline",
                                                 now=now, merge_grace_sec=self.merge_grace_sec(),
                                                 bypass_only=self.bypass_only)
                    self.origin_cache.clear(target_id)
                    should_wake = True
        if should_wake:
            self.notify_wake()

    def _instance_busy_or_reconcile(self, db, row, *, allow_booting: bool = False) -> bool:
        if row["job_id"] or row["status"] == "reconcile":
            return True
        if not allow_booting and row["status"] == "booting":
            return True
        return bool(db.execute(
            "SELECT 1 FROM jobs WHERE vmindex=? AND status IN ('pending','starting','running','stopping','needs_reconcile')",
            (row["vmindex"],),
        ).fetchone())

    def sync_instances(self, slots, observed_at: float, preset: set[int] | None = None, *, clear_booting: bool = False, skip_vms=()):
        """按一次扫描结果同步全部探测实例，保留既有的启用配置，并清理已失联的未启用旧记录。

        传入 preset 时（仅启动时可选命令行预设），将预设列表启用并停用无占用的预设外实例；
        有任务占用、正在开机（除非 clear_booting=True）、正在闲时关机、待对账、或扫描开始后状态又被改写的实例保持原状态。
        """
        found = {slot.vmindex: slot for slot in slots}
        protected_vms = set(skip_vms)
        with self.transaction() as db:
            if preset is not None:
                for row in list(db.execute("SELECT * FROM instances")):
                    index = row["vmindex"]
                    if index in preset:
                        db.execute("""UPDATE instances SET enabled=1,
                            boot_attempts=CASE WHEN enabled=0 THEN 0 ELSE boot_attempts END,
                            boot_retry_at=CASE WHEN enabled=0 THEN 0 ELSE boot_retry_at END
                            WHERE vmindex=?""", (index,))
                    elif index not in protected_vms and not self._instance_busy_or_reconcile(db, row, allow_booting=clear_booting):
                        db.execute("UPDATE instances SET enabled=0 WHERE vmindex=?", (index,))

            for index in sorted(found):
                slot = found[index]
                observed = getattr(slot.status, "value", slot.status)
                status = "idle" if observed == "idle" else "offline"
                reason = None if status == "idle" else "android_not_started"
                name = slot.name or ""
                existing = db.execute("SELECT * FROM instances WHERE vmindex=?", (index,)).fetchone()
                if not existing:
                    db.execute(
                        "INSERT INTO instances(vmindex,name,status,enabled,reason,updated_at) VALUES(?,?,?,?,?,?)",
                        (index, name, status, 1 if (preset is not None and index in preset) else 0, reason, observed_at),
                    )
                    continue
                if index in protected_vms or existing["updated_at"] > observed_at or self._instance_busy_or_reconcile(db, existing, allow_booting=clear_booting):
                    continue
                is_idle = status == "idle"
                # 开机失败或原地重启失败冷却期保留既有原因与退避时间戳；
                # 若宿主机探测到实例已被手动开启（is_idle），仅对重启后仍连败的实例在冷却期内维持屏蔽，其余立清冷却。
                keep_fault_cooldown = (
                    existing["reason"] in ("launch_failed", "instance_reboot_failed")
                    and existing["boot_attempts"] > 0
                    and not is_idle
                ) or (
                    existing["reason"] == "recovery_failed_after_instance_reboot"
                    and existing["boot_attempts"] > 0
                    and existing["boot_retry_at"] > observed_at
                )
                keep_idle_shutdown = not is_idle and existing["reason"] == "idle_shutdown"
                if keep_fault_cooldown:
                    next_status = existing["status"] if existing["boot_retry_at"] > observed_at else status
                    next_reason = existing["reason"]
                    boot_attempts = existing["boot_attempts"]
                    boot_retry_at = existing["boot_retry_at"]
                else:
                    next_status = status
                    next_reason = "idle_shutdown" if keep_idle_shutdown else reason
                    boot_attempts = 0 if is_idle else existing["boot_attempts"]
                    boot_retry_at = 0 if is_idle else existing["boot_retry_at"]
                db.execute(
                    "UPDATE instances SET name=?,status=?,reason=?,boot_attempts=?,boot_retry_at=?,updated_at=? WHERE vmindex=?",
                    (name or existing["name"], next_status, next_reason, boot_attempts, boot_retry_at, observed_at, index),
                )

            if preset is not None:
                for index in sorted(preset):
                    if index in found:
                        continue
                    if not db.execute("SELECT 1 FROM instances WHERE vmindex=?", (index,)).fetchone():
                        db.execute(
                            "INSERT INTO instances(vmindex,name,status,enabled,reason,updated_at) VALUES(?,?,?,1,?,?)",
                            (index, "", "offline", "not_discovered", observed_at),
                        )

            for row in list(db.execute("SELECT * FROM instances")):
                index = row["vmindex"]
                if index in found or index in protected_vms or self._instance_busy_or_reconcile(db, row, allow_booting=clear_booting):
                    continue
                if not row["enabled"]:
                    db.execute("DELETE FROM instances WHERE vmindex=?", (index,))
                    continue
                if row["updated_at"] <= observed_at:
                    db.execute(
                        "UPDATE instances SET status='offline',reason='not_discovered',updated_at=? WHERE vmindex=?",
                        (observed_at, index),
                    )

    def claim_boot(self, now: float, *, unavailable=(), preferred_vms=()) -> int | None:
        """按优先级顺序认领 1 台未开机已启用实例进入 booting。"""
        if not preferred_vms:
            return None
        with self.transaction() as db:
            if db.execute("SELECT 1 FROM instances WHERE status='booting' LIMIT 1").fetchone():
                return None
            vmindex = None
            for candidate in preferred_vms:
                if candidate in unavailable:
                    continue
                placeholders = ",".join("?" for _ in BOOTABLE_OFFLINE_REASONS)
                slot = db.execute(
                    "SELECT vmindex FROM instances WHERE vmindex=? AND enabled=1 AND status='offline' "
                    f"AND job_id IS NULL AND boot_retry_at<=? AND reason IN ({placeholders})",
                    (candidate, now, *BOOTABLE_OFFLINE_REASONS),
                ).fetchone()
                if slot:
                    vmindex = int(slot["vmindex"])
                    break
            if vmindex is None:
                return None
            db.execute(
                "UPDATE instances SET status='booting',reason='booting',updated_at=? "
                "WHERE vmindex=? AND status='offline' AND job_id IS NULL",
                (now, vmindex),
            )
            return vmindex

    def finish_idle_shutdown(self, vmindex: int, now: float):
        """收尾一次闲时自动关机：确认离线后标记 offline/idle_shutdown 且清零开机冷却。"""
        with self.transaction() as db:
            db.execute(
                "UPDATE instances SET status='offline',reason='idle_shutdown',boot_attempts=0,boot_retry_at=0,updated_at=? "
                "WHERE vmindex=? AND status='idle' AND job_id IS NULL",
                (now, vmindex),
            )

    def finish_boot(self, vmindex: int, ok: bool, now: float, *, cancelled: bool = False):
        """收尾一次按需开机：成功进入空闲并清零冷却；失败回落 offline 并叠加退避冷却。"""
        with self.transaction() as db:
            slot = db.execute(
                "SELECT boot_attempts FROM instances WHERE vmindex=? AND status='booting' AND job_id IS NULL",
                (vmindex,),
            ).fetchone()
            if not slot:
                return
            if cancelled and not ok:
                db.execute("UPDATE instances SET status='offline',reason='boot_interrupted',updated_at=? WHERE vmindex=?",
                           (now, vmindex))
                return
            if ok:
                db.execute(
                    "UPDATE instances SET status='idle',reason=NULL,boot_attempts=0,boot_retry_at=0,updated_at=? "
                    "WHERE vmindex=? AND status='booting' AND job_id IS NULL",
                    (now, vmindex),
                )
                return
            attempts = int(slot["boot_attempts"]) + 1
            retry_at = now + boot_retry_delay(attempts)
            db.execute(
                "UPDATE instances SET status='offline',reason='launch_failed',boot_attempts=?,boot_retry_at=?,updated_at=? "
                "WHERE vmindex=? AND status='booting' AND job_id IS NULL",
                (attempts, retry_at, now, vmindex),
            )

    @staticmethod
    def _channel_flags(db, target_id: str, target_row=None) -> tuple[bool, bool, bool]:
        from src.origin_stream import ledger as origin
        t = target_row if target_row is not None else db.execute(
            "SELECT simulator_enabled FROM targets WHERE id=?", (target_id,),
        ).fetchone()
        if not t:
            return False, False, False
        sim_on = bool(t["simulator_enabled"])
        origin_on = origin.enabled(db, target_id)
        comp_on = bool(db.execute("SELECT 1 FROM companion_settings WHERE target_id=? AND enabled=1", (target_id,)).fetchone())
        return sim_on, origin_on, comp_on

    @classmethod
    def _has_any_channel(cls, db, target_id: str) -> bool:
        return any(cls._channel_flags(db, target_id))

    def _accept_recording(self, db, target_id, now, *, observation=False, origin_request=False):
        """在同一写事务内选择未冻结的本场。接受续录时即撤销上轮核对。"""
        t = db.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
        session = t["session_key"]
        from src.origin_stream import ledger as origin
        has_intent = t["suppressed_session"] != session and (t["auto_record"] or t["record_session_key"] == session)
        sim_on, origin_on, comp_on = self._channel_flags(db, target_id, t)
        effective_sim = sim_on and not self.bypass_only
        simulator = has_intent and effective_sim
        bypass = has_intent and (observation or origin_request) and origin_on
        any_channel = has_intent and (effective_sim or origin_on or comp_on)
        if (not t["enabled"] or not session or t["trusted_status"] != "live" or identity_admission(t, now)
                or not any_channel
                or db.execute("SELECT 1 FROM isolated_test WHERE ended IS NOT NULL").fetchone()
                or (t["note"] or "").startswith(NEEDS_FIX)):
            return None
        key = (target_id, session)
        original = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
        if original and (original["anchor_uid"], original["room_id"]) != (t["anchor_uid"], t["room_id"]):
            return None
        if original and original["arrangement_id"]:
            session_ledger.record_reopen(db, key, now)
            session = "room:" + t["room_id"] + ":" + uuid.uuid4().hex
            baidu_ledger.split(db, key, (target_id, session))
            db.execute("""UPDATE targets SET session_key=?,record_session_key=?,control_revision=control_revision+1
                WHERE id=?""", (session, session if any_channel else None, target_id))
        else:
            if t["record_session_key"] != session:
                db.execute("UPDATE targets SET record_session_key=?,updated_at=? WHERE id=?", (session, now, target_id))
            if observation or (simulator and not origin_request) or (
                    origin_request and original and original["close_reason"] == "anchor_offline"):
                session_ledger.reopen(db, key, now, scan=getattr(self, "scan_interval", 30))
        if bypass:
            current = db.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
            origin.opened(db, current, self.recording_root, now)
        return session if simulator else None

    def create_pending(self, target_id: str, now: float) -> str | None:
        with self.read_snapshot() as snapshot:
            expected = snapshot.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
            if not expected or not expected["session_key"] or not expected["simulator_enabled"]:
                return None
            revision = expected["control_revision"]
            cached = self._blocked_until.get(target_id)
            if cached and cached[0] == revision and now < cached[1]:
                return None
            previous = recording_archive.continuation_rows(snapshot, expected)
        block = recording_archive.continuation_problem(previous, expected)
        with self.transaction() as db:
            t = db.execute("SELECT * FROM targets WHERE id=?", (target_id,)).fetchone()
            if not t or not t["simulator_enabled"] or any(t[k] != expected[k] for k in ("control_revision","session_key","anchor_uid","room_id",
                    "trusted_status","enabled","auto_record","simulator_enabled","record_session_key","suppressed_session","retry_at")):
                return None
            old = db.execute("SELECT id FROM jobs WHERE target_id=? AND status IN ('pending','starting','running','stopping','needs_reconcile')", (target_id,)).fetchone()
            if old:
                return old[0]
            if recording_archive.continuation_rows(db, t) != previous:
                return None
            if block:
                db.execute("""INSERT INTO recording_blocks VALUES(?,?) ON CONFLICT(target_id)
                    DO UPDATE SET reason=excluded.reason WHERE reason<>excluded.reason""", (target_id, block))
                self._blocked_until[target_id] = (revision, now + 15)
                return None
            self._blocked_until.pop(target_id, None)
            session = self._accept_recording(db, target_id, now)
            if not session:
                return None
            db.execute("DELETE FROM recording_blocks WHERE target_id=?", (target_id,))
            key = uuid.uuid4().hex
            db.execute("UPDATE targets SET record_session_key=session_key,updated_at=?,control_revision=control_revision+1 WHERE id=? AND record_session_key IS NOT session_key", (now, target_id))
            db.execute("INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at) VALUES(?,?,?,?,'pending',?)",
                       (key, target_id, session, t["room_id"], now))
            db.execute("INSERT INTO job_control_versions SELECT ?,control_revision FROM targets WHERE id=?",
                       (key, target_id))
            return key

    def claim(self, job_id: str, vmindex: int, now: float) -> bool:
        with self.transaction() as db:
            job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            slot = db.execute("SELECT * FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
            if not job or job["status"] != "pending" or not slot or not slot["enabled"] or slot["status"] != "idle" or slot["job_id"]:
                return False
            db.execute("UPDATE instances SET status='busy',job_id=?,reason=NULL,updated_at=? WHERE vmindex=?", (job_id, now, vmindex))
            db.execute("DELETE FROM instance_demand WHERE job_id=?", (job_id,))
            db.execute("INSERT OR IGNORE INTO instance_waits(job_id,requested) VALUES(?,?)", (job_id,now))
            db.execute("UPDATE jobs SET status='starting',vmindex=?,error_reason=NULL WHERE id=?", (vmindex, job_id))
            return True

    def defer_start(self, job_id: str, now: float, reason: str):
        with self.transaction() as db:
            job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not job or job["status"] != "starting":
                return
            db.execute("UPDATE instances SET status='idle',job_id=NULL,reason=NULL WHERE job_id=?", (job_id,))
            db.execute("UPDATE jobs SET status='pending',vmindex=NULL,error_reason=? WHERE id=?", (reason, job_id))
            db.execute("UPDATE targets SET retry_at=? WHERE id=?", (now + 5, job["target_id"]))

    def mark_launched(self, job_id: str, handle, event_log_path: str, now: float):
        with self.transaction() as db:
            job = db.execute("SELECT target_id FROM jobs WHERE id=?", (job_id,)).fetchone()
            db.execute("""UPDATE jobs SET status='starting',pid=?,process_created=?,command_json=?,event_log_path=?,started_at=? WHERE id=?""",
                       (handle.proc.pid, handle.created_at, json.dumps(handle.command), event_log_path, now, job_id))
            db.execute("UPDATE launch_attempts SET pid=?,created=? WHERE job_id=? AND journal=?",
                       (handle.proc.pid, handle.created_at, job_id, event_log_path))

    def request_stop(self, job_id: str, reason: str, now: float | None = None):
        now_ts = time.time() if now is None else now
        with self.transaction() as db:
            job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not job or job["status"] not in ACTIVE:
                return
            if reason == "manual_stop":
                db.execute("""UPDATE targets SET suppressed_session=?,record_session_key=NULL,updated_at=?,
                    control_revision=control_revision+1 WHERE id=? AND session_key=?
                    AND (suppressed_session IS NOT session_key OR record_session_key IS NOT NULL)""",
                           (job["session_key"], now_ts, job["target_id"], job["session_key"]))
            if job["status"] == "needs_reconcile":
                if reason == "manual_stop":
                    session_ledger.close_session(db, job["target_id"], job["session_key"], reason,
                                                 now=now_ts, merge_grace_sec=self.merge_grace_sec(),
                                                 bypass_only=self.bypass_only)
                return
            if job["status"] == "pending":
                db.execute("DELETE FROM instance_demand WHERE job_id=?", (job_id,))
                db.execute("UPDATE jobs SET status='cancelled',stop_reason=?,ended_at=? WHERE id=?", (reason, now_ts, job_id))
                # T163：排队任务取消后立即推进场次收口判定（终态原因直接写入，其余原因仅在场次已有结束原因时重算）。
                close_reason = reason if reason in SESSION_TERMINAL_STOPS else None
                session_ledger.close_session(db, job["target_id"], job["session_key"], close_reason,
                                             now=now_ts, merge_grace_sec=self.merge_grace_sec(),
                                             bypass_only=self.bypass_only)
            else:
                db.execute("UPDATE jobs SET status='stopping',stop_reason=COALESCE(stop_reason,?) WHERE id=?", (reason, job_id))
                if reason == "manual_stop":
                    session_ledger.close_session(db, job["target_id"], job["session_key"], reason,
                                                 now=now_ts, merge_grace_sec=self.merge_grace_sec(),
                                                 bypass_only=self.bypass_only)

    def record_event(self, job_id: str, event: dict, now: float, *, replay=False):
        with self.transaction() as db:
            return self.record_event_in_tx(db, job_id, event, now, replay=replay)

    def record_event_in_tx(self, db, job_id: str, event: dict, now: float, *, replay=False):
        validate_worker_event(job_id, event)
        payload = json.dumps(event, sort_keys=True, ensure_ascii=False)
        event_id = event["event_id"]
        kind = event.get("event", "")
        stamp = event.get("timestamp")
        stamp = stamp if type(stamp) in (int, float) and abs(stamp) < 2**63 else now
        quality_issue = None
        if db.execute(
            "INSERT OR IGNORE INTO events(job_id,event_id,kind,payload,received_at) VALUES(?,?,?,?,?)",
            (job_id, event_id, kind, payload, now),
        ).rowcount == 0:
            return None
        if run_id := event.get("run_id"):
            row = db.execute("""UPDATE jobs SET worker_run_id=COALESCE(worker_run_id,?)
                WHERE id=? RETURNING worker_run_id""", (run_id, job_id)).fetchone()
            if row[0] != run_id:
                return None
        if kind in ("heartbeat", "room_identity_check", "worker_stopped"):
            old = json.loads(db.execute("SELECT heartbeat_json FROM jobs WHERE id=?", (job_id,)).fetchone()[0] or "{}")
            # 身份事件和终态可先于下一次心跳。仅合并任务快照，保留真实心跳时间。
            seq = event.get("event_seq", 0)
            last_seq = old.get("snapshot_seq", 0)
            numeric = [event.get(k) for k in ("elapsed_sec", "fps")]
            valid = all(v is None or (type(v) in (int, float) and 0 <= v < 2**63) for v in numeric)
            snapshot = dict(old)
            if kind == "heartbeat" and valid and stamp >= old.get("timestamp", 0):
                snapshot.update(event, timestamp=stamp)
                snapshot["window_check_pending"] = event.get("window_check_pending") is True
            for name in set(event) | set(old):
                if name.startswith(("room_identity_", "room_evidence_")) or name == "diagnostics":
                    source = event if seq >= last_seq and name in event else old
                    if name in source:
                        snapshot[name] = source[name]
            snapshot["snapshot_seq"] = max(seq, last_seq)
            if snapshot != old:
                db.execute("UPDATE jobs SET heartbeat_json=? WHERE id=?", (json.dumps(snapshot, ensure_ascii=False), job_id))
        if kind in ("segment_started", "segment_finished", "segment_aborted", "segment_quality_warning", "segment_tail_candidate", "segment_handed_off"):
            idx = int(event["segment_index"])
            old = db.execute("SELECT * FROM segments WHERE job_id=? AND segment_index=?", (job_id, idx)).fetchone()
            generation = event.get('generation_id')
            if generation is not None and old and old['started']:
                started = db.execute("""SELECT json_extract(payload,'$.generation_id') FROM events
                    WHERE job_id=? AND kind='segment_started' AND json_extract(payload,'$.segment_index')=?
                    AND json_extract(payload,'$.run_id') IS ? AND json_extract(payload,'$.file_path')=?
                    ORDER BY rowid LIMIT 1""", (job_id, idx, run_id, old['raw_path'])).fetchone()
                if (started and started[0] is not None and generation != started[0]
                        and kind != "segment_handed_off"):
                    return None
            db.execute("INSERT OR IGNORE INTO segments(job_id,segment_index,created_at,updated_at) VALUES(?,?,?,?)", (job_id, idx, stamp, stamp))
            db.execute("UPDATE segments SET updated_at=MAX(updated_at,?) WHERE job_id=? AND segment_index=?", (stamp, job_id, idx))
            if ('playback_started_at' in event and kind in ('segment_started','segment_finished','segment_tail_candidate','segment_aborted','segment_handed_off')
                    and (not old or not old['raw_path'] or old['raw_path'] == event.get('file_path'))):
                origin = event.get('playback_started_at')
                origin = origin if type(origin) in (int, float) and 0 < origin < 2**63 else None
                db.execute('INSERT INTO segment_playback VALUES(?,?,?) ON CONFLICT(job_id,segment_index) ' +
                           'DO UPDATE SET started_at=COALESCE(excluded.started_at,segment_playback.started_at)',
                           (job_id, idx, origin))
            if kind == "segment_handed_off" or (kind != "segment_quality_warning" and
                    db.execute("SELECT 1 FROM segment_checks WHERE job_id=? AND segment_index=?", (job_id, idx)).fetchone()):
                from .segment_checks import receive
                receive(db, job_id, idx, old, event, stamp)
            elif kind == "segment_started":
                db.execute("UPDATE segments SET started=1,raw_path=?,started_at=? WHERE job_id=? AND segment_index=? AND started=0", (event.get("file_path"), stamp, job_id, idx))
                if (old and not old["started"] and old["archive_state"] and old["terminal_path"]
                        and event.get("file_path") != old["terminal_path"]):
                    recording_archive.hold(db, job_id, idx, "同一切片的开始与终态路径不一致")
                if generation is not None and old and not old['started'] and old['risk_json']:
                    own = [r for r in json.loads(old['risk_json']) if r.get('generation_id') in (None, generation)]
                    db.execute("UPDATE segments SET risk_json=? WHERE job_id=? AND segment_index=?",
                               (json.dumps(own, ensure_ascii=False), job_id, idx))
                session_ledger.first_segment(db, job_id, stamp, now, replay)
                first = event.get("playback_started_at") or stamp
                if type(first) in (int,float) and 0 < first < 2**63:
                    db.execute("UPDATE instance_waits SET first_media=COALESCE(first_media,?) WHERE job_id=?",
                               (first, job_id))
                recording_archive.number(db, job_id, idx)
                # Popen 成功不等于开始录制；首片开始后才将任务标为 running，并把失败计数清零。
                if not replay and db.execute("UPDATE jobs SET status='running' WHERE id=? AND status='starting'", (job_id,)).rowcount:
                    db.execute("UPDATE targets SET attempts=0 WHERE id=(SELECT target_id FROM jobs WHERE id=?)", (job_id,))
            elif kind == "segment_quality_warning":
                quality_issue = self._record_quality_warning(db, job_id, idx, old, event, stamp)
            elif kind == "segment_tail_candidate":
                reason = (event['reason'] + ': 续录尝试中断，短片已保存' if event.get('recovery_attempt_failed')
                          else '文件已保存，正在确认是否下播')
                db.execute("""UPDATE segments SET status='tail_pending',duration_sec=?,file_size_mb=?,
                    terminal_path=?,ended_at=?,reason=?
                    WHERE job_id=? AND segment_index=? AND status='started'""",
                    (event['duration_sec'], event['file_size_mb'], event['file_path'], stamp, reason, job_id, idx))
                recording_tail.record_resume(db, job_id, event, now)
            else:
                status = "finished" if kind == "segment_finished" else "aborted"
                if old and old["status"] in ("finished", "aborted", "conflicted"):
                    if old["status"] == "conflicted":
                        return None
                    if (old["status"] != status or (old["terminal_path"] or old["file_path"]) != event.get("file_path")
                            or bool(old["is_final"]) != bool(event.get("is_final"))):
                        recording_archive.hold(db, job_id, idx, "segment_terminal_conflict")
                        db.execute("""UPDATE segments SET status='conflicted',is_final=0
                            WHERE job_id=? AND segment_index=?""",
                                   (job_id, idx))
                        db.execute("""UPDATE jobs SET status='failed',exit_code=COALESCE(NULLIF(exit_code,0),30),
                            collection_complete=0,error_reason=? WHERE id=?
                            AND status IN ('finished','finished_with_warnings','failed','cancelled')""",
                                   (f"event_collection_incomplete: 切片 {idx} 终态冲突", job_id))
                    return None
                db.execute("""UPDATE segments SET status=?,file_path=?,duration_sec=?,file_size_mb=?,is_final=?,reason=?,ended_at=?,terminal_path=?
                    WHERE job_id=? AND segment_index=?""", (status, event.get("file_path"), event.get("duration_sec"),
                    event.get("file_size_mb"), int(bool(event.get("is_final"))), event.get("reason"), stamp, event.get("file_path"), job_id, idx))
                recording_archive.terminal(db, job_id, idx, event, stamp, now)
        if kind == "room_identity_check" and event.get("accepted") and event.get("identity_risk_number"):
            db.execute("""UPDATE segment_checks SET due=0 WHERE job_id=? AND generation=? AND phase IN ('validated','publishing')
                AND detail='等待本轮身份复核'""", (job_id,event.get("generation_id")))
        if ((kind == "room_identity_check" and event.get("accepted") and event.get("action") != "discarded"
                and event.get("sample_status") == "mismatch" and event.get("continuous"))
                or (kind == "segment_quality_warning" and event.get("flag") in
                    ("identity_mismatch","identity_unconfirmed") and old and old["archive_state"] in ("staged", "published", "archived"))):
            self._late_identity(db,job_id,event)
        if kind == "account_expired":
            job_vm = db.execute("SELECT vmindex FROM jobs WHERE id=?", (job_id,)).fetchone()
            if job_vm and job_vm["vmindex"] is not None:
                db.execute("""UPDATE instances SET douyin_logged_in=0,login_expired_at=?,
                    login_expired_reason=?,updated_at=? WHERE vmindex=? AND douyin_logged_in=1""",
                    (now, event.get("reason") or "emulator_account_expired", now, job_vm["vmindex"]))
        if kind in ('stall_healed','recovery_attempt_failed'):
            recording_tail.record_resume(db, job_id, event, now)
        if kind in ('segment_measured', 'segment_aborted') and run_id:
            idx = event['segment_index']
            measured = event if kind == 'segment_measured' else None
            if measured is None:
                saved = db.execute("""SELECT payload FROM events WHERE job_id=? AND kind='segment_measured'
                    AND json_extract(payload,'$.segment_index')=? AND json_extract(payload,'$.run_id')=?
                    AND json_extract(payload,'$.file_path')=? AND json_extract(payload,'$.generation_id') IS ?
                    ORDER BY rowid DESC LIMIT 1""", (job_id, idx, run_id, event.get('file_path'),event.get('generation_id'))).fetchone()
                measured = json.loads(saved[0]) if saved else None
            if measured and (measured.get('duration_sec') or 0) > 0 and (measured.get('decoded_file') or
                    measured.get('room_identity_status') == 'verified'):
                db.execute("""UPDATE segments SET duration_sec=?,file_size_mb=? WHERE job_id=? AND segment_index=?
                    AND status='aborted' AND duration_sec IS NULL AND terminal_path=?
                    AND (raw_path IS NULL OR raw_path=terminal_path) AND EXISTS (
                    SELECT 1 FROM events e WHERE e.job_id=segments.job_id AND e.kind='segment_aborted'
                    AND json_extract(e.payload,'$.segment_index')=segments.segment_index
                    AND json_extract(e.payload,'$.file_path')=segments.terminal_path
                    AND json_extract(e.payload,'$.run_id')=? AND json_extract(e.payload,'$.generation_id') IS ?)""",
                    (measured['duration_sec'], measured.get('file_size_mb'), job_id, idx, measured.get('file_path'),
                     run_id, measured.get('generation_id')))
        if quality_issue:
            logger.warning("迟到质量事件收集不完整：job_id=%s event_id=%s segment_index=%s reason=%s",
                           job_id, event.get("event_id"), idx, quality_issue)
        return True

    @staticmethod
    def _late_identity(db,job_id,event):
        from . import segment_checks
        session = db.execute("""SELECT s.* FROM recording_sessions s JOIN jobs j
            ON j.target_id=s.target_id AND j.session_key=s.session_key WHERE j.id=?""",(job_id,)).fetchone()
        if not session or session["status"] in ("recording","waiting_archive"):
            return
        index = event.get("segment_index")
        if index:
            row = segment_checks.get(db,(job_id,index))
            if row and row["phase"] and not segment_checks.proof_error(db,row,archived=True):
                return
        key = session["target_id"],session["session_key"]
        session_ledger.invalidate_check(db,key)
        sent = db.execute("SELECT sent FROM deliveries WHERE id=?",(session["arrangement_id"],)).fetchone()
        note = "迟到的身份冲突，请核对本场录像"
        baidu = baidu_ledger.delivery(db, key)
        if baidu and baidu["phase"] not in ("cancelled", "closed"):
            baidu_ledger.withdraw(db, baidu, "review", note)
        if sent and sent[0]:
            note += "，仅查询原单"
        db.execute("""UPDATE recording_sessions SET problem=?,status=CASE WHEN status='delivered'
            THEN status ELSE 'review' END,retry_at=0 WHERE target_id=? AND session_key=?""",(note,*key))

    def _record_quality_warning(self, db, job_id, idx, old, event, stamp):
        """保留每条独立风险；只更新任务结果，不重跑实例释放或目标重试。"""
        risks = json.loads(old["risk_json"]) if old and old["risk_json"] else []
        warning = dict(event, timestamp=stamp, trigger_time=event.get('timestamp'))
        number = event.get('identity_risk_number')
        if number is not None:
            key = ('generation_id', 'identity_risk_number', 'flag')
            for i, previous in enumerate(risks):
                if all(previous.get(k) == event.get(k) for k in key):
                    if previous.get('event_seq', 0) >= event.get('event_seq', 0):
                        return None
                    warning['trigger_time'] = previous['trigger_time']
                    risks[i] = warning
                    break
            else:
                risks.append(warning)
        else:
            risks.append(warning)
        db.execute("UPDATE segments SET risk_json=? WHERE job_id=? AND segment_index=?",
                   (json.dumps(risks, sort_keys=True, ensure_ascii=False), job_id, idx))
        job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
        if job["status"] not in ("finished", "finished_with_warnings", "failed", "cancelled"):
            return None
        success = job["status"] in ("finished", "finished_with_warnings")
        issue = ("未知切片" if old is None else "切片未开始" if not old["started"] else
                 "切片未终结" if old["status"] not in ("finished", "aborted", "handed_off") else
                 "原完整性标记异常" if success and not job["collection_complete"] else None)
        if issue:
            db.execute("UPDATE jobs SET collection_complete=0 WHERE id=?", (job_id,))
            if success:
                reason = f"event_collection_incomplete: 迟到质量事件，切片 {idx}：{issue}"
                if job["error_reason"]:
                    reason += f"；原原因：{job['error_reason']}"
                db.execute("UPDATE jobs SET status='failed',exit_code=?,error_reason=? WHERE id=?",
                           (job["exit_code"] or 30, reason, job_id))
            quality_decisions.recompute(db, job_id, idx)
            return issue
        quality_decisions.recompute(db, job_id, idx)
        return None

    def finish_worker(self, job_id, now, process_code=None, context=""):
        """只依据已提交的事件判定完整性，在线和日志回放共用。"""
        with self.transaction() as db:
            events = [json.loads(r[0]) for r in db.execute(
                "SELECT payload FROM events WHERE job_id=?", (job_id,))]
            worker = [e for e in events if e.get("run_id") or e.get("job_id") or "event_seq" in e
                      or e["event"] != "login_status_checked"]
            stops = [e for e in worker if e["event"] == "worker_stopped"]
            numbered = [e for e in worker if "event_seq" in e]
            ordered = sorted(numbered, key=lambda e: e["event_seq"])
            terminal = ordered[-1] if ordered and ordered[-1]["event"] == "worker_stopped" else {}
            run_id = db.execute("SELECT worker_run_id FROM jobs WHERE id=?", (job_id,)).fetchone()[0]
            matching = [e for e in worker if e.get("run_id") == run_id]
            evidence = next((e for e in reversed(matching) if e["event"] == "worker_stopped"), {})
            if not evidence:
                evidence = next((e for e in reversed(matching) if e["event"] == "worker_failed"), {})
            problems = []
            if not terminal or len(stops) != 1:
                problems.append("缺少唯一的末尾 worker_stopped")
            if len(numbered) != len(worker):
                problems.append("存在无序号的 Worker 事件")
            if len({e["run_id"] for e in numbered}) > 1:
                problems.append("Worker 运行归属冲突")
            for expected, event in enumerate(ordered, 1):
                if event["event_seq"] != expected:
                    problems.append(f"事件序号预期 {expected}，实际 {event['event_seq']}")
                    break
            if terminal and terminal.get("exit_code") is None:
                problems.append("停止事件缺少退出码")
            code = evidence.get("exit_code")
            failure = next((e["exit_code"] for e in reversed(matching)
                            if e["event"] == "worker_failed" and e.get("exit_code")), None)
            if failure is not None and code is not None and code != failure:
                problems.append(f"退出码冲突：失败事件 {failure}，停止事件 {code}")
                code = code or failure
            if code is None:
                code = process_code if process_code is not None else 30
            elif process_code is not None and process_code != code:
                problems.append(f"退出码冲突：事件 {code}，进程 {process_code}")
                code = code or process_code
            stamp = evidence.get("timestamp")
            ended = stamp if type(stamp) in (int, float) and abs(stamp) < 2**63 else None
            reason = evidence.get("reason") or ""
            if code and reason in ("", "completed"):
                reason = next((e.get("reason") for e in reversed(matching)
                               if e["event"] == "worker_failed" and e.get("reason")), f"worker_exit_{code}")
            from .segment_checks import settle_tails
            settle_tails(db, job_id, matching, not problems and not context, getattr(self, "scan_interval", 30))
            recording_tail.settle(db, job_id, matching, not problems and not context, now)
            self.finish_job(job_id, code, now, not problems, reason, ended_at=ended,
                            problems=problems, context=context, worker_reason=reason)

    def defer_archive(self, job_id, now, process_code, context, error):
        """原进程已退出，仅保留该任务的文件收尾工作。"""
        with self.transaction() as db:
            indices = [str(r[0]) for r in db.execute("""SELECT segment_index FROM segments
                WHERE job_id=? AND status IN ('started','tail_pending') ORDER BY segment_index""", (job_id,))]
            label = "第 " + "、".join(indices) + " 片" if indices else "任务"
            reason = f"{label}归档失败：{error}"
            updated = db.execute("""UPDATE jobs SET status='archive_failed',error_reason=?,ended_at=COALESCE(ended_at,?)
                WHERE id=? AND status IN ('starting','running','stopping','needs_reconcile','archive_failed')
                RETURNING target_id,session_key""", (reason, now, job_id)).fetchone()
            if updated:
                db.execute("""INSERT INTO job_archive_retries VALUES(?,?,?) ON CONFLICT(job_id) DO NOTHING""",
                           (job_id, process_code, context))
                db.execute("UPDATE instances SET status='idle',job_id=NULL,reason=NULL,updated_at=? WHERE job_id=?",
                           (now, job_id))
                session_ledger.close_session(db, updated["target_id"], updated["session_key"],
                                             now=now, merge_grace_sec=self.merge_grace_sec(),
                                             bypass_only=self.bypass_only)

    def finish_job(self, job_id: str, code: int, now: float, collection_complete: bool,
                   reason: str = "", hold_instance: bool = False, ended_at: float | None = None,
                   *, problems=(), context="", worker_reason=""):
        """ended_at：Worker 实际退出时刻（对账时取自日志）；缺省为 now。退避仍从 now 起算。"""
        if hold_instance:
            self.mark_waiting_exit(job_id, now, reason=reason, quarantine=True)
            return
        with self.transaction() as db:
            job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
            if not job or (job["status"] not in ACTIVE and job["status"] != "archive_failed"):
                return
            segs = list(db.execute("SELECT * FROM segments WHERE job_id=?", (job_id,)))
            issues = list(problems)
            for s in segs:
                idx = s["segment_index"]
                if not s["started"]:
                    issues.append(f"切片 {idx} 缺少开始事件")
                if s["status"] in ("started", "tail_pending"):
                    issues.append(f"切片 {idx} 缺少终态")
                elif s["status"] == "conflicted":
                    issues.append(f"切片 {idx} 终态冲突")
            finals = [str(s["segment_index"]) for s in segs if s["is_final"]]
            if len(finals) > 1:
                issues.append("重复尾片 " + "、".join(finals))
            collection_complete = collection_complete and not issues
            if not collection_complete:
                code = code or 30
                details = "；".join([*issues, *([context] if context else [])])
                reason = "event_collection_incomplete" + (f": {details}" if details else "")
            elif context:
                logger.info("任务 %s 收尾证据情况：%s", job_id, context)
            cancelled = reason == "cancelled_before_launch"
            if code == 0 and not segs and not job["stop_reason"] and not cancelled:
                code, reason = 30, "no_recorded_segment"
            has_errors = any(s["status"] == "aborted" or s["risk_json"] for s in segs)
            status = "cancelled" if cancelled else "failed" if code else (
                "finished_with_warnings" if has_errors else "finished")
            db.execute("""UPDATE jobs SET status=?,exit_code=?,error_reason=?,ended_at=?,collection_complete=?,
                       worker_reason=? WHERE id=?""",
                       (status, code, reason or None, ended_at if ended_at is not None else now,
                        int(collection_complete), worker_reason or None, job_id))
            # 仅当任务正常或取消终结且事件核实收齐后清理历史心跳；异常失败或未收齐任务保留心跳排障。
            if collection_complete and status in ("finished", "finished_with_warnings", "cancelled"):
                db.execute("DELETE FROM events WHERE job_id=? AND kind='heartbeat'", (job_id,))
            quality_decisions.recompute(db, job_id)
            if job["status"] == "archive_failed":
                db.execute("DELETE FROM job_archive_retries WHERE job_id=?", (job_id,))
            db.execute("DELETE FROM job_rechecks WHERE job_id=?", (job_id,))
            if job["vmindex"] is not None:
                reboot_fault = reason in (
                    "instance_reboot_failed",
                    "recovery_failed_after_instance_reboot",
                )
                if reboot_fault:
                    slot = db.execute(
                        "SELECT boot_attempts FROM instances WHERE vmindex=?", (job["vmindex"],)
                    ).fetchone()
                    attempts = (int(slot["boot_attempts"]) if slot else 0) + 1
                    retry_at = now + boot_retry_delay(attempts)
                    db.execute(
                        "UPDATE instances SET status='offline',job_id=NULL,reason=?,boot_attempts=?,boot_retry_at=?,updated_at=? "
                        "WHERE vmindex=? AND job_id=?",
                        (reason, attempts, retry_at, now, job["vmindex"], job_id),
                    )
                else:
                    slot_status = "offline" if code == 20 else "idle"
                    db.execute(
                        "UPDATE instances SET status=?,job_id=NULL,reason=?,updated_at=? WHERE vmindex=? AND job_id=?",
                        (slot_status, reason or None, now, job["vmindex"], job_id),
                    )
            stop = job["stop_reason"]
            target = db.execute("SELECT * FROM targets WHERE id=?", (job["target_id"],)).fetchone()
            revision = db.execute("SELECT revision FROM job_control_versions WHERE job_id=?", (job_id,)).fetchone()
            current = (target["enabled"] and target["session_key"] == job["session_key"]
                       and not db.execute("SELECT 1 FROM jobs WHERE target_id=? AND rowid>(SELECT rowid FROM jobs WHERE id=?)",
                                          (job["target_id"], job_id)).fetchone())
            same_decision = current and (not revision or revision[0] == target["control_revision"])
            duration_stop = (same_decision and not stop and not code and not context and collection_complete
                             and target["trusted_status"] == "live" and job["worker_run_id"]
                             and worker_reason in ("completed", "total_duration_reached")
                             and requested_total_duration(job["command_json"]) > 0)
            if duration_stop:
                db.execute("""UPDATE targets SET suppressed_session=?,record_session_key=NULL,updated_at=?,
                    control_revision=control_revision+1 WHERE id=? AND session_key=?
                    AND (suppressed_session IS NOT session_key OR record_session_key IS NOT NULL)""",
                           (job["session_key"], now, job["target_id"], job["session_key"]))
            elif same_decision and code == 9:
                db.execute("UPDATE targets SET note=?,record_session_key=NULL,updated_at=?,control_revision=control_revision+1 WHERE id=? AND session_key=?",
                           (NEEDS_FIX + (reason or "target_invalid"), now, job["target_id"], job["session_key"]))
            elif same_decision and not cancelled and stop not in (*SETTLED_STOPS, "manual_stop"):
                attempts = db.execute("SELECT attempts FROM targets WHERE id=?", (job["target_id"],)).fetchone()[0]
                db.execute("UPDATE targets SET retry_at=?,attempts=MAX(1,attempts),updated_at=? WHERE id=? AND session_key=?", (now + retry_delay(attempts), now, job["target_id"], job["session_key"]))
            session_ledger.close_session(db, job["target_id"], job["session_key"],
                                         "manual_stop" if duration_stop else None,
                                         now=now, merge_grace_sec=self.merge_grace_sec(),
                                         bypass_only=self.bypass_only)

    def mark_waiting_exit(self, job_id, now, *, deadline=None, reason="waiting_old_worker_exit", quarantine=False):
        with self.transaction() as db:
            status = "needs_reconcile" if quarantine else "stopping"
            updated = db.execute("""UPDATE jobs SET status=?,error_reason=?,old_worker_deadline=COALESCE(old_worker_deadline,?)
                WHERE id=? AND status IN ('starting','running','stopping','needs_reconcile')""",
                                 (status, reason, deadline, job_id))
            if updated.rowcount:
                db.execute("UPDATE instances SET status=?,reason=?,updated_at=? WHERE job_id=?",
                           ("reconcile" if quarantine else "busy", reason, now, job_id))

    def can_init_instance_preset(self, vmindex: int) -> bool:
        """复核实例仍为已启用且非开机/录制/待对账态，避免异步初始化与在途任务竞态。"""
        with self.read_snapshot() as db:
            slot = db.execute("SELECT enabled, status, job_id FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
            if not slot or not slot["enabled"] or slot["job_id"] or slot["status"] in ("busy", "booting", "reconcile"):
                return False
            return db.execute(
                "SELECT 1 FROM jobs WHERE vmindex=? AND status IN ('pending','starting','running','stopping','needs_reconcile')",
                (vmindex,),
            ).fetchone() is None

    def instance_preset_init_targets(self, db, vmindex: int, *, was_enabled: bool, result: dict) -> list[int] | None:
        """当实例由未启用切换为已启用且当前非录制/开机/待对账态时，返回有序已启用实例列表供后台初始化。"""
        if was_enabled or not result.get("enabled") or result.get("cleaned"):
            return None
        slot = db.execute("SELECT status, job_id FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
        if not slot or slot["job_id"] or slot["status"] in ("busy", "booting", "reconcile"):
            return None
        return [
            int(r["vmindex"])
            for r in db.execute("SELECT vmindex FROM instances WHERE enabled=1 ORDER BY vmindex").fetchall()
        ]

    def _check_instance_control(self, db, vmindex: int, enabled: bool):
        """校验实例是否存在，以及停用时是否处于占用、开机或待对账状态。"""
        slot = db.execute("SELECT * FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
        if not slot:
            raise ControlError("instance_not_found", "实例不存在", 404)
        if enabled:
            return slot
        if slot["status"] == "reconcile" or db.execute(
            "SELECT 1 FROM jobs WHERE vmindex=? AND status='needs_reconcile'", (vmindex,)
        ).fetchone():
            raise ControlError("reconcile_required", "实例关联待对账任务，请先对账后再停用")
        if slot["status"] == "booting":
            raise ControlError("instance_busy", "实例正在开机中，请稍后再停用")
        if self.is_shutting_down(vmindex):
            raise ControlError("instance_shutting_down", "实例正在闲时自动关机中，请稍候", 409)
        if slot["job_id"] or slot["status"] == "busy" or db.execute(
            "SELECT 1 FROM jobs WHERE vmindex=? AND status IN ('pending','starting','running','stopping')",
            (vmindex,),
        ).fetchone():
            raise ControlError("instance_busy", "实例正在占用中，请先停止对应录播任务后再停用")
        return slot

    def enqueue_command(self, kind: str, subject: str, now=None, *, payload=None, request_id=None) -> str:
        if kind not in {"add", "record", "stop", "stop_target", "remove", "update", "reconcile", "instance", "recheck", "mark-review"}:
            raise ValueError("未知控制命令")
        request_id = str(uuid.UUID(request_id)) if request_id else str(uuid.uuid4())
        payload = payload or {}
        key = uuid.uuid4().hex
        source_problem = None
        if kind == "recheck":
            from . import media_queue, segment_checks
            with self.read_snapshot() as snapshot:
                existing = snapshot.execute("SELECT 1 FROM commands WHERE request_id=?", (request_id,)).fetchone()
                if not existing:
                    item = segment_checks.get(snapshot, (subject, payload["segment_index"]))
                    history = segment_checks.history(snapshot, item)
            if not existing and history:
                source_problem = media_queue.available(segment_checks.historical_source(item, history))
        with self.transaction() as db:
            old = db.execute("SELECT * FROM commands WHERE request_id=?", (request_id,)).fetchone()
            if old:
                if (old["kind"], old["subject"], json.loads(old["payload_json"])) != (kind, subject, payload):
                    raise ControlError("idempotency_conflict", "同一请求编号不能用于不同操作")
                return old["id"]
            self.validate_subject(kind, subject)
            if kind in ("recheck", "mark-review"):
                from .segment_checks import control
                control(db, kind, subject, payload)
                if source_problem:
                    raise ControlError("source_unavailable", source_problem)
            if kind == "record":
                sim_on, origin_on, comp_on = self._channel_flags(db, subject)
                if not (sim_on or origin_on or comp_on):
                    raise ControlError("no_capture_channel_enabled", "请至少开启模拟器录制、原始流录制或伴随采集中的一项后再开录")
                if self.bypass_only and not (origin_on or comp_on):
                    raise ControlError("mumu_not_installed", "本机未安装 MuMu，请先开启原始流或伴随采集后再开录")
                self.existing_record(subject)
            elif kind == "stop" and self.row("SELECT status FROM jobs WHERE id=?", (subject,))["status"] == "needs_reconcile":
                raise ControlError("reconcile_required", "任务需对账，不向未知进程发送信号")
            elif kind == "stop_target" and self.row("SELECT session_key FROM targets WHERE id=?", (subject,))["session_key"] != payload.get("session_key"):
                raise ControlError("session_changed", "主播场次已经变化，请刷新后重试")
            elif kind == "instance":
                if "enabled" not in payload and "douyin_logged_in" not in payload:
                    raise ControlError("invalid_parameters", "至少提供一个待更新字段", 422)
                if "enabled" in payload and payload["enabled"] is not None:
                    self._check_instance_control(db, int(subject), bool(payload["enabled"]))
            db.execute("INSERT INTO commands(id,request_id,kind,subject,payload_json,created_at) VALUES(?,?,?,?,?,?)",
                       (key, request_id, kind, subject, json.dumps(payload, ensure_ascii=False, sort_keys=True), time.time() if now is None else now))
        if kind in ("record", "stop_target", "stop", "update", "remove"):
            self.notify_wake()
        return key

    def validate_subject(self, kind, subject):
        if kind in {"record", "stop_target", "remove", "update"}:
            if not self.row("SELECT id FROM targets WHERE id=? AND enabled=1", (subject,)):
                raise ControlError("target_not_found", "主播不存在或已移除", 404)
        elif kind in {"stop", "reconcile"} and subject:
            if not self.row("SELECT id FROM jobs WHERE id=?", (subject,)):
                raise ControlError("job_not_found", "任务不存在", 404)
        elif kind == "instance":
            try:
                vmindex = int(subject)
            except (TypeError, ValueError) as exc:
                raise ControlError("invalid_parameters", "实例编号非法", 422) from exc
            if not self.row("SELECT vmindex FROM instances WHERE vmindex=?", (vmindex,)):
                raise ControlError("instance_not_found", "实例不存在", 404)

    def complete_command(self, key, result=None, error_code=None, message=None, now=None):
        with self.transaction() as db:
            db.execute("UPDATE commands SET status=?,result_json=?,error_code=?,message=?,finished_at=? WHERE id=? AND status IN ('pending','running')",
                       ("failed" if error_code else "succeeded", json.dumps(result, ensure_ascii=False) if result is not None else None,
                        error_code, message or ("操作未生效" if error_code else "调度状态已生效，媒体结果请查看任务"),
                        time.time() if now is None else now, key))
        if not error_code:
            self.notify_wake()

    def interrupt_commands(self, now):
        with self.transaction() as db:
            db.execute("UPDATE commands SET status='interrupted',error_code='service_interrupted',message='服务关闭或重启，尚未应用的操作已中断',finished_at=? WHERE status IN ('pending','running')", (now,))

    def active_job(self, target_id):
        return self.row("SELECT * FROM jobs WHERE target_id=? AND status IN ('pending','starting','running','stopping','needs_reconcile')", (target_id,))

    def existing_record(self, target_id):
        job = self.active_job(target_id)
        if job and job["status"] in ("stopping", "needs_reconcile"):
            return None
        return dict(target_id=target_id, job_id=job["id"], outcome="existing") if job else None

    def apply_control(self, command, now):
        """调用者持有命令事务；这里只保存意图，不执行设备或网络动作。"""
        kind, subject = command["kind"], command["subject"]
        payload = json.loads(command["payload_json"])
        self.validate_subject(kind, subject)
        db = self.db
        if kind in ("recheck", "mark-review"):
            from .segment_checks import control
            return control(db, kind, subject, payload, now)
        if kind == "add":
            items = []
            for raw in payload["targets"]:
                raw = raw.strip()
                if not raw or not (re.fullmatch(r"[a-zA-Z0-9._~-]+", raw) or
                        re.search(r"https?://(?:live\.douyin\.com/[\w.~-]+|v\.douyin\.com/[a-zA-Z0-9]+)", raw)):
                    items.append(dict(input=raw, target_id=None, outcome="error", message="地址为空或不支持", code="invalid_target"))
                    continue
                target_id, outcome = self._add_target(db, raw, not payload["manual_only"], payload["allow_unconfirmed_identity"], now, bypass_only=self.bypass_only)
                items.append(dict(input=raw, target_id=target_id, outcome=outcome, message={"created":"已新增监控", "existing":"已存在", "restored":"已恢复监控"}[outcome], code=None))
            return dict(items=items)
        if kind == "update":
            if "priority" in payload and payload["priority"] is not None:
                priority = payload["priority"]
                if type(priority) is not int or priority not in (0, 1, 2):
                    raise ControlError("invalid_parameters", "优先级必须为 0、1 或 2", 422)
            if "bound_vmindex" in payload:
                bound_vm = payload["bound_vmindex"]
                if bound_vm is not None and (type(bound_vm) is not int or bound_vm < 0):
                    raise ControlError("invalid_parameters", "绑定实例编号必须为非负整数或空", 422)
            has_res_override = "simulator_resolution_override" in payload
            has_br_override = "simulator_bitrate_override" in payload
            has_fps_override = "simulator_fps_override" in payload
            validated_res_override = _UNSET
            validated_br_override = _UNSET
            validated_fps_override = _UNSET
            if has_res_override:
                try:
                    validated_res_override = validate_capture_resolution(payload["simulator_resolution_override"], allow_none=True)
                except ValueError as exc:
                    raise ControlError("invalid_parameters", str(exc), 422) from None
            if has_br_override:
                try:
                    validated_br_override = normalize_capture_bitrate(payload["simulator_bitrate_override"], allow_none=True)
                except ValueError as exc:
                    raise ControlError("invalid_parameters", str(exc), 422) from None
            if has_fps_override:
                try:
                    validated_fps_override = validate_capture_fps(payload["simulator_fps_override"], allow_none=True)
                except ValueError as exc:
                    raise ControlError("invalid_parameters", str(exc), 422) from None
            validated_comp_items: CompanionItems | None = None
            has_comp_items_override = "companion_items_override" in payload
            if has_comp_items_override:
                raw_comp_items = payload["companion_items_override"]
                if raw_comp_items is not None:
                    try:
                        validated_comp_items = (
                            raw_comp_items.validate()
                            if isinstance(raw_comp_items, CompanionItems)
                            else CompanionItems.from_mapping(raw_comp_items, strict_keys=True)
                        )
                    except ValueError as exc:
                        raise ControlError("invalid_parameters", str(exc), 422) from None
            if "auto_record" in payload and payload["auto_record"] is not None:
                db.execute("UPDATE targets SET auto_record=?,updated_at=?,control_revision=control_revision+1 WHERE id=?",
                           (int(payload["auto_record"]), now, subject))
                # 长期开关不改变已在执行的本场决定。仅跟进仍持有该决定的任务版本。
                db.execute("""UPDATE job_control_versions SET revision=revision+1 WHERE job_id IN (
                    SELECT j.id FROM jobs j JOIN targets t ON j.target_id=t.id
                    WHERE t.id=? AND j.session_key=t.record_session_key AND j.session_key=t.session_key
                    AND j.status IN ('pending','starting','running') AND j.stop_reason IS NULL
                    AND job_control_versions.revision=t.control_revision-1)""", (subject,))
                if payload["auto_record"]:
                    self._accept_recording(db, subject, now, origin_request=True)
            if "simulator_enabled" in payload and payload["simulator_enabled"] is not None:
                sim_on = bool(payload["simulator_enabled"])
                db.execute("UPDATE targets SET simulator_enabled=?,updated_at=? WHERE id=?", (int(sim_on), now, subject))
                if not sim_on:
                    for job in self.rows(
                        "SELECT id FROM jobs WHERE target_id=? AND status IN ('pending','starting','running')",
                        (subject,),
                    ):
                        self.request_stop(job["id"], "simulator_disabled", now=now)
                else:
                    self._accept_recording(db, subject, now)
            if "priority" in payload and payload["priority"] is not None:
                db.execute("UPDATE targets SET priority=?,updated_at=? WHERE id=?", (payload["priority"], now, subject))
            if "bound_vmindex" in payload:
                bound_vm = payload["bound_vmindex"]
                db.execute("UPDATE targets SET bound_vmindex=?,updated_at=? WHERE id=?", (bound_vm, now, subject))
                db.execute("""UPDATE jobs SET error_reason=NULL WHERE target_id=? AND status='pending'
                    AND error_reason IN ('bound_instance_not_found','bound_instance_disabled','bound_instance_reconcile','bound_instance_busy')""",
                    (subject,))
                if payload.get("interrupt_current") and bound_vm is not None:
                    for job in self.rows(
                        "SELECT id,vmindex FROM jobs WHERE target_id=? AND status IN ('starting','running')",
                        (subject,),
                    ):
                        if job["vmindex"] != bound_vm:
                            self.request_stop(job["id"], "rebind_switch", now=now)
            if "companion_enabled" in payload and payload["companion_enabled"] is not None:
                db.execute("""INSERT INTO companion_settings(target_id,enabled,updated_at) VALUES(?,?,?)
                    ON CONFLICT(target_id) DO UPDATE SET enabled=excluded.enabled,updated_at=excluded.updated_at""",
                    (subject, int(payload["companion_enabled"]), now))
                if payload["companion_enabled"]:
                    db.execute("""UPDATE baidu_deliveries SET companion=1,version=version+1 WHERE target_id=?
                        AND session_key=(SELECT session_key FROM targets WHERE id=? AND trusted_status='live')
                        AND phase='recording' AND companion=0""", (subject, subject))
                    self._accept_recording(db, subject, now)
                db.execute("UPDATE targets SET updated_at=? WHERE id=?", (now, subject))
            quality_extra: dict[str, str | int | None] = {}
            if has_res_override or has_br_override or has_fps_override:
                db.execute("UPDATE targets SET updated_at=? WHERE id=?", (now, subject))
                emu_cfg = load_emulator_config(self.path.parent)
                next_res = emu_cfg.target_capture_resolution.get(subject) if validated_res_override is _UNSET else validated_res_override
                next_br = emu_cfg.target_capture_bitrate.get(subject) if validated_br_override is _UNSET else validated_br_override
                next_fps = emu_cfg.target_capture_fps.get(subject) if validated_fps_override is _UNSET else validated_fps_override
                quality_extra = {
                    "simulator_resolution_override": next_res,
                    "effective_simulator_resolution": next_res or emu_cfg.default_capture_resolution,
                    "simulator_bitrate_override": next_br,
                    "effective_simulator_bitrate": next_br or emu_cfg.default_capture_bitrate,
                    "simulator_fps_override": next_fps,
                    "effective_simulator_fps": next_fps if next_fps is not None else emu_cfg.default_capture_fps,
                }
                data_dir = self.path.parent
                def _persist_target_capture(
                    d=data_dir,
                    tid=subject,
                    r=validated_res_override,
                    b=validated_br_override,
                    f=validated_fps_override,
                ):
                    try:
                        set_target_capture_settings(d, tid, resolution=r, bitrate=b, max_fps=f)
                    except OSError as exc:
                        logger.warning("保存主播 %s 录制参数配置失败: %s", tid, exc)
                self._after_commit(_persist_target_capture)
            companion_items_extra: dict[str, object] = {}
            if has_comp_items_override:
                db.execute("UPDATE targets SET updated_at=? WHERE id=?", (now, subject))
                comp_cfg = load_companion_config(self.path.parent)
                effective_items = validated_comp_items if validated_comp_items is not None else comp_cfg.default_items
                companion_items_extra = {
                    "companion_items_override": validated_comp_items.to_dict() if validated_comp_items is not None else None,
                    "effective_companion_items": effective_items.to_dict(),
                    "companion_needs_login": effective_items.needs_login(),
                }
                data_dir = self.path.parent
                def _persist_target_comp_items(d=data_dir, tid=subject, items_val=validated_comp_items):
                    try:
                        set_target_companion_items(d, tid, items_val)
                    except OSError as exc:
                        logger.warning("保存主播 %s 伴随采集项配置失败: %s", tid, exc)
                        return
                    self.notify_companion_config_changed()
                self._after_commit(_persist_target_comp_items)
            row_t = db.execute("""SELECT t.auto_record, t.simulator_enabled, t.priority, t.bound_vmindex,
                    COALESCE(cs.enabled, 0) AS companion_enabled
                FROM targets t LEFT JOIN companion_settings cs ON cs.target_id=t.id WHERE t.id=?""", (subject,)).fetchone()
            return dict(
                target_id=subject,
                auto_record=bool(row_t["auto_record"]),
                simulator_enabled=bool(row_t["simulator_enabled"]),
                priority=int(row_t["priority"]),
                bound_vmindex=row_t["bound_vmindex"],
                companion_enabled=bool(row_t["companion_enabled"]),
                **quality_extra,
                **companion_items_extra,
            )
        if kind == "remove":
            current = db.execute("SELECT session_key FROM targets WHERE id=?", (subject,)).fetchone()
            if current and current[0]:
                session_ledger.close_session(db, subject, current[0], "target_removed", now=now,
                                             bypass_only=self.bypass_only)
            self.origin_cache.clear(subject)
            db.execute("UPDATE targets SET enabled=0,record_session_key=NULL,updated_at=?,control_revision=control_revision+1 WHERE id=?", (now, subject))
            jobs = self.rows("SELECT * FROM jobs WHERE target_id=? AND status IN ('pending','starting','running','stopping')", (subject,))
            for job in jobs:
                self.request_stop(job["id"], "target_removed", now=now)
            data_dir = self.path.parent
            def _prune_target_overrides(d=data_dir, tid=subject):
                try:
                    prune_target_capture_settings(d, tid)
                except OSError as exc:
                    logger.warning("清理已删除主播 %s 录制参数覆盖项失败: %s", tid, exc)
                try:
                    prune_target_companion_items(d, tid)
                except OSError as exc:
                    logger.warning("清理已删除主播 %s 伴随采集项覆盖失败: %s", tid, exc)
            self._after_commit(_prune_target_overrides)
            return dict(target_id=subject, changed=True, affected_job_ids=[j["id"] for j in jobs])
        if kind == "stop":
            job = self.row("SELECT * FROM jobs WHERE id=?", (subject,))
            if job["status"] == "needs_reconcile":
                raise ControlError("reconcile_required", "任务需对账，不向未知进程发送信号")
            outcome = ("already_terminal" if job["status"] not in ACTIVE else "already_stopping" if job["status"] == "stopping" else
                       "cancelled" if job["status"] == "pending" else "stop_requested")
            if job["status"] in ACTIVE:
                self.request_stop(subject, "manual_stop", now=now)
            return dict(job_id=subject, outcome=outcome)
        if kind == "stop_target":
            t = self.row("SELECT * FROM targets WHERE id=?", (subject,))
            session = payload["session_key"]
            if t["session_key"] != session:
                raise ControlError("session_changed", "主播场次已经变化，请刷新后重试")
            jobs = self.rows("SELECT * FROM jobs WHERE target_id=? AND session_key=? AND status IN ('pending','starting','running','stopping','needs_reconcile')", (subject, session))
            affected = [j["id"] for j in jobs if j["status"] != "needs_reconcile"]
            reconcile = [j["id"] for j in jobs if j["status"] == "needs_reconcile"]
            already = t["suppressed_session"] == session and not t["record_session_key"] and all(j["status"] in ("stopping", "needs_reconcile") for j in jobs)
            db.execute("""UPDATE targets SET record_session_key=NULL,suppressed_session=?,updated_at=?,
                control_revision=control_revision+1 WHERE id=?
                AND (suppressed_session IS NOT session_key OR record_session_key IS NOT NULL)""", (session, now, subject))
            for job in jobs:
                if job["status"] != "needs_reconcile":
                    self.request_stop(job["id"], "manual_stop", now=now)
            session_ledger.close_session(db, subject, session, "manual_stop", now=now,
                                         bypass_only=self.bypass_only)
            return dict(target_id=subject, session_key=session, outcome="already_stopped" if already else "stop_requested" if affected else "intent_cancelled", affected_job_ids=affected, reconcile_job_ids=reconcile)
        if kind == "reconcile":
            jobs = self.rows("""SELECT id FROM jobs WHERE (status IN ('needs_reconcile','archive_failed')
                OR id IN (SELECT job_id FROM archive_file_errors))""" + (" AND id=?" if subject else ""), (subject,) if subject else ())
            for job in jobs:
                db.execute("UPDATE archive_file_errors SET retry_at=0 WHERE job_id=?", (job["id"],))
                db.execute("UPDATE jobs SET reconcile_requested=1 WHERE id=?", (job["id"],))
            return dict(job_ids=[j["id"] for j in jobs], outcome="reconcile_requested" if jobs else "not_required")
        if kind == "instance":
            vmindex = int(subject)
            has_enabled = "enabled" in payload and payload["enabled"] is not None
            has_logged = "douyin_logged_in" in payload and payload["douyin_logged_in"] is not None
            if not has_enabled and not has_logged:
                raise ControlError("invalid_parameters", "至少提供一个待更新字段", 422)
            slot = db.execute("SELECT * FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
            if not slot:
                raise ControlError("instance_not_found", "实例不存在", 404)
            if has_enabled:
                enabled = bool(payload["enabled"])
                slot = self._check_instance_control(db, vmindex, enabled)
                if not enabled and slot["reason"] == "not_discovered":
                    db.execute("DELETE FROM instances WHERE vmindex=?", (vmindex,))
                    return dict(vmindex=vmindex, enabled=False, douyin_logged_in=bool(slot["douyin_logged_in"]), cleaned=True)
                if enabled:
                    reason = "android_not_started" if (slot["status"] == "offline" and slot["reason"] in INSTANCE_FAULT_REASONS) else slot["reason"]
                    db.execute("UPDATE instances SET enabled=1,boot_attempts=0,boot_retry_at=0,reason=?,updated_at=? WHERE vmindex=?",
                               (reason, now, vmindex))
                else:
                    db.execute("UPDATE instances SET enabled=0,updated_at=? WHERE vmindex=?", (now, vmindex))
            if has_logged:
                logged = bool(payload["douyin_logged_in"])
                if logged:
                    db.execute("""UPDATE instances SET douyin_logged_in=1,login_expired_at=NULL,
                        login_expired_reason=NULL,updated_at=? WHERE vmindex=?""", (now, vmindex))
                else:
                    db.execute("UPDATE instances SET douyin_logged_in=0,updated_at=? WHERE vmindex=?", (now, vmindex))
            updated = db.execute("SELECT enabled,douyin_logged_in FROM instances WHERE vmindex=?", (vmindex,)).fetchone()
            return dict(vmindex=vmindex, enabled=bool(updated["enabled"]), douyin_logged_in=bool(updated["douyin_logged_in"]), cleaned=False)
        raise ValueError("未知同步命令")
