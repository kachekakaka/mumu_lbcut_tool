"""同盘低频核算与原始流错误分类、脱敏及退避策略。"""
import errno
import json
import os
from pathlib import Path
import re
import shutil
import subprocess

from . import GIB, MIB
from .timeline import MediaInvalid, PayloadMismatch

FLOOR = 10 * GIB
RESUME_FLOOR = 12 * GIB
IO_DELAYS = (15, 30, 60, 120, 300)
TIMEOUT_MAX_RETRIES = 2
TIMEOUT_RETRY_DELAY = 300
FINALIZER_ERROR_DELAYS = (60, 300)
MAX_ERROR_DETAIL_CHARS = 240
WORK_CLEANUP_PENDING_PREFIX = "work_cleanup_pending:"

_URL_RE = re.compile(r"https?://[^\s'\"<>()（）;；,，]+", re.IGNORECASE)
_COOKIE_HEADER_RE = re.compile(r"(?i)\b(set-cookie|cookie)\s*[:=]\s*(?:[^\r\n|]|\|(?!\s))+")
_AUTH_HEADER_RE = re.compile(r"(?i)\b(authorization)\s*[:=]\s*(?:(?:bearer|basic|token)\s+)?[^\s;,&'\"()（）]+")
_BEARER_RE = re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+")
_SECRET_RE = re.compile(r"(?i)([\"']?)\b(token|auth_key|sign|sig|signature|ttwid)\b\1\s*[:=]\s*[\"']?[^\s;,&'\"()（）]+[\"']?")
_WIN_MULTI_PATH_RE = re.compile(r"[A-Za-z]:[\\/](?:[^\\/\r\n：:;,()（）'\"<>|?*]+[\\/])+[^\s：:;,()（）'\"<>|?*]*")
_WIN_SINGLE_PATH_RE = re.compile(r"[A-Za-z]:[\\/][^\s：:;,()（）'\"<>|?*]+")
_POSIX_HOME_PATH_RE = re.compile(r"(?:/(?:Users|home)/[^\s：:;,()（）'\"<>|?*]+)")
_KEEP_BASENAME_EXTS = frozenset((".exe", ".dll", ".mp4", ".flv", ".ts", ".json", ".py"))


def planned_peak(sizes):
    # 多段改单趟直出后不再落盘中间 part*.mp4，峰值空间与单段一致（1.2x + 256 MiB）。
    return (sum(sizes) * 12 + 9) // 10 + 256 * MIB


def used_bytes(work):
    with os.scandir(work) as entries:
        return sum(e.stat(follow_symlinks=False).st_size for e in entries if e.is_file(follow_symlinks=False))


def same_disk(path, root):
    return Path(path or "").drive.casefold() == root.drive.casefold()


def disk_free(root):
    return shutil.disk_usage(root).free


def _remaining_origin_db(db, root):
    rows = db.execute("""SELECT recording_root,planned_peak_bytes,work_dir_used_bytes
        FROM origin_stream_volumes WHERE state='preparing'""").fetchall()
    return sum(max(0, row["planned_peak_bytes"] - row["work_dir_used_bytes"]) for row in rows
               if same_disk(row["recording_root"], root))


def _remaining_sim_volumes_db(db, root):
    rows = db.execute("""SELECT recording_root,planned_peak_bytes,work_dir_used_bytes
        FROM simulator_volumes WHERE state='preparing'""").fetchall()
    return sum(max(0, row["planned_peak_bytes"] - row["work_dir_used_bytes"]) for row in rows
               if same_disk(row["recording_root"], root))


def _remaining_sim_db(db, root):
    # 1A 就地核验健康 fMP4 零全片重拷，仅统计已进入修复/转拷副本（work 非空）的核验预留。
    rows = db.execute("""SELECT c.source_id,j.recording_root FROM segment_checks c JOIN jobs j ON j.id=c.job_id
        WHERE c.phase IN ('ready','running','retry') AND c.work IS NOT NULL AND c.source_id IS NOT NULL""").fetchall()
    return sum(json.loads(row["source_id"])[2] + 64 * MIB for row in rows
               if same_disk(row["recording_root"], root))


def remaining_origin(store, root):
    with store.read_snapshot() as db:
        return _remaining_origin_db(db, root)


def remaining_sim_volumes(store, root):
    with store.read_snapshot() as db:
        return _remaining_sim_volumes_db(db, root)


def remaining_sim(store, root):
    with store.read_snapshot() as db:
        return _remaining_sim_db(db, root) + _remaining_sim_volumes_db(db, root)


def available_from_free(db, root, free_bytes):
    return free_bytes - _remaining_sim_db(db, root) - _remaining_sim_volumes_db(db, root) - _remaining_origin_db(db, root)


def available(store, root):
    with store.read_snapshot() as db:
        return available_from_free(db, root, disk_free(root))


def has_preparing_volume(db) -> bool:
    """跨原始流与模拟器两表检查是否已有在途 preparing 合卷，保证全机单卷临时空间封顶。"""
    return bool(
        db.execute("SELECT 1 FROM origin_stream_volumes WHERE state='preparing' LIMIT 1").fetchone()
        or db.execute("SELECT 1 FROM simulator_volumes WHERE state='preparing' LIMIT 1").fetchone()
    )


def admit_volume(db, root, peak, free_bytes, *, now=None):
    """在短写事务内跨表判定单卷是否可获准进入 preparing。"""
    import time as _time
    ts = _time.time() if now is None else now
    if has_preparing_volume(db):
        return "deferred_space", ts, None
    if available_from_free(db, root, free_bytes) - peak < FLOOR:
        return "deferred_space", ts + 300, "disk_full"
    return "preparing", None, None


def wake_deferred_volumes(db, root, now):
    """清源释放磁盘空间后，立即唤醒同盘等待空间的原始流与模拟器合卷。"""
    root_path = Path(root)
    for table in ("origin_stream_volumes", "simulator_volumes"):
        rows = db.execute(
            f"""SELECT target_id, session_key, volume_index, recording_root
                FROM {table}
                WHERE state='deferred_space' AND COALESCE(retry_at, 0)>?""",
            (now,),
        ).fetchall()
        for r in rows:
            if same_disk(r["recording_root"], root_path):
                db.execute(
                    f"""UPDATE {table} SET retry_at=?
                        WHERE target_id=? AND session_key=? AND volume_index=? AND state='deferred_space'""",
                    (now, r["target_id"], r["session_key"], r["volume_index"]),
                )


async def can_record(store, root, defer):
    if available(store, root) >= FLOOR:
        return True
    await defer(root)
    return available(store, root) >= FLOOR


def _replace_local_path(match):
    raw = match.group(0).rstrip("\\/")
    name = Path(raw.replace("\\", "/")).name
    if Path(name).suffix.lower() in _KEEP_BASENAME_EXTS:
        return name
    return "<path>"


def sanitize_error_detail(text, *, limit=MAX_ERROR_DETAIL_CHARS):
    """剥离 URL、凭据参数（含 Bearer 与多段 Cookie）及本机敏感目录路径，压缩为单行有界排障摘要。"""
    if text is None:
        return ""
    cleaned = str(text)
    cleaned = _URL_RE.sub("<url>", cleaned)
    cleaned = _COOKIE_HEADER_RE.sub(lambda m: f"{m.group(1)}=<redacted>", cleaned)
    cleaned = _AUTH_HEADER_RE.sub(lambda m: f"{m.group(1)}=<redacted>", cleaned)
    cleaned = _BEARER_RE.sub("Bearer <redacted>", cleaned)
    cleaned = _SECRET_RE.sub(lambda m: f"{m.group(2)}=<redacted>", cleaned)
    cleaned = _WIN_MULTI_PATH_RE.sub(_replace_local_path, cleaned)
    cleaned = _WIN_SINGLE_PATH_RE.sub(_replace_local_path, cleaned)
    cleaned = _POSIX_HOME_PATH_RE.sub(_replace_local_path, cleaned)
    cleaned = re.sub(r"[\r\n\t]+", " ", cleaned)
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
    if len(cleaned) > limit:
        return cleaned[: max(1, limit - 1)].rstrip() + "…"
    return cleaned


def compose_error_detail(prefix, detail="", *, limit=MAX_ERROR_DETAIL_CHARS):
    """按 `<prefix>: <脱敏摘要>` 拼装有界错误详情，避免各模块重复手拼。"""
    clean = sanitize_error_detail(detail, limit=limit)
    if not clean or clean == prefix or (":" in prefix and clean in prefix.split(":")):
        return sanitize_error_detail(prefix, limit=limit)
    return sanitize_error_detail(f"{prefix}: {clean}", limit=limit)


def format_volume_error_detail(primary, *, prefix=None, cleanup_tag=None, limit=MAX_ERROR_DETAIL_CHARS):
    """先拼主错误摘要，再以独立分号段附加 work_cleanup_pending 标记，确保标记永不被截断或粘连前缀。"""
    tag = sanitize_error_detail(cleanup_tag, limit=min(96, limit)) if cleanup_tag else ""
    if tag and not tag.startswith(WORK_CLEANUP_PENDING_PREFIX):
        tag = f"{WORK_CLEANUP_PENDING_PREFIX}{tag}"
    body_limit = max(24, limit - len(tag) - 2) if tag else limit
    if prefix:
        body = compose_error_detail(prefix, primary, limit=body_limit)
    else:
        body = sanitize_error_detail(primary, limit=body_limit)
    if tag:
        return f"{body}; {tag}" if body else tag
    return body


def format_exception_detail(exc, *, limit=MAX_ERROR_DETAIL_CHARS):
    """提炼脱敏异常原因，保留关键类名、winerror/errno 与简短上下文。"""
    name = type(exc).__name__
    if type(exc).__module__.startswith("src.origin_stream"):
        msg = sanitize_error_detail(str(exc), limit=limit)
        return msg or name
    if isinstance(exc, subprocess.TimeoutExpired):
        return sanitize_error_detail(f"{name}(timeout={exc.timeout}s)", limit=limit)
    if isinstance(exc, OSError):
        tags = []
        winerr = getattr(exc, "winerror", None)
        if winerr is not None:
            tags.append(f"winerror={winerr}")
        elif exc.errno is not None:
            tags.append(f"errno={exc.errno}")
        head = f"{name}({','.join(tags)})" if tags else name
        raw_msg = exc.strerror if getattr(exc, "strerror", None) else str(exc)
        msg = sanitize_error_detail(raw_msg, limit=limit)
        if msg and msg != head and msg != name:
            return sanitize_error_detail(f"{head}: {msg}", limit=limit)
        return head
    msg = sanitize_error_detail(str(exc), limit=limit)
    if msg and msg != name:
        return sanitize_error_detail(f"{name}: {msg}", limit=limit)
    return name


def _has_timeout_cause(exc):
    seen = set()
    cur = exc
    for _ in range(8):
        if cur is None or id(cur) in seen:
            break
        seen.add(id(cur))
        if isinstance(cur, (TimeoutError, subprocess.TimeoutExpired)):
            return True
        cur = getattr(cur, "__cause__", None) or getattr(cur, "__context__", None)
    return False


def error_code(exc):
    if isinstance(exc, PayloadMismatch):
        return "payload_mismatch"
    if isinstance(exc, MediaInvalid) or (type(exc).__module__.startswith("av.")
                                        and type(exc).__name__ == "InvalidDataError"):
        return "media_invalid"
    if _has_timeout_cause(exc):
        return "timeout_killed"
    if isinstance(exc, FileExistsError):
        return "foreign_file_conflict"
    if isinstance(exc, FileNotFoundError):
        return "source_missing"
    if isinstance(exc, OSError):
        if exc.errno == errno.ENOSPC or getattr(exc, "winerror", None) in (39, 112):
            return "disk_full"
        return "io_error"
    return "finalizer_error"


def retry(code, attempts, now, *, prev_code=None):
    if code == "disk_full":
        return "deferred_space", attempts, now + 300, code
    if code == "timeout_killed":
        # 若此前因 finalizer_error 消耗过重试，首次转为 timeout_killed 时至少给一次 300s 超时重试，
        # 防止 0 次超时重试就直接落入网盘 timeout_killed 白名单；总尝试仍受 len(IO_DELAYS) 封顶。
        timeout_budget = max(TIMEOUT_MAX_RETRIES, min(attempts + 1, len(IO_DELAYS))) if prev_code == "finalizer_error" else TIMEOUT_MAX_RETRIES
        if attempts < timeout_budget:
            return "retry_io", attempts + 1, now + TIMEOUT_RETRY_DELAY, code
        return "failed", attempts, None, code
    if code == "io_error":
        if attempts < len(IO_DELAYS):
            return "retry_io", attempts + 1, now + IO_DELAYS[attempts], code
        code = "io_retry_exhausted"
    elif code == "finalizer_error":
        if attempts < len(FINALIZER_ERROR_DELAYS):
            return "retry_io", attempts + 1, now + FINALIZER_ERROR_DELAYS[attempts], code
        return "failed", attempts, None, code
    return "failed", attempts, None, code
