"""模拟器场次收尾无损合卷：确定性装桶、跨表空间准入、串行发布、待核对占位与单批降级直发。"""
from __future__ import annotations

import asyncio
from contextlib import ExitStack
import errno
import json
import logging
import os
from pathlib import Path
import shutil
import threading
import time
from uuid import uuid4

from src.mvp.dep_manager import DependencyManager
from src.origin_stream import GIB, MIB
from src.origin_stream.finalizer_process import ProcessFailure, run_process
from src.origin_stream.segments import folder, source_guard
from src.origin_stream.space import (
    FLOOR,
    WORK_CLEANUP_PENDING_PREFIX,
    admit_volume,
    available,
    disk_free,
    error_code,
    format_exception_detail,
    format_volume_error_detail,
    planned_peak,
    retry,
    sanitize_error_detail,
    used_bytes,
    wake_deferred_volumes,
)
from src.worker import segment_verifier as media
from . import quality_decisions, queries, recording_archive, recording_review
from .baidu_evidence import checked, identity, require
from .upload_platform import BridgeError

logger = logging.getLogger(__name__)

SIM_VOLUME_TARGET_BYTES = 3 * GIB
SIM_VOLUME_MAX_BYTES = 315 * GIB // 100
SIM_VOLUME_MAX_DURATION_SEC = 4 * 3600
SIM_MAX_PARTS = 64

KEY = "target_id=? AND session_key=?"
VOL = KEY + " AND volume_index=?"

SCHEMA = """
CREATE TABLE IF NOT EXISTS simulator_volumes(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, volume_index INTEGER NOT NULL,
 recording_root TEXT NOT NULL COLLATE NOCASE, anchor_uid TEXT NOT NULL, room_id TEXT NOT NULL,
 batch_seq INTEGER NOT NULL DEFAULT 1,
 kind TEXT NOT NULL CHECK(kind IN ('normal','aborted','review')),
 file_name TEXT NOT NULL, file_path TEXT NOT NULL,
 candidate_identity TEXT, file_identity TEXT,
 size_bytes INTEGER, duration_sec REAL, has_audio INTEGER,
 contains_interrupted INTEGER NOT NULL DEFAULT 0,
 degraded_from_merge INTEGER NOT NULL DEFAULT 0,
 source_manifest TEXT NOT NULL, source_count INTEGER NOT NULL,
 verification TEXT, quality_flags_json TEXT NOT NULL DEFAULT '[]',
 state TEXT NOT NULL CHECK(state IN ('planned','preparing','deferred_space','retry_io','published','review_saved','degraded')),
 sources_cleaned INTEGER NOT NULL DEFAULT 0,
 work_dir TEXT UNIQUE, work_owner TEXT,
 planned_peak_bytes INTEGER NOT NULL DEFAULT 0,
 work_dir_used_bytes INTEGER NOT NULL DEFAULT 0,
 io_attempts INTEGER NOT NULL DEFAULT 0, retry_at REAL,
 error_code TEXT, error_detail TEXT, published_at REAL,
 created_at REAL NOT NULL, updated_at REAL NOT NULL,
 PRIMARY KEY(target_id,session_key,volume_index),
 UNIQUE(recording_root,anchor_uid,room_id,volume_index),
 FOREIGN KEY(target_id,session_key) REFERENCES recording_sessions(target_id,session_key)
);
CREATE INDEX IF NOT EXISTS simulator_volumes_due ON simulator_volumes(state,retry_at);
CREATE INDEX IF NOT EXISTS simulator_volumes_session_state ON simulator_volumes(target_id,session_key,state);
CREATE INDEX IF NOT EXISTS simulator_volumes_published ON simulator_volumes(state,published_at);
"""


def _volume(store, pk):
    return store.row(f"SELECT * FROM simulator_volumes WHERE {VOL}", pk)


def _sim_unresolved_volumes(db, key) -> bool:
    return bool(db.execute(
        f"""SELECT 1 FROM simulator_volumes WHERE {KEY}
            AND (state IN ('planned','preparing','deferred_space','retry_io','degraded')
                 OR (state='published' AND sources_cleaned=0 AND COALESCE(error_code,'') IN ('','sources_cleanup_retry')))
            LIMIT 1""",
        key,
    ).fetchone())


def has_unassigned_staged(db, key) -> bool:
    return bool(db.execute(
        """SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
           WHERE j.target_id=? AND j.session_key=?
             AND s.volume_index IS NULL
             AND s.archive_state IN ('staged','staged_review')
           LIMIT 1""",
        key,
    ).fetchone())


def has_pending_work(db, key) -> bool:
    return has_unassigned_staged(db, key) or _sim_unresolved_volumes(db, key)


def plan_buckets(
    rows: list[dict],
    *,
    target_bytes: int = SIM_VOLUME_TARGET_BYTES,
    max_bytes: int = SIM_VOLUME_MAX_BYTES,
    max_duration_sec: float = SIM_VOLUME_MAX_DURATION_SEC,
    max_parts: int = SIM_MAX_PARTS,
) -> list[dict]:
    """严格按时间顺序确定性装桶：坏片必断占位，参数变化／体积超限／时长超限必切新卷。"""
    plans: list[dict] = []
    batch: list[dict] = []
    total_bytes = 0
    total_dur = 0.0

    def flush():
        nonlocal batch, total_bytes, total_dur
        if not batch:
            return
        if len(batch) == 1 and batch[0]["status"] == "aborted":
            kind = "aborted"
        else:
            kind = "normal"
        plans.append(dict(
            kind=kind,
            parts=list(batch),
            contains_interrupted=any(p["status"] == "aborted" for p in batch),
        ))
        batch, total_bytes, total_dur = [], 0, 0.0

    for row in rows:
        if row["archive_state"] == "staged_review":
            flush()
            plans.append(dict(kind="review", parts=[row], contains_interrupted=False))
            continue
        seg_bytes = int(row["size_bytes"] or 0)
        seg_dur = float(row["duration_sec"] or 0.0)
        sig = row.get("signature")
        if batch:
            prev_sig = batch[-1].get("signature")
            sig_mismatch = (sig is None or prev_sig is None or sig != prev_sig)
            over_bytes = total_bytes + seg_bytes > max_bytes
            over_dur = (max_duration_sec > 0 and total_dur + seg_dur > max_duration_sec)
            if sig_mismatch or over_bytes or over_dur:
                flush()
        batch.append(row)
        total_bytes += seg_bytes
        total_dur += seg_dur
        if total_bytes >= target_bytes or len(batch) >= max_parts or (max_duration_sec > 0 and total_dur >= max_duration_sec):
            flush()
    flush()
    return plans


def _segment_source_entry(row: dict) -> dict:
    decoded = json.loads(row["decoded"] or "{}") if row.get("decoded") else {}
    is_review = row["archive_state"] == "staged_review"
    if is_review:
        src_path = row["raw_path"] or row["terminal_path"] or row.get("source")
        src_id = json.loads(row["source_id"]) if row.get("source_id") else None
        size_bytes = int(src_id[2]) if src_id else (Path(src_path).stat().st_size if src_path and Path(src_path).is_file() else 0)
        is_std = False
        sig = None
        dur = float(row["duration_sec"] or 0.0)
        has_audio = None
    else:
        src_path = decoded.get("file_path") or row.get("work") or row["raw_path"]
        src_id = decoded.get("identity")
        size_bytes = int(src_id[2]) if src_id else int(round((row["file_size_mb"] or 0.0) * MIB))
        is_std = bool(decoded.get("is_standard_mp4"))
        sig = tuple(decoded["signature"]) if decoded.get("signature") else None
        dur = float(decoded.get("duration") or row["duration_sec"] or 0.0)
        has_audio = decoded.get("has_audio")
    origin = row.get("playback_origin")
    if origin is None:
        origin = row.get("started_at")
    bounds = decoded.get("bounds") or {}
    video_bounds = bounds.get("video")
    playable_dur = min(dur, video_bounds[1] - video_bounds[0]) if video_bounds and dur > 0 else dur
    ended = (origin + playable_dur) if (origin is not None and playable_dur and playable_dur > 0) else row.get("ended_at")
    return dict(
        job_id=row["job_id"],
        segment_index=int(row["segment_index"]),
        session_index=row.get("session_index"),
        status=row["status"],
        archive_state=row["archive_state"],
        source_path=str(src_path) if src_path else "",
        raw_path=str(row["raw_path"]) if row.get("raw_path") else "",
        work_path=str(row["work"]) if row.get("work") else None,
        source_identity=src_id,
        size_bytes=size_bytes,
        duration_sec=dur,
        playable_duration_sec=playable_dur,
        started_at=origin,
        ended_at=ended,
        media_offset=0.0,
        is_standard_mp4=is_std,
        signature=sig,
        has_audio=has_audio,
        preserve_reason=row.get("preserve_reason"),
        audio_action=decoded.get("audio_action") or "",
        warnings=list(decoded.get("warnings") or []),
        reason=row.get("reason") or row.get("detail") or "",
    )


def _compute_volume_quality_flags(db, manifest: list[dict], total_duration: float | None) -> list[dict]:
    """仅读取经 segment_quality.ignored 过滤后的有效风险，并按实测 media_offset 精准换算卷内秒数。"""
    if not manifest:
        return []
    pairs = list(dict.fromkeys((part["job_id"], int(part["segment_index"])) for part in manifest))
    row_map: dict[tuple[str, int], dict] = {}
    for start in range(0, len(pairs), 200):
        chunk = pairs[start:start + 200]
        ph = ",".join("(?,?)" for _ in chunk)
        flat = [v for pair in chunk for v in pair]
        for r in db.execute(
            f"""SELECT s.job_id, s.segment_index, s.risk_json, s.started_at, s.ended_at, s.duration_sec,
                       q.ignored, p.started_at AS playback_origin
                FROM segments s
                LEFT JOIN segment_quality q USING(job_id,segment_index)
                LEFT JOIN segment_playback p USING(job_id,segment_index)
                WHERE (s.job_id, s.segment_index) IN (VALUES {ph})""",
            flat,
        ):
            row_map[(r["job_id"], int(r["segment_index"]))] = r
    flags: list[dict] = []
    for part in manifest:
        row = row_map.get((part["job_id"], int(part["segment_index"])))
        if not row:
            continue
        effective_risks = quality_decisions.effective(row)
        if not effective_risks:
            continue
        origin = row["playback_origin"] if row["playback_origin"] is not None else part.get("started_at")
        seg_dur = part.get("duration_sec") or row["duration_sec"]
        seg_flags = queries.quality_flags(effective_risks, origin, seg_dur, approximate=row["playback_origin"] is None)
        offset_base = float(part.get("media_offset") or 0.0)
        for item in seg_flags:
            shifted = dict(item)
            if shifted.get("offset_sec") is not None:
                new_off = round(offset_base + float(shifted["offset_sec"]), 3)
                if total_duration and total_duration > 0:
                    new_off = min(new_off, round(float(total_duration), 3))
                shifted["offset_sec"] = max(0.0, new_off)
            shifted["source_job_id"] = part["job_id"]
            shifted["source_segment_index"] = int(part["segment_index"])
            flags.append(shifted)
    flags.sort(key=lambda x: (x.get("offset_sec") is None, x.get("offset_sec") or 0.0, x.get("timestamp") or 0.0))
    return flags


def plan_session(
    store,
    key: tuple[str, str],
    *,
    now: float | None = None,
    target_bytes: int = SIM_VOLUME_TARGET_BYTES,
    max_bytes: int = SIM_VOLUME_MAX_BYTES,
    max_duration_sec: float = SIM_VOLUME_MAX_DURATION_SEC,
    max_parts: int = SIM_MAX_PARTS,
) -> list[int]:
    """为本场所有尚未入卷的已核验暂存分段规划确定性卷号并落库。"""
    with store.read_snapshot() as db:
        session = db.execute(f"SELECT * FROM recording_sessions WHERE {KEY}", key).fetchone()
        if not session or not session["recording_root"] or not has_unassigned_staged(db, key):
            return []
        session = dict(session)
    root = Path(session["recording_root"])
    directory = Path(session["recording_directory"]) if session["recording_directory"] else recording_archive.resolve_room_directory(
        store,
        root,
        session["anchor_uid"],
        session["room_id"],
        session["nickname"],
        session["started_at"],
        session["session_key"],
    )
    now_ts = time.time() if now is None else now
    created_indices: list[int] = []
    with store.transaction() as db:
        if not session["recording_directory"]:
            db.execute(
                f"UPDATE recording_sessions SET recording_directory=? WHERE {KEY}",
                (str(directory), *key),
            )
        raw_rows = list(db.execute(
            """SELECT s.*, j.rowid AS job_rowid, c.decoded, c.source, c.source_id, c.work, c.detail,
                      m.preserve_reason, p.started_at AS playback_origin
               FROM segments s
               JOIN jobs j ON j.id=s.job_id
               LEFT JOIN segment_checks c ON c.job_id=s.job_id AND c.segment_index=s.segment_index
               LEFT JOIN media_progress m ON m.job_id=s.job_id AND m.segment_index=s.segment_index
               LEFT JOIN segment_playback p ON p.job_id=s.job_id AND p.segment_index=s.segment_index
               WHERE j.target_id=? AND j.session_key=?
                 AND s.volume_index IS NULL
                 AND s.archive_state IN ('staged','staged_review')
               ORDER BY COALESCE(p.started_at, s.started_at, s.created_at), j.rowid, s.segment_index""",
            key,
        ))
        if not raw_rows:
            return []
        entries = [_segment_source_entry(dict(r)) for r in raw_rows]
        buckets = plan_buckets(
            entries,
            target_bytes=target_bytes,
            max_bytes=max_bytes,
            max_duration_sec=max_duration_sec,
            max_parts=max_parts,
        )
        scope = (str(root), session["anchor_uid"], session["room_id"])
        next_idx = int(db.execute(
            """SELECT COALESCE(MAX(volume_index),0)+1 FROM simulator_volumes
               WHERE recording_root=? AND anchor_uid=? AND room_id=?""",
            scope,
        ).fetchone()[0])
        batch_seq = int(db.execute(
            f"SELECT COALESCE(MAX(batch_seq),0)+1 FROM simulator_volumes WHERE {KEY}",
            key,
        ).fetchone()[0])
        for plan in buckets:
            vol_idx = next_idx
            next_idx += 1
            kind = plan["kind"]
            parts = plan["parts"]
            if kind == "review":
                file_path = recording_review.destination(directory, vol_idx)
                file_name = file_path.name
                work_dir = None
                peak = 0
            else:
                suffix = "-中断" if kind == "aborted" else ""
                file_name = f"{vol_idx:03d}{suffix}.mp4"
                file_path = directory / file_name
                work_dir = str(root / "_录制中" / "sim_work" / uuid4().hex)
                peak = planned_peak([p["size_bytes"] for p in parts])
            manifest = [
                {k: p[k] for k in (
                    "job_id", "segment_index", "session_index", "status", "source_path",
                    "raw_path", "work_path", "source_identity", "size_bytes", "duration_sec",
                    "playable_duration_sec", "started_at", "ended_at", "media_offset",
                    "is_standard_mp4", "has_audio", "preserve_reason", "audio_action", "warnings", "reason",
                )}
                for p in parts
            ]
            db.execute(
                """INSERT INTO simulator_volumes(
                    target_id,session_key,volume_index,recording_root,anchor_uid,room_id,
                    batch_seq,kind,file_name,file_path,source_manifest,source_count,
                    contains_interrupted,state,work_dir,planned_peak_bytes,created_at,updated_at)
                   VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    *key, vol_idx, *scope, batch_seq, kind, file_name, str(file_path),
                    json.dumps(manifest, ensure_ascii=False), len(parts),
                    int(plan["contains_interrupted"]), "planned", work_dir, peak, now_ts, now_ts,
                ),
            )
            for p in parts:
                updated = db.execute(
                    """UPDATE segments SET volume_index=?
                       WHERE job_id=? AND segment_index=? AND volume_index IS NULL""",
                    (vol_idx, p["job_id"], p["segment_index"]),
                ).rowcount
                require(updated == 1, "分段已被其他合卷占用")
            created_indices.append(vol_idx)
    return created_indices


def _work_dir(row, *, create=False) -> Path:
    root = Path(row["recording_root"])
    work = Path(row["work_dir"])
    require(
        work.parent == root / "_录制中" / "sim_work"
        and len(work.name) == 32
        and all(c in "0123456789abcdef" for c in work.name),
        "未登记的模拟器合卷工作目录",
    )
    folder(root, "_录制中", "sim_work", create=create)
    if create:
        if work.exists() and row.get("work_owner"):
            _cleanup_work(row)
        work.mkdir()
    else:
        info = identity(checked(work, directory=True))
        require(row["work_owner"] and info[:2] == json.loads(row["work_owner"]), "工作目录归属不符")
    return work


def _cleanup_work(row):
    if not row.get("work_dir"):
        return
    try:
        work = _work_dir(row)
    except FileNotFoundError:
        return
    allowed = {"manifest.json", "candidate.mp4"}
    files = list(work.iterdir())
    for file in files:
        require(file.name in allowed, "合卷工作目录存在外来文件")
        info = identity(checked(file))
        if file.name == "candidate.mp4" and row["candidate_identity"]:
            require(json.loads(row["candidate_identity"]) == info, "候选成品身份已变化")
    for file in files:
        file.unlink()
    work.rmdir()


def _target_info(row):
    try:
        return identity(checked(Path(row["file_path"])))
    except FileNotFoundError:
        return None


def _notify_companion_and_session(db, key, store, now):
    """每卷发布或清源完成后刷新伴随片单、场次核对版本与收尾状态。"""
    from . import session_ledger
    session_ledger.invalidate_check(db, key)
    sess = db.execute(f"SELECT room_id, anchor_uid FROM recording_sessions WHERE {KEY}", key).fetchone()
    if sess and sess["room_id"]:
        comp = db.execute(f"SELECT 1 FROM companion_sessions WHERE {KEY}", key).fetchone()
        if comp:
            db.execute(
                """INSERT INTO companion_refresh(target_id,room_id,version,retry_at)
                   VALUES(?,?,1,0)
                   ON CONFLICT(target_id,room_id) DO UPDATE SET version=version+1,retry_at=0""",
                (key[0], sess["room_id"]),
            )
    session_ledger.close_session(
        db, *key, now=now, merge_grace_sec=store.merge_grace_sec(),
        new_archive=True, bypass_only=store.bypass_only,
    )


def _prune_empty_job_dirs(root: Path, job_ids: set[str]):
    """本场全部源分段清理完毕后，安全回收已排空的 _录制中/<job_id>/ 目录。"""
    stage_root = root / "_录制中"
    if not stage_root.is_dir():
        return
    for job_id in job_ids:
        job_dir = stage_root / job_id
        if not job_dir.is_dir():
            continue
        # 只要该任务下仍有任何 .mp4 或 .tmp 媒体文件，就不清理目录。
        if any(p.suffix.lower() in (".mp4", ".tmp") for p in job_dir.rglob("*") if p.is_file()):
            continue
        try:
            shutil.rmtree(job_dir)
        except OSError:
            pass


def _clean_published(store, pk, row, now):
    _cleanup_work(row)
    root = Path(row["recording_root"])
    published_path = Path(row["file_path"])
    require(
        published_path.is_file()
        and row["file_identity"]
        and identity(checked(published_path)) == json.loads(row["file_identity"]),
        "正式成片缺失或身份变化，已中止清源",
    )
    manifest = json.loads(row["source_manifest"])
    job_ids: set[str] = set()
    for part in manifest:
        job_ids.add(part["job_id"])
        preserve = bool(part.get("preserve_reason"))
        work_p = Path(part["work_path"]) if part.get("work_path") else None
        raw_p = Path(part["raw_path"]) if part.get("raw_path") else None
        src_p = Path(part["source_path"]) if part.get("source_path") else None
        # 删除本次消耗的修复副本与未要求取证保留的原分段。
        if work_p and work_p.exists() and work_p.is_relative_to(root):
            work_p.unlink()
        if not preserve:
            for candidate in (src_p, raw_p):
                if candidate and candidate.exists() and candidate.is_relative_to(root):
                    try:
                        candidate.unlink()
                    except FileNotFoundError:
                        pass
    with store.transaction() as db:
        db.execute(
            f"""UPDATE simulator_volumes
                SET sources_cleaned=1,work_dir_used_bytes=0,work_owner=NULL,
                    retry_at=NULL,
                    error_code=CASE WHEN error_code IN ('sources_cleanup_retry','sources_cleanup_anomaly') THEN NULL ELSE error_code END,
                    error_detail=CASE WHEN error_code IN ('sources_cleanup_retry','sources_cleanup_anomaly') THEN NULL ELSE error_detail END,
                    updated_at=?
                WHERE {VOL} AND state='published'""",
            (now, *pk),
        )
        # 检查这些任务是否已无任何未清源分段，若已全清则在事务外尝试回收空任务目录。
        prunable: set[str] = set()
        for jid in job_ids:
            active_or_pending = db.execute(
                """SELECT 1 FROM jobs WHERE id=? AND status IN ('pending','starting','running','stopping','needs_reconcile')
                   UNION ALL
                   SELECT 1 FROM segments WHERE job_id=? AND (
                       archive_state NOT IN ('published','review_saved')
                       OR volume_index IS NULL
                       OR EXISTS (
                           SELECT 1 FROM simulator_volumes sv
                           WHERE sv.target_id=(SELECT target_id FROM jobs WHERE id=?)
                             AND sv.session_key=(SELECT session_key FROM jobs WHERE id=?)
                             AND sv.volume_index=segments.volume_index
                             AND sv.sources_cleaned=0
                       )
                   ) LIMIT 1""",
                (jid, jid, jid, jid),
            ).fetchone()
            if not active_or_pending:
                prunable.add(jid)
        wake_deferred_volumes(db, root, now)
        _notify_companion_and_session(db, pk[:2], store, now)
    if prunable:
        _prune_empty_job_dirs(root, prunable)


def _try_cleanup(store, pk, row, now):
    try:
        _clean_published(store, pk, row, now)
    except OSError as exc:
        with store.transaction() as db:
            db.execute(
                f"""UPDATE simulator_volumes
                    SET error_code='sources_cleanup_retry',error_detail=?,retry_at=?,updated_at=?
                    WHERE {VOL} AND state='published'""",
                (format_exception_detail(exc), now + 300, now, *pk),
            )
    except (BridgeError, ValueError) as exc:
        with store.transaction() as db:
            db.execute(
                f"""UPDATE simulator_volumes
                    SET error_code='sources_cleanup_anomaly',error_detail=?,retry_at=NULL,updated_at=?
                    WHERE {VOL} AND state='published'""",
                (format_exception_detail(exc), now, *pk),
            )
            _notify_companion_and_session(db, pk[:2], store, now)


def _publish_review_placeholder(store, pk, row, now):
    """将待核对占位卷原片原子落盘到 待核对/<volume_index:03d>-待核对.mp4 并生成待核对说明.txt。"""
    manifest = json.loads(row["source_manifest"])
    require(len(manifest) == 1, "待核对占位卷只能包含单个源分段")
    part = manifest[0]
    root = Path(row["recording_root"])
    target = Path(row["file_path"])
    session_dir = target.parent.parent
    src = Path(part["source_path"])
    expected = part["source_identity"]
    target.parent.mkdir(parents=True, exist_ok=True)
    if not target.exists():
        require(src.is_file(), f"待核对源分段缺失：{src}")
        actual = identity(checked(src))
        if expected:
            require(actual == expected, "待核对源分段身份变化")
        else:
            expected = actual
        os.link(src, target)
    else:
        actual = identity(checked(target))
        if expected:
            require(actual == expected, "待核对目标位已被其他文件占用")
        else:
            expected = actual
    info = identity(checked(target))
    part["source_identity"] = info
    with store.transaction() as db:
        db.execute(
            f"""UPDATE simulator_volumes
                SET state='review_saved',file_identity=?,candidate_identity=?,size_bytes=?,
                    duration_sec=?,source_manifest=?,sources_cleaned=1,published_at=?,updated_at=?
                WHERE {VOL}""",
            (json.dumps(info), json.dumps(info), info[2], part.get("duration_sec") or 0.0,
             json.dumps(manifest, ensure_ascii=False), now, now, *pk),
        )
        db.execute(
            """UPDATE segments
               SET archive_state='review_saved',archive_path=?,archive_identity=?,file_path=NULL,updated_at=?
               WHERE job_id=? AND segment_index=?""",
            (str(target), json.dumps(info), now, part["job_id"], part["segment_index"]),
        )
        db.execute(
            """UPDATE segment_checks SET source_id=COALESCE(source_id, ?),phase='held',due=NULL
               WHERE job_id=? AND segment_index=?""",
            (json.dumps(info), part["job_id"], part["segment_index"]),
        )
    # 写待核对说明.txt（在事务外写盘，失败将抛 OSError 下轮重试）。
    job_info = dict(
        recording_root=row["recording_root"], anchor_uid=row["anchor_uid"], room_id=row["room_id"],
        job_id=part["job_id"], segment_index=part["segment_index"], session_index=pk[2],
        archive_path=str(target), risk_json=store.row(
            "SELECT risk_json FROM segments WHERE job_id=? AND segment_index=?",
            (part["job_id"], part["segment_index"]),
        )["risk_json"],
        phase="held",
    )
    recording_review.write_summary(store, job_info, session_dir)
    # 待核对原片已硬链接落盘，可安全删掉暂存源路径及残留 work 副本。
    if src.exists() and src != target and src.samefile(target):
        try:
            src.unlink()
        except OSError:
            pass
    if part.get("work_path"):
        wp = Path(part["work_path"])
        if wp.exists() and wp.is_relative_to(root):
            try:
                wp.unlink()
            except OSError:
                pass
    with store.transaction() as db:
        _notify_companion_and_session(db, pk[:2], store, now)


def _finalize_publish(store, pk, row, candidate: Path, result: dict, now, *, degraded=False):
    info = identity(checked(candidate))
    require(info[2] > 0, "候选成品为空")
    manifest = json.loads(row["source_manifest"])
    parts_result = result.get("parts") or []
    if len(parts_result) == len(manifest):
        for entry, pr in zip(manifest, parts_result):
            entry["media_offset"] = float(pr.get("media_offset_sec", 0.0))
            if pr.get("written_duration_sec"):
                entry["written_duration_sec"] = float(pr["written_duration_sec"])
    elif len(manifest) == 1:
        manifest[0]["media_offset"] = 0.0
        manifest[0]["written_duration_sec"] = float(result["duration_sec"])
    target = Path(row["file_path"])
    target.parent.mkdir(parents=True, exist_ok=True)
    with store.transaction() as db:
        flags = _compute_volume_quality_flags(db, manifest, result["duration_sec"])
        db.execute(
            f"""UPDATE simulator_volumes
                SET candidate_identity=?,duration_sec=?,has_audio=?,verification=?,
                    source_manifest=?,quality_flags_json=?,degraded_from_merge=MAX(degraded_from_merge,?),
                    updated_at=?
                WHERE {VOL}""",
            (
                json.dumps(info), float(result["duration_sec"]), int(bool(result["has_audio"])),
                json.dumps(result, ensure_ascii=False), json.dumps(manifest, ensure_ascii=False),
                json.dumps(flags, ensure_ascii=False), int(degraded), now, *pk,
            ),
        )
    row = _volume(store, pk)
    with ExitStack() as guards:
        for entry in manifest:
            p = Path(entry["source_path"])
            if p.exists() and entry.get("source_identity"):
                guards.enter_context(source_guard(p, entry["source_identity"]))
        require(identity(checked(candidate)) == info, "发布前候选文件身份变化")
        if not target.exists():
            os.link(candidate, target)
    target_info = identity(checked(target))
    require(target_info == info, "目标路径异物占用")
    with store.transaction() as db:
        db.execute(
            f"""UPDATE simulator_volumes
                SET state='published',file_identity=?,size_bytes=?,published_at=?,
                    error_code=CASE WHEN degraded_from_merge=1 THEN 'degraded_from_merge' ELSE NULL END,
                    error_detail=CASE WHEN degraded_from_merge=1 THEN '合卷封装失败，已自动降级为逐片标准 MP4 发布' ELSE NULL END,
                    retry_at=NULL,updated_at=?
                WHERE {VOL}""",
            (json.dumps(target_info), target_info[2], now, now, *pk),
        )
        for entry in manifest:
            db.execute(
                """UPDATE segments SET archive_state='published',archive_path=?,archive_identity=?,
                   file_path=?,updated_at=? WHERE job_id=? AND segment_index=?""",
                (str(target), json.dumps(target_info), str(target), now, entry["job_id"], entry["segment_index"]),
            )
            db.execute(
                "UPDATE segment_checks SET phase='archived',due=NULL WHERE job_id=? AND segment_index=? AND phase='staged'",
                (entry["job_id"], entry["segment_index"]),
            )
            quality_decisions.recompute(db, entry["job_id"], entry["segment_index"])
    _try_cleanup(store, pk, _volume(store, pk), now)


def _ffmpeg_single_part_publish(store, pk, row, now, *, probe=None):
    """降级兜底：单段若已是标准 MP4 直接复用，否则用 FFmpeg make_copy 转装标准 MP4 并核验发布。"""
    manifest = json.loads(row["source_manifest"])
    require(len(manifest) == 1, "单段降级发布仅支持单源分段")
    part = manifest[0]
    src = Path(part["source_path"])
    ffprobe = probe or DependencyManager().get_media_tools().ffprobe
    if part.get("is_standard_mp4"):
        cand = src
        res = media.verify_playable_mp4(cand, ffprobe, allow_video_only=True)
    else:
        work = _work_dir(row, create=True)
        owner = identity(checked(work, directory=True))[:2]
        with store.transaction() as db:
            db.execute(f"UPDATE simulator_volumes SET work_owner=? WHERE {VOL}", (json.dumps(owner), *pk))
        cand = work / "candidate.mp4"
        end = media.fragment_end(src, salvage=False)
        media.make_copy(src, cand, ffprobe, end, media.REMUX_TIMEOUT, audio=bool(part.get("has_audio", True)))
        res = media.verify_playable_mp4(cand, ffprobe, allow_video_only=True)
    result_dict = dict(
        duration_sec=float(res.duration),
        has_audio=bool(res.has_audio),
        degraded=True,
        parts=[dict(media_offset_sec=0.0, written_duration_sec=float(res.duration))],
    )
    _finalize_publish(store, pk, _volume(store, pk), cand, result_dict, now, degraded=True)


def _degrade_multi_part_volume(store, pk, row, now):
    """单批多段合卷失败降级：事务内顺延后续未落盘 planned 卷号，逐片用 FFmpeg make_copy 转标准 MP4 发布。"""
    manifest = json.loads(row["source_manifest"])
    k = len(manifest)
    require(k > 1, "单段卷不支持多段降级拆分")
    target_id, session_key, base_idx = pk
    root = Path(row["recording_root"])
    session_dir = Path(row["file_path"]).parent
    scope = (str(root), row["anchor_uid"], row["room_id"])
    probe = DependencyManager().get_media_tools().ffprobe

    # 先清理原失败卷的临时工作目录。
    try:
        _cleanup_work(row)
    except (BridgeError, OSError):
        pass

    # 1. 在单个写事务内顺延排在 base_idx 之后的所有未触盘 planned 卷号（从大到小移位防 UNIQUE 冲突）。
    shift = k - 1
    with store.transaction() as db:
        later = list(db.execute(
            """SELECT target_id, session_key, volume_index, kind, file_path
               FROM simulator_volumes
               WHERE recording_root=? AND anchor_uid=? AND room_id=? AND volume_index>?
               ORDER BY volume_index DESC""",
            (*scope, base_idx),
        ))
        for item in later:
            require(item["volume_index"] > base_idx, "卷号顺延顺序异常")
            # 严格单卷串行推进保证了后续卷尚未发布落盘。
            cur = db.execute(
                f"SELECT state, source_manifest FROM simulator_volumes WHERE {VOL}",
                (item["target_id"], item["session_key"], item["volume_index"]),
            ).fetchone()
            require(cur["state"] in ("planned", "deferred_space"), "后续卷已落盘，不能顺延重编号")
            new_idx = int(item["volume_index"]) + shift
            if item["kind"] == "review":
                new_path = recording_review.destination(session_dir, new_idx)
            else:
                suffix = "-中断" if item["kind"] == "aborted" else ""
                new_path = session_dir / f"{new_idx:03d}{suffix}.mp4"
            db.execute(
                f"""UPDATE simulator_volumes
                    SET volume_index=?,file_name=?,file_path=?,updated_at=?
                    WHERE {VOL}""",
                (new_idx, new_path.name, str(new_path), now,
                 item["target_id"], item["session_key"], item["volume_index"]),
            )
            for p in json.loads(cur["source_manifest"]):
                db.execute(
                    "UPDATE segments SET volume_index=? WHERE job_id=? AND segment_index=?",
                    (new_idx, p["job_id"], p["segment_index"]),
                )

        # 2. 将原 base_idx 改写为第 1 个单段降级卷，并为其余 k-1 段插入单段降级卷。
        for offset_i, part in enumerate(manifest):
            vol_idx = base_idx + offset_i
            kind = "aborted" if part["status"] == "aborted" else "normal"
            suffix = "-中断" if kind == "aborted" else ""
            file_name = f"{vol_idx:03d}{suffix}.mp4"
            file_path = session_dir / file_name
            single_manifest = [dict(part, media_offset=0.0)]
            work_dir = str(root / "_录制中" / "sim_work" / uuid4().hex)
            if offset_i == 0:
                db.execute(
                    f"""UPDATE simulator_volumes
                        SET kind=?,file_name=?,file_path=?,source_manifest=?,source_count=1,
                            contains_interrupted=?,degraded_from_merge=1,state='degraded',
                            work_dir=?,work_owner=NULL,candidate_identity=NULL,
                            planned_peak_bytes=?,work_dir_used_bytes=0,io_attempts=0,
                            retry_at=NULL,error_code='degraded_from_merge',
                            error_detail='合卷封装失败，正在降级按逐片标准 MP4 发布',updated_at=?
                        WHERE {VOL}""",
                    (
                        kind, file_name, str(file_path), json.dumps(single_manifest, ensure_ascii=False),
                        int(kind == "aborted"), work_dir, planned_peak([part["size_bytes"]]), now,
                        target_id, session_key, vol_idx,
                    ),
                )
            else:
                db.execute(
                    """INSERT INTO simulator_volumes(
                        target_id,session_key,volume_index,recording_root,anchor_uid,room_id,
                        batch_seq,kind,file_name,file_path,source_manifest,source_count,
                        contains_interrupted,degraded_from_merge,state,work_dir,planned_peak_bytes,
                        error_code,error_detail,created_at,updated_at)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                    (
                        target_id, session_key, vol_idx, *scope, row["batch_seq"], kind, file_name,
                        str(file_path), json.dumps(single_manifest, ensure_ascii=False), 1,
                        int(kind == "aborted"), 1, "degraded", work_dir, planned_peak([part["size_bytes"]]),
                        "degraded_from_merge", "合卷封装失败，正在降级按逐片标准 MP4 发布", now, now,
                    ),
                )
            db.execute(
                "UPDATE segments SET volume_index=? WHERE job_id=? AND segment_index=?",
                (vol_idx, part["job_id"], part["segment_index"]),
            )

    # 3. 逐片用成熟 FFmpeg make_copy 转装标准 MP4（若已是标准 MP4 副本直接复用）并核验发布。
    for offset_i in range(k):
        sub_pk = (target_id, session_key, base_idx + offset_i)
        _ffmpeg_single_part_publish(store, sub_pk, _volume(store, sub_pk), now, probe=probe)


def _mark_failure(store, pk, code, detail="", now=None, *, cleanup_tag=None):
    row = _volume(store, pk)
    ts = time.time() if now is None else now
    original_code = code
    state, count, when, final_code = retry(
        code, row["io_attempts"], ts, prev_code=row["error_code"],
    )
    prefix = original_code if final_code == "io_retry_exhausted" else None
    formatted = format_volume_error_detail(detail, prefix=prefix, cleanup_tag=cleanup_tag)
    if state == "failed":
        if row["source_count"] > 1 and final_code != "foreign_file_conflict":
            logger.warning("模拟器多段合卷失败耗尽重试，自动降级为逐片标准 MP4 发布 pk=%s code=%s detail=%s",
                           pk, final_code, formatted)
            _degrade_multi_part_volume(store, pk, row, ts)
            return
        # 单段卷遇极端 PyAV 封装失败同样回退一次 FFmpeg make_copy 兜底输出标准 MP4。
        if row["source_count"] == 1 and not row["degraded_from_merge"] and final_code != "foreign_file_conflict":
            try:
                _ffmpeg_single_part_publish(store, pk, row, ts)
                return
            except Exception as fallback_exc:
                formatted = format_volume_error_detail(f"降级直发亦失败: {fallback_exc}", prefix=final_code)
        # 彻底无法发布（例如异物占位）则退回 review_saved/retry_io 挂告警等待处理。
        with store.transaction() as db:
            db.execute(
                f"""UPDATE simulator_volumes
                    SET state='retry_io',io_attempts=?,retry_at=?,error_code=?,error_detail=?,
                        work_dir_used_bytes=0,updated_at=?
                    WHERE {VOL}""",
                (count, ts + 300, final_code, formatted, ts, *pk),
            )
        return
    with store.transaction() as db:
        db.execute(
            f"""UPDATE simulator_volumes
                SET state=?,io_attempts=?,retry_at=?,error_code=?,error_detail=?,
                    work_dir_used_bytes=0,updated_at=?
                WHERE {VOL}""",
            (state, count, when, final_code, formatted, ts, *pk),
        )


def recover_volume(store, pk, *, now=None):
    """主控重启或中途取消后的单卷幂等恢复，绝不覆盖目标路径异物。"""
    row = _volume(store, pk)
    if not row:
        return
    ts = time.time() if now is None else now
    if row["kind"] == "review":
        if row["state"] == "review_saved":
            return
        _publish_review_placeholder(store, pk, row, ts)
        return
    info = _target_info(row)
    if row["state"] == "published":
        if not info or info != json.loads(row["file_identity"] or "null"):
            return
        if not row["sources_cleaned"] and row["error_code"] != "sources_cleanup_anomaly" and (row["retry_at"] or 0) <= ts:
            _try_cleanup(store, pk, row, ts)
        return
    if info and row["candidate_identity"] and info == json.loads(row["candidate_identity"]):
        with store.transaction() as db:
            db.execute(
                f"""UPDATE simulator_volumes
                    SET state='published',file_identity=?,size_bytes=?,published_at=COALESCE(published_at,?),
                        retry_at=NULL,updated_at=?
                    WHERE {VOL}""",
                (json.dumps(info), info[2], ts, ts, *pk),
            )
            manifest = json.loads(row["source_manifest"])
            for entry in manifest:
                db.execute(
                    """UPDATE segments SET archive_state='published',archive_path=?,archive_identity=?,
                       file_path=?,updated_at=? WHERE job_id=? AND segment_index=?""",
                    (row["file_path"], json.dumps(info), row["file_path"], ts, entry["job_id"], entry["segment_index"]),
                )
        _try_cleanup(store, pk, _volume(store, pk), ts)
        return
    try:
        _cleanup_work(row)
    except (BridgeError, OSError):
        pass
    next_state = "planned" if row["state"] in ("preparing", "degraded") else row["state"]
    with store.transaction() as db:
        db.execute(
            f"""UPDATE simulator_volumes
                SET work_owner=NULL,candidate_identity=NULL,work_dir_used_bytes=0,
                    state=?,retry_at=CASE WHEN ?='planned' THEN 0 ELSE COALESCE(retry_at,0) END,
                    updated_at=?
                WHERE {VOL}""",
            (next_state, next_state, ts, *pk),
        )


def recover_all(store, *, now=None):
    ts = time.time() if now is None else now
    for row in store.rows(
        """SELECT target_id, session_key, volume_index FROM simulator_volumes
           WHERE state IN ('preparing','degraded')
              OR (state='published' AND sources_cleaned=0)
           ORDER BY volume_index"""
    ):
        recover_volume(store, (row["target_id"], row["session_key"], row["volume_index"]), now=ts)


def process_volume(store, pk, check_cancel, *, run=run_process, clock=time.time):
    row = _volume(store, pk)
    now = clock()
    if not row or row["state"] not in ("planned", "preparing", "deferred_space", "retry_io", "degraded") or (row["retry_at"] or 0) > now:
        return False
    if row["kind"] == "review":
        _publish_review_placeholder(store, pk, row, now)
        return True
    root = Path(row["recording_root"])
    manifest = json.loads(row["source_manifest"])
    try:
        # 单段且先前修复已产出标准 MP4 副本：零重写直接硬链接发布。
        if len(manifest) == 1 and manifest[0].get("is_standard_mp4"):
            cand = Path(manifest[0]["source_path"])
            result = dict(
                duration_sec=float(manifest[0]["duration_sec"]),
                has_audio=bool(manifest[0].get("has_audio")),
                zero_rewrite=True,
                parts=[dict(media_offset_sec=0.0, written_duration_sec=float(manifest[0]["duration_sec"]))],
            )
            _finalize_publish(store, pk, row, cand, result, now, degraded=bool(row["degraded_from_merge"]))
            return True

        # 跨表统一空间准入：确保全机原始流＋模拟器同时至多 1 卷处于 preparing。
        if row["state"] != "preparing":
            free_bytes = disk_free(root)
            with store.transaction() as db:
                state, when, code = admit_volume(db, root, row["planned_peak_bytes"], free_bytes, now=now)
                kept_detail = None if state == "preparing" else (
                    row["error_detail"] if WORK_CLEANUP_PENDING_PREFIX in (row["error_detail"] or "") else None
                )
                db.execute(
                    f"""UPDATE simulator_volumes
                        SET state=?,retry_at=?,error_code=?,error_detail=?,candidate_identity=NULL,updated_at=?
                        WHERE {VOL}""",
                    (state, when, code, kept_detail, now, *pk),
                )
                if state != "preparing":
                    return False
            row = _volume(store, pk)

        if available(store, root) < FLOOR:
            raise ProcessFailure("disk_full")
        check_cancel()
        if _target_info(row):
            raise ProcessFailure("foreign_file_conflict")

        sources = []
        for entry in manifest:
            p = Path(entry["source_path"])
            actual = identity(checked(p))
            if entry.get("source_identity"):
                require(actual == entry["source_identity"], "合卷源分段文件身份已变化")
            sources.append(dict(path=str(p), identity=actual))

        # 降级拆分后的单段卷在崩溃恢复或退避重试后直接走 FFmpeg 兜底封装，不再重走失败的 PyAV。
        if row["degraded_from_merge"] and len(manifest) == 1:
            _ffmpeg_single_part_publish(store, pk, row, clock())
            return True

        work = _work_dir(row, create=True)
        owner = identity(checked(work, directory=True))[:2]
        with store.transaction() as db:
            db.execute(f"UPDATE simulator_volumes SET work_owner=?,updated_at=? WHERE {VOL}",
                       (json.dumps(owner), now, *pk))
        m_path = work / "manifest.json"
        with m_path.open("x", encoding="utf-8") as f:
            json.dump(dict(kind="simulator", sources=sources), f)

        def progress(stage):
            used = used_bytes(work)
            with store.transaction() as db:
                db.execute(f"UPDATE simulator_volumes SET work_dir_used_bytes=? WHERE {VOL}", (used, *pk))
            if available(store, root) < FLOOR:
                raise ProcessFailure("disk_full")

        result = run(m_path, progress=progress, check_cancel=check_cancel)
        check_cancel()
        _finalize_publish(store, pk, _volume(store, pk), work / "candidate.mp4", result, clock())
        return True
    except (ProcessFailure, OSError, BridgeError, ValueError) as exc:
        if isinstance(exc, TimeoutError):
            raise
        code = exc.code if isinstance(exc, ProcessFailure) else error_code(exc)
        if code == "shutdown":
            recover_volume(store, pk, now=clock())
            return False
        if isinstance(exc, BridgeError):
            code = "foreign_file_conflict"
        cur = _volume(store, pk)
        detail = sanitize_error_detail(exc.detail) if isinstance(exc, ProcessFailure) else format_exception_detail(exc)
        cleanup_tag = None
        if cur["state"] == "published" or cur["candidate_identity"]:
            recover_volume(store, pk, now=clock())
            if _volume(store, pk)["state"] == "published":
                return True
        elif code != "foreign_file_conflict":
            try:
                _cleanup_work(cur)
                with store.transaction() as db:
                    db.execute(f"UPDATE simulator_volumes SET work_owner=NULL WHERE {VOL}", pk)
            except BridgeError:
                code = "foreign_file_conflict"
            except OSError as cleanup_exc:
                cleanup_tag = f"{WORK_CLEANUP_PENDING_PREFIX}{format_exception_detail(cleanup_exc)}"
        _mark_failure(store, pk, code, detail, now=clock(), cleanup_tag=cleanup_tag)
        return True


def complete_manual_recheck(store, row, result: dict, clock, *, run_finalizer=run_process):
    """人工重新校验救活已落盘待核对原片：按原占位 volume_index 补发标准 MP4，绝不反拆前后旧卷。"""
    now = clock()
    key = (row["target_id"], row["session_key"])
    vol_idx = int(row["volume_index"])
    pk = (*key, vol_idx)
    vol = _volume(store, pk)
    require(vol is not None and vol["kind"] == "review" and vol["state"] == "review_saved", "待核对占位卷状态异常")
    root = Path(vol["recording_root"])
    session_dir = Path(vol["file_path"]).parent.parent
    new_kind = "aborted" if row["verdict"] == "aborted" else "normal"
    suffix = "-中断" if new_kind == "aborted" else ""
    new_name = f"{vol_idx:03d}{suffix}.mp4"
    new_target = session_dir / new_name
    require(not new_target.exists(), "补位正式路径已被其他文件占用")

    verified_file = Path(result.get("file_path") or row["work"] or row["source"])
    verified_info = identity(checked(verified_file))
    is_std = bool(result.get("is_standard_mp4"))
    work = None
    try:
        if is_std:
            cand = verified_file
            pub_result = dict(
                duration_sec=float(result["duration"]),
                has_audio=bool(result["has_audio"]),
                parts=[dict(media_offset_sec=0.0, written_duration_sec=float(result["duration"]))],
            )
        else:
            peak = planned_peak([verified_info[2]])
            if available(store, root) - peak < FLOOR:
                raise OSError(errno.ENOSPC, "磁盘可用空间低于安全水位，暂缓补位封装")
            work = root / "_录制中" / "sim_work" / uuid4().hex
            work.parent.mkdir(parents=True, exist_ok=True)
            work.mkdir()
            m_path = work / "manifest.json"
            m_path.write_text(json.dumps(dict(
                kind="simulator",
                sources=[dict(path=str(verified_file), identity=verified_info)],
            )), encoding="utf-8")
            pub_result = run_finalizer(m_path)
            cand = work / "candidate.mp4"

        cand_info = identity(checked(cand))
        os.link(cand, new_target)
        target_info = identity(checked(new_target))
        require(target_info == cand_info, "补位发布文件身份异常")

        manifest = json.loads(vol["source_manifest"])
        manifest[0].update(
            status=row["verdict"],
            duration_sec=float(pub_result["duration_sec"]),
            playable_duration_sec=float(pub_result["duration_sec"]),
            written_duration_sec=float(pub_result["duration_sec"]),
            media_offset=0.0,
            has_audio=bool(pub_result["has_audio"]),
            is_standard_mp4=True,
        )
        old_review_path = Path(vol["file_path"])
        with store.transaction() as db:
            flags = _compute_volume_quality_flags(db, manifest, pub_result["duration_sec"])
            db.execute(
                f"""UPDATE simulator_volumes
                    SET kind=?,file_name=?,file_path=?,candidate_identity=?,file_identity=?,
                        size_bytes=?,duration_sec=?,has_audio=?,contains_interrupted=?,
                        source_manifest=?,verification=?,quality_flags_json=?,
                        state='published',sources_cleaned=1,published_at=?,updated_at=?,
                        error_code=NULL,error_detail=NULL
                    WHERE {VOL}""",
                (
                    new_kind, new_name, str(new_target), json.dumps(cand_info), json.dumps(target_info),
                    target_info[2], float(pub_result["duration_sec"]), int(bool(pub_result["has_audio"])),
                    int(new_kind == "aborted"), json.dumps(manifest, ensure_ascii=False),
                    json.dumps(pub_result, ensure_ascii=False), json.dumps(flags, ensure_ascii=False),
                    now, now, *pk,
                ),
            )
            db.execute(
                """UPDATE segments SET archive_state='published',archive_path=?,archive_identity=?,
                   file_path=?,status=?,duration_sec=?,file_size_mb=?,reason=?,updated_at=?
                   WHERE job_id=? AND segment_index=?""",
                (
                    str(new_target), json.dumps(target_info), str(new_target), row["verdict"],
                    float(pub_result["duration_sec"]), target_info[2] / MIB,
                    (row["original_reason"] or "中断片") if row["verdict"] == "aborted" else None,
                    now, row["job_id"], row["segment_index"],
                ),
            )
            db.execute(
                """UPDATE segment_checks SET phase='archived',due=NULL,last_error=NULL,
                   detail='重新校验通过，已按原占位号补发' WHERE job_id=? AND segment_index=?""",
                (row["job_id"], row["segment_index"]),
            )
            from . import segment_checks
            if row["verdict"] == "finished":
                segment_checks.decision(db, row, "历史原片手动复验通过", now)
            quality_decisions.recompute(db, row["job_id"], row["segment_index"])
            _notify_companion_and_session(db, key, store, now)
    finally:
        if work and work.exists():
            shutil.rmtree(work, ignore_errors=True)
    if row.get("work") and Path(row["work"]).exists():
        try:
            Path(row["work"]).unlink()
        except OSError:
            pass
    # 刷新待核对说明.txt（保留原件供追溯，标明已复验通过）。
    if old_review_path.exists():
        try:
            recording_review.write_summary(
                store,
                dict(row, phase="archived", archive_path=str(new_target)),
                session_dir,
            )
        except OSError:
            pass


class SimulatorVolumeManager:
    """后台模拟器收尾合卷编排器：单卷串行推进、跨表空间准入与崩溃幂等自愈。"""

    def __init__(
        self,
        store,
        *,
        clock=time.time,
        run_finalizer=run_process,
        poll_interval_sec: float = 2.0,
        target_bytes: int = SIM_VOLUME_TARGET_BYTES,
        max_bytes: int = SIM_VOLUME_MAX_BYTES,
        max_duration_sec: float = SIM_VOLUME_MAX_DURATION_SEC,
        max_parts: int = SIM_MAX_PARTS,
    ):
        self.store = store
        self.clock = clock
        self.run_finalizer = run_finalizer
        self.poll_interval_sec = poll_interval_sec
        self.target_bytes = target_bytes
        self.max_bytes = max_bytes
        self.max_duration_sec = max_duration_sec
        self.max_parts = max_parts
        self.shutdown = threading.Event()
        self._recovered = False

    def _check_cancel(self):
        if self.shutdown.is_set():
            raise ProcessFailure("shutdown")

    def _advance_merge_windows(self):
        from . import session_ledger
        now = self.clock()
        due = """FROM session_merge_windows w
            JOIN recording_sessions s ON s.target_id=w.target_id AND s.session_key=w.session_key
            WHERE s.status='waiting_merge' AND w.grace_until<=?"""
        if not self.store.row("SELECT 1 " + due + " LIMIT 1", (now,)):
            return
        with self.store.transaction() as db:
            for row in list(db.execute("SELECT w.target_id, w.session_key " + due + " ORDER BY w.grace_until, s.started_at", (now,))):
                session_ledger.promote_merge_window(
                    db, row["target_id"], row["session_key"], now=now, bypass_only=self.store.bypass_only,
                )

    def step_once(self) -> bool:
        if self.store is None or self.shutdown.is_set():
            return False
        if not self._recovered:
            recover_all(self.store, now=self.clock())
            self._recovered = True
        self._advance_merge_windows()
        now = self.clock()

        # 1. 为所有处于 merging 状态且尚有未入卷暂存分段的场次规划合卷批次。
        merging = self.store.rows(
            "SELECT target_id, session_key FROM recording_sessions WHERE status='merging' ORDER BY started_at"
        )
        did_work = False
        for sess in merging:
            key = (sess["target_id"], sess["session_key"])
            created = plan_session(
                self.store, key, now=now,
                target_bytes=self.target_bytes, max_bytes=self.max_bytes,
                max_duration_sec=self.max_duration_sec, max_parts=self.max_parts,
            )
            if created:
                did_work = True

        # 2. 清理已发布但遇临时句柄占用尚未清源的卷。
        cleanup_row = self.store.row(
            """SELECT target_id, session_key, volume_index FROM simulator_volumes
               WHERE state='published' AND sources_cleaned=0
                 AND COALESCE(error_code,'')<>'sources_cleanup_anomaly'
                 AND COALESCE(retry_at,0)<=?
               ORDER BY volume_index LIMIT 1""",
            (now,),
        )
        if cleanup_row:
            pk = (cleanup_row["target_id"], cleanup_row["session_key"], cleanup_row["volume_index"])
            _try_cleanup(self.store, pk, _volume(self.store, pk), now)
            return True

        # 3. 严格按同房内 volume_index 从小到大单卷串行推进（保证降级时后续卷均未落盘）。
        due = self.store.row(
            """SELECT sv.target_id, sv.session_key, sv.volume_index FROM simulator_volumes sv
               WHERE sv.state IN ('planned','preparing','deferred_space','retry_io','degraded')
                 AND COALESCE(sv.retry_at,0)<=?
                 AND NOT EXISTS (
                     SELECT 1 FROM simulator_volumes prev
                     WHERE prev.recording_root=sv.recording_root
                       AND prev.anchor_uid=sv.anchor_uid
                       AND prev.room_id=sv.room_id
                       AND prev.volume_index < sv.volume_index
                       AND prev.state IN ('planned','preparing','deferred_space','retry_io','degraded')
                 )
               ORDER BY sv.created_at ASC, sv.volume_index ASC LIMIT 1""",
            (now,),
        )
        if due:
            pk = (due["target_id"], due["session_key"], due["volume_index"])
            processed = process_volume(
                self.store, pk, self._check_cancel, run=self.run_finalizer, clock=self.clock,
            )
            return bool(processed or did_work)

        # 4. 对所有 merging 但已无待处理卷的场次收口推进终态。
        if merging:
            from . import session_ledger
            with self.store.transaction() as db:
                for sess in merging:
                    key = (sess["target_id"], sess["session_key"])
                    if not has_pending_work(db, key):
                        session_ledger.close_session(
                            db, *key, now=now, merge_grace_sec=self.store.merge_grace_sec(),
                            new_archive=True, bypass_only=self.store.bypass_only,
                        )
                        did_work = True
        return did_work

    async def run(self, stop: asyncio.Event):
        try:
            while not stop.is_set():
                try:
                    did = await asyncio.to_thread(self.step_once)
                except Exception:
                    logger.exception("模拟器合卷后台协程异常（已局部隔离，将退避重试）")
                    did = False
                if stop.is_set():
                    break
                if not did:
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=self.poll_interval_sec)
                    except TimeoutError:
                        pass
        finally:
            self.shutdown.set()
