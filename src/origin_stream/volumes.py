"""按正式目录预占卷号。子进程只写工作目录，发布和恢复始终由主控按身份操作。"""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import threading
import time
from uuid import uuid4

from src.orchestrator.baidu_evidence import checked, identity, require
from src.orchestrator.upload_platform import BridgeError
from .segments import KEY, PART, fault, folder, source_guard, verified_raw
from .space import (
    FLOOR,
    WORK_CLEANUP_PENDING_PREFIX,
    available,
    available_from_free,
    disk_free,
    error_code,
    format_exception_detail,
    format_volume_error_detail,
    planned_peak,
    retry,
    sanitize_error_detail,
    used_bytes,
)
from .finalizer_process import ProcessFailure, run_process

SCHEMA = """
CREATE TABLE IF NOT EXISTS origin_stream_volumes(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, volume_index INTEGER NOT NULL,
 recording_root TEXT NOT NULL COLLATE NOCASE, anchor_uid TEXT NOT NULL, room_id TEXT NOT NULL, epoch INTEGER NOT NULL,
 file_name TEXT NOT NULL, file_path TEXT NOT NULL, candidate_identity TEXT, file_identity TEXT,
 size_bytes INTEGER, duration_sec REAL, has_audio INTEGER, actual_label TEXT, source_manifest TEXT NOT NULL,
 source_count INTEGER NOT NULL, state TEXT NOT NULL, sources_cleaned INTEGER NOT NULL DEFAULT 0,
 work_dir TEXT NOT NULL UNIQUE, work_owner TEXT, planned_peak_bytes INTEGER NOT NULL,
 work_dir_used_bytes INTEGER NOT NULL DEFAULT 0, io_attempts INTEGER NOT NULL DEFAULT 0,
 retry_at REAL, error_code TEXT, error_detail TEXT, published_at REAL, verification TEXT,
 PRIMARY KEY(target_id,session_key,volume_index), UNIQUE(recording_root,anchor_uid,room_id,volume_index),
 FOREIGN KEY(target_id,session_key) REFERENCES origin_stream_sessions(target_id,session_key)
);
CREATE INDEX IF NOT EXISTS origin_due ON origin_stream_volumes(state,retry_at);
CREATE INDEX IF NOT EXISTS origin_volumes_session_state ON origin_stream_volumes(target_id,session_key,state);
"""
VOL = KEY + " AND volume_index=?"
_MANUAL_RECOVERY_LOCK = threading.Lock()


def _volume(store, pk):
    return store.row(f"SELECT * FROM origin_stream_volumes WHERE {VOL}", pk)


def _admission(db, root, peak, free_bytes):
    """在同一个短写事务内仅依据事务外测得的磁盘余量与最新库内预留决定是否预留，避免持写锁执行 disk_usage。"""
    if db.execute("SELECT 1 FROM origin_stream_volumes WHERE state='preparing' LIMIT 1").fetchone():
        return "deferred_space", time.time(), None
    if available_from_free(db, root, free_bytes) - peak < FLOOR:
        return "deferred_space", time.time() + 300, "disk_full"
    return "preparing", None, None


def _destination(row, create=False):
    root = Path(row["recording_root"])
    target = Path(row["file_path"])
    names = target.relative_to(root).parts
    require(len(names) >= 3 and names[-2] == "原始流" and names[-1] == f"{row['volume_index']:03d}.mp4",
            "成品路径不符")
    return folder(root, *names[:-1], create=create) / names[-1]


def reserve(store, key, sources):
    """只在短写事务里确定卷号与分配关系。磁盘余量在写事务外先测算，不在写锁内调用 disk_usage。"""
    require(0 < len(sources) <= 64, "无源段或源段过多")
    session_hint = store.row(f"SELECT recording_root FROM origin_stream_sessions WHERE {KEY}", key)
    require(session_hint is not None, "找不到原始流场次")
    free_root = Path(session_hint["recording_root"])
    free_bytes = disk_free(free_root)
    with store.transaction() as db:
        session = db.execute(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key).fetchone()
        root = Path(session["recording_root"])
        scope = (str(root), session["anchor_uid"], session["room_id"])
        number = db.execute("""SELECT coalesce(max(volume_index),0)+1 FROM origin_stream_volumes
            WHERE recording_root=? AND anchor_uid=? AND room_id=?""", scope).fetchone()[0]
        name = f"{number:03d}.mp4"
        path = Path(session["directory"]) / "原始流" / name
        path.relative_to(root)
        work = root / "_录制中" / "origin_work" / uuid4().hex
        manifest = []
        for row in sources:
            require(db.execute(f"""UPDATE origin_stream_segments SET volume_index=? WHERE {PART}
                AND volume_index IS NULL AND state='ready' AND file_identity=? AND raw_path=?""",
                (number, *key, row["run_seq"], row["part_seq"], row["file_identity"], row["raw_path"])).rowcount,
                "源段已被分配或已变化")
            manifest.append({k: row[k] for k in ("run_seq", "part_seq", "protocol", "raw_path", "file_identity")})
        peak = planned_peak([s["size_bytes"] for s in sources])
        state, when, code = _admission(db, root, peak, free_bytes)
        db.execute("""INSERT INTO origin_stream_volumes(target_id,session_key,volume_index,recording_root,
            anchor_uid,room_id,epoch,file_name,file_path,source_manifest,source_count,state,work_dir,
            planned_peak_bytes,actual_label,retry_at,error_code) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (*key, number, *scope, session["epoch"], name, str(path), json.dumps(manifest), len(sources), state,
             str(work), peak, session["actual_label"], when, code))
        return *key, number


def _work(row, create=False):
    root = Path(row["recording_root"])
    work = Path(row["work_dir"])
    require(work.parent == root / "_录制中" / "origin_work" and len(work.name) == 32
            and all(c in "0123456789abcdef" for c in work.name), "未登记的工作目录")
    folder(root, "_录制中", "origin_work", create=create)
    if create:
        if work.exists() and row.get("work_owner"):
            # 上次失败清理遇文件占用残留的工作目录：先核实归属并复清，再重新创建。
            _cleanup_work(row)
        work.mkdir()
    else:
        info = identity(checked(work, directory=True))
        require(row["work_owner"] and info[:2] == json.loads(row["work_owner"]), "工作目录归属不符")
    return work


def _cleanup_work(row):
    try:
        work = _work(row)
    except FileNotFoundError:
        return
    allowed = {"manifest.json", "candidate.mp4"}
    if row["source_count"] > 1:
        allowed.update(f"part{i:03d}.mp4" for i in range(row["source_count"]))
    files = list(work.iterdir())
    for file in files:
        require(file.name in allowed, "工作目录中存在外来文件")
        info = identity(checked(file))
        if file.name == "candidate.mp4" and row["candidate_identity"]:
            require(json.loads(row["candidate_identity"]) == info, "候选成品已被替换")
    for file in files:
        file.unlink()
    work.rmdir()


def _sources(store, pk, row):
    session = store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", pk[:2])
    for part in json.loads(row["source_manifest"]):
        yield verified_raw(session, part), json.loads(part["file_identity"])


def _notify_session_closed(db, key, store):
    """原始流分卷清源完成或转终态失败时刷新场次核对版本并触发收尾判定。"""
    from src.orchestrator import session_ledger
    session_ledger.invalidate_check(db, key)
    session_ledger.close_session(
        db, *key, now=time.time(), merge_grace_sec=store.merge_grace_sec(),
        new_archive=True, bypass_only=store.bypass_only,
    )


def _clean_published(store, pk, row):
    _cleanup_work(row)
    session = store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", pk[:2])
    for part in json.loads(row["source_manifest"]):
        try:
            raw = verified_raw(session, part)
        except FileNotFoundError:
            continue
        raw.unlink()
    with store.transaction() as db:
        db.execute(f"""UPDATE origin_stream_volumes SET sources_cleaned=1,work_dir_used_bytes=0,
            work_owner=NULL,retry_at=NULL,error_code=NULL,error_detail=NULL
            WHERE {VOL} AND state='published'""", pk)
        _notify_session_closed(db, pk[:2], store)


def _try_cleanup(store, pk, row):
    # 发布已经完成。清源错误不撤销发布，也不允许重复合卷。
    try:
        _clean_published(store, pk, row)
    except OSError as exc:
        with store.transaction() as db:
            db.execute(f"""UPDATE origin_stream_volumes SET error_code='sources_cleanup_retry',error_detail=?,
                retry_at=? WHERE {VOL} AND state='published'""", (format_exception_detail(exc), time.time() + 300, *pk))
    except (BridgeError, ValueError):
        with store.transaction() as db:
            db.execute(f"""UPDATE origin_stream_volumes SET error_code='sources_cleanup_anomaly',retry_at=NULL
                WHERE {VOL} AND state='published'""", pk)
            fault(db, pk[:2], "sources_cleanup_anomaly")
            _notify_session_closed(db, pk[:2], store)


def _published(store, pk, row, info):
    require(row["candidate_identity"] and info == json.loads(row["candidate_identity"]), "目标路径异物占用")
    with store.transaction() as db:
        require(db.execute(f"""UPDATE origin_stream_volumes SET state='published',file_identity=?,
            size_bytes=?,published_at=?,error_code=NULL,error_detail=NULL,retry_at=NULL
            WHERE {VOL} AND state='preparing'""", (json.dumps(info), info[2], time.time(), *pk)).rowcount,
            "成品发布状态异常")
        db.execute(f"UPDATE origin_stream_segments SET state='published' WHERE {VOL}", pk)
    _try_cleanup(store, pk, row)


def publish(store, pk, result):
    row = _volume(store, pk)
    candidate = _work(row) / "candidate.mp4"
    info = identity(checked(candidate))
    require(info[2] > 0, "候选文件为空")
    with store.transaction() as db:
        require(db.execute(f"""UPDATE origin_stream_volumes SET candidate_identity=?,duration_sec=?,
            has_audio=?,verification=? WHERE {VOL} AND state='preparing'""",
            (json.dumps(info), result["duration_sec"], int(result["has_audio"]), json.dumps(result), *pk)).rowcount,
            "卷已停止准备")
        db.execute(f"""UPDATE origin_stream_sessions SET actual_resolution=coalesce(nullif(actual_resolution,''),?)
            WHERE {KEY} AND epoch=?""", (result["resolution"], *pk[:2], row["epoch"]))
    row = _volume(store, pk)
    target = _destination(row, create=True)
    with ExitStack() as guards:
        for path, expected in _sources(store, pk, row):
            guards.enter_context(source_guard(path, expected))
        require(identity(checked(candidate)) == info, "发布前候选身份变化")
        os.link(candidate, target)
    _published(store, pk, row, identity(checked(target)))


def _mark(store, pk, code, detail="", now=None, *, cleanup_tag=None):
    row = _volume(store, pk)
    original_code = code
    state, count, when, code = retry(
        code, row["io_attempts"], time.time() if now is None else now, prev_code=row["error_code"]
    )
    prefix = original_code if code == "io_retry_exhausted" else None
    formatted = format_volume_error_detail(detail, prefix=prefix, cleanup_tag=cleanup_tag)
    with store.transaction() as db:
        db.execute(f"""UPDATE origin_stream_volumes SET state=?,io_attempts=?,retry_at=?,error_code=?,
            error_detail=?,work_dir_used_bytes=0 WHERE {VOL}""", (state, count, when, code, formatted, *pk))
        if state == "failed":
            fault(db, pk[:2], code, formatted)
            db.execute(f"UPDATE origin_stream_segments SET state='failed' WHERE {VOL} AND state!='published'", pk)
            _notify_session_closed(db, pk[:2], store)


def _target_info(row):
    try:
        return identity(checked(_destination(row)))
    except FileNotFoundError:
        return None


def _strip_cleanup_pending(detail):
    if not detail:
        return None
    parts = [part.strip() for part in str(detail).split(";") if part.strip() and not part.strip().startswith("work_cleanup_pending:")]
    return "; ".join(parts) or None


def recover_volume(store, pk):
    """旧进程确认退出后执行。目标身份优先，绝不覆盖同名异物。"""
    row = _volume(store, pk)
    if row["state"] == "failed":
        if row["work_owner"]:
            try:
                _cleanup_work(row)
            except (BridgeError, OSError):
                return
            with store.transaction() as db:
                db.execute(f"""UPDATE origin_stream_volumes SET work_owner=NULL,work_dir_used_bytes=0,
                    error_detail=? WHERE {VOL} AND state='failed'""",
                    (_strip_cleanup_pending(row["error_detail"]), *pk))
        return
    try:
        info = _target_info(row)
        if row["state"] == "published":
            require(info and info == json.loads(row["file_identity"]), "已发布成品变化")
            if (not row["sources_cleaned"] and row["error_code"] != "sources_cleanup_anomaly"
                    and (row["retry_at"] or 0) <= time.time()):
                _try_cleanup(store, pk, row)
        elif info:
            require(row["state"] == "preparing", "意外成品占位")
            _published(store, pk, row, info)
        else:
            list(_sources(store, pk, row))
            _cleanup_work(row)
            # 中断的是已经获准执行的卷。原本在等待磁盘或 IO 重试的卷保留各自的期限。
            if row["state"] == "preparing":
                row.update(state="deferred_space", retry_at=0, error_code=None, error_detail=None)
            with store.transaction() as db:
                db.execute(f"""UPDATE origin_stream_volumes SET work_owner=NULL,candidate_identity=NULL,
                    work_dir_used_bytes=0,state=?,retry_at=?,error_code=?,error_detail=? WHERE {VOL}""",
                    (row["state"], row["retry_at"] or 0, row["error_code"], row["error_detail"], *pk))
    except (BridgeError, ValueError, FileNotFoundError):
        _mark(store, pk, "foreign_file_conflict")


def process_volume(store, pk, check_cancel, *, run=run_process):
    row = _volume(store, pk)
    if row["state"] not in ("preparing", "retry_io", "deferred_space") or (row["retry_at"] or 0) > time.time():
        return
    root = Path(row["recording_root"])
    try:
        if row["state"] != "preparing":
            free_bytes = disk_free(root)
            with store.transaction() as db:
                state, when, code = _admission(db, root, row["planned_peak_bytes"], free_bytes)
                # 若暂未获准进入 preparing 且上次清理残留标记仍在，保留待清理标记不抹除总览告警。
                kept_detail = None if state == "preparing" else (
                    row["error_detail"] if "work_cleanup_pending:" in (row["error_detail"] or "") else None
                )
                db.execute(f"""UPDATE origin_stream_volumes SET state=?,retry_at=?,error_code=?,error_detail=?,
                    candidate_identity=NULL WHERE {VOL}""", (state, when, code, kept_detail, *pk))
                if state != "preparing":
                    return
            row = _volume(store, pk)
        if available(store, root) < FLOOR:
            raise ProcessFailure("disk_full")
        check_cancel()
        if _target_info(row):
            raise ProcessFailure("foreign_file_conflict")
        sources = [dict(path=str(p), identity=v) for p, v in _sources(store, pk, row)]
        work = _work(row, create=True)
        owner = identity(checked(work, directory=True))[:2]
        with store.transaction() as db:
            db.execute(f"UPDATE origin_stream_volumes SET work_owner=? WHERE {VOL}", (json.dumps(owner), *pk))
        manifest = work / "manifest.json"
        with manifest.open("x", encoding="utf-8") as f:
            json.dump(dict(sources=sources), f)

        def progress(stage):
            used = used_bytes(work)
            with store.transaction() as db:
                db.execute(f"UPDATE origin_stream_volumes SET work_dir_used_bytes=? WHERE {VOL}", (used, *pk))
            if available(store, root) < FLOOR:
                raise ProcessFailure("disk_full")

        result = run(manifest, progress=progress, check_cancel=check_cancel)
        check_cancel()
        publish(store, pk, result)
    except (ProcessFailure, OSError, BridgeError, ValueError) as exc:
        if isinstance(exc, TimeoutError):
            # Job 回收本身未确认，不在进程可能存活时清工作目录。
            raise
        code = exc.code if isinstance(exc, ProcessFailure) else error_code(exc)
        if code == "shutdown":
            # 子进程树已回收，复用启动对账处理尚未发布、已连到正式路径和已发布三种状态。
            recover_volume(store, pk)
            return
        if isinstance(exc, BridgeError):
            code = "foreign_file_conflict"
        row = _volume(store, pk)
        detail = sanitize_error_detail(exc.detail) if isinstance(exc, ProcessFailure) else format_exception_detail(exc)
        cleanup_tag = None
        if row["state"] == "published" or row["candidate_identity"]:
            recover_volume(store, pk)
            if _volume(store, pk)["state"] in ("published", "failed"):
                return
        elif code != "foreign_file_conflict":
            try:
                _cleanup_work(row)
                with store.transaction() as db:
                    db.execute(f"UPDATE origin_stream_volumes SET work_owner=NULL WHERE {VOL}", pk)
            except BridgeError:
                code = "foreign_file_conflict"
            except OSError as cleanup_exc:
                # 清理临时目录遇 Windows 文件占用时保留真实失败码，以独立分号段记待清理告警。
                cleanup_tag = f"{WORK_CLEANUP_PENDING_PREFIX}{format_exception_detail(cleanup_exc)}"
        _mark(store, pk, code, detail, cleanup_tag=cleanup_tag)


def _ensure_baidu_not_busy(db, key, busy_delivery_ids=None):
    from src.orchestrator.storage import ControlError
    rows = db.execute(
        "SELECT id, phase FROM baidu_deliveries WHERE target_id=? AND session_key=?",
        key,
    ).fetchall()
    busy_ids = set(busy_delivery_ids or ())
    for item in rows:
        if item["phase"] in ("prepared", "sending") or item["id"] in busy_ids:
            raise ControlError("baidu_delivery_busy", "本场百度网盘正在准备或发单中，请稍后再操作", 409)


def _recompute_session_permanent_error(db, key):
    """手动重试清理失败记录后，按剩余未恢复项重算场次永久异常，避免旧失败码残留。"""
    session = db.execute(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key).fetchone()
    if not session:
        return
    if session["permanent_error_code"] == "stopped_by_user":
        return
    failed_vol = db.execute(
        f"SELECT error_code, error_detail FROM origin_stream_volumes WHERE {KEY} AND state='failed' ORDER BY volume_index LIMIT 1",
        key,
    ).fetchone()
    if failed_vol:
        code = failed_vol["error_code"] or "media_invalid"
        db.execute(
            f"UPDATE origin_stream_sessions SET permanent_error_code=?,permanent_error_detail=?,updated_at=? WHERE {KEY}",
            (code, failed_vol["error_detail"] or code, time.time(), *key),
        )
        return
    failed_seg = db.execute(
        f"""SELECT error_detail FROM origin_stream_segments WHERE {KEY} AND volume_index IS NULL
            AND state IN ('failed','manual_cleaned') ORDER BY run_seq,part_seq LIMIT 1""",
        key,
    ).fetchone()
    if failed_seg:
        detail = failed_seg["error_detail"] or "media_invalid"
        code = detail.split(":", 1)[0].strip() or "media_invalid"
        if code == "truncated_on_crash":
            code = "crash_truncated_segment"
        db.execute(
            f"UPDATE origin_stream_sessions SET permanent_error_code=?,permanent_error_detail=?,updated_at=? WHERE {KEY}",
            (code, detail, time.time(), *key),
        )
        return
    if session["hls_missing_segments"]:
        code = "hls_segments_missed"
    elif session["disk_stopped"]:
        code = "disk_space_stopped"
    elif db.execute(
        f"SELECT 1 FROM origin_stream_segments WHERE {KEY} AND forced_cut_no_entry=1 LIMIT 1",
        key,
    ).fetchone():
        code = "forced_cut_no_entry"
    else:
        code = None
    db.execute(
        f"UPDATE origin_stream_sessions SET permanent_error_code=?,permanent_error_detail=?,updated_at=? WHERE {KEY}",
        (code, code, time.time(), *key),
    )


def _prune_empty_stage_dir(path: Path, recording_root: str) -> None:
    try:
        stage_dir = path.parent
        origin_base = Path(recording_root) / "_录制中" / "origin"
        if stage_dir.parent == origin_base:
            stage_dir.rmdir()
    except OSError:
        pass


def retry_failed_volume(store, key, volume_index: int, *, busy_delivery_ids=None) -> dict:
    """手动重试失败原始流分卷：核实源片完好后复位进既有单写者收尾管线，不动已发投稿/网盘单。"""
    from src.orchestrator.storage import ControlError
    from src.orchestrator import session_ledger

    with _MANUAL_RECOVERY_LOCK:
        pk = (*key, int(volume_index))
        row = _volume(store, pk)
        if not row:
            raise ControlError("origin_volume_not_found", "原始流分卷记录不存在", 404)
        if row["state"] != "failed":
            raise ControlError("origin_volume_not_failed", "仅失败状态的原始流分卷支持重试合卷", 409)
        if row["sources_cleaned"]:
            raise ControlError("origin_sources_cleaned", "该失败分卷的原始源段已被人工清理，无法重试合卷", 409)
        try:
            if _target_info(row):
                raise ControlError("origin_target_occupied", "目标正式成片位置已存在文件，请先核对", 409)
            list(_sources(store, pk, row))
        except FileNotFoundError as exc:
            raise ControlError("origin_source_missing", "失败分卷对应的原始源段文件缺失，无法重试合卷", 409) from exc
        except (BridgeError, ValueError, OSError) as exc:
            raise ControlError("origin_source_invalid", f"原始源段核验失败：{exc}", 409) from exc

        if row["work_owner"]:
            try:
                _cleanup_work(row)
            except (BridgeError, OSError) as exc:
                raise ControlError("origin_work_cleanup_failed", f"清理残留合卷工作目录失败：{exc}", 409) from exc

        now = time.time()
        with store.transaction() as db:
            _ensure_baidu_not_busy(db, key, busy_delivery_ids)
            cur = db.execute(f"SELECT state, sources_cleaned FROM origin_stream_volumes WHERE {VOL}", pk).fetchone()
            if not cur or cur["state"] != "failed" or cur["sources_cleaned"]:
                raise ControlError("origin_volume_changed", "原始流分卷状态已变化，请刷新后重试", 409)
            db.execute(
                f"""UPDATE origin_stream_volumes SET state='deferred_space',retry_at=?,io_attempts=0,
                    error_code=NULL,error_detail=NULL,work_owner=NULL,candidate_identity=NULL,work_dir_used_bytes=0
                    WHERE {VOL} AND state='failed'""",
                (now, *pk),
            )
            db.execute(
                f"UPDATE origin_stream_segments SET state='ready',error_detail=NULL WHERE {VOL} AND state='failed'",
                pk,
            )
            db.execute(
                f"UPDATE origin_stream_sessions SET state='finalizing',updated_at=? WHERE {KEY} AND state='finished'",
                (now, *key),
            )
            _recompute_session_permanent_error(db, key)
            session_ledger.invalidate_check(db, key)
        store.notify_wake()
        return {"retried": True, "volume_index": int(volume_index)}


def cleanup_failed_volume_sources(store, key, volume_index: int, *, busy_delivery_ids=None) -> dict:
    """录制机本机手动清理失败分卷滞留源段：在写事务内原子核验后物理删盘并标 manual_cleaned，与百度核验安全联动。"""
    from src.orchestrator.storage import ControlError
    from src.orchestrator import session_ledger

    with _MANUAL_RECOVERY_LOCK:
        pk = (*key, int(volume_index))
        row = _volume(store, pk)
        if not row:
            raise ControlError("origin_volume_not_found", "原始流分卷记录不存在", 404)
        if row["state"] != "failed":
            raise ControlError("origin_volume_not_failed", "仅失败状态的原始流分卷允许手动清理源段", 409)
        if row["sources_cleaned"]:
            return {"cleaned": True, "already_cleaned": True, "removed_files": 0, "volume_index": int(volume_index)}

        with store.read_snapshot() as db:
            _ensure_baidu_not_busy(db, key, busy_delivery_ids)

        if row["work_owner"]:
            try:
                _cleanup_work(row)
            except (BridgeError, OSError) as exc:
                raise ControlError("origin_work_cleanup_failed", f"清理残留合卷工作目录失败：{exc}", 409) from exc

        cleaned_detail = _strip_cleanup_pending(row["error_detail"])
        removed = 0
        with store.transaction() as db:
            _ensure_baidu_not_busy(db, key, busy_delivery_ids)
            cur = db.execute(f"SELECT * FROM origin_stream_volumes WHERE {VOL}", pk).fetchone()
            if not cur:
                raise ControlError("origin_volume_not_found", "原始流分卷记录不存在", 404)
            if cur["state"] != "failed":
                raise ControlError("origin_volume_changed", "原始流分卷状态已变化，请刷新后重试", 409)
            if cur["sources_cleaned"]:
                return {"cleaned": True, "already_cleaned": True, "removed_files": 0, "volume_index": int(volume_index)}
            session = db.execute(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key).fetchone()
            targets: list[Path] = []
            for part in json.loads(cur["source_manifest"]):
                try:
                    targets.append(verified_raw(session, part))
                except FileNotFoundError:
                    continue
                except (BridgeError, ValueError, OSError) as exc:
                    raise ControlError("origin_source_conflict", f"失败源段身份核验异常，已中止清理：{exc}", 409) from exc
            for path in targets:
                try:
                    path.unlink()
                    removed += 1
                    _prune_empty_stage_dir(path, cur["recording_root"])
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    raise ControlError("origin_cleanup_io_failed", f"删除失败源段文件受阻：{exc}", 409) from exc
            updated = db.execute(
                f"""UPDATE origin_stream_volumes SET sources_cleaned=1,work_owner=NULL,work_dir_used_bytes=0,
                    error_detail=? WHERE {VOL} AND state='failed' AND sources_cleaned=0""",
                (cleaned_detail, *pk),
            ).rowcount
            if updated != 1:
                raise ControlError("origin_volume_changed", "原始流分卷状态已变化，请刷新后重试", 409)
            db.execute(
                f"UPDATE origin_stream_segments SET state='manual_cleaned' WHERE {VOL} AND state='failed'",
                pk,
            )
            session_ledger.invalidate_check(db, key)
        return {"cleaned": True, "already_cleaned": False, "removed_files": removed, "volume_index": int(volume_index)}


def retry_failed_segment(store, key, run_seq: int, part_seq: int, *, busy_delivery_ids=None) -> dict:
    """手动重试未分卷探测失败的原始流源段。"""
    from src.orchestrator.storage import ControlError
    from src.orchestrator import session_ledger

    with _MANUAL_RECOVERY_LOCK:
        part_pk = (*key, int(run_seq), int(part_seq))
        session = store.row(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key)
        seg = store.row(f"SELECT * FROM origin_stream_segments WHERE {PART}", part_pk)
        if not session or not seg:
            raise ControlError("origin_segment_not_found", "原始流源段记录不存在", 404)
        if seg["volume_index"] is not None:
            raise ControlError("origin_segment_has_volume", "该源段已归属分卷，请对对应分卷执行重试合卷", 409)
        if seg["state"] != "failed":
            raise ControlError("origin_segment_not_failed", "仅探测失败的原始流源段支持手动重试", 409)
        try:
            verified_raw(session, seg)
        except FileNotFoundError as exc:
            raise ControlError("origin_source_missing", "原始源段文件缺失，无法重试", 409) from exc
        except (BridgeError, ValueError, OSError) as exc:
            raise ControlError("origin_source_invalid", f"原始源段核验失败：{exc}", 409) from exc

        now = time.time()
        with store.transaction() as db:
            _ensure_baidu_not_busy(db, key, busy_delivery_ids)
            cur = db.execute(f"SELECT state, volume_index FROM origin_stream_segments WHERE {PART}", part_pk).fetchone()
            if not cur or cur["state"] != "failed" or cur["volume_index"] is not None:
                raise ControlError("origin_segment_changed", "源段状态已变化，请刷新后重试", 409)
            db.execute(
                f"""UPDATE origin_stream_segments SET state='ready',signature=NULL,probe_attempts=0,
                    probe_retry_at=NULL,error_detail=NULL WHERE {PART} AND state='failed' AND volume_index IS NULL""",
                part_pk,
            )
            db.execute(
                f"UPDATE origin_stream_sessions SET state='finalizing',updated_at=? WHERE {KEY} AND state='finished'",
                (now, *key),
            )
            _recompute_session_permanent_error(db, key)
            session_ledger.invalidate_check(db, key)
        store.notify_wake()
        return {"retried": True, "run_seq": int(run_seq), "part_seq": int(part_seq)}


def cleanup_failed_segment(store, key, run_seq: int, part_seq: int, *, busy_delivery_ids=None) -> dict:
    """录制机本机手动清理未分卷探测失败的原始流源段：在写事务内原子核验并删盘，防止并发误删重试中源段。"""
    from src.orchestrator.storage import ControlError
    from src.orchestrator import session_ledger

    with _MANUAL_RECOVERY_LOCK:
        part_pk = (*key, int(run_seq), int(part_seq))
        removed = 0
        with store.transaction() as db:
            _ensure_baidu_not_busy(db, key, busy_delivery_ids)
            session = db.execute(f"SELECT * FROM origin_stream_sessions WHERE {KEY}", key).fetchone()
            seg = db.execute(f"SELECT * FROM origin_stream_segments WHERE {PART}", part_pk).fetchone()
            if not session or not seg:
                raise ControlError("origin_segment_not_found", "原始流源段记录不存在", 404)
            if seg["volume_index"] is not None:
                raise ControlError("origin_segment_has_volume", "该源段已归属分卷，请对对应分卷执行清理源段", 409)
            if seg["state"] == "manual_cleaned":
                return {"cleaned": True, "already_cleaned": True, "removed_files": 0, "run_seq": int(run_seq), "part_seq": int(part_seq)}
            if seg["state"] != "failed":
                raise ControlError("origin_segment_not_failed", "仅失败状态的未分卷源段允许手动清理", 409)
            target_path: Path | None = None
            try:
                target_path = verified_raw(session, seg)
            except FileNotFoundError:
                target_path = None
            except (BridgeError, ValueError, OSError) as exc:
                raise ControlError("origin_source_conflict", f"源段身份核验异常，已中止清理：{exc}", 409) from exc
            if target_path is not None:
                try:
                    target_path.unlink()
                    removed = 1
                    _prune_empty_stage_dir(target_path, session["recording_root"])
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    raise ControlError("origin_cleanup_io_failed", f"删除失败源段文件受阻：{exc}", 409) from exc
            updated = db.execute(
                f"""UPDATE origin_stream_segments SET state='manual_cleaned',probe_retry_at=NULL
                    WHERE {PART} AND state='failed' AND volume_index IS NULL""",
                part_pk,
            ).rowcount
            if updated != 1:
                raise ControlError("origin_segment_changed", "源段状态已变化，请刷新后重试", 409)
            session_ledger.invalidate_check(db, key)
        return {"cleaned": True, "already_cleaned": False, "removed_files": removed, "run_seq": int(run_seq), "part_seq": int(part_seq)}

