"""调度端负责场次编号和录像发布。采集台账只认本任务的独占目录。"""
from datetime import datetime, timedelta, timezone
import json
import logging
import math
import os
from pathlib import Path
import re
import stat
import time

from . import quality_decisions, session_ledger, recording_review


log = logging.getLogger(__name__)
BEIJING = timezone(timedelta(hours=8))
RUN = re.compile(r"run_\d+_[a-f0-9]{32}")
CAPTURE = re.compile(r"capture_[a-f0-9]{32}")
SCHEMA = """
CREATE TABLE IF NOT EXISTS recording_anchors (
 recording_root TEXT NOT NULL, anchor_uid TEXT NOT NULL, directory TEXT NOT NULL,
 PRIMARY KEY(recording_root,anchor_uid), UNIQUE(recording_root,directory COLLATE NOCASE)
);
CREATE INDEX IF NOT EXISTS segment_archive_queue ON segments(archive_state,job_id,segment_index);
CREATE TABLE IF NOT EXISTS job_archive_retries (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), process_code INTEGER, context TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS job_rechecks (
 job_id TEXT PRIMARY KEY REFERENCES jobs(id), since REAL NOT NULL, due REAL NOT NULL,
 attempts INTEGER NOT NULL, reason TEXT NOT NULL, journal_size INTEGER
);
CREATE TABLE IF NOT EXISTS archive_file_errors (
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, detail TEXT NOT NULL, retry_at REAL NOT NULL,
 PRIMARY KEY(job_id,segment_index), FOREIGN KEY(job_id,segment_index) REFERENCES segments(job_id,segment_index)
);
CREATE TABLE IF NOT EXISTS archive_preparations (
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, proof TEXT NOT NULL,
 PRIMARY KEY(job_id,segment_index), FOREIGN KEY(job_id,segment_index) REFERENCES segments(job_id,segment_index)
);
CREATE TABLE IF NOT EXISTS session_room_bindings (
 recording_root TEXT NOT NULL, anchor_uid TEXT NOT NULL, room_id TEXT NOT NULL,
 directory TEXT NOT NULL, primary_session_key TEXT NOT NULL,
 first_started_at REAL NOT NULL, created_at REAL NOT NULL,
 PRIMARY KEY(recording_root,anchor_uid,room_id)
);
"""


def component(nickname):
    name = re.sub(r'[<>:"/\\|?*\x00-\x1f]', '_', (nickname or '').strip())[:40].rstrip(' .')
    if not name or name.casefold() == "_录制中":
        return "主播"
    if re.fullmatch(r"CON|PRN|AUX|NUL|(?:COM|LPT)[1-9¹²³]|CONIN\$|CONOUT\$",
                    name.split(".")[0].rstrip(), re.I):
        return "_" + name
    return name


def stable(path):
    return path.is_absolute() and not str(path).startswith("\\\\") and path.resolve() == path


def reserve_directory(parent, name, reserved):
    names = {child.name.casefold() for child in parent.iterdir()} | {n.casefold() for n in reserved}
    suffix = 1
    while True:
        candidate = name if suffix == 1 else f"{name}-{suffix}"
        path = parent / candidate
        if candidate.casefold() not in names:
            try:
                path.mkdir()
                return path
            except FileExistsError:
                pass
        suffix += 1


def continuation_rows(db, target):
    return db.execute("""SELECT j.id,j.recording_root,j.status,a.anchor_uid,a.room_id,r.recording_directory,
        s.session_index,s.raw_path,b.directory,q.job_id AS retry_job FROM jobs j
        LEFT JOIN recording_admissions a ON a.job_id=j.id
        LEFT JOIN recording_sessions r ON r.target_id=j.target_id AND r.session_key=j.session_key
        LEFT JOIN segments s ON s.job_id=j.id
        LEFT JOIN job_archive_retries q ON q.job_id=j.id
        LEFT JOIN session_room_bindings b ON b.recording_root=j.recording_root AND b.anchor_uid=a.anchor_uid AND b.room_id=a.room_id
        WHERE j.target_id=? AND j.room_id=? AND (a.anchor_uid=? OR a.anchor_uid IS NULL)
            AND (s.session_index IS NOT NULL OR j.status='archive_failed') ORDER BY j.rowid,s.segment_index""",
        (target["id"], target["room_id"], target["anchor_uid"])).fetchall()


def continuation_problem(rows, target):
    """暂存按任务独立。成品名只在发布时检查，旧片的清理不影响开录。"""
    seen, directories, roots = set(), set(), set()
    try:
        for row in rows:
            if row["status"] == "archive_failed" and (not row["retry_job"] or not row["recording_root"]
                    or not row["anchor_uid"] or row["room_id"] != target["room_id"] or not row["raw_path"]):
                return "旧任务的退出或原片归属尚未核实"
            if not row["recording_root"]:
                continue
            root = Path(row["recording_root"])
            if root not in roots:
                roots.add(root)
                stage = root / "_录制中"
                if (len(roots) != 1 or not root_available(root) or not stable(stage)
                        or stage.exists() and not stage.is_dir() or not os.access(stage if stage.exists() else root, os.W_OK)):
                    return f"原录像根或暂存目录不可用：{root}"
            for path in (row["recording_directory"], row["directory"]):
                if path:
                    directory = Path(path)
                    if directory not in directories and (directories or not stable(directory)
                            or directory.parent.parent != root):
                        return "本场录像目录绑定冲突"
                    directories.add(directory)
            idx = row["session_index"]
            if not idx or idx in seen:
                return "旧片片号缺失或重复，请核对归档"
            seen.add(idx)
            if row["status"] == "archive_failed":
                source = Path(row["raw_path"])
                if not stable(source) or not source.is_relative_to(task_directory(row)):
                    return "旧片路径或归属无法核实"
    except (OSError, RuntimeError) as exc:
        return f"无法核实旧片路径：{exc}"
    return None


def number(db, job_id, index):
    job = db.execute("SELECT * FROM jobs WHERE id=?", (job_id,)).fetchone()
    if not job or not job["recording_root"]:
        return None
    key = (job["target_id"], job["session_key"])
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session:
        return None
    db.execute("""UPDATE recording_sessions SET recording_root=COALESCE(recording_root,?)
        WHERE target_id=? AND session_key=?""", (job["recording_root"], *key))
    row = db.execute("SELECT session_index FROM segments WHERE job_id=? AND segment_index=?", (job_id, index)).fetchone()
    current = row["session_index"]
    if current is None:
        current = db.execute("""SELECT COALESCE(MAX(s.session_index),0)+1
            FROM segments s JOIN jobs j ON j.id=s.job_id
            LEFT JOIN recording_sessions rs ON rs.target_id=j.target_id AND rs.session_key=j.session_key
            WHERE j.recording_root=? AND rs.anchor_uid=? AND rs.room_id=?""",
            (job["recording_root"], session["anchor_uid"], session["room_id"])).fetchone()[0]
        db.execute("""UPDATE segments SET session_index=?,archive_state=COALESCE(archive_state,'preparing')
            WHERE job_id=? AND segment_index=?""", (current, job_id, index))
    return current


def _ensure_anchor_dir(store, root, anchor_uid, nickname):
    anchor_key = (str(root), anchor_uid)
    anchor = store.row("SELECT directory FROM recording_anchors WHERE recording_root=? AND anchor_uid=?", anchor_key)
    if anchor:
        anchor_dir = root / anchor["directory"]
        if not stable(anchor_dir):
            raise OSError(f"主播目录已指向其他位置：{anchor_dir}")
        anchor_dir.mkdir(exist_ok=True)
        return anchor_dir
    prior = store.row("SELECT directory FROM recording_anchors WHERE anchor_uid=? LIMIT 1", (anchor_uid,))
    reserved = [row["directory"] for row in store.rows(
        "SELECT directory FROM recording_anchors WHERE recording_root=?", (str(root),))]
    anchor_dir = reserve_directory(root, prior["directory"] if prior else component(nickname),
                                   ["_录制中", *reserved])
    with store.transaction() as db:
        existing = db.execute("SELECT directory FROM recording_anchors WHERE recording_root=? AND anchor_uid=?",
                              anchor_key).fetchone()
        if existing:
            candidate = root / existing["directory"]
            if candidate != anchor_dir:
                try:
                    anchor_dir.rmdir()
                except OSError:
                    pass
            candidate.mkdir(exist_ok=True)
            return candidate
        db.execute("INSERT INTO recording_anchors VALUES(?,?,?)", (*anchor_key, anchor_dir.name))
    return anchor_dir


def resolve_room_directory(store, recording_root, anchor_uid, room_id, nickname, started_at, session_key):
    """按 (recording_root, anchor_uid, room_id) 唯一解析或创建场次目录，录像与伴随谁先落盘谁绑定。"""
    root = Path(recording_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    if not stable(root):
        raise ValueError(f"录像根路径无效：{root}")
    bind_key = (str(root), anchor_uid, room_id)
    binding = store.row(
        "SELECT directory FROM session_room_bindings WHERE recording_root=? AND anchor_uid=? AND room_id=?",
        bind_key,
    )
    if binding:
        directory = Path(binding["directory"])
        if not stable(directory) or not directory.is_relative_to(root):
            raise ValueError(f"场次目录已指向其他位置：{directory}")
        directory.parent.mkdir(exist_ok=True)
        directory.mkdir(exist_ok=True, parents=False)
        return directory

    legacy = store.row("""SELECT recording_directory, session_key, started_at FROM recording_sessions
        WHERE recording_root=? AND anchor_uid=? AND room_id=? AND recording_directory IS NOT NULL
        ORDER BY started_at ASC, rowid ASC LIMIT 1""", bind_key)
    if legacy:
        directory = Path(legacy["recording_directory"])
        if not stable(directory) or not directory.is_relative_to(root):
            raise ValueError(f"场次目录已指向其他位置：{directory}")
        directory.parent.mkdir(exist_ok=True)
        directory.mkdir(exist_ok=True, parents=False)
        with store.transaction() as db:
            db.execute("""INSERT OR IGNORE INTO session_room_bindings
                (recording_root,anchor_uid,room_id,directory,primary_session_key,first_started_at,created_at)
                VALUES(?,?,?,?,?,?,?)""",
                (*bind_key, str(directory), legacy["session_key"], legacy["started_at"], time.time()))
        return directory

    anchor_dir = _ensure_anchor_dir(store, root, anchor_uid, nickname)
    room_part = component(room_id)
    name = f"{datetime.fromtimestamp(started_at, BEIJING).strftime('%Y-%m-%d_%H%M')}_{room_part}"
    reserved = [Path(row["recording_directory"]).name for row in store.rows(
        "SELECT recording_directory FROM recording_sessions WHERE recording_root=? AND recording_directory IS NOT NULL",
        (str(root),)) if Path(row["recording_directory"]).parent == anchor_dir]
    reserved.extend(Path(row["directory"]).name for row in store.rows(
        "SELECT directory FROM session_room_bindings WHERE recording_root=?",
        (str(root),)) if Path(row["directory"]).parent == anchor_dir)
    directory = reserve_directory(anchor_dir, name, reserved)
    now = time.time()
    with store.transaction() as db:
        existing = db.execute(
            "SELECT directory FROM session_room_bindings WHERE recording_root=? AND anchor_uid=? AND room_id=?",
            bind_key,
        ).fetchone()
        if existing:
            bound = Path(existing["directory"])
            if bound != directory:
                try:
                    directory.rmdir()
                except OSError:
                    pass
            bound.parent.mkdir(exist_ok=True)
            bound.mkdir(exist_ok=True, parents=False)
            return bound
        db.execute("""INSERT INTO session_room_bindings
            (recording_root,anchor_uid,room_id,directory,primary_session_key,first_started_at,created_at)
            VALUES(?,?,?,?,?,?,?)""",
            (*bind_key, str(directory), session_key, started_at, now))
    return directory


def directory_for(store, job):
    key = (job["target_id"], job["session_key"])
    session = store.row("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key)
    if not session or session["recording_root"] != job["recording_root"]:
        raise ValueError("缺少对应原录像根的场次")
    root = Path(session["recording_root"])
    if session["recording_directory"]:
        directory = Path(session["recording_directory"])
        if not stable(directory) or not directory.is_relative_to(root):
            raise ValueError(f"场次目录已指向其他位置：{directory}")
        directory.parent.mkdir(exist_ok=True)
        directory.mkdir(exist_ok=True, parents=False)
        if session["anchor_uid"] and session["room_id"]:
            with store.transaction() as db:
                db.execute("""INSERT OR IGNORE INTO session_room_bindings
                    (recording_root,anchor_uid,room_id,directory,primary_session_key,first_started_at,created_at)
                    VALUES(?,?,?,?,?,?,?)""",
                    (str(root), session["anchor_uid"], session["room_id"], str(directory),
                     session["session_key"], session["started_at"], time.time()))
        return directory
    directory = resolve_room_directory(
        store,
        root,
        session["anchor_uid"],
        session["room_id"],
        session["nickname"],
        session["started_at"],
        session["session_key"],
    )
    with store.transaction() as db:
        db.execute("UPDATE recording_sessions SET recording_directory=? WHERE target_id=? AND session_key=?",
                   (str(directory), *key))
    return directory


def task_directory(job):
    return Path(job["recording_root"]) / "_录制中" / job["id"]


def location(store, job, index):
    return store.row("""SELECT s.archive_state,s.session_index,s.archive_path,s.archive_identity,s.raw_path,s.terminal_path,s.file_path,s.status,
        j.id,j.recording_root,r.recording_directory,r.recording_root AS session_root
        FROM segments s JOIN jobs j ON j.id=s.job_id LEFT JOIN recording_sessions r
            ON r.target_id=j.target_id AND r.session_key=j.session_key
        WHERE s.job_id=? AND s.segment_index=?""", (job, index))


def capture_record(job, directory):
    if (not stable(directory) or directory.parent.parent != task_directory(job)
            or not RUN.fullmatch(directory.parent.name) or not CAPTURE.fullmatch(directory.name)):
        raise ValueError("不属于该任务的采集目录")
    marker = directory / "capture.json"
    if not stable(marker):
        raise ValueError("采集台账路径变化")
    value = json.loads(marker.read_text(encoding="utf-8"))
    if (value["job_id"] != job["id"] or value["run_id"] != directory.parent.name
            or (job["worker_run_id"] and value["run_id"] != job["worker_run_id"])
            or value["directory"] != str(directory) or value["pattern"] != "part_%06d.mp4"
            or value["room_id"] != job["room_id"] or value["anchor_uid"] != job["anchor_uid"]
            or type(value["generation"]) is not int or value["generation"] < 1
            or type(value["start_index"]) is not int or value["start_index"] < 1
            or not math.isfinite(value["registered_at"])):
        raise ValueError("采集台账归属不符")
    return value


def admitted_job(db, job_id):
    return db.execute("""SELECT j.*,a.anchor_uid FROM jobs j
        LEFT JOIN recording_admissions a ON a.job_id=j.id WHERE j.id=?""", (job_id,)).fetchone()


def identity(path):
    if not stable(path):
        raise ValueError(f"文件路径变化：{path}")
    info = path.stat()
    if not stat.S_ISREG(info.st_mode) or info.st_size <= 0 or not info.st_ino:
        raise ValueError(f"无可核对的录像文件：{path}")
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


def hold(db, job_id, index, reason, state="review"):
    db.execute("""UPDATE segment_checks SET phase='held',detail=?,version=version+1
        WHERE job_id=? AND segment_index=? AND phase='reviewing'""", (reason, job_id, index))
    db.execute("""UPDATE segments SET archive_state=?,file_path=NULL,reason=?
        WHERE job_id=? AND segment_index=?""", (state, reason, job_id, index))
    db.execute("DELETE FROM archive_preparations WHERE job_id=? AND segment_index=?", (job_id, index))
    db.execute("DELETE FROM archive_file_errors WHERE job_id=? AND segment_index=?", (job_id, index))
    quality_decisions.recompute(db, job_id, index)


def queue_terminal(db, job_id, index, event, expected=None, tail=False, review_reason=None):
    proof = {k: event[k] for k in ("run_id", "generation_id", "file_path") if event.get(k) is not None}
    proof.update(expected=expected if expected is not None else event.get("decoded_file"), tail=tail)
    db.execute("INSERT OR REPLACE INTO archive_preparations VALUES(?,?,?)", (job_id, index, json.dumps(proof)))
    state = "review_preparing" if review_reason else "preparing"
    db.execute("""UPDATE segments SET archive_state=?,file_path=NULL,reason=COALESCE(?,reason)
        WHERE job_id=? AND segment_index=?""", (state, review_reason, job_id, index))


def terminal(db, job_id, index, event, stamp, now, *, tail=False):
    job = admitted_job(db, job_id)
    if not job["recording_root"]:
        return
    source = Path(event.get("file_path") or "")
    interrupted = event["event"] == "segment_aborted"
    try:
        if event.get("run_id") != job["worker_run_id"] or source.name != f"part_{index:06d}.mp4":
            raise ValueError("切片与采集台账不符")
        clip = db.execute("SELECT * FROM segments WHERE job_id=? AND segment_index=?", (job_id, index)).fetchone()
        if clip["raw_path"] and clip["raw_path"] != str(source):
            raise ValueError("同一切片的开始与终态路径不一致")
        reason = event.get("reason") or ""
        issues = []
        if interrupted and reason.startswith("validation_"):
            issues.append("媒体校验失败（" + reason + "）")
        if interrupted and reason == "fragment_terminal_missing":
            issues.append("缺少切片封口记录")
        flags = {r.get("flag") for r in json.loads(clip["risk_json"] or "[]")}
        status = event.get("room_identity_status")
        if status == "mismatch" or "identity_mismatch" in flags or reason == "runtime_identity_mismatch":
            issues.append("直播间身份不符")
        elif status != "verified" or "identity_unconfirmed" in flags or reason.startswith("runtime_identity"):
            issues.append("直播间身份待核对")
        if issues and "runtime_left_live_page" in (reason, event.get("interruption_reason")):
            issues.insert(0, "录制中离开直播页")
        queue_terminal(db, job_id, index, event, tail=tail, review_reason="，".join(issues) or None)
    except (ValueError, KeyError, TypeError) as exc:
        hold(db, job_id, index, f"{exc}：{source}")


def first_media(directory):
    marker = directory / "capture.verified"
    if not stable(marker):
        raise ValueError("采集身份记录路径变化")
    stamp = float(marker.read_text(encoding="ascii"))
    if not math.isfinite(stamp) or stamp <= 0:
        raise ValueError("开录时刻无效")
    return stamp


def prepare_interrupted_files(store, job_id, now, items):
    """未交接原片使用同一副本台账。文件队列只在抢救结束后接手发布或说明。"""
    import threading
    from src.worker.executor import media_cancel
    from . import media_queue, segment_checks
    cancel = media_cancel.get() or threading.Event()
    errors = []
    for path, (index, expected, generation) in items.items():
        if cancel.is_set():
            raise InterruptedError("主控关停，保留未交接原片")
        key = job_id, index
        with store.transaction() as db:
            row = segment_checks.get(db,key)
            if (not row or row["origin"] not in (None, "salvage") or
                    db.execute("""SELECT 1 FROM events WHERE job_id=? AND kind='segment_handed_off'
                        AND json_extract(payload,'$.segment_index')=?""", key).fetchone()):
                continue
            if not row["phase"]:
                # 只登记实际发现的文件，绝不写入虚构的 Worker 封口事件。
                db.execute("""UPDATE segments SET terminal_path=raw_path,status='aborted',archive_state='checking',
                    ended_at=?,reason='缺少终态，正在抢救原片' WHERE job_id=? AND segment_index=?""", (now,*key))
                db.execute("""INSERT INTO segment_checks(job_id,segment_index,run_id,generation,origin,source,source_id,
                    handoff,phase,verdict,created,original_reason) VALUES(?,?,?,?,'salvage',?,?,?,'ready','aborted',?,?)""",
                    (*key,row["worker_run_id"],generation,str(path),json.dumps(expected),
                     json.dumps(dict(file_path=str(path),run_id=row["worker_run_id"],generation_id=generation,
                                     closed=False)),now,"缺少终态，保留原件及已抢救副本"))
            elif row["phase"] not in ("ready","retry"):
                continue
        media_queue.process(store,key,lambda: now,cancel)
        row = store.row(segment_checks.ROW,key)
        if row["phase"] in ("ready","retry","running"):
            errors.append(f"第 {index} 片 {row['detail'] or '等待抢救进程退出'}")
    if errors:
        raise OSError("，".join(errors))


def recover_unfinished(store, job_id, now):
    """须先完成日志重放并确认 Worker 和采集进程都已退出。"""
    pending = {}
    with store.read_snapshot() as snapshot:
        job = admitted_job(snapshot, job_id)
    if job and job["recording_root"]:
        root = Path(job["recording_root"])
        if not root_available(root):
            raise OSError(f"原录像根不可用：{root}")
        task = task_directory(job)
        captures = []
        directories = task.glob("run_*/capture_*") if stable(task) and task.is_dir() else ()
        for directory in directories:
            try:
                record = capture_record(job, directory)
                stamp = first_media(directory)
                if not record["registered_at"] <= stamp <= now + 2:
                    raise ValueError("采集开录时间超出登记范围")
                captures.append((record["generation"], directory, record, stamp))
            except (FileNotFoundError, ValueError, KeyError, TypeError):
                log.info("保留未能核实的采集目录：%s", directory)
        if len({record["run_id"] for _, _, record, _ in captures}) > 1:
            log.warning("任务 %s 有多份 Worker 运行台账，保留原片等待核对", job_id)
            captures.clear()
        for _, directory, record, stamp in sorted(captures):
            with store.transaction() as db:
                db.execute("UPDATE jobs SET worker_run_id=COALESCE(worker_run_id,?) WHERE id=?",
                           (record["run_id"], job_id))
            index = record["start_index"]
            while True:
                source = directory / f"part_{index:06d}.mp4"
                clip = store.row("SELECT * FROM segments WHERE job_id=? AND segment_index=?", (job_id, index))
                rescue = store.row("""SELECT * FROM segment_checks WHERE job_id=? AND segment_index=?
                    AND origin='salvage' AND phase IN ('ready','retry','running')""", (job_id,index))
                if rescue and rescue["source"] == str(source):
                    pending[source] = (index,json.loads(rescue["source_id"]),rescue["generation"])
                    index += 1
                    continue
                if store.row("""SELECT 1 FROM events WHERE job_id=? AND kind='segment_handed_off'
                        AND json_extract(payload,'$.segment_index')=? UNION ALL
                        SELECT 1 FROM segment_checks WHERE job_id=? AND segment_index=?""",
                        (job_id,index,job_id,index)):
                    index += 1
                    continue
                if clip and (clip["terminal_path"] == str(source) or clip["raw_path"] == str(source)):
                    if clip["status"] != "started":
                        index += 1
                        continue
                if not source.exists():
                    break
                try:
                    info = identity(source)
                    if info[3] / 1_000_000_000 + 1 < record["registered_at"] or clip and (
                        clip["status"] != "started" or clip["raw_path"] != str(source)):
                        break
                    uncertain = clip and any(risk.get("flag") in ("identity_unconfirmed", "identity_mismatch")
                                             for risk in json.loads(clip["risk_json"] or "[]"))
                    with store.transaction() as db:
                        session_ledger.first_segment(db, job_id, stamp, now, True)
                        db.execute("""INSERT OR IGNORE INTO segments(job_id,segment_index,raw_path,created_at,updated_at)
                            VALUES(?,?,?,?,?)""", (job_id, index, str(source), stamp, now))
                        if number(db, job_id, index) is None:
                            break
                        if not uncertain and record.get("media_format") == "fragmented_mp4":
                            pending[source] = (index,info,record["generation"])
                            index += 1
                            continue
                        updated = db.execute("""UPDATE segments SET status='aborted',terminal_path=?,ended_at=?,reason=?
                            WHERE job_id=? AND segment_index=? AND status='started' AND raw_path=?""",
                            (str(source), now, "缺少终态，待核对", job_id, index, str(source)))
                        if updated.rowcount:
                            queue_terminal(db, job_id, index, dict(file_path=str(source), run_id=record["run_id"],
                                generation_id=record["generation"]), expected=info,
                                review_reason="直播间身份待核对，缺少封口事件" if uncertain else None)
                except (FileNotFoundError, ValueError):
                    break
                index += 1
        if pending:
            return pending
        if not root_available(root):
            raise OSError(f"原录像根不可用：{root}")
        with store.transaction() as db:
            db.execute("""UPDATE segments SET reason='缺少终态，原片缺失或归属待核对',archive_state='review'
                       WHERE job_id=? AND status='started' AND NOT EXISTS (
                        SELECT 1 FROM events WHERE events.job_id=segments.job_id AND kind='segment_handed_off'
                        AND json_extract(payload,'$.segment_index')=segments.segment_index)""", (job_id,))
            db.execute("""DELETE FROM archive_file_errors WHERE job_id=? AND segment_index IN
                (SELECT segment_index FROM segments WHERE job_id=? AND archive_state='review')""", (job_id, job_id))


def recover_recording(store, job_id, now):
    pending = recover_unfinished(store, job_id, now)
    if pending:
        prepare_interrupted_files(store, job_id, now, pending)
        recover_unfinished(store, job_id, now)


def root_available(root):
    try:
        return stat.S_ISDIR(root.stat().st_mode) and stable(root)
    except (FileNotFoundError, NotADirectoryError):
        return False


def retry_file(store, key, state, error):
    with store.transaction() as db:
        db.execute("""INSERT INTO archive_file_errors SELECT job_id,segment_index,?,? FROM segments
            WHERE job_id=? AND segment_index=? AND archive_state=?
            ON CONFLICT(job_id,segment_index) DO UPDATE SET detail=excluded.detail,retry_at=excluded.retry_at""",
                   (str(error), time.time() + 2, *key, state))
    log.warning("任务 %s 第 %s 片待归档：%s", *key, error)


def check_review_owner(store, job, source, capture, info):
    session = store.row("""SELECT room_id,anchor_uid FROM recording_sessions
        WHERE target_id=? AND session_key=?""", (job["target_id"], job["session_key"]))
    if not session or (session["room_id"], session["anchor_uid"]) != (job["room_id"], job["anchor_uid"]):
        raise ValueError("采集台账与录制场次不符")
    changed = store.row("""SELECT 1 FROM events WHERE job_id=? AND kind='segment_measured'
        AND json_extract(payload,'$.segment_index')=? AND json_extract(payload,'$.run_id')=?
        AND json_extract(payload,'$.file_path')=? AND json_extract(payload,'$.generation_id')=?
        AND json_type(payload,'$.decoded_file')='array' AND json_extract(payload,'$.decoded_file')<>json(?)
        LIMIT 1""", (job["job_id"], job["segment_index"], capture["run_id"], str(source),
                     capture["generation"], json.dumps(info)))
    if changed:
        raise ValueError("已测量的原片与当前文件身份不符")


def prepare(store, *, scheduled=False, now=None):
    missing = set()
    now_ts = time.time() if now is None else now
    rows = store.rows("""SELECT s.*,p.proof,j.target_id,j.session_key,j.recording_root,j.worker_run_id,
        j.id,j.room_id,a.anchor_uid FROM segments s JOIN jobs j ON j.id=s.job_id
        LEFT JOIN recording_admissions a ON a.job_id=j.id LEFT JOIN archive_preparations p USING(job_id,segment_index)
        LEFT JOIN archive_file_errors f USING(job_id,segment_index)
        WHERE s.archive_state IN ('preparing','review_preparing') AND (?=0 OR f.retry_at IS NULL OR f.retry_at<=?)
        ORDER BY s.created_at,s.segment_index LIMIT ?""", (scheduled, time.time(), 32 if scheduled else -1))
    for row in rows:
        key = (row["job_id"], row["segment_index"])
        state = row["archive_state"]
        root = Path(row["recording_root"])
        proof = json.loads(row["proof"]) if row["proof"] else None
        source = Path(row["terminal_path"]) if proof else None
        try:
            if state == "review_preparing" and not proof:
                raise ValueError("缺少原片归属记录，保留暂存文件")
            if not root_available(root):
                missing.add(key[0])
                raise OSError(f"原录像根不可用：{root}")
            if proof:
                try:
                    capture = capture_record(row, source.parent)
                    if (proof.get("run_id") != capture["run_id"] or proof["file_path"] != str(source)
                            or proof.get("generation_id", capture["generation"]) != capture["generation"]
                            or key[1] < capture["start_index"] or row["raw_path"] not in (None, str(source))):
                        raise ValueError("切片与采集台账不符")
                    if source.name != f"part_{key[1]:06d}.mp4":
                        raise ValueError("切片文件名与片号不符")
                    info = identity(source)
                    if proof["expected"] is not None and info != proof["expected"]:
                        raise ValueError("原片身份已变化")
                    if proof["expected"] is None or state == "review_preparing" and "generation_id" not in proof:
                        proof["expected"] = info
                        proof["generation_id"] = capture["generation"]
                        saved = json.dumps(proof)
                        with store.transaction() as db:
                            if not db.execute("""UPDATE archive_preparations SET proof=?
                                WHERE job_id=? AND segment_index=? AND proof=?""", (saved, *key, row["proof"])).rowcount:
                                continue
                        row["proof"] = saved
                    if row["session_index"] is None:
                        first = first_media(source.parent)
                        with store.transaction() as db:
                            session_ledger.first_segment(db, key[0], first, now_ts, True)
                            row["session_index"] = number(db, *key)
                            session_ledger.close_session(db, row["target_id"], row["session_key"],
                                                         now=now_ts, merge_grace_sec=store.merge_grace_sec())
                        if row["session_index"] is None:
                            raise ValueError("缺少已核实的场次")
                except FileNotFoundError as exc:
                    if not root_available(root):
                        missing.add(key[0])
                        raise OSError(f"原录像根不可用：{root}") from exc
                    raise ValueError(f"原片或采集台账缺失：{exc.filename or source}") from exc
            if state == "review_preparing":
                check_review_owner(store, row, source, capture, info)
            directory = directory_for(store, row)
            with store.transaction() as db:
                # 访问磁盘期间可能收到封口、风险或冲突事件，只提交原待办的结果。
                current = db.execute("""SELECT s.status,s.session_index,s.raw_path,s.terminal_path,s.risk_json,p.proof FROM segments s
                    LEFT JOIN archive_preparations p USING(job_id,segment_index)
                    WHERE s.job_id=? AND s.segment_index=? AND s.archive_state=?""", (*key, state)).fetchone()
                if (not current or current["proof"] != row["proof"] or current["status"] != row["status"]
                        or current["session_index"] != row["session_index"]):
                    continue
                if proof and (current["raw_path"] not in (None, str(source)) or current["terminal_path"] != str(source)):
                    raise ValueError("同一切片的开始与终态路径不一致")
                if proof and state == "preparing" and any(r.get("flag") in ("identity_mismatch", "identity_unconfirmed")
                                 for r in json.loads(current["risk_json"] or "[]")):
                    db.execute("""UPDATE segments SET archive_state='review_preparing',reason='直播间身份待核对'
                        WHERE job_id=? AND segment_index=?""", key)
                    continue
                if proof:
                    if state == "review_preparing":
                        target = recording_review.destination(directory, row['session_index'])
                        next_state = "review_pending"
                    else:
                        suffix = "-中断" if row["status"] == "aborted" else ""
                        target = directory / f"{row['session_index']:03d}{suffix}.mp4"
                        next_state = "pending"
                    db.execute("""UPDATE segments SET archive_path=?,archive_identity=?,archive_state=?
                        WHERE job_id=? AND segment_index=?""", (str(target), json.dumps(info), next_state, *key))
                    if state == "preparing":
                        db.execute("DELETE FROM archive_preparations WHERE job_id=? AND segment_index=?", key)
                else:
                    db.execute("UPDATE segments SET archive_state=NULL WHERE job_id=? AND segment_index=?", key)
                db.execute("DELETE FROM archive_file_errors WHERE job_id=? AND segment_index=?", key)
        except (ValueError, KeyError, TypeError, RuntimeError) as exc:
            with store.transaction() as db:
                current = db.execute("""SELECT p.proof FROM segments s LEFT JOIN archive_preparations p
                    USING(job_id,segment_index) WHERE s.job_id=? AND s.segment_index=?
                    AND s.archive_state=?""", (*key, state)).fetchone()
                if current and current["proof"] == row["proof"]:
                    hold(db, *key, f"{exc}（{source or root}）")
                    if proof and proof["tail"]:
                        db.execute("UPDATE segments SET status='aborted',is_final=0 WHERE job_id=? AND segment_index=?", key)
        except OSError as exc:
            retry_file(store, key, state, exc)
    return missing


def publish(store, *, scheduled=False, now=None, clock=None):
    """用已提交的意图发布目标。发布记账后才释放原始名字。"""
    missing = prepare(store, scheduled=scheduled, now=now)
    rows = store.rows("""SELECT s.*,j.id,j.target_id,j.session_key,j.recording_root,j.worker_run_id,j.room_id,a.anchor_uid,
        r.recording_directory,p.proof FROM segments s
        JOIN jobs j ON j.id=s.job_id LEFT JOIN archive_file_errors f USING(job_id,segment_index)
        LEFT JOIN recording_admissions a ON a.job_id=j.id LEFT JOIN archive_preparations p ON p.job_id=s.job_id AND p.segment_index=s.segment_index
        JOIN recording_sessions r ON r.target_id=j.target_id AND r.session_key=j.session_key
        WHERE s.archive_state IN ('pending','published','review_pending','review_published')
        AND (?=0 OR f.retry_at IS NULL OR f.retry_at<=?)
        AND ((s.status<>'aborted' AND s.archive_state IN ('pending','published'))
             OR EXISTS (SELECT 1 FROM segment_checks c WHERE c.job_id=s.job_id
                        AND c.segment_index=s.segment_index AND phase='reviewing')
             OR j.status IN ('finished','finished_with_warnings','failed','cancelled'))
        ORDER BY s.updated_at,s.segment_index LIMIT ?""", (scheduled, time.time(), 32 if scheduled else -1))
    for row in rows:
        key = (row["job_id"], row["segment_index"])
        review = row["archive_state"].startswith("review_")
        pending_state = "review_pending" if review else "pending"
        published_state = "review_published" if review else "published"
        try:
            root, source, target = map(Path, (row["recording_root"], row["terminal_path"], row["archive_path"]))
            if not root_available(root):
                missing.add(key[0])
                raise OSError(f"原录像根不可用：{root}")
            expected = json.loads(row["archive_identity"])
            if not all(stable(p) and p.is_relative_to(root) for p in (source, target)):
                raise ValueError("归档路径已变化")
            session_dir = Path(row["recording_directory"])
            if review and target != recording_review.destination(session_dir, row["session_index"]):
                raise ValueError("待核对路径与场次片号不符")
            pending = row["archive_state"] == pending_state
            if review and not row["proof"] and (pending or source.exists()):
                raise ValueError("缺少原片归属记录，保留暂存文件")
            if review and row["proof"] and source.exists():
                proof = json.loads(row["proof"])
                try:
                    capture = capture_record(row, source.parent)
                except FileNotFoundError as exc:
                    raise ValueError("待核对原片缺少已登记的采集台账") from exc
                if (capture["run_id"] != proof["run_id"] or proof["file_path"] != str(source)
                        or proof.get("generation_id", capture["generation"]) != capture["generation"]
                        or row["raw_path"] not in (None, str(source)) or proof["expected"] != expected):
                    raise ValueError("待核对原片的采集归属已变化")
                check_review_owner(store, row, source, capture, expected)
            if pending:
                if source.exists() and identity(source) != expected:
                    raise ValueError("原片身份已变化")
                if review:
                    if not session_dir.is_dir():
                        directory_for(store, row)
                    target.parent.mkdir(exist_ok=True, parents=False)
                try:
                    os.link(source, target)
                except FileExistsError:
                    if source.exists() and not source.samefile(target) and identity(source) == expected:
                        raise OSError(f"目标已被占用，等待按原片号发布：{target}")
                except FileNotFoundError:
                    if not target.exists():
                        if not root_available(root):
                            missing.add(key[0])
                            raise OSError(f"原录像根不可用：{root}")
                        if source.exists():
                            directory_for(store, row)
                            raise OSError(f"录像目录暂不可写：{target.parent}")
                        raise ValueError(f"原片缺失：{source}")
                if identity(target) != expected:
                    raise ValueError("归档目的地已存在不同文件")
                with store.transaction() as db:
                    if not db.execute("""UPDATE segments SET archive_state=?,file_path=?
                        WHERE job_id=? AND segment_index=? AND archive_state=?""",
                        (published_state, None if review else str(target), *key, pending_state)).rowcount:
                        continue
            if review:
                if identity(target) != expected:
                    raise ValueError("待核对原片已变化")
                if not recording_review.write_summary(store, row, session_dir):
                    continue
                # 写说明期间可能收到修正后的风险位置。最后再从已提交的台账核对本次文件和说明。
                if not store.row("""SELECT 1 FROM segments WHERE job_id=? AND segment_index=? AND archive_state=?
                    AND archive_path=? AND archive_identity=? AND terminal_path=? AND file_path IS NULL
                    AND risk_json IS ? AND reason IS ?""", (*key, published_state, str(target), row["archive_identity"],
                                                           str(source), row["risk_json"], row["reason"])):
                    continue
            if source.exists():
                if identity(source) != expected or identity(target) != expected or not source.samefile(target):
                    raise ValueError("暂存文件与正式文件不一致")
                source.unlink()
            elif identity(target) != expected:
                raise ValueError("正式文件身份已变化")
            with store.transaction() as db:
                updated = db.execute("""UPDATE segments SET archive_state=? WHERE job_id=? AND segment_index=? AND archive_state=?
                    AND (?=0 OR risk_json IS ?)""", ("review_saved" if review else "archived", *key, published_state,
                                                     review, row["risk_json"])).rowcount
                if updated:
                    db.execute("DELETE FROM archive_file_errors WHERE job_id=? AND segment_index=?", key)
                    completed = clock() if clock else time.time() if now is None else now
                    quality_decisions.recompute(db, *key)
                    session_ledger.archived(db, row, completed, store.merge_grace_sec())
                    if review:
                        db.execute("""UPDATE segment_checks SET phase='held',detail=CASE WHEN verdict='review'
                            AND detail='已转待核对，原片待归档' THEN '已转待核对，原件已归档' ELSE detail END
                            WHERE job_id=? AND segment_index=? AND phase='reviewing'""", key)
                        db.execute("DELETE FROM archive_preparations WHERE job_id=? AND segment_index=?", key)
        except (ValueError, KeyError, TypeError, FileNotFoundError, RuntimeError) as exc:
            if isinstance(exc, FileNotFoundError):
                try:
                    available = root_available(root)
                except OSError as root_error:
                    retry_file(store, key, row["archive_state"], root_error)
                    continue
                if not available:
                    missing.add(key[0])
                    current = store.row("SELECT archive_state FROM segments WHERE job_id=? AND segment_index=?", key)
                    if current and current["archive_state"] in (pending_state, published_state):
                        retry_file(store, key, current["archive_state"], f"原录像根不可用：{root}")
                    continue
                if row["archive_state"] == published_state:
                    with store.transaction() as db:
                        db.execute("""UPDATE segments SET archive_state=?,file_path=NULL WHERE job_id=?
                            AND segment_index=? AND archive_state=?""", (pending_state, *key, published_state))
                    retry_file(store, key, pending_state, f"归档文件暂不可用，重新核对原片：{target}")
                    continue
            with store.transaction() as db:
                if db.execute("""SELECT 1 FROM segments WHERE job_id=? AND segment_index=?
                    AND archive_state IN (?,?)""", (*key, pending_state, published_state)).fetchone():
                    hold(db, *key, f"{exc}；原片 {row['terminal_path']}；目标 {row['archive_path']}")
        except OSError as exc:
            current = store.row("SELECT archive_state FROM segments WHERE job_id=? AND segment_index=?", key)
            if current and current["archive_state"] in (pending_state, published_state):
                retry_file(store, key, current["archive_state"], exc)
    now_ts = clock() if clock else time.time() if now is None else now
    grace_sec = store.merge_grace_sec()
    with store.transaction() as db:
        for session in list(db.execute("""SELECT target_id,session_key FROM recording_sessions
                                         WHERE status='waiting_archive'""")):
            session_ledger.close_session(db, *session, now=now_ts, merge_grace_sec=grace_sec)
    return missing
