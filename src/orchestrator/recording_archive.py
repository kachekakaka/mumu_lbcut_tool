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
    return store.row("""SELECT s.archive_state,s.session_index,s.volume_index,s.archive_path,s.archive_identity,s.raw_path,s.terminal_path,s.file_path,s.status,
        j.id,j.target_id,j.session_key,j.recording_root,r.recording_directory,r.recording_root AS session_root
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


def hold(db, job_id, index, reason, state="staged_review"):
    db.execute("""UPDATE segment_checks SET phase='held',detail=?,version=version+1
        WHERE job_id=? AND segment_index=? AND phase='reviewing'""", (reason, job_id, index))
    db.execute("""UPDATE segments SET archive_state=?,file_path=NULL,reason=?
        WHERE job_id=? AND segment_index=?""", (state, reason, job_id, index))
    db.execute("DELETE FROM archive_preparations WHERE job_id=? AND segment_index=?", (job_id, index))
    db.execute("DELETE FROM archive_file_errors WHERE job_id=? AND segment_index=?", (job_id, index))
    quality_decisions.recompute(db, job_id, index)


def queue_terminal(db, job_id, index, event, expected=None, tail=False, review_reason=None):
    """T169：无 segment_checks 路径的极少数残留事件统一落为暂存待核对，不再走旧直发归档队列。"""
    reason = review_reason or "缺少切片核验交接记录，原片待核对"
    hold(db, job_id, index, reason, state="staged_review")


def terminal(db, job_id, index, event, stamp, now, *, tail=False):
    job = admitted_job(db, job_id)
    if not job or not job["recording_root"]:
        return
    reason = event.get("reason") or ("中断片待核对" if event.get("event") == "segment_aborted" else "缺少交接核验，待核对")
    hold(db, job_id, index, reason, state="staged_review")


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

