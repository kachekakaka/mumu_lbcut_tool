"""后台切片核验。每次只领取空闲槽位能处理的工作，等待期间不占线程。"""
from concurrent.futures import ThreadPoolExecutor, wait
import json
import logging
from pathlib import Path
import shutil
import sqlite3
import tempfile
import threading
import time

import psutil

from src.worker import executor, segment_verifier as media
from . import quality_decisions, recording_archive as archive, recording_review, segment_checks as checks, session_ledger

logger = logging.getLogger(__name__)
SLOTS = 2


def source_path(row):
    root, raw, source = map(Path, (row["recording_root"], row["raw_path"], row["source"]))
    if not archive.root_available(root):
        raise OSError("原录像盘不可用")
    if (not root.is_absolute() or str(root) != row["session_root"] or not row["source_id"]
            or row["worker_run_id"] != row["run_id"] or row["anchor_uid"] != row["session_uid"]
            or row["room_id"] != row["session_room"] or raw.name != f"part_{row['segment_index']:06d}.mp4"
            or row["terminal_path"] != str(raw)
            or not source.is_relative_to(root) or not archive.stable(source)):
        raise ValueError("原片路径或归属不明")
    expected = json.loads(row["source_id"])
    if source != raw:
        review_idx = row.get("volume_index") or row.get("session_index")
        if (row["origin"] != "manual" or not row["recording_directory"] or not review_idx or
                source != recording_review.destination(Path(row["recording_directory"]), int(review_idx))):
            raise ValueError("待核对位置与场内卷号不符")
        if raw.exists() and archive.identity(raw) != expected:
            raise ValueError("暂存原件与待核对文件冲突")
    else:
        if not archive.stable(raw):
            raise ValueError("原片路径或归属不明")
        record = archive.capture_record(row, raw.parent)
        if record["generation"] != row["generation"] or row["segment_index"] < record["start_index"]:
            raise ValueError("原片与采集代次不符")
        if row["origin"] == "manual" and row["recording_directory"]:
            review_idx = row.get("volume_index") or row.get("session_index")
            if review_idx:
                saved = recording_review.destination(Path(row["recording_directory"]), int(review_idx))
                if saved.exists() and archive.identity(saved) != expected:
                    raise ValueError("暂存原件与待核对文件冲突")
    if archive.identity(source) != expected:
        raise ValueError("原文件已被替换")
    return source


def available(row):
    try:
        source_path(row)
    except FileNotFoundError as exc:
        return "原文件不存在或已移动" if exc.filename == row["source"] else "采集台账缺失"
    except PermissionError:
        return "原文件访问权限不足"
    except (OSError, ValueError, KeyError, RuntimeError, TypeError) as exc:
        return str(exc)
    return None


def gone(owner):
    if not owner:
        return True
    info = json.loads(owner)
    try:
        return abs(psutil.Process(info["pid"]).create_time() - info["created"]) > .001
    except psutil.NoSuchProcess:
        return True
    except (psutil.Error, OSError, TypeError, KeyError):
        return False


def work_identity(row):
    path = Path(row["work"])
    expected = json.loads(row["work_id"])
    if (not archive.stable(path) or path.parent != Path(row["source"]).parent
            or not path.name.startswith(".check-") or path.suffix != ".tmp"):
        raise ValueError("副本路径已变化")
    stat = path.stat()
    actual = [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns]
    if not stat.st_ino or actual[:len(expected)] != expected:
        raise ValueError("副本已被替换")
    return actual


def key_of(row):
    return row["job_id"], row["segment_index"]


def cleanup(store, row, now):
    """仅清除无需保留的临时工作副本。暂存源片由收尾合卷发布后统一清源。"""
    key = key_of(row)
    try:
        if row["work"]:
            # 若本段已进入 staged 且 decoded 指向该修复副本，则不能删除它（供收尾合卷使用）。
            keep_work = False
            if row["phase"] == "staged" and row["decoded"]:
                try:
                    keep_work = json.loads(row["decoded"]).get("file_path") == row["work"]
                except ValueError:
                    keep_work = False
            if not keep_work:
                try:
                    actual = work_identity(row)
                    if len(json.loads(row["work_id"])) == 2:
                        with store.transaction() as db:
                            db.execute("UPDATE segment_checks SET work_id=? WHERE job_id=? AND segment_index=?",
                                       (json.dumps(actual), *key))
                        row["work_id"] = json.dumps(actual)
                    Path(row["work"]).unlink()
                except FileNotFoundError:
                    pass
    except (OSError, ValueError, RuntimeError) as exc:
        with store.transaction() as db:
            failure = json.dumps(media.problem(exc, "清理副本"))
            db.execute("""UPDATE segment_checks SET cleanup_error=?,due=MAX(COALESCE(due,0),?)
                WHERE job_id=? AND segment_index=? AND attempt=?""",
                (failure, now+15, *key, row["attempt"]))
            db.execute("""UPDATE check_history SET result=json_set(result,'$.cleanup',json(?))
                WHERE job_id=? AND segment_index=? AND attempt=?""", (failure, *key, row["attempt"]))
        return False
    with store.transaction() as db:
        db.execute("UPDATE media_progress SET checkpoint=NULL WHERE job_id=? AND segment_index=?", key)
        if row["phase"] == "staged" and row["work"] and row["decoded"] and json.loads(row["decoded"]).get("file_path") == row["work"]:
            db.execute("""UPDATE segment_checks SET process=NULL,cleanup_at=?,cleanup_error=NULL,due=NULL
                WHERE job_id=? AND segment_index=? AND attempt=?""", (now, *key, row["attempt"]))
        else:
            db.execute("""UPDATE segment_checks SET work=NULL,work_id=NULL,process=NULL,cleanup_at=?,
                cleanup_error=NULL,
                due=CASE WHEN phase IN ('staged','archived','held','reviewing') THEN NULL ELSE due END
                WHERE job_id=? AND segment_index=? AND attempt=?""", (now, *key, row["attempt"]))
    return True


def postpone(store, row, exc, trace, now):
    key = key_of(row)
    error = media.problem(exc)
    reason = error["stage"] + ("超时" if error["kind"] == "timeout" else "：" + error["detail"])
    failed = error["kind"] == "invalid"
    delay = dict(space=60, tool=60, io=15, timeout=5).get(error["kind"], 10)
    with store.transaction() as db:
        current = checks.get(db, key)
        if current["attempt"] != row["attempt"] or current["phase"] != "running":
            return
        process = current["process"]
        reap = error.get("reap") or {}
        if reap.get("exited") is False and reap.get("pid"):
            process = json.dumps(reap)
        db.execute("""UPDATE segment_checks SET phase=?,due=?,first_error=COALESCE(first_error,?),
          last_error=?,trace=?,detail=?,process=?,version=version+? WHERE job_id=? AND segment_index=?""",
          ("review" if failed else "retry", now if failed else now+min(300,delay*min(row["attempt"],8)),
           json.dumps(error), json.dumps(error), json.dumps(trace), reason, process, int(failed), *key))
        db.execute("INSERT OR REPLACE INTO check_history VALUES(?,?,?,?,?)",
                   (*key, row["attempt"], json.dumps(dict(error=error, trace=trace)), now))
        db.execute("UPDATE segments SET reason=? WHERE job_id=? AND segment_index=?",
                   (("待核对，" if failed else "等待复验，") + reason, *key))
        if failed:
            quality_decisions.recompute(db, *key)


def check(store, row, clock, cancel):
    key = key_of(row)
    trace = []
    def owner(pid, created):
        with store.transaction() as db:
            if not db.execute("""UPDATE segment_checks SET process=? WHERE job_id=? AND segment_index=?
                AND phase='running' AND attempt=?""", (json.dumps(dict(pid=pid,created=created)),
                                                        *key, row["attempt"])).rowcount:
                raise InterruptedError("校验已经撤销")
    token, owner_token = media.media_trace.set(trace), executor.media_owner.set(owner)
    try:
        src = source_path(row)
        free = shutil.disk_usage(src.parent).free
        with store.transaction() as db:
            db.execute("UPDATE segment_checks SET free_bytes=? WHERE job_id=? AND segment_index=?", (free, *key))
        resume = json.loads(row["checkpoint"] or "null") if row["work"] else None
        if cancel.is_set():
            raise InterruptedError("主控关停")
        work = None
        info = None
        if resume:
            work = Path(row["work"])
            try:
                info = tuple(work_identity(row))
            except FileNotFoundError:
                source_path(row)
                resume = None
                work = None

        def ensure_work():
            nonlocal work, info
            if work is not None:
                return work
            cur_free = shutil.disk_usage(src.parent).free
            if cur_free < json.loads(row["source_id"])[2] + 64 * 1024 ** 2:
                raise OSError(28, "剩余空间不足，暂停生成修复副本")
            with tempfile.NamedTemporaryFile(prefix=".check-", suffix=".tmp", dir=src.parent, delete=False) as out:
                work = Path(out.name)
            info = media.media_file_identity(work)
            with store.transaction() as db:
                db.execute("UPDATE media_progress SET checkpoint=NULL WHERE job_id=? AND segment_index=?", key)
                db.execute("""UPDATE segment_checks SET work=?,work_id=?,cleanup_at=NULL
                    WHERE job_id=? AND segment_index=? AND attempt=?""", (str(work), json.dumps(info[:2]), *key, row["attempt"]))
            return work

        def checkpoint(state):
            source_path(row)
            if work is None or info is None:
                raise ValueError("缺少修复副本路径")
            output = media.media_file_identity(work)
            if output[:2] != info[:2] or not output[2] and state["stage"] not in ("repair","remove_audio"):
                raise ValueError("整理副本为空或已被替换")
            rewriting = state["stage"] in ("repair","remove_audio")
            with store.transaction() as db:
                if not db.execute("""UPDATE segment_checks SET work_id=?,process=NULL WHERE job_id=?
                        AND segment_index=? AND phase='running' AND attempt=? AND work=?""",
                        (json.dumps(output[:2] if rewriting else output),*key,row["attempt"],str(work))).rowcount:
                    raise InterruptedError("校验已经撤销")
                db.execute("""INSERT INTO media_progress VALUES(?,?,?,?) ON CONFLICT(job_id,segment_index)
                    DO UPDATE SET checkpoint=excluded.checkpoint,
                    preserve_reason=COALESCE(media_progress.preserve_reason,excluded.preserve_reason)""",
                    (*key,json.dumps(state),state.get("preserve")))
            if rewriting and shutil.disk_usage(src.parent).free < 64*1024**2:
                raise OSError(28, "剩余空间不足，暂停音轨修复")
        if store.row("SELECT phase FROM segment_checks WHERE job_id=? AND segment_index=?", key)["phase"] != "running":
            return
        verified = media.prepare_staged_mp4(
            src,
            salvage=not json.loads(row["handoff"]).get("closed", True),
            work_factory=ensure_work,
            work_path=work,
            resume=resume,
            save=checkpoint,
        )
        source_path(row)
        verified_path = Path(verified.verified_path or src)
        if not verified.is_valid or not verified.decoded_file:
            raise ValueError("核验结论缺少已解码文件身份")
        if work is not None and verified_path == work:
            if verified.decoded_file[:2] != info[:2] or media.media_file_identity(work) != verified.decoded_file:
                raise ValueError("已解码副本身份冲突")
        elif verified_path == src:
            if list(verified.decoded_file) != json.loads(row["source_id"]) or media.media_file_identity(src) != verified.decoded_file:
                raise ValueError("就地核验期间原片身份冲突")
        else:
            raise ValueError("核验文件路径异常")
        now = clock()
        result = dict(
            identity=list(verified.decoded_file),
            file_path=str(verified_path),
            is_standard_mp4=bool(verified.is_standard_mp4),
            signature=list(verified.signature) if verified.signature is not None else None,
            duration=verified.duration,
            size=verified.size_mb,
            has_audio=verified.has_audio,
            has_video=verified.has_video,
            bounds=verified.track_bounds,
            warnings=verified.warnings,
            audio_action=verified.audio_action,
            format="mp4",
        )
        summary = "，".join(filter(None,[verified.audio_action,*verified.warnings])) or "双轨校验通过"
        with store.transaction() as db:
            current = checks.get(db, key)
            if (current["phase"] != "running" or current["attempt"] != row["attempt"]
                    or current["version"] != row["version"] or current["source_id"] != row["source_id"]):
                return
            problem = checks.publication_error(db, current)
            waiting = problem == checks.AWAIT_IDENTITY
            if current["verdict"] == "review":
                problem = problem or "缺少同轮次正常封口证据"
            new_work_id = json.dumps(list(verified.decoded_file)) if (work is not None and verified_path == work) else None
            db.execute("""UPDATE segment_checks SET phase=?,work_id=?,decoded=?,result_at=?,trace=?,
                detail=COALESCE(?,original_reason,?),process=NULL,last_error=NULL,due=?,version=version+?
                WHERE job_id=? AND segment_index=?""", ("review" if problem and not waiting else "validated",
                new_work_id, json.dumps(result), now, json.dumps(trace), problem, summary,
                now+30 if waiting else 0, int(bool(problem and not waiting)), *key))
            db.execute("INSERT INTO check_history VALUES(?,?,?,?,?)",
                       (*key, row["attempt"], json.dumps(dict(result=result, trace=trace)), now))
            if problem and not waiting:
                quality_decisions.recompute(db, *key)
    except Exception as exc:
        postpone(store, row, exc, trace, clock())
    finally:
        executor.media_owner.reset(owner_token)
        media.media_trace.reset(token)


def hold(store, row, reason, now):
    key = key_of(row)
    with store.transaction() as db:
        db.execute("""UPDATE segment_checks SET phase='held',version=version+1,detail=?,
                   due=CASE WHEN work IS NOT NULL AND publish_path IS NULL THEN ? ELSE NULL END
                   WHERE job_id=? AND segment_index=?""", (reason, now, *key))
        db.execute("""UPDATE segments SET status='aborted',is_final=0,file_path=NULL,reason=?,
            archive_state=CASE WHEN archive_state='review_saved' THEN archive_state ELSE 'staged_review' END
            WHERE job_id=? AND segment_index=? AND status<>'conflicted'""", (reason, *key))
        db.execute("INSERT OR IGNORE INTO archive_times VALUES(?,?,?)", (*key, now))
        quality_decisions.recompute(db, *key)
        session_ledger.close_session(db, row["target_id"], row["session_key"], now=now,
                                     merge_grace_sec=store.merge_grace_sec())


def review(store, row, now):
    """录中验坏不提前写进场次 待核对/ 目录，直接暂存为 staged_review 待收尾统一顺排占位。"""
    key = key_of(row)
    source_path(row)
    reason = row["detail"] or "原片待核对"
    if reason == "已转待核对，原片待归档":
        reason = "人工转为待核对"
    if row["origin"] == "manual" and row["source"] != row["raw_path"]:
        if reason == "人工转为待核对":
            reason = "已转待核对，原件已保留"
        hold(store, row, reason, now)
        return
    hold(store, row, reason, now)


def publish(store, row, clock):
    """T169：自动单段核验通过后落入 staged 暂存态，由收尾合卷统一封装发布；人工重新校验通过则交补位发布。"""
    key = key_of(row)
    source_path(row)
    result = json.loads(row["decoded"])
    expected = result["identity"]
    verified_file = Path(result.get("file_path") or row["work"] or row["source"])
    if row["work"] and str(verified_file) == row["work"]:
        if work_identity(row) != expected:
            raise ValueError("通过解码的修复副本已变化")
    elif archive.identity(verified_file) != expected:
        raise ValueError("通过解码的原片已变化")

    # 人工重新校验救活已落盘待核对原片时，交由 simulator_volumes 按原占位号补发。
    if row["origin"] == "manual" and row["archive_state"] == "review_saved" and row.get("volume_index"):
        from . import simulator_volumes
        simulator_volumes.complete_manual_recheck(store, row, result, clock)
        return

    with store.transaction() as db:
        current = checks.get(db, key)
        if not current or current["phase"] not in ("validated", "publishing") or current["version"] != row["version"]:
            return
        reason = checks.publication_error(db, current)
        if reason == checks.AWAIT_IDENTITY:
            db.execute("UPDATE segment_checks SET detail=?,due=? WHERE job_id=? AND segment_index=?",
                       (reason, clock() + 30, *key))
            return
        if reason:
            db.execute("""UPDATE segment_checks SET phase='review',detail=?,version=version+1,due=0
                WHERE job_id=? AND segment_index=?""", (reason, *key))
            quality_decisions.recompute(db, *key)
            return
        now = clock()
        db.execute("""UPDATE segments SET archive_state='staged',archive_path=NULL,archive_identity=NULL,
            file_path=NULL,status=?,duration_sec=?,file_size_mb=?,reason=?,updated_at=?
            WHERE job_id=? AND segment_index=?""",
            (row["verdict"], result["duration"], result["size"],
             (current["original_reason"] or "中断片") if row["verdict"] == "aborted" else None, now, *key))
        detail = "，".join(filter(None, [result.get("audio_action"), *result.get("warnings", [])])) or "双轨校验通过"
        db.execute("""UPDATE segment_checks SET phase='staged',due=NULL,last_error=NULL,
            detail=? WHERE job_id=? AND segment_index=?""", (detail + "，已暂存待合卷", *key))
        db.execute("DELETE FROM archive_file_errors WHERE job_id=? AND segment_index=?", key)
        quality_decisions.recompute(db, *key)
        session_ledger.staged(db, row, now, store.merge_grace_sec())


def _defer_after_db_error(store, key, now) -> bool:
    """数据库瞬时忙锁后尝试回滚 running 状态并延后重试；再次忙锁时交由主控下轮补救。"""
    try:
        with store.transaction() as db:
            db.execute(
                """UPDATE segment_checks
                   SET phase=CASE WHEN phase='running' THEN 'retry' ELSE phase END,
                       due=MAX(COALESCE(due, 0), ?)
                   WHERE job_id=? AND segment_index=?""",
                (now + 15, *key),
            )
        return True
    except sqlite3.Error:
        return False


def process(store, key, clock, cancel, *, db_retry_keys: set | None = None):
    token = executor.media_cancel.set(cancel)
    row = None
    try:
        row = store.row(checks.ROW, key)
        if not row or cancel.is_set():
            return
        if not gone(row["process"]):
            with store.transaction() as db:
                db.execute("UPDATE segment_checks SET due=? WHERE job_id=? AND segment_index=?", (clock()+3, *key))
            return
        if row["phase"] in ("staged", "archived", "reviewing", "held"):
            if row["phase"] == "held" and row["publish_path"]:
                return
            cleanup(store, row, clock())
            return
        if row["phase"] in ("validated", "publishing"):
            publish(store, row, clock)
            return
        if row["phase"] == "review":
            review(store, row, clock())
            return
        if row["work"] and not row["checkpoint"] and not cleanup(store, row, clock()):
            return
        with store.transaction() as db:
            if not db.execute("""UPDATE segment_checks SET phase='running',attempt=attempt+1,attempted_at=?,
                process=NULL WHERE job_id=? AND segment_index=? AND phase IN ('ready','retry') AND version=?""",
                (clock(), *key, row["version"])).rowcount:
                return
            row = checks.get(db, key)
        check(store, row, clock, cancel)
        current = store.row(checks.ROW, key)
        if current and current["phase"] == "retry" and current["work"] and not current["checkpoint"] and gone(current["process"]):
            cleanup(store, current, clock())
    except sqlite3.Error as exc:
        logger.warning("后台切片核验遇数据库忙锁，将延后重试 job=%s segment=%s: %s", *key, exc)
        if not _defer_after_db_error(store, key, clock()) and db_retry_keys is not None:
            db_retry_keys.add(key)
    except (ValueError, KeyError, TypeError, RuntimeError, FileNotFoundError) as exc:
        if row is None:
            logger.warning("后台切片核验读取记录失败，将延后重试 job=%s segment=%s: %s", *key, exc)
            return
        try:
            if isinstance(exc, FileNotFoundError) and not archive.root_available(Path(row["recording_root"])):
                with store.transaction() as db:
                    db.execute("UPDATE segment_checks SET due=? WHERE job_id=? AND segment_index=?", (clock()+15, *key))
            else:
                hold(store, row, str(exc), clock())
        except sqlite3.Error as db_exc:
            logger.warning("后台切片核验写入失败状态遇数据库忙锁，将延后重试 job=%s segment=%s: %s", *key, db_exc)
            if not _defer_after_db_error(store, key, clock()) and db_retry_keys is not None:
                db_retry_keys.add(key)
    except OSError as exc:
        try:
            with store.transaction() as db:
                error = json.dumps(media.problem(exc, "归档"))
                db.execute("""UPDATE segment_checks SET due=?,last_error=?,first_error=COALESCE(first_error,?)
                    WHERE job_id=? AND segment_index=?""", (clock()+10, error, error, *key))
        except sqlite3.Error as db_exc:
            logger.warning("后台切片核验写入 IO 错误遇数据库忙锁，将延后重试 job=%s segment=%s: %s", *key, db_exc)
            if not _defer_after_db_error(store, key, clock()) and db_retry_keys is not None:
                db_retry_keys.add(key)
    except Exception:
        logger.exception("后台切片核验出现未预期异常（已局部隔离，将延后重试）job=%s segment=%s", *key)
        if not _defer_after_db_error(store, key, clock()) and db_retry_keys is not None:
            db_retry_keys.add(key)
    finally:
        executor.media_cancel.reset(token)


class MediaQueue:
    def __init__(self, store, clock):
        self.store, self.clock = store, clock
        self.cancel = threading.Event()
        self.active = {}
        self.pool = ThreadPoolExecutor(max_workers=SLOTS, thread_name_prefix="segment-check")
        self.files = ThreadPoolExecutor(max_workers=1, thread_name_prefix="segment-publish")
        self.file_key = None
        self.retry_first = False
        self._db_retry_keys: set[tuple[str, int]] = set()
        with store.transaction() as db:
            db.execute("UPDATE segment_checks SET phase='retry',due=0 WHERE phase='running'")

    def tick(self, live_jobs):
        for key, future in list(self.active.items()):
            if future.done():
                del self.active[key]
                if self.file_key == key:
                    self.file_key = None
                try:
                    future.result()
                except Exception:
                    logger.exception("后台切片核验任务异常（已局部隔离，不影响主调度）job=%s segment=%s", *key)
                    if not _defer_after_db_error(self.store, key, self.clock()):
                        self._db_retry_keys.add(key)
        if self._db_retry_keys and not self.cancel.is_set():
            now = self.clock()
            for key in list(self._db_retry_keys):
                if key in self.active:
                    continue
                if _defer_after_db_error(self.store, key, now):
                    self._db_retry_keys.discard(key)
        if self.cancel.is_set():
            return
        # 已验副本的发布不与媒体命令争槽位。旧任务未完成进程对账前不领取。
        for files, condition in (
                (True, """c.phase IN ('publishing','review') OR (c.phase='validated' AND verdict IS NOT NULL)
                    OR (c.phase IN ('reviewing','held') AND c.work IS NOT NULL AND publish_path IS NULL)"""),
                (False, "c.phase IN ('ready','retry')")):
            if (self.file_key is not None if files else len(self.active) - int(self.file_key is not None) >= SLOTS):
                continue
            rows = self.store.rows(f"""SELECT c.job_id,c.segment_index,j.status,c.phase FROM segment_checks c
                JOIN jobs j ON j.id=c.job_id WHERE c.due IS NOT NULL AND c.due<=? AND ({condition})
                AND NOT (c.origin='salvage' AND c.phase IN ('ready','retry','running'))
                ORDER BY (phase='retry')=? ASC,c.due,c.created""", (self.clock(), not self.retry_first))
            for row in rows:
                key = key_of(row)
                if key in self.active or (row["status"] in ("starting","running","stopping","needs_reconcile")
                                          and key[0] not in live_jobs):
                    continue
                pool = self.files if files else self.pool
                self.active[key] = pool.submit(
                    process, self.store, key, self.clock, self.cancel, db_retry_keys=self._db_retry_keys
                )
                if files:
                    self.file_key = key
                    break
                self.retry_first = row["phase"] != "retry"
                if len(self.active) - int(self.file_key is not None) == SLOTS:
                    break

    def close(self, deadline):
        self.cancel.set()
        self.files.shutdown(wait=False, cancel_futures=True)
        self.pool.shutdown(wait=False, cancel_futures=True)
        if self.active:
            wait(tuple(self.active.values()), timeout=max(0, deadline-time.monotonic()))
