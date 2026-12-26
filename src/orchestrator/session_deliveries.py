"""整场素材校验、YAML 冻结与后台交付。"""

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
from pathlib import Path
import sqlite3
import time

from src.mvp.dep_manager import DependencyManager
from src.worker.segment_verifier import verify_segment_file, PROBE_TIMEOUT

from . import session_ledger
from .baidu_deliveries import BaiduDeliveries
from .upload_manifest import manifest_for, save_manifest
from .upload_platform import BridgeError


logger = logging.getLogger(__name__)
BEIJING = timezone(timedelta(hours=8))


def session_name(db, session):
    key = session["target_id"],session["session_key"]
    name = (session["nickname"] or "").strip()
    if name:
        source = db.execute("SELECT source FROM session_names WHERE target_id=? AND session_key=?",key).fetchone()
        return name, source[0] if source else "开录核实"
    prior = db.execute("""SELECT nickname FROM recording_admissions
        WHERE anchor_uid=? AND length(trim(nickname))>0 ORDER BY observed_at DESC LIMIT 1""",
        (session["anchor_uid"],)).fetchone()
    if not prior:
        prior = db.execute("""SELECT t.nickname FROM target_nickname_owners n JOIN targets t ON t.id=n.target_id
            WHERE n.anchor_uid=? AND length(trim(t.nickname))>0 ORDER BY t.updated_at DESC LIMIT 1""",
            (session["anchor_uid"],)).fetchone()
    return (prior[0].strip(),"同 UID 历史昵称") if prior else (session["anchor_uid"],"主播 UID")


def frozen_session(db, session, binding, clips, evidence):
    name, source = session_name(db,session)
    started = datetime.fromtimestamp(session["started_at"], tz=BEIJING).strftime("%Y-%m-%d %H:%M")
    room_title = (session["title"] or "").strip()
    title = "｜".join(filter(None, (name, room_title, started, "直播回放")))
    return {
        "recording_root":session["recording_root"], "asset_root":session["recording_directory"],
        "clips":clips, "evidence":evidence, "account":binding["account"], "nickname_source":source,
        "parameters": dict(title=title,description=room_title,tags=["直播回放", name],category_id=binding["category_id"],
                           copyright=2,source="转载",publish_mode="self_only"),
    }


class SessionDeliveries:
    def __init__(self, runtime, uploads, *, verify_media=None, clock=time.time, companion=None):
        self.runtime, self.uploads = runtime, uploads
        self.verify_media, self.clock = verify_media, clock
        self.baidu = BaiduDeliveries(uploads, clock, companion)
        self._baidu_task = None

    @property
    def ledger(self):
        return self.runtime.store

    def verify(self, clip, path):
        key = clip["job_id"],clip["segment_index"]
        identity = clip["archive_identity"]
        previous = self.ledger.row("""SELECT decoded FROM segment_checks WHERE job_id=? AND segment_index=?
            AND phase='archived'""",key)
        if previous:
            info = json.loads(previous["decoded"] or "{}")
            if (info.get("identity") == json.loads(identity) and info.get("format") == "mp4"
                    and info.get("has_video") and "has_audio" in info and info.get("duration",0)>0):
                return
        if self.ledger.row("SELECT 1 FROM upload_media_checks WHERE job_id=? AND segment_index=? AND identity=?",
                           (*key,identity)):
            return
        if self.verify_media is None:
            try:
                probe = DependencyManager().get_media_tools().ffprobe
            except (OSError,RuntimeError) as exc:
                raise OSError("固定媒体工具不可用") from exc
            result = verify_segment_file(path,ffprobe_exe=probe,require_mp4=True,timeout=PROBE_TIMEOUT,
                                         allow_video_only=True)
        else:
            result = self.verify_media(path)
        if not result.is_valid:
            if getattr(result,"failure",None) and result.failure["kind"] != "invalid":
                raise OSError(result.reject_reason)
            raise BridgeError("invalid_media",result.reject_reason)
        from .recording_archive import identity as file_identity
        if file_identity(path) != json.loads(identity):
            raise BridgeError("segment_changed","媒体检查期间录像已变化")
        with self.ledger.transaction() as db:
            db.execute("INSERT OR REPLACE INTO upload_media_checks VALUES(?,?,?)",(*key,identity))

    def prepare(self, session):
        key = session["target_id"], session["session_key"]
        media_source = session_ledger.media_source_of(session["binding"])
        with self.ledger.read_snapshot() as db:
            session.setdefault("check_version", session_ledger.check_version(db, key))
            if session["check_version"] != session_ledger.check_version(db, key):
                return
            if session_ledger.unresolved(db, key, media_source, bypass_only=self.ledger.bypass_only):
                self.update(session, "checking", problem="等待素材收尾", retry_at=self.clock() + 15)
                return
            want_sim, _ = session_ledger.effective_channels(db, session, media_source, bypass_only=self.ledger.bypass_only)
            if reason := session_ledger.manual_reason(db, session, include_simulator=want_sim):
                self.update(session, "review", problem=reason)
                return
            setting = db.execute("SELECT * FROM posting_settings WHERE target_id=?", (key[0],)).fetchone()
            if not setting or not setting["enabled"] or session["stopped"]:
                self.update(session, "only_record", problem="本场已停止自动投稿")
                return
            if not session["binding"] or session["binding"] != setting["binding"]:
                self.update(session, "review", problem="本场原账号、分区或投稿源与当前设置不符，请核对原绑定")
                return
        evidence = json.loads(session["evidence"])
        binding = json.loads(session["binding"])
        root, asset_root = session["recording_root"], session["recording_directory"]
        clips, problems = [], []
        seen = set()
        for clip in evidence:
            kind = clip.get("asset_kind", "simulator")
            try:
                if kind == "origin_stream":
                    current = self.uploads.session_origin_volume(
                        clip["target_id"], clip["session_key"], clip["volume_index"]
                    )
                    info = current["file"]
                    path = Path(info["path"])
                    if current["recording_root"] != root or current["asset_root"] != asset_root or (
                        info["path"], current["volume_index"]) != (clip["file_path"], clip["volume_index"]):
                        raise BridgeError("invalid_path", "原始流分卷与本场归档记录不符")
                    if path in seen:
                        raise BridgeError("invalid_path", "同一录像被多次引用")
                    seen.add(path)
                    # 原始流分卷发布时已由独立 PyAV 子进程完成核验，仅核对印记避免重复全片解码 3 GiB。
                    clips.append(current)
                else:
                    current = self.uploads.session_simulator_volume(
                        clip["target_id"], clip["session_key"], clip["volume_index"]
                    )
                    info = current["file"]
                    path = Path(info["path"])
                    if current["recording_root"] != root or current["asset_root"] != asset_root or (
                        info["path"], current["volume_index"]) != (clip["file_path"], clip["volume_index"]):
                        raise BridgeError("invalid_path", "模拟器成片与本场归档记录不符")
                    if path in seen:
                        raise BridgeError("invalid_path", "同一录像被多次引用")
                    seen.add(path)
                    # T169：模拟器成片发布时已由独立收尾子进程完成首尾与接缝解码核验，仅核对印记避免重复全片解码。
                    clips.append(current)
            except (TimeoutError, OSError) as exc:
                self.retry(session, "投稿前媒体核对", exc)
                return
            except BridgeError as exc:
                if exc.status >= 500:
                    self.retry(session, "读取归档文件", exc)
                    return
                label = (f"原始流第 {clip['volume_index']} 卷" if kind == "origin_stream"
                         else f"模拟器第 {clip['volume_index']} 卷")
                problems.append(f"{label}：{exc.message}")
        if problems:
            self.update(session, "review", problem="；".join(problems))
            return
        try:
            with self.ledger.read_snapshot() as db:
                if session["check_version"] != session_ledger.check_version(db, key):
                    return
                frozen = frozen_session(db, session, binding, clips, evidence)
        except (OverflowError, OSError, ValueError):
            self.update(session, "review", problem="首片开录时间无效")
            return
        return self.uploads.store.freeze_session((session["target_id"], session["session_key"]),
                                                 binding["deployment"], frozen, session)

    def retry(self, session, stage, exc):
        key,now = (session["target_id"],session["session_key"]),self.clock()
        with self.ledger.transaction() as db:
            if ("check_version" in session and session["check_version"] != session_ledger.check_version(db,key)
                    and not session["arrangement_id"]):
                return
            if not db.execute("""SELECT 1 FROM recording_sessions WHERE target_id=? AND session_key=?
                    AND status=? AND arrangement_id IS ? AND stopped=? AND binding IS ?""",
                    (*key,session["status"],session["arrangement_id"],session["stopped"],session["binding"])).fetchone():
                return
            detail = str(exc)[:500]
            first,count = db.execute("""INSERT INTO session_failures VALUES(?,?,?,?,?,?,?,1,NULL)
                ON CONFLICT(target_id,session_key) DO UPDATE SET
                first_at=CASE WHEN recovered IS NULL THEN first_at ELSE excluded.first_at END,
                first_error=CASE WHEN recovered IS NULL THEN first_error ELSE excluded.first_error END,
                last_at=excluded.last_at,last_error=excluded.last_error,stage=excluded.stage,
                attempts=CASE WHEN recovered IS NULL THEN attempts+1 ELSE 1 END,recovered=NULL
                RETURNING first_at,attempts""", (*key,now,detail,now,detail,stage)).fetchone()
            alert = "故障已持续超过 5 分钟，" if now-first>=300 else ""
            self.update(session,session["status"],problem=f"{alert}{stage}暂时失败，仍在自动重试。{detail}",
                        retry_at=now+min(300,15*2**min(5,count-1)))

    def update(self, session, status, **values):
        values["status"] = status
        assignment = ",".join(f"{column}=?" for column in values)
        with self.ledger.transaction() as db:
            key = session["target_id"], session["session_key"]
            if "check_version" in session and session["check_version"] != session_ledger.check_version(db, key):
                return
            db.execute(f"""UPDATE recording_sessions SET {assignment}
                WHERE target_id=? AND session_key=? AND status=? AND stopped=?
                  AND binding IS ? AND arrangement_id IS ? AND evidence IS ?""",
                (*values.values(), *key, session["status"], session["stopped"], session["binding"],
                 session["arrangement_id"], session["evidence"]))

    def write_manifest(self, row):
        frozen = json.loads(row["frozen"])
        root = Path(frozen["asset_root"])
        path, revision = save_manifest(root, manifest_for(root, row["work_id"], frozen))
        reference = f"{row['auto_target']}:{row['auto_session']}"
        request = {
            "manifest_path": path, "asset_root": str(root), "expected_version": revision,
            "assets_verified": True,
            "execution": {"type": "immediate"},
            "source": {"application": "mumu", "kind": "session", "external_reference": reference[:200]},
        }
        self.uploads.store.save_session_manifest(row, path, revision, request)

    def _record_receipt(self, session, record_id):
        # 开关可能在请求发出后关闭，此时仍关联无法撤回的原任务。
        with self.ledger.transaction() as db:
            db.execute("UPDATE session_failures SET recovered=? WHERE target_id=? AND session_key=? AND recovered IS NULL",
                       (self.clock(), session["target_id"], session["session_key"]))
            db.execute("""UPDATE recording_sessions SET status='delivered',
                problem=CASE WHEN problem LIKE '迟到的身份冲突%' THEN problem ELSE NULL END
                WHERE arrangement_id=? AND status IN ('pending','review')""", (record_id,))

    async def deliver(self, session):
        uploads = self.uploads
        stage = "核对投稿账号"
        try:
            record_id = session["arrangement_id"]
            if session["status"] == "checking":
                if not record_id and session["binding"]:
                    binding = json.loads(session["binding"])
                    settings = await asyncio.to_thread(self.ledger.row,
                        "SELECT enabled,binding FROM posting_settings WHERE target_id=?", (session["target_id"],))
                    if settings and settings["enabled"] and settings["binding"] == session["binding"]:
                        await asyncio.to_thread(uploads.expected_deployment, binding["deployment"])
                        await uploads.core.check_account(binding["deployment"], binding["account"])
                stage = "冻结片单"
                record_id = record_id or await asyncio.to_thread(self.prepare, session)
                if record_id:
                    stage = "保存作品清单"
                    session = await asyncio.to_thread(self.ledger.row,
                        "SELECT * FROM recording_sessions WHERE arrangement_id=?", (record_id,))
                    row = await asyncio.to_thread(uploads.store.get, record_id)
                    if row["auto_target"] and not row["stopped"]:
                        await asyncio.to_thread(self.write_manifest, row)
                return
            stage = "派发或查回原单"
            row = await asyncio.to_thread(uploads.store.get, record_id)
            replay = bool(row["auto_target"] and not session["stopped"] and session["status"] == "pending")
            row = await uploads.drive(record_id, replay=replay)
            if row["task_id"]:
                await asyncio.to_thread(self._record_receipt, session, record_id)
            else:
                if not row["sent"] and not row["rejected"] and row["problem_code"] in (
                        "platform_offline","file_busy","platform_error","service_unavailable","upload_paused","protocol"):
                    await asyncio.to_thread(self.retry,session,"派发前核对",row["problem"])
                    return
                review = row["rejected"] or session["stopped"] or row["problem_code"] not in (None, "platform_offline")
                status = "review" if review else session["status"]
                problem = row["problem"]
                if row["sent"] and not row["rejected"] and problem:
                    problem = ("迟到的身份冲突，请核对本场录像，" if
                               (session["problem"] or "").startswith("迟到的身份冲突") else "") + "仅查询原单，"+problem
                await asyncio.to_thread(self.update, session, status, problem=problem, retry_at=self.clock() + 5)
        except BridgeError as exc:
            if exc.status >= 500:
                await asyncio.to_thread(self.retry,session,stage,exc)
            elif exc.code != "posting_stopped":
                await asyncio.to_thread(self.update, session, "review", problem=exc.message)
        except (OSError, RuntimeError) as exc:
            await asyncio.to_thread(self.retry,session,stage,exc)

    def advance_merge_windows(self):
        """将已到期的自然下播合场静默等待场次推进至 checking / review / only_record。"""
        if self.ledger is None:
            return
        now = self.clock()
        due = """FROM session_merge_windows w
            JOIN recording_sessions s ON s.target_id=w.target_id AND s.session_key=w.session_key
            WHERE s.status='waiting_merge' AND w.grace_until<=?"""
        if not self.ledger.row("SELECT 1 " + due + " LIMIT 1", (now,)):
            return
        # 只读快检后可能发生复播，在写事务内重新核实状态和截止时间。
        with self.ledger.transaction() as db:
            expired = list(db.execute("SELECT w.target_id, w.session_key " + due +
                                      " ORDER BY w.grace_until, s.started_at", (now,)))
            for row in expired:
                session_ledger.promote_merge_window(
                    db, row["target_id"], row["session_key"], now=now, bypass_only=self.ledger.bypass_only,
                )

    async def run(self, stop):
        try:
            await self._run(stop)
        finally:
            if self._baidu_task:
                # 等复制线程真正返回再关库。发送意图已入账的在途请求由原键查回。
                await self._baidu_task

    async def _baidu_step(self, stop):
        try:
            await self.baidu.step(stop)
        except Exception:
            logger.exception("百度交付暂不可用")
            try:
                await asyncio.wait_for(stop.wait(), 15)
            except TimeoutError:
                pass

    async def _run(self, stop):
        while not stop.is_set():
            if self.ledger is not None and self.uploads.writable():
                if self._baidu_task is None or self._baidu_task.done():
                    self._baidu_task = asyncio.create_task(self._baidu_step(stop))
                try:
                    await asyncio.to_thread(self.advance_merge_windows)
                    sessions = await asyncio.to_thread(self.ledger.rows, """SELECT s.*,COALESCE(v.version,0) check_version
                        FROM recording_sessions s LEFT JOIN session_checks v USING(target_id,session_key)
                        LEFT JOIN deliveries d ON d.id=s.arrangement_id
                        WHERE s.status IN ('pending','checking','review')
                          AND (s.status='pending' OR (s.status='checking' AND s.title_step='done')
                               OR (s.status='review' AND (d.task_id IS NOT NULL OR (d.sent=1 AND d.rejected=0))))
                          AND s.retry_at<=? ORDER BY s.retry_at,s.started_at LIMIT 4""", (self.clock(),))
                    results = await asyncio.gather(*(self.deliver(s) for s in sessions), return_exceptions=True)
                    for result in results:
                        if isinstance(result, Exception):
                            logger.error("后台处理整场交付失败", exc_info=result)
                    manual = await asyncio.to_thread(self.ledger.rows, """SELECT id FROM deliveries
                        WHERE auto_target IS NULL AND sent=1 AND rejected=0 AND task_id IS NULL AND retry_at<=?
                        ORDER BY retry_at LIMIT 4""", (self.clock(),))
                    manual_results = await asyncio.gather(*(self.uploads.drive(row["id"]) for row in manual), return_exceptions=True)
                    for result in manual_results:
                        if isinstance(result, Exception):
                            logger.error("后台处理手动交付失败", exc_info=result)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.exception("后台交付暂不可用")
            try:
                await asyncio.wait_for(stop.wait(), .5)
            except TimeoutError:
                pass
