"""与录制台账共用 SQLite 写事务的交付关联和切片归属。"""

import json
from uuid import uuid4

from .session_ledger import gather_evidence, check_version, prior_order
from .upload_platform import BridgeError


SCHEMA = """
CREATE TABLE IF NOT EXISTS deliveries (
 id TEXT PRIMARY KEY, work_id TEXT NOT NULL, deployment TEXT NOT NULL, account_id TEXT NOT NULL,
 frozen TEXT NOT NULL, auto_target TEXT, auto_session TEXT, manifest_path TEXT, config_version TEXT,
 request_key TEXT NOT NULL UNIQUE, request TEXT, sent INTEGER NOT NULL DEFAULT 0,
 stopped INTEGER NOT NULL DEFAULT 0, rejected INTEGER NOT NULL DEFAULT 0,
 task_id TEXT, observed TEXT, problem TEXT, problem_code TEXT, retry_at REAL NOT NULL DEFAULT 0,
 FOREIGN KEY(auto_target, auto_session) REFERENCES recording_sessions(target_id, session_key)
);
CREATE INDEX IF NOT EXISTS deliveries_task ON deliveries(task_id);
CREATE INDEX IF NOT EXISTS deliveries_auto_session ON deliveries(auto_target, auto_session) WHERE auto_target IS NOT NULL;
CREATE INDEX IF NOT EXISTS deliveries_manual_due ON deliveries(sent,rejected,retry_at) WHERE auto_target IS NULL AND task_id IS NULL;
CREATE TABLE IF NOT EXISTS delivery_segments (
 delivery_id TEXT NOT NULL REFERENCES deliveries(id), position INTEGER NOT NULL,
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL,
 PRIMARY KEY(delivery_id, position),
 FOREIGN KEY(job_id, segment_index) REFERENCES segments(job_id, segment_index)
);
CREATE INDEX IF NOT EXISTS delivery_segments_lookup ON delivery_segments(job_id, segment_index);
CREATE TABLE IF NOT EXISTS upload_drafts (
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, deployment TEXT NOT NULL,
 account_id TEXT NOT NULL, work_id TEXT NOT NULL, config_version TEXT,
 PRIMARY KEY(job_id, segment_index, deployment, account_id)
);
"""


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def same_intent(first, second):
    def intent(frozen):
        return (
            frozen["recording_root"], frozen["asset_root"], frozen["parameters"],
            frozen["account"]["id"], frozen["account"]["remote_user_id"],
            [{k: clip[k] for k in ("job_id", "segment_index", "file", "quality_flags")} for clip in frozen["clips"]],
        )
    return intent(first) == intent(second)


def for_segments(db, parts):
    if not parts:
        return []
    values = ",".join("(?,?)" for _ in parts)
    return db.execute(f"""SELECT d.*, s.job_id, s.segment_index,
        EXISTS (SELECT 1 FROM recording_sessions r WHERE r.arrangement_id=d.id AND d.rejected=0) AS session_attached
        FROM delivery_segments s
        JOIN deliveries d ON d.id=s.delivery_id
        WHERE (s.job_id,s.segment_index) IN (VALUES {values})
        ORDER BY s.job_id,s.segment_index,d.id""", [v for part in parts for v in part])


def selection_evidence(db, session):
    from . import session_ledger
    key = session["target_id"],session["session_key"]
    if db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=? AND status IN
            ('pending','starting','running','stopping','needs_reconcile','archive_failed')""",key).fetchone() or (
            session_ledger.unresolved(db,key) or not session["close_reason"]):
        raise BridgeError("segment_changed","正在录制、核对退出或等待验片，请稍后刷新")
    clips, problem = gather_evidence(db,session,selection=True)
    if problem:
        raise BridgeError("segment_changed",problem)
    if session["close_reason"] == "live_session_changed" and not session_ledger.clear_boundary(db,session):
        clips[-1]["blocked"] = clips[-1]["blocked"] or "换场边界无法核实"
    for clip in clips:
        if clip["archive_state"] not in ("archived","review_saved","review") or not clip["session_index"]:
            raise BridgeError("segment_changed","本场还有归属或归档待处理的录像")
    return clips


def check_session(db, key, evidence, frozen=None):
    session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if not session or session["status"] not in ("checking", "pending") or session["stopped"]:
        raise BridgeError("posting_stopped", "本场自动投稿已停止")
    if frozen and frozen.get("source") == "selection":
        decision = db.execute("SELECT * FROM session_choices WHERE target_id=? AND session_key=?",key).fetchone()
        selected = [c["session_index"] for c in frozen["clips"]]
        if (not decision or decision["arrangement_id"] != session["arrangement_id"]
                or json.loads(decision["body"])["selected"] != selected
                or selection_evidence(db,session) != evidence
                or [(c["job_id"],c["segment_index"]) for c in frozen["clips"]] != [
                    (c["job_id"],c["segment_index"]) for c in evidence
                    if c["session_index"] in selected and not c["blocked"]]):
            raise BridgeError("segment_changed","人工选择与本场最新片单不一致，请核对原单")
        return session
    clips, problem = gather_evidence(db, session)
    active = db.execute("""SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
        AND status IN ('pending','starting','running','stopping','needs_reconcile','archive_failed')""", key).fetchone()
    unfinished = db.execute("""SELECT 1 FROM segments s JOIN jobs j ON j.id=s.job_id
        WHERE j.target_id=? AND j.session_key=? AND s.archive_state IS NOT 'archived'""", key).fetchone()
    if active or unfinished or problem or clips != evidence:
        raise BridgeError("segment_changed", problem or "本场切片台账发生变化")
    return session


class DeliveryStore:
    def __init__(self, runtime):
        self.runtime = runtime

    @property
    def ledger(self):
        if self.runtime.store is None:
            raise BridgeError("service_unavailable", "录制服务尚未就绪", 503)
        return self.runtime.store

    def get(self, record_id):
        row = self.ledger.row("SELECT * FROM deliveries WHERE id=?", (record_id,))
        if row is None:
            raise BridgeError("arrangement_not_found", "找不到本机安排记录", 404)
        return row

    def for_segments(self, parts):
        with self.ledger.read_snapshot() as db:
            return [dict(row) for row in for_segments(db, parts)]

    def update(self, record_id, **values):
        assignment = ",".join(f"{column}=?" for column in values)
        with self.ledger.transaction() as db:
            db.execute(f"UPDATE deliveries SET {assignment} WHERE id=?", (*values.values(), record_id))

    @staticmethod
    def insert(db, deployment, work_id, frozen, *, session=(None, None), path=None, revision=None, request=None):
        record_id = str(uuid4())
        db.execute("""INSERT INTO deliveries
            (id,work_id,deployment,account_id,frozen,auto_target,auto_session,manifest_path,config_version,request_key,request)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                   (record_id, work_id, deployment, frozen["account"]["id"], encode(frozen), *session,
                    path, revision, str(uuid4()), encode(request) if request else None))
        db.executemany("INSERT INTO delivery_segments VALUES (?,?,?,?)", [
            (record_id, pos, clip["job_id"], clip["segment_index"]) for pos, clip in enumerate(frozen["clips"], 1)
        ])
        return record_id

    def freeze_session(self, key, deployment, frozen, checked):
        from . import session_ledger
        parts = [(clip["job_id"], clip["segment_index"]) for clip in frozen["clips"]]
        with self.ledger.transaction() as db:
            setting = db.execute("SELECT * FROM posting_settings WHERE target_id=?", (key[0],)).fetchone()
            if (not setting or not setting["enabled"] or setting["binding"] != checked["binding"]
                    or check_version(db, key) != checked["check_version"] or session_ledger.unresolved(db, key)):
                raise BridgeError("posting_stopped", "本次核对已失效")
            session = check_session(db, key, frozen["evidence"])
            if session["binding"] != checked["binding"] or session["evidence"] != checked["evidence"]:
                raise BridgeError("posting_stopped", "本次核对已失效")
            if not session["arrangement_id"] and prior_order(db, session):
                raise BridgeError("arrangement_conflict", "本场已有冻结清单，补录片请人工核对")
            if session["arrangement_id"]:
                return session["arrangement_id"]
            # 每次查询只绑定少量参数，长场次的分片数不受 SQLite 参数上限影响。
            overlaps = [row for part in parts for row in for_segments(db, [part])]
            if overlaps:
                original = overlaps[0]
                if (len(parts) != 1 or len(overlaps) != 1 or original["auto_target"]
                    or original["rejected"] or original["deployment"] != deployment
                    or not same_intent(json.loads(original["frozen"]), frozen)):
                    conflict = "、".join(dict.fromkeys(
                        f"任务 {row['job_id']} 第 {row['segment_index']} 片" for row in overlaps
                    ))
                    raise BridgeError("arrangement_conflict", f"{conflict} 已有安排，请查看原单")
                record_id = original["id"]
                status = "delivered" if original["task_id"] else "pending"
            else:
                record_id = self.insert(db, deployment, str(uuid4()), frozen, session=key)
                status = "checking"
            db.execute("""UPDATE recording_sessions SET arrangement_id=?, status=?, problem=NULL
                WHERE target_id=? AND session_key=?""", (record_id, status, *key))
            return record_id

    @staticmethod
    def previous_choice(db, key, body):
        row = db.execute("""SELECT * FROM session_choices WHERE (target_id=? AND session_key=?)
            OR request_id=?""", (*key,body["request_id"])).fetchone()
        if not row:
            return None
        if (row["target_id"],row["session_key"]) != key or json.loads(row["body"]) != body:
            raise BridgeError("decision_conflict","本场已有决定或请求编号已使用，请刷新查看原结果")
        return dict(arrangement_id=row["arrangement_id"],excluded=json.loads(row["excluded"]))

    def confirm_choice(self, key, body, checked, evidence, clips, excluded, binding, now):
        from .session_deliveries import frozen_session
        from .session_ledger import invalidate_check
        with self.ledger.transaction() as db:
            if result := self.previous_choice(db,key,body):
                return result
            session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?",key).fetchone()
            if (not session or session["status"] not in ("only_record","review") or session["arrangement_id"]
                    or check_version(db,key) != checked["version"] or prior_order(db,session)
                    or selection_evidence(db,session) != evidence or session["stopped"] != checked["stopped"]
                    or session["status"] != checked["status"]):
                raise BridgeError("segment_changed","场次、账号或片单已变化，请刷新后重新确认")
            record_id = None
            if binding:
                if any(list(for_segments(db,[(c["job_id"],c["segment_index"])])) for c in evidence):
                    raise BridgeError("arrangement_conflict","本场已有单片或整场安排，请先查看原单")
                frozen = frozen_session(db,session,binding,clips,evidence)
                frozen.update(source="selection",excluded=excluded)
                record_id = self.insert(db,binding["deployment"],str(uuid4()),frozen,session=key)
            db.execute("INSERT INTO session_choices VALUES(?,?,?,?,?,?,?)",
                       (*key,body["request_id"],encode(body),encode(excluded),record_id,now))
            db.execute("""UPDATE recording_sessions SET status=?,arrangement_id=?,stopped=?,problem=?,
                title_step='done',retry_at=0 WHERE target_id=? AND session_key=?""",
                ("checking" if binding else "only_record", record_id,int(not binding),
                 None if binding else "已决定仅保留录像",*key))
            invalidate_check(db,key)
            return dict(arrangement_id=record_id,excluded=excluded)

    def save_session_manifest(self, row, path, revision, request):
        with self.ledger.transaction() as db:
            current = db.execute("SELECT stopped FROM deliveries WHERE id=?", (row["id"],)).fetchone()
            if not current["stopped"]:
                db.execute("""UPDATE deliveries SET manifest_path=?, config_version=?, request=?
                    WHERE id=? AND request IS NULL""", (path, revision, encode(request), row["id"]))
                db.execute("""UPDATE recording_sessions SET status='pending',problem=NULL,retry_at=0
                    WHERE arrangement_id=? AND status='checking' AND stopped=0""", (row["id"],))

    @staticmethod
    def check_draft(db, part, deployment, account, work, revision):
        if not db.execute("""SELECT 1 FROM upload_drafts WHERE job_id=? AND segment_index=? AND deployment=?
            AND account_id=? AND work_id=? AND config_version=?""", (*part, deployment, account, work, revision)).fetchone():
            raise BridgeError("version_conflict", "切片草稿已变化，请重新预览")

    @staticmethod
    def assert_clip_unchanged_in_db(db, job, index, expected_clip):
        """在写事务内单次轻量核对切片归档身份、segment_checks 核验证据与质量标记，避免持写锁打开 MP4 或跑重型事件查询。"""
        from . import quality_decisions, queries, segment_checks
        row = segment_checks.get(db, (job, index))
        if (
            not row
            or row["status"] != "finished"
            or row["started_at"] is None
            or row["archive_state"] != "archived"
            or row["session_root"] != expected_clip["recording_root"]
            or row["recording_directory"] != expected_clip["asset_root"]
            or row["session_index"] != expected_clip["session_index"]
            or row["archive_path"] != expected_clip["file"]["path"]
            or row["file_path"] != expected_clip["file"]["path"]
        ):
            raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        expected_identity = [
            expected_clip["file"]["device"],
            expected_clip["file"]["file_id"],
            expected_clip["file"]["size"],
            expected_clip["file"]["mtime_ns"],
        ]
        if not row["archive_identity"] or json.loads(row["archive_identity"]) != expected_identity:
            raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        if row["phase"]:
            if row["phase"] != "archived" or segment_checks.proof_error(db, row, archived=True):
                raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        pb = db.execute("SELECT started_at FROM segment_playback WHERE job_id=? AND segment_index=?", (job, index)).fetchone()
        origin = pb["started_at"] if pb else None
        approximate = pb is None
        if (approximate and row["started_at"] and row["ended_at"]
                and row["duration_sec"] and abs(row["ended_at"] - row["started_at"] - row["duration_sec"]) <= 3):
            origin = row["started_at"]
        flags = queries.quality_flags(quality_decisions.effective(row), origin, row["duration_sec"], approximate)
        if flags != expected_clip["quality_flags"]:
            raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")

    def confirm(self, preview, current_clip, check_version, require_current):
        frozen = preview["frozen"]
        job, index = preview["part"]
        # 写事务外核对真实 MP4 文件印记与磁盘 YAML 版本，不在 SQLite 写锁内读盘。
        if current_clip(job, index) != frozen["clips"][0]:
            raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        check_version(preview["path"], preview["version"])
        with self.ledger.transaction() as db:
            self.assert_clip_unchanged_in_db(db, job, index, frozen["clips"][0])
            linked = list(for_segments(db, [(job, index)]))
            for old in linked:
                if old["auto_target"] or old["session_attached"]:
                    return old["id"], False
                if (len(linked) == 1 and old["rejected"] and preview["revise"] == old["id"] and old["deployment"] == preview["deployment"]
                        and old["account_id"] == frozen["account"]["id"]):
                    continue
                return old["id"], False
            require_current()
            self.check_draft(db, (job, index), preview["deployment"], frozen["account"]["id"],
                             preview["work_id"], preview["version"])
            if linked:
                db.execute("DELETE FROM delivery_segments WHERE delivery_id=?", (linked[0]["id"],))
            record_id = self.insert(db, preview["deployment"], preview["work_id"], frozen,
                                    path=preview["path"], revision=preview["version"], request=preview["request"])
            db.execute("""DELETE FROM upload_drafts WHERE job_id=? AND segment_index=?
                AND deployment=? AND account_id=?""", (job, index, preview["deployment"], frozen["account"]["id"]))
            return record_id, True

    def mark_sent(self, row, current_clip):
        # 先在只读快照确认交付仍待发送，避免对已停用/已拒绝/已受理的投递误因磁盘变更抛 segment_changed。
        with self.ledger.read_snapshot() as snap:
            pre = snap.execute("SELECT stopped, rejected, task_id, sent FROM deliveries WHERE id=?", (row["id"],)).fetchone()
            if not pre or pre["stopped"] or pre["rejected"] or pre["task_id"] or (row["auto_target"] and pre["sent"]):
                return False
        frozen = json.loads(row["frozen"])
        if not row["auto_target"]:
            clip = frozen["clips"][0]
            if current_clip(clip["job_id"], clip["segment_index"]) != clip:
                raise BridgeError("segment_changed", "录像或质量提示已变化，请重新预览")
        with self.ledger.transaction() as db:
            current = db.execute("SELECT * FROM deliveries WHERE id=?", (row["id"],)).fetchone()
            if not current or current["stopped"] or current["rejected"] or current["task_id"]:
                return False
            if row["auto_target"]:
                if current["sent"]:
                    return False
                session = check_session(db, (row["auto_target"], row["auto_session"]), frozen["evidence"],frozen)
                if session["arrangement_id"] != row["id"] or (frozen.get("source") != "selection" and not db.execute(
                        "SELECT 1 FROM posting_settings WHERE target_id=? AND enabled=1", (row["auto_target"],)).fetchone()):
                    return False
            else:
                clip = frozen["clips"][0]
                self.assert_clip_unchanged_in_db(db, clip["job_id"], clip["segment_index"], clip)
            db.execute("UPDATE deliveries SET sent=1 WHERE id=?", (row["id"],))
            return True
