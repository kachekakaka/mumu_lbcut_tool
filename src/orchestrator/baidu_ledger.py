"""百度交付的本地事实。所有场次变更均在调用方已有的写事务内完成。"""
import json
from uuid import uuid4

from .upload_platform import BridgeError


SCHEMA = """
CREATE TABLE IF NOT EXISTS baidu_settings(
 target_id TEXT PRIMARY KEY REFERENCES targets(id), enabled INTEGER NOT NULL,
 revision INTEGER NOT NULL, binding TEXT);
CREATE TABLE IF NOT EXISTS baidu_session_freeze(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, authorized INTEGER NOT NULL, frozen_at REAL NOT NULL,
 PRIMARY KEY(target_id,session_key));
CREATE TABLE IF NOT EXISTS baidu_deliveries(
 id TEXT PRIMARY KEY, target_id TEXT NOT NULL, session_key TEXT NOT NULL, deployment TEXT NOT NULL,
 revision INTEGER NOT NULL, binding TEXT NOT NULL, companion INTEGER NOT NULL, origin_stream INTEGER NOT NULL DEFAULT 0,
 version INTEGER NOT NULL DEFAULT 1, phase TEXT NOT NULL, due REAL, attempts INTEGER NOT NULL DEFAULT 0,
 reason TEXT, notice TEXT, backup_warning TEXT, work_id TEXT, proof TEXT, request TEXT, request_key TEXT UNIQUE,
 receipt TEXT, batch_id TEXT, result TEXT, UNIQUE(target_id,session_key),
 FOREIGN KEY(target_id,session_key) REFERENCES recording_sessions(target_id,session_key));
CREATE INDEX IF NOT EXISTS baidu_due ON baidu_deliveries(due,id) WHERE due IS NOT NULL;
CREATE INDEX IF NOT EXISTS baidu_batch ON baidu_deliveries(batch_id) WHERE batch_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS baidu_room_directory ON recording_sessions(anchor_uid,room_id,recording_root,recording_directory);
CREATE TABLE IF NOT EXISTS baidu_snapshots(
 work_id TEXT PRIMARY KEY, delivery_id TEXT NOT NULL REFERENCES baidu_deliveries(id),
 root TEXT NOT NULL, owner TEXT, manifest TEXT, entries TEXT NOT NULL DEFAULT '{}', logical INTEGER NOT NULL DEFAULT 0,
 copied INTEGER NOT NULL DEFAULT 0, cleanup_at REAL, error TEXT, attempts INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS baidu_cleanup ON baidu_snapshots(cleanup_at,work_id) WHERE cleanup_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS baidu_snapshot_owner ON baidu_snapshots(delivery_id);
CREATE TABLE IF NOT EXISTS baidu_split(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, PRIMARY KEY(target_id,session_key));
CREATE TABLE IF NOT EXISTS baidu_companion_generations(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, anchor_uid TEXT, room_id TEXT NOT NULL,
 visitor_generation TEXT NOT NULL, PRIMARY KEY(target_id,session_key));
CREATE TABLE IF NOT EXISTS baidu_reopen_history(
 target_id TEXT NOT NULL, session_key TEXT NOT NULL, seq INTEGER NOT NULL, room_id TEXT, anchor_uid TEXT,
 job_id TEXT, reason TEXT, ended_at REAL, reopened_at REAL NOT NULL, first_end REAL, confirmed REAL,
 scan REAL, ended_interval REAL, previous_at REAL, finished INTEGER NOT NULL, resumed_at REAL, origin_epoch INTEGER,
 PRIMARY KEY(target_id,session_key,seq), CHECK(job_id IS NOT NULL OR origin_epoch IS NOT NULL));
"""

SPLIT = "同房复播已拆分场次，请核对全目录和已上传内容后手动上传"
RESUMED = "发单后本场又有录制或变更，仅查原单，请核对全目录"


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def includes_companion(row):
    return bool(json.loads(row["binding"]).get("include_companion", True))


def includes_companion_raw(row):
    binding = json.loads(row["binding"])
    return bool(binding.get("include_companion", True) and binding.get("include_companion_raw", True))


def settings(db, target):
    row = db.execute("SELECT * FROM baidu_settings WHERE target_id=?", (target,)).fetchone()
    if not row:
        return dict(enabled=False, revision=0, saved=None)
    return dict(enabled=bool(row["enabled"]), revision=row["revision"],
                saved=json.loads(row["binding"]) if row["binding"] else None)


def session_preview(db, target):
    """返回当前主播的在录场次网盘预览快照；已下播或人工停止的场次不计入活跃场次。"""
    t = db.execute("""SELECT id, trusted_status, session_key, suppressed_session
        FROM targets WHERE id=? AND enabled=1""", (target,)).fetchone()
    if not t:
        raise BridgeError("target_not_found", "找不到启用的主播", 404)
    empty = dict(session_key=None, session_started=False, delivery_phase=None, locked=False,
                 lock_reason=None, clip_count=0, origin_active=False, origin_volumes=0)
    session_key = t["session_key"]
    if t["trusted_status"] != "live" or not session_key or t["suppressed_session"] == session_key:
        return empty
    key = (target, session_key)
    session = db.execute("SELECT close_reason FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    if session and session["close_reason"] is not None:
        return empty
    row = delivery(db, key)
    has_split = bool(db.execute("SELECT 1 FROM baidu_split WHERE target_id=? AND session_key=?", key).fetchone())
    sent = bool(row and row["request_key"])
    locked = bool(sent or (row and row["phase"] == "review") or has_split)
    lock_reason = "sent" if sent else "review" if locked else None
    clip_count = db.execute("""SELECT COUNT(*) FROM segments s JOIN jobs j ON j.id=s.job_id
        WHERE j.target_id=? AND j.session_key=? AND s.started=1""", key).fetchone()[0]
    origin_row = db.execute("SELECT state FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    origin_active = bool(origin_row and origin_row["state"] in ("recording", "queued", "finalizing"))
    origin_volumes = db.execute("""SELECT COUNT(*) FROM origin_stream_volumes
        WHERE target_id=? AND session_key=? AND state='published'""", key).fetchone()[0]
    return dict(session_key=session_key, session_started=session is not None,
                delivery_phase=row["phase"] if row else None, locked=locked, lock_reason=lock_reason,
                clip_count=clip_count, origin_active=origin_active, origin_volumes=origin_volumes)


def update(db, row, **values):
    """旧异步结果不得盖过新的设置、复播或人工结案。"""
    if "proof" in values and values["proof"] is None:
        values["backup_warning"] = None
    fields = ",".join(name + "=?" for name in values)
    return db.execute(f"UPDATE baidu_deliveries SET {fields},version=version+1 WHERE id=? AND version=?",
                      (*values.values(), row["id"], row["version"])).rowcount


def release(db, row):
    if row["work_id"]:
        db.execute("UPDATE baidu_snapshots SET cleanup_at=0 WHERE work_id=? AND delivery_id=?",
                   (row["work_id"], row["id"]))


def withdraw(db, row, phase, reason=None, *, due=None):
    if row["request_key"]:
        # 发送意图一旦提交就不得换键或撤单，保留原回执和在途查回。
        if not row["notice"]:
            db.execute("UPDATE baidu_deliveries SET notice=? WHERE id=?", (reason or RESUMED, row["id"]))
        return
    release(db, row)
    update(db, row, phase=phase, reason=reason, due=due, attempts=0, work_id=None, request=None, proof=None)


def _has_companion(db, target, key):
    return bool(db.execute("""SELECT 1 FROM companion_settings WHERE target_id=? AND enabled=1
        UNION ALL SELECT 1 FROM companion_sessions WHERE target_id=? AND session_key=? LIMIT 1""",
        (target, *key)).fetchone())


def save_settings(store, target, revision, binding, *, preview=None):
    from . import session_ledger
    with store.transaction() as db:
        current = session_preview(db, target)
        old = settings(db, target)
        if old["revision"] != revision:
            raise BridgeError("settings_changed", "百度设置已变化，请刷新后重新确认")
        if preview is not None and preview != current:
            raise BridgeError("baidu_preview_changed", "当前场次状态已变化，请刷新后重新确认")
        enabled = binding is not None
        active_key = (target, current["session_key"]) if (
            current["session_key"] and current["session_started"] and not current["locked"]
        ) else None
        active_row = delivery(db, active_key) if active_key else None
        needs_live_activation = bool(enabled and active_key and (
            active_row is None or active_row["phase"] != "recording"
        ))
        if not enabled and not old["enabled"]:
            return dict(**old, preview=current)
        if enabled and old["enabled"] and not needs_live_activation:
            # 账号改显示名不会改变已给出的上传授权。
            prior = old["saved"]
            if dict(prior, account=dict(prior["account"], display_name=binding["account"]["display_name"])) == binding:
                return dict(**old, preview=current)
        revision += 1
        saved = binding if enabled else old["saved"]
        encoded = encode(saved)
        db.execute("INSERT OR REPLACE INTO baidu_settings VALUES(?,?,?,?)",
                   (target, int(enabled), revision, encoded))
        for row in db.execute("""SELECT id,session_key,version,phase,work_id,request_key,notice FROM baidu_deliveries
                WHERE target_id=? AND phase NOT IN ('succeeded','closed','cancelled')""", (target,)).fetchall():
            if row["request_key"]:
                withdraw(db, row, "review", "设置变更前已尝试发送，仅查原单")
            elif current["session_key"] and row["session_key"] == current["session_key"] and row["phase"] == "review":
                # 当前在录场次已转待核对时，开关或修改设置均保留待核对，防止关后重开洗白异常。
                continue
            elif not enabled:
                withdraw(db, row, "cancelled", "已关闭百度自动上传")
            elif active_key and row["session_key"] == active_key[1]:
                continue
            else:
                withdraw(db, row, "paused", "账号、目录或上传范围已变更，请按原场次人工核对")
        if enabled and active_key:
            db.execute("""INSERT INTO baidu_session_freeze(target_id,session_key,authorized,frozen_at)
                SELECT target_id,session_key,1,started_at FROM recording_sessions
                WHERE target_id=? AND session_key=?
                ON CONFLICT(target_id,session_key) DO UPDATE SET authorized=1""", active_key)
            companion = _has_companion(db, target, active_key)
            origin = db.execute("""SELECT 1 FROM origin_stream_sessions
                WHERE target_id=? AND session_key=? LIMIT 1""", active_key).fetchone()
            if active_row is None:
                db.execute("""INSERT INTO baidu_deliveries(id,target_id,session_key,deployment,revision,binding,
                    companion,origin_stream,phase,reason) VALUES(?,?,?,?,?,?,?,?,?,?)""",
                    (str(uuid4()), *active_key, saved["deployment"], revision, encoded,
                     int(companion), int(bool(origin)), "recording", None))
            else:
                release(db, active_row)
                update(db, active_row, deployment=saved["deployment"], revision=revision, binding=encoded,
                       companion=int(companion), origin_stream=int(bool(origin)),
                       phase="recording", reason=None, due=None, attempts=0,
                       work_id=None, request=None, proof=None)
            session_ledger.invalidate_check(db, active_key)
        return dict(enabled=enabled, revision=revision, saved=saved, preview=session_preview(db, target))


def opened(db, key, *, origin=False):
    setting = db.execute("SELECT revision,binding FROM baidu_settings WHERE target_id=? AND enabled=1",
                         (key[0],)).fetchone()
    frozen = db.execute("""INSERT OR IGNORE INTO baidu_session_freeze SELECT target_id,session_key,?,started_at
        FROM recording_sessions WHERE target_id=? AND session_key=?""", (int(bool(setting)), *key))
    if not frozen.rowcount:
        if origin:
            row = delivery(db, key)
            if row and not row["origin_stream"]:
                if row["request_key"]:
                    withdraw(db, row, "review", RESUMED)
                else:
                    update(db, row, origin_stream=1)
        return
    if not setting:
        return
    split = db.execute("SELECT 1 FROM baidu_split WHERE target_id=? AND session_key=?", key).fetchone()
    reason = db.execute("SELECT close_reason FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()[0]
    problem = SPLIT if split else None
    if not split and reason and reason != "anchor_offline":
        problem = "本场并非自然下播，未自动交付"
    companion = _has_companion(db, key[0], key)
    db.execute("""INSERT INTO baidu_deliveries(id,target_id,session_key,deployment,revision,binding,
        companion,origin_stream,phase,reason) VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (str(uuid4()), *key, json.loads(setting["binding"])["deployment"], *setting, int(companion),
         int(origin), "review" if problem else "recording", problem))


def delivery(db, key):
    return db.execute("""SELECT id,version,phase,work_id,request_key,notice,companion,origin_stream,binding,due,reason
        FROM baidu_deliveries WHERE target_id=? AND session_key=?""", key).fetchone()


def sealed(db, spec, token):
    # 伴随可能在首片事件抵达之前就已结束。每场只留最后一次写者收尾的代次。
    key = spec.target_id, spec.session_key
    changed = db.execute("""INSERT INTO baidu_companion_generations VALUES(?,?,?,?,?)
        ON CONFLICT(target_id,session_key) DO UPDATE SET anchor_uid=excluded.anchor_uid,
            room_id=excluded.room_id,visitor_generation=excluded.visitor_generation
        WHERE anchor_uid IS NOT excluded.anchor_uid OR room_id<>excluded.room_id
            OR visitor_generation<>excluded.visitor_generation""", (*key, spec.anchor_uid, spec.room_id, token))
    if not changed.rowcount:
        return
    row = delivery(db, key)
    if not row or not includes_companion(row):
        return
    if row["request_key"] and row["phase"] not in ("cancelled", "paused", "closed"):
        withdraw(db, row, "review", RESUMED)
        return
    if row["phase"] not in ("recording", "waiting", "prepared"):
        return
    # 在途准备也须失效。沿用原截止时间，旧版本只能回收自己的副本。
    release(db, row)
    update(db, row, companion=1, work_id=None, request=None, proof=None, attempts=0,
           phase="recording" if row["phase"] == "recording" else "waiting",
           reason=None if row["phase"] == "recording" else "伴随已收尾，等待重新核对")


def refreshed(db, key):
    """同代补导或片单重写成功。撤销在途旧准备，已发单只保留变更提醒。"""
    row = delivery(db, key)
    if not row or not includes_companion(row) or row["phase"] in ("cancelled", "paused", "closed"):
        return
    if row["request_key"]:
        withdraw(db, row, "review", RESUMED)
    elif row["phase"] in ("waiting", "prepared"):
        withdraw(db, row, "waiting", "伴随档案已刷新，重新核对", due=row["due"])


def split(db, old, new):
    db.execute("INSERT OR IGNORE INTO baidu_split VALUES(?,?)", new)
    row = delivery(db, old)
    if row and row["phase"] not in ("cancelled", "closed"):
        withdraw(db, row, "review", SPLIT)


EMPTY_CANCEL = """(j.status='cancelled' AND COALESCE(j.stop_reason,'') IN ('anchor_offline','preempted','rebind_switch','scheduler_shutdown','simulator_disabled')
    AND j.pid IS NULL AND j.event_log_path IS NULL
    AND NOT EXISTS (SELECT 1 FROM segments WHERE job_id=j.id)
    AND NOT EXISTS (SELECT 1 FROM events WHERE job_id=j.id))"""


def reopened(db, key, now, scan):
    row = delivery(db, key)
    active_delivery = bool(row and row["phase"] not in ("cancelled", "paused", "closed"))
    if active_delivery and row["request_key"]:
        withdraw(db, row, "review", RESUMED)
        return
    if db.execute("SELECT 1 FROM baidu_split WHERE target_id=? AND session_key=?", key).fetchone():
        return
    prior = db.execute("SELECT close_reason FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
    # 即使本轮尚无网盘交付行，也须记录复播历史，保证复播后录中开启网盘时复播证据完整。
    last = db.execute("""SELECT seq,reopened_at,room_id,anchor_uid FROM baidu_reopen_history
        WHERE target_id=? AND session_key=? ORDER BY seq DESC LIMIT 1""", key).fetchone()
    lower = last["reopened_at"] if last else 0
    job = db.execute(f"""SELECT j.id FROM jobs j WHERE j.target_id=? AND j.session_key=?
        AND j.created_at>=? AND NOT {EMPTY_CANCEL} ORDER BY j.created_at DESC,j.rowid DESC LIMIT 1""",
        (*key, lower)).fetchone()
    epoch = db.execute("""SELECT o.epoch FROM origin_stream_sessions o JOIN origin_stream_segments p
        USING(target_id,session_key,epoch) WHERE target_id=? AND session_key=?
        AND p.started_at>=? AND (p.has_media OR p.state='recording') LIMIT 1""", (*key, lower)).fetchone()
    if not job and not epoch and last:
        pending = list(db.execute(f"""SELECT j.id FROM jobs j JOIN job_control_versions v ON v.job_id=j.id
            JOIN recording_sessions s USING(target_id,session_key) JOIN session_end_times e USING(target_id,session_key)
            WHERE j.target_id=? AND j.session_key=? AND j.room_id=s.room_id AND s.room_id=? AND s.anchor_uid=?
            AND j.created_at>=? AND j.created_at<=e.ended_at AND j.ended_at BETWEEN e.ended_at AND ?
            AND s.close_reason='anchor_offline' AND {EMPTY_CANCEL}""",
            (*key, last["room_id"], last["anchor_uid"], lower, now)))
        if len(pending) == 1:
            job = pending[0]
    if not job and not epoch:
        if active_delivery and row["phase"] != "review":
            withdraw(db, row, "review", "缺少上一轮录制依据，未自动交付")
        return
    db.execute("""INSERT INTO baidu_reopen_history
        SELECT s.target_id,s.session_key,?,s.room_id,s.anchor_uid,?,s.close_reason,e.ended_at,?,
            o.first_end,o.confirmed,?,o.ended_interval,
            CASE WHEN c.state='finished' AND c.updated_at>=e.ended_at THEN c.updated_at END,
            COALESCE(c.state='finished' AND c.updated_at>=e.ended_at AND c.directory IS NOT NULL,0),NULL,?
        FROM recording_sessions s LEFT JOIN session_end_times e USING(target_id,session_key)
        LEFT JOIN companion_observations o ON o.target_id=s.target_id AND o.session_key=s.session_key
            AND o.room_id=s.room_id AND o.anchor_uid=s.anchor_uid AND o.first_end>=?
        LEFT JOIN companion_sessions c ON c.target_id=s.target_id AND c.session_key=s.session_key
            AND c.anchor_uid=s.anchor_uid AND c.room_id=s.room_id AND c.updated_at>=?
        WHERE s.target_id=? AND s.session_key=?""",
        ((last["seq"] if last else 0) + 1, job[0] if job else None, now, scan,
         epoch[0] if epoch else None, lower, lower, *key))

    if not active_delivery or row["phase"] == "review":
        return
    if prior and prior[0] not in (None, "anchor_offline"):
        withdraw(db, row, "review", "本场并非自然下播，未自动交付")
        return
    withdraw(db, row, "recording")


def schedule(db, key, reason, *, new_archive=False):
    row = delivery(db, key)
    if not row or row["phase"] in ("cancelled", "paused", "closed"):
        return
    if row["request_key"]:
        if new_archive or (reason and reason != "anchor_offline"):
            withdraw(db, row, "review", RESUMED)
        return
    if row["phase"] == "review":
        return
    if reason and reason != "anchor_offline":
        withdraw(db, row, "review", "本场并非自然下播，未自动交付")
        return
    end = db.execute("SELECT ended_at,grace_sec FROM session_end_times WHERE target_id=? AND session_key=?",
                     key).fetchone()
    if not end:
        return
    latest = db.execute("""SELECT MAX(a.completed) FROM jobs j JOIN archive_times a ON a.job_id=j.id
                         WHERE j.target_id=? AND j.session_key=?""", key).fetchone()[0]
    origin = None
    if row["origin_stream"] and json.loads(row["binding"]).get("include_origin_stream", True):
        origin = db.execute("""SELECT MAX(published_at) FROM origin_stream_volumes
            WHERE target_id=? AND session_key=? AND state='published'""", key).fetchone()[0]
    due = max(end["ended_at"], latest or 0, origin or 0) + end["grace_sec"]
    if new_archive or row["phase"] == "recording":
        withdraw(db, row, "waiting", "等待全场归档和下播静默期", due=due)
