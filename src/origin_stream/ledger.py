"""仅由调度写事务接纳场次。关闭旁路不改写模拟器的结束原因。"""
import json
import time
from uuid import uuid4

from src.orchestrator import baidu_ledger
from .segments import KEY, fault


def settings(db, target_id):
    row = db.execute("SELECT * FROM origin_stream_settings WHERE target_id=?", (target_id,)).fetchone()
    return dict(enabled=bool(row and row["enabled"]), min_tier=row["min_tier"] if row else 5,
                max_tier=row["max_tier"] if row else 5)


def enabled(db, target_id):
    return bool(db.execute("SELECT 1 FROM origin_stream_settings WHERE target_id=? AND enabled=1",
                           (target_id,)).fetchone())


def opened(db, target, root, now):
    key = target["id"], target["session_key"]
    config = settings(db, key[0])
    if not config["enabled"] or db.execute("SELECT 1 FROM isolated_test WHERE ended IS NOT NULL").fetchone():
        return
    db.execute("""INSERT OR IGNORE INTO recording_sessions(target_id,session_key,started_at,room_id,
        anchor_uid,nickname,web_rid,recording_root,title_step,title_deadline) VALUES(?,?,?,?,?,?,?,?,'opening_wait',?)""",
        (*key, now, target["room_id"], target["anchor_uid"], target["nickname"], target["canonical"], str(root), now + 30))
    row = db.execute(f"SELECT * FROM recording_sessions WHERE {KEY}", key).fetchone()
    if (row["room_id"], row["anchor_uid"]) != (target["room_id"], target["anchor_uid"]):
        return
    db.execute(f"""UPDATE recording_sessions SET recording_root=coalesce(recording_root,?),
        title_step=CASE WHEN title_step='none' THEN 'opening_wait' ELSE title_step END,
        title_deadline=CASE WHEN title_step='none' THEN ? ELSE title_deadline END
        WHERE {KEY}""",
               (str(root), now + 30, *key))
    db.execute("""INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,
        room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,directory,started_at,updated_at)
        VALUES(?,?,?,?,?,?,?,1,?,?,'recording',?,?,?)
        ON CONFLICT(target_id,session_key) DO UPDATE SET target_min_tier=excluded.target_min_tier,
        target_max_tier=excluded.target_max_tier,updated_at=excluded.updated_at,
        started_at=CASE WHEN origin_stream_sessions.started_at>0 THEN origin_stream_sessions.started_at ELSE excluded.started_at END,
        epoch=epoch+(state IN ('finalizing','finished')),
        state=CASE WHEN state IN ('finalizing','finished') THEN 'recording' ELSE state END,
        permanent_error_code=CASE WHEN state IN ('finalizing','finished') AND permanent_error_code='stopped_by_user' THEN NULL ELSE permanent_error_code END,
        permanent_error_detail=CASE WHEN state IN ('finalizing','finished') AND permanent_error_code='stopped_by_user' THEN NULL ELSE permanent_error_detail END,
        last_error_code=CASE WHEN state IN ('finalizing','finished') AND last_error_code IN ('stopped_by_user','no_media') THEN NULL ELSE last_error_code END,
        last_error_detail=CASE WHEN state IN ('finalizing','finished') AND last_error_code IN ('stopped_by_user','no_media') THEN NULL ELSE last_error_detail END
        WHERE disk_stopped=0 OR state IN ('recording','queued')""",
        (*key, uuid4().hex, row["recording_root"] or str(root), row["room_id"], row["anchor_uid"],
         target["canonical"], config["min_tier"], config["max_tier"], row["recording_directory"], now, now))
    baidu_ledger.opened(db, key, origin=True)


def configure(store, target_id, *, enabled, min_tier, max_tier, now=None):
    from src.orchestrator.storage import ControlError
    now = time.time() if now is None else now
    if type(enabled) is not bool or any(type(v) is not int for v in (min_tier, max_tier)) or not 1 <= min_tier <= max_tier <= 5:
        raise ControlError("invalid_origin_settings", "请选择从低到高的清晰度区间", 422)
    with store.transaction() as db:
        t = db.execute("SELECT * FROM targets WHERE id=? AND enabled=1", (target_id,)).fetchone()
        if not t:
            raise ControlError("target_not_found", "找不到启用的主播", 404)
        old = settings(db, target_id)
        db.execute("INSERT OR REPLACE INTO origin_stream_settings VALUES(?,?,?,?,?)",
                   (target_id, int(enabled), min_tier, max_tier, now))
        key = target_id, t["session_key"]
        if old["enabled"] != enabled:
            db.execute("UPDATE targets SET control_revision=control_revision+1,updated_at=? WHERE id=?",
                       (now, target_id))
            db.execute("""UPDATE job_control_versions SET revision=revision+1 WHERE revision=? AND job_id IN (
                SELECT id FROM jobs WHERE target_id=? AND session_key=? AND stop_reason IS NULL
                AND status IN ('pending','starting','running'))""", (t["control_revision"], *key))
            store.origin_cache.clear(target_id)
        if not enabled and old["enabled"]:
            if db.execute(f"""UPDATE origin_stream_sessions SET state='finalizing',updated_at=?
                    WHERE {KEY} AND state IN ('recording','queued')""", (now, *key)).rowcount:
                fault(db, key, "stopped_by_user")
                from src.orchestrator import session_ledger
                session_ledger.invalidate_check(db, key)
                row = baidu_ledger.delivery(db, key)
                if (row and row["phase"] not in ("cancelled", "closed", "paused")
                        and (row["request_key"] or row["phase"] != "review")
                        and row["origin_stream"] and json.loads(row["binding"]).get("include_origin_stream", True)):
                    baidu_ledger.withdraw(db, row, "review", "已手动停拉本场选中的原始流，请核对原单")
        elif enabled and not old["enabled"]:
            # 只有接纳入口知道是否需要拆场。拒入时只保存设置，不操作旧场。
            store._accept_recording(db, target_id, now, origin_request=True)
            store.origin_cache.request(target_id)
        elif enabled:
            db.execute(f"""UPDATE origin_stream_sessions SET target_min_tier=?,target_max_tier=?
                WHERE {KEY} AND state IN ('recording','queued')""", (min_tier, max_tier, *key))
        result = settings(db, target_id)
    store.notify_wake()
    return result
