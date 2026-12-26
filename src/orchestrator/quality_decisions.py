"""尾片覆盖的结构化裁决。原始事件和风险始终保留，只改变有效告警视图。"""
import json
import math

from . import recording_tail


SCHEMA = """
CREATE TABLE IF NOT EXISTS segment_quality(
 job_id TEXT NOT NULL, segment_index INTEGER NOT NULL, coverage TEXT,
 ignored TEXT NOT NULL DEFAULT '[]', effective_count INTEGER, last_effective REAL,
 media_issue INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(job_id,segment_index),
 FOREIGN KEY(job_id,segment_index) REFERENCES segments(job_id,segment_index)
);
"""


def covered(db, key, event, check, scan):
    proof = dict(run=event.get("run_id"), generation=event.get("generation_id"),
                 handoff=event.get("event_seq"), scan=scan, last_live=check["last_live"],
                 first_ended=check["first_ended"], confirmed=check["confirmed_at"])
    db.execute("""INSERT INTO segment_quality(job_id,segment_index,coverage) VALUES(?,?,?)
        ON CONFLICT(job_id,segment_index) DO UPDATE SET coverage=excluded.coverage""",
               (*key, json.dumps(proof)))


def effective(row):
    raw = json.loads(row["risk_json"] or "[]")
    if "ignored" not in row.keys() or not row["ignored"]:
        return raw
    ignored = json.loads(row["ignored"])
    return [item for item in raw if item.get("event_seq") not in ignored]


def _number(value):
    return type(value) in (float, int) and math.isfinite(value)


def _exclude(row, risks):
    if not (row["coverage"] and row["stop_reason"] == "anchor_offline" and row["is_final"]
            and row["origin"] == "automatic"
            and row["phase"] in ("staged", "archived") and row["decoded"]
            and row["archive_state"] in ("staged", "published", "archived")
            and row["status"] == row["verdict"] == "finished"
            and row["last_piece"]):
        return []
    decoded = json.loads(row["decoded"] or "{}")
    if not (decoded.get("identity") or (row["archive_path"] and row["archive_identity"])):
        return []
    proof = json.loads(row["coverage"])
    event = json.loads(row["handoff"])
    tail = event.get("tail") or {}
    if not (tail.get("reason") in recording_tail.OFFLINE_TAIL_SUPPRESS_REASONS and event.get("closed") is True
            and proof["run"] and row["worker_run_id"] == proof["run"] == row["run_id"]
            and type(proof["generation"]) is int and proof["generation"] > 0
            and row["generation"] == proof["generation"]
            and type(proof["handoff"]) is int and event.get("event_seq") == proof["handoff"]):
        return []

    def same(item):
        return (item.get("job_id") == row["job_id"] and item.get("segment_index") == row["segment_index"]
                and item.get("generation_id") == proof["generation"] and item.get("run_id") == proof["run"]
                and type(item.get("event_seq")) is int and 0 < item["event_seq"] <= proof["handoff"]
                and (item is event or (item["event_seq"] < proof["handoff"]
                     and sum(r.get("event_seq") == item["event_seq"] for r in risks) == 1)))

    ends = [r for r in risks if r.get("flag") == "terminal_stall"]
    if (len(ends) != 1 or not same(event) or not same(ends[0])
            or not _number(tail.get("last_media_at"))
            or ends[0].get("suspected_start_time") != tail["last_media_at"]):
        return []
    end = ends[0]
    ignored = [end["event_seq"]]
    if tail.get("reason") == "player_video_stalled":
        return ignored
    interval = tail.get("static_interval")
    if (type(interval) is not int or interval <= 0 or end.get("static_interval") != interval
            or type(tail.get("frozen_frame_seq")) is not int
            or tail["frozen_frame_seq"] != tail.get("closed_frame_seq")):
        return ignored
    linked = [r for r in risks if r.get("flag") == "static_picture" and r.get("static_interval") == interval]
    if len(linked) != 1 or not same(linked[0]):
        return ignored
    item = linked[0]
    start = item.get("suspected_start_time")
    live = proof["last_live"]
    opened = event.get("playback_started_at")
    if opened is None:
        opened = row["started_at"]
    if (item.get("continued") is not False or item["event_seq"] >= end["event_seq"]
            or not _number(start) or not _number(opened) or start < opened
            or not _number(proof["confirmed"]) or start > proof["confirmed"]):
        return ignored
    if ((_number(live) and live < start) or
            (live is None and _number(proof["first_ended"]) and _number(proof["scan"])
             and proof["scan"] > 0 and proof["first_ended"] - proof["scan"] <= start)):
        ignored.append(item["event_seq"])
    return ignored


def recompute(db, job_id, index=None):
    """在原写事务内重算，迟到归档和迟到风险走同一路径，不重跑任务收尾。"""
    job = db.execute("SELECT status,exit_code,collection_complete FROM jobs WHERE id=?", (job_id,)).fetchone()
    success = (job and job["status"] in ("finished", "finished_with_warnings")
               and job["exit_code"] == 0 and job["collection_complete"])
    if not success:
        if job and job["status"] in ("failed", "cancelled", "finished", "finished_with_warnings"):
            db.execute("""UPDATE segment_quality SET ignored='[]',effective_count=NULL,last_effective=NULL
                WHERE job_id=? AND ignored<>'[]'""", (job_id,))
        return
    sql = """SELECT s.*,j.stop_reason,j.worker_run_id,c.origin,c.phase,c.verdict,c.run_id,c.generation,
        c.handoff,c.decoded,q.coverage,NOT EXISTS(SELECT 1 FROM segments later WHERE later.job_id=s.job_id
        AND later.segment_index>s.segment_index) last_piece
        FROM segments s JOIN jobs j ON j.id=s.job_id
        LEFT JOIN segment_checks c USING(job_id,segment_index)
        LEFT JOIN segment_quality q USING(job_id,segment_index) WHERE s.job_id=?"""
    rows = db.execute(sql if index is None else sql+" AND s.segment_index=?",
                      (job_id,) if index is None else (job_id, index))
    for row in rows:
        risks = json.loads(row["risk_json"] or "[]")
        ignored = _exclude(row, risks)
        keep = [r for r in risks if r.get("event_seq") not in ignored]
        last = max((r["timestamp"] if _number(r.get("timestamp")) else row["updated_at"] for r in keep), default=None)
        decoded = json.loads(row["decoded"] or "{}")
        issue = bool(decoded.get("warnings") or decoded.get("audio_action") or row["status"] == "aborted"
                     or row["phase"] in ("held", "review", "reviewing")
                     or row["archive_state"] in ("staged_review", "review", "review_published", "review_saved"))
        db.execute("""INSERT INTO segment_quality(job_id,segment_index,ignored,effective_count,last_effective,media_issue)
            VALUES(?,?,?,?,?,?) ON CONFLICT(job_id,segment_index) DO UPDATE SET ignored=excluded.ignored,
            effective_count=excluded.effective_count,last_effective=excluded.last_effective,media_issue=excluded.media_issue""",
                   (job_id, row["segment_index"], json.dumps(ignored), len(keep), last, int(issue)))
    # 原有归档待核对和 Worker 质量告警分开记账。只有涉及尾片覆盖的任务才会因
    # 验片结果撤销降级，普通任务仍按真实风险、中断和独立归档状态展示。
    flags = db.execute("""SELECT max(coalesce(q.effective_count,coalesce(s.risk_json,'[]')<>'[]')>0
            OR s.status='aborted') risk, max(q.media_issue) issue, max(q.coverage IS NOT NULL) covered,
        max(q.ignored<>'[]') cleared,
        min(s.status='finished' AND s.archive_state IN ('staged','published','archived')) complete
        FROM segments s LEFT JOIN segment_quality q USING(job_id,segment_index) WHERE s.job_id=?""", (job_id,)).fetchone()
    if flags["risk"] or (flags["covered"] and flags["issue"]):
        db.execute("UPDATE jobs SET status='finished_with_warnings' WHERE id=? AND status='finished'", (job_id,))
    elif flags["cleared"] and flags["complete"]:
        db.execute("UPDATE jobs SET status='finished' WHERE id=? AND status='finished_with_warnings'", (job_id,))
