"""每个目标只留最近一段连续下播证据。失败互不遮盖，10014 不改变录制决策。"""
import logging
import math

logger = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS companion_observations(
 target_id TEXT PRIMARY KEY REFERENCES targets(id) ON DELETE CASCADE, seq INTEGER, session_key TEXT,
 room_id TEXT, anchor_uid TEXT, last_live REAL, first_end REAL, confirmed REAL, broken INTEGER,
 ended_interval REAL);
"""


def record_observation(db, meta, room, completed, interval):
    target = db.execute("""SELECT id,session_key,room_id,anchor_uid,trusted_status,observed_status
        FROM targets WHERE id=? AND EXISTS(SELECT 1 FROM companion_settings WHERE target_id=targets.id
        AND enabled=1)""", (meta["target_id"],)).fetchone()
    if not target:
        return
    key = tuple(target)[:4]
    prior = db.execute("SELECT * FROM companion_observations WHERE target_id=?", (key[0],)).fetchone()
    if prior and tuple(prior[k] for k in ("session_key", "room_id", "anchor_uid")) != key[1:]:
        prior = None
    last_live = prior["last_live"] if prior else None
    broken = prior["broken"] if prior else 0
    first = confirmed = None
    if target["observed_status"] == "live" and key[2] and key[3]:
        last_live = completed
        broken = meta["seq"]
    elif (room is not None and target["observed_status"] == "ended" and (not room.room_id or room.room_id == key[2])
          and (not room.anchor_uid or room.anchor_uid == key[3]) and key[1] == meta["session_key"]):
        first = prior["first_end"] if prior and prior["first_end"] is not None else meta["observed_at"]
        if target["trusted_status"] == "ended" and prior and prior["first_end"] is not None and meta["observed_at"] - first >= interval:
            confirmed = prior["confirmed"] or completed
    else:
        broken = meta["seq"]
    db.execute("INSERT OR REPLACE INTO companion_observations VALUES(?,?,?,?,?,?,?,?,?,?)",
               (key[0], meta["seq"], *key[1:], last_live, first, confirmed, broken, interval))


def interval_limit(scan, ended):
    return scan + max(1, math.ceil(ended / scan)) * scan + 10


def snapshot(store, spec):
    row = store.row("""SELECT o.*, t.enabled AND s.enabled AND t.suppressed_session IS NOT t.session_key
        AND (t.auto_record OR t.record_session_key=t.session_key OR EXISTS (
            SELECT 1 FROM origin_stream_settings WHERE target_id=t.id AND enabled=1))
        AND t.trusted_status='ended' AND t.observed_status='ended'
        AND o.confirmed IS NOT NULL AND NOT EXISTS(SELECT 1 FROM isolated_test WHERE ended IS NOT NULL)
        AND NOT EXISTS(SELECT 1 FROM jobs j WHERE j.target_id=t.id AND j.session_key=t.session_key
            AND j.stop_reason IS NOT NULL
            AND j.stop_reason NOT IN ('anchor_offline','preempted','rebind_switch','scheduler_shutdown','simulator_disabled')) AS natural
        FROM targets t JOIN companion_settings s ON s.target_id=t.id
        JOIN companion_observations o ON o.target_id=t.id AND o.session_key=t.session_key
        AND o.room_id=t.room_id AND o.anchor_uid=t.anchor_uid
        WHERE t.id=? AND t.session_key=? AND t.room_id=? AND t.anchor_uid=?""",
        (spec.target_id, spec.session_key, spec.room_id, spec.anchor_uid))
    return dict(row) if row else {}


class RankHealth:
    def __init__(self, saved=None):
        self.sources = {
            source: dict((saved or {}).get(source, {}))
            for source in ("thousand", "audience34", "audience30")
        }

    def failure(self, source, code, detail, now):
        entry = self.sources[source]
        if not entry.get("error"):
            logger.warning("伴随榜单失败 source=%s code=%s", source, code)
        if not entry.get("error") or now >= entry["at"]:
            entry.update(error=code, detail=detail, at=now)
        entry["failures"] = entry.get("failures", 0) + 1

    def success(self, source):
        entry = self.sources[source]
        if entry.get("error"):
            logger.info("伴随榜单已恢复 source=%s failures=%s", source, entry.get("failures"))
        for key in ("pending", "error", "detail"):
            entry.pop(key, None)

    def defer(self, source, now, obs, scan):
        self.sources[source].setdefault("pending", dict(at=now, seq=obs.get("seq", 0), scan=scan,
            deadline=now + interval_limit(scan, obs.get("ended_interval", 10))))

    def reconcile(self, obs, now, scan, closing=False):
        changed = False
        for source, state in self.sources.items():
            item = state.get("pending")
            if not item:
                continue
            at = item["at"]
            broken = (not obs or obs["broken"] > item["seq"]
                      or (obs["last_live"] is not None and at <= obs["last_live"]))
            valid = (not broken and obs["natural"] and obs["first_end"] is not None
                     and obs["last_live"] is not None and obs["confirmed"] is not None
                     and obs["first_end"] - item.get("scan", scan) <= at <= obs["confirmed"] <= item["deadline"])
            if not valid and not broken and not closing and now < item["deadline"]:
                continue
            state.pop("pending")
            if not valid:
                self.failure(source, source + "_parse_failed", "榜单接口返回业务错误 status_code=10014", at)
            changed = True
        return changed

    def error(self):
        failed = [v for v in self.sources.values() if v.get("error")]
        if not failed:
            return None, None
        entry = max(failed, key=lambda v: v["at"])
        return entry["error"], entry["detail"]
