"""同场各轮先查录制依据，再按实际覆盖范围核对伴随空档。"""
from bisect import bisect_right

from src.companion.rank_health import interval_limit
from . import baidu_ledger
from .baidu_evidence import positive, require


def collect(db, key, session, clips, stream, *, include_companion=True, allow_sim_disable=False):
    # 未勾选伴随时仅读取视频/原始流相关列，避免伴随异步补写 resumed_at 扰动纯视频交付的 gate 比较。
    columns = "*" if include_companion else "target_id,session_key,seq,room_id,anchor_uid,job_id,reason,ended_at,reopened_at,origin_epoch"
    history = [dict(h) for h in db.execute(f"""SELECT {columns} FROM baidu_reopen_history
        WHERE target_id=? AND session_key=? ORDER BY seq""", key)]
    reopen = db.execute("SELECT * FROM session_reopens WHERE target_id=? AND session_key=?", key).fetchone()
    require(len(history) == (reopen["reopened_count"] if reopen else 0)
            and (not history or reopen["reopened_at"] == history[-1]["reopened_at"]), "复播历史次数不符")
    ends, boundaries = [], []
    for seq, h in enumerate(history, 1):
        require(h["seq"] == seq and h["reason"] == "anchor_offline" and h["room_id"] == session["room_id"]
                and h["anchor_uid"] == session["anchor_uid"] and positive(h["ended_at"])
                and positive(h["reopened_at"]) and (boundaries[-1] if boundaries else 0) < h["ended_at"]
                <= h["reopened_at"], "复播归属、次序或自然下播依据冲突")
        ends.append(h["ended_at"])
        boundaries.append(h["reopened_at"])
    require(positive(session["ended_at"]) and (not boundaries or session["ended_at"] > boundaries[-1]),
            "最后一轮缺少自然下播依据")
    ends.append(session["ended_at"])
    rounds = [dict(ended=end, job=None, epoch=None, start=None, queued=None, usable=False, saw_shutdown=False, sim_disabled=False) for end in ends]
    jobs = {}
    job_by_id = {}
    cancelled = [[] for _ in ends]
    for job in db.execute(f"""SELECT j.id,j.room_id,j.created_at,j.ended_at,j.status,j.exit_code,j.stop_reason,
            v.revision,{baidu_ledger.EMPTY_CANCEL} empty FROM jobs j LEFT JOIN job_control_versions v
            ON v.job_id=j.id WHERE j.target_id=? AND j.session_key=? ORDER BY j.created_at,j.rowid""", key):
        i = bisect_right(boundaries, job["created_at"])
        if job["empty"]:
            cancelled[i].append(dict(job))
        else:
            prev = rounds[i]["job"]
            handoff_ok = (
                prev is not None
                and prev["stop_reason"] in ("preempted", "rebind_switch", "scheduler_shutdown")
                and prev["exit_code"] == 0
                and prev["status"] in ("finished", "finished_with_warnings")
                and prev["ended_at"] <= job["created_at"]
            )
            require((prev is None or handoff_ok) and positive(job["created_at"]) and positive(job["ended_at"])
                    and job["created_at"] <= ends[i] and (i == len(history) or job["ended_at"] <= boundaries[i]),
                    "复播任务冲突或跨轮")
            if handoff_ok and prev["stop_reason"] == "scheduler_shutdown":
                rounds[i]["saw_shutdown"] = True
            item = dict(job)
            rounds[i]["job"] = item
            jobs[job["id"]] = i
            job_by_id[job["id"]] = item
    for entry in rounds:
        if entry["job"] is not None and entry["job"]["stop_reason"] in ("preempted", "rebind_switch", "scheduler_shutdown"):
            require(False, "本场因抢占、换机或主控关闭中断后未续录至自然下播，请人工核对")
    for clip in clips:
        i = jobs[clip["job_id"]]
        entry = rounds[i]
        owner = job_by_id[clip["job_id"]]
        stamp = clip["started_at"]
        require(positive(stamp) and owner["created_at"] <= stamp <= entry["ended"]
                and stamp <= owner["ended_at"], "模拟器片号与该轮起录时间冲突")
        entry["start"] = entry["start"] or stamp
        entry["usable"] |= clip["phase"] == "archived"
    previous_epoch = 0
    if stream:
        for p in stream["parts"]:
            if not p["has_media"]:
                continue
            stamp = p["started_at"]
            i = bisect_right(boundaries, stamp)
            entry = rounds[i]
            require(stamp <= entry["ended"] and (i == len(history) or p["ended_at"] <= boundaries[i])
                    and (entry["epoch"] == p["epoch"] or entry["epoch"] is None and p["epoch"] > previous_epoch),
                    "原始流源段跨轮或代次不符")
            entry["epoch"] = previous_epoch = p["epoch"]
            entry["start"] = min(entry["start"] or stamp, stamp)
            entry["usable"] |= p["state"] == "published"
    for i, entry in enumerate(rounds):
        job_id = entry["job"]["id"] if entry["job"] else None
        if entry["job"] is not None and entry["job"]["stop_reason"] == "simulator_disabled":
            # T164：双开中途手动关闭模拟器时，要求同轮由原始流正常覆盖至自然下播且模拟器正常退出。
            require(
                allow_sim_disable
                and entry["epoch"] is not None
                and entry["job"]["exit_code"] == 0
                and entry["job"]["status"] in ("finished", "finished_with_warnings", "cancelled"),
                "模拟器录制已在本场中途手动关闭，请人工核对",
            )
            entry["sim_disabled"] = True
        if entry["start"] is None:
            require(i > 0 and len(cancelled[i]) == 1, "该轮缺少可信的起录或排队依据")
            job = cancelled[i][0]
            require(job["room_id"] == session["room_id"] and job["revision"] is not None
                    and positive(job["ended_at"]) and boundaries[i-1] <= job["created_at"] <= entry["ended"]
                    and entry["ended"] <= job["ended_at"] <= (boundaries[i] if i < len(history) else float("inf")),
                    "复播排队取消的归属或时间不符")
            entry["queued"], job_id = job, job["id"]
        if i < len(history):
            h = history[i]
            require(h["job_id"] == job_id and (not stream or h["origin_epoch"] == entry["epoch"]),
                    "复播登记任务或源段代次与该轮不符")
        elif entry["epoch"] is not None:
            require(entry["epoch"] == stream["session"]["epoch"], "末轮借用了旧代次")
    return rounds, history


def check_gaps(info, meta):
    gaps = meta.get("gaps")
    require(isinstance(gaps, list) and len(gaps) == info["companion"]["gap_count"], "伴随缺口计数不符")
    warnings, resumed, pauses, seconds = [], [], [], []
    disconnected = False
    previous = 0
    for gap in gaps:
        require(isinstance(gap, dict), "伴随缺口记录不完整")
        start, end, reason = gap.get("started_at"), gap.get("ended_at"), gap.get("reason")
        require(positive(start) and previous <= start <= meta["ended_at"]
                and (end is None or positive(end) and start <= end <= meta["ended_at"]), "伴随缺口时间冲突")
        previous = start
        if reason == "session_reopened":
            require(end is not None and "recovered" not in gap, "复播记录缺少边界")
            resumed.append((start, end))
        elif reason in ("manual_resumed", "host_restart"):
            require(end is not None and "recovered" not in gap, "伴随续采记录不完整")
            if reason == "manual_resumed":
                pauses.append((start, end))
            warnings.append("伴随曾手动停采后恢复" if reason == "manual_resumed" else "伴随曾因主控重启中断")
        else:
            require(reason in ("ws_disconnected", "ws_reconnected", "ws_mode_switched", "network_error", "http_error",
                               "rate_limited", "credential_invalid", "credential_degraded",
                               "session_ended_during_gap", "thousand_failed", "audience34_failed",
                               "audience30_failed", "summary_failed")
                    and type(gap.get("recovered")) is bool and (end is not None or not gap["recovered"]),
                    "伴随缺口原因或恢复记录异常")
            disconnected |= not gap["recovered"] and (end is None or end >= info["ended"])
            if end is not None:
                seconds.append(end - start)
            if reason == "credential_invalid":
                warnings.append("伴随采集凭据曾失效")
            elif reason == "credential_degraded":
                warnings.append("伴随采集凭据曾缺失或失效，期间已自动降级纯游客采集（可能缺礼物／千钻榜）")
    count = sum(g["reason"] not in ("manual_resumed", "host_restart", "session_reopened") for g in gaps)
    if count:
        duration = f"，已知累计 {sum(seconds):.3f} 秒，最长 {max(seconds):.3f} 秒" if seconds else ""
        warnings.append(f"伴随断线 {count} 次{duration}，可能缺部分弹幕")
        if disconnected:
            warnings.append("伴随末段未重连，可能缺部分弹幕")
        elif all(gap.get("recovered", True) for gap in gaps):
            warnings.append("伴随已重连，缺口内的消息可能未采到")
    expected, rounds = [], info["rounds"]
    for i, h in enumerate(info["history"]):
        if not h["finished"] and h["previous_at"] is None and h["resumed_at"] is None:
            # 只有确实未覆盖的交界才能省略复播记录。普通掉线不能代替收尾或续采。
            require(meta["ended_at"] <= h["reopened_at"] or meta.get("started_at", 0) >= h["reopened_at"]
                    or any(a <= h["ended_at"] and h["reopened_at"] <= b for a, b in pauses),
                    "伴随覆盖的复播缺少收尾依据")
            continue
        start, end = h["previous_at"], h["resumed_at"]
        prior, following = rounds[i:i+2]
        before = prior["start"] or prior["queued"]["created_at"]
        after = following["start"] or following["queued"]["ended_at"]
        require(h["finished"] and all(positive(t) for t in (start, end, h["first_end"], h["confirmed"],
                h["scan"], h["ended_interval"]))
                and before <= h["first_end"] <= h["ended_at"] <= h["confirmed"] <= start
                and start <= h["reopened_at"] <= end <= after
                and h["confirmed"] - h["first_end"] <= interval_limit(h["scan"], h["ended_interval"])
                and start - h["confirmed"] <= h["scan"] + 10 and end - h["reopened_at"] <= h["scan"],
                "复播起止时间无法与下播、收尾和续录一一对应")
        expected.append((start, end))
    require(expected == resumed, "复播起止与伴随续采记录不符")
    return warnings
