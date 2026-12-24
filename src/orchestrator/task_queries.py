"""按主播单场 (target_id, session_key) 聚合三通道采集任务（模拟器、原始流、伴随）。"""
from __future__ import annotations

import json
from pathlib import Path as FilePath
import time

from src.companion.config import LEGACY_ITEMS
from src.orchestrator import recording_archive
from src.orchestrator.queries import ACTIVE_SQL
from src.orchestrator.reasons import reason_object
from src.orchestrator.storage import ACTIVE, ControlError

ORIGIN_ACTIVE_SESSION_SQL = "('queued','recording','finalizing')"
ORIGIN_ACTIVE_VOLUME_SQL = "('preparing','deferred_space','retry_io')"
COMPANION_ACTIVE_SQL = "('connecting','collecting','collecting_guest','reconnecting','rate_limited','credential_invalid','closing')"

ORIGIN_ACTIVE_SESSION_SET = frozenset(("queued", "recording", "finalizing"))
ORIGIN_ACTIVE_VOLUME_SET = frozenset(("preparing", "deferred_space", "retry_io"))
COMPANION_ACTIVE_SET = frozenset(("connecting", "collecting", "collecting_guest", "reconnecting", "rate_limited", "credential_invalid", "closing"))
COMPANION_ISSUE_SET = frozenset(("collecting_guest", "reconnecting", "rate_limited", "credential_invalid"))
ORIGIN_NON_ISSUE_ERRORS = frozenset(("stopped_by_user",))


def _is_origin_issue_error(err: dict | None) -> bool:
    if not err:
        return False
    return err.get("code") not in ORIGIN_NON_ISSUE_ERRORS


def _compose_error(code: str | None, detail: str | None, fallback: str | None = None):
    if code and detail:
        return reason_object(f"{code}: {detail}", code)
    if code:
        return reason_object(code, code)
    if detail:
        return reason_object(detail, fallback or "unspecified")
    return None


def _is_volume_cleanup_warning(vol: dict) -> bool:
    code = vol.get("error_code") or ""
    detail = vol.get("error_detail") or ""
    return code in ("sources_cleanup_anomaly", "sources_cleanup_retry") or "work_cleanup_pending" in detail


def _is_volume_permanent_cleanup_warning(vol: dict) -> bool:
    code = vol.get("error_code") or ""
    detail = vol.get("error_detail") or ""
    return code == "sources_cleanup_anomaly" or "work_cleanup_pending" in detail


def _volume_object(vol: dict) -> dict:
    cleanup_warning = _is_volume_cleanup_warning(vol)
    actionable_failed = vol["state"] == "failed" and not bool(vol["sources_cleaned"])
    return dict(
        volume_index=int(vol["volume_index"]),
        state=vol["state"],
        file_name=vol["file_name"],
        file_path=vol["file_path"],
        size_bytes=vol["size_bytes"],
        duration_sec=vol["duration_sec"],
        has_audio=bool(vol["has_audio"]) if vol["has_audio"] is not None else None,
        actual_label=vol["actual_label"],
        source_count=int(vol["source_count"]),
        sources_cleaned=bool(vol["sources_cleaned"]),
        io_attempts=int(vol["io_attempts"] or 0),
        retry_at=vol["retry_at"],
        error_code=vol["error_code"],
        error_detail=vol["error_detail"],
        error=_compose_error(vol["error_code"], vol["error_detail"], "origin_volume_failed"),
        published_at=vol["published_at"],
        cleanup_warning=cleanup_warning,
        can_retry=actionable_failed,
        can_cleanup=actionable_failed,
    )


def _failed_segment_object(seg: dict) -> dict:
    raw_name = FilePath(seg["raw_path"]).name if seg.get("raw_path") else f"r{int(seg['run_seq']):04d}_p{int(seg['part_seq']):04d}.{seg.get('protocol') or 'flv'}"
    detail = seg.get("error_detail") or ""
    code = detail.split(":", 1)[0].strip() if detail else "origin_segment_failed"
    actionable = seg["state"] == "failed"
    return dict(
        run_seq=int(seg["run_seq"]),
        part_seq=int(seg["part_seq"]),
        protocol=seg["protocol"],
        file_name=raw_name,
        size_bytes=int(seg["size_bytes"] or 0),
        state=seg["state"],
        error=_compose_error(code, detail, "origin_segment_failed"),
        can_retry=actionable,
        can_cleanup=actionable,
    )


def _overall_status(
    *,
    active: bool,
    has_issue: bool,
    sim_summary: dict | None,
    origin_summary: dict | None,
    comp_summary: dict | None,
) -> str:
    sim_status = sim_summary["latest_job"]["status"] if sim_summary else None
    orig_state = origin_summary["state"] if origin_summary else None
    comp_state = comp_summary["state"] if comp_summary else None

    if active:
        if sim_status == "needs_reconcile":
            return "needs_reconcile"
        if sim_status == "running" or orig_state == "recording" or comp_state == "collecting":
            return "running"
        if (
            sim_status == "stopping"
            or orig_state == "finalizing"
            or (origin_summary and (origin_summary["pending_volumes"] > 0 or origin_summary["cleanup_retry_volumes"] > 0))
            or comp_state == "closing"
        ):
            return "finalizing"
        if comp_state in COMPANION_ISSUE_SET:
            return "attention"
        if sim_status == "starting" or comp_state == "connecting":
            return "starting"
        if sim_status == "pending" or orig_state == "queued":
            return "pending"
        return "running"

    if sim_summary and (sim_status == "archive_failed" or sim_summary["has_archive_problem"]):
        return "archive_failed"
    if (sim_status == "failed") or (
        sim_summary is None
        and origin_summary is not None
        and (origin_summary["failed_volumes"] > 0 or _is_origin_issue_error(origin_summary["permanent_error"]))
        and origin_summary["published_volumes"] == 0
    ):
        return "failed"
    if has_issue:
        return "finished_with_warnings"
    if sim_status == "cancelled" and origin_summary is None and comp_summary is None:
        return "cancelled"
    return "finished"


def _issue_summary(sim_summary: dict | None, origin_summary: dict | None, comp_summary: dict | None) -> str | None:
    parts: list[str] = []
    if sim_summary:
        latest = sim_summary["latest_job"]
        if sim_summary["has_archive_problem"] or latest["status"] == "archive_failed":
            parts.append(latest.get("archive_problem") or "录像归档失败")
        elif latest["status"] == "needs_reconcile":
            parts.append("模拟器任务待对账")
        elif latest["status"] == "failed":
            err = latest.get("error_reason") or {}
            parts.append(f"模拟器失败（{err.get('detail') or err.get('code') or 'failed'}）")
        elif latest["status"] == "finished_with_warnings":
            parts.append("模拟器完成但有警告")
        elif sim_summary["has_failed_attempt"]:
            parts.append(f"模拟器曾发生失败重试（共 {sim_summary['attempt_count']} 次尝试）")
        elif sim_summary["account_expired"]:
            parts.append("模拟器账号登录失效")
    if origin_summary:
        if origin_summary["failed_volumes"] > 0:
            parts.append(f"原始流 {origin_summary['failed_volumes']} 卷失败")
        if origin_summary["cleanup_warning_volumes"] > 0:
            parts.append(f"原始流 {origin_summary['cleanup_warning_volumes']} 卷清理告警")
        elif _is_origin_issue_error(origin_summary["permanent_error"]):
            err = origin_summary["permanent_error"]
            parts.append(f"原始流异常（{err.get('detail') or err.get('code')}）")
    if comp_summary:
        if comp_summary["state"] == "credential_invalid":
            parts.append("伴随凭据失效")
        elif comp_summary["state"] == "collecting_guest":
            parts.append("伴随已降级纯游客采集（缺少有效登录凭据）")
        elif comp_summary["state"] == "rate_limited":
            parts.append("伴随采集限流")
        elif comp_summary["state"] == "reconnecting":
            parts.append("伴随弹幕重连中")
        elif comp_summary["last_error"]:
            err = comp_summary["last_error"]
            parts.append(f"伴随异常（{err.get('detail') or err.get('code')}）")
    return "；".join(parts) or None


def _compute_can_stop(
    target: dict | None,
    session_key: str,
    sim_active: bool,
    origin_state: str | None,
    comp_state: str | None,
    target_retrying: bool,
) -> bool:
    if not target or not target["enabled"]:
        return False
    if target["session_key"] != session_key:
        return False
    if target["record_session_key"] != session_key:
        return False
    return bool(
        target["trusted_status"] in ("live", "unknown")
        or sim_active
        or target_retrying
        or (origin_state in ORIGIN_ACTIVE_SESSION_SET)
        or (comp_state is not None and comp_state not in ("idle", "finished", "stopped"))
    )


def _hydrate_tasks(db, keys: list[tuple[str, str]], *, include_detail: bool = False) -> list[dict]:
    if not keys:
        return []
    from .queries import hydrate_jobs

    target_ids = list({tid for tid, _ in keys})
    targets_map: dict[str, dict] = {}
    retrying_targets: set[str] = set()
    for start in range(0, len(target_ids), 200):
        chunk = target_ids[start:start + 200]
        ph = ",".join("?" for _ in chunk)
        for row in db.execute(
            f"""SELECT t.id, t.raw, t.nickname, t.enabled, t.trusted_status, t.session_key,
                       t.record_session_key, t.suppressed_session, t.attempts, t.note,
                       (SELECT reason FROM recording_blocks rb WHERE rb.target_id=t.id) AS block_reason
                FROM targets t WHERE t.id IN ({ph})""",
            chunk,
        ):
            targets_map[row["id"]] = dict(row)

    # 批量加载所选场次的 jobs、origin_stream_sessions、origin_stream_volumes、companion_sessions、recording_sessions
    jobs_by_key: dict[tuple[str, str], list[dict]] = {k: [] for k in keys}
    origin_by_key: dict[tuple[str, str], dict] = {}
    volumes_by_key: dict[tuple[str, str], list[dict]] = {k: [] for k in keys}
    comp_by_key: dict[tuple[str, str], dict] = {}
    comp_enabled_map: dict[str, bool] = {}
    rec_sess_by_key: dict[tuple[str, str], dict] = {}
    all_raw_jobs: list[dict] = []

    for start in range(0, len(keys), 100):
        chunk = keys[start:start + 100]
        values_sql = ",".join("(?,?)" for _ in chunk)
        flat = [v for pair in chunk for v in pair]
        for row in db.execute(
            f"""SELECT j.*, t.nickname, t.raw target_raw
                FROM jobs j LEFT JOIN targets t ON t.id=j.target_id
                WHERE (j.target_id, j.session_key) IN (VALUES {values_sql})
                ORDER BY j.created_at DESC, j.id DESC""",
            flat,
        ):
            all_raw_jobs.append(dict(row))
        for row in db.execute(
            f"""SELECT * FROM origin_stream_sessions
                WHERE (target_id, session_key) IN (VALUES {values_sql})""",
            flat,
        ):
            origin_by_key[(row["target_id"], row["session_key"])] = dict(row)
        for row in db.execute(
            f"""SELECT * FROM origin_stream_volumes
                WHERE (target_id, session_key) IN (VALUES {values_sql})
                ORDER BY volume_index ASC""",
            flat,
        ):
            volumes_by_key[(row["target_id"], row["session_key"])].append(dict(row))
        for row in db.execute(
            f"""SELECT * FROM companion_sessions
                WHERE (target_id, session_key) IN (VALUES {values_sql})""",
            flat,
        ):
            comp_by_key[(row["target_id"], row["session_key"])] = dict(row)
        for row in db.execute(
            f"""SELECT target_id, session_key, started_at, room_id FROM recording_sessions
                WHERE (target_id, session_key) IN (VALUES {values_sql})""",
            flat,
        ):
            rec_sess_by_key[(row["target_id"], row["session_key"])] = dict(row)

    for start in range(0, len(target_ids), 200):
        chunk = target_ids[start:start + 200]
        ph = ",".join("?" for _ in chunk)
        for row in db.execute(f"SELECT target_id, enabled FROM companion_settings WHERE target_id IN ({ph})", chunk):
            comp_enabled_map[row["target_id"]] = bool(row["enabled"])

    hydrated_jobs = hydrate_jobs(db, all_raw_jobs)
    raw_job_by_id = {r["id"]: r for r in all_raw_jobs}
    expired_job_ids: set[str] = set()
    if all_raw_jobs:
        jids = [r["id"] for r in all_raw_jobs]
        for start in range(0, len(jids), 200):
            chunk = jids[start:start + 200]
            ph = ",".join("?" for _ in chunk)
            for row in db.execute(
                f"SELECT DISTINCT job_id FROM events WHERE job_id IN ({ph}) AND kind='account_expired'",
                chunk,
            ):
                expired_job_ids.add(row["job_id"])

    for job in hydrated_jobs:
        raw = raw_job_by_id[job["id"]]
        jobs_by_key[(raw["target_id"], raw["session_key"])].append(job)

    # 判断每个主播当前场是否处于失败重试中（与 TARGET_VIEW 保持一致）
    for tid, target in targets_map.items():
        if not target["enabled"] or not target["session_key"]:
            continue
        if (
            target["record_session_key"] == target["session_key"]
            and target["attempts"] > 0
            and target["suppressed_session"] != target["session_key"]
            and not (target["note"] or "").startswith("needs_fix: ")
            and not (target["trusted_status"] == "live" and target["block_reason"])
        ):
            key = (tid, target["session_key"])
            sess_jobs = jobs_by_key.get(key, [])
            active_status = next((j["status"] for j in sess_jobs if j["status"] in ACTIVE), "")
            has_failure = any(
                j["ended_at"] is not None
                and (
                    j["status"] in ("failed", "needs_reconcile")
                    or (j["status"] in ("finished", "finished_with_warnings") and j["stop_reason"] is None)
                )
                for j in sess_jobs
            )
            if has_failure and active_status not in ("running", "stopping", "needs_reconcile"):
                retrying_targets.add(tid)

    results: list[dict] = []
    for key in keys:
        tid, skey = key
        target = targets_map.get(tid)
        sess_jobs = jobs_by_key.get(key, [])
        orig = origin_by_key.get(key)
        vols = volumes_by_key.get(key, [])
        comp = comp_by_key.get(key)
        rs = rec_sess_by_key.get(key)

        # 模拟器汇总
        sim_active = any(j["status"] in ACTIVE for j in sess_jobs)
        sim_summary = None
        sim_issue = False
        if sess_jobs:
            # 优先取当前活跃尝试，否则取最近一次尝试
            latest = next((j for j in sess_jobs if j["status"] in ACTIVE), sess_jobs[0])
            has_archive_problem = any(bool(j.get("archive_problem")) or j["status"] == "archive_failed" for j in sess_jobs)
            has_failed_attempt = any(j["status"] == "failed" for j in sess_jobs)
            acct_expired = any(j["id"] in expired_job_ids for j in sess_jobs)
            sim_issue = (
                any(j["status"] in ("failed", "finished_with_warnings", "needs_reconcile", "archive_failed") for j in sess_jobs)
                or has_archive_problem
                or acct_expired
            )
            sim_summary = dict(
                latest_job=latest,
                attempt_count=len(sess_jobs),
                finished_segment_count=sum(int(j["finished_segment_count"]) for j in sess_jobs),
                aborted_segment_count=sum(int(j["aborted_segment_count"]) for j in sess_jobs),
                has_archive_problem=has_archive_problem,
                has_failed_attempt=has_failed_attempt,
                account_expired=acct_expired,
            )

        # 原始流汇总
        origin_summary = None
        origin_active = False
        origin_issue = False
        if orig:
            published_vols = sum(1 for v in vols if v["state"] == "published")
            pending_vols = sum(1 for v in vols if v["state"] in ORIGIN_ACTIVE_VOLUME_SET)
            failed_vols = sum(1 for v in vols if v["state"] == "failed")
            cleanup_retry_vols = sum(
                1 for v in vols
                if v["state"] == "published" and not v["sources_cleaned"] and v["error_code"] == "sources_cleanup_retry"
            )
            cleanup_warn_vols = sum(1 for v in vols if _is_volume_cleanup_warning(v))
            perm_cleanup_warn_vols = sum(1 for v in vols if _is_volume_permanent_cleanup_warning(v))
            origin_active = (
                orig["state"] in ORIGIN_ACTIVE_SESSION_SET
                or pending_vols > 0
                or cleanup_retry_vols > 0
            )
            perm_err = _compose_error(orig["permanent_error_code"], orig["permanent_error_detail"])
            last_err = _compose_error(orig["last_error_code"], orig["last_error_detail"])
            origin_issue = bool(
                _is_origin_issue_error(perm_err) or failed_vols > 0 or perm_cleanup_warn_vols > 0
            )
            origin_summary = dict(
                state=orig["state"],
                actual_label=orig["actual_label"],
                actual_resolution=orig["actual_resolution"],
                reconnect_count=int(orig["reconnect_count"] or 0),
                estimated_gap_sec=float(orig["estimated_gap_sec"] or 0.0),
                hls_missing_segments=int(orig["hls_missing_segments"] or 0),
                published_volumes=published_vols,
                pending_volumes=pending_vols,
                failed_volumes=failed_vols,
                cleanup_warning_volumes=cleanup_warn_vols,
                cleanup_retry_volumes=cleanup_retry_vols,
                permanent_error=perm_err,
                last_error=last_err,
                directory=orig["directory"],
                updated_at=float(orig["updated_at"]),
            )

        # 伴随汇总
        comp_summary = None
        comp_active = False
        comp_issue = False
        if comp:
            comp_active = comp["state"] in COMPANION_ACTIVE_SET
            comp_err = _compose_error(comp["last_error_code"], comp["last_error_detail"])
            comp_issue = comp["state"] in COMPANION_ISSUE_SET or comp_err is not None
            comp_summary = dict(
                state=comp["state"],
                room_id=comp["room_id"],
                message_count=int(comp["message_count"] or 0),
                thousand_updated_at=comp["thousand_updated_at"],
                thousand_changes=int(comp["thousand_changes"] or 0),
                audience34_updated_at=comp["audience34_updated_at"],
                audience34_changes=int(comp["audience34_changes"] or 0),
                gap_count=int(comp["gap_count"] or 0),
                last_error=comp_err,
                directory=comp["directory"],
                updated_at=float(comp["updated_at"]),
            )

        active = sim_active or origin_active or comp_active
        has_issue = sim_issue or origin_issue or comp_issue
        overall = _overall_status(
            active=active,
            has_issue=has_issue,
            sim_summary=sim_summary,
            origin_summary=origin_summary,
            comp_summary=comp_summary,
        )

        # 场次时间推导
        start_candidates: list[float] = []
        update_candidates: list[float] = []
        end_candidates: list[float] = []
        if rs and rs["started_at"]:
            start_candidates.append(float(rs["started_at"]))
        for j in sess_jobs:
            start_candidates.append(float(j["created_at"]))
            update_candidates.append(float(j["ended_at"] or j["started_at"] or j["created_at"]))
            if j["ended_at"] is not None:
                end_candidates.append(float(j["ended_at"]))
        if orig:
            o_start = float(orig["started_at"]) if orig["started_at"] else float(orig["updated_at"])
            start_candidates.append(o_start)
            update_candidates.append(float(orig["updated_at"]))
            if not origin_active:
                end_candidates.append(float(orig["updated_at"]))
        if comp:
            c_start = float(comp["started_at"]) if comp["started_at"] else float(comp["updated_at"])
            start_candidates.append(c_start)
            update_candidates.append(float(comp["updated_at"]))
            if not comp_active:
                end_candidates.append(float(comp["updated_at"]))

        started_at = min(start_candidates) if start_candidates else 0.0
        updated_at = max(update_candidates) if update_candidates else started_at
        ended_at = None if active else (max(end_candidates) if end_candidates else updated_at)

        room_id = (
            (rs["room_id"] if rs else None)
            or (orig["room_id"] if orig else None)
            or (comp["room_id"] if comp else None)
            or (raw_job_by_id[sess_jobs[0]["id"]]["room_id"] if sess_jobs else None)
        )

        can_stop = _compute_can_stop(
            target,
            skey,
            sim_active,
            orig["state"] if orig else None,
            comp["state"] if comp else None,
            tid in retrying_targets,
        )

        item = dict(
            target_id=tid,
            session_key=skey,
            nickname=target["nickname"] if target else None,
            target_raw=target["raw"] if target else None,
            room_id=room_id,
            started_at=started_at,
            updated_at=updated_at,
            ended_at=ended_at,
            active=active,
            overall_status=overall,
            has_issue=has_issue,
            issue_summary=_issue_summary(sim_summary, origin_summary, comp_summary),
            can_stop=can_stop,
            simulator=sim_summary,
            origin=origin_summary,
            companion=comp_summary,
        )
        if include_detail:
            failed_segs = (
                [
                    _failed_segment_object(dict(r))
                    for r in db.execute(
                        """SELECT run_seq,part_seq,protocol,raw_path,size_bytes,state,error_detail
                           FROM origin_stream_segments
                           WHERE target_id=? AND session_key=? AND volume_index IS NULL
                             AND state IN ('failed','manual_cleaned')
                           ORDER BY run_seq ASC, part_seq ASC""",
                        key,
                    )
                ]
                if orig and origin_summary
                else []
            )
            item["simulator_jobs"] = sess_jobs
            item["origin_detail"] = (
                dict(
                    **origin_summary,
                    target_min_tier=int(orig["target_min_tier"]),
                    target_max_tier=int(orig["target_max_tier"]),
                    actual_tier=orig["actual_tier"],
                    disk_stopped=bool(orig["disk_stopped"]),
                    volumes=[_volume_object(v) for v in vols],
                    failed_segments=failed_segs,
                )
                if orig and origin_summary
                else None
            )
            comp_meta = None
            if comp and comp["directory"]:
                try:
                    raw_meta = json.loads((FilePath(comp["directory"]) / "meta.json").read_text(encoding="utf-8"))
                    if isinstance(raw_meta, dict):
                        comp_meta = raw_meta
                except (OSError, ValueError):
                    comp_meta = None
            item["companion_detail"] = (
                dict(
                    **comp_summary,
                    enabled=comp_enabled_map.get(tid, False),
                    channel_mode=comp_meta.get("channel_mode") if comp_meta else None,
                    effective_items=(
                        comp_meta.get("effective_items")
                        if comp_meta and isinstance(comp_meta.get("effective_items"), dict)
                        else (LEGACY_ITEMS.to_dict() if comp_meta else None)
                    ),
                )
                if comp and comp_summary
                else None
            )
        results.append(item)
    return results


def list_tasks(db, filters: dict, limit: int = 50, offset: int = 0, now: float | None = None) -> dict:
    now = time.time() if now is None else now
    active_flag = bool(filters.get("active", True))
    target_id = filters.get("target_id")
    channel = filters.get("channel")
    has_issue = filters.get("has_issue")
    from_time = filters.get("from_time")
    to_time = filters.get("to_time")

    # 活跃场次键集合（全部走状态部分/组合索引）
    active_cte = f"""active_keys AS (
        SELECT target_id, session_key FROM jobs WHERE status IN {ACTIVE_SQL}
        UNION
        SELECT target_id, session_key FROM origin_stream_sessions WHERE state IN {ORIGIN_ACTIVE_SESSION_SQL}
        UNION
        SELECT target_id, session_key FROM origin_stream_volumes
         WHERE state IN {ORIGIN_ACTIVE_VOLUME_SQL}
            OR (state='published' AND sources_cleaned=0 AND error_code='sources_cleanup_retry')
        UNION
        SELECT target_id, session_key FROM companion_sessions WHERE state IN {COMPANION_ACTIVE_SQL}
    )"""

    if active_flag:
        # 活跃场次量级很小（通常个位数至几十个），直接围绕 active_keys 构造候选
        base_cte = f"""WITH {active_cte},
        candidates AS (
            SELECT ak.target_id, ak.session_key,
                   COALESCE(
                       MIN(
                           COALESCE((SELECT MIN(j.created_at) FROM jobs j WHERE j.target_id=ak.target_id AND j.session_key=ak.session_key), 1e18),
                           COALESCE((SELECT CASE WHEN o.started_at>0 THEN o.started_at ELSE o.updated_at END FROM origin_stream_sessions o WHERE o.target_id=ak.target_id AND o.session_key=ak.session_key), 1e18),
                           COALESCE((SELECT CASE WHEN c.started_at>0 THEN c.started_at ELSE c.updated_at END FROM companion_sessions c WHERE c.target_id=ak.target_id AND c.session_key=ak.session_key), 1e18),
                           COALESCE((SELECT rs.started_at FROM recording_sessions rs WHERE rs.target_id=ak.target_id AND rs.session_key=ak.session_key), 1e18)
                       ),
                       0
                   ) AS started_at
            FROM active_keys ak
        )"""
    else:
        base_cte = f"""WITH {active_cte},
        raw_sources AS (
            SELECT target_id, session_key, MIN(created_at) AS ts FROM jobs GROUP BY target_id, session_key
            UNION ALL
            SELECT target_id, session_key, CASE WHEN started_at>0 THEN started_at ELSE updated_at END AS ts FROM origin_stream_sessions
            UNION ALL
            SELECT target_id, session_key, CASE WHEN started_at>0 THEN started_at ELSE updated_at END AS ts FROM companion_sessions
        ),
        candidates AS (
            SELECT r.target_id, r.session_key,
                   MIN(r.ts, COALESCE(rs.started_at, r.ts)) AS started_at
            FROM (SELECT target_id, session_key, MIN(ts) AS ts FROM raw_sources GROUP BY target_id, session_key) r
            LEFT JOIN recording_sessions rs ON rs.target_id=r.target_id AND rs.session_key=r.session_key
            WHERE NOT EXISTS (
                SELECT 1 FROM active_keys ak WHERE ak.target_id=r.target_id AND ak.session_key=r.session_key
            )
        )"""

    conditions: list[str] = []
    params: list = []
    if target_id:
        conditions.append("c.target_id=?")
        params.append(target_id)
    if from_time is not None:
        conditions.append("c.started_at>=?")
        params.append(from_time)
    if to_time is not None:
        conditions.append("c.started_at<?")
        params.append(to_time)
    if channel == "simulator":
        conditions.append("EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=c.target_id AND j.session_key=c.session_key)")
    elif channel == "origin":
        conditions.append("EXISTS (SELECT 1 FROM origin_stream_sessions o WHERE o.target_id=c.target_id AND o.session_key=c.session_key)")
    elif channel == "companion":
        conditions.append("EXISTS (SELECT 1 FROM companion_sessions cm WHERE cm.target_id=c.target_id AND cm.session_key=c.session_key)")

    if has_issue is not None:
        issue_expr = """(
            EXISTS (
                SELECT 1 FROM jobs j
                WHERE j.target_id=c.target_id AND j.session_key=c.session_key
                  AND (
                      j.status IN ('failed','finished_with_warnings','needs_reconcile','archive_failed')
                      OR EXISTS (SELECT 1 FROM archive_file_errors f WHERE f.job_id=j.id)
                      OR EXISTS (SELECT 1 FROM events e WHERE e.job_id=j.id AND e.kind='account_expired')
                  )
            )
            OR EXISTS (
                SELECT 1 FROM origin_stream_sessions o
                WHERE o.target_id=c.target_id AND o.session_key=c.session_key
                  AND o.permanent_error_code IS NOT NULL
                  AND o.permanent_error_code <> 'stopped_by_user'
            )
            OR EXISTS (
                SELECT 1 FROM origin_stream_volumes v
                WHERE v.target_id=c.target_id AND v.session_key=c.session_key
                  AND (
                      v.state='failed'
                      OR v.error_code='sources_cleanup_anomaly'
                      OR COALESCE(v.error_detail,'') LIKE '%work_cleanup_pending%'
                  )
            )
            OR EXISTS (
                SELECT 1 FROM companion_sessions cm
                WHERE cm.target_id=c.target_id AND cm.session_key=c.session_key
                  AND (
                      cm.state IN ('collecting_guest','reconnecting','rate_limited','credential_invalid')
                      OR cm.last_error_code IS NOT NULL
                  )
            )
        )"""
        conditions.append(issue_expr if has_issue else f"NOT {issue_expr}")

    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    page_rows = db.execute(
        base_cte
        + " SELECT c.target_id, c.session_key, COUNT(*) OVER() AS _total_count FROM candidates c"
        + where
        + " ORDER BY c.started_at DESC, c.target_id DESC, c.session_key DESC LIMIT ? OFFSET ?",
        (*params, limit, offset),
    ).fetchall()
    if page_rows:
        total = int(page_rows[0]["_total_count"])
    elif offset > 0:
        total = int(db.execute(base_cte + " SELECT count(*) FROM candidates c" + where, params).fetchone()[0])
    else:
        total = 0
    keys = [(r["target_id"], r["session_key"]) for r in page_rows]
    items = _hydrate_tasks(db, keys, include_detail=False)
    return dict(items=items, total=total, limit=limit, offset=offset, generated_at=now)


def get_task_detail(
    db,
    *,
    target_id: str | None = None,
    session_key: str | None = None,
    job_id: str | None = None,
) -> dict:
    focus_job_id: str | None = None
    if job_id:
        row = db.execute("SELECT target_id, session_key FROM jobs WHERE id=?", (job_id,)).fetchone()
        if not row:
            raise ControlError("task_not_found", "任务不存在", 404)
        target_id, session_key = row["target_id"], row["session_key"]
        focus_job_id = job_id
    elif not target_id or not session_key:
        raise ControlError("invalid_parameters", "必须提供 job_id 或成对的 target_id 与 session_key", 422)

    exists = db.execute(
        """SELECT 1 FROM jobs WHERE target_id=? AND session_key=?
           UNION ALL SELECT 1 FROM origin_stream_sessions WHERE target_id=? AND session_key=?
           UNION ALL SELECT 1 FROM companion_sessions WHERE target_id=? AND session_key=?
           LIMIT 1""",
        (target_id, session_key, target_id, session_key, target_id, session_key),
    ).fetchone()
    if not exists:
        raise ControlError("task_not_found", "场次任务不存在", 404)

    detail = _hydrate_tasks(db, [(target_id, session_key)], include_detail=True)[0]
    detail["focus_job_id"] = focus_job_id
    return detail


def resolve_origin_folder(store, target_id: str, session_key: str) -> FilePath:
    row = store.row(
        "SELECT recording_root, directory FROM origin_stream_sessions WHERE target_id=? AND session_key=?",
        (target_id, session_key),
    )
    if not row:
        raise ControlError("task_not_found", "找不到该场次的原始流记录", 404)
    if not row["directory"]:
        raise ControlError("folder_not_found", "该场次原始流尚未生成输出目录", 404)
    root = FilePath(row["recording_root"])
    directory = FilePath(row["directory"])
    if not root.is_dir() or not recording_archive.stable(root):
        raise ControlError("folder_not_found", f"原录像根不可用：{root}", 404)
    if not recording_archive.stable(directory) or not directory.is_relative_to(root):
        raise ControlError("path_forbidden", "原始流目录不在已登记录像根目录内", 403)
    origin_dir = directory / "原始流"
    if origin_dir.is_dir() and recording_archive.stable(origin_dir):
        return origin_dir
    if directory.is_dir():
        return directory
    raise ControlError("folder_not_found", f"原始流目录不可用：{origin_dir}", 404)
