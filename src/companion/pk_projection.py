"""单场 PK 战局确定性投影、分值跳变与外房 PK 贡献者抽取（ADR 0037）。"""

from __future__ import annotations

from collections import deque
from typing import Any, Callable

from .pk_parser import is_anonymous_uid

SCOPE_PRIORITY = {
    "full_top100": 5,
    "ws_top20": 4,
    "anchor_map": 3,
    "finish_top3": 2,
    "guest_top3": 1,
}

MAX_SCORE_CHANGES = 120


def contributor_scope_priority(scope: str, user_count: int) -> int:
    """严格遵循 Spec 三.2 权威优先级：full_top100 > ws_top20 > anchor_map > finish_top3 > guest_top3；空榜永不覆写非空榜。"""
    if user_count <= 0:
        return 0
    return SCOPE_PRIORITY.get(scope, 1)


def _int_value(raw: Any) -> int | None:
    if isinstance(raw, bool) or raw is None:
        return None
    if isinstance(raw, int):
        return raw
    if isinstance(raw, str) and raw.strip().isdigit():
        return int(raw.strip())
    return None


def _infer_scope(data: dict[str, Any], group: dict[str, Any]) -> str:
    explicit = group.get("scope") or data.get("ranklist_scope")
    if isinstance(explicit, str) and explicit in SCOPE_PRIORITY:
        return explicit
    kind = data.get("kind")
    if kind == "ranklist_snapshot":
        return "full_top100"
    if kind == "http_snapshot":
        return "guest_top3"
    if kind == "finish":
        return "finish_top3"
    return "ws_top20"


def _is_ended_observation(data: dict[str, Any]) -> bool:
    kind = data.get("kind")
    if kind in ("finish", "punish_end"):
        return True
    return kind == "status" and data.get("status_raw") in (2, 3)


def _phase_from_observation(data: dict[str, Any], current_phase: str) -> str:
    kind = data.get("kind")
    status = data.get("status_raw")
    if kind == "punish_end" or (kind in ("finish", "status") and status == 3):
        return "ended"
    if kind == "finish":
        return "punish" if status == 2 else "ended"
    if kind == "status":
        if status == 2:
            return "punish"
        if status == 1 and current_phase == "unknown":
            return "running"
    if kind in ("start", "scores") and current_phase not in ("punish", "ended"):
        return "running"
    if kind == "http_snapshot" and current_phase == "unknown":
        return "punish" if status == 2 else "running"
    return current_phase


def _is_anon_user(user: dict[str, Any]) -> bool:
    if user.get("is_anonymous"):
        return True
    sec = user.get("sec_uid")
    uid = user.get("uid")
    if uid is not None and str(uid).strip() == "111111":
        return True
    return is_anonymous_uid(uid) and not (isinstance(sec, str) and sec.strip())


def _user_key_for_contributor(user: dict[str, Any]) -> str | None:
    if _is_anon_user(user):
        return None
    uid = user.get("uid")
    if uid is not None and not is_anonymous_uid(str(uid)):
        return f"uid:{str(uid).strip()}"
    sec = user.get("sec_uid")
    if isinstance(sec, str) and sec.strip():
        return f"sec:{sec.strip()}"
    return None


def _merge_anchor(store: dict[str, dict[str, Any]], anchor_id: str | None, patch: dict[str, Any]) -> None:
    if not anchor_id:
        return
    entry = store.setdefault(
        str(anchor_id),
        {
            "anchor_id": str(anchor_id),
            "sec_anchor_id": None,
            "nickname": None,
            "room_id": None,
            "team_id": None,
            "team_score": None,
            "value": None,
            "display": None,
            "quality": "unknown",
            "battle_rank": None,
            "relative_text": None,
        },
    )
    for key, val in patch.items():
        if key not in entry:
            continue
        if key == "team_id":
            if isinstance(val, int) and val > 0:
                entry[key] = val
            continue
        if val is not None and val != "":
            entry[key] = val


def _locate_ts(
    ts_sec: float | None,
    segments: list[dict[str, Any]] | None,
    origin_volumes: list[dict[str, Any]] | None,
    locate_fn: Callable[..., tuple[dict[str, Any] | None, str | None]] | None,
) -> tuple[dict[str, Any] | None, str | None]:
    if ts_sec is None or (not segments and not origin_volumes):
        return None, None
    fn = locate_fn
    if fn is None:
        from .reader import _locate_segment

        fn = _locate_segment
    return fn(ts_sec, segments or [], origin_volumes)


def build_battles_from_records(
    records: list[dict[str, Any]],
    *,
    host_anchor_id: str | None = None,
    segments: list[dict[str, Any]] | None = None,
    origin_volumes: list[dict[str, Any]] | None = None,
    locate_fn: Callable[..., tuple[dict[str, Any] | None, str | None]] | None = None,
) -> list[dict[str, Any]]:
    """按战局时间顺序列出单场所有 PK 战局快照（统一委托 IncrementalPkProjector 保持单一逻辑来源）。"""
    ordered = sorted(
        (r for r in records if isinstance(r, dict) and isinstance(r.get("pk"), dict)),
        key=lambda r: (
            float(r.get("received_at") or 0.0),
            int((r.get("pk") or {}).get("source_time_ms") or 0),
        ),
    )
    projector = IncrementalPkProjector()
    for rec in ordered:
        projector.feed(rec)
    battles: list[dict[str, Any]] = []
    for bid in projector.order_ids:
        snap = projector.battles[bid].to_snapshot(
            host_anchor_id=host_anchor_id,
            segments=segments,
            origin_volumes=origin_volumes,
            locate_fn=locate_fn,
        )
        if snap is not None:
            battles.append(snap)
    return battles


def compact_battle_brief(battle: dict[str, Any], *, index: int) -> dict[str, Any]:
    """生成战局列表与顶部实时 PK 条使用的紧凑摘要（不含百人贡献榜数组）。"""
    return {
        "index": index,
        "battle_id": battle["battle_id"],
        "channel_id": battle["channel_id"],
        "mode_label": battle["mode_label"],
        "is_team_mode": battle["is_team_mode"],
        "phase": battle["phase"],
        "state": battle["state"],
        "anchor_count": battle["anchor_count"],
        "start_time_ms": battle["start_time_ms"],
        "end_time_ms": battle["end_time_ms"],
        "punish_start_ms": battle["punish_start_ms"],
        "duration_seconds": battle["duration_seconds"],
        "punish_duration_seconds": battle["punish_duration_seconds"],
        "full_ranklist_status": battle["full_ranklist_status"],
        "full_ranklist_reason": battle["full_ranklist_reason"],
        "first_received_at": battle["first_received_at"],
        "last_received_at": battle["last_received_at"],
        "start_segment_ref": battle["start_segment_ref"],
        "end_segment_ref": battle["end_segment_ref"],
        "anchors": [
            {
                "anchor_id": a["anchor_id"],
                "nickname": a["nickname"],
                "team_id": a["team_id"],
                "team_score": a.get("team_score"),
                "value": a["value"],
                "display": a["display"],
                "battle_rank": a["battle_rank"],
                "is_host": a["is_host"],
            }
            for a in battle["anchors"]
        ],
    }


def summarize_pk_for_room(battles: list[dict[str, Any]], *, is_live: bool) -> dict[str, Any]:
    """供 /summary 返回的轻量 PK 摘要：仅在直播期活跃或惩罚期返回 active_battle，平时零占位。"""
    if not battles:
        return {"battle_count": 0, "active_battle": None}
    active = None
    if is_live:
        for idx in range(len(battles) - 1, -1, -1):
            b = battles[idx]
            if b["phase"] in ("running", "punish"):
                active = compact_battle_brief(b, index=idx + 1)
                break
    return {"battle_count": len(battles), "active_battle": active}


def extract_external_pk_appearances(
    records: list[dict[str, Any]],
    *,
    host_anchor_id: str | None,
) -> list[dict[str, Any]]:
    """从单场 PK 观察中按每局各外房主播的最高权威榜抽取去重后的非匿名外房 PK 贡献者记录。"""
    battles = build_battles_from_records(records, host_anchor_id=host_anchor_id)
    host_str = str(host_anchor_id).strip() if host_anchor_id else None
    out: list[dict[str, Any]] = []
    for battle in battles:
        bid = battle["battle_id"]
        mode_label = battle["mode_label"]
        anchor_meta = {a["anchor_id"]: a for a in battle["anchors"]}
        for aid, grp in battle["contributors_by_anchor"].items():
            if not aid or aid == "__unknown__":
                continue
            if host_str and aid == host_str:
                continue
            peer = anchor_meta.get(aid) or {}
            peer_nick = peer.get("nickname")
            peer_room = peer.get("room_id")
            obs_ms = grp.get("observed_at_ms") or battle.get("end_time_ms") or battle.get("start_time_ms")
            obs_sec = (obs_ms / 1000.0) if isinstance(obs_ms, (int, float)) and obs_ms > 0 else float(battle.get("last_received_at") or 0.0)
            seen_keys: set[str] = set()
            for u in grp.get("users") or ():
                if not isinstance(u, dict) or _is_anon_user(u):
                    continue
                ukey = _user_key_for_contributor(u)
                if not ukey or ukey in seen_keys:
                    continue
                seen_keys.add(ukey)
                out.append(
                    {
                        "battle_id": bid,
                        "peer_anchor_id": aid,
                        "peer_anchor_nickname": peer_nick,
                        "peer_room_id": peer_room,
                        "mode_label": mode_label,
                        "uid": u.get("uid"),
                        "sec_uid": u.get("sec_uid"),
                        "display_name": u.get("nickname"),
                        "nickname": u.get("nickname"),
                        "hidden": u.get("hidden"),
                        "mystery_man": u.get("mystery_man"),
                        "is_anonymous": u.get("is_anonymous"),
                        "pay_grade_level": u.get("pay_grade_level"),
                        "score_value": u.get("value"),
                        "rank_position": u.get("position"),
                        "observed_at": obs_sec,
                    }
                )
    return out


class _IncrementalBattleState:
    """单局 PK 战局增量累加器：仅保紧凑战局态与最近 MAX_SCORE_CHANGES 条跳分，不常驻万级原始行。"""

    def __init__(self, battle_id: str) -> None:
        self.battle_id = battle_id
        self.channel_id: str | None = None
        self.mode_label: str | None = None
        self.mode_priority = 0
        self.is_team_mode = False
        self.duration_seconds: int | None = None
        self.punish_duration_seconds: int | None = None
        self.start_time_ms: int | None = None
        self.end_time_ms: int | None = None
        self.punish_start_ms: int | None = None
        self.season_hint: str | None = None
        self.pk_value_unit_type: str | None = None
        self.anchor_relative_score: str | None = None
        self.contributer_total_uv: int | None = None
        self.phase = "unknown"
        self.state = "unknown"
        self.ranklist_status_by_anchor: dict[str, tuple[str, str | None]] = {}
        self.default_ranklist_status: tuple[str, str | None] | None = None
        self.first_received_at: float | None = None
        self.last_received_at = 0.0
        self.anchors_map: dict[str, dict[str, Any]] = {}
        self.contributors_best: dict[str, tuple[int, int, dict[str, Any]]] = {}
        self.score_changes: deque[dict[str, Any]] = deque(maxlen=MAX_SCORE_CHANGES)
        self.prev_score_vals: dict[str, int | None] = {}
        self.prev_army_scores: dict[tuple[str, str], int] = {}
        self.pending_helpers: list[dict[str, Any]] = []

    def apply(self, rec: dict[str, Any]) -> None:
        data = rec.get("pk")
        if not isinstance(data, dict):
            return
        recv_sec = float(rec.get("received_at") or 0.0)
        if recv_sec > 0:
            self.first_received_at = recv_sec if self.first_received_at is None else min(self.first_received_at, recv_sec)
            self.last_received_at = max(self.last_received_at, recv_sec)
        ts_ms = int(data.get("source_time_ms") or round(recv_sec * 1000))

        if data.get("kind") == "ranklist_status":
            target_aid = str(data.get("target_anchor_id") or "").strip()
            new_st = str(data.get("status") or "unavailable")
            new_reason = data.get("reason")
            if target_aid:
                cur_st = self.ranklist_status_by_anchor.get(target_aid)
                if cur_st is None or cur_st[0] != "available":
                    self.ranklist_status_by_anchor[target_aid] = (new_st, new_reason)
            elif self.default_ranklist_status is None or self.default_ranklist_status[0] != "available":
                self.default_ranklist_status = (new_st, new_reason)
            return

        if data.get("battle_id"):
            self.battle_id = str(data["battle_id"])
        if data.get("channel_id"):
            self.channel_id = str(data["channel_id"])
        if data.get("mode_label"):
            cand_label = str(data["mode_label"])
            cand_prio = (
                3
                if data.get("kind") == "start" and cand_label != "PK"
                else (
                    2
                    if data.get("kind") in ("finish", "http_snapshot") and cand_label != "PK"
                    else (1 if cand_label != "PK" else 0)
                )
            )
            if self.mode_label is None or cand_prio > self.mode_priority:
                self.mode_label = cand_label
                self.mode_priority = cand_prio
        if data.get("is_team_mode"):
            self.is_team_mode = True
        if isinstance(data.get("duration_seconds"), int) and data["duration_seconds"] > 0:
            self.duration_seconds = data["duration_seconds"]
        if isinstance(data.get("punish_duration_seconds"), int) and data["punish_duration_seconds"] > 0:
            self.punish_duration_seconds = data["punish_duration_seconds"]
        if data.get("season_hint"):
            self.season_hint = str(data["season_hint"])
        if data.get("pk_value_unit_type"):
            self.pk_value_unit_type = str(data["pk_value_unit_type"])
        if data.get("anchor_relative_score"):
            self.anchor_relative_score = str(data["anchor_relative_score"])
        if isinstance(data.get("contributer_total_uv"), int):
            self.contributer_total_uv = data["contributer_total_uv"]

        since = data.get("start_time_ms") or (ts_ms if data.get("kind") == "start" else None)
        if isinstance(since, int) and since > 0:
            self.start_time_ms = min(self.start_time_ms or since, since)

        ended = _is_ended_observation(data)
        self.phase = _phase_from_observation(data, self.phase)
        if ended:
            self.state = "ended"
            if ts_ms:
                self.end_time_ms = max(self.end_time_ms or ts_ms, ts_ms)
            if self.phase == "punish" and ts_ms and self.punish_start_ms is None:
                self.punish_start_ms = ts_ms
        elif self.state != "ended" and data.get("kind") in ("start", "scores", "http_snapshot"):
            self.state = "running"

        for a in data.get("anchors") or ():
            if isinstance(a, dict):
                _merge_anchor(self.anchors_map, a.get("anchor_id"), a)
                tid = a.get("team_id")
                if isinstance(tid, int) and tid > 0:
                    self.is_team_mode = True

        scores_list = data.get("scores") or []
        if scores_list and (self.state != "ended" or ended):
            step_deltas: list[dict[str, Any]] = []
            any_changed = False
            for sc in scores_list:
                if not isinstance(sc, dict):
                    continue
                aid = sc.get("anchor_id")
                tid = sc.get("team_id")
                _merge_anchor(
                    self.anchors_map,
                    aid,
                    {
                        "value": sc.get("value"),
                        "display": sc.get("display"),
                        "quality": sc.get("quality"),
                        "battle_rank": sc.get("battle_rank"),
                        "team_id": tid if isinstance(tid, int) and tid > 0 else None,
                        "team_score": sc.get("team_score"),
                        "relative_text": sc.get("relative_text"),
                    },
                )
                if isinstance(tid, int) and tid > 0:
                    self.is_team_mode = True
                if aid:
                    aid_str = str(aid)
                    cur_num = _int_value(sc.get("value"))
                    has_prev = aid_str in self.prev_score_vals
                    prev_num = self.prev_score_vals.get(aid_str)
                    if has_prev and cur_num is not None and prev_num is not None:
                        delta: int | None = cur_num - prev_num
                        if cur_num != prev_num:
                            any_changed = True
                    else:
                        delta = None
                    self.prev_score_vals[aid_str] = cur_num
                    step_deltas.append(
                        {
                            "anchor_id": aid_str,
                            "nickname": self.anchors_map.get(aid_str, {}).get("nickname"),
                            "value": sc.get("value"),
                            "display": sc.get("display"),
                            "delta": delta,
                            "battle_rank": sc.get("battle_rank"),
                        }
                    )
            if any_changed and step_deltas:
                self.score_changes.append(
                    {
                        "timestamp_ms": ts_ms,
                        "received_at": recv_sec or (ts_ms / 1000.0),
                        "kind": data.get("kind"),
                        "scores": step_deltas,
                        "recent_helpers": self.pending_helpers[:6],
                    }
                )
                self.pending_helpers = []

        if data.get("kind") == "ranklist_snapshot":
            target_aid = str(data.get("target_anchor_id") or "").strip()
            if target_aid:
                self.ranklist_status_by_anchor[target_aid] = ("available", None)
            else:
                self.default_ranklist_status = ("available", None)

        new_helpers: list[dict[str, Any]] = []
        for group in data.get("contributors") or ():
            if not isinstance(group, dict):
                continue
            aid = group.get("anchor_id")
            if aid:
                _merge_anchor(self.anchors_map, str(aid), {})
            scope = _infer_scope(data, group)
            users_raw = group.get("users") if isinstance(group.get("users"), list) else []
            prio = contributor_scope_priority(scope, len(users_raw))

            if aid and scope in ("ws_top20", "full_top100"):
                for u in users_raw[:10]:
                    if not isinstance(u, dict) or _is_anon_user(u):
                        continue
                    uid_key = str(u.get("uid") or "").strip()
                    cur_u = _int_value(u.get("value"))
                    if not uid_key or cur_u is None:
                        continue
                    prev_u = self.prev_army_scores.get((str(aid), uid_key), 0)
                    if cur_u > prev_u:
                        new_helpers.append(
                            {
                                "anchor_id": str(aid),
                                "uid": uid_key,
                                "sec_uid": u.get("sec_uid"),
                                "nickname": u.get("nickname"),
                                "value": u.get("value"),
                                "delta": cur_u - prev_u,
                                "is_anonymous": False,
                                "user_key": _user_key_for_contributor(u),
                            }
                        )
                    self.prev_army_scores[(str(aid), uid_key)] = max(prev_u, cur_u)

            key = str(aid) if aid else "__unknown__"
            existing = self.contributors_best.get(key)
            if not users_raw and existing is not None and existing[2].get("users"):
                continue
            if existing is None or prio > existing[0] or (prio == existing[0] and ts_ms >= existing[1]):
                users_copy = []
                for u in users_raw:
                    if not isinstance(u, dict):
                        continue
                    copy_u = dict(u)
                    anon = _is_anon_user(copy_u)
                    copy_u["is_anonymous"] = anon
                    copy_u["user_key"] = None if anon else _user_key_for_contributor(copy_u)
                    users_copy.append(copy_u)
                self.contributors_best[key] = (
                    prio,
                    ts_ms,
                    {
                        "anchor_id": str(aid) if aid else None,
                        "source_scope": scope,
                        "total_uv": (
                            group.get("total_uv")
                            if isinstance(group.get("total_uv"), int)
                            else (self.contributer_total_uv if scope == "full_top100" else None)
                        ),
                        "relative_score": group.get("relative_score")
                        or (self.anchor_relative_score if scope == "full_top100" else None),
                        "observed_at_ms": ts_ms,
                        "users_total": len(users_copy),
                        "users": users_copy,
                    },
                )

        if new_helpers:
            if self.score_changes and 0 <= (ts_ms - self.score_changes[-1]["timestamp_ms"]) <= 5000:
                existing_helpers = self.score_changes[-1]["recent_helpers"]
                if len(existing_helpers) < 6:
                    existing_helpers.extend(new_helpers[: 6 - len(existing_helpers)])
            else:
                self.pending_helpers.extend(new_helpers)
                if len(self.pending_helpers) > 12:
                    self.pending_helpers = self.pending_helpers[-12:]

    def _sorted_anchors(self, host_anchor_id: str | None) -> list[dict[str, Any]]:
        host_str = str(host_anchor_id).strip() if host_anchor_id else None
        anchors = [dict(a, is_host=bool(host_str and a["anchor_id"] == host_str)) for a in self.anchors_map.values()]
        anchors.sort(
            key=lambda a: (
                a["team_id"] if self.is_team_mode and isinstance(a.get("team_id"), int) else 0,
                a["battle_rank"] if isinstance(a.get("battle_rank"), int) and a["battle_rank"] > 0 else 999,
                -(_int_value(a.get("value")) if _int_value(a.get("value")) is not None else -1),
                0 if a.get("is_host") else 1,
                a["anchor_id"],
            )
        )
        return anchors

    def _host_ranklist_status(self, host_anchor_id: str | None) -> tuple[str, str | None]:
        host_str = str(host_anchor_id).strip() if host_anchor_id else None
        if host_str and host_str in self.ranklist_status_by_anchor:
            return self.ranklist_status_by_anchor[host_str]
        if self.default_ranklist_status is not None:
            return self.default_ranklist_status
        if host_str:
            grp = self.contributors_best.get(host_str)
            if grp and grp[2].get("source_scope") == "full_top100":
                return "available", None
        return "not_fetched", None

    def to_brief(
        self,
        *,
        index: int,
        host_anchor_id: str | None = None,
        segments: list[dict[str, Any]] | None = None,
        origin_volumes: list[dict[str, Any]] | None = None,
        locate_fn: Callable[..., tuple[dict[str, Any] | None, str | None]] | None = None,
    ) -> dict[str, Any]:
        anchors = self._sorted_anchors(host_anchor_id)
        full_st, full_reason = self._host_ranklist_status(host_anchor_id)
        start_sec = (self.start_time_ms / 1000.0) if self.start_time_ms else self.first_received_at
        end_sec = (self.end_time_ms / 1000.0) if self.end_time_ms else (self.last_received_at if self.state == "ended" else None)
        start_seg_ref, _ = _locate_ts(start_sec, segments, origin_volumes, locate_fn)
        end_seg_ref, _ = _locate_ts(end_sec, segments, origin_volumes, locate_fn)
        return {
            "index": index,
            "battle_id": self.battle_id,
            "channel_id": self.channel_id,
            "mode_label": self.mode_label or ("团战" if self.is_team_mode else "PK"),
            "is_team_mode": self.is_team_mode,
            "phase": self.phase,
            "state": self.state,
            "anchor_count": len(anchors),
            "start_time_ms": self.start_time_ms,
            "end_time_ms": self.end_time_ms,
            "punish_start_ms": self.punish_start_ms,
            "duration_seconds": self.duration_seconds,
            "punish_duration_seconds": self.punish_duration_seconds,
            "full_ranklist_status": full_st,
            "full_ranklist_reason": full_reason,
            "first_received_at": self.first_received_at,
            "last_received_at": self.last_received_at,
            "start_segment_ref": start_seg_ref,
            "end_segment_ref": end_seg_ref,
            "anchors": [
                {
                    "anchor_id": a["anchor_id"],
                    "nickname": a["nickname"],
                    "team_id": a["team_id"],
                    "team_score": a.get("team_score"),
                    "value": a["value"],
                    "display": a["display"],
                    "battle_rank": a["battle_rank"],
                    "is_host": a["is_host"],
                }
                for a in anchors
            ],
        }

    def to_snapshot(
        self,
        *,
        host_anchor_id: str | None = None,
        segments: list[dict[str, Any]] | None = None,
        origin_volumes: list[dict[str, Any]] | None = None,
        locate_fn: Callable[..., tuple[dict[str, Any] | None, str | None]] | None = None,
    ) -> dict[str, Any]:
        anchors = self._sorted_anchors(host_anchor_id)
        nick_by_anchor = {a["anchor_id"]: a["nickname"] for a in anchors}
        changes_out: list[dict[str, Any]] = []
        for change in self.score_changes:
            scores_copy = [
                {**sc, "nickname": sc.get("nickname") or nick_by_anchor.get(sc["anchor_id"])}
                for sc in change["scores"]
            ]
            seg_ref, pos_reason = _locate_ts(change["received_at"], segments, origin_volumes, locate_fn)
            changes_out.append(
                {
                    "timestamp_ms": change["timestamp_ms"],
                    "received_at": change["received_at"],
                    "kind": change["kind"],
                    "scores": scores_copy,
                    "recent_helpers": list(change["recent_helpers"]),
                    "segment_ref": seg_ref,
                    "position_unavailable_reason": pos_reason,
                }
            )
        contributors_by_anchor: dict[str, dict[str, Any]] = {}
        for key, (_, _, grp) in self.contributors_best.items():
            st_pair = self.ranklist_status_by_anchor.get(key)
            st_val = st_pair[0] if st_pair else ("available" if grp.get("source_scope") == "full_top100" else "not_fetched")
            st_reason = st_pair[1] if st_pair else None
            contributors_by_anchor[key] = {
                **grp,
                "full_ranklist_status": st_val,
                "full_ranklist_reason": st_reason,
            }
        full_st, full_reason = self._host_ranklist_status(host_anchor_id)
        start_sec = (self.start_time_ms / 1000.0) if self.start_time_ms else self.first_received_at
        end_sec = (self.end_time_ms / 1000.0) if self.end_time_ms else (self.last_received_at if self.state == "ended" else None)
        start_seg_ref, _ = _locate_ts(start_sec, segments, origin_volumes, locate_fn)
        end_seg_ref, _ = _locate_ts(end_sec, segments, origin_volumes, locate_fn)
        return {
            "battle_id": self.battle_id,
            "channel_id": self.channel_id,
            "mode_label": self.mode_label or ("团战" if self.is_team_mode else "PK"),
            "is_team_mode": self.is_team_mode,
            "phase": self.phase,
            "state": self.state,
            "start_time_ms": self.start_time_ms,
            "end_time_ms": self.end_time_ms,
            "punish_start_ms": self.punish_start_ms,
            "duration_seconds": self.duration_seconds,
            "punish_duration_seconds": self.punish_duration_seconds,
            "season_hint": self.season_hint,
            "pk_value_unit_type": self.pk_value_unit_type,
            "anchor_relative_score": self.anchor_relative_score,
            "contributer_total_uv": self.contributer_total_uv,
            "anchor_count": len(anchors),
            "anchors": anchors,
            "contributors_by_anchor": contributors_by_anchor,
            "score_changes": changes_out,
            "full_ranklist_status": full_st,
            "full_ranklist_reason": full_reason,
            "first_received_at": self.first_received_at,
            "last_received_at": self.last_received_at,
            "start_segment_ref": start_seg_ref,
            "end_segment_ref": end_seg_ref,
        }

    def estimated_bytes(self) -> int:
        users = sum(len(grp[2].get("users") or ()) for grp in self.contributors_best.values())
        return 4096 + len(self.anchors_map) * 512 + len(self.score_changes) * 512 + users * 384 + len(self.prev_army_scores) * 64

    def to_cache_dict(self) -> dict[str, Any]:
        return {
            "battle_id": self.battle_id,
            "channel_id": self.channel_id,
            "mode_label": self.mode_label,
            "mode_priority": self.mode_priority,
            "is_team_mode": self.is_team_mode,
            "duration_seconds": self.duration_seconds,
            "punish_duration_seconds": self.punish_duration_seconds,
            "start_time_ms": self.start_time_ms,
            "end_time_ms": self.end_time_ms,
            "punish_start_ms": self.punish_start_ms,
            "season_hint": self.season_hint,
            "pk_value_unit_type": self.pk_value_unit_type,
            "anchor_relative_score": self.anchor_relative_score,
            "contributer_total_uv": self.contributer_total_uv,
            "phase": self.phase,
            "state": self.state,
            "ranklist_status_by_anchor": {k: list(v) for k, v in self.ranklist_status_by_anchor.items()},
            "default_ranklist_status": list(self.default_ranklist_status) if self.default_ranklist_status else None,
            "first_received_at": self.first_received_at,
            "last_received_at": self.last_received_at,
            "anchors_map": self.anchors_map,
            "contributors_best": {k: [v[0], v[1], v[2]] for k, v in self.contributors_best.items()},
            "score_changes": list(self.score_changes),
        }

    @classmethod
    def from_cache_dict(cls, raw: dict[str, Any]) -> "_IncrementalBattleState":
        st = cls(str(raw["battle_id"]))
        st.channel_id = raw.get("channel_id")
        st.mode_label = raw.get("mode_label")
        st.mode_priority = int(raw.get("mode_priority") or 0)
        st.is_team_mode = bool(raw.get("is_team_mode"))
        st.duration_seconds = raw.get("duration_seconds")
        st.punish_duration_seconds = raw.get("punish_duration_seconds")
        st.start_time_ms = raw.get("start_time_ms")
        st.end_time_ms = raw.get("end_time_ms")
        st.punish_start_ms = raw.get("punish_start_ms")
        st.season_hint = raw.get("season_hint")
        st.pk_value_unit_type = raw.get("pk_value_unit_type")
        st.anchor_relative_score = raw.get("anchor_relative_score")
        st.contributer_total_uv = raw.get("contributer_total_uv")
        st.phase = str(raw.get("phase") or "unknown")
        st.state = str(raw.get("state") or "unknown")
        st.ranklist_status_by_anchor = {
            str(k): (str(v[0]), v[1]) for k, v in (raw.get("ranklist_status_by_anchor") or {}).items()
        }
        d_st = raw.get("default_ranklist_status")
        st.default_ranklist_status = (str(d_st[0]), d_st[1]) if d_st else None
        st.first_received_at = raw.get("first_received_at")
        st.last_received_at = float(raw.get("last_received_at") or 0.0)
        st.anchors_map = dict(raw.get("anchors_map") or {})
        st.contributors_best = {
            str(k): (int(v[0]), int(v[1]), v[2]) for k, v in (raw.get("contributors_best") or {}).items()
        }
        st.score_changes = deque(raw.get("score_changes") or (), maxlen=MAX_SCORE_CHANGES)
        return st


class IncrementalPkProjector:
    """T140：按 pk_events.jsonl 偏移增量喂入的战局投影器，零原始列表常驻，O(battles) 输出 summary。"""

    def __init__(self) -> None:
        self.battles: dict[str, _IncrementalBattleState] = {}
        self.order_ids: list[str] = []
        self.by_channel: dict[str, str] = {}
        self.active_battle_id: str | None = None
        self.active_last_ts = 0.0
        self._temp_records: dict[str, list[dict[str, Any]]] = {}

    def feed(self, rec: dict[str, Any]) -> None:
        if not isinstance(rec, dict):
            return
        pk = rec.get("pk")
        if not isinstance(pk, dict):
            return
        recv = float(rec.get("received_at") or 0.0)
        bid = pk.get("battle_id")
        cid = pk.get("channel_id")
        bid_str = str(bid).strip() if bid is not None and str(bid).strip() else None
        cid_str = str(cid).strip() if cid is not None and str(cid).strip() else None

        if bid_str:
            resolved = bid_str
            if cid_str:
                self.by_channel[cid_str] = resolved
            temp_key = f"ch:{cid_str}" if cid_str else None
            if temp_key and temp_key in self.battles and temp_key != resolved:
                self.battles.pop(temp_key, None)
                self.order_ids = [x for x in self.order_ids if x != temp_key]
                prior = self._temp_records.pop(temp_key, [])
                if resolved not in self.battles:
                    self.battles[resolved] = _IncrementalBattleState(resolved)
                    self.order_ids.append(resolved)
                st = self.battles[resolved]
                for old_rec in prior:
                    st.apply(old_rec)
        elif cid_str and cid_str in self.by_channel:
            resolved = self.by_channel[cid_str]
        elif self.active_battle_id and (recv - self.active_last_ts) <= 900.0:
            resolved = self.active_battle_id
        elif cid_str:
            resolved = f"ch:{cid_str}"
        else:
            return

        if resolved not in self.battles:
            self.battles[resolved] = _IncrementalBattleState(resolved)
            self.order_ids.append(resolved)
        if resolved.startswith("ch:"):
            buf = self._temp_records.setdefault(resolved, [])
            if len(buf) < 128:
                buf.append(rec)
        self.battles[resolved].apply(rec)

        if pk.get("kind") != "punish_end":
            self.active_battle_id = resolved
            self.active_last_ts = max(self.active_last_ts, recv)
        elif self.active_battle_id == resolved:
            self.active_last_ts = max(self.active_last_ts, recv)

    def battle_count(self) -> int:
        return len(self.order_ids)

    def summarize(self, *, host_anchor_id: str | None, is_live: bool) -> dict[str, Any]:
        if not self.order_ids:
            return {"battle_count": 0, "active_battle": None}
        active = None
        if is_live:
            for idx in range(len(self.order_ids) - 1, -1, -1):
                st = self.battles[self.order_ids[idx]]
                if st.phase in ("running", "punish"):
                    active = st.to_brief(index=idx + 1, host_anchor_id=host_anchor_id)
                    break
        return {"battle_count": len(self.order_ids), "active_battle": active}

    def list_briefs_and_selected(
        self,
        *,
        host_anchor_id: str | None,
        battle_id: str | None = None,
        segments: list[dict[str, Any]] | None = None,
        origin_volumes: list[dict[str, Any]] | None = None,
        locate_fn: Callable[..., tuple[dict[str, Any] | None, str | None]] | None = None,
    ) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        briefs = [
            self.battles[bid].to_brief(
                index=idx + 1,
                host_anchor_id=host_anchor_id,
                segments=segments,
                origin_volumes=origin_volumes,
                locate_fn=locate_fn,
            )
            for idx, bid in enumerate(self.order_ids)
        ]
        selected_state: _IncrementalBattleState | None = None
        if battle_id:
            selected_state = self.battles.get(battle_id)
        elif self.order_ids:
            selected_state = self.battles[self.order_ids[-1]]
        selected = (
            selected_state.to_snapshot(
                host_anchor_id=host_anchor_id,
                segments=segments,
                origin_volumes=origin_volumes,
                locate_fn=locate_fn,
            )
            if selected_state is not None
            else None
        )
        return briefs, selected

    def find_contributor(
        self,
        ukey: str,
        *,
        host_anchor_id: str | None,
        identity_keys_fn: Callable[[Any], list[str]],
    ) -> tuple[dict[str, Any], bool] | None:
        host_uid = str(host_anchor_id or "").strip()
        for bid in reversed(self.order_ids):
            st = self.battles[bid]
            for aid, (_, _, grp) in st.contributors_best.items():
                is_external = bool(host_uid and str(aid or "").strip() != host_uid)
                for u in grp.get("users") or ():
                    if not isinstance(u, dict) or u.get("is_anonymous"):
                        continue
                    if ukey in identity_keys_fn(u):
                        return u, is_external
        return None

    def estimated_bytes(self) -> int:
        return 4096 + sum(st.estimated_bytes() for st in self.battles.values())

    def to_cache_dict(self) -> dict[str, Any]:
        return {
            "order_ids": list(self.order_ids),
            "by_channel": dict(self.by_channel),
            "active_battle_id": self.active_battle_id,
            "active_last_ts": self.active_last_ts,
            "battles": {bid: st.to_cache_dict() for bid, st in self.battles.items()},
        }

    @classmethod
    def from_cache_dict(cls, raw: dict[str, Any]) -> "IncrementalPkProjector":
        proj = cls()
        proj.order_ids = [str(x) for x in (raw.get("order_ids") or ())]
        proj.by_channel = {str(k): str(v) for k, v in (raw.get("by_channel") or {}).items()}
        proj.active_battle_id = raw.get("active_battle_id")
        proj.active_last_ts = float(raw.get("active_last_ts") or 0.0)
        proj.battles = {
            str(bid): _IncrementalBattleState.from_cache_dict(st_raw)
            for bid, st_raw in (raw.get("battles") or {}).items()
        }
        return proj
