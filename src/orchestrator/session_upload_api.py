"""主播的自动投稿设置及场次交付摘要。"""

import asyncio
import json
import time
from pathlib import Path as FilePath
from typing import Annotated, Literal
from uuid import UUID

from fastapi import Path, Query
from fastapi.responses import FileResponse
from pydantic import Field

from .storage import ControlError
from .upload_platform import BridgeError, DTO
from . import baidu_ledger, baidu_platform, quality_decisions, recording_archive, recording_review, segment_checks, session_ledger
from .upload_manifest import baidu_path
from .segment_upload_store import selection_evidence, encode
from .session_deliveries import session_name
from .queries import quality_flags


TargetId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]


class PostingSettings(DTO):
    enabled: bool
    preview: dict
    media_source: Literal["simulator", "origin_stream", "both"] = "simulator"
    deployment: str | None = Field(default=None, min_length=1, max_length=128)
    account_id: str | None = Field(default=None, min_length=1, max_length=128)
    remote_user_id: str | None = Field(default=None, pattern=r"^[1-9][0-9]{0,31}$")
    category_id: int | None = Field(default=None, ge=1, le=65535)


class BaiduSettings(DTO):
    enabled: bool
    revision: int = Field(ge=0)
    preview: dict
    deployment: str | None = Field(default=None, min_length=1, max_length=128)
    account_id: str | None = Field(default=None, min_length=1, max_length=128)
    remote_user_id: str | None = Field(default=None, pattern=r"^[1-9][0-9]*$")
    parent: str | None = Field(default=None, max_length=4096)
    confirmed: bool = False
    include_companion: bool = True
    include_companion_raw: bool = True
    include_origin_stream: bool = True


class BaiduClose(DTO):
    version: int = Field(ge=1)
    confirmed: bool


class Choice(DTO):
    session_key: str = Field(min_length=1,max_length=160)
    request_id: str = Field(min_length=16,max_length=80)
    version: int = Field(ge=0)
    snapshot: str = Field(min_length=1,max_length=1048576)
    action: Literal["submit","keep"]
    selected: list[Annotated[int,Field(ge=1)]] = Field(default_factory=list)
    selected_origin: list[Annotated[int,Field(ge=1)]] = Field(default_factory=list)
    deployment: str | None = Field(default=None,max_length=128)
    account_id: str | None = Field(default=None,max_length=128)
    remote_user_id: str | None = Field(default=None,pattern=r"^[1-9][0-9]{0,31}$")
    category_id: int | None = Field(default=None,ge=1,le=65535)


def review_file(row):
    if (not row["recording_root"] or not row["recording_directory"] or not row["archive_path"]
            or not row["archive_identity"] or row["session_index"] is None):
        return None
    root = FilePath(row["recording_root"])
    folder = FilePath(row["recording_directory"])
    if (row["session_root"] != str(root) or folder.parent.parent != root
            or row["anchor_uid"] != row["session_uid"] or row["room_id"] != row["session_room"]):
        return None
    if row["archive_state"] == "review_saved":
        path = recording_review.destination(folder,row["session_index"])
    elif row["archive_state"] == "archived":
        suffix = "-中断" if row["status"] == "aborted" else ""
        path = folder / f"{row['session_index']:03d}{suffix}.mp4"
    else:
        return None
    if (str(path) == row["archive_path"] and all(recording_archive.stable(p) for p in (root,folder,path))
            and recording_archive.identity(path) == json.loads(row["archive_identity"])):
        return path


def _origin_review_file(row):
    if not row["file_path"] or not row["file_identity"] or row["state"] != "published":
        return None
    root = FilePath(row["recording_root"])
    directory = FilePath(row["directory"]) if row["directory"] else None
    if not directory or directory.parent.parent != root:
        return None
    path = directory / "原始流" / f"{int(row['volume_index']):03d}.mp4"
    if (str(path) == row["file_path"] and all(recording_archive.stable(p) for p in (root, directory, path))
            and recording_archive.identity(path) == json.loads(row["file_identity"])):
        return path
    return None


def selection(uploads, key, *, view_only=False):
    ledger = uploads.store.ledger
    with ledger.read_snapshot() as db:
        session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?", key).fetchone()
        if not session:
            raise BridgeError("session_not_found", "找不到本场录像", 404)
        locked = None
        try:
            if (session["status"] not in ("only_record", "review") or session["arrangement_id"]
                    or session_ledger.prior_order(db, session)
                    or db.execute("SELECT 1 FROM session_choices WHERE target_id=? AND session_key=?", key).fetchone()):
                raise BridgeError("decision_conflict", "本场已有安排、已有决定或尚未结清，当前仅供查看")
            evidence = selection_evidence(db, session)
        except BridgeError as exc:
            if not view_only:
                raise
            locked = session["problem"] or exc.message
            sim_ev, _ = session_ledger.gather_evidence(db, session, selection=True)
            sim_ev = [c for c in sim_ev if c["session_index"]]
            orig_ev, _ = session_ledger.gather_origin_evidence(db, session, selection=True)
            evidence = [*sim_ev, *orig_ev]
        version = session_ledger.check_version(db, key)
        name, source = session_name(db, session)
        items = []
        origin_items = []
        snap_rows = []
        for clip in evidence:
            if clip.get("asset_kind") == "origin_stream":
                try:
                    path = _origin_review_file(clip)
                except (OSError, ValueError, RuntimeError):
                    path = None
                reason = clip["blocked"] or (None if path else "原始流文件已变化、缺失或暂不可读")
                origin_items.append(dict(
                    number=clip["volume_index"],
                    path=str(path) if path else None,
                    size_bytes=clip.get("size_bytes"),
                    duration_sec=clip.get("duration_sec"),
                    has_audio=clip.get("has_audio"),
                    actual_label=clip.get("actual_label"),
                    actual_resolution=clip.get("actual_resolution"),
                    state=clip.get("state"),
                    reason=reason,
                    selectable=not reason and not locked,
                ))
                snap_rows.append(["origin_stream", clip["volume_index"], clip["file_identity"], reason])
                continue
            row = segment_checks.get(db, (clip["job_id"], clip["segment_index"]))
            info = json.loads(row["decoded"] or "{}")
            try:
                path = review_file(row)
            except (OSError, ValueError, RuntimeError):
                path = None
            reason = clip["blocked"] or (None if path else "登记文件已变化、缺失或暂不可读")
            if reason:
                reason = reason.replace(f"任务 {clip['job_id']} 第 {clip['segment_index']} 片 ", "")
            if not reason and not (info.get("has_video") and info.get("format") == "mp4"):
                reason = "缺少与当前文件对应的后台媒体校验"
            items.append(dict(number=clip["session_index"], path=str(path) if path else None,
                has_audio=info.get("has_audio"), identity_resolved=bool(not reason and segment_checks.risk(row)),
                reason=reason, selectable=not reason and not locked, interrupted=clip["status"] == "aborted",
                quality_flags=quality_flags(quality_decisions.effective(row), duration=row["duration_sec"]),
                notes=list(filter(None, [info.get("audio_action"), *info.get("warnings", [])]))))
            snap_rows.append(["simulator", clip["job_id"], clip["segment_index"], clip["archive_identity"], clip["session_index"], reason])
        snapshot = encode(snap_rows)
        view = dict(items=items, origin_items=origin_items, version=version, snapshot=snapshot,
                    session_key=key[1], name=name, name_source=source, locked=locked)
        return view, dict(session, version=version), evidence


def confirm_selection(uploads, key, body, binding):
    view, session, evidence = selection(uploads, key)
    if (body["version"], body["snapshot"]) != (view["version"], view["snapshot"]):
        raise BridgeError("segment_changed", "资料或录像已变化，请刷新后重新选择")
    chosen_sim = body.get("selected") or []
    chosen_origin = body.get("selected_origin") or []
    eligible_sim = [item["number"] for item in view["items"] if item["selectable"] and item["number"] in chosen_sim]
    eligible_origin = [item["number"] for item in view["origin_items"] if item["selectable"] and item["number"] in chosen_origin]
    has_any = bool(chosen_sim or chosen_origin)
    if chosen_sim != eligible_sim or chosen_origin != eligible_origin or bool(binding) != has_any:
        raise BridgeError("invalid_selection", "请按编号顺序选择可用录像或原始流分卷，合投至少选择一项", 422)
    sim_ev = [c for c in evidence if c.get("asset_kind", "simulator") == "simulator"]
    orig_ev = [c for c in evidence if c.get("asset_kind") == "origin_stream"]
    clips, excluded = [], []
    for item, clip in zip(view["items"], sim_ev):
        if item["number"] not in chosen_sim:
            excluded.append(dict(asset_kind="simulator", number=item["number"], reason=item["reason"] or
                                 ("人工未选" if binding else "仅保留录像")))
        else:
            clips.append(uploads.session_clip(clip["job_id"], clip["segment_index"]))
    for item, clip in zip(view["origin_items"], orig_ev):
        if item["number"] not in chosen_origin:
            excluded.append(dict(asset_kind="origin_stream", number=item["number"], reason=item["reason"] or
                                 ("人工未选" if binding else "仅保留录像")))
        else:
            clips.append(uploads.session_origin_volume(clip["target_id"], clip["session_key"], clip["volume_index"]))
    uploads.require_writable()
    return uploads.store.confirm_choice(key, body, session, evidence, clips, excluded, binding, time.time())


def install_session_uploads(router, uploads, baidu):
    base = "/session-uploads/{target_id}"

    def local_settings(target):
        with uploads.store.ledger.read_snapshot() as db:
            preview = baidu_ledger.session_preview(db, target)
            return dict(**baidu_ledger.settings(db, target), preview=preview)

    @router.get(base + "/baidu-settings")
    async def get_baidu(target_id: TargetId):
        result = await asyncio.to_thread(local_settings, target_id)
        result.update(deployment=None, accounts=[])
        try:
            deployment = await asyncio.to_thread(uploads.expected_deployment)
            result.update(deployment=deployment, accounts=await baidu_platform.accounts(uploads.core, deployment))
        except BridgeError as exc:
            result["problem"] = exc.message
        return result

    @router.post(base + "/baidu-settings")
    async def set_baidu(target_id: TargetId, body: BaiduSettings):
        uploads.require_writable()
        binding = None
        if body.enabled:
            if not all((body.confirmed, body.deployment, body.account_id, body.remote_user_id, body.parent)):
                raise BridgeError("invalid_request", "请选就绪的百度账号，确认父目录和上传范围", 422)
            parent = baidu_path(body.parent)
            await asyncio.to_thread(uploads.expected_deployment, body.deployment)
            account = await baidu_platform.check_account(uploads.core, body.deployment,
                dict(id=body.account_id, remote_user_id=body.remote_user_id), automatic=False)
            account.pop("default_directory", None)
            binding = dict(deployment=body.deployment, account=account, parent=parent,
                           include_companion=body.include_companion,
                           include_companion_raw=bool(body.include_companion and body.include_companion_raw),
                           include_origin_stream=body.include_origin_stream)
            await asyncio.to_thread(uploads.expected_deployment, body.deployment)
        uploads.require_writable()
        return await asyncio.to_thread(
            baidu_ledger.save_settings, uploads.store.ledger, target_id, body.revision, binding, preview=body.preview
        )

    @router.post(base + "/baidu-deliveries/{delivery_id}/close")
    async def close_baidu(target_id: TargetId, delivery_id: UUID, body: BaiduClose):
        if not body.confirmed:
            raise BridgeError("invalid_request", "请先核实原批次并确认不再重试", 422)
        return await baidu.close(target_id, str(delivery_id), body.version)

    @router.get(base + "/settings")
    async def get_settings(target_id: TargetId):
        def _read_local():
            ledger = uploads.store.ledger
            with ledger.read_snapshot() as db:
                row = db.execute("SELECT * FROM posting_settings WHERE target_id=?", (target_id,)).fetchone()
                t = db.execute("SELECT simulator_enabled FROM targets WHERE id=?", (target_id,)).fetchone()
                o = db.execute("SELECT enabled FROM origin_stream_settings WHERE target_id=?", (target_id,)).fetchone()
            saved = json.loads(row["binding"]) if row and row["binding"] else None
            sim_on = bool(t and t["simulator_enabled"])
            origin_on = bool(o and o["enabled"])
            default_source = "origin_stream" if (ledger.bypass_only or (not sim_on and origin_on)) else "simulator"
            preview = ledger.posting_preview(target_id)
            return dict(
                enabled=bool(row and row["enabled"]),
                media_source=(saved.get("media_source") if saved else (row["media_source"] if row else default_source)),
                default_media_source=default_source,
                saved=saved,
                preview=preview,
            )

        result = await asyncio.to_thread(_read_local)
        result.update(deployment=None, accounts=[])
        try:
            expected = await asyncio.to_thread(uploads.expected_deployment)
            deployment = await uploads.core.binding(expected)
            result.update(deployment=deployment, accounts=await uploads.core.accounts(deployment))
        except BridgeError as exc:
            result["problem"] = exc.message
        return result

    @router.post(base + "/settings")
    async def set_settings(target_id: TargetId, body: PostingSettings):
        uploads.require_writable()
        saved = None
        if body.enabled:
            if not (body.deployment and body.account_id and body.remote_user_id and body.category_id):
                raise BridgeError("invalid_request", "开启自动投稿需选择部署、账号和分区", 422)
            await asyncio.to_thread(uploads.expected_deployment, body.deployment)
            account = await uploads.core.check_account(body.deployment, {
                "id": body.account_id, "remote_user_id": body.remote_user_id,
            })
            saved = {
                "deployment": body.deployment,
                "category_id": body.category_id,
                "account": account,
                "media_source": body.media_source,
            }
        uploads.require_writable()
        try:
            await asyncio.to_thread(uploads.store.ledger.save_posting_settings, target_id, body.enabled, saved,
                                    preview=body.preview)
        except ControlError as exc:
            raise BridgeError(exc.code, str(exc), exc.status) from None
        return {"enabled": body.enabled, "media_source": body.media_source}

    @router.get(base + "/clips")
    def clips(target_id: TargetId, session_key: str):
        return selection(uploads, (target_id, session_key), view_only=True)[0]

    @router.get(base + "/media/{number}")
    def media(target_id: TargetId, session_key: str, number: int,
              kind: Literal["simulator", "origin_stream"] = "simulator"):
        if kind == "origin_stream":
            path = uploads.playable_origin_volume_path(target_id, session_key, number)
            return FileResponse(path, media_type="video/mp4")
        with uploads.store.ledger.read_snapshot() as db:
            key = db.execute("""SELECT s.job_id,s.segment_index FROM segments s JOIN jobs j ON j.id=s.job_id
                WHERE j.target_id=? AND j.session_key=? AND s.session_index=?""", (target_id, session_key, number)).fetchone()
            try:
                path = review_file(segment_checks.get(db, tuple(key))) if key else None
            except (OSError, ValueError, RuntimeError):
                path = None
            if not path:
                raise BridgeError("segment_changed", "原录像缺失或身份已变化，不能打开")
        return FileResponse(path, media_type="video/mp4")

    def previous_choice(key, data):
        with uploads.store.ledger.read_snapshot() as db:
            return uploads.store.previous_choice(db, key, data)

    @router.post(base + "/choice")
    async def choice(target_id: TargetId, body: Choice):
        uploads.require_writable()
        key = target_id, body.session_key
        data = body.model_dump()
        prior = await asyncio.to_thread(previous_choice, key, data)
        if prior:
            return prior
        binding = None
        if body.action == "submit":
            if not all((body.deployment, body.account_id, body.remote_user_id, body.category_id)) or not (
                body.selected or body.selected_origin
            ):
                raise BridgeError("invalid_selection", "本次合投需要录像或原始流分卷、账号和分区", 422)
            await asyncio.to_thread(uploads.expected_deployment, body.deployment)
            account = await uploads.core.check_account(body.deployment, dict(id=body.account_id,
                                                                            remote_user_id=body.remote_user_id))
            binding = dict(deployment=body.deployment, account=account, category_id=body.category_id)
        try:
            return await asyncio.to_thread(confirm_selection, uploads, key, data, binding)
        except BridgeError:
            prior = await asyncio.to_thread(previous_choice, key, data)
            if prior:
                return prior
            raise

    @router.get(base)
    def recent(target_id: TargetId, offset: int = Query(0, ge=0, le=10000000), review: bool = False):
        rows = uploads.store.ledger.rows("""SELECT s.session_key,s.started_at,s.title,s.status,s.stopped,s.problem,
            s.first_job_id IS NULL AS origin_only,o.state AS origin_state,
            (SELECT count(*) FROM origin_stream_volumes v WHERE v.target_id=s.target_id
                AND v.session_key=s.session_key AND v.state='published') AS origin_volumes,
            EXISTS (SELECT 1 FROM origin_stream_sessions os WHERE os.target_id=s.target_id AND os.session_key=s.session_key
                AND (os.writer_epoch IS NOT NULL OR os.state IN ('recording','queued','finalizing')))
              OR EXISTS (SELECT 1 FROM origin_stream_segments oseg WHERE oseg.target_id=s.target_id AND oseg.session_key=s.session_key
                AND oseg.state IN ('recording','ready','finalizing'))
              OR EXISTS (SELECT 1 FROM origin_stream_volumes ov WHERE ov.target_id=s.target_id AND ov.session_key=s.session_key
                AND (ov.state IN ('preparing','deferred_space','retry_io')
                     OR (ov.state='published' AND ov.sources_cleaned=0 AND COALESCE(ov.error_code,'') IN ('','sources_cleanup_retry'))))
              AS origin_busy,
            s.arrangement_id,d.task_id,d.observed,w.grace_until AS merge_grace_until,s.retry_at,
            c.decided,c.excluded, f.first_at,f.stage,f.last_error,f.recovered,
            b.id AS baidu_id,b.version AS baidu_version,b.phase AS baidu_phase,b.reason AS baidu_reason,
            b.notice AS baidu_notice,b.backup_warning AS baidu_backup_warning,
            b.batch_id AS baidu_batch_id,b.result AS baidu_result,
            b.phase='review' AND b.receipt IS NOT NULL AS baidu_can_close,
            (SELECT SUM(logical) FROM baidu_snapshots WHERE delivery_id=b.id) AS baidu_logical,
            (SELECT SUM(copied) FROM baidu_snapshots WHERE delivery_id=b.id) AS baidu_copied,
            (SELECT MAX(error) FROM baidu_snapshots WHERE delivery_id=b.id) AS baidu_cleanup_error,
            EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key
                AND j.status IN ('pending','starting','running','stopping','needs_reconcile')) AS active
            FROM recording_sessions s LEFT JOIN deliveries d ON d.id=s.arrangement_id
            LEFT JOIN origin_stream_sessions o ON o.target_id=s.target_id AND o.session_key=s.session_key
            LEFT JOIN session_choices c ON c.target_id=s.target_id AND c.session_key=s.session_key
            LEFT JOIN session_failures f ON f.target_id=s.target_id AND f.session_key=s.session_key
            LEFT JOIN session_merge_windows w ON w.target_id=s.target_id AND w.session_key=s.session_key
            LEFT JOIN baidu_deliveries b ON b.target_id=s.target_id AND b.session_key=s.session_key
            WHERE s.target_id=? AND (?=0 OR s.status='review' OR b.phase IN ('review','paused')
                OR b.notice IS NOT NULL OR b.backup_warning IS NOT NULL OR EXISTS (SELECT 1 FROM baidu_snapshots
                    WHERE delivery_id=b.id AND error IS NOT NULL))
            ORDER BY s.started_at DESC,s.session_key LIMIT 31 OFFSET ?""", (target_id, review, offset))
        for row in rows:
            cloud = {k.removeprefix("baidu_"): row.pop(k) for k in tuple(row) if k.startswith("baidu_")}
            cloud["can_close"] = bool(cloud["can_close"])
            cloud.update(json.loads(cloud.pop("result") or '{"counts":{},"issues":[]}'))
            row["baidu"] = cloud if cloud["id"] else None
            stopped = row.pop("stopped")
            active = row.pop("active")
            origin_busy = bool(row.pop("origin_busy"))
            row["origin_only"] = bool(row["origin_only"])
            has_selectable = (not row["origin_only"]) or (row["origin_volumes"] > 0)
            row["can_choose"] = bool(
                has_selectable and not active and not origin_busy
                and not row["arrangement_id"] and row["decided"] is None
                and row["status"] in ("review", "only_record")
            )
            row["excluded"] = json.loads(row["excluded"] or "[]")
            if row["decided"] and not row["arrangement_id"]:
                row["problem"] = "已决定仅保留录像"
            if row["status"] == "recording" and not active and row["origin_state"] not in ("recording", "queued"):
                row["status"] = "waiting_close"
            if row["status"] != "waiting_merge":
                row["merge_grace_until"] = None
            if row["status"] == "pending" and stopped and not row["problem"]:
                row["problem"] = "仅查回原请求"
        return {"items": rows[:30], "has_more": len(rows) > 30}
