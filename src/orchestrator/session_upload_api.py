"""主播的自动投稿设置及场次交付摘要。"""

import asyncio
import json
import time
from pathlib import Path as FilePath
from typing import Annotated, Literal

from fastapi import Path, Query
from fastapi.responses import FileResponse
from pydantic import Field

from .storage import ControlError
from .upload_platform import BridgeError, DTO
from . import quality_decisions, recording_archive, recording_review, segment_checks, session_ledger
from .segment_upload_store import selection_evidence, encode
from .session_deliveries import session_name
from .queries import quality_flags


TargetId = Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")]


class PostingSettings(DTO):
    enabled: bool
    preview: dict
    deployment: str | None = Field(default=None, min_length=1, max_length=128)
    account_id: str | None = Field(default=None, min_length=1, max_length=128)
    remote_user_id: str | None = Field(default=None, pattern=r"^[1-9][0-9]{0,31}$")
    category_id: int | None = Field(default=None, ge=1, le=65535)


class Choice(DTO):
    session_key: str = Field(min_length=1,max_length=160)
    request_id: str = Field(min_length=16,max_length=80)
    version: int = Field(ge=0)
    snapshot: str = Field(min_length=1,max_length=1048576)
    action: Literal["submit","keep"]
    selected: list[Annotated[int,Field(ge=1)]]
    deployment: str | None = Field(default=None,max_length=128)
    account_id: str | None = Field(default=None,max_length=128)
    remote_user_id: str | None = Field(default=None,pattern=r"^[1-9][0-9]{0,31}$")
    category_id: int | None = Field(default=None,ge=1,le=65535)


def review_file(row):
    if not row["recording_directory"] or not row["archive_path"] or not row["archive_identity"]:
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


def selection(uploads,key,*,view_only=False):
    ledger = uploads.store.ledger
    with ledger.read_snapshot() as db:
        session = db.execute("SELECT * FROM recording_sessions WHERE target_id=? AND session_key=?",key).fetchone()
        if not session:
            raise BridgeError("session_not_found","找不到本场录像",404)
        locked = None
        try:
            if (session["status"] not in ("only_record","review") or session["arrangement_id"]
                    or session_ledger.prior_order(db,session)
                    or db.execute("SELECT 1 FROM session_choices WHERE target_id=? AND session_key=?",key).fetchone()):
                raise BridgeError("decision_conflict","本场已有安排、已有决定或尚未结清，当前仅供查看")
            evidence = selection_evidence(db,session)
        except BridgeError as exc:
            if not view_only:
                raise
            locked = session["problem"] or exc.message
            evidence,_ = session_ledger.gather_evidence(db,session,selection=True)
            evidence = [c for c in evidence if c["session_index"]]
        version = session_ledger.check_version(db,key)
        name,source = session_name(db,session)
        items = []
        for clip in evidence:
            row = segment_checks.get(db,(clip["job_id"],clip["segment_index"]))
            info = json.loads(row["decoded"] or "{}")
            try:
                path = review_file(row)
            except (OSError, ValueError, RuntimeError):
                path = None
            reason = clip["blocked"] or (None if path else "登记文件已变化、缺失或暂不可读")
            if reason:
                reason = reason.replace(f"任务 {clip['job_id']} 第 {clip['segment_index']} 片 ","")
            if not reason and not (info.get("has_video") and info.get("format") == "mp4"):
                reason = "缺少与当前文件对应的后台媒体校验"
            items.append(dict(number=clip["session_index"],path=str(path) if path else None,
                has_audio=info.get("has_audio"),identity_resolved=bool(not reason and segment_checks.risk(row)),
                reason=reason,selectable=not reason and not locked,interrupted=clip["status"]=="aborted",
                quality_flags=quality_flags(quality_decisions.effective(row),duration=row["duration_sec"]),
                notes=list(filter(None,[info.get("audio_action"),*info.get("warnings",[])]))))
        snapshot = encode([[c["job_id"],c["segment_index"],c["archive_identity"],item["number"],item["reason"]]
                           for c,item in zip(evidence,items)])
        view = dict(items=items,version=version,snapshot=snapshot,session_key=key[1],name=name,name_source=source,
                    locked=locked)
        return view, dict(session,version=version),evidence


def confirm_selection(uploads,key,body,binding):
    view,session,evidence = selection(uploads,key)
    if (body["version"],body["snapshot"]) != (view["version"],view["snapshot"]):
        raise BridgeError("segment_changed","资料或录像已变化，请刷新后重新选择")
    chosen = body["selected"]
    eligible = [item["number"] for item in view["items"] if item["selectable"] and item["number"] in chosen]
    if chosen != eligible or bool(binding) != bool(chosen):
        raise BridgeError("invalid_selection","请按片号顺序选择可用录像，合投至少选择一片",422)
    clips,excluded = [],[]
    for item,clip in zip(view["items"],evidence):
        if item["number"] not in chosen:
            excluded.append(dict(number=item["number"],reason=item["reason"] or
                                 ("人工未选" if binding else "仅保留录像")))
        else:
            clips.append(uploads.session_clip(clip["job_id"],clip["segment_index"]))
    uploads.require_writable()
    return uploads.store.confirm_choice(key,body,session,evidence,clips,excluded,binding,time.time())


def install_session_uploads(router, uploads):
    base = "/session-uploads/{target_id}"

    @router.get(base + "/settings")
    async def get_settings(target_id: TargetId):
        row = await asyncio.to_thread(uploads.store.ledger.row,
                                      "SELECT * FROM posting_settings WHERE target_id=?", (target_id,))
        saved = json.loads(row["binding"]) if row and row["binding"] else None
        preview = await asyncio.to_thread(uploads.store.ledger.posting_preview, target_id)
        result = {"enabled": bool(row and row["enabled"]), "saved": saved, "deployment": None,
                  "accounts": [], "preview": preview}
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
            saved = {"deployment": body.deployment, "category_id": body.category_id, "account": account}
        uploads.require_writable()
        try:
            await asyncio.to_thread(uploads.store.ledger.save_posting_settings, target_id, body.enabled, saved,
                                    preview=body.preview)
        except ControlError as exc:
            raise BridgeError(exc.code, str(exc), exc.status) from None
        return {"enabled": body.enabled}

    @router.get(base + "/clips")
    def clips(target_id: TargetId, session_key: str):
        return selection(uploads,(target_id,session_key),view_only=True)[0]

    @router.get(base + "/media/{number}")
    def media(target_id: TargetId, session_key: str, number: int):
        with uploads.store.ledger.read_snapshot() as db:
            key = db.execute("""SELECT s.job_id,s.segment_index FROM segments s JOIN jobs j ON j.id=s.job_id
                WHERE j.target_id=? AND j.session_key=? AND s.session_index=?""",(target_id,session_key,number)).fetchone()
            try:
                path = review_file(segment_checks.get(db,tuple(key))) if key else None
            except (OSError,ValueError,RuntimeError):
                path = None
            if not path:
                raise BridgeError("segment_changed","原录像缺失或身份已变化，不能打开")
        return FileResponse(path,media_type="video/mp4")

    def previous_choice(key, data):
        with uploads.store.ledger.read_snapshot() as db:
            return uploads.store.previous_choice(db, key, data)

    @router.post(base + "/choice")
    async def choice(target_id: TargetId, body: Choice):
        uploads.require_writable()
        key = target_id,body.session_key
        data = body.model_dump()
        prior = await asyncio.to_thread(previous_choice, key, data)
        if prior:
            return prior
        binding = None
        if body.action == "submit":
            if not all((body.deployment,body.account_id,body.remote_user_id,body.category_id,body.selected)):
                raise BridgeError("invalid_selection","本次合投需要录像、账号和分区",422)
            await asyncio.to_thread(uploads.expected_deployment, body.deployment)
            account = await uploads.core.check_account(body.deployment,dict(id=body.account_id,
                                                                            remote_user_id=body.remote_user_id))
            binding = dict(deployment=body.deployment,account=account,category_id=body.category_id)
        try:
            return await asyncio.to_thread(confirm_selection,uploads,key,data,binding)
        except BridgeError:
            prior = await asyncio.to_thread(previous_choice, key, data)
            if prior:
                return prior
            raise

    @router.get(base)
    def recent(target_id: TargetId, offset: int=Query(0,ge=0,le=10000000), review: bool=False):
        rows = uploads.store.ledger.rows("""SELECT s.session_key,s.started_at,s.title,s.status,s.stopped,s.problem,
            s.arrangement_id,d.task_id,d.observed,w.grace_until AS merge_grace_until,s.retry_at,
            c.decided,c.excluded, f.first_at,f.stage,f.last_error,f.recovered,
            EXISTS (SELECT 1 FROM jobs j WHERE j.target_id=s.target_id AND j.session_key=s.session_key
                AND j.status IN ('pending','starting','running','stopping','needs_reconcile')) AS active
            FROM recording_sessions s LEFT JOIN deliveries d ON d.id=s.arrangement_id
            LEFT JOIN session_choices c ON c.target_id=s.target_id AND c.session_key=s.session_key
            LEFT JOIN session_failures f ON f.target_id=s.target_id AND f.session_key=s.session_key
            LEFT JOIN session_merge_windows w ON w.target_id=s.target_id AND w.session_key=s.session_key
            WHERE s.target_id=? AND (?=0 OR s.status='review')
            ORDER BY s.started_at DESC,s.session_key LIMIT 31 OFFSET ?""", (target_id,review,offset))
        for row in rows:
            stopped = row.pop("stopped")
            active = row.pop("active")
            row["can_choose"] = bool(not active and not row["arrangement_id"] and row["decided"] is None
                                     and row["status"] in ("review","only_record"))
            row["excluded"] = json.loads(row["excluded"] or "[]")
            if row["decided"] and not row["arrangement_id"]:
                row["problem"] = "已决定仅保留录像"
            if row["status"] == "recording" and not active:
                row["status"] = "waiting_close"
            if row["status"] != "waiting_merge":
                row["merge_grace_until"] = None
            if row["status"] == "pending" and stopped and not row["problem"]:
                row["problem"] = "仅查回原请求"
        return {"items": rows[:30],"has_more":len(rows)>30}
