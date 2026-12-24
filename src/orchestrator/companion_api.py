"""本机伴随、原始流设置与网页凭据接口，共用录制机回环访问限制。"""

from __future__ import annotations

import asyncio
import ipaddress
import logging
from pathlib import Path
from typing import Literal

from fastapi import APIRouter, Body, Path as ApiPath
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.companion.config import (
    CompanionItems,
    load_companion_config,
    update_global_companion_config,
)
from src.companion.visitor_index import rebuild_index as rebuild_visitor_index
from src.companion.credentials import (
    CredentialError,
    extract_cookie_from_yaml,
    sanitize_cookie,
    verify_cookie_live,
)
from src.companion.protocol import DefaultCompanionTransport
from src.orchestrator.desktop import reveal_in_file_manager
from src.orchestrator.storage import ControlError
from src.origin_stream import ledger as origin

logger = logging.getLogger(__name__)

LOCAL_COMPANION_BASE = "/api/local/companion"
ORIGIN_BASE = "/api/origin-stream/settings"
CONSOLE_HOST = "127.0.0.1:8000"
CONSOLE_ORIGIN = "http://127.0.0.1:8000"


class _StrictDTO(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class OriginSettingsPayload(_StrictDTO):
    enabled: bool = Field(strict=True)
    min_tier: int = Field(strict=True, ge=1, le=5)
    max_tier: int = Field(strict=True, ge=1, le=5)


class CompanionItemsPayload(_StrictDTO):
    chat: bool = Field(strict=True)
    member: bool = Field(strict=True)
    gift: bool = Field(strict=True)
    social: bool = Field(strict=True)
    fansclub: bool = Field(strict=True)
    pk: bool = Field(strict=True)
    rank_thousand: bool = Field(strict=True)
    rank_34: bool = Field(strict=True)
    rank_30: bool = Field(strict=True)
    like_visitors: bool = Field(strict=True)

    @model_validator(mode="after")
    def _at_least_one_enabled(self) -> "CompanionItemsPayload":
        if not any(self.model_dump().values()):
            raise ValueError("至少保留一项伴随采集内容，如需完全停止请关闭伴随采集总开关")
        return self


class CompanionSettingsPayload(_StrictDTO):
    thousand_interval_sec: int = Field(strict=True, ge=15, le=3600)
    audience34_interval_sec: int = Field(strict=True, ge=30, le=3600)
    audience30_interval_sec: int = Field(default=30, strict=True, ge=10, le=3600)
    http_min_interval_sec: float = Field(ge=0.5, le=60.0)
    merge_grace_sec: int = Field(strict=True, ge=0, le=3600)
    save_raw_archive: bool = Field(default=True, strict=True)
    default_items: CompanionItemsPayload | None = None


class VisitorIndexRebuildPayload(_StrictDTO):
    year: int | None = Field(default=None, strict=True, ge=2000, le=2100)
    target_id: str | None = Field(default=None, min_length=1, max_length=128)


class PkRanklistFetchPayload(_StrictDTO):
    battle_id: str = Field(min_length=1, max_length=128)
    anchor_id: str = Field(min_length=1, max_length=128)
    sec_anchor_id: str | None = Field(default=None, max_length=256)
    channel_id: str | None = Field(default=None, max_length=128)


class CredentialUpdatePayload(_StrictDTO):
    mode: Literal["inline", "import_yaml", "external_yaml"]
    cookie: str | None = Field(default=None, max_length=16384)
    path: str | None = Field(default=None, max_length=2048)

    @model_validator(mode="after")
    def _check_fields(self) -> "CredentialUpdatePayload":
        if self.mode == "inline":
            if not self.cookie or not self.cookie.strip():
                raise ValueError("inline 模式必须提供非空 cookie")
        else:
            if not self.path or not self.path.strip():
                raise ValueError(f"{self.mode} 模式必须提供凭据路径")
        return self


def is_local_console_request(req) -> bool:
    headers = req.headers
    try:
        loopback = ipaddress.ip_address(req.client.host).is_loopback
    except (ValueError, AttributeError):
        loopback = False
    return (
        loopback
        and headers.get("host") == CONSOLE_HOST
        and headers.get("origin", CONSOLE_ORIGIN) == CONSOLE_ORIGIN
        and headers.get("sec-fetch-site", "same-origin") == "same-origin"
        and not any(k.startswith("x-forwarded") or k in ("forwarded", "via", "x-real-ip") for k in headers)
    )


def _failure(code: str, message: str, status: int) -> JSONResponse:
    return JSONResponse(
        {"code": code, "message": message, "details": None},
        status_code=status,
        headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"},
    )


def install_companion_api(app, config, manager):
    router = APIRouter(prefix=LOCAL_COMPANION_BASE)

    @app.middleware("http")
    async def protect_local_companion(req, handler):
        is_local_companion = req.url.path == LOCAL_COMPANION_BASE or req.url.path.startswith(LOCAL_COMPANION_BASE + "/")
        is_origin = req.url.path == ORIGIN_BASE or req.url.path.startswith(ORIGIN_BASE + "/")
        if not (is_local_companion or is_origin):
            return await handler(req)
        if is_local_companion and not is_local_console_request(req):
            return _failure("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if (
            req.method in ("POST", "PUT")
            and req.url.path != LOCAL_COMPANION_BASE + "/credential/verify"
            and not req.url.path.endswith("/open-folder")
        ):
            content_type = req.headers.get("content-type", "").split(";")[0].strip().lower()
            if content_type != "application/json":
                return _failure("invalid_request", "设置更新需要 JSON 请求", 415)
        try:
            response = await handler(req)
        except CredentialError as exc:
            return _failure(exc.code, str(exc), exc.status)
        except ControlError as exc:
            return _failure(exc.code, exc.message, exc.status)
        except ValueError as exc:
            return _failure("invalid_parameters", str(exc), 422)
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    @app.get(ORIGIN_BASE + "/{target_id}")
    def read_origin(target_id: str):
        store = app.state.runtime.store
        if store is None:
            raise ControlError("service_unavailable", "控制台尚未就绪", 503)
        with store.read_snapshot() as db:
            if not db.execute("SELECT 1 FROM targets WHERE id=? AND enabled=1", (target_id,)).fetchone():
                raise ControlError("target_not_found", "找不到启用的主播", 404)
            return origin.settings(db, target_id)

    @app.post(ORIGIN_BASE + "/{target_id}")
    def save_origin(target_id: str, body: OriginSettingsPayload):
        runtime = app.state.runtime
        if runtime.state != "running" or runtime.store is None:
            raise ControlError("service_unavailable", "控制台尚未就绪或正在关闭", 503)
        return origin.configure(runtime.store, target_id, **body.model_dump())

    def _settings_view() -> dict:
        cfg = load_companion_config(config.data_dir)
        return {
            **cfg.to_dict(),
            "credential": manager.credentials.public_status(),
        }

    @router.get("/settings")
    async def get_settings():
        return await asyncio.to_thread(_settings_view)

    @router.put("/settings")
    async def put_settings(body: CompanionSettingsPayload):
        items = CompanionItems(**body.default_items.model_dump()) if body.default_items is not None else None
        await asyncio.to_thread(
            update_global_companion_config,
            config.data_dir,
            thousand_interval_sec=body.thousand_interval_sec,
            audience34_interval_sec=body.audience34_interval_sec,
            audience30_interval_sec=body.audience30_interval_sec,
            http_min_interval_sec=float(body.http_min_interval_sec),
            merge_grace_sec=body.merge_grace_sec,
            save_raw_archive=body.save_raw_archive,
            default_items=items,
        )
        manager.notify_config_updated()
        return await asyncio.to_thread(_settings_view)

    @router.post("/credential")
    async def set_credential(body: CredentialUpdatePayload):
        version = manager.credentials.version
        source_path: str | None = None
        if body.mode == "inline":
            cookie = sanitize_cookie(body.cookie or "")
        else:
            raw_path = (body.path or "").strip()
            cookie, resolved_yaml = await asyncio.to_thread(extract_cookie_from_yaml, raw_path)
            # external_yaml 保留用户指定的目录或 YAML 路径（便于目录自动跟踪最新凭据）；import_yaml 记录实际导入的文件。
            source_path = str(await asyncio.to_thread(Path(raw_path).resolve)) if body.mode == "external_yaml" else str(resolved_yaml)

        # T139：核验新 Cookie 使用独立短生命周期无 CookieJar 连接池，既不复用旧账号 keep-alive，也不在核验失败时打断当前有效登录连接池。
        if isinstance(manager.auth_transport, DefaultCompanionTransport):
            verify_transport = DefaultCompanionTransport()
            try:
                account = await verify_cookie_live(cookie, verify_transport)
            finally:
                await verify_transport.aclose()
        else:
            account = await verify_cookie_live(cookie, manager.auth_transport)
        saved = await asyncio.to_thread(
            manager.credentials.save_verified,
            expected_version=version,
            mode=body.mode,
            cookie=None if body.mode == "external_yaml" else cookie,
            source_path=source_path,
            account=account,
        )
        manager.notify_credential_updated()
        return {"credential": saved}

    @router.delete("/credential")
    async def delete_credential():
        cleared = await asyncio.to_thread(manager.credentials.clear, expected_version=manager.credentials.version)
        manager.notify_credential_updated()
        return {"credential": cleared}

    @router.post("/credential/verify")
    async def verify_credential():
        loaded = await asyncio.to_thread(manager.credentials.load_active)
        if loaded is None:
            raise CredentialError("credential_unconfigured", "尚未配置本机网页采集凭据", status=409)
        if not loaded.cookie:
            detail = loaded.last_error or "当前网页采集凭据不可读或已失效，请重新配置"
            if loaded.version == manager.credentials.version:
                manager.gate.mark_credential_invalid(detail, persist=False, version=loaded.version)
            raise CredentialError("credential_invalid", detail, status=422)
        try:
            account = await verify_cookie_live(loaded.cookie, manager.auth_transport)
        except CredentialError as exc:
            if exc.code == "credential_invalid":
                await asyncio.to_thread(manager.credentials.mark_invalid, str(exc), expected_version=loaded.version)
                manager.notify_credential_updated()
            raise
        saved = await asyncio.to_thread(
            manager.credentials.save_verified,
            expected_version=loaded.version,
            mode=loaded.mode,
            cookie=None if loaded.mode == "external_yaml" else loaded.cookie,
            source_path=loaded.source_path,
            account=account,
        )
        manager.notify_credential_updated()
        return {"credential": saved}

    @router.post("/visitor-index/rebuild")
    async def rebuild_index_route(body: VisitorIndexRebuildPayload = Body(default_factory=VisitorIndexRebuildPayload)):
        runtime = getattr(app.state, "runtime", None)
        store = getattr(runtime, "store", None) if runtime is not None else None
        if store is None:
            raise ControlError("service_unavailable", "控制台尚未就绪", 503)
        return await asyncio.to_thread(
            rebuild_visitor_index,
            store,
            config.data_dir,
            year=body.year,
            target_id=body.target_id,
        )

    @router.post("/rooms/{target_id}/{room_id}/pk/ranklist")
    async def fetch_room_pk_ranklist(
        body: PkRanklistFetchPayload,
        target_id: str = ApiPath(min_length=1, max_length=128),
        room_id: str = ApiPath(min_length=1, max_length=128),
    ):
        fetch_res = await manager.fetch_pk_ranklist(
            target_id,
            room_id,
            battle_id=body.battle_id,
            anchor_id=body.anchor_id,
            sec_anchor_id=body.sec_anchor_id,
            channel_id=body.channel_id,
        )
        reader = getattr(app.state, "companion_reader", None)
        if reader is not None:
            fetch_res["pk"] = await asyncio.to_thread(
                reader.get_pk, target_id, room_id, battle_id=body.battle_id
            )
        return fetch_res

    @router.post("/rooms/{target_id}/{room_id}/open-folder")
    async def open_room_folder(
        target_id: str = ApiPath(min_length=1, max_length=128),
        room_id: str = ApiPath(min_length=1, max_length=128),
    ):
        reader = getattr(app.state, "companion_reader", None)
        if reader is None:
            raise ControlError("service_unavailable", "房间数据读取服务尚未就绪", 503)
        dir_path = await asyncio.to_thread(reader.resolve_room_folder, target_id, room_id)
        try:
            await asyncio.to_thread(reveal_in_file_manager, dir_path, False)
        except Exception as exc:
            logger.warning("拉起宿主机文件管理器失败: %s", exc, exc_info=True)
            raise ControlError("desktop_open_failed", "无法启动录制机文件管理器，请查看服务日志", 500) from exc
        return {"status": "succeeded", "file_path": str(dir_path), "folder_path": str(dir_path), "revealed": True}

    app.include_router(router)
