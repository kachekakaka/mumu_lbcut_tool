"""房间数据只读可视化接口（局域网免登录只读访问，绝不暴露网页采集凭据）。"""

from __future__ import annotations

import asyncio

from typing import Literal

from fastapi import APIRouter, Path, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from src.companion.reader import ALL_EVENT_TYPES, CompanionRoomReader
from src.companion.visitor_index import list_visitor_appearances, search_visitors
from src.orchestrator.storage import ControlError


class _StrictQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class RoomsListQuery(_StrictQuery):
    target_id: str | None = Field(default=None, max_length=128)
    q: str | None = Field(default=None, max_length=200)
    live_only: bool | None = None
    limit: int = Field(default=50, ge=1, le=200)
    offset: int = Field(default=0, ge=0)


class SummaryQuery(_StrictQuery):
    bucket_sec: int = 60

    @model_validator(mode="after")
    def _validate_bucket(self) -> "SummaryQuery":
        if self.bucket_sec not in (60, 300):
            raise ValueError("bucket_sec 仅支持 60 或 300")
        return self


class VisitorQuery(_StrictQuery):
    limit: int = Field(default=50, ge=1, le=100)
    offset: int = Field(default=0, ge=0)
    sort: Literal["weight", "recent", "default"] = "default"
    active_only: bool = False


class VisitorCardQuery(_StrictQuery):
    user_key: str = Field(min_length=1, max_length=256)

    @model_validator(mode="after")
    def _strip_key(self) -> "VisitorCardQuery":
        if not self.user_key.strip():
            raise ValueError("user_key 不能为空")
        return self


class VisitorSearchQuery(_StrictQuery):
    q: str = Field(min_length=1, max_length=200)
    target_id: str | None = Field(default=None, max_length=128)
    year: int | None = Field(default=None, ge=2000, le=2100)
    scope: Literal["room", "all", "pk_external"] = "room"
    limit: int = Field(default=30, ge=1, le=100)
    offset: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _strip_q(self) -> "VisitorSearchQuery":
        if not self.q.strip():
            raise ValueError("检索关键词不能为空")
        return self


class VisitorAppearancesQuery(_StrictQuery):
    uid: str | None = Field(default=None, max_length=64)
    sec_uid: str | None = Field(default=None, max_length=256)
    user_key: str | None = Field(default=None, max_length=256)
    target_id: str | None = Field(default=None, max_length=128)
    year: int | None = Field(default=None, ge=2000, le=2100)
    scope: Literal["all", "room", "pk_external"] = "all"
    limit: int = Field(default=50, ge=1, le=200)
    offset: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _check_identity(self) -> "VisitorAppearancesQuery":
        if not any((self.uid and self.uid.strip(), self.sec_uid and self.sec_uid.strip(),
                    self.user_key and self.user_key.strip())):
            raise ValueError("uid、sec_uid、user_key 至少需要提供一个")
        return self


class RankQuery(_StrictQuery):
    change_seq: int | None = Field(default=None, ge=1)


class PkQuery(_StrictQuery):
    battle_id: str | None = Field(default=None, max_length=128)


class MessagesQuery(_StrictQuery):
    types: str | None = Field(default=None, max_length=200)
    collapse_gifts: bool = True
    q: str | None = Field(default=None, max_length=200)
    user_key: str | None = Field(default=None, max_length=256)
    from_time: float | None = None
    to_time: float | None = None
    order: Literal["asc", "desc"] = "desc"
    limit: int = Field(default=100, ge=1, le=500)
    offset: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _validate_extra(self) -> "MessagesQuery":
        if self.from_time is not None and self.to_time is not None and self.from_time >= self.to_time:
            raise ValueError("开始时间必须早于结束时间")
        if self.types is not None and self.types.strip() != "":
            allowed = set(ALL_EVENT_TYPES)
            parts = [p.strip() for p in self.types.split(",") if p.strip()]
            bad = [p for p in parts if p not in allowed]
            if bad:
                raise ValueError(f"不支持的消息类型：{', '.join(bad)}")
        return self

    def parsed_types(self) -> set[str] | None:
        if self.types is None or self.types.strip() == "":
            return None
        return {p.strip() for p in self.types.split(",") if p.strip()}


def _parse_query(request: Request, model_cls):
    params = dict(request.query_params)
    try:
        return model_cls.model_validate(params)
    except ValidationError as exc:
        raise ControlError("invalid_parameters", "请求参数不合法", 422) from exc


def install_companion_rooms_api(app, runtime) -> CompanionRoomReader:
    reader = CompanionRoomReader(runtime)
    app.state.companion_reader = reader
    runtime.companion_reader = reader
    router = APIRouter(prefix="/api/companion/rooms")

    @router.get("")
    async def list_rooms(request: Request):
        q = _parse_query(request, RoomsListQuery)
        return await asyncio.to_thread(
            reader.list_rooms,
            target_id=q.target_id,
            q=q.q,
            live_only=q.live_only,
            limit=q.limit,
            offset=q.offset,
        )

    @router.get("/{target_id}/{room_id}/summary")
    async def room_summary(
        request: Request,
        target_id: str = Path(min_length=1, max_length=128),
        room_id: str = Path(min_length=1, max_length=128),
    ):
        q = _parse_query(request, SummaryQuery)
        return await asyncio.to_thread(reader.get_summary, target_id, room_id, bucket_sec=q.bucket_sec)

    @router.get("/{target_id}/{room_id}/messages")
    async def room_messages(
        request: Request,
        target_id: str = Path(min_length=1, max_length=128),
        room_id: str = Path(min_length=1, max_length=128),
    ):
        q = _parse_query(request, MessagesQuery)
        return await asyncio.to_thread(
            reader.get_messages,
            target_id,
            room_id,
            types=q.parsed_types(),
            collapse_gifts=q.collapse_gifts,
            q=q.q,
            user_key=q.user_key,
            from_time=q.from_time,
            to_time=q.to_time,
            order=q.order,
            limit=q.limit,
            offset=q.offset,
        )

    @router.get("/{target_id}/{room_id}/visitors")
    async def room_visitors(request: Request, target_id: str, room_id: str):
        q = _parse_query(request, VisitorQuery)
        return await asyncio.to_thread(
            reader.get_visitors,
            target_id,
            room_id,
            limit=q.limit,
            offset=q.offset,
            sort=q.sort,
            active_only=q.active_only,
        )

    @router.get("/{target_id}/{room_id}/visitor-card")
    async def room_visitor_card(
        request: Request,
        target_id: str = Path(min_length=1, max_length=128),
        room_id: str = Path(min_length=1, max_length=128),
    ):
        q = _parse_query(request, VisitorCardQuery)
        return await asyncio.to_thread(
            reader.get_visitor_card,
            target_id,
            room_id,
            user_key=q.user_key.strip(),
        )

    @router.get("/{target_id}/{room_id}/ranks/{source}")
    async def room_ranks(
        request: Request,
        target_id: str = Path(min_length=1, max_length=128),
        room_id: str = Path(min_length=1, max_length=128),
        source: Literal["thousand", "audience34", "audience30"] = Path(...),
    ):
        q = _parse_query(request, RankQuery)
        return await asyncio.to_thread(reader.get_ranks, target_id, room_id, source, change_seq=q.change_seq)

    @router.get("/{target_id}/{room_id}/pk")
    async def room_pk(
        request: Request,
        target_id: str = Path(min_length=1, max_length=128),
        room_id: str = Path(min_length=1, max_length=128),
    ):
        q = _parse_query(request, PkQuery)
        return await asyncio.to_thread(reader.get_pk, target_id, room_id, battle_id=q.battle_id)

    app.include_router(router)

    visitors_router = APIRouter(prefix="/api/companion/visitors")

    @visitors_router.get("/search")
    async def search_cross_session_visitors(request: Request):
        q = _parse_query(request, VisitorSearchQuery)
        return await asyncio.to_thread(
            search_visitors,
            runtime.config.data_dir,
            q=q.q,
            target_id=q.target_id,
            year=q.year,
            scope=q.scope,
            limit=q.limit,
            offset=q.offset,
        )

    @visitors_router.get("/appearances")
    async def visitor_appearances(request: Request):
        q = _parse_query(request, VisitorAppearancesQuery)
        try:
            return await asyncio.to_thread(
                list_visitor_appearances,
                runtime.config.data_dir,
                uid=q.uid,
                sec_uid=q.sec_uid,
                user_key=q.user_key,
                target_id=q.target_id,
                year=q.year,
                scope=q.scope,
                limit=q.limit,
                offset=q.offset,
            )
        except ValueError as exc:
            raise ControlError("invalid_parameters", str(exc), 422) from exc

    app.include_router(visitors_router)
    return reader
