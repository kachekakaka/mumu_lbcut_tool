"""HTTP 薄接口：严格输入、统一错误、只提交持久命令。"""
import logging
from pathlib import Path as FilePath
from typing import Annotated, Generic, Literal, TypeVar
from uuid import UUID

from fastapi import APIRouter, Body, FastAPI, Header, Path, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictBool, ValidationError, field_validator, model_validator
from starlette.exceptions import HTTPException

from src.companion.config import DEFAULT_ITEMS
from src.orchestrator.companion_api import CompanionItemsPayload, is_local_console_request
from src.orchestrator.desktop import reveal_in_file_manager
from src.orchestrator.emulator_config import (
    DEFAULT_CAPTURE_BITRATE,
    DEFAULT_CAPTURE_FPS,
    DEFAULT_CAPTURE_RESOLUTION,
    capture_options_payload,
    load_emulator_config,
    normalize_capture_bitrate,
    update_default_capture_settings,
    update_idle_shutdown,
)
from src.orchestrator import recording_archive, recording_review
from src.orchestrator.storage import ControlError
from src.orchestrator.queries import Queries

logger = logging.getLogger(__name__)


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


class Empty(StrictModel):
    pass


class SegmentOperation(StrictModel):
    version: int = Field(ge=0, strict=True)


class VolumeRecheckRequest(StrictModel):
    version: int | None = Field(default=None, ge=0, strict=True)


class Add(StrictModel):
    targets: list[Annotated[str, Field(max_length=2048)]] = Field(min_length=1, max_length=100)
    manual_only: StrictBool = False
    allow_unconfirmed_identity: StrictBool = False


class Update(StrictModel):
    auto_record: StrictBool | None = None
    simulator_enabled: StrictBool | None = None
    companion_enabled: StrictBool | None = None
    priority: Annotated[int, Field(strict=True, ge=0, le=2)] | None = None
    bound_vmindex: Annotated[int, Field(strict=True, ge=0)] | None = None
    interrupt_current: StrictBool = False
    simulator_resolution_override: Literal["720p", "1080p"] | None = None
    simulator_bitrate_override: str | None = Field(default=None, max_length=32)
    simulator_fps_override: Annotated[int, Field(strict=True, ge=15, le=60)] | None = None
    companion_items_override: CompanionItemsPayload | None = None

    @field_validator("simulator_bitrate_override")
    @classmethod
    def _validate_bitrate_override(cls, value: str | None) -> str | None:
        return normalize_capture_bitrate(value, allow_none=True)

    @model_validator(mode="after")
    def at_least_one(self):
        has_bound = "bound_vmindex" in self.model_fields_set
        has_capture = any(
            k in self.model_fields_set
            for k in ("simulator_resolution_override", "simulator_bitrate_override", "simulator_fps_override")
        )
        has_comp_items = "companion_items_override" in self.model_fields_set
        if (
            self.auto_record is None
            and self.simulator_enabled is None
            and self.companion_enabled is None
            and self.priority is None
            and not has_bound
            and not has_capture
            and not has_comp_items
        ):
            raise ValueError("至少提供一个待更新字段")
        return self


class IdleShutdownPayload(StrictModel):
    enabled: StrictBool
    start_hour: Annotated[int, Field(strict=True, ge=0, le=23)]
    end_hour: Annotated[int, Field(strict=True, ge=0, le=23)]
    idle_minutes: Annotated[int, Field(strict=True, ge=5, le=1440)]


class IdleShutdownResponse(StrictModel):
    enabled: bool
    start_hour: int
    end_hour: int
    idle_minutes: int
    local_editable: bool
    isolated_test_disabled: bool


class CaptureQualityPayload(StrictModel):
    default_resolution: Literal["720p", "1080p"]
    default_bitrate: str = Field(min_length=1, max_length=32)
    default_max_fps: Annotated[int, Field(strict=True, ge=15, le=60)]

    @field_validator("default_bitrate")
    @classmethod
    def _validate_default_bitrate(cls, value: str) -> str:
        normalized = normalize_capture_bitrate(value)
        assert normalized is not None
        return normalized


class CaptureQualityResponse(StrictModel):
    default_resolution: Literal["720p", "1080p"]
    default_bitrate: str
    default_max_fps: int
    resolution_presets: dict[str, int]
    bitrate_presets: list[str]
    fps_presets: list[int]


class InstanceUpdate(StrictModel):
    enabled: StrictBool | None = None
    douyin_logged_in: StrictBool | None = None

    @model_validator(mode="after")
    def at_least_one(self):
        if self.enabled is None and self.douyin_logged_in is None:
            raise ValueError("至少提供一个待更新字段")
        return self


class DiagnosticSetting(StrictModel):
    enabled: StrictBool
    run_id: str = Field(min_length=1, max_length=128)
    revision: int = Field(strict=True, gt=0, le=2**53-1)
    request_id: UUID


class StopTarget(StrictModel):
    session_key: str = Field(min_length=1, max_length=2048, pattern=r"\S")


class Reconcile(StrictModel):
    job_id: str | None = Field(default=None, min_length=1, max_length=128)


class Pagination(StrictModel):
    limit: int = Field(default=50, ge=1, le=200)
    offset: int = Field(default=0, ge=0)


class Instances(Pagination):
    status: Literal["idle", "busy", "booting", "offline", "reconcile"] | None = None
    enabled: bool | None = None


class Targets(Pagination):
    q: str | None = Field(default=None, max_length=2048)
    trusted_status: Literal["live", "ended", "unknown"] | None = None
    auto_record: bool | None = None
    has_notice: bool | None = None


class Timed(Pagination):
    from_time: float | None = None
    to_time: float | None = None

    @model_validator(mode="after")
    def ordered(self):
        if self.from_time is not None and self.to_time is not None and self.from_time >= self.to_time:
            raise ValueError("开始时间必须早于结束时间")
        return self


class Jobs(Timed):
    active: bool = True
    target_id: str | None = Field(default=None, max_length=128)
    status: Literal["pending", "starting", "running", "stopping", "needs_reconcile", "archive_failed", "finished", "finished_with_warnings", "failed", "cancelled"] | None = None


class Segments(Timed):
    target_id: str | None = Field(default=None, max_length=128)
    job_id: str | None = Field(default=None, max_length=128)
    status: Literal["started", "finished", "aborted", "conflicted", "tail_pending", "handed_off"] | None = None
    has_quality_flags: bool | None = None


class SegmentGroups(Segments):
    include_segments: bool = True


class SimulatorVolumesQuery(Timed):
    target_id: str | None = Field(default=None, max_length=128)
    job_id: str | None = Field(default=None, max_length=128)
    session_key: str | None = Field(default=None, max_length=200)
    state: Literal[
        "recording", "waiting_merge", "merging", "completed",
        "planned", "preparing", "deferred_space", "retry_io", "published", "review_saved", "degraded",
    ] | None = None
    has_quality_flags: bool | None = None


class OriginVolumesQuery(Timed):
    target_id: str | None = Field(default=None, max_length=128)
    state: Literal["preparing", "deferred_space", "retry_io", "published", "failed"] | None = None


class TasksQuery(Timed):
    active: bool = True
    target_id: str | None = Field(default=None, max_length=128)
    channel: Literal["simulator", "origin", "companion"] | None = None
    has_issue: bool | None = None


class TaskDetailQuery(StrictModel):
    target_id: str | None = Field(default=None, max_length=128)
    session_key: str | None = Field(default=None, max_length=2048)
    job_id: str | None = Field(default=None, max_length=128)

    @model_validator(mode="after")
    def require_selector(self):
        if self.job_id:
            return self
        if not self.target_id or not self.session_key:
            raise ValueError("必须提供 job_id 或成对的 target_id 与 session_key")
        return self


class OriginFolderRequest(StrictModel):
    target_id: str = Field(min_length=1, max_length=128)
    session_key: str = Field(min_length=1, max_length=2048)


class LogQuery(StrictModel):
    lines: int = Field(default=200, ge=1, le=2000)


class ErrorResponse(StrictModel):
    code: str
    message: str
    details: object = None


class CommandReceipt(StrictModel):
    command_id: str
    status: Literal["pending", "running", "succeeded", "failed", "interrupted"]


class ReasonResponse(StrictModel):
    code: str
    detail: str | None


class InstanceResponse(StrictModel):
    vmindex: int
    name: str
    status: str
    enabled: bool
    douyin_logged_in: bool = False
    login_expired_at: float | None = None
    login_expired_reason: ReasonResponse | None = None
    job_id: str | None
    reason: ReasonResponse | None
    updated_at: float
    target_id: str | None
    nickname: str | None


class OriginSummary(StrictModel):
    state: str
    actual_label: str | None
    actual_resolution: str | None
    volume_count: int
    reconnect_count: int
    estimated_gap_sec: float


class TargetResponse(StrictModel):
    id: str
    raw: str
    nickname: str | None
    created_at: float
    updated_at: float
    trusted_status: str
    observed_status: str
    observed_at: float | None
    confirmed_at: float | None
    auto_record: bool
    simulator_enabled: bool = True
    priority: int = 2
    bound_vmindex: int | None = None
    bound_instance_name: str | None = None
    bound_instance_status: str | None = None
    simulator_resolution_override: Literal["720p", "1080p"] | None = None
    effective_simulator_resolution: Literal["720p", "1080p"] = DEFAULT_CAPTURE_RESOLUTION
    simulator_bitrate_override: str | None = None
    effective_simulator_bitrate: str = DEFAULT_CAPTURE_BITRATE
    simulator_fps_override: int | None = None
    effective_simulator_fps: int = DEFAULT_CAPTURE_FPS
    companion_enabled: bool = False
    companion_state: str | None = None
    companion_items_override: dict[str, bool] | None = None
    effective_companion_items: dict[str, bool] = Field(default_factory=lambda: DEFAULT_ITEMS.to_dict())
    companion_needs_login: bool = True
    origin_stream_enabled: bool
    origin_stream_min_tier: int
    origin_stream_max_tier: int
    origin_stream: OriginSummary | None
    room_id: str | None
    anchor_uid: str | None
    session_key: str | None
    recording_intent: bool
    suppressed: bool
    needs_fix_reason: ReasonResponse | None
    note: str | None
    attempts: int
    retry_at: float
    is_retrying: bool
    last_failure_reason: ReasonResponse | None
    active_job_id: str | None
    active_job_status: str | None
    active_job_vmindex: int | None = None
    active_job_error_reason: ReasonResponse | None = None


class RecoveryContextResponse(StrictModel):
    trigger: ReasonResponse | None
    last_failure: ReasonResponse | None
    outcome: Literal["recovering", "recovered", "failed", "cancelled"]


class ResumedCaptureResponse(RecoveryContextResponse):
    gap_sec: float
    gap_estimated: bool


class JobResponse(StrictModel):
    window_check_pending: bool = False
    wait_reason: str | None = None
    wait_sec: int = 0
    wait_detail: str | None = None
    id: str
    target_id: str
    nickname: str | None
    target_raw: str | None
    vmindex: int | None
    status: str
    created_at: float
    started_at: float | None
    recording_started_at: float | None
    ended_at: float | None
    exit_code: int | None
    stop_reason: ReasonResponse | None
    error_reason: ReasonResponse | None
    recovery_context: ResumedCaptureResponse | RecoveryContextResponse | None
    elapsed_sec: float | None
    fps: float | None
    room_identity_status: str | None
    room_identity_checked_at: float | None
    room_identity_confirmed_at: float | None
    room_identity_age_sec: float | None
    room_identity_stale: bool | None
    room_identity_reason: str | None
    heartbeat_at: float | None
    finished_segment_count: int
    aborted_segment_count: int
    reconcile_requested: bool
    archive_problem: str | None = None


class EventResponse(StrictModel):
    review_directory: str | None = None
    event_id: str | None
    event: str
    timestamp: float | None
    received_at: float
    action: str | None
    reason: ReasonResponse | None
    phase: str | None
    attempt: int | None


class CompanionSummaryResponse(StrictModel):
    enabled: bool
    state: str
    room_id: str | None
    message_count: int
    thousand_updated_at: float | None
    thousand_changes: int
    audience34_updated_at: float | None
    audience34_changes: int
    gap_count: int
    directory: str | None
    last_error: ReasonResponse | None


class InstanceWaitResponse(StrictModel):
    job_id: str
    requested: float | None = None
    acquired: float | None = None
    first_media: float | None = None
    seconds: float | None = None


class JobDetailResponse(JobResponse):
    session_key: str | None = None
    automatic_retry: dict | None = None
    posting_decision: str | None = None
    file_progress: dict | None = None
    account_expired: bool = False
    instance_wait: InstanceWaitResponse | None = None
    diagnostics: dict | None = None
    companion: CompanionSummaryResponse | None = None
    recent_events: list[EventResponse]


class QualityResponse(StrictModel):
    flag: str | None
    suspected_start_time: float | None
    triggered_at: float | None
    position_kind: str
    offset_sec: float | None


class VolumeQualityResponse(QualityResponse):
    source_job_id: str | None = None
    source_segment_index: int | None = None


class SegmentResponse(StrictModel):
    verification: dict | None = None
    interruption_reason: ReasonResponse | None = None
    playback_state: str | None = None
    playback_error: str | None = None
    playable_duration_sec: float | None = None
    retry_failure: ReasonResponse | None = None
    resumed_index: int | None = None
    file_hint: str | None = None
    job_id: str
    target_id: str
    nickname: str | None
    target_raw: str | None
    segment_index: int
    status: str
    file_path: str | None
    duration_sec: float | None
    file_size_mb: float | None
    is_final: bool
    saved_offline_tail: bool
    reason: ReasonResponse | None
    created_at: float
    started_at: float | None
    ended_at: float | None
    updated_at: float
    quality_flags: list[QualityResponse]


class SegmentGroupResponse(StrictModel):
    job_id: str
    status: str
    started_at: float | None
    target_id: str
    nickname: str | None
    target_raw: str | None
    segment_count: int
    finished_count: int
    aborted_count: int
    has_quality_flags: bool
    segments: list[SegmentResponse]


class TaskSimulatorSummary(StrictModel):
    latest_job: JobResponse
    attempt_count: int
    finished_segment_count: int
    aborted_segment_count: int
    has_archive_problem: bool = False
    has_failed_attempt: bool = False
    account_expired: bool = False
    merge_state: str | None = None
    merge_due_at: float | None = None
    staged_segment_count: int = 0
    staged_review_count: int = 0
    published_volumes: int = 0
    pending_volumes: int = 0
    review_volumes: int = 0
    degraded_volumes: int = 0
    cleanup_warning_volumes: int = 0


class TaskOriginSummary(StrictModel):
    state: str
    actual_label: str | None
    actual_resolution: str | None
    reconnect_count: int
    estimated_gap_sec: float
    hls_missing_segments: int
    published_volumes: int
    pending_volumes: int
    failed_volumes: int
    cleanup_warning_volumes: int
    cleanup_retry_volumes: int
    permanent_error: ReasonResponse | None
    last_error: ReasonResponse | None
    directory: str | None
    updated_at: float


class TaskCompanionSummary(StrictModel):
    state: str
    room_id: str | None
    message_count: int
    thousand_updated_at: float | None
    thousand_changes: int
    audience34_updated_at: float | None
    audience34_changes: int
    gap_count: int
    last_error: ReasonResponse | None
    directory: str | None
    updated_at: float


class TaskResponse(StrictModel):
    target_id: str
    session_key: str
    nickname: str | None
    target_raw: str | None
    room_id: str | None
    started_at: float
    updated_at: float
    ended_at: float | None
    active: bool
    overall_status: str
    has_issue: bool
    issue_summary: str | None
    can_stop: bool
    simulator: TaskSimulatorSummary | None
    origin: TaskOriginSummary | None
    companion: TaskCompanionSummary | None


class SimulatorVolumeSourceResponse(StrictModel):
    job_id: str
    segment_index: int
    status: str
    started_at: float | None
    ended_at: float | None
    duration_sec: float | None
    media_offset: float
    is_standard_mp4: bool = False
    preserve_reason: str | None = None
    audio_action: str | None = None
    warnings: list[str] = []
    reason: str | None = None


class SimulatorVolumeResponse(StrictModel):
    volume_index: int
    batch_seq: int
    kind: str
    state: str
    file_name: str
    file_path: str
    size_bytes: int | None
    duration_sec: float | None
    has_audio: bool | None
    contains_interrupted: bool = False
    degraded_from_merge: bool = False
    source_count: int
    sources_cleaned: bool
    io_attempts: int
    retry_at: float | None
    error_code: str | None
    error_detail: str | None
    error: ReasonResponse | None
    published_at: float | None
    cleanup_warning: bool
    quality_flags: list[VolumeQualityResponse] = []
    source_segments: list[SimulatorVolumeSourceResponse] = []
    can_upload: bool = False
    can_play: bool = False
    can_recheck: bool = False
    recheck_job_id: str | None = None
    recheck_segment_index: int | None = None
    recheck_version: int | None = None
    recheck_reason: str | None = None


class SimulatorVolumeGroupResponse(StrictModel):
    target_id: str
    session_key: str
    room_id: str | None
    nickname: str | None
    target_raw: str | None
    started_at: float | None
    updated_at: float
    merge_state: str
    merge_due_at: float | None = None
    job_ids: list[str] = []
    latest_job_id: str | None = None
    latest_job_status: str | None = None
    volume_count: int
    published_count: int
    review_count: int
    degraded_count: int
    pending_volume_count: int
    staged_count: int
    staged_review_count: int
    active_segment_count: int
    has_quality_flags: bool
    volumes: list[SimulatorVolumeResponse]
    staged_segments: list[SegmentResponse] = []


class OriginVolumeResponse(StrictModel):
    volume_index: int
    state: str
    file_name: str
    file_path: str
    size_bytes: int | None
    duration_sec: float | None
    has_audio: bool | None
    actual_label: str | None
    source_count: int
    sources_cleaned: bool
    io_attempts: int
    retry_at: float | None
    error_code: str | None
    error_detail: str | None
    error: ReasonResponse | None
    published_at: float | None
    cleanup_warning: bool
    can_retry: bool = False
    can_cleanup: bool = False


class OriginFailedSegmentResponse(StrictModel):
    run_seq: int
    part_seq: int
    protocol: str
    file_name: str
    size_bytes: int
    state: str
    error: ReasonResponse | None
    can_retry: bool
    can_cleanup: bool


class OriginVolumeActionRequest(StrictModel):
    target_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    session_key: str = Field(min_length=1, max_length=200)
    volume_index: int = Field(ge=1)


class OriginSegmentActionRequest(StrictModel):
    target_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    session_key: str = Field(min_length=1, max_length=200)
    run_seq: int = Field(ge=1)
    part_seq: int = Field(ge=1)


class OriginVolumeGroupResponse(StrictModel):
    target_id: str
    session_key: str
    room_id: str | None
    nickname: str | None
    target_raw: str | None
    started_at: float | None
    updated_at: float
    session_state: str
    actual_label: str | None
    actual_resolution: str | None
    directory: str | None
    volume_count: int
    published_count: int
    failed_count: int
    volumes: list[OriginVolumeResponse]


class TaskOriginDetail(TaskOriginSummary):
    target_min_tier: int
    target_max_tier: int
    actual_tier: int | None
    disk_stopped: bool
    volumes: list[OriginVolumeResponse]
    failed_segments: list[OriginFailedSegmentResponse] = []


class TaskCompanionDetail(TaskCompanionSummary):
    enabled: bool
    channel_mode: str | None = None
    effective_items: dict[str, bool] | None = None


class TaskDetailResponse(TaskResponse):
    focus_job_id: str | None = None
    simulator_jobs: list[JobResponse]
    simulator_volumes: list[SimulatorVolumeResponse] = []
    origin_detail: TaskOriginDetail | None
    companion_detail: TaskCompanionDetail | None


class OpenOriginFolderResponse(StrictModel):
    status: Literal["succeeded"]
    folder_path: str
    revealed: bool


class CommandResponse(StrictModel):
    id: str
    request_id: str
    kind: str
    subject: str
    status: str
    result: dict | None
    error_code: str | None
    message: str | None
    created_at: float
    started_at: float | None
    finished_at: float | None


class LogResponse(StrictModel):
    job_id: str
    available: bool
    text: str
    returned_lines: int
    truncated: bool
    reason: str | None


class OpenFolderResponse(StrictModel):
    """启动请求回执，不代表文件管理器已在桌面展示或选中文件。"""
    status: Literal["succeeded"]
    file_path: str
    folder_path: str
    revealed: bool


T = TypeVar("T")


class PageResponse(StrictModel, Generic[T]):
    items: list[T]
    total: int
    limit: int
    offset: int
    generated_at: float


def error(code, message, status, details=None):
    return JSONResponse(ErrorResponse(code=code, message=message, details=details).model_dump(), status_code=status)


def parameters(request, model):
    values = dict(request.query_params)
    if len(values) != len(request.query_params.multi_items()):
        raise ControlError("invalid_parameters", "不允许重复查询参数", 422)
    for key in ("active", "auto_record", "enabled", "has_notice", "has_quality_flags", "include_segments", "has_issue"):
        if key in values and values[key] not in ("true", "false"):
            raise ControlError("invalid_parameters", "布尔查询参数只能使用 true 或 false", 422)
    try:
        return model.model_validate(values).model_dump()
    except ValidationError as exc:
        raise ControlError("invalid_parameters", "查询字段、类型或范围错误", 422) from exc


def install_api(app: FastAPI, runtime):
    @app.exception_handler(ControlError)
    async def control_error(request, exc):
        return error(exc.code, str(exc), exc.status)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, exc):
        malformed = any(e["type"] == "json_invalid" for e in exc.errors())
        return error("invalid_json" if malformed else "invalid_parameters", "请求 JSON 无法解析" if malformed else "请求字段、类型或范围错误", 400 if malformed else 422)

    @app.exception_handler(HTTPException)
    async def http_error(request, exc):
        return error("not_found" if exc.status_code == 404 else "http_error", "接口或资源不存在" if exc.status_code == 404 else "请求方法或资源不支持", exc.status_code)

    @app.exception_handler(Exception)
    async def unexpected(request, exc):
        logger.exception("HTTP 接口异常", exc_info=exc)
        return error("internal_error", "服务内部错误，请查看服务日志", 500)

    @app.middleware("http")
    async def protect_local_idle_shutdown(req, handler):
        if req.url.path.rstrip("/") == "/api/local/instances/idle-shutdown":
            if not is_local_console_request(req):
                resp = error("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
                resp.headers["Cache-Control"] = "no-store"
                resp.headers["X-Content-Type-Options"] = "nosniff"
                return resp
            if req.method == "PUT":
                content_type = req.headers.get("content-type", "").split(";")[0].strip().lower()
                if content_type != "application/json":
                    resp = error("invalid_request", "设置更新需要 JSON 请求", 415)
                    resp.headers["Cache-Control"] = "no-store"
                    resp.headers["X-Content-Type-Options"] = "nosniff"
                    return resp
        return await handler(req)

    router = APIRouter(prefix="/api")

    def _emulator_data_dir():
        return runtime.store.path.parent if runtime.store is not None else runtime.config.data_dir

    def _idle_shutdown_response(cfg, request: Request):
        scheduler = getattr(runtime, "scheduler", None)
        isolated = bool(
            getattr(runtime.config, "isolated_test", False)
            or (scheduler is not None and getattr(scheduler, "observer", None) is not None)
        )
        body = IdleShutdownResponse(
            enabled=cfg.idle_shutdown_enabled,
            start_hour=cfg.idle_shutdown_start_hour,
            end_hour=cfg.idle_shutdown_end_hour,
            idle_minutes=cfg.idle_shutdown_idle_minutes,
            local_editable=is_local_console_request(request),
            isolated_test_disabled=isolated,
        )
        return JSONResponse(body.model_dump(), headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"})

    def _capture_quality_response(cfg):
        options = capture_options_payload()
        body = CaptureQualityResponse(
            default_resolution=cfg.default_capture_resolution,
            default_bitrate=cfg.default_capture_bitrate,
            default_max_fps=cfg.default_capture_fps,
            resolution_presets=options["resolution_presets"],
            bitrate_presets=options["bitrate_presets"],
            fps_presets=options["fps_presets"],
        )
        return JSONResponse(body.model_dump(), headers={"Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"})

    def query():
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return Queries(runtime.store)

    def submit(kind, subject, payload, key):
        if key is None:
            raise ControlError("invalid_request_id", "必须提供 UUID 格式的 Idempotency-Key", 422)
        try:
            key = str(UUID(key))
        except ValueError as exc:
            raise ControlError("invalid_request_id", "Idempotency-Key 必须是 UUID", 422) from exc
        command_id = runtime.submit(kind, subject, payload, key)
        result = query().command(command_id)
        receipt = CommandReceipt(command_id=command_id, status=result["status"])
        return JSONResponse(receipt.model_dump(), status_code=202 if result["status"] in ("pending", "running") else 200)

    @router.get("/system")
    def system(request: Request):
        parameters(request, Empty)
        return runtime.system()

    @router.get("/instance-demand")
    def instance_demand(request: Request):
        from .instance_priority import status
        host = request.headers.get("host", "")
        if (not request.client or request.client.host != "127.0.0.1" or
                host.split(":")[0] != "127.0.0.1" or request.headers.get("origin", "http://"+host) != "http://"+host
                or any(k.startswith("x-forwarded") or k in ("via","forwarded","x-real-ip") for k in request.headers)):
            raise ControlError("forbidden", "仅允许本机直接查询", 403)
        return JSONResponse(status(runtime), headers={"Cache-Control":"no-store"})

    @router.get("/overview")
    def overview(request: Request):
        import time as _time
        from src.orchestrator.reasons import reason_object
        scheduler = getattr(runtime, "scheduler", None)
        room_queries = getattr(scheduler, "room_queries", None) if scheduler is not None else None
        raw_q = (
            room_queries.throttle_status()
            if (room_queries is not None and callable(getattr(room_queries, "throttle_status", None)))
            else None
        )
        q_status = raw_q if isinstance(raw_q, dict) else None
        system_alerts = []
        if q_status and q_status.get("throttled"):
            stuck = int(q_status.get("stuck_count", 0))
            max_stuck = int(q_status.get("max_stuck", 3))
            system_alerts.append(
                dict(
                    type="query_pool_throttled",
                    object_type="system",
                    target_id=None,
                    nickname="查房子进程池",
                    target_raw=None,
                    job_id=None,
                    segment_index=None,
                    reason=reason_object(
                        f"query_pool_throttled: 滞留未回收查房子进程达 {stuck}/{max_stuck} 个，已暂停新查房等待自动回收（在录任务不受影响）",
                        "query_pool_throttled",
                    ),
                    attempts=None,
                    retry_at=None,
                    timestamp=float(q_status.get("since") or _time.time()),
                )
            )
        data = query().overview(**parameters(request, Pagination), system_alerts=system_alerts)
        raw_mode = getattr(scheduler, "mumu_mode", None) if scheduler is not None else None
        raw_detail = getattr(scheduler, "mumu_status_detail", None) if scheduler is not None else None
        data["mumu_mode"] = raw_mode if isinstance(raw_mode, str) else "ready"
        data["mumu_status_detail"] = raw_detail if isinstance(raw_detail, str) else ""
        data["query_pool_throttled"] = bool(q_status and q_status.get("throttled"))
        data["query_pool_stuck_count"] = int(q_status.get("stuck_count", 0)) if q_status else 0
        return data

    def list_route(kind, model, response):
        def listing(request: Request):
            params = parameters(request, model)
            limit, offset = params.pop("limit"), params.pop("offset")
            return query().listing(kind, params, limit, offset)
        router.add_api_route("/" + kind, listing, methods=["GET"], response_model=PageResponse[response])

    for kind, model, response in (("targets", Targets, TargetResponse), ("instances", Instances, InstanceResponse), ("jobs", Jobs, JobResponse), ("segments", Segments, SegmentResponse)):
        list_route(kind, model, response)
    list_route("segment-groups", SegmentGroups, SegmentGroupResponse)

    @router.get("/simulator-volumes", response_model=PageResponse[SimulatorVolumeGroupResponse])
    def simulator_volumes(request: Request):
        params = parameters(request, SimulatorVolumesQuery)
        limit, offset = params.pop("limit"), params.pop("offset")
        return query().simulator_volume_groups(params, limit=limit, offset=offset)

    @router.post("/simulator-volumes/{target_id}/{session_key}/{volume_index}/open-folder", response_model=OpenFolderResponse)
    def open_simulator_volume_folder(
        target_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")],
        session_key: Annotated[str, Path(min_length=1, max_length=200)],
        volume_index: Annotated[int, Path(ge=1)],
        request: Request,
        body: Empty | None = Body(default=None),
    ):
        import json as _json

        parameters(request, Empty)
        if not is_local_console_request(request):
            raise ControlError("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        row = runtime.store.row(
            """SELECT v.*, r.recording_directory, r.recording_root AS session_root
               FROM simulator_volumes v
               JOIN recording_sessions r ON r.target_id=v.target_id AND r.session_key=v.session_key
               WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""",
            (target_id, session_key, volume_index),
        )
        if not row:
            raise ControlError("segment_not_found", "模拟器成片记录不存在", 404)
        if row["state"] not in ("published", "review_saved") or not row["file_path"] or not row["recording_root"] or not row["recording_directory"]:
            raise ControlError("segment_file_not_ready", "模拟器成片文件尚不可用", 404)
        root = FilePath(row["recording_root"])
        directory = FilePath(row["recording_directory"])
        file_path = FilePath(row["file_path"])
        if row["kind"] == "review" or row["state"] == "review_saved":
            expected = recording_review.destination(directory, int(volume_index))
        else:
            suffix = "-中断" if row["kind"] == "aborted" else ""
            expected = directory / f"{int(volume_index):03d}{suffix}.mp4"
        if not root.is_dir():
            raise ControlError("folder_not_found", f"原录像根不可用：{root}", 404)
        if (row["session_root"] != row["recording_root"]
                or directory.parent.parent != root or file_path != expected
                or not recording_archive.stable(root) or not recording_archive.stable(directory)
                or not recording_archive.stable(file_path)):
            raise ControlError("path_forbidden", "模拟器成片路径与场次登记不符", 403)
        if not file_path.is_file():
            raise ControlError("folder_not_found", f"模拟器成片文件不可用：{file_path}", 404)
        if row["file_identity"]:
            try:
                if recording_archive.identity(file_path) != _json.loads(row["file_identity"]):
                    raise ValueError()
            except (OSError, ValueError):
                raise ControlError("segment_file_not_ready", "模拟器成片文件已变化，无法核对原文件", 409) from None
        try:
            reveal_in_file_manager(file_path, is_file=True)
        except Exception as exc:
            logger.warning("拉起宿主机文件管理器失败: %s", exc, exc_info=True)
            raise ControlError("desktop_open_failed", "无法启动录制机文件管理器，请查看服务日志", 500) from exc
        return OpenFolderResponse(status="succeeded", file_path=str(file_path), folder_path=str(file_path.parent), revealed=True)

    @router.post("/simulator-volumes/{target_id}/{session_key}/{volume_index}/recheck")
    def recheck_simulator_volume(
        target_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")],
        session_key: Annotated[str, Path(min_length=1, max_length=200)],
        volume_index: Annotated[int, Path(ge=1)],
        request: Request,
        body: VolumeRecheckRequest | None = Body(default=None),
        idempotency_key: str | None = Header(default=None),
    ):
        import json as _json
        from . import segment_checks

        parameters(request, Empty)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        row = runtime.store.row(
            "SELECT state, source_manifest FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=?",
            (target_id, session_key, volume_index),
        )
        if not row:
            raise ControlError("segment_not_found", "模拟器成片或待核对原片记录不存在", 404)
        if row["state"] != "review_saved":
            raise ControlError("segment_changed", "只有已落盘的待核对原片可发起重新校验", 409)
        manifest = _json.loads(row["source_manifest"] or "[]")
        if not manifest:
            raise ControlError("segment_changed", "待核对原片缺少来源分段信息", 409)
        job_id = manifest[0]["job_id"]
        segment_index = int(manifest[0]["segment_index"])
        check = runtime.store.row(segment_checks.ROW, (job_id, segment_index))
        if not check:
            raise ControlError("segment_changed", "待核对原片缺少核验台账记录", 409)
        version = body.version if (body is not None and body.version is not None) else int(check["version"] or 0)
        return submit("recheck", job_id, dict(segment_index=segment_index, version=version), idempotency_key)

    @router.get("/origin-volumes", response_model=PageResponse[OriginVolumeGroupResponse])
    def origin_volumes(request: Request):
        params = parameters(request, OriginVolumesQuery)
        limit, offset = params.pop("limit"), params.pop("offset")
        return query().origin_volume_groups(params, limit=limit, offset=offset)

    @router.post("/origin-volumes/{target_id}/{session_key}/{volume_index}/open-folder", response_model=OpenFolderResponse)
    def open_origin_volume_folder(
        target_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")],
        session_key: Annotated[str, Path(min_length=1, max_length=200)],
        volume_index: Annotated[int, Path(ge=1)],
        request: Request,
        body: Empty | None = Body(default=None),
    ):
        parameters(request, Empty)
        if not is_local_console_request(request):
            raise ControlError("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        row = runtime.store.row("""SELECT v.*, s.directory FROM origin_stream_volumes v
            JOIN origin_stream_sessions s ON s.target_id=v.target_id AND s.session_key=v.session_key
            WHERE v.target_id=? AND v.session_key=? AND v.volume_index=?""", (target_id, session_key, volume_index))
        if not row:
            raise ControlError("segment_not_found", "原始流分卷记录不存在", 404)
        if not row["file_path"] or not row["recording_root"] or not row["directory"]:
            raise ControlError("segment_file_not_ready", "原始流分卷文件尚不可用", 404)
        root = FilePath(row["recording_root"])
        directory = FilePath(row["directory"])
        file_path = FilePath(row["file_path"])
        expected = directory / "原始流" / f"{int(volume_index):03d}.mp4"
        if not root.is_dir():
            raise ControlError("folder_not_found", f"原录像根不可用：{root}", 404)
        if (directory.parent.parent != root or file_path != expected
                or not recording_archive.stable(root) or not recording_archive.stable(directory)
                or not recording_archive.stable(file_path)):
            raise ControlError("path_forbidden", "原始流分卷路径与场次登记不符", 403)
        if not file_path.is_file():
            raise ControlError("folder_not_found", f"原始流分卷文件不可用：{file_path}", 404)
        try:
            reveal_in_file_manager(file_path, is_file=True)
        except Exception as exc:
            logger.warning("拉起宿主机文件管理器失败: %s", exc, exc_info=True)
            raise ControlError("desktop_open_failed", "无法启动录制机文件管理器，请查看服务日志", 500) from exc
        return OpenFolderResponse(status="succeeded", file_path=str(file_path), folder_path=str(file_path.parent), revealed=True)

    @router.get("/tasks", response_model=PageResponse[TaskResponse])
    def tasks(request: Request):
        params = parameters(request, TasksQuery)
        limit, offset = params.pop("limit"), params.pop("offset")
        return query().tasks(params, limit, offset)

    @router.get("/tasks/detail", response_model=TaskDetailResponse)
    def task_detail(request: Request):
        params = parameters(request, TaskDetailQuery)
        return query().task_detail(
            target_id=params.get("target_id"),
            session_key=params.get("session_key"),
            job_id=params.get("job_id"),
        )

    @router.post("/tasks/origin-folder", response_model=OpenOriginFolderResponse)
    def open_origin_folder(body: OriginFolderRequest, request: Request):
        from src.orchestrator.task_queries import resolve_origin_folder

        parameters(request, Empty)
        if not is_local_console_request(request):
            raise ControlError("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        folder = resolve_origin_folder(runtime.store, body.target_id, body.session_key)
        try:
            reveal_in_file_manager(folder, is_file=False)
        except Exception as exc:
            logger.warning("拉起宿主机文件管理器失败: %s", exc, exc_info=True)
            raise ControlError("desktop_open_failed", "无法启动录制机文件管理器，请查看服务日志", 500) from exc
        return OpenOriginFolderResponse(status="succeeded", folder_path=str(folder), revealed=True)

    def _busy_baidu_ids():
        deliveries = getattr(runtime, "baidu_deliveries", None)
        return set(getattr(deliveries, "busy", ()) or ())

    @router.post("/origin-stream/volumes/retry")
    def retry_origin_volume(body: OriginVolumeActionRequest, request: Request):
        from src.origin_stream.volumes import retry_failed_volume

        parameters(request, Empty)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return retry_failed_volume(
            runtime.store,
            (body.target_id, body.session_key),
            body.volume_index,
            busy_delivery_ids=_busy_baidu_ids(),
        )

    @router.post("/local/origin-stream/volumes/cleanup-sources")
    def cleanup_origin_volume_sources(body: OriginVolumeActionRequest, request: Request):
        from src.origin_stream.volumes import cleanup_failed_volume_sources

        parameters(request, Empty)
        if not is_local_console_request(request):
            raise ControlError("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return cleanup_failed_volume_sources(
            runtime.store,
            (body.target_id, body.session_key),
            body.volume_index,
            busy_delivery_ids=_busy_baidu_ids(),
        )

    @router.post("/origin-stream/segments/retry")
    def retry_origin_segment(body: OriginSegmentActionRequest, request: Request):
        from src.origin_stream.volumes import retry_failed_segment

        parameters(request, Empty)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return retry_failed_segment(
            runtime.store,
            (body.target_id, body.session_key),
            body.run_seq,
            body.part_seq,
            busy_delivery_ids=_busy_baidu_ids(),
        )

    @router.post("/local/origin-stream/segments/cleanup")
    def cleanup_origin_segment(body: OriginSegmentActionRequest, request: Request):
        from src.origin_stream.volumes import cleanup_failed_segment

        parameters(request, Empty)
        if not is_local_console_request(request):
            raise ControlError("local_only", "请在录制机打开 http://127.0.0.1:8000", 403)
        if runtime.store is None:
            raise ControlError("service_unavailable", "服务尚未就绪", 503)
        return cleanup_failed_segment(
            runtime.store,
            (body.target_id, body.session_key),
            body.run_seq,
            body.part_seq,
            busy_delivery_ids=_busy_baidu_ids(),
        )

    @router.get("/jobs/{key}", response_model=JobDetailResponse)
    def job(key: str, request: Request):
        parameters(request, Empty)
        return query().job(key)

    @router.get("/jobs/{key}/log", response_model=LogResponse)
    def log(key: str, request: Request):
        return query().log(key, **parameters(request, LogQuery))

    def diagnostic_state(key, **options):
        scheduler = runtime.scheduler
        result = scheduler.diagnostic_control(key, **options) if scheduler else None
        if result is None:
            raise ControlError("diagnostics_unconfirmed", "当前 Worker 的详细日志状态待确认", 409)
        return {k: result[k] for k in ('run_id', 'enabled', 'revision', 'problem', 'dropped')}

    @router.get("/jobs/{key}/diagnostics")
    def read_diagnostics(key: str):
        return diagnostic_state(key)

    @router.put("/jobs/{key}/diagnostics")
    def set_diagnostics(key: str, body: DiagnosticSetting):
        return diagnostic_state(key, **body.model_dump(mode='json'))

    @router.get("/commands/{key}", response_model=CommandResponse)
    def command(key: str, request: Request):
        parameters(request, Empty)
        return query().command(key)

    @router.post("/targets")
    def add(body: Add, request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        payload = body.model_dump()
        payload["targets"] = [t.strip() for t in payload["targets"]]
        return submit("add", "", payload, idempotency_key)

    @router.patch("/targets/{key}")
    def update(key: str, body: Update, request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        raw = body.model_dump(include=body.model_fields_set)
        payload = {
            k: v
            for k, v in raw.items()
            if k in (
                "bound_vmindex",
                "simulator_resolution_override",
                "simulator_bitrate_override",
                "simulator_fps_override",
                "companion_items_override",
            ) or v is not None
        }
        resp = submit("update", key, payload, idempotency_key)
        manager = getattr(app.state, "companion_manager", None)
        if manager is not None and ("companion_enabled" in payload or "auto_record" in payload):
            manager.wake()
        return resp

    @router.get("/instances/idle-shutdown", response_model=IdleShutdownResponse)
    def get_idle_shutdown(request: Request):
        parameters(request, Empty)
        cfg = load_emulator_config(_emulator_data_dir())
        return _idle_shutdown_response(cfg, request)

    @router.put("/local/instances/idle-shutdown", response_model=IdleShutdownResponse)
    def put_idle_shutdown(body: IdleShutdownPayload, request: Request):
        parameters(request, Empty)
        if runtime.state != "running" or runtime.store is None:
            raise ControlError("service_unavailable", "控制台尚未就绪或正在关闭", 503)
        cfg = update_idle_shutdown(
            _emulator_data_dir(),
            enabled=body.enabled,
            start_hour=body.start_hour,
            end_hour=body.end_hour,
            idle_minutes=body.idle_minutes,
        )
        return _idle_shutdown_response(cfg, request)

    @router.get("/simulator/capture-quality", response_model=CaptureQualityResponse)
    def get_capture_quality(request: Request):
        parameters(request, Empty)
        cfg = load_emulator_config(_emulator_data_dir())
        return _capture_quality_response(cfg)

    @router.put("/simulator/capture-quality", response_model=CaptureQualityResponse)
    def put_capture_quality(body: CaptureQualityPayload, request: Request):
        parameters(request, Empty)
        if runtime.state != "running" or runtime.store is None:
            raise ControlError("service_unavailable", "控制台尚未就绪或正在关闭", 503)
        cfg = update_default_capture_settings(
            _emulator_data_dir(),
            resolution=body.default_resolution,
            bitrate=body.default_bitrate,
            max_fps=body.default_max_fps,
        )
        return _capture_quality_response(cfg)

    @router.patch("/instances/{vmindex}")
    def update_instance(vmindex: Annotated[int, Path(ge=0)], body: InstanceUpdate, request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        return submit("instance", str(vmindex), body.model_dump(exclude_none=True), idempotency_key)

    @router.delete("/targets/{key}")
    def remove(key: str, request: Request, body: Empty | None = Body(default=None), idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        return submit("remove", key, {}, idempotency_key)

    @router.post("/targets/{key}/record")
    def record(key: str, request: Request, body: Empty | None = Body(default=None), idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        resp = submit("record", key, {}, idempotency_key)
        manager = getattr(app.state, "companion_manager", None)
        if manager is not None:
            manager.wake()
        return resp

    @router.post("/targets/{key}/stop")
    def stop_target(key: str, body: StopTarget, request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        resp = submit("stop_target", key, body.model_dump(), idempotency_key)
        manager = getattr(app.state, "companion_manager", None)
        if manager is not None:
            manager.wake()
        return resp

    @router.post("/jobs/{key}/stop")
    def stop(key: str, request: Request, body: Empty | None = Body(default=None), idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        return submit("stop", key, {}, idempotency_key)

    @router.post("/reconcile")
    def reconcile(body: Reconcile, request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        return submit("reconcile", body.job_id or "", body.model_dump(), idempotency_key)

    @router.post("/segments/{job_id}/{segment_index}/recheck")
    @router.post("/segments/{job_id}/{segment_index}/mark-review")
    def segment_operation(job_id: str, segment_index: Annotated[int, Path(ge=1)], body: SegmentOperation,
                          request: Request, idempotency_key: str | None = Header(default=None)):
        parameters(request, Empty)
        return submit(request.url.path.rsplit("/",1)[1], job_id,
                      dict(segment_index=segment_index, version=body.version), idempotency_key)

    def resolve_segment_path(job_id, segment_index):
        location = recording_archive.location(runtime.store, job_id, segment_index)
        if not location:
            raise ControlError("segment_not_found", "切片记录不存在", 404)
        from . import media_queue, segment_checks
        check = runtime.store.row(segment_checks.ROW, (job_id, segment_index))
        if check and check["phase"] in ("ready","running","retry","validated","publishing","review"):
            issue = media_queue.available(check)
            if issue:
                raise ControlError("segment_file_not_ready",issue)
            return FilePath(check["source"])
        if check and check["phase"] == "staged" and location["archive_state"] == "staged":
            import json as _json
            dec = _json.loads(check["decoded"] or "{}")
            cand = dec.get("file_path") or location["raw_path"]
            if cand and FilePath(cand).is_file():
                out_root = FilePath(location["recording_root"] or runtime.config.output_dir)
                p = FilePath(cand)
                if out_root.is_dir() and recording_archive.stable(p) and p.is_relative_to(out_root):
                    return p
            raise ControlError("folder_not_found", "暂存分段文件不可用或已合并清理", 404)
        if location["archive_state"] == "staged_review":
            cand = (check["source"] if check and check["source"] else None) or location["raw_path"] or location["terminal_path"]
            if cand and FilePath(cand).is_file():
                out_root = FilePath(location["recording_root"] or runtime.config.output_dir)
                p = FilePath(cand)
                if out_root.is_dir() and recording_archive.stable(p) and p.is_relative_to(out_root):
                    return p
            raise ControlError("folder_not_found", "暂存待核对原片不可用", 404)
        review = location["archive_state"] in recording_review.SAVED_STATES
        raw = not review and (location["status"] in ("started", "tail_pending", "handed_off") or
            location["status"] == "finished" and (location["archive_state"] or "").startswith("review") or
            location["status"] == "aborted" and location["archive_state"] not in ("published", "archived"))
        file_path_raw = location["archive_path"] if review else location["file_path"]
        if location["archive_state"] == "published" and location["volume_index"]:
            vol = runtime.store.row(
                "SELECT file_path, file_identity FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=?",
                (location["target_id"], location["session_key"], int(location["volume_index"])),
            )
            if vol and vol["file_path"]:
                file_path_raw = vol["file_path"]
        if raw and not file_path_raw:
            file_path_raw = location["raw_path"] or location["terminal_path"]
        if not file_path_raw:
            raise ControlError("segment_file_not_ready", "切片文件尚不可用", 404)
        output_root = FilePath(location["recording_root"] or runtime.config.output_dir)
        file_path = FilePath(file_path_raw)
        if not output_root.is_dir():
            raise ControlError("folder_not_found", f"原录像根不可用：{output_root}", 404)
        if not recording_archive.stable(file_path) or not file_path.is_relative_to(output_root):
            raise ControlError("path_forbidden", "切片路径不在录像输出目录内", 403)
        if location["recording_root"]:
            if raw:
                with runtime.store.read_snapshot() as db:
                    job = recording_archive.admitted_job(db, job_id)
                try:
                    record = recording_archive.capture_record(job, file_path.parent)
                    if file_path.name != f"part_{segment_index:06d}.mp4" or segment_index < record["start_index"]:
                        raise ValueError("切片不属于已登记的采集目录")
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    raise ControlError("path_forbidden", "切片路径不在已登记的暂存目录内", 403) from exc
            elif review:
                review_idx = location["volume_index"] if location["volume_index"] is not None else location["session_index"]
                if (not location["recording_directory"] or location["session_root"] != str(output_root)
                        or not location["archive_identity"] or review_idx is None
                        or file_path != recording_review.destination(FilePath(location["recording_directory"]),
                                                                    review_idx)):
                    raise ControlError("path_forbidden", "待核对原片与场次登记不符", 403)
            elif (not location["recording_directory"]
                  or file_path.parent != FilePath(location["recording_directory"])
                  or location["session_root"] != str(output_root)
                  or location["archive_state"] not in ("published", "archived")):
                raise ControlError("path_forbidden", "切片路径与场次归档记录不符", 403)
        if file_path.is_file():
            if location["archive_identity"]:
                import json
                try:
                    matches = recording_archive.identity(file_path) == json.loads(location["archive_identity"])
                except (OSError, ValueError):
                    matches = False
                if not matches:
                    raise ControlError("segment_file_not_ready", "切片文件已变化，无法核对原文件", 409)
            return file_path
        raise ControlError("folder_not_found", f"切片文件不可用：{file_path}", 404)

    @router.get("/segments/{job_id}/{segment_index}/file")
    def segment_file(job_id: str, segment_index: Annotated[int, Path(ge=0)], request: Request):
        parameters(request, Empty)
        path = resolve_segment_path(job_id, segment_index)
        return {"file_path": str(path)}

    @router.post("/segments/{job_id}/{segment_index}/open-folder", response_model=OpenFolderResponse)
    def open_segment_folder(job_id: str, segment_index: Annotated[int, Path(ge=0)], request: Request, body: Empty | None = Body(default=None)):
        parameters(request, Empty)
        file_path = resolve_segment_path(job_id, segment_index)
        try:
            reveal_in_file_manager(file_path, is_file=True)
        except Exception as exc:
            # 只转换桌面启动调用的异常；查询、路径校验及进程退出信号不在此边界内。
            logger.warning("拉起宿主机文件管理器失败: %s", exc, exc_info=True)
            raise ControlError("desktop_open_failed", "无法启动录制机文件管理器，请查看服务日志", 500) from exc
        return OpenFolderResponse(status="succeeded", file_path=str(file_path), folder_path=str(file_path.parent), revealed=True)

    app.include_router(router)
