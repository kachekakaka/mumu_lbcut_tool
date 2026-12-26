"""连续采集的主线程生命周期：封装轮转不停止采集，校验后台执行。

仅故障、导航纠偏或任务停止结束采集会话；每个物理分段独立有唯一终态。
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
import subprocess
import time

from src.mvp.command import run_client
from src.worker.continuous_pipeline import ContinuousPipeline, RecoveryTimeout
from src.worker.events import (BaseWorkerEvent, SegmentStartedEvent, SegmentFinishedEvent,
    SegmentAbortedEvent, SegmentQualityWarningEvent, HeartbeatEvent, StallDetectedEvent, StallHealedEvent,
    TailCandidateEvent, RecoveryAttemptFailedEvent, SegmentMeasuredEvent, SegmentHandedOffEvent)
from src.worker.segment_verifier import finalize_segment, media_file_identity
from src.worker.state_machine import WorkerState, ActionType, PipelineAction
from src.worker.watchdog import StallWatchdog
from src.worker.runtime_identity import (
    ADB_PROBE_TRANSIENT_REASONS,
    MAX_AGE,
    OBSERVATION_BUDGET,
    RuntimeIdentity,
    SAMPLE_INTERVAL,
    TRANSIENT_RETRY_INTERVAL,
)
from src.worker import diagnostics
from src.worker.identity_verifier import IdentityStatus
from src.worker.events import RoomIdentityCheckEvent

log=logging.getLogger(__name__)

STATIC_MARK_SEC=10.0
STATIC_RELOCATE_SEC=120.0
EMBEDDED_POPUP_STATIC_SEC = 30.0
EMBEDDED_POPUP_COOLDOWN_SEC = 300.0
EMBEDDED_POPUP_TIMEOUT_SEC = 6.0
EXIT_DEVICE_UNAVAILABLE=20
SURFACE_INTERVAL = 20.0
HOME_RECHECK_INTERVAL = 1.5
PLAYER_STALL_RECHECK_INTERVAL = 5.0
PLAYER_STALL_MIN_ZERO_WINDOW_SEC = 15.0
PLAYER_STALL_FORCE_STOP_WINDOW_SEC = 180.0
PLAYER_STALL_DIAG_TIMEOUT_SEC = 2.0
TAIL_STALL_REASONS = frozenset({'video_frozen', 'file_progress_stalled', 'player_video_stalled'})
STARTUP_SURFACE_TIMEOUT_SEC = 5.0
STARTUP_SURFACE_RETRY_PHASES = frozenset({'before_capture', 'before_recording', 'after_recovery_observation'})
RESUME_FORCE_STOP_FAILURES = 2
RESUME_INSTANCE_REBOOT_FAILURES = 4
POST_REBOOT_RESUME_FAILURES = 2
HOME_REENTRY_OBSTRUCTED_SEC = 30.0
STABLE_RECORDING_RESET_REBOOT_SEC = 60.0
HEALTHY_VIDEO_FROZEN_TOLERANCE_SEC = 10.0
HEALTHY_FILE_STALL_TOLERANCE_SEC = 10.0


def recording_page(observation):
    activity = observation.get('activity')
    if not activity or not observation.get('ui_available'):
        return None
    if observation.get('douyin_home'):
        return 'home'
    return 'live' if 'LivePlayActivity' in activity else 'other'


@dataclass
class CaptureSessionEvent(BaseWorkerEvent):
    event: str='capture_session'
    action: str=''
    capture_pid: int=0
    muxer_pid: int=0
    generation_id: int=0
    directory: str=''
    reason: str=''
    capture_launch_at: float=0.0
    first_media_observed_at: float=0.0
    surface_verified_at: float=0.0
    stop_decided_at: float=0.0
    capture_stopped_at: float=0.0
    stop_latency_sec: float=0.0
    stop_details: dict | None=None


@dataclass
class CaptureStartupEvent(BaseWorkerEvent):
    event: str='capture_startup'
    action: str=''
    phase: str=''
    attempt: int=0
    reason: str=''
    focus_activity: str=''
    detail: str=''
    directory: str=''
    capture_launch_at: float=0.0
    first_media_observed_at: float=0.0
    generation_id: int=0
    media_state: str=''


class StartupSurfaceChanged(RuntimeError):
    """准备阶段页面失效，必须停止临时采集后重新导航。"""


class RecordingDeviceLost(Exception):
    """把运行期掉线交还给持有原任务锁的主循环。"""


@dataclass
class IdentityRisk:
    lower: float
    wall: float
    upper: float | None = None
    mismatch: bool = False
    has_checkpoint: bool = True
    number: int = 1
    trigger_pts: float | None = None

    def overlaps(self, start, end, *, unresolved):
        if end is not None and end < self.lower:
            return False
        if self.upper is None:
            return True
        # 新开片尚无 CSV 时间戳；封口或中止时再判定已结束的风险区间。
        return unresolved if start is None else start <= self.upper


@dataclass
class StreamMonitorEvent(BaseWorkerEvent):
    event: str='stream_monitor'
    action: str=''
    reason: str=''
    analyzer_pid: int=0
    generation_id: int=0


@dataclass
class OverlayRecoveryEvent(BaseWorkerEvent):
    event: str='overlay_recovery'
    action: str=''
    overlay_kind: str=''
    success: bool=False
    suspected_start_time: float=0.0


class ContinuousSession:
    def __init__(self, controller, serial, scrcpy_exe, adb_exe, media_tools,
                 pipeline_factory=ContinuousPipeline, watchdog_factory=StallWatchdog,
                 clock=time.monotonic, sleeper=time.sleep, device_probe=None):
        self.c=controller
        self.serial=serial
        self.scrcpy=Path(scrcpy_exe).resolve() if scrcpy_exe else None
        self.adb=Path(adb_exe).resolve() if adb_exe else None
        self.media_tools=media_tools
        self.pipeline_factory,self.watchdog_factory=pipeline_factory,watchdog_factory
        self.clock,self.sleep=clock,sleeper
        self.device_online=device_probe or self._adb_device_online
        self.pipe=None
        self.ledger={}
        self.pending={}
        self.latest_segment_index=0
        self.held_fragment=None
        self.handoff = bool(getattr(controller.config, 'session_key', None) and getattr(controller.config, 'job_id', None))
        self.pool = None if self.handoff else ThreadPoolExecutor(max_workers=2,thread_name_prefix='segment-validation')
        self.probes=ThreadPoolExecutor(max_workers=1,thread_name_prefix='live-surface')
        self.surface_future=None
        self.surface_gen=None
        self.last_surface=0.0
        self.last_clear_wall=time.time()
        self.last_readable_page=None
        self.home_admission = None
        self.surface_admitted = False
        self.probe_failures=0
        self._reset_video_layer_tracking()
        self.last_heartbeat=0.0
        self.epoch=0
        self.started=0.0
        self.last_error=''
        self.closed=False
        self.epoch_ended=False
        self.quality_marks={}
        self.low_frame_rate=False
        self.frame_rate_ok_since=None
        self.on_live_page=False
        self._health_probe_warned=False
        self.next_static_probe = 0.0
        self.static_samples = []
        self.static_future = None
        self.embedded_popup_future = None
        self.embedded_popup_gen = None
        self.embedded_popup_since_wall = 0.0
        self.next_embedded_popup_probe = 0.0
        self.media_done=0.0
        self.limit_reached=False
        self.epoch_accepted=False
        self.startup_attempt=0
        self.startup_reason=''
        self.identity = getattr(controller, 'runtime_identity', None) or RuntimeIdentity(
            controller.target_room_id, getattr(controller, 'target_uid', ''),
            getattr(controller.config, 'allow_unconfirmed_identity', False))
        self.identity_probes=ThreadPoolExecutor(max_workers=1,thread_name_prefix='live-identity')
        self.identity_future=None
        self.identity_token=0
        self.identity_request=None
        self.identity_checkpoint=None
        self.identity_media_highwater=None
        self.identity_invalid_timeline=set()
        self.identity_risks={}
        self.reported_confirmation = False
        self.epoch_start_mono=0.0
        self.preparation_deadline=None
        self.resuming = False
        self.observing_recovery = False
        self.resume_first_segment = 0
        self.tail_evidence = None
        self.freeze_detected_at = None
        self.playback_first_frame = None
        self._reset_video_layer_tracking()
        self.last_player_stall_mono = None

    def _reset_video_layer_tracking(self):
        self.video_layers_baseline = None
        self.video_layers_advanced_mono = None
        self.video_layers_advanced_wall = None
        self.video_stall_suspected_since = None

    def _seed_video_layer_baseline(self, observation, now):
        # T165：公网查房确认为无视频源流的纯语音直播间时，不启用 SurfaceView 视频层停播基线。
        if getattr(self.c.config, 'audio_only_room', False):
            self._reset_video_layer_tracking()
            return
        layers = observation.get('video_layers') if isinstance(observation, dict) else None
        if isinstance(layers, dict) and layers:
            self.video_layers_baseline = dict(layers)
            self.video_layers_advanced_mono = now
            self.video_layers_advanced_wall = time.time()
            self.video_stall_suspected_since = None

    def _observe_video_layers(self, observation, now):
        """追踪纯视频层 SurfaceView 帧号；连续 20s 零增长后 5s 复查仍不动则确认播放器停播。"""
        if getattr(self.c.config, 'audio_only_room', False):
            self._reset_video_layer_tracking()
            return False
        layers = observation.get('video_layers') if isinstance(observation, dict) else None
        if not isinstance(layers, dict) or not layers:
            self._reset_video_layer_tracking()
            return False
        if self.video_layers_baseline is None or layers != self.video_layers_baseline:
            self.video_layers_baseline = dict(layers)
            self.video_layers_advanced_mono = now
            self.video_layers_advanced_wall = time.time()
            self.video_stall_suspected_since = None
            return False
        if self.video_stall_suspected_since is None:
            if (self.video_layers_advanced_mono is not None
                    and now - self.video_layers_advanced_mono >= PLAYER_STALL_MIN_ZERO_WINDOW_SEC):
                self.video_stall_suspected_since = now
                self.last_surface = now
            return False
        return now - self.video_stall_suspected_since >= PLAYER_STALL_RECHECK_INTERVAL - 0.25

    def identity_context(self):
        context=self.identity.context(self.clock())
        self.c.identity_status=self.identity.status
        self.c.emitter.set_context(**context)
        return context

    def invalidate_identity_probe(self):
        self.identity_token+=1
        if self.identity_future:self.identity_future.cancel()
        # 未结束的请求保留到完成；不能取消失败后又堆入新请求。
        self.identity.invalidate_samples()

    def mark_identity_risk(self, mismatch=False):
        if not self.pipe or self.epoch_ended:return
        checkpoint=self.identity_checkpoint
        media = self.identity_media_position()
        lower=checkpoint[1] if checkpoint and checkpoint[0]==self.epoch and self.epoch not in self.identity_invalid_timeline else 0.0
        risks=self.identity_risks.setdefault(self.epoch, [])
        if not risks or risks[-1].upper is not None:
            risks.append(IdentityRisk(lower, self.identity.confirmed_at or 0.0, mismatch=mismatch,
                has_checkpoint=bool(checkpoint and checkpoint[0] == self.epoch and self.identity_media_highwater is not None),
                number=len(risks) + 1,
                trigger_pts=media if self.identity_media_highwater is not None else None))
            self.apply_identity_risks(epoch=self.epoch)
        elif lower < risks[-1].lower or (mismatch and not risks[-1].mismatch):
            risks[-1].lower=min(risks[-1].lower, lower)
            risks[-1].mismatch |= mismatch
            self.apply_identity_risks(epoch=self.epoch)

    def invalidate_identity_timeline(self):
        if self.epoch not in self.identity_invalid_timeline:
            self.identity_invalid_timeline.add(self.epoch)
            if self.epoch in self.identity_risks:
                self.apply_identity_risks(epoch=self.epoch)

    def observe_wall_clock(self):
        # 身份风险的旧时间戳也会随系统校时跳动。整代只保留能够相互核对的位置。
        offset = time.time() - time.monotonic()
        previous = getattr(self, 'epoch_wall_offset', None)
        if previous is None:
            self.epoch_wall_offset = offset
        elif abs(offset - previous) >= .5:
            self.invalidate_identity_timeline()

    def identity_media_position(self):
        """进度缺失、非有限值或回退时整代保守标记，不继续使用旧下界。"""
        if not self.pipe:return 0.0
        media=self.pipe.media_time()
        if media is None and self.identity_media_highwater is None:
            return 0.0  # 首次进度尚未到达，下界只能从本次采集起点算。
        if media is None or not math.isfinite(media) or media<0:
            self.invalidate_identity_timeline()
            return 0.0
        if self.identity_media_highwater is not None and media<self.identity_media_highwater:
            self.invalidate_identity_timeline()
        self.identity_media_highwater=max(media,self.identity_media_highwater or 0.0)
        return media

    def overlapping_risks(self, index, row, unresolved=False):
        epoch = row['epoch']
        start = row.get('start_pts')
        if start is None and unresolved:
            # 中止原片可能始终没有时间戳，此时用前一片起点保守排除早已结束的风险。
            previous = self.ledger.get(index-1)
            if previous and previous['epoch'] == epoch:
                start = previous.get('start_pts')
        for risk in self.identity_risks.get(epoch, ()):
            if epoch in self.identity_invalid_timeline or risk.overlaps(
                    start, row.get('end_pts'), unresolved=unresolved or row.get('closed', False)):
                yield risk

    def apply_identity_risks(self, indices=None, epoch=None, unresolved=False):
        if indices is None:
            entries = ((idx, row) for idx, row in self.ledger.items()
                       if epoch is None or row['epoch'] == epoch)
        else:
            entries = ((idx, self.ledger[idx]) for idx in indices)
        for index,row in entries:
            for risk in self.overlapping_risks(index, row, unresolved):
                row.setdefault('identity_context', {})['room_identity_status']='unconfirmed'
                marked=row.setdefault('identity_flags', {})
                start = row.get('start_pts')
                kind, offset = 'unknown', None
                if (row['epoch'] not in self.identity_invalid_timeline
                        and start is not None and math.isfinite(start) and start >= 0):
                    if risk.has_checkpoint:
                        kind = 'continued' if risk.lower < start else 'media'
                        offset = max(0.0, risk.lower - start)
                    elif risk.trigger_pts is not None and risk.trigger_pts >= start and (
                            row.get('end_pts') is None or risk.trigger_pts <= row['end_pts']):
                        kind, offset = 'trigger', risk.trigger_pts - start
                flags=('identity_unconfirmed','identity_mismatch') if risk.mismatch else ('identity_unconfirmed',)
                for flag in flags:
                    key = (risk.number, flag)
                    if marked.get(key) == (kind, offset):
                        continue
                    marked[key] = (kind, offset)
                    self.c.emitter.emit(SegmentQualityWarningEvent(segment_index=index,flag=flag,
                        suspected_start_time=risk.wall, generation_id=row.get('generation'),
                        identity_risk_number=risk.number, position_kind=kind, offset_sec=offset,
                        continued=kind == 'continued'),context=row['identity_context'])

    def emit_identity_observation(self, observation, action, accepted=True, request=None):
        evidence=observation.evidence
        # 停采后、下一代启动前的准入复核没有媒体归属。采集中刚闭合的风险仍要发 recovered。
        generation = 0 if self.epoch_ended else self.c.current_generation_id
        risks = None if self.epoch_ended else self.identity_risks.get(self.epoch)
        risk = risks[-1] if risks and accepted and action in ('suspect','sample','recovered') else None
        self.c.emitter.emit(RoomIdentityCheckEvent(action=action,reason=observation.reason or self.identity.reason,
            generation_id=request[1] if request else generation,
            probe_id=request[0] if request else self.identity_token,
            identity_risk_number=risk.number if risk else None,
            expected_room_id=self.identity.room_id, expected_anchor_uid=self.identity.uid,
            prior_confirmed_at=risk.wall if risk else None,
            sample_status=self.identity.sample_status.value.lower() if accepted else None,
            sample_started_mono=observation.started,sample_finished_mono=observation.finished,
            continuous=bool(self.epoch_accepted and not self.epoch_ended),
            media_lower=risk.lower if risk and self.epoch not in self.identity_invalid_timeline else None,
            media_upper=risk.upper if risk and self.epoch not in self.identity_invalid_timeline else None,
            observed_room_id=evidence.room_id if evidence else None,
            observed_anchor_uid=evidence.anchor_uid if evidence else None,
            sample_started_at=observation.wall_started,
            sample_finished_at=observation.wall_finished if observation.wall_finished is not None else observation.wall_started+observation.finished-observation.started,
            duration_sec=round(observation.finished-observation.started,3),accepted=accepted,
            anomaly_detected_at=time.time() if action=='suspect' else None))

    def accept_identity(self, observation, media):
        healthy = bool(self.epoch_accepted and not self.epoch_ended and self._stream_is_healthy())
        result = self.identity.accept(observation, healthy_stream=healthy)
        if result == 'discarded':
            self.emit_identity_observation(observation, result, False)
            return
        if result == 'probe_timeout_exempt':
            if not self._health_probe_warned:
                self._health_probe_warned = True
                log.warning("视频流健康且仍在直播页，ADB 身份探针瞬时超时仅告警不贴待核对不掐录: reason=%s",
                            observation.reason or self.identity.reason)
            self.identity_context()
            if diagnostics.current:
                diagnostics.current.identity(result, (observation.finished - observation.started) * 1000,
                                             self.identity.checked_at)
            self.emit_identity_observation(observation, result)
            return
        if result == 'suspect':
            self.mark_identity_risk(self.identity.status == IdentityStatus.MISMATCH)
        if result in ('confirmed', 'recovered'):
            self._health_probe_warned = False
            self.identity_checkpoint = (self.epoch, media) if media is not None and self.identity_media_highwater is not None else None
            if result == 'recovered' and self.epoch_accepted and not self.epoch_ended and self.epoch in self.identity_risks:
                # 分装进度可能落后于现场；把采集启动以来的实际经过时间也计入上界。
                self.identity_risks[self.epoch][-1].upper = max(
                    self.identity_media_position(), self.clock() - self.epoch_start_mono)
        self.identity_context()
        if diagnostics.current:
            diagnostics.current.identity(result, (observation.finished - observation.started) * 1000,
                                         self.identity.checked_at)
        if ((result == 'sample' and self.identity.issue_since is not None)
                or (result != 'sample' and (result != 'confirmed' or not self.reported_confirmation))):
            self.emit_identity_observation(observation, result)
        if result in ('recovered', 'confirmed'):
            self.reported_confirmation = True

    def check_identity_gate(self):
        """准备阶段过期复核，不发布正式片段，不消耗运行期恢复额度。"""
        c=self.c
        age=self.identity.age(self.clock())
        # 还需容纳运行期首轮双样本；不能在证据即将到期时刚好放行后立即恢复。
        if self.identity.status == IdentityStatus.VERIFIED and age is not None and age+2*OBSERVATION_BUDGET+SAMPLE_INTERVAL<MAX_AGE and self.identity.source=='live_fragment_arguments':return True
        if self.preparation_deadline is None:self.preparation_deadline=self.clock()+30
        uncertain=self.identity.stale(self.clock()) or self.identity.status!=IdentityStatus.VERIFIED or self.identity.source!='live_fragment_arguments'
        self.identity.invalidate_samples()
        self.identity.suspect(self.clock(),'startup_identity_recheck')
        # 采集启动已经写出的准备媒体也属于尚未复核的区间。
        if uncertain:self.mark_identity_risk()
        while self.clock()<self.preparation_deadline and not c.stop_requested:
            if not c._pipeline_wait_tick():break
            if self.clock()<self.identity.next_at:
                self.sleep(min(.1,self.identity.next_at-self.clock()));continue
            until=min(self.preparation_deadline,self.clock()+OBSERVATION_BUDGET)
            observation=c._navigator.inspect_live_identity(until,lambda:c.stop_requested)
            self.accept_identity(observation,self.identity_media_position())
            if self.identity.status==IdentityStatus.VERIFIED and not self.identity.stale(self.clock()):return True
            if observation.reason=='page_changed' or self.identity.pending_reason:
                raise StartupSurfaceChanged('startup_identity_changed')
        if c.stop_requested:return False
        if not self.device_online():
            self.device_lost();return False
        if self.resuming and not self.epoch_accepted:
            raise StartupSurfaceChanged('startup_identity_unconfirmed')
        if self.identity.allow_unconfirmed and self.identity.conflict_since is None:
            self.identity_context();return True
        if self.identity.conflict_since is not None:
            c._failure_reason='runtime_identity_conflict_unresolved';c._exit_code=18
        else:
            c._failure_reason='runtime_identity_probe_unavailable';c._exit_code=18 if c.config.session_key else 9
        c._fatal_error=True;c.request_stop(c._failure_reason)
        return False

    def _stream_is_healthy(self):
        if not self.on_live_page:
            return False
        pipe = self.pipe
        if not pipe or not getattr(pipe, 'is_recording', lambda: False)():
            return False
        snap = self.watchdog_snapshot()
        if snap is not None and (
            snap.video_frozen_sec >= HEALTHY_VIDEO_FROZEN_TOLERANCE_SEC
            or snap.file_stall_sec >= HEALTHY_FILE_STALL_TOLERANCE_SEC
        ):
            return False
        if self.video_stall_suspected_since is not None:
            return False
        return True

    def poll_identity(self, stopping=False):
        c=self.c
        stream_healthy_or_stopping = self._stream_is_healthy() or (
            stopping and self._health_probe_warned and self.identity.transient_issue_only
        )
        if self.identity_future and self.identity_future.done():
            request=self.identity_request
            try:observation=self.identity_future.result()
            except Exception:observation=None
            self.identity_future=None
            if observation and len(request) > 3:
                log.info("身份采样 任务=%s 代次=%s 请求=%s 线程排队毫秒=%.1f 结果年龄毫秒=%.1f",
                         c.config.job_id,request[1],request[0],max(0,observation.started-request[3])*1000,
                         max(0,self.clock()-observation.started)*1000)
            in_exempt = (
                (self._health_probe_warned or self.identity.transient_issue_only)
                and stream_healthy_or_stopping
                and self.identity.conflict_since is None
            )
            if (observation and request[0]==self.identity_token and request[1]==self.epoch
                    and (in_exempt or observation.finished <= self.identity.deadline())
                    and self.clock()-observation.started < MAX_AGE and not c.stop_requested):
                self.accept_identity(observation,request[2])
                if self.identity.status == IdentityStatus.VERIFIED and not self.identity.transient_issue_only:
                    self._health_probe_warned = False
                elif in_exempt and self.identity.matches == 0:
                    self.identity.next_at = max(self.identity.next_at, self.clock() + 5.0)
            elif observation:
                transient_exempt_eligible = (
                    request[0] == self.identity_token
                    and request[1] == self.epoch
                    and observation.reason in ADB_PROBE_TRANSIENT_REASONS
                    and self.identity.conflict_since is None
                    and stream_healthy_or_stopping
                )
                if (request[0]==self.identity_token and request[1]==self.epoch
                        and observation.reason in ADB_PROBE_TRANSIENT_REASONS
                        and self.identity.conflict_since is None):
                    if in_exempt or transient_exempt_eligible:
                        self.identity.transient_issue_only = True
                        if self.identity.transient_since is None:
                            self.identity.transient_since = self.clock()
                        self.identity.reason = observation.reason
                        if not self._health_probe_warned:
                            self._health_probe_warned = True
                            log.warning("视频流健康且仍在直播页，ADB 身份探针超时仅告警不转失证: reason=%s",
                                        observation.reason)
                    else:
                        self.identity.suspect(self.clock(), observation.reason)
                if in_exempt or transient_exempt_eligible:
                    self.identity.next_at = max(self.identity.next_at, self.clock() + TRANSIENT_RETRY_INTERVAL)
                self.emit_identity_observation(observation,'discarded',False,request)
        reason=self.identity.recovery_reason(self.clock())
        last_cause = self.identity.reason
        exempt = (
            reason == 'runtime_identity_unavailable'
            and stream_healthy_or_stopping
            and self.identity.conflict_since is None
            and (self.identity.transient_issue_only or last_cause in ADB_PROBE_TRANSIENT_REASONS)
        )
        if reason and not exempt:
            if reason!='runtime_identity_mismatch':
                self.identity.suspect(self.clock(), last_cause if last_cause in ADB_PROBE_TRANSIENT_REASONS else reason)
            self.mark_identity_risk(reason=='runtime_identity_mismatch')
        self.identity_context()
        if stopping or c.stop_requested:return False
        if reason:
            if exempt:
                if not self._health_probe_warned:
                    self._health_probe_warned = True
                    log.warning("视频流健康且仍在直播页，ADB 身份探针异常仅告警不掐录: reason=%s detail=%s",
                                reason, last_cause)
            else:
                self.recover(reason,True);return True
        if (self.identity_future is None and self.clock()>=self.identity.next_at
                and (self.surface_future is None or exempt or self.identity.deadline()-self.clock()<=OBSERVATION_BUDGET)):
            self.identity_token+=1
            token=self.identity_token
            self.identity_request=(token,self.epoch,self.identity_media_position(),self.clock())
            deadline=(self.clock()+OBSERVATION_BUDGET if exempt
                      else min(self.clock()+OBSERVATION_BUDGET,self.identity.deadline()))
            self.identity_future=self.identity_probes.submit(c._navigator.inspect_live_identity,
                deadline,lambda:c.stop_requested or token!=self.identity_token)
        return False

    def _adb_device_online(self):
        try:
            cwd = self.adb.parent if self.adb else None
            result = run_client([str(self.adb), '-s', self.serial, 'get-state'], timeout=5.0, cwd=cwd)
        except (OSError, TimeoutError, subprocess.SubprocessError):
            return False
        return result.returncode == 0 and result.stdout.strip() == 'device'

    def device_lost(self):
        c=self.c
        if c.config.session_key and (self.ledger or self.resuming):
            raise RecordingDeviceLost()
        log.error('设备已确认断连 serial=%s', self.serial)
        c._failure_reason='device_offline'
        c._exit_code=EXIT_DEVICE_UNAVAILABLE
        c._fatal_error=True
        c.request_stop()

    def remaining_duration(self):
        """总时长按已录媒体时长扣减；未设总时长时返回 None。"""
        total=self.c.config.total_duration_sec
        return max(0.0,total-self.media_done) if total else None

    def stop_on_write_failure(self):
        check = getattr(self.pipe, "recording_write_failed", None)
        if check is None or not check():
            return False
        self.c._failure_reason = "recording_write_failed"
        self.c._fatal_error = True
        self.c.request_stop("recording_write_failed")
        return True

    def start_epoch(self, local_restart=False):
        """启动期间持续复核页面；最多三轮准备，不消耗运行期恢复次数。"""
        c=self.c
        self.preparation_deadline=None
        audio_failures = 0
        self.video_only = False
        surface_failures = 0
        # 两次音频失败与最多三次页面拒绝独立计数，均在同一轮准备内有界处理。
        for attempt in range(1,6):
            if not self.epoch_ended and self.pipe is not None:
                raise RuntimeError('上一代采集尚未完成收尾')
            self.startup_attempt=attempt
            self.startup_reason=''
            self.epoch_accepted=False
            self.epoch_ended=True
            self.pipe=None
            try:
                self._check_startup_surface('before_capture')
                if not self.check_identity_gate():return False
                self._start_prepared_epoch(local_restart)
                return True
            except StartupSurfaceChanged as exc:
                self.startup_reason=str(exc)
                if self.resuming:
                    raise
                self.end_epoch()
                if c.stop_requested:return False
                if local_restart:
                    raise
                if not self.device_online():
                    self.device_lost();return False
                surface_failures += 1
                if surface_failures >= 3:
                    c._failure_reason='startup_gate_exhausted: '+str(exc)
                    c._fatal_error=True
                    c.request_stop()
                    return False
                if self.startup_reason=='startup_identity_risk_boundary_reset':
                    # 身份已重新确认；旧准备媒体不发布，也不消费运行期恢复额度。
                    continue
                if self.startup_reason=='login_prompt_detected':
                    if c._navigator.dismiss_login_prompt(time.monotonic()+15.0,lambda:c.stop_requested):
                        if c.stop_requested:return False
                        # 原地关掉登录页后仍须重新核验当前房间双标识，严禁沿用弹窗前旧身份。
                        self.identity.invalidate_samples()
                        self.identity.suspect(self.clock(),'startup_login_recheck')
                        continue
                    if c.stop_requested:return False
                landing=c._locate_target_room()
                if c.stop_requested:return False
                if not landing.success:
                    c._exit_code=c._landing_exit_code(landing.reason)
                    c._fatal_error=True
                    c.request_stop()
                    return False
            except (RuntimeError, OSError) as exc:
                if self.stop_on_write_failure():
                    return False
                audio_error = getattr(self.pipe, 'audio_start_error', '')
                if (not self.handoff or self.epoch_accepted or not audio_error or self.video_only
                        or isinstance(exc, InterruptedError) or getattr(self.pipe, 'device_disconnected', False)
                        or c.stop_requested):
                    raise
                self.startup_reason = 'audio_capture_failed'
                self.end_epoch(interrupted=self.startup_reason)
                if c.stop_requested:
                    return False
                if not self.device_online():
                    self.device_lost()
                    return False
                audio_failures += 1
                self.video_only = audio_failures >= 2
                c.emitter.emit(CaptureStartupEvent(action='video_only' if self.video_only else 'retry_audio',
                    phase='audio', attempt=attempt, generation_id=c.current_generation_id,
                    capture_launch_at=getattr(self.pipe,'capture_launch_at',0.0),
                    reason=self.startup_reason, detail=audio_error))
                continue
        return False

    def _probe_startup_surface(self, *, include_video_surface=False):
        detail = ''
        try:
            if include_video_surface:
                observation = self.c._navigator.inspect_live_surface(
                    timeout_sec=STARTUP_SURFACE_TIMEOUT_SEC, include_video_surface=True)
            else:
                observation = self.c._navigator.inspect_live_surface(timeout_sec=STARTUP_SURFACE_TIMEOUT_SEC)
        except Exception as exc:
            observation = {}
            detail = str(exc)
        activity = observation.get('activity', '') or ''
        if 'login' in activity.lower():
            reason = 'login_prompt_detected'
        elif not activity or not observation.get('ui_available'):
            reason = 'surface_probe_unavailable'
        elif 'LivePlayActivity' not in activity:
            reason = 'startup_left_live_page'
        elif observation.get('overlay'):
            reason = 'startup_overlay_detected'
        else:
            reason = ''
        return activity, reason, detail, observation

    def _check_startup_surface(self, phase):
        c = self.c
        max_probes = 2 if phase in STARTUP_SURFACE_RETRY_PHASES else 1
        activity = reason = detail = ''
        observation = {}
        for probe_index in range(1, max_probes + 1):
            if not c._pipeline_wait_tick():
                raise InterruptedError('开录准备期间收到停止请求')
            activity, reason, detail, observation = self._probe_startup_surface(
                include_video_surface=(
                    phase == 'before_recording' and not getattr(c.config, 'audio_only_room', False)
                ))
            if c.stop_requested:
                raise InterruptedError('开录准备期间收到停止请求')
            if reason != 'surface_probe_unavailable' or probe_index >= max_probes:
                break
            log.warning(
                '开录准备页面探针暂不可用，自动复查一次: phase=%s attempt=%s detail=%s',
                phase, self.startup_attempt, detail,
            )
        if not reason:
            self.surface_verified_at = time.time()
            if phase == 'before_recording':
                self._seed_video_layer_baseline(observation, self.clock())
            c.emitter.emit(CaptureStartupEvent(
                action='checked', phase=phase, attempt=self.startup_attempt,
                reason='', focus_activity=activity, detail=detail,
            ))
            return
        if phase == 'capture_starting' and reason == 'surface_probe_unavailable':
            # 启动等待期单次 ADB 抖动不提前杀掉采集，交给下一拍及紧随其后的 before_recording 最终把关。
            c.emitter.emit(CaptureStartupEvent(
                action='probe_unavailable', phase=phase, attempt=self.startup_attempt,
                reason=reason, focus_activity=activity, detail=detail,
            ))
            log.warning(
                '启动等待期间页面探针暂不可用，交由后续门禁复核: phase=%s attempt=%s detail=%s',
                phase, self.startup_attempt, detail,
            )
            return
        c.emitter.emit(CaptureStartupEvent(
            action='rejected', phase=phase, attempt=self.startup_attempt,
            reason=reason, focus_activity=activity, detail=detail,
        ))
        log.warning(
            '开录准备门禁拒绝: phase=%s attempt=%s activity=%s reason=%s detail=%s',
            phase, self.startup_attempt, activity, reason, detail,
        )
        raise StartupSurfaceChanged(reason)

    def _startup_wait_tick(self):
        try:
            if not self.c._pipeline_wait_tick():return False
            if self.clock()>=self.next_startup_probe:
                self._check_startup_surface('capture_starting')
                self.next_startup_probe=self.clock()+.5
            return True
        except BaseException:
            # Pipeline.start 的异常收尾也调用 wait_hook；禁止收尾中重复探针抛错。
            self.pipe.wait_hook=self.c._pipeline_wait_tick
            raise

    def _start_prepared_epoch(self, local_restart=False):
        c=self.c
        if c.stop_requested:raise InterruptedError('停止后禁止启动采集')
        self.epoch+=1
        self.epoch_wall_offset = None
        self.playback_first_frame = None
        self.resume_first_segment = 0
        self.tail_evidence = None
        self.latest_segment_index=0
        self.held_fragment=None
        self.identity_media_highwater=None
        self.epoch_ended=False
        self.quality_marks={}
        self.low_frame_rate=False
        self.frame_rate_ok_since=None
        self.on_live_page=False
        self._health_probe_warned=False
        self.embedded_popup_future = None
        self.embedded_popup_gen = None
        self.embedded_popup_since_wall = 0.0
        self.next_embedded_popup_probe = 0.0
        c.current_generation_id = c.action_dispatcher.advance_generation()
        if hasattr(c._navigator, 'begin_capture'):
            c._navigator.begin_capture(c.current_generation_id)
        self.last_readable_page=None
        self.home_admission = None
        self.surface_admitted = False
        self.probe_failures=0
        self._reset_video_layer_tracking()
        start_index=max(self.ledger,default=0)+1
        self.pipe=self.pipeline_factory(serial=self.serial,output_dir=c.task_output_dir,
            scrcpy_exe=self.scrcpy,adb_exe=self.adb,ffmpeg_exe=self.media_tools.ffmpeg,
            segment_duration_sec=c.config.segment_duration_sec,
            max_size=c.config.capture_max_size,bit_rate=c.config.capture_bit_rate,
            max_fps=c.config.capture_max_fps,
            start_index=start_index,total_duration_sec=self.remaining_duration() or 0)
        if c.config.job_id and isinstance(self.pipe, ContinuousPipeline):
            self.pipe.capture_identity = {
                'job_id': c.config.job_id, 'run_id': c.run_id, 'room_id': c.target_room_id,
                'anchor_uid': c.config.expected_anchor_uid, 'generation': c.current_generation_id,
            }
        c._pipeline=self.pipe
        self.pipe.video_only = getattr(self, 'video_only', False)
        self.pipe.verify_restart = local_restart or self.resuming
        self.pipe.observe_after_admission = self.resuming
        self.pipe.stop_wait_hook = lambda: c.wait_status("正在等待旧采集退出")
        self.next_startup_probe=self.clock()
        self.pipe.wait_hook=self._startup_wait_tick
        self.epoch_start_mono=self.clock()
        self.pipe.start()
        self.pipe.wait_hook=c._pipeline_wait_tick
        self._check_startup_surface('before_recording')
        if not self.check_identity_gate():raise InterruptedError('身份准备门禁未通过')
        if self.identity.status==IdentityStatus.VERIFIED and self.epoch in self.identity_risks:
            raise StartupSurfaceChanged('startup_identity_risk_boundary_reset')
        self.epoch_accepted=True
        self.on_live_page=True
        if getattr(self.pipe, 'capture_identity', None) and self.identity.status == IdentityStatus.VERIFIED:
            with (self.pipe.directory / 'capture.verified').open('x', encoding='ascii') as stream:
                stream.write(str(self.pipe.first_media_observed_at))
                stream.flush()
                os.fsync(stream.fileno())
        c.state_machine.transition_to(WorkerState.RECORDING)
        self.record_capture_start()
        if self.identity.issue_since is not None:self.mark_identity_risk()
        self.identity.next_at=0.0
        self.identity_context()
        self.sync()
        if self.resuming and hasattr(self.pipe, 'observe_restart'):
            self.observing_recovery = True
            try:
                self.pipe.observe_restart(self.pipe.started_at + 25)
            except RecoveryTimeout as exc:
                try:
                    self._check_startup_surface('recovery_progress_stopped')
                except StartupSurfaceChanged as probe:
                    if str(probe) != 'surface_probe_unavailable':
                        probe.progress = exc.progress
                        raise
                    raise exc from None
                raise
            self._check_startup_surface('after_recovery_observation')
            self.observing_recovery = False
            self.sync()
            for index in sorted(self.ledger):
                row = self.ledger[index]
                if row['epoch'] != self.epoch or row['identity_context'].get('room_identity_status') != 'verified':
                    continue
                if row.get('validated'):
                    self.resume_first_segment = index
                    break
                try:
                    if row['path'].stat().st_size and (not row['closed'] or (row['end_pts'] or 0) > (row['start_pts'] or 0)):
                        self.resume_first_segment = index
                        break
                except OSError:
                    continue
        c._watchdog=self.watchdog_factory(pipeline=self.pipe,navigator=c._navigator,
            room_id=c.target_room_id,stall_threshold_sec=c.config.stall_timeout_sec,
            generation_provider=lambda:c.current_generation_id,
            on_post_action=c.action_dispatcher.post_action)
        c._watchdog.start()
        self.last_surface=self.clock()
        self.last_clear_wall=time.time()

    def record_capture_start(self, reason=''):
        self.c.emitter.emit(CaptureSessionEvent(action='started', reason=reason,
            capture_pid=self.pipe._proc.pid if self.pipe._proc else 0,
            muxer_pid=self.pipe._mux.pid if self.pipe._mux else 0,generation_id=self.c.current_generation_id,
            directory=str(self.pipe.directory),
            capture_launch_at=getattr(self.pipe,'capture_launch_at',0.0),
            first_media_observed_at=getattr(self.pipe,'first_media_observed_at',0.0),
            surface_verified_at=self.surface_verified_at))

    def sync(self, ending=False, final=False, interrupted=''):
        if not self.pipe:return
        self.identity_media_position()
        c=self.c
        fragments=self.pipe.fragment_updates(full=ending)
        if getattr(self.pipe, 'manifest_rebuilt', False):
            self.held_fragment = None
        latest=max((f.index for f in fragments),default=self.latest_segment_index)
        latest=self.latest_segment_index=max(self.latest_segment_index,latest)
        if self.held_fragment and (ending or self.held_fragment.index < latest):
            if not any(f.index == self.held_fragment.index for f in fragments):
                fragments.insert(0,self.held_fragment)
            self.held_fragment=None
        if getattr(self.pipe,'timeline_invalid',False):
            self.invalidate_identity_timeline()
        self.observe_wall_clock()
        first_frame = getattr(getattr(self.pipe, 'monitor', None), 'first_video_at', None)
        if self.playback_first_frame is None and first_frame is not None:
            self.playback_first_frame = time.time() - (self.clock() - first_frame)
        for f in fragments:
            start_pts = f.start_pts
            previous = self.ledger.get(f.index-1)
            if start_pts is None:
                if f.index == getattr(self.pipe, 'start_index', None):
                    start_pts = 0.0
                elif previous and previous['epoch'] == self.epoch:
                    start_pts = previous['end_pts']
            playback = (self.playback_first_frame + start_pts if self.playback_first_frame is not None
                and start_pts is not None and math.isfinite(start_pts) and start_pts >= 0
                and self.epoch not in self.identity_invalid_timeline else None)
            if f.index not in self.ledger:
                self.ledger[f.index]={'path':f.path,'terminal':False,'submitted':False,
                    'epoch':self.epoch,'generation':c.current_generation_id,'wall':time.time(),
                    'identity_context':self.identity.context(self.clock()),
                    'start_pts':f.start_pts,'end_pts':f.end_pts,'closed':f.closed}
                # 片内风险单独回标。交接必须带开片当时的快照，不能用后来的观察改写。
                self.ledger[f.index]['opening'] = dict(self.ledger[f.index]['identity_context'])
                if not self.handoff and any(self.overlapping_risks(f.index, self.ledger[f.index])):
                    self.ledger[f.index]['identity_context']['room_identity_status']='unconfirmed'
                c.emitter.emit(SegmentStartedEvent(segment_index=f.index,file_path=str(f.path),playback_started_at=playback,
                    generation_id=c.current_generation_id,
                    target_duration_sec=c.config.segment_duration_sec),context=self.ledger[f.index]['identity_context'])
                if getattr(self.pipe, 'video_only', False):
                    c.emitter.emit(SegmentQualityWarningEvent(segment_index=f.index, flag='audio_unavailable',
                        suspected_start_time=playback or self.ledger[f.index]['wall']))
            row=self.ledger[f.index]
            row['playback_started_at'] = playback
            row['closed']=f.closed
            row['start_pts'],row['end_pts']=start_pts,f.end_pts
            if f.closed and (f.start_pts is None or f.end_pts is None or not math.isfinite(f.start_pts)
                             or not math.isfinite(f.end_pts) or f.start_pts<0 or f.end_pts<f.start_pts):
                self.invalidate_identity_timeline()
            c.current_segment_index=max(c.current_segment_index,f.index)
            c._highest_segment_index=max(c._highest_segment_index,f.index)
            if f.index==latest:c.current_file_path=f.path
        if self.epoch in self.identity_risks:
            self.apply_identity_risks(f.index for f in fragments)
        for f in fragments:
            row=self.ledger[f.index]
            if row['terminal'] or row['submitted']:continue
            candidate = ending and f.index == latest and self.tail_evidence is not None
            if ending and f.index == latest and interrupted:
                disconnected = (getattr(self.pipe, 'stop_details', None) or {}).get('device_disconnected')
                row['interruption_reason'] = ('capture_device_disconnected'
                    if interrupted == 'capture_process_exited' and disconnected else interrupted)
            if ending and (not f.closed or (interrupted and f.index==latest and not candidate)):
                # 保留中断语义，整理验证完成之前不发布路径和终态。
                row['interrupted'] = interrupted or 'fragment_not_closed'
                candidate = False
            if not f.closed and not row.get('interrupted'):continue
            if f.index==latest and not ending:
                self.held_fragment=f
                continue
            if not self.handoff and len(self.pending)>=4:
                raise RuntimeError('segment_validation_backlog')
            row['submitted']=True
            row['final']=bool(final and f.index==latest)
            if candidate:
                row['tail'] = self.tail_evidence.copy()
                if (row['tail']['last_media_at'] is not None and row['tail']['last_media_at'] < row['wall']
                        and f.index != min(i for i, r in self.ledger.items() if r['epoch'] == self.epoch)):
                    row['tail'].update(last_media_at=None, last_media_mono=None)
                self.apply_identity_risks([f.index], unresolved=True)
                if row['tail']['reason'] in TAIL_STALL_REASONS:
                    c.emitter.emit(SegmentQualityWarningEvent(segment_index=f.index, flag='terminal_stall',
                        suspected_start_time=row['tail']['last_media_at'] or 0,
                        generation_id=row['generation'], static_interval=row['tail'].get('static_interval')))
            if self.handoff:
                self.apply_identity_risks([f.index], unresolved=True)
                source, error = None, None
                try:
                    source = media_file_identity(f.path)
                except OSError as exc:
                    error = getattr(exc, 'winerror', None) or exc.errno
                c.emitter.emit(SegmentHandedOffEvent(
                    segment_index=f.index, file_path=str(f.path), generation_id=row['generation'],
                    playback_started_at=row.get('playback_started_at'), start_identity=row['opening'],
                    source_identity=source, source_error=error, closed=bool(f.closed), is_final=row['final'],
                    interruption_reason=row.get('interruption_reason') or row.get('interrupted', ''),
                    tail=row.get('tail')), context=self.identity.context(self.clock()))
                row.update(terminal=True, handed_off=True)
                continue
            target=f.path if (c.config.job_id or row.get('interrupted')) else c.task_output_dir/f'{c.target_room_id}_{c.run_id}_{f.index:06d}.mp4'
            self.pending[f.index]=self.pool.submit(finalize_segment,f.path,target,
                ffprobe_exe=self.media_tools.ffprobe,
                fragmented=True, salvage=not f.closed)
        self.collect()

    def abort(self,index,reason,decoded_file=None):
        row=self.ledger[index]
        if row['terminal']:return
        self.apply_identity_risks([index], unresolved=True)
        self.c.emitter.emit(SegmentAbortedEvent(segment_index=index,file_path=str(row['path']),reason=reason,
            interruption_reason=row.get('interruption_reason') or row.get('interrupted') or reason,
            playback_started_at=row.get('playback_started_at'), generation_id=row.get('generation'), decoded_file=decoded_file),
                            context=row.get('identity_context'))
        row['terminal']=True
        self.c._had_segment_errors=True
        self.c._last_segment_failed=True
        self.last_error=reason

    def collect(self):
        # 结果按序发射；异步校验的是不可变旧片身份，不因新代际而丢弃。
        for index in sorted(self.pending):
            future=self.pending[index]
            if not future.done():break
            self.pending.pop(index)
            row=self.ledger[index]
            try:
                ok,path,result=future.result()
                if not ok:raise RuntimeError(result.reject_reason)
            except Exception as exc:
                self.abort(index,'validation_failed: '+str(exc))
            else:
                fields = dict(segment_index=index, file_path=str(path), duration_sec=result.duration,
                              file_size_mb=result.size_mb, playback_started_at=row.get('playback_started_at'))
                if row.get('interrupted'):
                    self.abort(index,row['interrupted'],result.decoded_file)
                    self.c.emitter.emit(SegmentMeasuredEvent(segment_index=index, file_path=str(path),
                        duration_sec=result.duration, file_size_mb=result.size_mb, generation_id=row['generation'],
                        decoded_file=result.decoded_file), context=row['identity_context'])
                    continue
                if 'tail' in row:
                    event = TailCandidateEvent(**fields, **row['tail'], generation_id=row['generation'],
                        interruption_reason=row.get('interruption_reason') or row['tail']['reason'],
                        decoded_file=result.decoded_file)
                else:
                    event = SegmentFinishedEvent(**fields, is_final=row.get('final', False),
                                                 generation_id=row.get('generation'), decoded_file=result.decoded_file)
                self.c.emitter.emit(event, context=row.get('identity_context'))
                row.update(terminal=True,validated=True,path=path)
                self.c._last_segment_failed=False

    def end_epoch(self, final=False, interrupted=''):
        c=self.c
        stop_started=self.clock()
        stop_decided_at=time.time()
        if c._watchdog:c._watchdog.stop()
        if not self.pipe or self.epoch_ended:return
        if c.config.session_key and (interrupted in TAIL_STALL_REASONS or
                (self.resuming and self.epoch_accepted and interrupted) or
                (final and self.observing_recovery and self.freeze_detected_at is not None)):
            if self.tail_evidence is None:
                self.tail_evidence = self.media_evidence(interrupted or 'recovered_tail')
            if interrupted:
                self.tail_evidence['recovery_attempt_failed'] = self.resuming
                if interrupted in TAIL_STALL_REASONS:
                    self.freeze_detected_at = self.tail_evidence['detected_at']
            else:
                self.tail_evidence['detected_at'] = self.freeze_detected_at
        self.observing_recovery = False
        self.pipe.wait_hook=c._pipeline_wait_tick
        if c.config.session_key:
            c.wait_status("正在等待旧采集退出")
        ok=self.pipe.stop(timeout_sec=max(.001,8-(self.clock()-stop_started)))
        if self.handoff and self.tail_evidence and 'frozen_frame_seq' in self.tail_evidence:
            monitor = getattr(self.pipe, 'monitor', None)
            if monitor and ok:
                self.tail_evidence['closed_frame_seq'] = monitor.view().frame_seq
        if c._wait_reason == "正在等待旧采集退出":
            c.wait_status("")
        if (self.handoff and interrupted == 'audio_capture_failed' and not self.epoch_accepted
                and not self.pipe.is_recording()
                and any(p.stat().st_size for p in self.pipe.directory.glob('part_*.mp4'))):
            # 音频启动失败前可能已落盘。按实际片号交接，缺乏可靠身份时保留待核对。
            self.epoch_accepted = True
            if (self.identity.stale(self.clock()) or self.epoch in self.identity_risks
                    or getattr(getattr(self.pipe, 'monitor', None), 'first_video_at', None) is None):
                self.identity.suspect(self.clock(), 'startup_unconfirmed')
            self.record_capture_start(interrupted)
        if not self.epoch_accepted:
            self.epoch_ended=True
            monitor = getattr(self.pipe, 'monitor', None)
            media_state = 'unknown'
            if getattr(monitor, 'first_video_at', None) is not None:
                media_state = 'present'
            elif not any(p.stat().st_size for p in self.pipe.directory.glob('part_*.mp4')):
                media_state = 'empty'
            c.emitter.emit(CaptureStartupEvent(action='discarded',phase='cleanup',attempt=self.startup_attempt,
                generation_id=c.current_generation_id, media_state=media_state,
                reason=self.startup_reason or interrupted or c._failure_reason or ('cancelled' if c.stop_requested else 'startup_failed'),
                directory=str(self.pipe.directory),
                capture_launch_at=getattr(self.pipe,'capture_launch_at',0.0),
                first_media_observed_at=getattr(self.pipe,'first_media_observed_at',0.0)),
                context={'room_identity_status':'unconfirmed'} if self.resuming or self.epoch in self.identity_risks else None)
            if not ok and self.pipe.is_recording():
                raise RuntimeError('准备阶段采集收尾失败: '+self.pipe.failure_details())
            return
        self.media_done+=self.pipe.media_time() or 0.0
        reason=interrupted or ('' if ok else 'capture_or_muxer_exit_failed')
        if self.handoff and self.pipe.is_recording():
            raise RuntimeError('采集尚未停止，禁止交接尾片')
        self.sync(ending=True,final=final and not reason,interrupted=reason)
        c.emitter.emit(CaptureSessionEvent(action='stopped',capture_pid=self.pipe._proc.pid if self.pipe._proc else 0,
            muxer_pid=self.pipe._mux.pid if self.pipe._mux else 0,
            generation_id=c.current_generation_id,reason=reason,stop_decided_at=stop_decided_at,
            directory=str(self.pipe.directory),
            capture_stopped_at=getattr(self.pipe,'capture_stopped_at',time.time()),
            stop_details=getattr(self.pipe,'stop_details',None),
            stop_latency_sec=max(0,getattr(self.pipe,'capture_stopped_mono',self.clock())-stop_started)))
        self.epoch_ended=True
        if reason:self.last_error=reason
        if self.pipe.is_recording():raise RuntimeError('采集尚未停止，禁止启动下一代际')

    def media_evidence(self, reason):
        monitor = getattr(self.pipe, 'monitor', None)
        now = time.time()
        if reason == 'player_video_stalled' and self.video_layers_advanced_mono is not None:
            return dict(
                reason=reason,
                detected_at=now,
                last_media_mono=self.video_layers_advanced_mono,
                last_media_at=self.video_layers_advanced_wall,
            )
        last = getattr(monitor, 'last_frame_at', None)
        if reason == 'file_progress_stalled':
            mux = getattr(self.pipe, 'last_mux_advance', None)
            last = min(last, mux) if last is not None and mux is not None else None
        age = self.clock() - last if last is not None else None
        return dict(reason=reason, detected_at=now, last_media_mono=last,
                    last_media_at=now-age if age is not None and age >= 0 else None)

    def recover(self,reason,relocate,*,stall=None,stall_details=None):
        c=self.c
        if c.stop_requested:return False
        check_home = self.last_readable_page == 'home' and reason in (
            'runtime_left_live_page', 'runtime_identity_unavailable')
        home_confirmed = reason == 'runtime_left_live_page' and self.surface_admitted
        managed = bool(c.config.session_key)
        if self.identity.conflict_since is not None or self.identity.recovery_reason(self.clock()):
            relocate=True
            self.mark_identity_risk(self.identity.status == IdentityStatus.MISMATCH)
            if not managed:
                reason=self.identity.recovery_reason(self.clock()) or 'runtime_identity_conflict_unresolved'
        self.invalidate_identity_probe()
        if reason.startswith('runtime_identity'):
            log.error('身份核对触发录制恢复 reason=%s', reason)
            self.mark_identity_risk(reason=='runtime_identity_mismatch')
        # 身份到期先停止采集，不能被 ADB 在线查询延长；其他恢复保留离线优先判定。
        online_checked=not reason.startswith('runtime_identity')
        if not managed and online_checked and not self.device_online():
            self.device_lost();return False
        if not c.config.session_key and not c._consume_recovery_budget():
            return False
        decided_at=time.time()
        c.state_machine.transition_to(WorkerState.RECOVERING)
        if stall_details:
            log.warning('采集停滞 generation=%s level=%s trigger=%s recheck=%s probe=%s',
                        c.current_generation_id, stall["action_level"], *stall_details)
        action='relocate_target' if relocate else 'restart_capture'
        player_stall = reason == 'player_video_stalled'
        force_stop_first = False
        if player_stall:
            now_mono = self.clock()
            force_stop_first = (
                self.last_player_stall_mono is not None
                and now_mono - self.last_player_stall_mono <= PLAYER_STALL_FORCE_STOP_WINDOW_SEC
            )
            self.last_player_stall_mono = now_mono
        if managed:
            self.freeze_detected_at = None
            evidence = self.media_evidence(reason)
            if reason in TAIL_STALL_REASONS:
                if self.handoff and reason == 'video_frozen' and stall_details:
                    snap = self.watchdog_snapshot()
                    if (snap and snap.static_interval and snap.frozen_frame_seq is not None
                            and snap.frozen_frame_seq == stall_details[1].frame_seq):
                        evidence.update(static_interval=snap.static_interval, frozen_frame_seq=snap.frozen_frame_seq)
                self.tail_evidence = evidence
            last = evidence['last_media_at']
        c.emitter.emit(StallDetectedEvent(action=action, reason=reason,
            generation_id=c.current_generation_id, **(stall or {})))
        interrupted_epoch = self.epoch
        self.end_epoch(interrupted=reason)
        c.emitter.emit(RoomIdentityCheckEvent(action='capture_stopped',reason=reason,
            generation_id=c.current_generation_id,sample_started_at=decided_at,
            duration_sec=max(0,time.time()-decided_at),stop_decided_at=decided_at,
            capture_stopped_at=getattr(self.pipe,'capture_stopped_at',time.time())))
        if c.stop_requested:return False
        remaining=self.remaining_duration()
        if remaining is not None and remaining<1:
            self.limit_reached=True
            return False
        if managed:
            if check_home:
                self.identity_checkpoint = None
                relocate = self._wait_for_home_reentry(home_confirmed)
            restored = self.resume_recording(
                relocate, interrupted_epoch,
                force_reset=player_stall, force_stop_first=force_stop_first,
            )
            if restored:
                first = getattr(self.pipe, 'first_media_observed_at', None)
                gap = first - (last or decided_at) if first else None
                interrupted = self.interrupted_candidates(interrupted_epoch)
                c.emitter.emit(StallHealedEvent(action='capture_recovered', gap_sec=gap, gap_estimated=last is None,
                    generation_id=c.current_generation_id, first_segment_index=self.resume_first_segment,
                    interrupted_indices=interrupted))
            return restored
        if not online_checked and not self.device_online():
            self.device_lost();return False
        local_restart = reason in ("file_progress_stalled", "video_frozen", "static_capture_mismatch") and not relocate
        if local_restart:
            try:
                if not self.start_epoch(local_restart=True):return False
            except InterruptedError:
                return False
            except (TimeoutError, RuntimeError) as exc:
                log.warning("原地恢复未成功，收尾后重新进房：%s", exc)
                self.end_epoch(interrupted=str(exc))
                if c.stop_requested:return False
                relocate = True
                action = 'relocate_target'
        if c.stop_requested:return False
        if relocate:
            self.identity_checkpoint=None
            if force_stop_first:
                c.force_stop_douyin(reason="短时重复播放器停播冷启")
            if c.stop_requested:return False
            landing=c._locate_target_room(force_reset=player_stall)
            if c.stop_requested:return False
            if not landing.success:
                if not self.device_online():
                    self.device_lost();return False
                c._exit_code=c._landing_exit_code(landing.reason)
                c._failure_reason=landing.reason;c._fatal_error=True;c.request_stop();return False
        if not local_restart or relocate:
            try:
                if not self.start_epoch():return False
            except InterruptedError:
                return False
            except Exception as exc:
                log.exception('重建采集失败')
                if not self.device_online():
                    self.device_lost();return False
                c._failure_reason='capture_restart_failed: '+str(exc);c._fatal_error=True;c.request_stop()
                return False
        c._failure_reason=''
        c.emitter.emit(StallHealedEvent(action=action))
        c.emitter.emit(RoomIdentityCheckEvent(action='capture_recovered',reason=reason,
            generation_id=c.current_generation_id,recovered_at=time.time()))
        return True

    def _wait_for_home_reentry(self, home_confirmed):
        """旧采集已退出。按原任务核对本场直播，等待期间页面可能已由用户切回。"""
        c = self.c
        if home_confirmed and self.clock() - self.last_surface < HOME_RECHECK_INTERVAL:
            return True
        previous_page = None
        page_none_since = None
        while not c.stop_requested:
            reboots_before = getattr(c, '_instance_reboot_count', 0)
            serial = c._wait_for_admission(c._device_manager, self.adb, on_poll=self.collect)
            if c.stop_requested:
                break
            rebooted = getattr(c, '_instance_reboot_count', 0) != reboots_before
            if serial != self.serial or rebooted:
                c._bind_device(serial, self.adb)
                self.serial = serial
                previous_page = None
                page_none_since = None
                if rebooted:
                    self.identity.suspect(self.clock(), 'startup_identity_recheck')
                    return True
            try:
                page = recording_page(c._navigator.inspect_live_surface())
            except Exception:
                page = None
            if c.stop_requested:
                break
            if page == 'live':
                self.identity.suspect(self.clock(), 'startup_identity_recheck')
                return False
            if page is not None and page == previous_page:
                return True
            if page is None:
                now = self.clock()
                if page_none_since is None:
                    page_none_since = now
                elif now - page_none_since >= HOME_REENTRY_OBSTRUCTED_SEC:
                    log.warning(
                        '退回首页复查前台窗口连续 %.1f 秒无法识别，直接转入定位清障重进',
                        now - page_none_since,
                    )
                    return True
            else:
                page_none_since = None
            previous_page = page
            if page == 'home':
                interval = HOME_RECHECK_INTERVAL
            elif page is None and page_none_since is not None:
                remaining = HOME_REENTRY_OBSTRUCTED_SEC - (self.clock() - page_none_since)
                interval = min(SURFACE_INTERVAL, max(1.0, remaining))
            else:
                interval = SURFACE_INTERVAL
            until = self.clock() + interval
            while not c.stop_requested and self.clock() < until:
                c.wait_status("等待确认抖音前台窗口")
                self.collect()
                self.sleep(min(.25, max(0, until - self.clock())))
        raise InterruptedError("退房复查已停止")

    def interrupted_candidates(self, since):
        return tuple(i for i, row in self.ledger.items() if row['epoch'] >= since and 'tail' in row)

    def _prepare_resume(self, relocate, *, force_stop_app=False, force_reset=False, force_stop_reason=''):
        c = self.c
        reboots_before = getattr(c, '_instance_reboot_count', 0)
        serial = c._wait_for_admission(c._device_manager, self.adb, on_poll=self.collect)
        rebooted = getattr(c, '_instance_reboot_count', 0) != reboots_before
        if serial != self.serial or rebooted:
            c._bind_device(serial, self.adb)
            self.serial = serial
        if rebooted:
            relocate = True
            force_reset = True
        if c.stop_requested:
            return False
        self.identity.suspect(self.clock(), 'startup_identity_recheck')
        if relocate:
            if force_stop_app and not rebooted:
                c.force_stop_douyin(reason=force_stop_reason or "连续恢复失败重进房")
            if c.stop_requested:
                return False
            landing = c._locate_target_room(force_reset=force_reset)
            if not landing.success:
                if not c.stop_requested and self.device_online():
                    c._exit_code = c._landing_exit_code(landing.reason)
                    c._fatal_error = True
                    c.request_stop(landing.reason)
                return False
        return not c.stop_requested

    def resume_recording(self, relocate, interrupted_epoch, *, force_reset=False, force_stop_first=False):
        """只有 Worker 主线程可以消耗本轮放行并开采集。实例锁跨等待和观察期持有。"""
        c = self.c
        self.resuming = True
        consecutive_failures = 0
        post_reboot_failures = 0
        pending_force_stop = force_stop_first
        try:
            while not c.stop_requested:
                remaining = self.remaining_duration()
                if remaining is not None and remaining < 1:
                    self.limit_reached = True
                    return False
                stop_now = pending_force_stop or consecutive_failures >= RESUME_FORCE_STOP_FAILURES
                stop_reason = ("短时重复播放器停播冷启" if pending_force_stop
                               else "连续恢复失败重进房")
                pending_force_stop = False
                reboots_before = getattr(c, '_instance_reboot_count', 0)
                if not self._prepare_resume(
                    relocate,
                    force_stop_app=stop_now,
                    force_reset=force_reset,
                    force_stop_reason=stop_reason,
                ):
                    continue
                if getattr(c, '_instance_reboot_count', 0) != reboots_before:
                    consecutive_failures = 0
                    post_reboot_failures = 0
                    relocate = True
                try:
                    if not self.start_epoch(local_restart=not relocate):
                        return False
                except RecordingDeviceLost:
                    c.emitter.emit(RecoveryAttemptFailedEvent(reason='device_offline',
                        interrupted_indices=self.interrupted_candidates(interrupted_epoch),
                        generation_id=c.current_generation_id if self.pipe else 0))
                    self.end_epoch(interrupted='device_offline')
                    if getattr(c, '_in_place_rebooted', False):
                        post_reboot_failures += 1
                        if post_reboot_failures >= POST_REBOOT_RESUME_FAILURES:
                            c._exit_code = EXIT_DEVICE_UNAVAILABLE
                            c._failure_reason = 'device_offline'
                            c._fatal_error = True
                            c.request_stop('device_offline')
                            return False
                    continue
                except (RuntimeError, TimeoutError) as exc:
                    reason = exc.reason if isinstance(exc, RecoveryTimeout) else str(exc) or 'capture_restart_failed'
                    c.emitter.emit(RecoveryAttemptFailedEvent(reason=reason,
                        progress=getattr(exc, 'progress', None),
                        interrupted_indices=self.interrupted_candidates(interrupted_epoch),
                        generation_id=c.current_generation_id if self.pipe else 0))
                    self.end_epoch(interrupted=reason)
                    if c.stop_requested:
                        return False
                    relocate = True
                    if getattr(c, '_in_place_rebooted', False):
                        post_reboot_failures += 1
                        if post_reboot_failures >= POST_REBOOT_RESUME_FAILURES:
                            log.error('原地重启实例后仍连续 %d 次起流失败，退出交由调度冷却切机：%s',
                                      post_reboot_failures, exc)
                            c._exit_code = 30
                            c._failure_reason = 'recovery_failed_after_instance_reboot'
                            c._fatal_error = True
                            c.request_stop('recovery_failed_after_instance_reboot')
                            return False
                    else:
                        consecutive_failures += 1
                        if (consecutive_failures >= RESUME_INSTANCE_REBOOT_FAILURES
                                and callable(getattr(c, 'reboot_instance_in_place', None))):
                            if not c.reboot_instance_in_place(c._device_manager, 'consecutive_recovery_failures'):
                                if not c.stop_requested:
                                    c._exit_code = EXIT_DEVICE_UNAVAILABLE
                                    c._failure_reason = 'instance_reboot_failed'
                                    c._fatal_error = True
                                    c.request_stop('instance_reboot_failed')
                                return False
                            consecutive_failures = 0
                            post_reboot_failures = 0
                            force_reset = True
                            continue
                    log.warning('本轮恢复未成功，重新核对后进房：%s', exc)
                    continue
                c._failure_reason = ''
                return True
            return False
        finally:
            self.resuming = False

    def check_stream_quality(self):
        """录像流分析的事件与切片质量标记；同一次持续异常对每个切片只标一次。"""
        monitor=getattr(self.pipe,'monitor',None)
        if monitor is None:return
        c=self.c
        for item in monitor.drain_events():
            c.emitter.emit(StreamMonitorEvent(generation_id=c.current_generation_id,**item))
        fps=monitor.fps(60)
        if fps is not None:
            now=monitor.clock()
            if fps<12:
                self.low_frame_rate=True
                self.frame_rate_ok_since=None
            elif self.low_frame_rate:
                # 帧率常在 12 上下波动；恢复须持续满一个统计窗口，否则每次越线都会重新标记。
                if self.frame_rate_ok_since is None:self.frame_rate_ok_since=now
                elif now-self.frame_rate_ok_since>=60:
                    self.low_frame_rate=False
                    self.frame_rate_ok_since=None
        latest=self.latest_segment_index
        if not latest:return
        snap = self.watchdog_snapshot()
        static = snap.picture_static_sec if snap else 0.0
        for flag,active,lookback in (('visual_check_unavailable',monitor.unavailable,0),
                                     ('low_frame_rate',self.low_frame_rate,60),
                                     ('static_picture',static>=STATIC_MARK_SEC,static)):
            if not active:
                self.quality_marks.pop(flag,None)
                continue
            interval = getattr(snap, 'static_interval', None) if flag == 'static_picture' else None
            if self.quality_marks.get(flag, {}).get('interval') != interval:
                self.quality_marks.pop(flag, None)
            delay = max(0.0, self.clock() - snap.sampled_at) if interval else 0.0
            episode = self.quality_marks.setdefault(flag, dict(since=time.time() - lookback - delay,
                                                               marked=set(), interval=interval))
            if latest not in episode['marked']:
                continued = latest - 1 in episode['marked']
                episode['marked'].add(latest)
                c.emitter.emit(SegmentQualityWarningEvent(segment_index=latest,flag=flag,
                    suspected_start_time=episode['since'], continued=continued,
                    generation_id=c.current_generation_id, static_interval=interval))

    def watchdog_snapshot(self):
        c=self.c
        dog=getattr(c,'_watchdog',None)
        snap=dog.snapshot() if dog else None
        if snap is None or snap.generation_id!=c.current_generation_id:return None
        return snap

    def picture_static_sec(self):
        snap=self.watchdog_snapshot()
        return snap.picture_static_sec if snap else 0.0

    def check_static_picture(self):
        """持续静止时比对三次只读截图，录像仍静止才处理。"""
        snap=self.watchdog_snapshot()
        if snap is None:return
        now = self.clock()
        eligible = (snap.picture_static_sec >= STATIC_RELOCATE_SEC and self.on_live_page
                    and self.probe_failures == 0)
        if self.static_future is not None and self.static_future.done():
            try:
                sample = self.static_future.result()
            except Exception:
                sample = None
            self.static_future = None
            if eligible and self.static_generation == self.epoch and sample is not None:
                self.static_samples.append(sample)
                if len(self.static_samples) == 3:
                    import numpy as np
                    moving = all(np.abs(b-a).mean() > 4 for a,b in zip(self.static_samples,self.static_samples[1:]))
                    self.static_samples.clear()
                    self.next_static_probe = now + STATIC_RELOCATE_SEC
                    if moving:
                        log.warning("画面静止复查：连续三次截图中主体区域两次变化，录像静止 %.1f 秒", snap.picture_static_sec)
                        self.recover('static_capture_mismatch',False)
                    return
            else:
                self.static_samples.clear()
                self.next_static_probe = now + STATIC_RELOCATE_SEC
        if not eligible:
            self.static_samples.clear()
        elif self.static_future is None and now >= self.next_static_probe:
            self.next_static_probe = now + 2
            self.static_generation = self.epoch
            self.static_future = self.probes.submit(self.c._navigator.capture_subject_sample)

    def _emit_overlay_warnings(self, overlay_kind, since_wall, *, min_index=None, exclude=()):
        """为本代受遮挡影响的切片发射温和质量标记，返回本次新标记的片号列表。"""
        marked = []
        for idx, row in self.ledger.items():
            if row['epoch'] != self.epoch or idx in exclude:
                continue
            if min_index is not None:
                if idx < min_index:
                    continue
            elif row['terminal'] and row['wall'] < since_wall:
                continue
            self.c.emitter.emit(SegmentQualityWarningEvent(
                segment_index=idx, flag='overlay_' + overlay_kind, suspected_start_time=since_wall,
            ))
            marked.append(idx)
        return marked

    def check_embedded_popup(self):
        """复用免费灰度小图居中白底静止信号，带长冷却尽力消解内嵌白底弹窗；未命中零副作用。"""
        c = self.c
        if c.stop_requested:
            return
        now = self.clock()
        if self.embedded_popup_future is not None and self.embedded_popup_future.done():
            try:
                dismissed = bool(self.embedded_popup_future.result())
            except Exception:
                dismissed = False
            self.embedded_popup_future = None
            if self.embedded_popup_gen != c.current_generation_id or c.stop_requested:
                return
            if dismissed:
                self.sync()
                since_wall = self.embedded_popup_since_wall or self.last_clear_wall
                self._emit_overlay_warnings('embedded_popup', since_wall)
                c.emitter.emit(OverlayRecoveryEvent(
                    action='closed', overlay_kind='embedded_popup', success=True,
                    suspected_start_time=since_wall,
                ))
                self.invalidate_identity_probe()
                self.identity.next_at = min(self.identity.next_at, now)
                self.last_clear_wall = time.time()
            return
        if (self.embedded_popup_future is not None or self.surface_future is not None
                or self.static_future is not None or self.identity_future is not None
                or not self.on_live_page or self.probe_failures > 0):
            return
        if now < self.next_embedded_popup_probe:
            return
        snap = self.watchdog_snapshot()
        card_static = getattr(snap, 'embedded_card_static_sec', 0.0) if snap is not None else 0.0
        if card_static < EMBEDDED_POPUP_STATIC_SEC:
            return
        self.next_embedded_popup_probe = now + EMBEDDED_POPUP_COOLDOWN_SEC
        self.embedded_popup_gen = c.current_generation_id
        self.embedded_popup_since_wall = time.time() - card_static
        gen = c.current_generation_id
        deadline = time.monotonic() + EMBEDDED_POPUP_TIMEOUT_SEC
        self.embedded_popup_future = self.probes.submit(
            c._navigator.dismiss_embedded_popup, deadline,
            lambda: c.stop_requested or c.current_generation_id != gen,
        )

    def _recover_overlay_in_place(self, *, overlay_kind, dismiss_fn, fail_reason):
        """不停录原地关闭独立遮挡窗口或独立登录页；成功则无缝续录并促发身份复核，失败再回退重进房。"""
        c = self.c
        self._reset_video_layer_tracking()
        self.invalidate_identity_probe()
        self.sync()
        affected = self._emit_overlay_warnings(overlay_kind, self.last_clear_wall)
        c.emitter.emit(OverlayRecoveryEvent(
            action='detected', overlay_kind=overlay_kind, suspected_start_time=self.last_clear_wall,
        ))
        c.state_machine.transition_to(WorkerState.RECOVERING)
        if c._watchdog:
            c._watchdog.stop()
        # 遮挡或登录提示关闭不停止采集；持续保留原始媒体，风险区间通过质量标记说明。
        now_clock = self.clock()
        recovery_deadline = min(now_clock + 30.0, self.identity.deadline())
        def interrupted():
            return c.stop_requested or self.clock() >= self.identity.deadline()
        ok = dismiss_fn(min(recovery_deadline, now_clock + 18.0), interrupted)
        if ok and not c.stop_requested:
            # 上一步已确认遮挡或登录页消失，画面检查不再重复遮挡检查。
            ok = c._navigator.wait_live_picture(recovery_deadline, interrupted, check_overlay=False)
        self.sync()
        # 确认关闭期间采集仍在轮转；新发现的片段也必须保守标记，不能只标检测时那一片。
        if affected:
            self._emit_overlay_warnings(
                overlay_kind, self.last_clear_wall, min_index=min(affected), exclude=affected,
            )
        c.emitter.emit(OverlayRecoveryEvent(
            action='closed' if ok else 'failed', overlay_kind=overlay_kind, success=ok,
            suspected_start_time=self.last_clear_wall,
        ))
        if not c.stop_requested:
            reason = self.identity.recovery_reason(self.clock())
            if reason:
                self.identity.suspect(self.clock(), reason)
                self.mark_identity_risk()
                self.identity_context()
                self.recover(reason, True)
            elif ok:
                self.on_live_page = True
                self.last_readable_page = 'live'
                self.probe_failures = 0
                self.identity.next_at = min(self.identity.next_at, self.clock())
                c.state_machine.transition_to(WorkerState.RECORDING)
                c._watchdog = self.watchdog_factory(
                    pipeline=self.pipe, navigator=c._navigator, room_id=c.target_room_id,
                    stall_threshold_sec=c.config.stall_timeout_sec,
                    generation_provider=lambda: c.current_generation_id,
                    on_post_action=c.action_dispatcher.post_action,
                )
                c._watchdog.start()
                self.last_clear_wall = time.time()
            else:
                self.recover(fail_reason, True)

    def heartbeat_fps(self):
        monitor=getattr(self.pipe,'monitor',None)
        fps=monitor.fps(10) if monitor else None
        return round(fps,1) if fps is not None else None

    def poll_surface(self):
        c=self.c
        if c.stop_requested:return
        now=self.clock()
        if self.surface_future is not None and self.surface_future.done():
            try:observation=self.surface_future.result()
            except Exception:observation={'activity':'','ui_available':False}
            self.surface_future=None
            if self.surface_gen!=c.current_generation_id:return
            page = recording_page(observation)
            act = str(observation.get('activity') or '')
            if 'login' in act.lower():
                self._reset_video_layer_tracking()
                self.home_admission = None
                self.on_live_page = False
                self.probe_failures = 0
                self.last_surface = now
                self._recover_overlay_in_place(
                    overlay_kind='login_prompt',
                    dismiss_fn=c._navigator.dismiss_login_prompt,
                    fail_reason='login_prompt_detected',
                )
                return
            else:
                if page != 'home':
                    self.home_admission = None
                if page is None:
                    # 失读只影响窗口提示；媒体停滞和身份失证由各自的检查处理。
                    self._reset_video_layer_tracking()
                    self.probe_failures+=1
                elif page != 'live':
                    self._reset_video_layer_tracking()
                    # 独立 Worker 没有调度器核对在播场次，沿用普通非直播页的复查。
                    if page == 'home' and not c.config.session_key:
                        page = 'other'
                    consecutive = self.last_readable_page == page and self.probe_failures == 0
                    self.last_readable_page = page
                    self.on_live_page=False
                    self.probe_failures=0
                    if consecutive:
                        if page != 'home' or self.surface_admitted:
                            self.recover('runtime_left_live_page',True)
                            return
                        if self.home_admission is None:
                            # 在播回执到达之前正常录制、核验、响应下播和保存尾片。
                            self.home_admission = c.request_live_admission()
                    elif page == 'home':
                        # 从第一次明确读到首页起算，ADB 查询本身也可能耗时。
                        self.last_surface = now
                else:
                    self.on_live_page=True
                    self.last_readable_page = 'live'
                    self.probe_failures=0
                    kind=observation.get('overlay')
                    if kind:
                        self._recover_overlay_in_place(
                            overlay_kind=kind,
                            dismiss_fn=lambda dl, stop: c._navigator.dismiss_live_overlay(
                                dl, stop, require_observed_clear=True,
                            ),
                            fail_reason='overlay_not_recovered',
                        )
                    elif observation.get('ui_available'):
                        self.last_clear_wall=observation.get('observed_at',time.time())
                        if self._observe_video_layers(observation, now):
                            diag_text = ''
                            capture_diag = getattr(c._navigator, 'capture_player_stall_diagnostics', None)
                            if callable(capture_diag):
                                try:
                                    diag_text = capture_diag(timeout_sec=PLAYER_STALL_DIAG_TIMEOUT_SEC) or ''
                                except Exception as exc:
                                    log.debug('播放器停播黑匣子采集失败: %s', exc)
                            stall_sec = (
                                max(0.0, now - self.video_layers_advanced_mono)
                                if self.video_layers_advanced_mono is not None else 0.0
                            )
                            log.warning(
                                '播放器视频层停播 代次=%s 图层=%s 停滞秒=%.1f 黑匣子=%s',
                                c.current_generation_id, self.video_layers_baseline, stall_sec, diag_text or '无',
                            )
                            self.recover('player_video_stalled', True,
                                         stall={'stall_duration_sec': round(stall_sec, 3)})
                            return
        if c.stop_requested or self.surface_future is not None:
            return
        self.surface_admitted = bool(self.home_admission and c.take_live_admission(self.home_admission))
        if c.stop_requested:
            return
        fast_check = (self.last_readable_page == 'home' and not self.probe_failures) and not self.home_admission
        if fast_check:
            interval = HOME_RECHECK_INTERVAL
        elif self.video_stall_suspected_since is not None:
            interval = PLAYER_STALL_RECHECK_INTERVAL
        else:
            interval = SURFACE_INTERVAL
        if self.surface_admitted or (now-self.last_surface>=interval and self.identity_future is None and self.embedded_popup_future is None):
            if self.surface_admitted:
                self.home_admission = None
            self.last_surface=now;self.surface_gen=c.current_generation_id
            self.surface_future=self.probes.submit(
                c._navigator.inspect_live_surface,
                include_video_surface=not getattr(c.config, 'audio_only_room', False),
            )

    def run(self):
        c=self.c
        try:
            if not self.start_epoch():return 0 if c.stop_requested and not c._fatal_error else (c._exit_code or 30)
            self.started=self.clock()
            while not c.stop_requested and not self.limit_reached:
                try:
                    self.record_loop()
                    break
                except RecordingDeviceLost:
                    if not self.recover('device_offline', False):
                        break
        finally:
            self.poll_identity(stopping=True)
            self.close()
        if c._exit_code:
            return c._exit_code
        if c._fatal_error or c._last_segment_failed or not self.ledger:
            c._failure_reason=c._failure_reason or self.last_error or 'no_recorded_segment'
            return 30
        return 0

    def handle_media_action(self, action):
        c = self.c
        dog = c._watchdog
        if not dog or dog.pipeline is not self.pipe or action.generation_id != c.current_generation_id:
            return False
        details = getattr(self.pipe, 'progress_details', None)
        probe = details() if details else None
        sample = dog.recheck(action, self.clock())
        if sample is None:
            observing = action.reason == 'file_progress_stalled' and action.action_type == ActionType.IN_PLACE_HEAL
            log.info('采集%s generation=%s level=%s trigger=%s probe=%s',
                     '观察' if observing else '撤销过期告警', action.generation_id, action.action_type.value,
                     action.progress, probe)
            return False
        byte, media = sample.byte_stall_sec, sample.media_stall_sec
        if action.reason == 'video_frozen':
            duration = sample.frozen_sec
        else:
            duration = min(byte, media) if min(byte, media) >= dog.segment_recycle_threshold_sec else max(byte, media)
        stall = dict(stall_duration_sec=duration, action_level=action.action_type.value,
                     byte_stall_sec=byte, media_stall_sec=media)
        self.recover(action.reason, self.identity.status != IdentityStatus.VERIFIED or not self.on_live_page,
                     stall=stall, stall_details=(action.progress, sample, probe))
        return True

    def record_loop(self):
        c = self.c
        while not c.stop_requested and not self.limit_reached:
            self.sync()
            if self.pipe.reached_total_duration():
                # 封装器已按总时长在录像时间轴上截止并封好最后一片。
                self.limit_reached=True
                self.poll_identity(stopping=True)
                break
            # 先接收已经完成的身份证据，再仲裁采集故障，避免重启抹掉冲突。
            if self.poll_identity():continue
            if not self.pipe.is_recording():
                log.error('持续采集异常: %s',self.pipe.failure_details())
                if self.stop_on_write_failure():
                    break
                if not self.recover('capture_process_exited',False):break
                continue
            for action in c.action_dispatcher.drain_actions():
                if c.stop_requested:break
                if action.reason in ('file_progress_stalled','video_frozen'):
                    if not self.handle_media_action(action):
                        continue
                elif action.action_type==ActionType.FATAL_STOP:
                    # 遮挡/登录提示先尝试定位恢复，恢复预算耗尽才停止。
                    self.recover(action.reason,True)
                elif action.action_type==ActionType.RESTART_SEGMENT:
                    self.recover(action.reason,action.reason!='file_progress_stalled')
                else:self.recover(action.reason,True)
                break
            if c.stop_requested:break
            self.check_stream_quality()
            self.poll_surface()
            if c.stop_requested or self.limit_reached:break
            self.check_static_picture()
            if c.stop_requested or self.limit_reached:break
            self.check_embedded_popup()
            if c.stop_requested or self.limit_reached:break
            now=self.clock()
            if (getattr(c, '_in_place_rebooted', False)
                    and now - self.epoch_start_mono >= STABLE_RECORDING_RESET_REBOOT_SEC
                    and (self.pipe.media_time() or 0.0) >= STABLE_RECORDING_RESET_REBOOT_SEC):
                c._in_place_rebooted = False
            if now-self.last_heartbeat>=c.config.heartbeat_interval_sec:
                snap=c._watchdog.snapshot() if c._watchdog else None
                c.emitter.emit(HeartbeatEvent(elapsed_sec=int(now-self.started),
                    segment_elapsed_sec=int(self.pipe.get_current_segment_elapsed()),
                    file_size_mb=round(self.pipe.get_current_file_size_mb(),2),status=c.state_machine.state.value.lower(),
                    room_identity_status=c.identity_status.value.lower(),fps=self.heartbeat_fps(),
                    video_motion=snap.video_motion if snap else None,
                    window_check_pending=self.probe_failures >= 3))
                self.last_heartbeat=now
            self.sleep(.1)

    def close(self):
        if self.closed:return
        c=self.c
        if c.state_machine.state!=WorkerState.STOPPED:c.state_machine.transition_to(WorkerState.STOPPING)
        try:
            self.end_epoch(final=True,interrupted=c._failure_reason if c._fatal_error else '')
            while self.pending:
                self.collect()
                if self.pending:
                    c.wait_status("正在校验并保存切片")
                    self.sleep(.05)
            for idx,row in self.ledger.items():
                if not row['terminal']:self.abort(idx,'fragment_terminal_missing')
        finally:
            self.invalidate_identity_probe()
            self.identity_probes.shutdown(wait=True,cancel_futures=True)
            self.probes.shutdown(wait=True,cancel_futures=True)
            if self.pool:
                self.pool.shutdown(wait=True,cancel_futures=True)
            self.closed=True
