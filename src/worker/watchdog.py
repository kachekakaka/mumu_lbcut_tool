"""只读看门狗：录像流画面 ROI 帧差、独立文件进度与登录页检测。

录制期间不向模拟器索取截图；画面来自采集会话的录像流分析（StreamMonitor）。
画面检查不可用时只靠文件增长检测，不因此停止录制。

画面冻结（流分析核实没有新帧，或文件停止增长）按分级投递恢复动作；画面静止（仍有新帧
但画面中部几乎不变，例如平台提示页、主播长时间不动）只计时，由采集会话打标记并决定是否
对照模拟器截图。
"""
from dataclasses import dataclass
import logging
import threading
import time
from typing import Callable

import numpy as np
from src.worker.state_machine import PipelineAction, ActionType, MediaProgress

logger = logging.getLogger(__name__)
CONFIRM_SEC = 4.0


@dataclass(frozen=True)
class WatchdogSnapshot:
    generation_id: int
    sampled_at: float
    video_motion: float | None
    video_frozen_sec: float
    file_stall_sec: float
    login_blocked: bool = False
    picture_static_sec: float = 0.0
    confirming_progress: bool = False
    static_interval: int | None = None
    frozen_frame_seq: int | None = None
    embedded_card_static_sec: float = 0.0


class StallWatchdog:
    """后台仅采样和投递意图；导航、重启和生命周期事件均归主控制器。"""
    def __init__(self, pipeline, navigator, room_id: str,
                 check_interval_sec: float = 2.0, stall_threshold_sec: float = 10.0,
                 segment_recycle_threshold_sec: float = 20.0, fatal_threshold_sec: float = 45.0,
                 visual_probe_interval_sec: float = 5.0,
                 generation_provider: Callable[[], int] | None = None,
                 on_post_action: Callable[[PipelineAction], None] | None = None,
                 on_request_new_segment=None, on_fatal_stall=None):
        self.pipeline, self.navigator, self.room_id = pipeline, navigator, room_id
        self.check_interval_sec = check_interval_sec
        self.stall_threshold_sec = stall_threshold_sec
        self.segment_recycle_threshold_sec = max(segment_recycle_threshold_sec, stall_threshold_sec * 2)
        self.fatal_threshold_sec = max(fatal_threshold_sec, self.segment_recycle_threshold_sec + 5)
        self.visual_probe_interval_sec = visual_probe_interval_sec
        self.generation_provider = generation_provider or (lambda: 0)
        # 这个看门狗只观察创建它的采集。查询阻塞时主线程可能已换轮。
        self._generation_id = self.generation_provider()
        self.on_post_action = on_post_action
        self.on_request_new_segment = on_request_new_segment
        self.on_fatal_stall = on_fatal_stall
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread = None
        self._snapshot = None
        self._reset()

    def _reset(self):
        self._previous_roi = None
        self._previous_card_roi = None
        self._last_size_mb = None
        self._last_media = None
        self._media_stall_since = None
        self._stall_start_time = None
        self._frozen_since = None
        self._static_since = None
        self._embedded_card_static_since = None
        self._interval_number = 0
        self._frozen_interval = self._frozen_frame = None
        self._reset_at = None
        self._frame_seq = None
        self._last_visual_probe_time = float('-inf')
        self._visual_stall_count = 0
        self._file_level = self._freeze_level = 0
        self._catch_up_until = None
        self._confirm_since = None
        self._motion = None

    def start(self):
        if self._thread and self._thread.is_alive():
            raise RuntimeError("旧看门狗未退出，禁止创建重复监控线程")
        self._stop.clear()
        self._thread = threading.Thread(target=self._run_loop, daemon=True, name="recording-watchdog")
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread and self._thread is not threading.current_thread():
            self._thread.join(timeout=1.0)

    def snapshot(self) -> WatchdogSnapshot | None:
        with self._lock:
            return self._snapshot

    @staticmethod
    def _crop_roi(frame, y0: float, y1: float, x0: float, x1: float):
        if frame is None or not isinstance(frame, np.ndarray) or frame.ndim != 2:
            return None
        h, w = frame.shape
        crop = frame[int(h * y0):int(h * y1), int(w * x0):int(w * x1)]
        if crop.size == 0:
            return None
        return crop.astype(np.float32)

    @classmethod
    def _roi(cls, frame):
        """灰度小图的画面上中部，避开底部弹幕区。"""
        return cls._crop_roi(frame, .15, .65, .05, .95)

    @classmethod
    def _center_card_roi(cls, frame):
        """灰度小图的居中卡片区域，用于零截屏探测静止白底内嵌弹窗。"""
        return cls._crop_roi(frame, .28, .72, .15, .85)

    def _sample_view(self, view, now):
        if view is None or not view.available:
            self._previous_roi = self._previous_card_roi = self._frame_seq = self._motion = None
            self._frozen_since = self._static_since = self._embedded_card_static_since = None
            self._frozen_interval = self._frozen_frame = None
            return
        if view.frozen_since is not None:
            # 流分析已核实录像本身没有新画面；新建看门狗只从自身创建时刻起算。
            since = max(view.frozen_since, self._reset_at)
            self._frozen_since = since if self._frozen_since is None else min(self._frozen_since, since)
            if self._frozen_frame != view.frame_seq:
                # 两次探测之间仍可能出帧，最后一帧也须核实没有恢复运动。
                roi = self._roi(view.frame)
                previous = self._previous_roi
                same = (self._static_since is not None and previous is not None and roi is not None
                        and roi.shape == previous.shape and np.mean(np.abs(roi - previous)) < .003 * 255)
                self._frozen_interval = self._interval_number if same else None
                self._frozen_frame = view.frame_seq
            self._static_since = None
            self._previous_card_roi = None
            self._embedded_card_static_since = None
            self._motion = 0.0
            return
        self._frozen_since = None
        self._frozen_interval = self._frozen_frame = None
        if view.frame is None or view.frame_seq == self._frame_seq:
            return  # 暂无新帧：是否冻结由流分析的无帧核实决定，这里不推断。
        self._frame_seq = view.frame_seq
        roi = self._roi(view.frame)
        if roi is None:
            self._static_since = self._previous_roi = None
            self._embedded_card_static_since = self._previous_card_roi = None
            return
        if self._previous_roi is not None and roi.shape == self._previous_roi.shape:
            self._motion = float(np.mean(np.abs(roi - self._previous_roi)) / 255.0)
            if self._motion < .003:
                if self._static_since is None:
                    self._interval_number += 1
                    self._static_since = now
            else:
                self._static_since = None
        else:
            self._static_since = None
        self._previous_roi = roi

        card_roi = self._center_card_roi(view.frame)
        if (card_roi is not None and self._previous_card_roi is not None
                and card_roi.shape == self._previous_card_roi.shape):
            white_ratio = float(np.mean(card_roi >= 225.0))
            card_motion = float(np.mean(np.abs(card_roi - self._previous_card_roi)) / 255.0)
            if white_ratio >= 0.55 and card_motion < 0.004:
                if self._embedded_card_static_since is None:
                    self._embedded_card_static_since = now
            else:
                self._embedded_card_static_since = None
        else:
            self._embedded_card_static_since = None
        self._previous_card_roi = card_roi

    def _is_current(self) -> bool:
        return not self._stop.is_set() and self._generation_id == self.generation_provider()

    def _post(self, kind: ActionType, reason: str, progress=None):
        if not self._is_current():
            return
        if self.on_post_action:
            self.on_post_action(PipelineAction(kind, self._generation_id, reason, progress=progress))
        # 保留无副作用的通知接口，不再在后台直接点击或刷新导航。
        if kind == ActionType.RESTART_SEGMENT and self.on_request_new_segment:
            self.on_request_new_segment()
        if kind == ActionType.FATAL_STOP and self.on_fatal_stall:
            self.on_fatal_stall()

    def check_focus_once(self):
        # ADB 可能阻塞数秒。查询期间不持采样锁，返回后再次核对代次。
        act = self.navigator.get_current_focus_activity() or ""
        with self._lock:
            if not self._is_current():
                return
            self._visual_stall_count = self._visual_stall_count + 1 if "login" in act.lower() else 0
            count = self._visual_stall_count
        if count:
            logger.info('登录提示采样: activity=%s generation=%s observed_at=%.6f',
                        act, self._generation_id, time.time())
            if count == 1:
                self._post(ActionType.IN_PLACE_HEAL, "login_prompt_detected")
            elif count == 2:
                self._post(ActionType.FATAL_STOP, "login_blocked")

    def _sample(self, now):
        """看门狗与主线程共用。锁内只读内存，不做 ADB、磁盘查询或队列等待。"""
        if self._reset_at is None:
            self._reset_at = self._stall_start_time = self._media_stall_since = now
        size = self.pipeline.get_current_file_size_mb()
        media_clock = getattr(self.pipeline, "media_time", None)
        media = media_clock() if media_clock else None
        monitor = getattr(self.pipeline, "monitor", None)
        view = monitor.view() if monitor else None
        if not self._is_current():
            return None
        byte_moved = self._last_size_mb is not None and size > self._last_size_mb
        media_moved = media is not None and (self._last_media is None or media > self._last_media)
        old_byte = now - self._stall_start_time
        old_media = now - self._media_stall_since
        if byte_moved:
            self._stall_start_time = now
        if media_moved or not media_clock:
            self._media_stall_since = now
        self._last_size_mb = size
        if media_moved:
            self._last_media = media
        byte_age = now - self._stall_start_time
        media_age = now - self._media_stall_since
        threshold = self.stall_threshold_sec
        if (byte_moved and old_byte >= threshold) or (media_moved and old_media >= threshold):
            # 已经发布过二级动作也要重新武装。仍停的那一路只获一次有界追赶机会。
            self._file_level = min(self._file_level, 1)
            self._confirm_since = now
            if max(byte_age, media_age) >= threshold and self._catch_up_until is None:
                self._catch_up_until = min(now + CONFIRM_SEC,
                    min(self._stall_start_time, self._media_stall_since) + self.segment_recycle_threshold_sec + CONFIRM_SEC)
        if max(byte_age, media_age) < threshold:
            self._file_level = 0
            self._catch_up_until = None
            # 观察期间仍分别计时，新故障不等待解除观察才能报警。
            if (self._confirm_since is not None and now - self._confirm_since >= CONFIRM_SEC
                    and min(self._stall_start_time, self._media_stall_since) > self._confirm_since
                    and max(byte_age, media_age) <= self.check_interval_sec):
                self._confirm_since = None
        if (now - self._last_visual_probe_time >= self.visual_probe_interval_sec
                or not view or not view.available or view.frozen_since is not None
                or self._frozen_frame is not None):
            self._last_visual_probe_time = now
            self._sample_view(view, now)
        if not view or not view.available or view.frozen_since is None:
            self._frozen_since = None
            self._freeze_level = 0
        else:
            self._frozen_since = max(view.frozen_since, self._reset_at)
        frozen = now - self._frozen_since if self._frozen_since is not None else 0.0
        static = now - self._static_since if self._static_since is not None else 0.0
        embedded_card_static = (
            now - self._embedded_card_static_since
            if self._embedded_card_static_since is not None else 0.0
        )
        self._snapshot = WatchdogSnapshot(self._generation_id, now, self._motion, frozen,
                                          max(byte_age, media_age), self._visual_stall_count > 0, static,
                                          self._confirm_since is not None,
                                          self._interval_number if self._static_since is not None else self._frozen_interval,
                                          self._frozen_frame,
                                          embedded_card_static_sec=embedded_card_static)
        return MediaProgress(now, size, media, view.frame_seq if view else None, byte_age, media_age, frozen)

    def _level(self, duration):
        if duration >= self.fatal_threshold_sec:
            return 3
        if duration >= self.segment_recycle_threshold_sec:
            return 2
        return int(duration >= self.stall_threshold_sec)

    def _file_action_level(self, sample):
        if self._catch_up_until is not None and sample.sampled_at < self._catch_up_until:
            return 1
        return self._level(max(sample.byte_stall_sec, sample.media_stall_sec))

    def recheck(self, action, now=None):
        """消费前复核，撤销与重投使用同一组计时和级别。"""
        with self._lock:
            if not self._is_current() or action.generation_id != self._generation_id:
                return None
            sample = self._sample(time.monotonic() if now is None else now)
            if sample is None:
                return None
            if action.reason == 'video_frozen':
                if (self._level(sample.frozen_sec) and action.progress is not None
                        and sample.frame_seq == action.progress.frame_seq):
                    return sample
                self._freeze_level = 0
            elif action.action_type != ActionType.IN_PLACE_HEAL and self._file_action_level(sample) >= 2:
                return sample
            return None

    def check_once(self, now: float | None = None):
        if not self._is_current() or not self.pipeline.is_recording():
            return
        previous = self.snapshot()
        self._check_progress(now)
        current = self.snapshot()
        if previous and previous.confirming_progress and current and not current.confirming_progress:
            logger.info('采集进度恢复稳定 generation=%s sampled_at=%.3f', self._generation_id, current.sampled_at)

    def _check_progress(self, now):
        with self._lock:
            sample = self._sample(time.monotonic() if now is None else now)
            if sample is None or (self._level(sample.frozen_sec) <= self._freeze_level
                    and self._file_action_level(sample) <= self._file_level):
                return
            # 只在准备投递动作时复读。采样到投递之间发生的推进同样更新追赶状态。
            sample = self._sample(time.monotonic() if now is None else now)
            if sample is None:
                return
            freeze = self._level(sample.frozen_sec)
            file_level = self._file_action_level(sample)
            if freeze > self._freeze_level:
                self._freeze_level = level = freeze
                reason = "video_frozen"
            elif file_level > self._file_level:
                self._file_level = level = file_level
                reason = "file_progress_stalled"
            else:
                return
        kind = (ActionType.IN_PLACE_HEAL, ActionType.RESTART_SEGMENT, ActionType.FATAL_STOP)[level-1]
        self._post(kind, reason, sample)

    def _run_loop(self):
        failures = 0
        while self._is_current():
            try:
                self.check_once()
                failures = 0
            except Exception:
                if not self._is_current():
                    return
                failures += 1
                logger.exception("看门狗采样异常")
                if failures >= 3:
                    self._post(ActionType.FATAL_STOP, "watchdog_probe_failed")
                    return
            if self._stop.wait(self.check_interval_sec):return
