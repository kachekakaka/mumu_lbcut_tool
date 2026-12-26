"""无损时间线。只从已持锁的收尾进程传入 PyAV，所有比较以原始包为基准。"""
from array import array
from collections import Counter, OrderedDict, deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from fractions import Fraction
import io
from itertools import zip_longest
import json
from pathlib import Path
import re
import subprocess
import threading

import psutil

from . import MIB, VOLUME_MAX_BYTES, VOLUME_TARGET_BYTES
from . import reference_repair

TB = Fraction(1, 90000)
MAX_PARTS = 64
DECODE_TIMEOUT_SEC = 180
MOOV_SIZE_MIN_BYTES = 256 * 1024
MOOV_SIZE_OVERHEAD_BYTES = 512 * 1024
MOOV_SIZE_BYTES_PER_PACKET = 48
MOOV_SIZE_MAX_BYTES = (1 << 31) - 1
MAX_REPLAY_WINDOW_TICKS = 15 * 90000
MAX_REPLAY_WINDOW_BYTES = 48 * MIB
MAX_REPLAY_WINDOW_PACKETS = 4096
REPLAY_REPLACE_TAIL_TOLERANCE_TICKS = 4500
REPLAY_SECOND_REWIND_MIN_DROP_TICKS = 9000


class MediaInvalid(ValueError):
    pass


class PayloadMismatch(MediaInvalid):
    pass


class _MoovReservationOverflow(ValueError):
    """预留 moov_size 空间不足时触发，供 finalize() 清理残片后回退至 +faststart。"""


def check(value, reason):
    if not value:
        raise MediaInvalid(reason)


def buckets(rows, live=False):
    """输入按录制序号排序。直播中只提交已确定不再接纳下一段的桶。"""
    batch, total = [], 0
    for row in rows:
        if row["state"] == "skipped_empty":
            continue
        if row["state"] == "recording":
            if batch and (row["codec_change"] or row["discontinuity"] or row["hls_seq_gap"]):
                yield batch
            return
        if row["state"] != "ready":
            if batch:
                yield batch
            batch, total = [], 0
            continue
        if batch and (row["signature"] != batch[-1]["signature"] or row["discontinuity"]
                      or row["hls_seq_gap"] or row["forced_cut_no_entry"]
                      or total + row["size_bytes"] > VOLUME_MAX_BYTES):
            yield batch
            batch, total = [], 0
        batch.append(row)
        total += row["size_bytes"]
        if row["forced_cut_no_entry"] or total >= VOLUME_TARGET_BYTES or len(batch) >= MAX_PARTS:
            yield batch
            batch, total = [], 0
    if batch and not live:
        yield batch


def signature(container):
    check(len(container.streams.video) == 1 and len(container.streams.audio) <= 1, "不支持的轨道数")
    v = container.streams.video[0]
    a = container.streams.audio[0] if container.streams.audio else None
    vc = v.codec_context
    ac = a.codec_context if a else None
    check(vc.name == "h264" and vc.width and vc.height and vc.extradata, "视频配置无效")
    check(not ac or (ac.name == "aac" and ac.sample_rate and ac.channels), "音频配置无效")
    extra = vc.extradata
    length = (extra[4] & 3) + 1 if len(extra) >= 5 and extra[0] == 1 else 0
    return (vc.name, vc.width, vc.height, extra.hex(), length, bool(a), ac.name if a else "",
            (ac.extradata or b"").hex() if a else "", ac.sample_rate if a else 0,
            ac.channels if a else 0, str(v.time_base), str(a.time_base) if a else "")


def simulator_signature(container):
    """提取与主控 ffprobe 完全同构的 10 元模拟器编码签名（不含源流 time_base，由 90kHz 封装统一重算）。"""
    return signature(container)[:10]


class Recent:
    def __init__(self):
        self.entries = OrderedDict()
        self.size = 0

    def contains(self, key, data):
        return self.entries.get(key) == data

    def add(self, key, data):
        self.size += len(data) - len(self.entries.pop(key, b""))
        self.entries[key] = data
        while self.size > 32 * MIB or len(self.entries) > 2048:
            self.size -= len(self.entries.popitem(last=False)[1])

    def duplicate(self, key, data):
        if self.contains(key, data):
            return True
        self.add(key, data)
        return False


def repair_dts(dts, pts, start, end, *, sync_pts=False):
    """只在同一时钟区间内、右侧连续稳定且有左右锚点时插值。"""
    edits = []
    for i in range(start + 1, end):
        if dts[i] > dts[i - 1]:
            continue
        left = i - 2
        check(left >= start and dts[i - 1] - dts[i] <= 45000, "没有可靠的左时间锚点")
        # 优先取与右侧稳定步长相符的锚点，避免误把本次倒退值作为正确时钟。
        candidates = range(i, min(end - 3, i + 8))
        for right in sorted(candidates, key=lambda r: abs(
                (dts[r] - dts[left]) / (r - left) - (dts[r + 3] - dts[r]) / 3)):
            if not all(dts[j] < dts[j + 1] for j in range(right, right + 3)):
                continue
            span = dts[right] - dts[left]
            if not right - left <= span <= 90000:
                continue
            following = dts[right]
            plan = {}
            for j in range(right - 1, left, -1):
                interp = dts[left] + span * (j - left) // (right - left)
                if sync_pts:
                    plan[j] = following = min(following - 1, interp)
                else:
                    plan[j] = following = min(following - 1, pts[j], interp)
            if following <= dts[left] or any(abs(v - dts[j]) > 45000 or j in edits for j, v in plan.items()):
                continue
            for j, value in plan.items():
                if dts[j] != value or (sync_pts and pts[j] != value):
                    dts[j] = value
                    if sync_pts:
                        pts[j] = value
                    edits.append(j)
            break
        else:
            raise MediaInvalid("局部解码时钟无法可靠修复")
    return edits


MAX_VIDEO_PTS_REPAIR_SHIFT = 45000
MAX_CONSECUTIVE_PTS_REPAIRS = 6


def repair_video_pts(dts, pts, start, end):
    """在安全窗口内修复局部视频重复显示时间冲突；连续大面积坏 PTS 仍拒收。"""
    repaired = []
    recent = deque(maxlen=32)
    consecutive = 0
    max_epoch_repairs = max(8, (end - start) // 20)
    for i in range(start, end):
        p = pts[i]
        if p not in recent:
            consecutive = 0
            recent.append(p)
            continue
        check(
            consecutive < MAX_CONSECUTIVE_PTS_REPAIRS and len(repaired) < max_epoch_repairs,
            "未批准的显示时间冲突",
        )
        used = set(recent)
        for j in range(i + 1, min(end, i + 32)):
            used.add(pts[j])
        min_cand = max(dts[i], p + 1)
        limit = p + MAX_VIDEO_PTS_REPAIR_SHIFT
        chosen = None
        higher = [x for x in used if x > p]
        if higher:
            next_higher = min(higher)
            if next_higher - p >= 2:
                mid = p + (next_higher - p) // 2
                if min_cand <= mid <= limit and mid not in used:
                    chosen = mid
        if chosen is None:
            cand = min_cand
            while cand <= limit:
                if cand not in used:
                    chosen = cand
                    break
                cand += 1
        check(chosen is not None and dts[i] <= chosen <= limit, "未批准的显示时间冲突")
        pts[i] = chosen
        repaired.append(i)
        consecutive += 1
        recent.append(chosen)
    return repaired


@dataclass
class Track:
    dts: array = field(default_factory=lambda: array("q"))
    pts: array = field(default_factory=lambda: array("q"))
    durations: array = field(default_factory=lambda: array("q"))
    kept: array = field(default_factory=lambda: array("Q"))
    keyframes: bytearray = field(default_factory=bytearray)
    dropped: list = field(default_factory=list)
    resets: list = field(default_factory=list)
    raw_resets: list = field(default_factory=list)
    pts_repairs: list = field(default_factory=list)
    count: int = 0


class _BufferedPacket:
    __slots__ = ("kind", "index", "dts", "pts", "duration", "pos", "is_keyframe", "dup_hit", "payload")

    def __init__(self, kind, index, dts, pts, duration, pos, is_keyframe, dup_hit, payload):
        self.kind = kind
        self.index = index
        self.dts = dts
        self.pts = pts
        self.duration = duration
        self.pos = pos
        self.is_keyframe = is_keyframe
        self.dup_hit = dup_hit
        self.payload = payload


class _RewindWindow:
    __slots__ = (
        "hw", "packets", "by_kind", "ever_rewound", "first_rewind",
        "max_dts", "passed_hw", "other_forward_count", "video_dup_hits", "total_bytes",
    )

    def __init__(self, track_kinds, hw):
        self.hw = dict(hw)
        self.packets: list[_BufferedPacket] = []
        self.by_kind: dict[str, list[_BufferedPacket]] = {k: [] for k in track_kinds}
        self.ever_rewound: dict[str, bool] = {k: False for k in track_kinds}
        self.first_rewind: dict[str, _BufferedPacket | None] = {k: None for k in track_kinds}
        self.max_dts: dict[str, int | None] = {k: None for k in track_kinds}
        self.passed_hw: dict[str, bool] = {k: False for k in track_kinds}
        self.other_forward_count = 0
        self.video_dup_hits = 0
        self.total_bytes = 0

    def append(self, pkt: _BufferedPacket, *, rewound: bool = False):
        self.packets.append(pkt)
        self.by_kind[pkt.kind].append(pkt)
        self.total_bytes += len(pkt.payload)
        if pkt.kind == "video" and pkt.dup_hit:
            self.video_dup_hits += 1
        if rewound and not self.ever_rewound[pkt.kind]:
            self.ever_rewound[pkt.kind] = True
            self.first_rewind[pkt.kind] = pkt
        cur_max = self.max_dts[pkt.kind]
        if cur_max is None or pkt.dts > cur_max:
            self.max_dts[pkt.kind] = pkt.dts
        hw = self.hw[pkt.kind]
        if hw is not None and self.ever_rewound[pkt.kind] and pkt.dts > hw:
            self.passed_hw[pkt.kind] = True


def _find_clean_cut(dts_arr, epoch0, target_dts):
    """在当前时钟纪元内定位干净回退起点：cut 及之后均 >= target_dts，cut 之前严格 < target_dts。"""
    cut = len(dts_arr)
    while cut > epoch0 and dts_arr[cut - 1] >= target_dts:
        cut -= 1
    if cut > epoch0 and any(dts_arr[j] >= target_dts for j in range(max(epoch0, cut - 8), cut)):
        return None
    return cut


def _dedupe_adjacent_packets(packets: list[_BufferedPacket]):
    """剔除重播窗内自身紧邻逐字节重复包，返回 (保留包, 丢弃原始索引)。"""
    cleaned: list[_BufferedPacket] = []
    dropped: list[int] = []
    for pkt in packets:
        if (
            cleaned
            and cleaned[-1].dts == pkt.dts
            and cleaned[-1].pts == pkt.pts
            and cleaned[-1].payload == pkt.payload
        ):
            dropped.append(pkt.index)
            continue
        cleaned.append(pkt)
    return cleaned, dropped


def _truncate_track(track: Track, cut: int):
    """将当前轨道 [cut:] 残尾弹出并归入 dropped，同步清理该区间内的局部复位记录。"""
    if cut >= len(track.dts):
        return
    track.dropped.extend(int(idx) for idx in track.kept[cut:])
    del track.kept[cut:]
    del track.dts[cut:]
    del track.pts[cut:]
    del track.durations[cut:]
    del track.keyframes[cut:]
    track.resets = [r for r in track.resets if r[0] < cut]
    track.raw_resets = [r for r in track.raw_resets if r[0] < cut]


def _media(container, pulse):
    for i, packet in enumerate(container.demux()):
        if i % 1024 == 0:
            pulse()
        if packet.size and packet.stream.type in ("video", "audio"):
            check(packet.pts is not None and packet.dts is not None and not packet.is_corrupt, "不完整媒体包")
            yield packet


def _open_demux(av, source):
    """FLV 每个标签已自带显式 DTS/CTS；禁用 fillin 避免小幅成对倒退首包 DTS 被误抹为 None。"""
    if Path(source).suffix.lower() == ".flv":
        return av.open(str(source), container_options={"fflags": "+nofillin"})
    return av.open(str(source))


def analyze(av, source, has_audio, pulse):
    track_kinds = ("video", "audio") if has_audio else ("video",)
    tracks = {kind: Track() for kind in track_kinds}
    caches = {kind: Recent() for kind in tracks}
    raw_last_dts: dict[str, int] = {}
    epoch_start_idx: dict[str, int] = {kind: 0 for kind in tracks}
    epoch_max_dts: dict[str, int | None] = {kind: None for kind in tracks}
    forced_epochs: list[dict[str, int]] = []
    window: _RewindWindow | None = None
    max_pos = -1

    def append_kept(kind: str, index: int, dts: int, pts: int, duration: int, is_keyframe: bool):
        track = tracks[kind]
        track.kept.append(index)
        track.dts.append(dts)
        track.pts.append(pts)
        track.durations.append(duration)
        track.keyframes.append(1 if is_keyframe else 0)
        cur_max = epoch_max_dts[kind]
        if cur_max is None or dts > cur_max:
            epoch_max_dts[kind] = dts

    def commit_normal(pkt: _BufferedPacket):
        kind = pkt.kind
        track = tracks[kind]
        prev_raw = raw_last_dts.get(kind)
        raw_last_dts[kind] = pkt.dts
        raw_jump = (prev_raw - pkt.dts) if (prev_raw is not None and pkt.dts < prev_raw) else 0
        if raw_jump > 0:
            # 原始复位锚点必须在同字节去重前留存，防止新纪元遇上相同静音 AAC 包被吞掉。
            track.raw_resets.append((len(track.dts), pkt.pos, pkt.dts, raw_jump))
            if (
                kind == "audio"
                and raw_jump > 45000
                and "video" in tracks
                and any(
                    pos is not None and pkt.pos is not None
                    and abs(pos - pkt.pos) < 2 * MIB and abs(stamp - pkt.dts) < 90000
                    for _, pos, stamp, _ in tracks["video"].resets[-4:]
                )
            ):
                caches["audio"] = Recent()
        if caches[kind].duplicate((pkt.dts, pkt.pts), pkt.payload):
            track.dropped.append(pkt.index)
            return
        if track.dts and pkt.dts < track.dts[-1]:
            jump = track.dts[-1] - pkt.dts
            track.resets.append((len(track.dts), pkt.pos, pkt.dts, jump))
            if jump > 45000:
                caches[kind] = Recent()
                caches[kind].add((pkt.dts, pkt.pts), pkt.payload)
                if kind == "video" and "audio" in caches:
                    # 视频已确认进入新时钟纪元，同步清空音频旧纪元去重窗，确保新纪元静音 AAC 不被旧纪元误吞。
                    caches["audio"] = Recent()
        append_kept(kind, pkt.index, pkt.dts, pkt.pts, pkt.duration, pkt.is_keyframe)

    def try_prefer_replay(win: _RewindWindow) -> bool:
        """分支 A 择优替换：仅当重播从关键帧起头、单调完整覆盖回原水位且有效包更完整时替换首遍残尾。"""
        v_track = tracks["video"]
        hw_v = epoch_max_dts["video"]
        if hw_v is None or not win.by_kind["video"]:
            return False
        clean_v, dropped_v = _dedupe_adjacent_packets(win.by_kind["video"])
        if not clean_v or not clean_v[0].is_keyframe:
            return False
        if not all(clean_v[i].dts > clean_v[i - 1].dts for i in range(1, len(clean_v))):
            return False
        if clean_v[-1].dts < hw_v - REPLAY_REPLACE_TAIL_TOLERANCE_TICKS:
            return False
        v_cut = _find_clean_cut(v_track.dts, epoch_start_idx["video"], clean_v[0].dts)
        if v_cut is None or v_cut >= len(v_track.dts):
            return False

        clean_a: list[_BufferedPacket] = []
        dropped_a: list[int] = []
        a_cut = 0
        old_a = 0
        new_a = 0
        if has_audio:
            a_track = tracks["audio"]
            hw_a = epoch_max_dts["audio"]
            raw_a, adj_dropped_a = _dedupe_adjacent_packets(win.by_kind["audio"])
            dropped_a.extend(adj_dropped_a)
            if not raw_a:
                return False
            # 跳过窗口开头少量属于前次嵌套倒带交错残余的高时间戳音频包。
            a_trim = 0
            for idx in range(1, min(len(raw_a), 9)):
                if raw_a[idx].dts < raw_a[idx - 1].dts and (hw_a is None or raw_a[idx - 1].dts <= hw_a):
                    a_trim = idx
            if a_trim:
                dropped_a.extend(p.index for p in raw_a[:a_trim])
                clean_a = raw_a[a_trim:]
            else:
                clean_a = raw_a
            if not clean_a or not all(clean_a[i].dts > clean_a[i - 1].dts for i in range(1, len(clean_a))):
                return False
            if hw_a is not None and clean_a[-1].dts < hw_a - REPLAY_REPLACE_TAIL_TOLERANCE_TICKS:
                return False
            a_cut = _find_clean_cut(a_track.dts, epoch_start_idx["audio"], clean_a[0].dts)
            if a_cut is None:
                return False
            old_a = len(a_track.dts) - a_cut
            new_a = sum(1 for p in clean_a if hw_a is None or p.dts <= hw_a)

        old_v = len(v_track.dts) - v_cut
        new_v = sum(1 for p in clean_v if p.dts <= hw_v)
        if new_v < old_v or (has_audio and new_a < old_a):
            return False
        if not (new_v > old_v or (has_audio and new_a > old_a)):
            return False

        # 确认择优替换安全且严格补全了首遍漏帧：弹出首遍残尾并写入完整重播段。
        _truncate_track(v_track, v_cut)
        v_track.dropped.extend(dropped_v)
        epoch_max_dts["video"] = max(v_track.dts[epoch_start_idx["video"]:], default=None)
        for p in clean_v:
            caches["video"].add((p.dts, p.pts), p.payload)
            raw_last_dts["video"] = p.dts
            append_kept("video", p.index, p.dts, p.pts, p.duration, p.is_keyframe)

        if has_audio:
            a_track = tracks["audio"]
            _truncate_track(a_track, a_cut)
            a_track.dropped.extend(dropped_a)
            epoch_max_dts["audio"] = max(a_track.dts[epoch_start_idx["audio"]:], default=None)
            for p in clean_a:
                caches["audio"].add((p.dts, p.pts), p.payload)
                raw_last_dts["audio"] = p.dts
                append_kept("audio", p.index, p.dts, p.pts, p.duration, p.is_keyframe)
        return True

    def is_paired_new_epoch(win: _RewindWindow) -> bool:
        """无视频重复实锤时，判断是否为推流端时钟归零／成对新纪元复位（含 <= 0.5 秒成对复位）。"""
        if has_audio:
            if not (win.ever_rewound["video"] and win.ever_rewound["audio"]):
                return False
            v0, a0 = win.first_rewind["video"], win.first_rewind["audio"]
            if v0 is None or a0 is None or v0.pos is None or a0.pos is None:
                return False
            return abs(v0.pos - a0.pos) < 2 * MIB and abs(v0.dts - a0.dts) < 90000
        v0 = win.first_rewind["video"]
        hw_v = win.hw["video"]
        return v0 is not None and hw_v is not None and (hw_v - v0.dts) > 45000

    def settle_window():
        nonlocal window
        if window is None:
            return
        win = window
        window = None

        # 分支 A：窗内检测到逐字节一致的视频原包实锤 -> 确认为同时间轴 CDN 缓存倒带重播。
        if win.video_dup_hits > 0:
            if try_prefer_replay(win):
                return
            # 不满足完整关键帧替换条件时，保首遍并剔除落后于当前已输出水位的重叠残包。
            for pkt in win.packets:
                cur_hw = epoch_max_dts[pkt.kind]
                if cur_hw is not None and pkt.dts <= cur_hw:
                    tracks[pkt.kind].dropped.append(pkt.index)
                    caches[pkt.kind].add((pkt.dts, pkt.pts), pkt.payload)
                    raw_last_dts[pkt.kind] = pkt.dts
                else:
                    commit_normal(pkt)
            return

        # 分支 B：无任何视频重复实锤的成对时钟回退（含 <= 0.5s）-> 清空去重缓存，顺延拼接为新时钟纪元。
        if is_paired_new_epoch(win):
            for k in track_kinds:
                caches[k] = Recent()
            new_start = {k: len(tracks[k].dts) for k in track_kinds}
            forced_epochs.append(new_start)
            for k in track_kinds:
                epoch_start_idx[k] = new_start[k]
                epoch_max_dts[k] = None
            for pkt in win.packets:
                kind = pkt.kind
                track = tracks[kind]
                raw_last_dts[kind] = pkt.dts
                if caches[kind].duplicate((pkt.dts, pkt.pts), pkt.payload):
                    track.dropped.append(pkt.index)
                    continue
                if len(track.dts) > epoch_start_idx[kind] and pkt.dts < track.dts[-1]:
                    track.resets.append((len(track.dts), pkt.pos, pkt.dts, track.dts[-1] - pkt.dts))
                append_kept(kind, pkt.index, pkt.dts, pkt.pts, pkt.duration, pkt.is_keyframe)
            return

        # 分支 C：非成对单轨微抖动或非法单轨逆跳 -> 原样回放，交由既有 repair_dts 或时钟复位校验裁决。
        for pkt in win.packets:
            commit_normal(pkt)

    def feed_packet(pkt: _BufferedPacket):
        nonlocal window
        kind = pkt.kind
        while True:
            pkt.dup_hit = caches[kind].contains((pkt.dts, pkt.pts), pkt.payload)
            if window is None:
                hw = epoch_max_dts[kind]
                if hw is not None and pkt.dts < hw and (hw - pkt.dts) <= MAX_REPLAY_WINDOW_TICKS:
                    window = _RewindWindow(track_kinds, epoch_max_dts)
                    window.append(pkt, rewound=True)
                    return
                commit_normal(pkt)
                return

            win = window
            if not win.ever_rewound[kind]:
                hw = win.hw[kind]
                if hw is not None and pkt.dts < hw:
                    if (hw - pkt.dts) <= MAX_REPLAY_WINDOW_TICKS:
                        win.append(pkt, rewound=True)
                        if win.total_bytes >= MAX_REPLAY_WINDOW_BYTES or len(win.packets) >= MAX_REPLAY_WINDOW_PACKETS:
                            settle_window()
                        return
                    settle_window()
                    continue
                if hw is None:
                    win.append(pkt, rewound=False)
                    if win.total_bytes >= MAX_REPLAY_WINDOW_BYTES or len(win.packets) >= MAX_REPLAY_WINDOW_PACKETS:
                        settle_window()
                    return
                # 尚未倒退的轨道继续收到 >= hw 的旧流交错尾包或单轨正常推进包，直接提交首遍并更新高水位。
                commit_normal(pkt)
                win.hw[kind] = epoch_max_dts[kind]
                win.other_forward_count += 1
                rewound_kinds = [k for k in track_kinds if win.ever_rewound[k]]
                if rewound_kinds and all(win.passed_hw[k] for k in rewound_kinds) and win.other_forward_count >= 2:
                    settle_window()
                return

            # 该轨已在倒退窗内：先检测同轨推进后的二次嵌套倒带。
            cur_max = win.max_dts[kind]
            first_pkt = win.first_rewind[kind]
            if (
                cur_max is not None
                and first_pkt is not None
                and pkt.dts < cur_max
                and (cur_max - pkt.dts) > REPLAY_SECOND_REWIND_MIN_DROP_TICKS
                and len(win.by_kind[kind]) >= 2
                and cur_max > first_pkt.dts
            ):
                settle_window()
                continue

            hw = win.hw[kind]
            if hw is not None and pkt.dts > hw:
                rewound_kinds = [k for k in track_kinds if win.ever_rewound[k]]
                all_rewound_passed = all(win.passed_hw[k] or k == kind for k in rewound_kinds)
                all_non_empty_rewound = all(win.ever_rewound[k] or win.hw[k] is None for k in track_kinds)
                if all_rewound_passed and (all_non_empty_rewound or not has_audio or win.other_forward_count >= 2):
                    settle_window()
                    continue

            win.append(pkt, rewound=False)
            if win.total_bytes >= MAX_REPLAY_WINDOW_BYTES or len(win.packets) >= MAX_REPLAY_WINDOW_PACKETS:
                settle_window()
            return

    with _open_demux(av, source) as container:
        for p in _media(container, pulse):
            kind = p.stream.type
            if kind not in tracks:
                continue
            track = tracks[kind]
            if p.pos is not None and p.pos >= 0 and p.pos > max_pos:
                max_pos = p.pos
            scale = p.time_base / TB
            dts, pts = round(p.dts * scale), round(p.pts * scale)
            index = track.count
            track.count += 1
            payload = bytes(p)
            duration = round((p.duration or 0) * scale)
            dup_hit = caches[kind].contains((dts, pts), payload)
            pkt = _BufferedPacket(
                kind, index, dts, pts, duration, p.pos,
                bool(p.is_keyframe) if kind == "video" else False,
                dup_hit, payload,
            )
            feed_packet(pkt)
    settle_window()
    for track in tracks.values():
        track.dropped.sort()
    if max_pos >= 0 and Path(source).suffix.lower() in (".flv", ".ts"):
        # FLV/TS 无尾部大 moov：校验最大读取包偏移接近文件末尾，防止 PyAV 静默提前 EOF 截断。
        file_size = Path(source).stat().st_size
        tail_margin = max(2 * MIB, file_size // 100)
        check(file_size - max_pos <= tail_margin, "源段解复用提前截断")
    check("video" in tracks and all(t.kept for t in tracks.values()), "缺少有效音视频包")
    starts = {k: [0] for k in tracks}
    forced_by_video = {ep["video"]: ep for ep in forced_epochs if ep["video"] > 0}
    reset_events = [("reset", vi, pos, dts, jump) for vi, pos, dts, jump in tracks["video"].resets]
    for vi in forced_by_video:
        reset_events.append(("forced", vi, None, None, 0))
    reset_events.sort(key=lambda item: (item[1], 0 if item[0] == "forced" else 1))
    seen_vi = {0}
    for kind_tag, vi, pos, dts, jump in reset_events:
        if vi in seen_vi or vi <= starts["video"][-1]:
            continue
        if kind_tag == "forced":
            ep = forced_by_video[vi]
            if "audio" in tracks:
                ai = ep["audio"]
                check(ai > starts["audio"][-1] and ai < len(tracks["audio"].dts), "音视频时钟复位不一致")
                starts["audio"].append(ai)
            starts["video"].append(vi)
            seen_vi.add(vi)
            continue
        if "audio" in tracks:
            audio_candidates = tracks["audio"].resets + [
                r for r in tracks["audio"].raw_resets if r[0] < len(tracks["audio"].dts)
            ]
            match = next((i for i, offset, stamp, _ in audio_candidates
                          if i > starts["audio"][-1] and pos is not None and offset is not None
                          and abs(offset - pos) < 2 * MIB and abs(stamp - dts) < 90000), None)
            if match is None:
                check(jump <= 45000, "音视频时钟复位不一致")
                continue
            starts["audio"].append(match)
        elif jump <= 45000:
            continue
        starts["video"].append(vi)
        seen_vi.add(vi)
    epochs = len(starts["video"])
    check(epochs <= 1000, "时钟连续复位")
    for k, track in tracks.items():
        starts[k].append(len(track.dts))
    edits, end_time = [], 0
    for epoch in range(epochs):
        begin = min(t.dts[starts[k][epoch]] for k, t in tracks.items())
        delta = end_time - begin
        for kind, track in tracks.items():
            lo, hi = starts[kind][epoch:epoch + 2]
            edits.extend(track.pts[j] + delta for j in repair_dts(track.dts, track.pts, lo, hi, sync_pts=(kind == "audio")))
            if kind == "video":
                pts_fixed = repair_video_pts(track.dts, track.pts, lo, hi)
                track.pts_repairs.extend(track.pts[j] + delta for j in pts_fixed)
            recent = deque(maxlen=32)
            for i in range(lo, hi):
                d, p = track.dts[i] + delta, track.pts[i] + delta
                check(d <= p and (not i or d > track.dts[i - 1]), "解码时间异常")
                check(p not in recent, "未批准的显示时间冲突")
                recent.append(p)
                track.dts[i], track.pts[i] = d, p
                duration = track.durations[i] or (d - track.dts[i - 1] if i > lo else 1)
                end_time = max(end_time, p + duration)
    return tracks, edits, end_time


def nals(data, length):
    if not length:
        parts = re.split(rb"\x00\x00(?:\x00)?\x01", data)
        check(not parts[0] and all(parts[1:]) and len(parts) > 1, "无效 Annex B")
        return parts[1:]
    result = []
    while data:
        size = int.from_bytes(data[:length], "big")
        check(0 < size <= len(data) - length, "无效 AVC 包长度")
        result.append(data[length:length + size])
        data = data[length + size:]
    return result


def _config(extra):
    check(len(extra) >= 7 and extra[0] == 1, "缺少 AVC 配置")
    offset = 6
    result = []
    for group in range(2):
        check(offset < len(extra), "AVC 参数集计数缺失")
        count = extra[5] & 31 if group == 0 else extra[offset]
        offset += group
        for _ in range(count):
            size = int.from_bytes(extra[offset:offset + 2], "big")
            offset += 2
            check(0 < size <= len(extra) - offset, "AVC 配置截断")
            result.append(extra[offset:offset + size])
            offset += size
    return result


def audio_payload(raw):
    check(len(raw) >= 7 and raw[0] == 255 and raw[1] & 0xf6 == 0xf0, "无效 ADTS")
    size = (raw[3] & 3) << 11 | raw[4] << 3 | raw[5] >> 5
    check(len(raw) == size and raw[6] & 3 == 0, "ADTS 长度不符")
    return raw[7 if raw[1] & 1 else 9:]


def compare_video_units(original, actual, config, key):
    if original == actual:
        return
    if key and config and actual == config + original and all(n[0] & 31 in (7, 8) for n in config):
        return
    raise PayloadMismatch("未批准的视频包变化")


def _selected(av, source, tracks, replacement, pulse):
    positions, kept = Counter(), Counter()
    with _open_demux(av, source) as container:
        for packet in _media(container, pulse):
            k = packet.stream.type
            i, j = positions[k], kept[k]
            positions[k] += 1
            track = tracks[k]
            if j >= len(track.kept) or track.kept[j] != i:
                continue
            kept[k] += 1
            if replacement and k == "video" and i == 2:
                packet = av.Packet(replacement)
            yield k, packet, track.dts[j], track.pts[j], track.durations[j]
    check(all(kept[k] == len(t.kept) for k, t in tracks.items()), "保留包缺失")


def reserved_moov_size(total_packets):
    """按整卷保留包总数估算 MP4 头部 moov 预留空间（单趟零搬移，免 6 GiB 机械盘二次读写）。"""
    estimate = max(MOOV_SIZE_MIN_BYTES, int(total_packets) * MOOV_SIZE_BYTES_PER_PACKET + MOOV_SIZE_OVERHEAD_BYTES)
    return min(estimate, MOOV_SIZE_MAX_BYTES)


def _process_io_total(io_reader=None):
    try:
        counters = io_reader() if io_reader is not None else psutil.Process().io_counters()
        return int(counters.read_bytes) + int(counters.write_bytes)
    except (psutil.Error, OSError, AttributeError, TypeError, ValueError):
        return None


@contextmanager
def _faststart_io_heartbeat(pulse, *, interval=10.0, io_reader=None):
    """+faststart 搬移兜底期仅在进程真实 I/O 字节增长时发心跳，避免死锁假活。"""
    stop = threading.Event()
    last_total = _process_io_total(io_reader)

    def watch():
        nonlocal last_total
        while not stop.wait(interval):
            current = _process_io_total(io_reader)
            if current is not None and (last_total is None or current > last_total):
                last_total = current
                pulse("faststart")

    thread = threading.Thread(target=watch, name="origin-faststart-heartbeat", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=1.0)


def _mux(av, sources, output, pulse, *, faststart=True, moov_size=None):
    written = Counter()
    options = {"movie_timescale": "90000", "use_editlist": "1"}
    is_memory = hasattr(output, "write")
    use_moov_size = (not is_memory) and bool(moov_size)
    use_faststart = (not is_memory) and faststart and not use_moov_size
    if use_moov_size:
        options["moov_size"] = str(int(moov_size))
    elif use_faststart:
        options["movflags"] = "+faststart"
    open_kwargs = {"format": "mp4", "options": options} if is_memory else {"options": options}
    target = output if is_memory else str(output)
    with av.open(str(sources[0][0])) as first:
        dest = av.open(target, "w", **open_kwargs)
        closed = False
        try:
            targets = {s.type: dest.add_stream(template=s) for s in first.streams if s.type in ("video", "audio")}
            if len(sources) > 1:
                targets["video"].codec_context.codec_tag = "avc3"
            for path, tracks, replacement, offset in sources:
                for kind, pkt, dts, pts, duration in _selected(av, path, tracks, replacement, pulse):
                    pkt.stream = targets[kind]
                    pkt.time_base = TB
                    pkt.dts, pkt.pts = dts + offset, pts + offset
                    pkt.duration = duration
                    dest.mux(pkt)
                    written[kind] += 1
            if use_faststart:
                pulse("faststart")
                with _faststart_io_heartbeat(pulse):
                    dest.close()
                closed = True
            elif use_moov_size:
                try:
                    dest.close()
                except ValueError as exc:
                    if isinstance(exc, MediaInvalid):
                        raise
                    raise _MoovReservationOverflow(str(exc)) from exc
                finally:
                    closed = True
            else:
                dest.close()
                closed = True
        finally:
            if not closed:
                try:
                    dest.close()
                except Exception:
                    pass
    return written


def sample_repair_seeks(times, *, window_sec=2.0, limit=6):
    """将相邻 <= window_sec 的 DTS 修复点合并为一个抽检窗，并限制单卷抽检上限。"""
    ordered = sorted(max(0.0, float(t)) for t in times)
    if not ordered:
        return []
    merged = [ordered[0]]
    for stamp in ordered[1:]:
        if stamp - merged[-1] > window_sec:
            merged.append(stamp)
    if len(merged) <= limit:
        return merged
    if limit <= 1:
        return [merged[0]]
    indices = [round(i * (len(merged) - 1) / (limit - 1)) for i in range(limit)]
    return [merged[idx] for idx in dict.fromkeys(indices)]


def _check_moov_counts(av, path, expected):
    """O(1) 仅读取 MP4 moov 索引头中的轨道帧数，免全盘重读核对写入包数。"""
    with av.open(str(path)) as dest:
        actual = {s.type: s.frames for s in dest.streams if s.type in ("video", "audio")}
    check(actual == dict(expected), "成品索引包数与写入计数不一致")


def compare_payloads(av, sources, output, pulse):
    for kind in sources[0][1]:
        def expected():
            for path, tracks, replacement, offset in sources:
                with av.open(str(path)) as src:
                    sig = signature(src)
                config = _config(bytes.fromhex(sig[3])) if len(sources) > 1 and kind == "video" else []
                for k, packet, d, p, _ in _selected(av, path, tracks, replacement, pulse):
                    if k == kind:
                        yield packet, d + offset, p + offset, sig[4], config, path.suffix == ".ts"
        with av.open(str(output)) as dest:
            length = signature(dest)[4]
            packets = (p for p in _media(dest, pulse) if p.stream.type == kind)
            for exp, actual in zip_longest(expected(), packets):
                if exp is None or actual is None:
                    raise PayloadMismatch("保留包计数不一致")
                packet, dts, pts, old_length, config, ts = exp
                raw, data = bytes(packet), bytes(actual)
                if kind == "video":
                    compare_video_units(nals(raw, old_length), nals(data, length), config, packet.is_keyframe)
                elif (audio_payload(raw) if ts else raw) != data:
                    raise PayloadMismatch("音频载荷改变")
                tolerance = max(TB, actual.time_base)
                if (abs(actual.pts * actual.time_base - pts * TB) > tolerance
                        or abs(actual.dts * actual.time_base - dts * TB) > tolerance):
                    raise PayloadMismatch("封装时间线变化")


def check_mp4_index(path):
    with path.open("rb") as source:
        total = path.stat().st_size
        indexed = False
        while source.tell() < total:
            start = source.tell()
            header = source.read(8)
            size = int.from_bytes(header[:4], "big")
            if size == 1:
                size = int.from_bytes(source.read(8), "big")
            check(len(header) == 8 and size >= source.tell() - start and start + size <= total, "MP4 索引损坏")
            if header[4:] == b"moov":
                indexed = True
            if header[4:] == b"mdat":
                check(indexed, "MP4 索引未前置")
                return
            source.seek(start + size)
    raise MediaInvalid("缺少媒体数据")


def command(args, *, timeout=DECODE_TIMEOUT_SEC):
    try:
        return subprocess.run(args, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout,
                              creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except subprocess.TimeoutExpired:
        raise TimeoutError() from None


def packet_counts(tools, path, diagnostics=None):
    result = command([tools.ffprobe, "-v", "error", "-count_packets", "-show_entries",
                      "stream=codec_type,nb_read_packets", "-of", "json", path], timeout=300)
    check(not result.returncode, "独立探测失败")
    if result.stderr and diagnostics is not None:
        diagnostics["probe"] += len(result.stderr.splitlines())
    try:
        streams = json.loads(result.stdout)["streams"]
        counts = {}
        for stream in streams:
            kind = stream["codec_type"]
            if kind in ("video", "audio"):
                value = str(stream["nb_read_packets"])
                check(kind not in counts and value.isdecimal() and int(value) > 0, "媒体包数无效")
                counts[kind] = int(value)
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise MediaInvalid("独立探测输出不完整") from exc
    check("video" in counts, "独立探测缺少视频")
    return counts


def decode(tools, path, seek=None, *, strict=False, audio=True, diagnostic=False, duration=2):
    args = [tools.ffmpeg, "-nostdin", "-v", "error", "-threads", "1"]
    if strict:
        args += ["-xerror", "-err_detect", "explode"]
    if seek is not None:
        args += ["-ss", str(max(seek, 0))]
    args += ["-i", path, "-map", "0:v:0"]
    if audio:
        args += ["-map", "0:a:0"]
    if seek is not None:
        args += ["-t", str(duration)]
    if not diagnostic:
        args += ["-progress", "pipe:1"]
    # 变帧率的相邻帧可能落在同一个标称帧周期。校验输出保留原视频时间基，避免舍入出重复 DTS。
    result = command(args + ["-fps_mode:v", "passthrough", "-enc_time_base:v", "demux",
                             "-abort_on", "empty_output_stream", "-f", "null", "-"])
    check(not result.returncode and (not strict or not result.stderr), "实际解码校验失败")
    if diagnostic:
        # 参考帧修补必须看到原始诊断行，不能向它传递普通抽检的脱敏统计。
        return result.stderr.decode(errors="replace").splitlines()
    progress = {}
    for line in result.stdout.splitlines():
        if b"progress" in progress:
            progress.clear()
        key, _, value = line.partition(b"=")
        progress[key] = value.strip()
    check(progress.get(b"progress") == b"end", "实际解码校验失败，缺少结束进度")
    for metric in ([b"frame", b"out_time_us"] if audio else [b"frame"]):
        value = progress.get(metric, b"")
        check(value.isdigit() and int(value) > 0, "实际解码校验失败，缺少有效输出")
    return len(result.stderr.splitlines())


def finalize(av, tools, paths, work, pulse):
    """单趟分析各源段，直接合流写入 candidate.mp4（零中间分段落盘、免全盘重复扫描）。"""
    check(0 < len(paths) <= MAX_PARTS, "源段数量超过预算")
    check(len(paths) == 1 or sum(p.stat().st_size for p in paths) <= VOLUME_MAX_BYTES, "合卷超过预算")
    candidate = work / "candidate.mp4"
    items, records, base_seeks, repair_seeks, patched_windows = [], [], [0.0], [], []
    offset, first = 0, None
    total, diagnostics = Counter(), Counter()
    for index, path in enumerate(paths):
        if index:
            base_seeks.append(max(0.0, offset / 90000 - .5))
        pulse("scan")
        with av.open(str(path)) as container:
            sig = signature(container)
        if first is None:
            first = sig
        check(sig == first, "卷内编码签名不一致")
        tracks, edits, duration = analyze(av, path, sig[5], pulse)
        patch = reference_repair.approved(
            av, path, lambda p: decode(tools, p, strict=False, audio=False, diagnostic=True))
        kept = {k: len(t.kept) for k, t in tracks.items()}
        total.update(kept)
        frames = 0
        if patch:
            # 命中短过渡段参考帧修补（<=16 MiB）时，仅在内存 BytesIO 封装做逐帧像素核对，不二次落盘。
            buf = io.BytesIO()
            _mux(av, [(path, tracks, patch, 0)], buf, pulse, faststart=False)
            buf.seek(0)
            with av.open(str(path)) as original:
                first_packet = next(p for p in original.demux(video=0) if p.size)
                shift = tracks["video"].pts[0] * TB - first_packet.pts * first_packet.time_base
            frames = reference_repair.compare_frames(av, path, buf, shift)
            patched_windows.append((max(0.0, offset / 90000), max(2.0, duration / 90000 + 1.0)))
        pts_repairs = list(tracks["video"].pts_repairs)
        items.append((path, tracks, patch, offset))
        records.append(dict(kept_counts=kept, dropped={k: t.dropped for k, t in tracks.items()},
                            dts_repairs=edits, pts_repairs=pts_repairs, reference_frames=frames))
        repair_seeks.extend((offset + t) / 90000 for t in edits)
        repair_seeks.extend((offset + t) / 90000 for t in pts_repairs)
        # 尾部两轨可能错开。回退到两轨仍有包的位置，解码窗口覆盖较长一轨的尾端。
        last_common = min(max(t.pts) for t in tracks.values())
        base_seeks.append(max(0.0, (offset + min(duration - 90000, last_common - 9000)) / 90000))
        offset += duration
    pulse("remux" if len(items) == 1 else "join")
    try:
        written = _mux(av, items, candidate, pulse, faststart=False,
                       moov_size=reserved_moov_size(sum(total.values())))
    except _MoovReservationOverflow:
        candidate.unlink(missing_ok=True)
        written = _mux(av, items, candidate, pulse, faststart=True, moov_size=None)
    pulse("verify")
    if dict(written) != dict(total):
        raise PayloadMismatch("写入包计数不一致")
    check_mp4_index(candidate)
    _check_moov_counts(av, candidate, total)
    for t, span in patched_windows:
        pulse("decode")
        decode(tools, candidate, t, strict=True, audio=first[5], duration=span)
    seeks = sorted(set(base_seeks) | set(sample_repair_seeks(repair_seeks, window_sec=2.0, limit=6)))
    for t in seeks:
        pulse("decode")
        diagnostics["decode"] += decode(tools, candidate, t, strict=False, audio=first[5])
    return dict(duration_sec=offset / 90000, has_audio=first[5], resolution=f"{first[1]}x{first[2]}",
                kept_counts=dict(total), parts=records, diagnostics=dict(+diagnostics))


def _to_ticks(value, time_base):
    if value is None or time_base is None:
        return None
    return round(Fraction(int(value)) * time_base / TB)


def _mux_simulator_single_pass(av, paths, candidate, pulse, *, faststart=False, moov_size=None):
    """单趟顺序读取各已核验模拟器分段，直接以 90kHz 统一时间基单调顺延写入标准 MP4。"""
    options = {"movie_timescale": "90000", "use_editlist": "1"}
    use_moov_size = bool(moov_size) and not faststart
    if use_moov_size:
        options["moov_size"] = str(int(moov_size))
    elif faststart:
        options["movflags"] = "+faststart"
    written = Counter()
    records = []
    seeks = [0.0]
    offset = 0
    with av.open(str(paths[0])) as first_src:
        dest = av.open(str(candidate), "w", options=options)
        closed = False
        try:
            targets = {s.type: dest.add_stream(template=s) for s in first_src.streams if s.type in ("video", "audio")}
            if len(paths) > 1:
                targets["video"].codec_context.codec_tag = "avc3"
            for idx, path in enumerate(paths):
                if idx > 0:
                    seeks.append(max(0.0, offset / 90000 - 0.5))
                seg_offset = offset
                seg_counts = Counter()
                base_ts = None
                last_dts = {}
                last_dur = {}
                max_end = 0
                last_pts_by_kind = {}
                with av.open(str(path)) as src:
                    stream_map = {s.type: s for s in src.streams if s.type in targets}
                    check(set(stream_map) == set(targets), "分段轨道数量不一致")
                    for pkt in src.demux(*stream_map.values()):
                        if not pkt.size or pkt.dts is None:
                            continue
                        pulse()
                        kind = pkt.stream.type
                        tb = pkt.time_base or pkt.stream.time_base
                        raw_dts = _to_ticks(pkt.dts, tb)
                        raw_pts = _to_ticks(pkt.pts, tb) if pkt.pts is not None else raw_dts
                        raw_dur = _to_ticks(pkt.duration, tb) if pkt.duration else 0
                        check(raw_dts is not None and raw_pts is not None, "分段媒体包缺少时间戳")
                        if base_ts is None:
                            base_ts = min(raw_dts, raw_pts)
                        rel_dts = max(0, raw_dts - base_ts)
                        rel_pts = max(rel_dts, raw_pts - base_ts)
                        prev = last_dts.get(kind)
                        if prev is not None and rel_dts <= prev:
                            rel_dts = prev + 1
                            if rel_pts < rel_dts:
                                rel_pts = rel_dts
                        dur = raw_dur if raw_dur and raw_dur > 0 else last_dur.get(kind, 1920 if kind == "audio" else 3000)
                        last_dts[kind] = rel_dts
                        last_dur[kind] = dur
                        last_pts_by_kind[kind] = rel_pts
                        if rel_pts + dur > max_end:
                            max_end = rel_pts + dur
                        if rel_dts + dur > max_end:
                            max_end = rel_dts + dur
                        pkt.stream = targets[kind]
                        pkt.time_base = TB
                        pkt.dts = seg_offset + rel_dts
                        pkt.pts = seg_offset + rel_pts
                        pkt.duration = dur
                        dest.mux(pkt)
                        written[kind] += 1
                        seg_counts[kind] += 1
                check(seg_counts["video"] > 0, "分段缺少有效视频包")
                if "audio" in targets:
                    check(seg_counts["audio"] > 0, "分段缺少有效音频包")
                seg_written_ticks = max(max_end, 1)
                last_common = min(last_pts_by_kind.values())
                seeks.append(max(0.0, (seg_offset + min(seg_written_ticks - 90000, last_common - 9000)) / 90000))
                offset = seg_offset + seg_written_ticks
                records.append(dict(
                    media_offset_sec=round(seg_offset / 90000, 6),
                    written_duration_sec=round(seg_written_ticks / 90000, 6),
                    kept_counts=dict(seg_counts),
                ))
            if faststart:
                pulse("faststart")
                with _faststart_io_heartbeat(pulse):
                    dest.close()
                closed = True
            elif use_moov_size:
                try:
                    dest.close()
                except ValueError as exc:
                    if isinstance(exc, MediaInvalid):
                        raise
                    raise _MoovReservationOverflow(str(exc)) from exc
                finally:
                    closed = True
            else:
                dest.close()
                closed = True
        finally:
            if not closed:
                try:
                    dest.close()
                except Exception:
                    pass
    return written, records, offset, seeks


def finalize_simulator(av, tools, paths, work, pulse):
    """模拟器收尾单趟流式无损封装：只读头部校验同构签名，跳过 FLV 预扫，单趟直出标准 MP4。"""
    check(0 < len(paths) <= MAX_PARTS, "源段数量超过预算")
    check(len(paths) == 1 or sum(p.stat().st_size for p in paths) <= VOLUME_MAX_BYTES, "合卷超过预算")
    candidate = work / "candidate.mp4"
    first = None
    est_duration_sec = 0.0
    for path in paths:
        pulse("header")
        with av.open(str(path)) as container:
            sig = simulator_signature(container)
            if container.duration and container.duration > 0:
                est_duration_sec += container.duration / 1_000_000.0
            else:
                est_duration_sec += 1800.0
        if first is None:
            first = sig
        check(sig == first, "卷内编码签名不一致")
    # 典型 30fps 视频 + 47fps AAC 约 77 包/秒，按 120 包/秒估算 moov 预留；极高帧率溢出时自动回退 +faststart。
    est_packets = max(2048, int(est_duration_sec * 120) + len(paths) * 256)
    pulse("remux" if len(paths) == 1 else "join")
    try:
        written, records, offset, seeks = _mux_simulator_single_pass(
            av, paths, candidate, pulse, faststart=False, moov_size=reserved_moov_size(est_packets),
        )
    except _MoovReservationOverflow:
        candidate.unlink(missing_ok=True)
        written, records, offset, seeks = _mux_simulator_single_pass(
            av, paths, candidate, pulse, faststart=True, moov_size=None,
        )
    pulse("verify")
    check_mp4_index(candidate)
    _check_moov_counts(av, candidate, written)
    diagnostics = Counter()
    for t in sorted(set(seeks)):
        pulse("decode")
        diagnostics["decode"] += decode(tools, candidate, t, strict=False, audio=first[5])
    return dict(
        duration_sec=offset / 90000,
        has_audio=first[5],
        resolution=f"{first[1]}x{first[2]}",
        signature=list(first),
        kept_counts=dict(written),
        parts=records,
        diagnostics=dict(+diagnostics),
    )
