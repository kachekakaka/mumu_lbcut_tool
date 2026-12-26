"""按实际轨道核验切片。独立命令行仍要求双轨，调度录制可保留纯视频。"""
from dataclasses import dataclass, field
import json
import logging
import math
import os
import tempfile
import time
import shutil
import sys
from contextvars import ContextVar
from pathlib import Path
from src.mvp.dep_manager import DependencyManager

from src.worker.executor import run_command

logger = logging.getLogger(__name__)
media_trace = ContextVar("media_trace", default=None)
PROBE_TIMEOUT = 45.0
REMUX_TIMEOUT = 180.0
DECODE_TIMEOUT = 45.0
VIDEO_TIMING = ("-fps_mode:v", "passthrough", "-enc_time_base:v", "demux")


class InvalidMedia(ValueError):
    """明确的容器、轨道或解码失败。路径、身份和修复前后比对失败不能套用。"""

    def __init__(self, message, step):
        super().__init__(message)
        self.media_step = step


def problem(exc, stage="读取原片"):
    if getattr(exc, "failure", None):
        return exc.failure
    code = getattr(exc, "winerror", None) or getattr(exc, "errno", None)
    if isinstance(exc, TimeoutError):
        kind = "timeout"
    elif isinstance(exc, OSError):
        kind = "space" if code in (28, 112, 39) else "io"
    elif isinstance(exc, ValueError):
        kind = "invalid"
    else:
        kind = "tool"
    result = dict(stage=stage, kind=kind, code=code, detail=str(exc)[:600], at=time.time(),
                  reap=getattr(exc, "reap", None))
    if isinstance(exc, InvalidMedia):
        result["media_step"] = exc.media_step
    return result


def _run_media(cmd, stage, timeout):
    start, mono = time.time(), time.monotonic()
    record = dict(stage=stage, started=start, limit=timeout)
    try:
        output = run_command(cmd, timeout=timeout, isolate_console=True)
        record.update(exit_code=output.exit_code, exited_at=time.time())
        if output.exit_code != 0:
            # 非零退出也可能是资源不足或文件占用。仅明确的媒体错误才结束重试。
            message = output.stderr.strip()
            detail = message if len(message)<=400 else message[:240]+" … "+message[-155:]
            error = InvalidMedia(f"{stage}失败（退出码 {output.exit_code}）：{detail}", "media_command")
            audio_damage = (stage.startswith(("音频轨", "音视频轨", "修复音频")) and
                            ("error decoding aac frame header" in message.lower()
                             or "error submitting packet to decoder" in message.lower()
                             and output.exit_code in (-50531338,4244435958,-1094995529,3199971767)))
            if not audio_damage and not any(key in output.stderr.lower() for key in (
                    "invalid data", "corrupt", "error while decoding", "matches no streams",
                    "moov atom not found", "empty output", "invalid nal", "decoding error")):
                error = OSError(str(error))
            raise error
        return output
    except Exception as exc:
        record.update(problem(exc, stage))
        if isinstance(exc, FileNotFoundError):
            record["kind"] = "tool"
        if isinstance(exc, TimeoutError):
            record["timeout_at"] = getattr(exc, "timed_out_at", time.time())
        exc.failure = record
        raise
    finally:
        record.update(ended=time.time(), elapsed=time.monotonic()-mono)
        if media_trace.get() is not None:
            media_trace.get().append(record)
        logger.info("媒体命令 %s", record)


@dataclass
class SegmentValidationResult:
    is_valid: bool
    has_video: bool
    has_audio: bool
    duration: float = 0.0
    size_mb: float = 0.0
    reject_reason: str = ""
    # 相对于容器起点的实际轨道区间，供 FFmpeg 的输入端 -ss 使用。
    track_bounds: dict[str, tuple[float, float]] = field(default_factory=dict)
    # 只有实际轨道首尾均已解码的文件才带这份身份。
    decoded_file: tuple[int, int, int, int] | None = None
    failure: dict | None = None
    cleanup: dict | None = None
    audio_action: str = ""
    warnings: list[str] = field(default_factory=list)
    video_packets: int | None = None
    # 与隔离 PyAV 子进程 simulator_signature() 逐字节同构的轨道头部签名。
    signature: tuple | None = None
    is_standard_mp4: bool = False
    verified_path: Path | None = None


def _parse_ffprobe_extradata(dump: str | None) -> bytes:
    """将 ffprobe -show_data 的 hexdump 文本解析为原始 extradata 字节串。"""
    if not dump or not isinstance(dump, str):
        return b""
    chunks: list[str] = []
    for line in dump.splitlines():
        if ":" not in line:
            continue
        _, _, rest = line.partition(":")
        hex_part = rest[:41]
        for token in hex_part.split():
            if len(token) in (2, 4) and all(c in "0123456789abcdefABCDEF" for c in token):
                chunks.append(token)
    if not chunks:
        return b""
    try:
        return bytes.fromhex("".join(chunks))
    except ValueError:
        return b""


def _extract_simulator_signature(streams: list[dict]) -> tuple | None:
    """从单次 ffprobe 轨道元数据提取与 PyAV simulator_signature() 完全同构的 10 元编码签名。"""
    videos = [s for s in streams if s.get("codec_type") == "video"]
    audios = [s for s in streams if s.get("codec_type") == "audio"]
    if len(videos) != 1 or len(audios) > 1:
        return None
    v = videos[0]
    a = audios[0] if audios else None
    v_codec = str(v.get("codec_name") or "").lower()
    try:
        width = int(v.get("width") or 0)
        height = int(v.get("height") or 0)
    except (TypeError, ValueError):
        return None
    v_extra = _parse_ffprobe_extradata(v.get("extradata"))
    if v_codec != "h264" or width <= 0 or height <= 0 or not v_extra:
        return None
    nal_len = (v_extra[4] & 3) + 1 if len(v_extra) >= 5 and v_extra[0] == 1 else 0
    if a is not None:
        a_codec = str(a.get("codec_name") or "").lower()
        try:
            sample_rate = int(a.get("sample_rate") or 0)
            channels = int(a.get("channels") or 0)
        except (TypeError, ValueError):
            return None
        if a_codec != "aac" or sample_rate <= 0 or channels <= 0:
            return None
        a_extra_hex = _parse_ffprobe_extradata(a.get("extradata")).hex()
        return (v_codec, width, height, v_extra.hex(), nal_len, True, a_codec, a_extra_hex, sample_rate, channels)
    return (v_codec, width, height, v_extra.hex(), nal_len, False, "", "", 0, 0)


def _track_bounds(streams, container):
    bounds = {}
    for kind in ("video", "audio"):
        track = next((s for s in streams if s.get("codec_type") == kind), {})
        try:
            start = float(track["start_time"]) - float(container["start_time"])
            end = start + float(track["duration"])
        except (KeyError, TypeError, ValueError):
            continue
        if math.isfinite(start) and math.isfinite(end) and end > max(0.0, start):
            bounds[kind] = (max(0.0, start), end)
    return bounds


def verify_segment_file(file_path: Path,
                        ffprobe_exe: Path | None = None, timeout: float = PROBE_TIMEOUT,
                        *, require_mp4: bool = False, allow_video_only: bool = False,
                        fragment_end=None) -> SegmentValidationResult:
    """校验切片容器与音视频轨道元数据；元完整不代表逐帧解码保证。"""
    result = SegmentValidationResult(False, False, False)
    try:
        size = file_path.stat().st_size
    except OSError as exc:
        result.reject_reason = f"文件不存在或不可读取: {exc}"
        result.failure = problem(exc)
        return result
    result.size_mb = size / (1024 * 1024)
    if size == 0:
        result.reject_reason = "零字节空文件，写入截断"
        return result
    try:
        probe = ffprobe_exe or DependencyManager().get_media_tools().ffprobe
    except (OSError, RuntimeError) as exc:
        result.reject_reason = f"固定媒体工具不可用：{exc}"
        result.failure = problem(exc, "查找媒体工具")
        return result
    cmd = [str(probe), "-v", "error"]
    if require_mp4:
        cmd += ["-f", "mp4"]
    if fragment_end:
        cmd += ["-end", str(fragment_end)]
    cmd += ["-show_data", "-show_entries",
           "stream=codec_type,codec_name,width,height,sample_rate,channels,extradata,start_time,duration,nb_frames:format=start_time,duration,size",
           "-of", "json", ("subfile:" if fragment_end else "") + str(file_path)]
    try:
        output = _run_media(cmd, "媒体信息探测", timeout)
        data = json.loads(output.stdout)
        streams = data.get("streams", [])
        result.has_video = any(s.get("codec_type") == "video" for s in streams)
        result.has_audio = any(s.get("codec_type") == "audio" for s in streams)
        frames = next((s.get("nb_frames") for s in streams if s.get("codec_type") == "video"), None)
        if str(frames).isdecimal():
            result.video_packets = int(frames)
        container = data.get("format", {})
        result.duration = float(container.get("duration", 0))
        result.track_bounds = _track_bounds(streams, container)
        result.signature = _extract_simulator_signature(streams)
        if not result.has_video:
            result.reject_reason = "视频轨缺失"
        elif not result.has_audio and (not allow_video_only or not all(s.get("codec_type") for s in streams)):
            result.reject_reason = "音频轨缺失"
        elif not result.has_audio and "video" not in result.track_bounds:
            result.reject_reason = "纯视频轨道的起止时间无法确认"
        elif not math.isfinite(result.duration) or result.duration <= 0:
            result.reject_reason = "媒体时长无效"
        elif any(s.get("nb_frames") == "0" for s in streams if s.get("codec_type") in ("video", "audio")):
            result.reject_reason = "必需轨道没有有效媒体帧"
        else:
            result.is_valid = True
    except Exception as exc:
        result.reject_reason = f"ffprobe 检测异常: {exc}"
        result.failure = problem(exc, "媒体信息探测")
    if not result.is_valid and not result.failure:
        result.failure = problem(InvalidMedia(result.reject_reason, "tracks"), "媒体信息探测")
    return result


def _inspect_mp4_fragments(path: Path, salvage: bool) -> tuple[bool, int | None, bool]:
    """扫描顶层箱体：返回 (is_fragmented, valid_end, truncated)。完整封口 fMP4（含 mfra 尾箱）truncated=False。"""
    size = path.stat().st_size
    end = 0
    pending = fragmented = False
    with path.open("rb") as stream:
        while stream.tell() < size:
            offset = stream.tell()
            header = stream.read(8)
            if len(header) < 8:
                break
            length, kind = int.from_bytes(header[:4], "big"), header[4:]
            header_size = 8
            if length == 1:
                length = int.from_bytes(stream.read(8), "big")
                header_size = 16
            if kind == b"moof":
                fragmented = True
            if length < header_size or offset + length > size:
                break
            if pending:
                if kind != b"mdat":
                    break
                end = offset + length
            pending = kind == b"moof"
            stream.seek(offset + length)
        else:
            if not pending:
                if fragmented:
                    if not end:
                        raise InvalidMedia("切片尚无可交付的完整音视频，或封口不完整", "container")
                    return True, end, False
                return False, None, False
    if not salvage or not end:
        raise InvalidMedia("切片尚无可交付的完整音视频，或封口不完整", "container")
    return True, end, True


def _fragment_end(path: Path, salvage: bool) -> int | None:
    """仅承认完整的 moof + mdat；普通 MP4 表示上次已原子提交，可重复核验。"""
    fragmented, end, _ = _inspect_mp4_fragments(path, salvage)
    return end if fragmented else None


def fragment_end(path: Path, salvage: bool = False) -> int | None:
    """公开查询 fMP4 末尾完整片段字节边界（普通 MP4 返回 None）。"""
    return _fragment_end(path, salvage)


def _decode_window(ffmpeg, path, offset, edge_label, tracks, timeout, *, duration=2.0):
    """在单一解码窗口内校验一个或多个轨道（正常双轨合并为一次进程）。"""
    maps = []
    timing = []
    for _, selector, _label, _metric in tracks:
        maps += ["-map", f"0:{selector}:0"]
        if selector == "v":
            timing = list(VIDEO_TIMING)
    desc = "音视频" if len(tracks) > 1 else tracks[0][2]
    stage = f"{desc}轨{edge_label}解码（{offset:.3f} 秒）"
    output = _run_media([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-ss", str(offset),
                         "-i", str(path), "-t", f"{duration:g}", *maps, *timing,
                         "-abort_on", "empty_output_stream", "-progress", "pipe:1",
                         "-f", "null", "-"], stage, timeout)
    for _, _, label, metric in tracks:
        values = (line.partition("=")[2].strip() for line in output.stdout.splitlines()
                  if line.startswith(metric + "="))
        if not any(v.isdecimal() and int(v) > 0 for v in values):
            track_stage = f"{label}轨{edge_label}解码（{offset:.3f} 秒）"
            error = InvalidMedia(f"{track_stage}没有有效输出", "decode")
            error.failure = problem(error, track_stage)
            raise error


def _decode_dual_with_fallback(ffmpeg, path, offset, v_offset, a_offset, edge_label,
                               video_spec, audio_spec, timeout, *, duration=2.0):
    """健康切片一次音画合一解码；遇媒体损坏时自动回退单轨复验以精确定位损坏轨。"""
    try:
        _decode_window(ffmpeg, path, offset, edge_label, (video_spec, audio_spec), timeout, duration=duration)
    except InvalidMedia:
        _decode_window(ffmpeg, path, v_offset, edge_label, (video_spec,), timeout)
        _decode_window(ffmpeg, path, a_offset, edge_label, (audio_spec,), timeout)
        raise


def _decode_track_edges(ffmpeg, path, result, timeout):
    bounds = result.track_bounds
    if len(bounds) == 2:
        video, audio = bounds["video"], bounds["audio"]
        if min(video[1], audio[1]) <= max(video[0], audio[0]):
            raise InvalidMedia("音视频两轨没有共同的播放区间", "tracks")
    video_spec = ("video", "v", "视频", "frame")
    audio_spec = ("audio", "a", "音频", "out_time_us")
    v_start, v_end = bounds.get("video", (0.0, result.duration))
    v_tail = max(v_start, v_end - 2)
    if not result.has_audio:
        edges = [(v_start, "起点")]
        if v_tail != v_start:
            edges.append((v_tail, "末尾"))
        for offset, label in edges:
            _decode_window(ffmpeg, path, offset, label, (video_spec,), timeout)
        return

    a_start, a_end = bounds.get("audio", (0.0, result.duration))
    a_tail = max(a_start, a_end - 2)
    # 起点与末尾分别在两轨窗口基本对齐（<=0.5s）时合并为单次双轨解码，失败时回退单轨定位；错开时各自独立核验。
    if abs(v_start - a_start) <= 0.5:
        start_offset = min(v_start, a_start)
        start_span = max(2.0, max(v_start, a_start) - start_offset + 2.0)
        _decode_dual_with_fallback(ffmpeg, path, start_offset, v_start, a_start,
                                   "起点", video_spec, audio_spec, timeout, duration=start_span)
    else:
        _decode_window(ffmpeg, path, v_start, "起点", (video_spec,), timeout)
        _decode_window(ffmpeg, path, a_start, "起点", (audio_spec,), timeout)

    if abs(v_tail - a_tail) <= 0.5:
        tail = min(v_tail, a_tail)
        tail_span = max(2.0, max(v_end, a_end) - tail + 0.1)
        if abs(tail - min(v_start, a_start)) > 0.05 or abs(v_start - a_start) > 0.5:
            _decode_dual_with_fallback(ffmpeg, path, tail, v_tail, a_tail,
                                       "末尾", video_spec, audio_spec, timeout, duration=tail_span)
    else:
        if v_tail != v_start:
            _decode_window(ffmpeg, path, v_tail, "末尾", (video_spec,), timeout)
        if a_tail != a_start:
            _decode_window(ffmpeg, path, a_tail, "末尾", (audio_spec,), timeout)


def media_file_identity(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def verify_playable_mp4(path, ffprobe_exe, *, timeout=PROBE_TIMEOUT, decode_timeout=DECODE_TIMEOUT,
                        allow_video_only=False, require_audio=False):
    """对已停止写入的文件只读核验。已有音轨不能因转封装失败静默丢失。"""
    before = media_file_identity(path)
    result = verify_segment_file(path, ffprobe_exe=ffprobe_exe, require_mp4=True, timeout=timeout,
                                 allow_video_only=allow_video_only and not require_audio)
    if not result.is_valid:
        error = ValueError(result.reject_reason)
        error.failure = result.failure
        raise error
    probe = Path(ffprobe_exe)
    _decode_track_edges(str(probe.with_name("ffmpeg" + probe.suffix)), path, result, decode_timeout)
    if media_file_identity(path) != before:
        raise ValueError("校验期间原片已变化")
    result.decoded_file = before
    if not result.has_audio:
        result.warnings.append("缺音轨")
    elif len(result.track_bounds) == 2:
        (v0,v1),(a0,a1) = result.track_bounds["video"],result.track_bounds["audio"]
        # 忽略正常首包和切片边界的微小偏差，只提示有起止依据的缺口。
        for lower,upper in ((v0,min(a0,v1)),(max(v0,a1),v1)):
            if upper-lower > .5:
                result.warnings.append(f"疑似局部缺音 {lower:.3f}～{upper:.3f} 秒")
    else:
        result.warnings.append("音轨覆盖范围未知")
    return result


def make_copy(path, tmp, probe, end, remux_timeout, *, audio=True):
    """调用方独占创建副本。普通 MP4 也不与历史原件共享文件身份。"""
    if end is None:
        shutil.copyfile(path, tmp)
        return
    if not end:
        raise InvalidMedia("切片没有完整的媒体片段", "container")
    ffmpeg = str(probe.with_name("ffmpeg" + probe.suffix))
    # 只开放最后一个完整 mdat 以前的字节，保留没有关键帧标记的 AAC 首包。
    _run_media([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-y", "-end", str(end),
                "-i", "subfile:" + str(path.resolve()), "-map", "0:v:0",
                *(["-map","0:a:0","-copyinkf:a:0"] if audio else ["-an"]),
                "-c", "copy", "-f", "mp4", str(tmp)], "MP4 转封装", remux_timeout)


def _video_packets(probe, path, end, timeout):
    args = ["-end",str(end)] if end else []
    out = _run_media([str(probe),"-v","error",*args,"-select_streams","v:0","-show_packets",
        "-show_entries","packet=pts_time,dts_time,duration_time,size,flags","-of","csv=p=0",
        ("subfile:" if end else "") + str(path)], "修复后核对视频包", timeout)
    if not out.stdout.strip():
        raise ValueError("原视频包不完整，保留原件待核对")
    if out.stderr.strip():
        logger.warning("视频包表探测诊断 %d 行，继续逐包核对", len(out.stderr.splitlines()))
    for line in out.stdout.splitlines():
        if line:
            fields = line.split(",")
            if (len(fields) != 5 or not fields[3].isdecimal() or int(fields[3]) <= 0
                    or not fields[4] or "C" in fields[4]):
                raise ValueError("原视频包不完整，保留原件待核对")
            yield fields


def _same_video(probe, source, copy, end, timeout, *counts):
    """异常音轨修复后逐包核对，不接受被截短、关键帧或视频时间轴改变的副本。"""
    previous = raw_previous = None
    count = 0
    for raw, saved in zip(_video_packets(probe,source,end,timeout),
                          _video_packets(probe,copy,None,timeout), strict=True):
        if (raw[3:] != saved[3:]
                or not all(math.isfinite(float(x)) and abs(float(x)-float(y)) <= .002
                           for x,y in zip(raw[:3],saved[:3]))
                or raw_previous is not None and float(raw[1]) <= raw_previous
                or previous is not None and float(saved[1]) <= previous):
            raise ValueError("修复前后的视频包、关键帧或时间戳不一致")
        count += 1
        raw_previous = float(raw[1])
        previous = float(saved[1])
    if not count or any(n is not None and count != n for n in counts):
        raise ValueError("修复前后的视频包计数不一致")


def _managed_copy(path, work, probe, end, timeout, remux_timeout, decode_timeout, resume, save):
    ffmpeg = str(probe.with_name("ffmpeg" + probe.suffix))
    state = dict(resume or {})
    def remember(stage, **values):
        state.update(values,stage=stage)
        save(dict(state))
    if not state:
        original = verify_segment_file(path,probe,timeout,require_mp4=True,allow_video_only=True,fragment_end=end)
        if not original.is_valid:
            error = ValueError(original.reject_reason)
            error.failure = original.failure
            raise error
        make_copy(path,work,probe,end,remux_timeout,audio=original.has_audio)
        remember("copied", audio=original.has_audio, bounds=original.track_bounds, fragment_end=end,
                 video_packets=original.video_packets)
    if state["stage"] == "copied":
        try:
            return verify_playable_mp4(work,probe,timeout=timeout,decode_timeout=decode_timeout,
                allow_video_only=True,require_audio=state["audio"])
        except ValueError as exc:
            failure = problem(exc)
            if not state["audio"] or failure["kind"] != "invalid" or not failure["stage"].startswith("音频轨"):
                raise
            remember("repair",preserve=failure["detail"])
    # 仅在确凿的音频解码错误后进入，先登记原件保留，再覆盖本次独占副本。
    input_args = ["-end",str(end),"-i","subfile:"+str(path)] if end else ["-i", str(path)]
    common = [ffmpeg,"-nostdin","-v","error","-threads","1","-y"]
    if state["stage"] in ("repair","repaired"):
        try:
            if state["stage"] == "repair":
                _run_media([*common,"-err_detect","ignore_err",*input_args,"-map","0:v:0","-map","0:a:0",
                    "-c:v","copy","-c:a","aac","-f","mp4",str(work)],"修复音频",remux_timeout)
                remember("repaired")
            result = verify_playable_mp4(work,probe,timeout=timeout,decode_timeout=decode_timeout)
            old = state["bounds"].get("audio")
            audio = result.track_bounds.get("audio")
            if not old or not audio or max(abs(x-y) for x,y in zip(old,audio)) > .5:
                raise ValueError("修复后的音轨对齐或覆盖无法确认")
            _same_video(probe,path,work,end,remux_timeout,state.get("video_packets"),result.video_packets)
        except ValueError as exc:
            failure = problem(exc)
            if failure["kind"] != "invalid" or failure["stage"].startswith("视频轨"):
                raise
            remember("remove_audio",repair_error=str(exc))
        else:
            result.audio_action = "已修复音轨，原件已保留"
            return result
    if state["stage"] == "remove_audio":
        _run_media([*common,"-xerror",*input_args,"-map","0:v:0","-an","-c:v","copy",
                    "-f","mp4",str(work)],"制作纯视频副本",remux_timeout)
        remember("video_only")
    result = verify_playable_mp4(work,probe,timeout=timeout,decode_timeout=decode_timeout,allow_video_only=True)
    if result.has_audio:
        raise ValueError("纯视频交付副本仍有音轨")
    _same_video(probe,path,work,end,remux_timeout,state.get("video_packets"),result.video_packets)
    _run_media([*common,"-xerror","-i",str(work),"-map","0:v:0","-abort_on","empty_output_stream",
                *VIDEO_TIMING,"-f","null","-"], "纯视频副本完整解码",max(remux_timeout,result.duration*2+30))
    result.audio_action = "音轨无法修复，使用已验纯视频副本，原件已保留"
    return result


def prepare_staged_mp4(path, ffprobe_exe=None, *, salvage=False, timeout=PROBE_TIMEOUT,
                       remux_timeout=REMUX_TIMEOUT, decode_timeout=DECODE_TIMEOUT,
                       work_factory=None, work_path=None, resume=None, save=None):
    """1A 零写盘放大核验：完整 fMP4/MP4 就地核验不生成全片副本；仅音轨损坏或断电残尾按需懒建修复副本。"""
    path = Path(path)
    original = path.stat()
    if resume:
        end = resume["fragment_end"]
        fragmented = end is not None
        truncated = True
    else:
        fragmented, end, truncated = _inspect_mp4_fragments(path, salvage)
    probe = Path(ffprobe_exe or DependencyManager().get_media_tools().ffprobe)
    save_fn = save or (lambda state: None)

    def ensure_work():
        nonlocal work_path
        if work_path is None:
            if work_factory is None:
                raise ValueError("需要修复副本但未提供工作文件构造器")
            work_path = Path(work_factory())
        return work_path

    # 已有断点续传或断电截断（尾部存在未写完的半截 box）时，必须通过独占工作副本生成标准 MP4。
    if resume or truncated:
        work = ensure_work()
        result = _managed_copy(path, work, probe, end, timeout, remux_timeout, decode_timeout, resume, save_fn)
        result.is_standard_mp4 = True
        result.verified_path = work
    else:
        # 完整标准 MP4（not fragmented）或完整未截断 fMP4（含 mfra 尾箱）：直接就地探测＋首尾解码，零磁盘拷贝。
        probe_res = verify_segment_file(path, probe, timeout, require_mp4=True, allow_video_only=True)
        if not probe_res.is_valid:
            error = ValueError(probe_res.reject_reason)
            error.failure = probe_res.failure
            raise error
        try:
            result = verify_playable_mp4(
                path, probe, timeout=timeout, decode_timeout=decode_timeout,
                allow_video_only=True, require_audio=probe_res.has_audio,
            )
            result.is_standard_mp4 = (not fragmented)
            result.verified_path = path
        except ValueError as exc:
            failure = problem(exc)
            if not probe_res.has_audio or failure["kind"] != "invalid" or not failure["stage"].startswith("音频轨"):
                raise
            # 确凿音频轨损坏时才懒建修复副本并复用音频修复／纯视频兜底链。
            work = ensure_work()
            repair_state = dict(
                stage="repair",
                audio=probe_res.has_audio,
                bounds=probe_res.track_bounds,
                fragment_end=end,
                video_packets=probe_res.video_packets,
                preserve=failure["detail"],
            )
            save_fn(dict(repair_state))
            result = _managed_copy(path, work, probe, end, timeout, remux_timeout, decode_timeout, repair_state, save_fn)
            result.is_standard_mp4 = True
            result.verified_path = work

    after = path.stat()
    if not os.path.samestat(original, after) or (original.st_size, original.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError("整理期间原片已变化")
    return result


def prepare_recorded_mp4(path, ffprobe_exe=None, *, salvage=False, timeout=PROBE_TIMEOUT,
                         remux_timeout=REMUX_TIMEOUT, decode_timeout=DECODE_TIMEOUT, work_path=None,
                         resume=None, save=None):
    """有登记副本时只整理和核验，发布、清理均由调度台账决定。"""
    original = path.stat()
    end = resume["fragment_end"] if resume else _fragment_end(path, salvage)
    probe = Path(ffprobe_exe or DependencyManager().get_media_tools().ffprobe)
    tmp = None
    try:
        check_path = path
        if work_path is not None:
            check_path = work_path
            result = _managed_copy(path,check_path,probe,end,timeout,remux_timeout,decode_timeout,
                                   resume,save or (lambda state: None))
        elif end is not None:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.stem}-", suffix=".remux.tmp", delete=False) as out:
                tmp = Path(out.name)
            make_copy(path, tmp, probe, end, remux_timeout)
            check_path = tmp
        if work_path is None:
            result = verify_playable_mp4(check_path, probe, timeout=timeout, decode_timeout=decode_timeout)
        after = path.stat()
        if not os.path.samestat(original, after) or (original.st_size, original.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("整理期间原片已变化")
        if tmp:
            os.replace(tmp, path)
            tmp = None
        if "video" in result.track_bounds and "audio" in result.track_bounds:
            video_start, video_end = result.track_bounds["video"]
            audio_start, audio_end = result.track_bounds["audio"]
            duration_delta = (audio_end - audio_start) - (video_end - video_start)
            logger.info("切片双轨首尾解码通过 %s 视频终点 %.3f 秒，音频终点 %.3f 秒，"
                        "终点差 %+.3f 秒，时长差 %+.3f 秒（音频减视频）",
                        path.name, video_end, audio_end, audio_end - video_end, duration_delta)
        return result
    finally:
        if tmp:
            primary = sys.exc_info()[1]
            if not primary or (problem(primary).get("reap") or {}).get("exited", True):
                try:
                    tmp.unlink(missing_ok=True)
                except OSError as exc:
                    if primary is not None:
                        primary.cleanup = problem(exc, "清理副本")
                    logger.warning("保留待清理的副本 %s：%s", tmp, exc)


def finalize_segment(raw_path: Path, target_path: Path, ffprobe_exe: Path | None = None,
                     timeout: float = PROBE_TIMEOUT, *, fragmented=False, salvage=False):
    """成功时无覆盖归档；失败保留原始路径和证据，绝不删除已有产物。"""
    if fragmented:
        try:
            result = prepare_recorded_mp4(raw_path, ffprobe_exe, salvage=salvage, timeout=timeout)
        except Exception as exc:
            return False, raw_path, SegmentValidationResult(False, False, False, reject_reason=f"切片整理失败：{exc}",
                failure=problem(exc), cleanup=getattr(exc, "cleanup", None))
    else:
        result = verify_segment_file(raw_path, ffprobe_exe=ffprobe_exe, timeout=timeout)
    if not result.is_valid:
        return False, raw_path, result
    target_path.parent.mkdir(parents=True, exist_ok=True)
    if raw_path.resolve() == target_path.resolve():
        return True, raw_path, result
    try:
        # 同目录硬链接创建是原子的：已存在目标必然失败，不存在检查/替换窗口。
        os.link(raw_path, target_path)
        try:
            raw_path.unlink()
        except OSError:
            # 两个名字指向同一有效产物，保留原始名字比误删数据更安全。
            logger.warning("归档成功但原始名字未移除: %s", raw_path)
        return True, target_path, result
    except OSError as exc:
        result.is_valid = False
        result.reject_reason = f"归档失败（目标已存在或不支持无覆盖链接），原文件保留: {exc}"
        return False, raw_path, result
