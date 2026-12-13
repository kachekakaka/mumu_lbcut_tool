"""切片双轨/容器校验与不覆盖归档；短尾片大小不是完整性判据。"""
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
PROBE_TIMEOUT = 15.0
REMUX_TIMEOUT = 180.0
DECODE_TIMEOUT = 15.0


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
    return dict(stage=stage, kind=kind, code=code, detail=str(exc)[:600], at=time.time(),
                reap=getattr(exc, "reap", None))


def _run_media(cmd, stage, timeout):
    start, mono = time.time(), time.monotonic()
    record = dict(stage=stage, started=start, limit=timeout)
    try:
        output = run_command(cmd, timeout=timeout, isolate_console=True)
        record.update(exit_code=output.exit_code, exited_at=time.time())
        if output.exit_code != 0:
            # 非零退出也可能是资源不足或文件占用。仅明确的媒体错误才结束重试。
            detail = output.stderr.strip()[-400:]
            error = ValueError(f"{stage}失败（退出码 {output.exit_code}）：{detail}")
            if not any(key in output.stderr.lower() for key in (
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
    # 只有音视频首尾均已解码的文件才带这份身份，供调度端识别同名替换。
    decoded_file: tuple[int, int, int, int] | None = None
    failure: dict | None = None
    cleanup: dict | None = None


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
                        ffprobe_exe: Path | None = None, timeout: float = 8.0,
                        *, require_mp4: bool = False) -> SegmentValidationResult:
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
    cmd += ["-show_entries",
           "stream=codec_type,codec_name,start_time,duration,nb_frames:format=start_time,duration,size",
           "-of", "json", str(file_path)]
    try:
        output = _run_media(cmd, "媒体信息探测", timeout)
        data = json.loads(output.stdout)
        streams = data.get("streams", [])
        result.has_video = any(s.get("codec_type") == "video" for s in streams)
        result.has_audio = any(s.get("codec_type") == "audio" for s in streams)
        container = data.get("format", {})
        result.duration = float(container.get("duration", 0))
        result.track_bounds = _track_bounds(streams, container)
        if not result.has_video:
            result.reject_reason = "视频轨缺失"
        elif not result.has_audio:
            result.reject_reason = "音频轨缺失"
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
        result.failure = problem(ValueError(result.reject_reason), "媒体信息探测")
    return result


def _fragment_end(path: Path, salvage: bool) -> int | None:
    """仅承认完整的 moof + mdat；普通 MP4 表示上次已原子提交，可重复核验。"""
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
                return end if fragmented else None
    if not salvage or not end:
        raise ValueError("切片尚无可交付的完整音视频，或封口不完整")
    return end


def _decode_track_edges(ffmpeg, path, result, timeout):
    bounds = result.track_bounds
    if len(bounds) == 2:
        video, audio = bounds["video"], bounds["audio"]
        if min(video[1], audio[1]) <= max(video[0], audio[0]):
            raise ValueError("音视频两轨没有共同的播放区间")
    for kind, selector, label, metric in (("video", "v", "视频", "frame"), ("audio", "a", "音频", "out_time_us")):
        # 缺少轨道时间戳时仍须在容器首尾取得真实解码输出。
        start, end = bounds.get(kind, (0.0, result.duration))
        for offset in dict.fromkeys((start, max(start, end - 2))):
            stage = f"{label}轨{'起点' if offset == start else '末尾'}解码（{offset:.3f} 秒）"
            output = _run_media([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-ss", str(offset),
                                 "-i", str(path), "-t", "2", "-map", f"0:{selector}:0",
                                 "-abort_on", "empty_output_stream", "-progress", "pipe:1",
                                 "-f", "null", "-"], stage, timeout)
            values = (line.partition("=")[2].strip() for line in output.stdout.splitlines()
                      if line.startswith(metric + "="))
            if not any(v.isdecimal() and int(v) > 0 for v in values):
                raise ValueError(f"{stage}没有有效输出")


def media_file_identity(path):
    info = path.stat()
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def verify_playable_mp4(path, ffprobe_exe, *, timeout=PROBE_TIMEOUT, decode_timeout=DECODE_TIMEOUT):
    """对已停止写入的原片只读核验。元数据通过后还须从两轨首尾解出数据。"""
    before = media_file_identity(path)
    result = verify_segment_file(path, ffprobe_exe=ffprobe_exe, require_mp4=True, timeout=timeout)
    if not result.is_valid:
        error = ValueError(result.reject_reason)
        error.failure = result.failure
        raise error
    probe = Path(ffprobe_exe)
    _decode_track_edges(str(probe.with_name("ffmpeg" + probe.suffix)), path, result, decode_timeout)
    if media_file_identity(path) != before:
        raise ValueError("校验期间原片已变化")
    result.decoded_file = before
    return result


def make_copy(path, tmp, probe, end, remux_timeout):
    """调用方独占创建副本。普通 MP4 也不与历史原件共享文件身份。"""
    if end is None:
        shutil.copyfile(path, tmp)
        return
    if not end:
        raise ValueError("切片没有完整的媒体片段")
    ffmpeg = str(probe.with_name("ffmpeg" + probe.suffix))
    # 只开放最后一个完整 mdat 以前的字节，保留没有关键帧标记的 AAC 首包。
    _run_media([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-y", "-end", str(end),
                "-i", "subfile:" + str(path.resolve()), "-map", "0:v:0", "-map", "0:a:0",
                "-c", "copy", "-copyinkf:a:0", "-f", "mp4", str(tmp)], "MP4 转封装", remux_timeout)


def prepare_recorded_mp4(path, ffprobe_exe=None, *, salvage=False, timeout=PROBE_TIMEOUT,
                         remux_timeout=REMUX_TIMEOUT, decode_timeout=DECODE_TIMEOUT, work_path=None):
    """有登记副本时只整理和核验，发布、清理均由调度台账决定。"""
    original = path.stat()
    end = _fragment_end(path, salvage)
    probe = Path(ffprobe_exe or DependencyManager().get_media_tools().ffprobe)
    tmp = None
    try:
        check_path = path
        if work_path is not None:
            check_path = work_path
            make_copy(path, check_path, probe, end, remux_timeout)
        elif end is not None:
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.stem}-", suffix=".remux.tmp", delete=False) as out:
                tmp = Path(out.name)
            make_copy(path, tmp, probe, end, remux_timeout)
            check_path = tmp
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
                     timeout: float = 8.0, *, fragmented=False, salvage=False):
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
