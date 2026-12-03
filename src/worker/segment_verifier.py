"""切片双轨/容器校验与不覆盖归档；短尾片大小不是完整性判据。"""
from dataclasses import dataclass
import json
import logging
import math
import os
import tempfile
from pathlib import Path
from src.mvp.dep_manager import DependencyManager

from src.worker.executor import run_command

logger = logging.getLogger(__name__)


@dataclass
class SegmentValidationResult:
    is_valid: bool
    has_video: bool
    has_audio: bool
    duration: float = 0.0
    size_mb: float = 0.0
    is_short_tail: bool = False
    reject_reason: str = ""


def verify_segment_file(file_path: Path, min_size_bytes: int = 0,
                        ffprobe_exe: Path | None = None, timeout: float = 8.0,
                        allow_short_tail: bool = False, *, require_mp4: bool = False) -> SegmentValidationResult:
    """元数据完整性不是逐帧解码保证；min_size_bytes 不再作为拒绝有效媒体的门槛。"""
    result = SegmentValidationResult(False, False, False, is_short_tail=allow_short_tail)
    try:
        size = file_path.stat().st_size
    except OSError as exc:
        result.reject_reason = f"文件不存在或不可读取: {exc}"
        return result
    result.size_mb = size / (1024 * 1024)
    if size == 0:
        result.reject_reason = "零字节空文件，写入截断"
        return result
    try:
        probe = ffprobe_exe or DependencyManager().get_media_tools().ffprobe
    except (OSError, RuntimeError) as exc:
        result.reject_reason = f"固定媒体工具不可用：{exc}"
        return result
    cmd = [str(probe), "-v", "error"]
    if require_mp4:
        cmd += ["-f", "mp4"]
    cmd += ["-show_entries",
           "stream=codec_type,codec_name,duration,nb_frames:format=duration,size",
           "-of", "json", str(file_path)]
    try:
        output = run_command(cmd, timeout=timeout)
        if output.exit_code != 0:
            raise ValueError(f"ffprobe 解析损坏: {output.stderr[:160]}")
        data = json.loads(output.stdout)
        streams = data.get("streams", [])
        result.has_video = any(s.get("codec_type") == "video" for s in streams)
        result.has_audio = any(s.get("codec_type") == "audio" for s in streams)
        result.duration = float(data.get("format", {}).get("duration", 0))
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


def prepare_recorded_mp4(path, ffprobe_exe=None, *, salvage=False):
    """同目录校验副本后原子提交。失败和整理途中退出均保留源片。"""
    original = path.stat()
    end = _fragment_end(path, salvage)
    probe = Path(ffprobe_exe or DependencyManager().get_media_tools().ffprobe)
    ffmpeg = str(probe.with_name("ffmpeg" + probe.suffix))
    tmp = None
    try:
        check_path = path
        if end is not None:
            if end == 0:
                raise ValueError("切片没有完整的媒体片段")
            with tempfile.NamedTemporaryFile(dir=path.parent, prefix=f".{path.stem}-", suffix=".remux.tmp", delete=False) as out:
                tmp = Path(out.name)
            # subfile 只向解复用器开放最后一个完整 mdat 以前的字节，含寻址能力。
            # scrcpy 的 AAC 包可能全部缺少关键帧标记。流复制须从首包保留音频。
            run_command([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-y", "-end", str(end),
                         "-i", "subfile:" + str(path.resolve()), "-map", "0:v:0", "-map", "0:a:0",
                         "-c", "copy", "-copyinkf:a:0", "-f", "mp4", str(tmp)], timeout=180, check=True)
            check_path = tmp
        result = verify_segment_file(check_path, ffprobe_exe=probe, require_mp4=True)
        if not result.is_valid:
            raise ValueError(result.reject_reason)
        for offset in (0, max(0, result.duration - 2)):
            decoded = run_command([ffmpeg, "-nostdin", "-v", "error", "-xerror", "-ss", str(offset),
                                   "-i", str(check_path), "-t", "2", "-map", "0:v:0", "-map", "0:a:0",
                                   "-abort_on", "empty_output_stream", "-progress", "pipe:1",
                                   "-f", "null", "-"], timeout=15, check=True)
            if not any(int(line.split("=")[1]) > 0 for line in decoded.stdout.splitlines() if line.startswith("frame=")):
                raise ValueError("切片首尾视频无法解码")
        after = path.stat()
        if not os.path.samestat(original, after) or (original.st_size, original.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError("整理期间原片已变化")
        if tmp:
            os.replace(tmp, path)
        return result
    finally:
        if tmp:
            tmp.unlink(missing_ok=True)


def finalize_segment(raw_path: Path, target_path: Path, ffprobe_exe: Path | None = None,
                     allow_short_tail: bool = False, timeout: float = 8.0, *, fragmented=False, salvage=False):
    """成功时无覆盖归档；失败保留原始路径和证据，绝不删除已有产物。"""
    if fragmented:
        try:
            result = prepare_recorded_mp4(raw_path, ffprobe_exe, salvage=salvage)
            result.is_short_tail = allow_short_tail
        except Exception as exc:
            return False, raw_path, SegmentValidationResult(False, False, False, reject_reason=f"切片整理失败：{exc}")
    else:
        result = verify_segment_file(raw_path, ffprobe_exe=ffprobe_exe,
                                     allow_short_tail=allow_short_tail, timeout=timeout)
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
