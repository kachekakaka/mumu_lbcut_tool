"""测试切片产物完整性与音视频双轨校验 (Ticket 07)。"""
import json
from pathlib import Path
from unittest.mock import MagicMock, patch
import pytest

from src.worker.segment_verifier import (
    verify_segment_file,
    finalize_segment,
    SegmentValidationResult,
)


def test_verify_segment_file_rejects_zero_or_tiny_file(tmp_path, media_tools):
    """0 字节或极小截断文件必须判定为无效损坏文件。"""
    tiny_file = tmp_path / "tiny.mp4"
    tiny_file.write_bytes(b"\x00" * 50)  # 50 字节

    result = verify_segment_file(tiny_file, min_size_bytes=1024, ffprobe_exe=media_tools.ffprobe)
    assert not result.is_valid
    assert 'ffprobe' in result.reject_reason and '固定媒体工具' not in result.reject_reason


def test_verify_segment_file_rejects_missing_audio(tmp_path):
    """仅有视频轨而缺失音频轨的切片，必须识别出缺少音频并拒绝。"""
    fake_mp4 = tmp_path / "video_only.mp4"
    fake_mp4.write_bytes(b"\x00" * 150000)

    # 模拟 ffprobe 仅检测到 1 个 video 流，缺少 audio 流
    mock_probe_output = {
        "streams": [
            {"codec_type": "video", "codec_name": "h264"}
        ],
        "format": {
            "duration": "60.0",
            "size": "150000"
        }
    }

    with patch("src.worker.segment_verifier.run_command") as mock_run:
        mock_run.return_value = MagicMock(exit_code=0, stdout=json.dumps(mock_probe_output), stderr="")
        result = verify_segment_file(fake_mp4, ffprobe_exe=Path("ffprobe.exe"))
        assert not result.is_valid
        assert result.has_video is True
        assert result.has_audio is False
        assert "音频轨缺失" in result.reject_reason or "audio" in result.reject_reason


def test_verify_segment_file_accepts_valid_dual_track(tmp_path):
    """音视频双轨完整且时长合规的文件判定为有效。"""
    valid_mp4 = tmp_path / "valid.mp4"
    valid_mp4.write_bytes(b"\x00" * 200000)

    mock_probe_output = {
        "streams": [
            {"codec_type": "video", "codec_name": "h264"},
            {"codec_type": "audio", "codec_name": "aac"}
        ],
        "format": {
            "duration": "180.5",
            "size": "200000"
        }
    }

    with patch("src.worker.segment_verifier.run_command") as mock_run:
        mock_run.return_value = MagicMock(exit_code=0, stdout=json.dumps(mock_probe_output), stderr="")
        result = verify_segment_file(valid_mp4, ffprobe_exe=Path("ffprobe.exe"))
        assert result.is_valid
        assert result.has_video is True
        assert result.has_audio is True
        assert result.duration == 180.5


def test_finalize_segment_archives_success_and_preserves_failure(tmp_path):
    """校验通过时无覆盖归档，失败时保留原始文件并准确返回失败。"""
    raw_file = tmp_path / "recording_tmp.mp4"
    raw_file.write_bytes(b"dummy_data_padding" * 100)
    target_final = tmp_path / "record_final_001.mp4"

    # 1. 成功场景
    with patch("src.worker.segment_verifier.verify_segment_file") as mock_verify:
        mock_verify.return_value = SegmentValidationResult(
            is_valid=True,
            has_video=True,
            has_audio=True,
            duration=60.0,
            size_mb=1.0,
            reject_reason=""
        )
        ok, final_path, res = finalize_segment(raw_file, target_final)
        assert ok is True
        assert final_path == target_final
        assert target_final.exists()
        assert not raw_file.exists()

    # 2. 失败场景
    bad_raw = tmp_path / "bad_tmp.mp4"
    bad_raw.write_bytes(b"bad_data")
    bad_target = tmp_path / "record_final_002.mp4"

    with patch("src.worker.segment_verifier.verify_segment_file") as mock_verify:
        mock_verify.return_value = SegmentValidationResult(
            is_valid=False,
            has_video=True,
            has_audio=False,
            duration=10.0,
            size_mb=0.1,
            reject_reason="缺少音频"
        )
        ok, final_path, res = finalize_segment(bad_raw, bad_target)
        assert ok is False
        assert final_path == bad_raw
        assert bad_raw.read_bytes() == b"bad_data"
        assert final_path.exists()
        assert not bad_target.exists()


def test_valid_small_tail_uses_actual_ffprobe(tmp_path, valid_media):
    import shutil
    raw = tmp_path / "valid_small.mp4"
    shutil.copyfile(valid_media, raw)
    result = verify_segment_file(raw, min_size_bytes=10 * 1024 * 1024, allow_short_tail=True)
    assert result.is_valid and result.has_video and result.has_audio
    assert result.duration > 0
    assert result.is_short_tail


def test_archive_conflict_preserves_both_files(tmp_path, valid_media):
    import shutil
    raw = tmp_path / "raw.mp4"
    target = tmp_path / "existing.mp4"
    shutil.copyfile(valid_media, raw)
    target.write_bytes(b"existing-valuable-recording")
    before = raw.read_bytes()
    ok, path, result = finalize_segment(raw, target, allow_short_tail=True)
    assert not ok and path == raw
    assert raw.read_bytes() == before
    assert target.read_bytes() == b"existing-valuable-recording"


def test_salvage_truncated_fragment_and_retry_interrupted_remux(tmp_path,valid_media,media_tools,monkeypatch):
    import subprocess
    from src.worker import segment_verifier as verifier
    raw = tmp_path/'录制中.mp4'
    subprocess.run([media_tools.ffmpeg,'-v','error','-stream_loop','5','-i',valid_media,
                    '-c','copy','-movflags','+empty_moov+frag_keyframe+default_base_moof',raw],
                   check=True,timeout=15)
    data = raw.read_bytes()
    # 截断最后一个真实 mdat，只允许读到上一对完整的 moof/mdat。
    damaged = data[:data.rindex(b'mdat')+17]
    raw.write_bytes(damaged)
    with monkeypatch.context() as patch:
        def interrupt(*args,**kwargs):
            raise InterruptedError('模拟整理中退出')
        patch.setattr(verifier,'run_command',interrupt)
        with pytest.raises(InterruptedError):
            verifier.prepare_recorded_mp4(raw,media_tools.ffprobe,salvage=True)
    assert raw.read_bytes()==damaged
    result = verifier.prepare_recorded_mp4(raw,media_tools.ffprobe,salvage=True)
    assert result.is_valid and 4 < result.duration < 6
    assert verifier._fragment_end(raw,False) is None
    identity=raw.stat().st_ino
    assert verifier.prepare_recorded_mp4(raw,media_tools.ffprobe,salvage=True).is_valid
    assert raw.stat().st_ino==identity
    raw.write_bytes(data[:data.index(b'mdat')+17])
    with pytest.raises(ValueError,match='完整'):
        verifier.prepare_recorded_mp4(raw,media_tools.ffprobe,salvage=True)
    target = tmp_path / "归档.mp4"
    saved, kept, result = finalize_segment(raw, target, media_tools.ffprobe, fragmented=True, salvage=True)
    assert not saved and not result.is_valid and "完整" in result.reject_reason
    assert kept == raw and raw.read_bytes() == data[:data.index(b'mdat')+17]
    assert not target.exists()


def test_fragment_audio_without_key_flags_preserves_every_packet(tmp_path, valid_media, media_tools):
    """台式机 scrcpy 的 AAC 有音频包，关键帧标记却全部为空。"""
    import subprocess
    from src.worker.segment_verifier import prepare_recorded_mp4

    raw = tmp_path / "无音频关键帧标记.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-i", valid_media,
                    "-map", "0:v:0", "-map", "0:a:0", "-c", "copy",
                    "-movflags", "+empty_moov+frag_keyframe+default_base_moof", raw], check=True)
    # 在这份固定双轨样片中，第二轨是 AAC。仅改片段头里的默认非同步标记。
    data = bytearray(raw.read_bytes())
    start = 0
    while (kind := data.find(b"tfhd", start)) >= 0:
        start = kind + 4
        size = int.from_bytes(data[kind-4:kind], "big")
        track_id = int.from_bytes(data[kind+8:kind+12], "big")
        if track_id == 2:
            flags = int.from_bytes(data[kind+4:kind+8], "big")
            assert flags & 0x20
            last = kind - 4 + size
            data[last-4:last] = (0x01010000).to_bytes(4, "big")
    raw.write_bytes(data)

    def audio_packets():
        output = subprocess.check_output([media_tools.ffprobe, "-v", "error", "-select_streams", "a:0",
            "-show_packets", "-show_entries", "packet=size,flags", "-of", "json", raw])
        return json.loads(output)["packets"]

    before = audio_packets()
    assert before and all("K" not in p["flags"] for p in before)
    assert prepare_recorded_mp4(raw, media_tools.ffprobe).is_valid
    assert [p["size"] for p in audio_packets()] == [p["size"] for p in before]
