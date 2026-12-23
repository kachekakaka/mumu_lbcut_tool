"""测试切片产物完整性与音视频双轨校验 (Ticket 07)。"""
import json
import os
import subprocess
import sys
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

    result = verify_segment_file(tiny_file, ffprobe_exe=media_tools.ffprobe)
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
    result = verify_segment_file(raw)
    assert result.is_valid and result.has_video and result.has_audio
    assert result.duration > 0


def test_archive_conflict_preserves_both_files(tmp_path, valid_media):
    import shutil
    raw = tmp_path / "raw.mp4"
    target = tmp_path / "existing.mp4"
    shutil.copyfile(valid_media, raw)
    target.write_bytes(b"existing-valuable-recording")
    before = raw.read_bytes()
    ok, path, result = finalize_segment(raw, target)
    assert not ok and path == raw
    assert raw.read_bytes() == before
    assert target.read_bytes() == b"existing-valuable-recording"


def test_salvage_truncated_fragment_and_retry_interrupted_remux(tmp_path,valid_media,media_tools,monkeypatch):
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


@pytest.mark.parametrize(("video", "audio"), [(3, 6), (6, 3)])
def test_decode_each_track_at_its_own_end(tmp_path, media_tools, caplog, video, audio):
    """另一轨早已结束也要能归档。真正编码的静音同样是有效音频样本。"""
    raw, saved = tmp_path / "原片.mp4", tmp_path / "成片.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i",
                    f"color=size=128x72:rate=15:duration={video}", "-f", "lavfi", "-i",
                    f"anullsrc=r=48000:cl=mono:d={audio}", "-c:v", "libx264", "-g", "15",
                    "-c:a", "aac", "-movflags", "+empty_moov+frag_keyframe", raw], check=True, timeout=15)
    with caplog.at_level("INFO", logger="src.worker.segment_verifier"):
        ok, path, result = finalize_segment(raw, saved, media_tools.ffprobe, fragmented=True)
    assert ok, result.reject_reason
    assert path == saved and not raw.exists()
    assert result.track_bounds["video"][1] - result.track_bounds["audio"][1] == pytest.approx(video - audio, abs=.3)
    assert "终点差" in caplog.text and "时长差" in caplog.text


def test_decode_rejects_empty_track_output_even_with_valid_metadata(tmp_path, valid_media, media_tools, monkeypatch):
    from src.worker import segment_verifier as verifier

    original = verifier.run_command
    def empty_audio(cmd, **kwargs):
        output = original(cmd, **kwargs)
        if "0:a:0" in cmd and "-progress" in cmd:
            lines = ["out_time_us=N/A" if line.startswith("out_time_us=") else line
                     for line in output.stdout.splitlines()]
            output.stdout = "\n".join(lines) + "\n"
        return output
    monkeypatch.setattr(verifier, "run_command", empty_audio)
    raw, saved = tmp_path / "原片.mp4", tmp_path / "成片.mp4"
    raw.write_bytes(valid_media.read_bytes())
    ok, path, result = finalize_segment(raw, saved, media_tools.ffprobe, fragmented=True)
    assert not ok and "音频" in result.reject_reason
    assert raw == path and path.read_bytes() == valid_media.read_bytes() and not saved.exists()


def test_video_packet_warnings_still_check_every_packet(monkeypatch):
    from types import SimpleNamespace
    from src.worker import segment_verifier as verifier

    valid = "0,0,0.1,80,K__\n0.1,0.1,0.1,40,___\n"
    def compare(copy, expected=2):
        outputs = iter([valid, copy])
        monkeypatch.setattr(verifier, "_run_media", lambda *args: SimpleNamespace(
            stdout=next(outputs), stderr="nonfatal diagnostic"))
        verifier._same_video("probe", "a", "b", None, 1, expected, expected)

    compare(valid)
    for bad in ("", valid.splitlines()[0], valid.replace("K__", "___"), valid.replace("40", "0"),
                valid.replace("0.1,0.1", "0.1,NaN"), valid.replace("___", "C__")):
        with pytest.raises(ValueError):
            compare(bad)
    with pytest.raises(ValueError):
        compare(valid, 3)


def test_track_intervals_use_container_relative_time():
    from src.worker.segment_verifier import _track_bounds
    tracks = [{"codec_type": "video", "start_time": "8", "duration": "4"},
              {"codec_type": "audio", "start_time": "10", "duration": "3"}]
    assert _track_bounds(tracks, {"start_time": "8"}) == {"video": (0, 4), "audio": (2, 5)}
    assert _track_bounds(tracks, {"start_time": "N/A"}) == {}


@pytest.mark.parametrize(("selector", "label"), [("v:0", "视频"), ("a:0", "音频")])
def test_corrupt_last_packet_is_not_archived(tmp_path, media_tools, selector, label):
    raw, target = tmp_path / "原片.mp4", tmp_path / "归档.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=s=96x64:r=8:d=4",
                    "-f", "lavfi", "-i", "sine=duration=7", "-c:v", "libx264", "-g", "8",
                    "-c:a", "aac", raw], check=True, timeout=15)
    packets = subprocess.check_output([media_tools.ffprobe, "-v", "error", "-select_streams", selector,
        "-show_packets", "-show_entries", "packet=pos,size", "-of", "json", raw], timeout=8)
    packet = json.loads(packets)["packets"][-2]
    with raw.open("r+b") as stream:
        stream.seek(int(packet["pos"]))
        stream.write(b"\xff" * int(packet["size"]))
    before = raw.read_bytes()
    ok, path, media = finalize_segment(raw, target, media_tools.ffprobe, fragmented=True)
    assert not ok and label in media.reject_reason and "末尾" in media.reject_reason
    assert path == raw and path.read_bytes() == before and not target.exists()


@pytest.mark.skipif(os.name != "nt", reason="验证 Windows 控制台停止信号")
def test_real_stop_during_tail_remux(tmp_path, valid_media, media_tools):
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-stream_loop", "5", "-i", valid_media,
                    "-c", "copy", "-movflags", "+empty_moov+frag_keyframe", tmp_path / "raw.mp4"],
                   check=True, timeout=15)
    host = Path(__file__).parent / "fixtures" / "stop_during_remux.py"
    startup = subprocess.STARTUPINFO()
    startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
    startup.wShowWindow = subprocess.SW_HIDE
    subprocess.run([sys.executable, "-B", "-X", "utf8", host, "stop", tmp_path, media_tools.ffprobe],
                   check=True, timeout=48, creationflags=subprocess.CREATE_NEW_CONSOLE, startupinfo=startup)
    assert [p.name for p in tmp_path.glob("*.mp4")] == ["saved.mp4"]
    assert not list(tmp_path.glob("*.remux.tmp"))
    media = verify_segment_file(tmp_path / "saved.mp4", ffprobe_exe=media_tools.ffprobe, require_mp4=True)
    assert media.is_valid and set(media.track_bounds) == {"video", "audio"}
    assert all(end > 5 for _, end in media.track_bounds.values())


def test_decode_track_edges_merges_aligned_dual_tracks(tmp_path, media_tools, monkeypatch):
    from src.worker import segment_verifier as verifier

    raw, saved = tmp_path / "原片.mp4", tmp_path / "归档.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=s=96x64:r=8:d=5",
                    "-f", "lavfi", "-i", "sine=duration=5", "-c:v", "libx264", "-g", "8",
                    "-c:a", "aac", "-movflags", "+empty_moov+frag_keyframe", raw], check=True, timeout=15)
    decode_calls = []
    original = verifier.run_command

    def spy(cmd, **kwargs):
        if Path(cmd[0]).name == Path(media_tools.ffmpeg).name and "-progress" in cmd:
            decode_calls.append(cmd)
        return original(cmd, **kwargs)

    monkeypatch.setattr(verifier, "run_command", spy)
    ok, path, result = finalize_segment(raw, saved, media_tools.ffprobe, fragmented=True)
    assert ok, result.reject_reason
    assert len(decode_calls) == 2
    assert all("0:v:0" in cmd and "0:a:0" in cmd for cmd in decode_calls)


def test_aligned_corrupt_audio_falls_back_to_single_track_and_repairs(tmp_path, media_tools):
    from src.worker.segment_verifier import prepare_recorded_mp4
    raw, work = tmp_path / "原片.mp4", tmp_path / "work.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=s=96x64:r=8:d=5",
                    "-f", "lavfi", "-i", "sine=duration=5", "-c:v", "libx264", "-g", "8",
                    "-c:a", "aac", raw], check=True, timeout=15)
    packets = subprocess.check_output([media_tools.ffprobe, "-v", "error", "-select_streams", "a:0",
        "-show_packets", "-show_entries", "packet=pos,size", "-of", "json", raw], timeout=8)
    packet = json.loads(packets)["packets"][-2]
    with raw.open("r+b") as stream:
        stream.seek(int(packet["pos"]))
        stream.write(b"\xff" * int(packet["size"]))
    # 不经过 _managed_copy 时，对齐双轨破坏音频包仍须精确定位为「音频轨」错误。
    ok, _, failed = finalize_segment(raw, tmp_path / "直接归档.mp4", media_tools.ffprobe, fragmented=True)
    assert not ok and "音频轨" in failed.reject_reason and "末尾" in failed.reject_reason
    # 经过 _managed_copy 时，精确定位「音频轨」从而触发音频修复或纯视频降级，而不是整片判死刑。
    repaired = prepare_recorded_mp4(raw, media_tools.ffprobe, work_path=work)
    assert repaired.is_valid and repaired.audio_action


def test_prepare_recorded_mp4_uses_45s_probe_and_decode_timeouts_and_180s_remux(tmp_path, media_tools, monkeypatch):
    from src.worker import segment_verifier as verifier

    raw, work = tmp_path / "原片.mp4", tmp_path / "work.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc=s=96x64:r=8:d=4",
                    "-f", "lavfi", "-i", "sine=duration=4", "-c:v", "libx264", "-g", "8",
                    "-c:a", "aac", "-movflags", "+empty_moov+frag_keyframe", raw], check=True, timeout=15)
    recorded = []
    original = verifier.run_command

    def spy(cmd, **kwargs):
        exe = Path(cmd[0]).name.lower()
        if "ffprobe" in exe:
            kind = "probe"
        elif "-progress" in cmd:
            kind = "decode"
        else:
            kind = "remux"
        recorded.append((kind, kwargs.get("timeout")))
        return original(cmd, **kwargs)

    monkeypatch.setattr(verifier, "run_command", spy)
    result = verifier.prepare_recorded_mp4(raw, media_tools.ffprobe, work_path=work)
    assert result.is_valid
    assert [t for k, t in recorded if k == "probe"] == [45.0, 45.0]
    assert [t for k, t in recorded if k == "remux"] == [180.0]
    assert len([t for k, t in recorded if k == "decode"]) == 2
    assert all(t == 45.0 for k, t in recorded if k == "decode")


def test_standalone_verifier_and_continuous_session_align_to_45s_probe_timeout(tmp_path, monkeypatch):
    import inspect
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    from src.worker import continuous_session as cs_mod
    from src.worker import segment_verifier as verifier

    assert inspect.signature(verifier.verify_segment_file).parameters["timeout"].default == 45.0
    assert inspect.signature(verifier.finalize_segment).parameters["timeout"].default == 45.0

    # 独立模式提交 finalize_segment 时不再硬编码覆盖为 8.0 秒。
    submitted = []
    ctrl = MagicMock()
    ctrl.config.session_key = None
    ctrl.config.job_id = None
    ctrl.task_output_dir = tmp_path
    ctrl.target_room_id = "123"
    ctrl.run_id = "run1"
    session = cs_mod.ContinuousSession(
        controller=ctrl,
        serial="127.0.0.1:16384",
        scrcpy_exe=tmp_path / "scrcpy.exe",
        adb_exe=tmp_path / "adb.exe",
        media_tools=SimpleNamespace(ffprobe=tmp_path / "ffprobe.exe"),
    )
    try:
        raw = tmp_path / "part_000001.mp4"
        raw.write_bytes(b"fake")
        session.ledger[1] = {
            "path": raw, "generation": 1, "epoch": 1, "wall": 0.0,
            "opening": {}, "identity_context": {}, "final": False,
            "terminal": False, "submitted": False, "tail": {},
            "start_pts": 0.0, "end_pts": 5.0, "closed": True,
        }
        frag = SimpleNamespace(index=1, path=raw, closed=True, start_pts=0.0, end_pts=5.0)
        session.pipe = SimpleNamespace(fragment_updates=lambda full=False: [frag], media_time=lambda: 5.0)
        ctrl.current_segment_index = 0
        ctrl._highest_segment_index = 0
        session.pool = SimpleNamespace(submit=lambda fn, *a, **kw: (submitted.append(kw), SimpleNamespace(done=lambda: False))[1])
        session.sync(ending=True)
        assert len(submitted) == 1
        assert "timeout" not in submitted[0] or submitted[0]["timeout"] == 45.0
    finally:
        session.probes.shutdown(wait=True)
        session.identity_probes.shutdown(wait=True)
