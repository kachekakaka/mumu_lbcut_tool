"""真实进程树、独立工作区和固定 FFmpeg 媒体回归。"""
from concurrent.futures import ThreadPoolExecutor
import json
import asyncio
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import psutil
import pytest

from src.origin_stream import GIB, VOLUME_MAX_BYTES
from src.origin_stream import finalizer_process as child, timeline, reference_repair
from src.origin_stream.segments import identity, checked, source_guard
from src.origin_stream.volumes import process_volume, reserve
from src.origin_stream.finalization import Finalization
from src.origin_stream.manager import OriginStreamManager
from tests.test_origin_stream_storage import setup, source, volume, raw_row


def test_self_check_remuxes_without_loading_av_in_host(tmp_path, monkeypatch):
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    stages = []
    result = child.run_process("--self-check", progress=stages.append, idle=45, hard=60)
    assert stages == ["waiting", "locked"]
    assert result["version"] == "13.1.0"
    assert result["video"] == 5 and result["audio"] > 0
    assert "av" not in sys.modules


def test_strict_adjacent_and_limits():
    def part(sig, size=1, **attrs):
        return dict(state="ready", signature=sig, size_bytes=size, discontinuity=0, hls_seq_gap=0,
                    forced_cut_no_entry=0) | attrs

    def groups(rows, live=False):
        return [len(g) for g in timeline.buckets(rows, live)]

    assert groups([part(k) for k in "ABA"]) == [1, 1, 1]
    assert groups([part(k) for k in "AABBA"], True) == [2, 2]
    assert groups([part("a", 2 * GIB), part("a", VOLUME_MAX_BYTES - 2 * GIB)]) == [2]
    assert groups([part("a", VOLUME_MAX_BYTES + 1), part("a")]) == [1, 1]
    assert groups([part("a")] * 130) == [64, 64, 2]
    assert groups([part("a"), part("a", discontinuity=1), part("a", hls_seq_gap=3)]) == [1, 1, 1]
    assert groups([part("a"), part("a", forced_cut_no_entry=1), part("a")]) == [1, 1, 1]


def test_dts_and_whitelist():
    times = [0, 30, 20, 90, 120, 150, 180, 210]
    pts = [0, 30, 60, 90, 120, 150, 180, 210]
    assert timeline.repair_dts(times, pts, 0, len(times))
    assert times == pts == [0, 30, 60, 90, 120, 150, 180, 210]
    with pytest.raises(timeline.MediaInvalid):
        timeline.repair_dts([0, 10, 8], [0, 10, 20], 0, 3)
    src, config = [b"\x65abcd"], [b"\x67config", b"\x68pps"]
    timeline.compare_video_units(src, config + src, config, True)
    for key, mutated in [(False, config + src), (True, [b"\x65abcd\0"]), (True, [b"\x67strange"] + src)]:
        with pytest.raises(timeline.PayloadMismatch):
            timeline.compare_video_units(src, mutated, config, key)
    raw = bytes.fromhex("419a231893ff") + b"payload\0\0\x03\x01"
    patch = reference_repair.patch_packet(len(raw).to_bytes(4, "big") + raw)
    assert patch[11:] == raw[6:] and len(patch) == len(raw) + 5
    assert reference_repair.patch_packet(b"unapproved") is None


@pytest.fixture(scope="module")
def media(media_tools, tmp_path_factory):
    root = tmp_path_factory.mktemp("realmedia")
    for name in ("base.flv", "other.flv", "segment.ts"):
        rate = "48000" if name == "other.flv" else "44100"
        subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=160x96:r=10:d=3",
                        "-f", "lavfi", "-i", f"sine=frequency=440:duration=3:sample_rate={rate}",
                        "-c:v", "libx264", "-g", "10", "-bf", "0", "-c:a", "aac", root / name],
                       check=True, capture_output=True, timeout=30)
    return root


def manifest_for(work, paths, probe=False):
    work.mkdir()
    manifest = work / "manifest.json"
    manifest.write_text(json.dumps(dict(probe=probe, sources=[
        dict(path=str(p), identity=identity(checked(p))) for p in paths])), encoding="utf-8")
    return manifest


def test_vfr_tail_keeps_input_time_base(media_tools, tmp_path, monkeypatch):
    # 末秒的第 6、7 帧位于 230 和 273 ms。默认 20 fps 的 null 输出会把两帧都舍入到 250 ms。
    path = tmp_path / "vfr.mp4"
    subprocess.run([
        media_tools.ffmpeg, "-nostdin", "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=160x96:r=20:d=12",
        "-f", "lavfi", "-i", "sine=duration=12:sample_rate=48000",
        "-vf", "settb=1/90000,setpts='N*4500-if(eq(N,225),1800,if(eq(N,226),2430,0))'",
        "-fps_mode:v", "passthrough", "-enc_time_base:v", "1:90000", "-video_track_timescale", "90000",
        "-c:v", "libx264", "-bf", "0", "-c:a", "aac", path,
    ], check=True, timeout=30, capture_output=True)
    video = json.loads(subprocess.check_output([
        media_tools.ffprobe, "-v", "error", "-select_streams", "v:0", "-show_entries",
        "stream=r_frame_rate,time_base:packet=pts,dts", "-of", "json", path,
    ], timeout=30))
    assert video["streams"][0]["time_base"] == "1/90000"
    assert video["streams"][0]["r_frame_rate"] == "20/1"
    pts = [p["pts"] for p in video["packets"]]
    assert pts == [p["dts"] for p in video["packets"]] == sorted(set(pts))
    assert [t - 11 * 90000 for t in pts[225:227]] == [20700, 24570]
    original = timeline.command([
        media_tools.ffmpeg, "-nostdin", "-v", "error", "-threads", "1", "-xerror", "-err_detect", "explode",
        "-ss", "11", "-i", path, "-map", "0:v:0", "-map", "0:a:0", "-t", "2",
        "-abort_on", "empty_output_stream", "-f", "null", "-",
    ])
    assert original.returncode == 0 and b"5 >= 5" in original.stderr
    assert timeline.decode(media_tools, path, 11) == 0
    from src.worker.segment_verifier import verify_playable_mp4
    assert verify_playable_mp4(path, media_tools.ffprobe).is_valid
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    work = tmp_path / "vfr"
    result = child.run_process(manifest_for(work, [path]))
    assert result["kept_counts"] == timeline.packet_counts(media_tools, path)
    assert result["kept_counts"]["video"] == 240 and result["kept_counts"]["audio"] > 0
    assert timeline.decode(media_tools, work / "candidate.mp4", strict=True) == 0
    assert not result["diagnostics"]
    assert "av" not in sys.modules


def test_strict_decode_rejects_stderr_even_on_success(media_tools, monkeypatch):
    def warning(args):
        assert args[args.index("-xerror"):args.index("-i")] == ["-xerror", "-err_detect", "explode"]
        assert args[args.index("-map"):] == [
            "-map", "0:v:0", "-map", "0:a:0", "-progress", "pipe:1",
            "-fps_mode:v", "passthrough", "-enc_time_base:v", "demux",
            "-abort_on", "empty_output_stream", "-f", "null", "-",
        ]
        return subprocess.CompletedProcess(args, 0, stderr=b"non monotonically increasing dts: 5 >= 5")

    monkeypatch.setattr(timeline, "command", warning)
    with pytest.raises(timeline.MediaInvalid, match="实际解码校验失败"):
        timeline.decode(media_tools, "sample.mp4", strict=True)


@pytest.mark.parametrize("output,exit_code,audio,ok", [
    (b"frame=3\nout_time_us=10000\nprogress=end\n", 0, True, True),
    (b"frame=3\nprogress=end\n", 0, False, True),
    (b"frame=3\nout_time_us=10000\nprogress=end\n", 1, True, False),
    (b"frame=3\nout_time_us=10000\nprogress=continue\nprogress=end\n", 0, True, False),
    (b"frame=0\nout_time_us=10000\nprogress=end\n", 0, True, False),
    (b"frame=1\nout_time_us=0\nprogress=end\n", 0, True, False),
    (b"frame=1\nout_time_us=N/A\nprogress=end\n", 0, True, False),
    (b"frame=1\nout_time_us=10000\n", 0, True, False),
])
def test_sample_requires_real_output_without_stderr_filter(media_tools, monkeypatch, output, exit_code, audio, ok):
    def run(args):
        assert not {"-xerror", "-err_detect", "explode"}.intersection(args)
        assert ("0:a:0" in args) == audio and "0:v:0" in args and "empty_output_stream" in args
        assert "pipe:1" in args and "demux" in args and "passthrough" in args
        return subprocess.CompletedProcess(args, exit_code, output, b"recoverable bitstream\nmore diagnostics\n")

    monkeypatch.setattr(timeline, "command", run)
    if ok:
        assert timeline.decode(media_tools, "test", 0, audio=audio) == 2
    else:
        with pytest.raises(timeline.MediaInvalid):
            timeline.decode(media_tools, "test", 0, audio=audio)


def test_diagnostic_and_probe_keep_separate_evidence(media_tools, monkeypatch):
    errors = [reference_repair.ERROR, "additional error"]
    def run(args, **kwargs):
        if "-count_packets" in args:
            return subprocess.CompletedProcess(args, 0, b'{"streams":[{"codec_type":"video","nb_read_packets":"3"}]}',
                                               b"warning")
        assert "0:a:0" not in args and "-xerror" not in args and "-progress" not in args
        return subprocess.CompletedProcess(args, 0, b"", "\n".join(errors).encode())

    monkeypatch.setattr(timeline, "command", run)
    assert timeline.decode(media_tools, "input", diagnostic=True, audio=False) == errors
    assert timeline.packet_counts(media_tools, "input") == {"video": 3}


@pytest.mark.parametrize("fault", ["damaged", "truncated"])
def test_decode_rejects_bad_media(media_tools, media, tmp_path, fault):
    path = tmp_path / "bad.flv"
    data = bytearray((media / "base.flv").read_bytes())
    if fault == "truncated":
        del data[len(data) // 2:]
    else:
        # 保留容器、音轨及关键帧长度，破坏 H.264 载荷。
        packets = json.loads(subprocess.check_output([
            media_tools.ffprobe, "-v", "error", "-select_streams", "v:0", "-show_entries",
            "packet=pos,size", "-of", "json", media / "base.flv",
        ], timeout=30))["packets"]
        start = int(packets[0]["pos"]) + 16
        size = int(packets[0]["size"])
        data[start:start + size] = bytes(size)
    path.write_bytes(data)
    with pytest.raises(timeline.MediaInvalid, match="实际解码校验失败"):
        timeline.decode(media_tools, path, strict=True)


@pytest.mark.parametrize("jump,span,ok", [(45000, 90000, True), (45001, 90000, False),
                                           (45000, 90001, False)])
def test_dts_local_repair_limits(jump, span, ok):
    # 右侧取稳定锚点，待修两包的原始 PTS 为各自改动的上界。
    values = [0, 45000, 45000 - jump, span, span+1, span+45000, span+90000]
    pts = [0, 30000, 45000, span, span+1, span+45000, span+90000]
    if ok:
        assert timeline.repair_dts(values, pts, 0, len(values))
        assert values == sorted(set(values)) and all(d <= p for d, p in zip(values, pts))
    else:
        with pytest.raises(timeline.MediaInvalid):
            timeline.repair_dts(values, pts, 0, len(values))


def test_reference_patch_requires_one_exact_diagnostic(tmp_path):
    from contextlib import nullcontext
    path = tmp_path / "short.flv"
    path.write_bytes(b"short")
    class Packet(bytes):
        @property
        def size(self):
            return len(self)

    raw = bytes.fromhex("419a231893ff") + b"payload"
    packets = [Packet(b"first"), Packet(bytes(4) + bytes.fromhex("419a2111") + bytes(70)),
               Packet(len(raw).to_bytes(4, "big") + raw)]
    config = SimpleNamespace(extradata=reference_repair.EXTRA)
    source = SimpleNamespace(duration=5, streams=SimpleNamespace(video=[SimpleNamespace(codec_context=config)]),
                             demux=lambda **kw: packets)
    av = SimpleNamespace(time_base=1, open=lambda name: nullcontext(source))
    error = reference_repair.ERROR
    assert reference_repair.approved(av, path, lambda p: [error])
    assert reference_repair.approved(av, path, lambda p: [error, "another"]) is None
    assert reference_repair.approved(av, path, lambda p: []) is None


def test_real_sample_rejects_empty_mapped_audio_even_when_video_advances(tmp_path, media_tools):
    path = tmp_path / "short-audio.mp4"
    subprocess.run([media_tools.ffmpeg, "-v", "error", "-f", "lavfi", "-i", "testsrc2=s=96x64:r=10:d=5",
                    "-f", "lavfi", "-i", "sine=duration=0.2", "-c:v", "libx264", "-g", "10", "-bf", "0",
                    "-c:a", "aac", path], timeout=30, check=True, capture_output=True)
    assert timeline.decode(media_tools, path, 3, audio=False) == 0
    with pytest.raises(timeline.MediaInvalid, match="实际解码校验失败"):
        timeline.decode(media_tools, path, 3, audio=True)


@pytest.mark.parametrize("pixel,pts,ok", [(b"abc", 1, True), (b"abd", 1, False), (b"abc", 2, False)])
def test_repaired_frames_require_identical_pixels_and_one_tick_limit(pixel, pts, ok):
    from contextlib import nullcontext
    class Plane(bytes):
        line_size = width = 3
        height = 1

    def opened(name):
        frame = SimpleNamespace(format=SimpleNamespace(name="yuv420p"), width=3, height=1,
                                planes=[Plane(pixel if name == "fixed" else b"abc")],
                                pts=pts if name == "fixed" else 0, time_base=timeline.TB)
        return nullcontext(SimpleNamespace(streams=SimpleNamespace(video=[SimpleNamespace()]),
                                           decode=lambda **kwargs: iter([frame])))
    av = SimpleNamespace(open=opened)
    if ok:
        assert reference_repair.compare_frames(av, "old", "fixed", 0) == 1
    else:
        with pytest.raises(ValueError):
            reference_repair.compare_frames(av, "old", "fixed", 0)


def test_unrepairable_source_dts_is_rejected(tmp_path, media, monkeypatch):
    from src.origin_stream.flv_segmenter import FlvSegmenter
    parser = FlvSegmenter()
    tags = [bytearray(t) for t in parser._tags((media / "base.flv").read_bytes())]
    first, second = [t for t in tags if t[0] == 9 and t[12] == 1][:2]
    assert first[4:8] != second[4:8]
    second[4:8] = first[4:8]
    path = tmp_path / "same-dts.flv"
    path.write_bytes(parser.header + b"".join(tags))
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    with pytest.raises(child.ProcessFailure, match="media_invalid") as error:
        child.run_process(manifest_for(tmp_path / "invalid", [path]))
    assert error.value.detail == "没有可靠的左时间锚点"


def test_cross_workspace_lock_and_import_order(tmp_path, monkeypatch, media):
    lock = tmp_path / "common"
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(lock))
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1]))
    path = media / "base.flv"
    first, second = [manifest_for(tmp_path / str(i), [path], True) for i in range(2)]
    # 子进程一持有全局锁时，另一工作区进程只能到达 waiting，且不能加载 av。
    script = """import sys,time
from src.origin_stream.finalizer_process import global_lock
sys.stdin.readline()
with global_lock():
    print('{"stage":"locked"}',flush=True)
    while not __import__('pathlib').Path('release').exists(): time.sleep(.02)
print('{"result":{"ok":true}}',flush=True)
"""
    locked = threading.Event()
    waiting = threading.Event()
    stages = []

    def record(stage):
        stages.append(stage)
        if stage == "waiting":
            waiting.set()

    with ThreadPoolExecutor(2) as pool:
        a = pool.submit(child.run_process, first, command=[sys.executable, "-B", "-c", script],
                        cwd=first.parent, progress=lambda _: locked.set(), idle=30)
        try:
            assert locked.wait(15)
            b = pool.submit(child.run_process, second, cwd=second.parent, progress=record, idle=5, hard=8)
            assert waiting.wait(15)
            time.sleep(10.8)
            assert not b.done() and len(stages) >= 2 and set(stages) == {"waiting"}
            assert (lock / "origin-finalizer.lock").exists()
            processes = [p for p in psutil.Process().children() if str(second) in p.cmdline()]
            assert len(processes) == 1
            assert not [m.path for m in processes[0].memory_maps() if "\\av\\" in m.path.lower()]
        finally:
            (first.parent / "release").touch()
        assert a.result()["ok"] and b.result()["signatures"][0]["signature"][0] == "h264"
    assert stages[-2:] == ["locked", "probe"] and "av" not in sys.modules


@pytest.mark.parametrize("reason", ["timeout_killed", "shutdown", "disk_full"])
def test_stop_reaps_ffmpeg_grandchild(tmp_path, media_tools, reason):
    script = """import sys,subprocess,time,json,os
sys.stdin.readline()
p=subprocess.Popen([sys.argv[1],'-re','-f','lavfi','-i','testsrc','-f','null','-'],stderr=subprocess.DEVNULL)
print(json.dumps({'stage': [os.getpid(), p.pid]}),flush=True)
time.sleep(60)
"""
    ids = []
    queue = Finalization(None)

    def started(pids):
        ids.extend(pids)
        if reason == "shutdown":
            queue.shutdown.set()
        elif reason == "disk_full":
            queue.space_needed.set()

    with pytest.raises(child.ProcessFailure, match=reason):
        child.run_process(tmp_path, idle=2, hard=15, progress=started, check_cancel=queue.check_cancel,
                          command=[sys.executable, "-B", "-c", script, str(media_tools.ffmpeg)])
    assert len(ids) == 2 and all(not psutil.pid_exists(pid) for pid in ids)


def test_probe_signatures_and_guard(tmp_path, media, monkeypatch):
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    files = [media / name for name in ("base.flv", "other.flv", "base.flv")]
    sigs = child.run_process(manifest_for(tmp_path / "probe", files, True))["signatures"]
    assert sigs[0] == sigs[2] and sigs[0]["signature"][7] != sigs[1]["signature"][7]
    if os.name == "nt":
        with source_guard(files[0], identity(checked(files[0]))):
            with pytest.raises(PermissionError):
                files[0].open("r+b")
    assert "av" not in sys.modules


@pytest.mark.parametrize("proto", ["flv", "hls", "two_ts"])
def test_real_remux_publish_and_clean(setup, media, monkeypatch, proto):
    store, session, key = setup
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", session["recording_root"])
    if proto == "flv":
        rows = [source(store, session, (media / "base.flv").read_bytes()) for _ in range(2)]
    else:
        from src.origin_stream.segments import SegmentWriter
        from src.origin_stream.flv_segmenter import Block
        for _ in range(2 if proto == "two_ts" else 1):
            w = SegmentWriter(store, session, "hls")
            w.write(Block((media / "segment.ts").read_bytes(), True))
            w.close()
        rows = store.rows("SELECT * FROM origin_stream_segments")
    pk = reserve(store, key, rows)
    process_volume(store, pk, Finalization(store).check_cancel)
    row = volume(store)
    assert row["state"] == "published" and row["sources_cleaned"], (row["error_code"], row["error_detail"])
    assert Path(row["file_path"]).is_file() and all(not Path(r["raw_path"]).exists() for r in rows)
    assert json.loads(row["verification"])["kept_counts"] == {"audio": len(rows) * 131, "video": len(rows) * 30}
    assert "av" not in sys.modules


def test_exact_retransmit_and_unknown_pts(tmp_path, media, monkeypatch):
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    from src.origin_stream.flv_segmenter import FlvSegmenter
    parser = FlvSegmenter()
    tags = list(parser._tags((media / "base.flv").read_bytes()))
    i = next(i for i, tag in enumerate(tags) if tag[0] == 9 and tag[12] == 1)
    for changed in (False, True):
        extra = bytearray(tags[i])
        if changed:
            extra[-5] ^= 1
        raw = tmp_path / f"{changed}.flv"
        data = parser.header + b"".join(tags[:i + 1] + [extra] + tags[i + 1:])
        raw.write_bytes(data)
        manifest = manifest_for(tmp_path / f"work{changed}", [raw])
        if changed:
            with pytest.raises(child.ProcessFailure, match="media_invalid"):
                child.run_process(manifest)
        else:
            result = child.run_process(manifest)
            assert result["parts"][0]["dropped"]["video"] == [1]
            assert result["kept_counts"]["video"] == 30
        assert raw.read_bytes() == data


def test_live_order_and_boundary_dispatch(setup, media, monkeypatch):
    store, session, key = setup
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", session["recording_root"])
    rows = [source(store, session, (media / name).read_bytes())
            for name in ("base.flv", "other.flv", "base.flv")]
    queue = Finalization(store)

    async def run():
        assert await queue.step(key, live=True)
        assert await queue.step(key, live=True)
        assert not await queue.step(key, live=True)
        assert Path(rows[-1]["raw_path"]).exists()
        assert await queue.step(key, live=False)
        assert not await queue.step(key, live=False)
    asyncio.run(run())
    result = store.rows("SELECT * FROM origin_stream_volumes ORDER BY volume_index")
    assert [(r["volume_index"], r["source_count"], r["state"]) for r in result] == [
        (1, 1, "published"), (2, 1, "published"), (3, 1, "published")]
    assert not any(Path(r["raw_path"]).exists() for r in rows)
    assert "av" not in sys.modules


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["probe", "remux"])
async def test_manager_shutdown_and_immediate_restart(setup, media, monkeypatch, phase):
    from src.origin_stream import finalization
    store, session, key = setup
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", session["recording_root"])
    part = source(store, session, (media / "base.flv").read_bytes())
    store.db.execute("UPDATE origin_stream_sessions SET state='finalizing'")
    if phase == "remux":
        reserve(store, key, [part])
        store.db.execute("UPDATE origin_stream_volumes SET io_attempts=2")
    runtime = SimpleNamespace(store=store)
    manager = OriginStreamManager(runtime)
    stop = asyncio.Event()
    active = threading.Event()
    manifests = []

    def hold(manifest, check_cancel, progress=None):
        manifests.append(manifest)
        if phase == "remux":
            (manifest.parent / "candidate.mp4").write_bytes(b"partial")
            progress("remux")
        active.set()
        assert manager.finalization.shutdown.wait(10)
        check_cancel()

    with monkeypatch.context() as m:
        m.setattr(finalization, "run_process", hold)
        m.setattr(finalization, "process_volume", lambda s, p, check: process_volume(s, p, check, run=hold))
        task = asyncio.create_task(manager.run(stop))
        try:
            assert await asyncio.to_thread(active.wait, 10)
        finally:
            stop.set()
            await asyncio.wait_for(task, 15)
    assert len(manifests) == 1 and not manifests[0].exists()
    assert not await manager.finalization.step(key, False)
    assert raw_row(store)["state"] == "ready" and Path(part["raw_path"]).exists()
    assert not store.row("SELECT permanent_error_code FROM origin_stream_sessions")["permanent_error_code"]
    if phase == "probe":
        assert not volume(store) and not raw_row(store)["probe_retry_at"]
        assert raw_row(store)["probe_attempts"] == 0 and raw_row(store)["error_detail"] is None
    else:
        row = volume(store)
        assert row["state"] == "deferred_space" and row["retry_at"] == 0 and row["io_attempts"] == 2
        assert row["work_owner"] is row["candidate_identity"] is row["error_code"] is row["error_detail"] is None
        assert not Path(row["work_dir"]).exists() and not row["work_dir_used_bytes"]
    # 走产品启动对账及真实探测、封装和发布，不推进时钟或重置重试字段。
    OriginStreamManager(runtime)._recover()
    assert await Finalization(store).step(key, False)
    row = volume(store)
    assert row["state"] == "published" and row["sources_cleaned"] and Path(row["file_path"]).exists()
    assert row["volume_index"] == 1 and not Path(part["raw_path"]).exists()


def test_dts_repairs_window_merge_and_cap():
    assert timeline.sample_repair_seeks([]) == []
    # 相邻 <= 2 秒的修复点合并为同一窗口；超过 6 个窗口均匀抽样恰好 6 个且必含首尾。
    clustered = [1.0, 1.8, 2.5, 10.0, 11.5, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0]
    sampled = timeline.sample_repair_seeks(clustered, window_sec=2.0, limit=6)
    assert len(sampled) == 6
    assert sampled[0] == 1.0 and sampled[-1] == 80.0
    assert sampled == sorted(set(sampled))


def test_single_pass_join_skips_part_files_and_ffprobe_packet_counts(tmp_path, media, media_tools, monkeypatch):
    # 在独立子进程内验证多段直出不产生中间 partXXX.mp4、不调用 ffprobe -count_packets，且主进程不加载 av。
    script = """import json, sys
from pathlib import Path
import av
from src.mvp.dep_manager import DependencyManager
from src.origin_stream import timeline

work = Path(sys.argv[1])
paths = [Path(p) for p in sys.argv[2:]]
tools = DependencyManager().get_media_tools()
created_parts, called_ffprobe = [], []
orig = timeline.command
def spy(args, **kw):
    if '-count_packets' in args:
        called_ffprobe.append(args)
    return orig(args, **kw)
timeline.command = spy
def pulse(stage=None):
    created_parts.extend(p.name for p in work.glob('part*.mp4'))
res = timeline.finalize(av, tools, paths, work, pulse)
print(json.dumps(dict(called_ffprobe=called_ffprobe, created_parts=created_parts,
                      kept=res['kept_counts'], part_count=len(res['parts']),
                      has_candidate=(work / 'candidate.mp4').is_file())))
"""
    work = tmp_path / "singlepass"
    work.mkdir()
    out = subprocess.check_output(
        [sys.executable, "-B", "-c", script, str(work), str(media / "base.flv"), str(media / "base.flv")],
        cwd=Path(__file__).resolve().parents[1], timeout=60, text=True,
    )
    info = json.loads(out.splitlines()[-1])
    assert info["called_ffprobe"] == []
    assert info["created_parts"] == [] and list(work.glob("part*.mp4")) == []
    assert info["has_candidate"] and info["kept"] == {"video": 60, "audio": 262} and info["part_count"] == 2
    assert "av" not in sys.modules


def test_analyze_rejects_early_truncated_source_pos(tmp_path, media, monkeypatch):
    # 在有效 FLV 尾部追加 4 MiB 垃圾字节，通过独立收尾子进程验证 PyAV 半途截断被拦截且主进程不加载 av。
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    padded = tmp_path / "padded.flv"
    padded.write_bytes((media / "base.flv").read_bytes() + b"\x00" * (4 * 1024 * 1024))
    with pytest.raises(child.ProcessFailure, match="media_invalid") as exc:
        child.run_process(manifest_for(tmp_path / "truncated", [padded]))
    assert "提前截断" in exc.value.detail
    assert "av" not in sys.modules


def test_finalizer_keeps_normal_io_priority_and_probes_flv_and_ts(tmp_path, media, monkeypatch):
    # 通过真实收尾子进程验证 Windows 仅降 CPU 优先级而不落入极低磁盘 I/O 优先级，且有限探测能正确提取 FLV/TS 双轨签名。
    lock = tmp_path / "lock"
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(lock))
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).resolve().parents[1]))
    files = [media / "base.flv", media / "segment.ts"]
    probe_manifest = manifest_for(tmp_path / "probe", files, probe=True)
    holder_dir = tmp_path / "holder"
    holder_dir.mkdir()
    script = """import sys,time
from src.origin_stream.finalizer_process import global_lock
sys.stdin.readline()
with global_lock():
    print('{"stage":"locked"}',flush=True)
    while not __import__('pathlib').Path('release').exists(): time.sleep(.02)
print('{"result":{"ok":true}}',flush=True)
"""
    locked = threading.Event()
    waiting = threading.Event()
    observed = {}

    def on_stage(stage):
        if stage == "waiting":
            waiting.set()

    with ThreadPoolExecutor(2) as pool:
        holder = pool.submit(
            child.run_process, holder_dir / "m.json",
            command=[sys.executable, "-B", "-c", script],
            cwd=holder_dir, progress=lambda _: locked.set(), idle=30,
        )
        try:
            assert locked.wait(15)
            probe_fut = pool.submit(child.run_process, probe_manifest, cwd=probe_manifest.parent,
                                    progress=on_stage, idle=30, hard=60)
            assert waiting.wait(15)
            procs = [p for p in psutil.Process().children() if str(probe_manifest) in " ".join(p.cmdline())]
            assert len(procs) == 1
            if os.name == "nt":
                observed["nice"] = procs[0].nice()
                observed["ionice"] = procs[0].ionice()
        finally:
            (holder_dir / "release").touch()
        assert holder.result()["ok"]
        signatures = probe_fut.result()["signatures"]

    if os.name == "nt":
        assert observed["nice"] == psutil.BELOW_NORMAL_PRIORITY_CLASS
        assert observed["ionice"] != psutil.IOPRIO_VERYLOW
    assert len(signatures) == 2
    assert all("error" not in item for item in signatures)
    assert signatures[0]["signature"][0] == "h264" and signatures[0]["signature"][5] is True
    assert signatures[1]["signature"][0] == "h264" and signatures[1]["signature"][5] is True
    assert "av" not in sys.modules


def test_finalize_uses_moov_size_zero_copy_and_180s_decode_timeout(tmp_path, media):
    # 通过独立子进程验证主路径使用 moov_size 预留目录头零搬移（关文件 read_bytes 增量为 0），并核对 decode 默认 180 秒超时。
    script = """import inspect, json, sys
from pathlib import Path
import av
import psutil
from src.mvp.dep_manager import DependencyManager
from src.origin_stream import timeline

work = Path(sys.argv[1])
paths = [Path(p) for p in sys.argv[2:]]
tools = DependencyManager().get_media_tools()
seen_options = []
close_reads = []
orig_open = av.open
proc = psutil.Process()

class CloseProxy:
    def __init__(self, inner):
        self._inner = inner
    def __getattr__(self, name):
        return getattr(self._inner, name)
    def close(self):
        before = proc.io_counters().read_bytes
        try:
            return self._inner.close()
        finally:
            close_reads.append(proc.io_counters().read_bytes - before)

def spy_open(target, mode="r", **kw):
    if mode == "w":
        seen_options.append(dict(kw.get("options") or {}))
        return CloseProxy(orig_open(target, mode, **kw))
    return orig_open(target, mode, **kw)

av.open = spy_open
res = timeline.finalize(av, tools, paths, work, lambda stage=None: None)
candidate = work / "candidate.mp4"
timeline.check_mp4_index(candidate)
strict_errs = timeline.decode(tools, candidate, strict=True, audio=True)
default_timeout = inspect.signature(timeline.command).parameters["timeout"].default
print(json.dumps({
    "seen_options": seen_options,
    "close_reads": close_reads,
    "kept": res["kept_counts"],
    "strict_errs": strict_errs,
    "default_timeout": default_timeout,
    "reserved_1000": timeline.reserved_moov_size(1000),
}))
"""
    work = tmp_path / "moov_zero_copy"
    work.mkdir()
    out = subprocess.check_output(
        [sys.executable, "-B", "-c", script, str(work), str(media / "base.flv"), str(media / "base.flv")],
        cwd=Path(__file__).resolve().parents[1], timeout=60, text=True,
    )
    info = json.loads(out.splitlines()[-1])
    assert info["default_timeout"] == 180
    assert info["reserved_1000"] >= 256 * 1024
    assert len(info["seen_options"]) == 1
    assert "moov_size" in info["seen_options"][0]
    assert "movflags" not in info["seen_options"][0]
    assert info["close_reads"] == [0]
    assert info["kept"] == {"video": 60, "audio": 262}
    assert info["strict_errs"] == 0
    assert "av" not in sys.modules


def test_finalize_moov_overflow_falls_back_to_faststart_and_io_heartbeat_tracks_real_progress(tmp_path, media):
    # 1. 强制 moov_size 极小溢出时，自动清理残片并回退一次 +faststart 且产出合格 MP4。
    script = """import json, sys
from pathlib import Path
import av
from src.mvp.dep_manager import DependencyManager
from src.origin_stream import timeline

work = Path(sys.argv[1])
path = Path(sys.argv[2])
tools = DependencyManager().get_media_tools()
timeline.reserved_moov_size = lambda count: 500
stages = []
res = timeline.finalize(av, tools, [path], work, lambda stage=None: stages.append(stage or "packets"))
candidate = work / "candidate.mp4"
timeline.check_mp4_index(candidate)
strict_errs = timeline.decode(tools, candidate, strict=True, audio=True)
print(json.dumps({"stages": stages, "kept": res["kept_counts"], "strict_errs": strict_errs}))
"""
    work = tmp_path / "moov_fallback"
    work.mkdir()
    out = subprocess.check_output(
        [sys.executable, "-B", "-c", script, str(work), str(media / "base.flv")],
        cwd=Path(__file__).resolve().parents[1], timeout=60, text=True,
    )
    info = json.loads(out.splitlines()[-1])
    assert "faststart" in info["stages"]
    assert info["kept"] == {"video": 30, "audio": 131}
    assert info["strict_errs"] == 0

    # 2. 验证 faststart 心跳监测仅在真实 I/O 字节增长时发送心跳，死锁静止时不假活续命。
    pulses = []
    readings = iter([
        SimpleNamespace(read_bytes=100, write_bytes=100),
        SimpleNamespace(read_bytes=200, write_bytes=150),
        SimpleNamespace(read_bytes=200, write_bytes=150),
        SimpleNamespace(read_bytes=200, write_bytes=150),
    ])

    def fake_io():
        return next(readings, SimpleNamespace(read_bytes=200, write_bytes=150))

    with timeline._faststart_io_heartbeat(pulses.append, interval=0.03, io_reader=fake_io):
        time.sleep(0.18)
    assert pulses == ["faststart"]
    assert "av" not in sys.modules


def test_finalizer_subprocess_captures_bounded_stderr_and_logs_sanitized_tail(tmp_path, caplog):
    script = """import sys
sys.stdin.readline()
sys.stderr.write("noise " * 2000 + "\\n")
sys.stderr.write("RuntimeError: fatal boom https://cdn.example/live?token=secret777\\n")
sys.stderr.flush()
sys.exit(3)
"""
    with caplog.at_level("WARNING", logger="src.origin_stream.finalizer_process"):
        with pytest.raises(child.ProcessFailure, match="finalizer_error") as exc:
            child.run_process(tmp_path, command=[sys.executable, "-B", "-c", script], idle=10, hard=15)
    assert "exit=3" in exc.value.detail
    assert "fatal boom" in exc.value.detail
    assert "secret777" not in exc.value.detail and "https://" not in exc.value.detail
    assert len(exc.value.detail) <= 240
    assert "fatal boom" in caplog.text and "secret777" not in caplog.text

    # 验证不足 1 KiB 的 stderr 在子进程阻塞直到 timeout_killed 时也能经 read1 立即捕获。
    hang_script = """import sys, time
sys.stdin.readline()
sys.stderr.write("short stderr before hang\\n")
sys.stderr.flush()
time.sleep(30)
"""
    caplog.clear()
    with caplog.at_level("WARNING", logger="src.origin_stream.finalizer_process"):
        with pytest.raises(child.ProcessFailure, match="timeout_killed") as hang_exc:
            child.run_process(tmp_path, command=[sys.executable, "-B", "-c", hang_script], idle=0.6, hard=5)
    assert "short stderr before hang" in hang_exc.value.detail
    assert "short stderr before hang" in caplog.text


def _patch_flv_tag_ts(tag: bytearray, dts_ms: int, cts_ms: int | None = None) -> None:
    """修改 FLV tag 的 32 位时间戳（低 24 位 + 扩展高 8 位）及可选视频 CTS 偏移。"""
    ts = max(0, int(dts_ms))
    tag[4] = (ts >> 16) & 0xFF
    tag[5] = (ts >> 8) & 0xFF
    tag[6] = ts & 0xFF
    tag[7] = (ts >> 24) & 0xFF
    if cts_ms is not None and tag[0] == 9 and tag[12] == 1:
        cts = int(cts_ms) & 0xFFFFFF
        tag[13] = (cts >> 16) & 0xFF
        tag[14] = (cts >> 8) & 0xFF
        tag[15] = cts & 0xFF


def _read_flv_tag_ts(tag: bytes) -> int:
    return (tag[7] << 24) | (tag[4] << 16) | (tag[5] << 8) | tag[6]


@pytest.mark.parametrize("audio_first", [True, False])
def test_sync_clock_reset_with_identical_silent_aac_survives_dedupe(tmp_path, media_tools, monkeypatch, audio_first):
    """T142：音视频同步时钟复位处恰好遇上相同静音 AAC 帧时，不误判时钟复位不一致且无损成片严格可解。"""
    from src.origin_stream.flv_segmenter import FlvSegmenter

    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    silent_src = tmp_path / f"silent_{audio_first}.flv"
    # 使用全静音 AAC + 20fps 视频，使新纪元起始的静音 AAC 帧载荷与旧纪元完全相同。
    subprocess.run(
        [
            media_tools.ffmpeg, "-nostdin", "-v", "error",
            "-f", "lavfi", "-i", "testsrc2=s=160x96:r=20:d=4",
            "-f", "lavfi", "-i", "anullsrc=r=44100:cl=stereo", "-t", "4",
            "-c:v", "libx264", "-g", "20", "-bf", "0", "-c:a", "aac",
            silent_src,
        ],
        check=True, capture_output=True, timeout=30,
    )
    parser = FlvSegmenter()
    tags = [bytearray(t) for t in parser._tags(silent_src.read_bytes())]
    # 找到约 2.0s 处的视频关键帧及附近音频帧，之后所有音视频包时钟回退约 550ms（与真机 r0002_p0006.flv 同型）。
    cut_v = next(
        i for i, t in enumerate(tags)
        if t[0] == 9 and t[12] == 1 and (t[11] >> 4) == 1 and _read_flv_tag_ts(t) >= 2000
    )
    # 收集切点之前约 600ms 内的静音音频载荷与精确时间戳，使新纪元覆盖整个回退重叠区的静音 AAC 帧全部与旧纪元逐字节相同
    # （完全复现真机 r0002_p0006.flv：26 个重叠静音 AAC 包全被去重吞掉、下个新包已追平旧尾时间戳，导致 audio.resets=[]）。
    prior_audio = [
        (_read_flv_tag_ts(t), bytes(t[11:-4]))
        for t in tags[:cut_v]
        if t[0] == 8 and len(t) > 16 and t[12] == 1 and _read_flv_tag_ts(t) >= 1450
    ]
    assert len(prior_audio) >= 22
    last_prior_audio_ts = prior_audio[-1][0]
    cut_idx = cut_v - 1 if (audio_first and cut_v > 0 and tags[cut_v - 1][0] == 8) else cut_v
    video_shift_ms = 567
    audio_shift_ms = 534
    audio_idx = 0
    for j in range(cut_idx, len(tags)):
        t = tags[j]
        if t[0] == 9 and t[12] == 1:
            _patch_flv_tag_ts(t, _read_flv_tag_ts(t) - video_shift_ms)
        elif t[0] == 8 and len(t) > 16 and t[12] == 1:
            shifted = _read_flv_tag_ts(t) - audio_shift_ms
            if shifted <= last_prior_audio_ts and audio_idx < len(prior_audio):
                ref_ts, ref_payload = prior_audio[audio_idx]
                size = len(ref_payload)
                rebuilt = bytearray(11 + size + 4)
                rebuilt[0] = 8
                rebuilt[1:4] = size.to_bytes(3, "big")
                rebuilt[11:11 + size] = ref_payload
                rebuilt[-4:] = (11 + size).to_bytes(4, "big")
                _patch_flv_tag_ts(rebuilt, ref_ts)
                tags[j] = rebuilt
                audio_idx += 1
            else:
                _patch_flv_tag_ts(t, max(shifted, last_prior_audio_ts + 23))
    assert audio_idx >= 20

    reset_flv = tmp_path / f"reset_{audio_first}.flv"
    reset_flv.write_bytes(parser.header + b"".join(tags))
    work = tmp_path / f"work_{audio_first}"
    result = child.run_process(manifest_for(work, [reset_flv]))
    assert result["kept_counts"]["video"] == 80
    assert result["kept_counts"]["audio"] > 100
    assert timeline.decode(media_tools, work / "candidate.mp4", strict=True, audio=True) == 0
    assert "av" not in sys.modules


def test_video_duplicate_pts_local_repair_and_corruption_cap(tmp_path, media_tools, monkeypatch):
    """T142：合法局部视频重复 PTS 可在安全窗口内无损修复并通过严格解码，大面积坏 PTS 仍拒收。"""
    from src.origin_stream.flv_segmenter import FlvSegmenter

    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    src = tmp_path / "bframe_base.flv"
    subprocess.run(
        [
            media_tools.ffmpeg, "-nostdin", "-v", "error",
            "-f", "lavfi", "-i", "testsrc2=s=160x96:r=10:d=3",
            "-f", "lavfi", "-i", "sine=frequency=440:duration=3:sample_rate=44100",
            "-c:v", "libx264", "-g", "10", "-bf", "0", "-c:a", "aac",
            src,
        ],
        check=True, capture_output=True, timeout=30,
    )
    parser = FlvSegmenter()
    base_tags = [bytearray(t) for t in parser._tags(src.read_bytes())]
    v_indices = [i for i, t in enumerate(base_tags) if t[0] == 9 and t[12] == 1]
    assert len(v_indices) >= 20

    # 1. 局部单点重复 PTS：把第 10 帧 CTS 设为 +100ms，使其 PTS 与第 11 帧（CTS=0）碰撞而 DTS 仍严格递增。
    repaired_tags = [bytearray(t) for t in base_tags]
    i10, i11 = v_indices[10], v_indices[11]
    dt = _read_flv_tag_ts(repaired_tags[i11]) - _read_flv_tag_ts(repaired_tags[i10])
    assert dt > 0
    _patch_flv_tag_ts(repaired_tags[i10], _read_flv_tag_ts(repaired_tags[i10]), cts_ms=dt)
    dup_flv = tmp_path / "dup_pts_local.flv"
    dup_flv.write_bytes(parser.header + b"".join(repaired_tags))
    work = tmp_path / "work_dup_pts"
    result = child.run_process(manifest_for(work, [dup_flv]))
    assert result["kept_counts"]["video"] == 30
    assert result["parts"][0]["pts_repairs"]
    assert timeline.decode(media_tools, work / "candidate.mp4", strict=True, audio=True) == 0

    # 2. 失控连续大面积 PTS 碰撞（15 帧全都指向同一个未来 PTS）必须仍被拦截拒收。
    corrupt_tags = [bytearray(t) for t in base_tags]
    target_pts_ms = _read_flv_tag_ts(corrupt_tags[v_indices[20]])
    for idx in v_indices[5:20]:
        dts_ms = _read_flv_tag_ts(corrupt_tags[idx])
        _patch_flv_tag_ts(corrupt_tags[idx], dts_ms, cts_ms=target_pts_ms - dts_ms)
    corrupt_flv = tmp_path / "dup_pts_corrupt.flv"
    corrupt_flv.write_bytes(parser.header + b"".join(corrupt_tags))
    with pytest.raises(child.ProcessFailure, match="media_invalid"):
        child.run_process(manifest_for(tmp_path / "work_dup_corrupt", [corrupt_flv]))


def test_audio_minor_dts_jitter_repaired_like_video(tmp_path, media, monkeypatch, media_tools):
    """T142：音频小幅局部 DTS 抖动（<= 45000）按视频同口径无损插值修复并严格可解。"""
    from src.origin_stream.flv_segmenter import FlvSegmenter

    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    parser = FlvSegmenter()
    tags = [bytearray(t) for t in parser._tags((media / "base.flv").read_bytes())]
    a_indices = [i for i, t in enumerate(tags) if t[0] == 8 and len(t) > 16 and t[12] == 1]
    assert len(a_indices) >= 30
    # 将第 15 个音频包时间戳回退 40ms（超过单帧 23.2ms 使 dts[15] < dts[14]，仍在 <= 45000 容忍范围内）。
    i15 = a_indices[15]
    orig_ts = _read_flv_tag_ts(tags[i15])
    _patch_flv_tag_ts(tags[i15], orig_ts - 40)
    jitter_flv = tmp_path / "audio_jitter.flv"
    jitter_flv.write_bytes(parser.header + b"".join(tags))
    work = tmp_path / "work_audio_jitter"
    result = child.run_process(manifest_for(work, [jitter_flv]))
    assert result["kept_counts"]["audio"] == 131
    assert result["parts"][0]["dts_repairs"]
    assert timeline.decode(media_tools, work / "candidate.mp4", strict=True, audio=True) == 0


def _ffprobe_packet_monotonicity(media_tools, path: Path) -> dict[str, dict[str, int]]:
    data = json.loads(
        subprocess.check_output(
            [
                media_tools.ffprobe, "-v", "error",
                "-show_entries", "packet=codec_type,dts",
                "-of", "json", str(path),
            ],
            timeout=30,
        )
    )
    stats: dict[str, dict[str, int]] = {}
    last: dict[str, int] = {}
    for pkt in data["packets"]:
        kind = pkt["codec_type"]
        if kind not in ("video", "audio"):
            continue
        dts = int(pkt["dts"])
        st = stats.setdefault(kind, {"count": 0, "lt_dts": 0, "eq_dts": 0})
        st["count"] += 1
        if kind in last:
            if dts < last[kind]:
                st["lt_dts"] += 1
            elif dts == last[kind]:
                st["eq_dts"] += 1
        last[kind] = dts
    return stats


def _make_h264_aac_flv(
    media_tools,
    out: Path,
    *,
    video_src: str = "testsrc2=s=160x96:r=20:d=4",
    audio_src: str = "sine=frequency=440:duration=4:sample_rate=44100",
    duration: str | None = None,
) -> Path:
    args = [
        media_tools.ffmpeg, "-nostdin", "-v", "error",
        "-f", "lavfi", "-i", video_src,
        "-f", "lavfi", "-i", audio_src,
    ]
    if duration is not None:
        args += ["-t", duration]
    args += ["-c:v", "libx264", "-g", "20", "-bf", "0", "-c:a", "aac", str(out)]
    subprocess.run(args, check=True, capture_output=True, timeout=30)
    return out


def _split_flv_config_and_media(raw_bytes: bytes):
    from src.origin_stream.flv_segmenter import FlvSegmenter

    parser = FlvSegmenter()
    tags = [bytes(t) for t in parser._tags(raw_bytes)]
    config = []
    media_tags = []
    for tag in tags:
        is_media = (tag[0] == 9 and len(tag) > 12 and tag[12] == 1) or (
            tag[0] == 8 and len(tag) > 12 and tag[12] == 1
        )
        if is_media:
            media_tags.append(tag)
        else:
            config.append(tag)
    return parser.header, config, media_tags


@pytest.mark.parametrize("mode", ["opening_missing_audio_2500ms", "mid_missing_audio_300ms"])
def test_t161_outdoor_paired_rewind_prefers_more_complete_replay(
    setup, media_tools, tmp_path, monkeypatch, mode
):
    """T161：同纪元 CDN 成对倒带重播（0.3s 与 2.5s）从 IDR 起头且补齐首遍缺音时，择优替换并严格可解。"""
    store, session, key = setup
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", session["recording_root"])
    base_flv = _make_h264_aac_flv(media_tools, tmp_path / f"base_{mode}.flv")
    header, config, media_tags = _split_flv_config_and_media(base_flv.read_bytes())
    orig_v = sum(1 for t in media_tags if t[0] == 9)
    orig_a = sum(1 for t in media_tags if t[0] == 8)

    if mode == "opening_missing_audio_2500ms":
        # 首遍播至 2.5s 时开场缺失前 0.16s 音频；随后音视频成对倒回 0.0s 重播完整 GOP 至 2.5s 再接续 4.0s。
        first_pass = [
            t for t in media_tags
            if _read_flv_tag_ts(t) <= 2500 and not (t[0] == 8 and _read_flv_tag_ts(t) < 160)
        ]
        replay_full = [t for t in media_tags if _read_flv_tag_ts(t) <= 2500]
        tail = [t for t in media_tags if _read_flv_tag_ts(t) > 2500]
        dropped_first_audio = sum(1 for t in media_tags if t[0] == 8 and _read_flv_tag_ts(t) < 160)
        assert dropped_first_audio >= 5
        assembled = header + b"".join(config + first_pass + replay_full + tail)
    else:
        # 首遍播至 1.3s 时，在 [1.0s, 1.3s] 之间丢失 3 帧音频；随后成对倒回 1.0s（IDR）重播 0.3s 再续至 4.0s。
        mid_audio = [i for i, t in enumerate(media_tags) if t[0] == 8 and 1000 <= _read_flv_tag_ts(t) <= 1300]
        drop_set = set(mid_audio[1:4])
        assert len(drop_set) == 3
        first_pass = [t for i, t in enumerate(media_tags) if _read_flv_tag_ts(t) <= 1300 and i not in drop_set]
        replay_full = [t for t in media_tags if 1000 <= _read_flv_tag_ts(t) <= 1300]
        tail = [t for t in media_tags if _read_flv_tag_ts(t) > 1300]
        assembled = header + b"".join(config + first_pass + replay_full + tail)

    row = source(store, session, assembled)
    pk = reserve(store, key, [row])
    process_volume(store, pk, Finalization(store).check_cancel)
    vol = volume(store)
    assert vol["state"] == "published" and vol["sources_cleaned"] == 1, (vol["error_code"], vol["error_detail"])
    out_mp4 = Path(vol["file_path"])
    assert out_mp4.is_file()
    timeline.check_mp4_index(out_mp4)
    assert timeline.decode(media_tools, out_mp4, strict=True, audio=True) == 0
    ver = json.loads(vol["verification"])
    # 视频帧数绝不翻倍重复，首遍丢失的音频帧全部补回。
    assert ver["kept_counts"]["video"] == orig_v
    assert ver["kept_counts"]["audio"] == orig_a
    mono = _ffprobe_packet_monotonicity(media_tools, out_mp4)
    assert mono["video"]["lt_dts"] == 0 and mono["video"]["eq_dts"] == 0
    assert mono["audio"]["lt_dts"] == 0 and mono["audio"]["eq_dts"] == 0
    assert "av" not in sys.modules


def test_t161_partial_and_nested_rewind_keeps_first_pass_and_drops_stale_audio(
    tmp_path, media_tools, monkeypatch
):
    """T161：半截重播与嵌套多次倒带夹杂落后旧音频残包时，保完整首遍、剔除残包且严解码全过。"""
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    base_flv = _make_h264_aac_flv(media_tools, tmp_path / "nested_base.flv")
    header, config, media_tags = _split_flv_config_and_media(base_flv.read_bytes())
    orig_v = sum(1 for t in media_tags if t[0] == 9)

    # 首遍完整 0..3.0s（故意在 1.1s 缺 2 帧音频以便让半截重播带入首遍未见过的落后音频包）。
    stale_audio_idxs = [i for i, t in enumerate(media_tags) if t[0] == 8 and 1050 <= _read_flv_tag_ts(t) <= 1150][:2]
    assert len(stale_audio_idxs) == 2
    first_pass = [t for i, t in enumerate(media_tags) if _read_flv_tag_ts(t) <= 3000 and i not in set(stale_audio_idxs)]
    # 嵌套两次半截重播：1.0s..2.0s，接着立刻又倒回 1.0s..2.3s（均未覆盖到 3.0s 高水位，且含未见过的旧音频包）。
    partial_1 = [t for t in media_tags if 1000 <= _read_flv_tag_ts(t) <= 2000]
    partial_2 = [t for t in media_tags if 1000 <= _read_flv_tag_ts(t) <= 2300]
    tail = [t for t in media_tags if _read_flv_tag_ts(t) > 3000]

    raw = tmp_path / "nested_partial.flv"
    raw.write_bytes(header + b"".join(config + first_pass + partial_1 + partial_2 + tail))
    work = tmp_path / "work_nested_partial"
    result = child.run_process(manifest_for(work, [raw]))
    out_mp4 = work / "candidate.mp4"
    timeline.check_mp4_index(out_mp4)
    assert timeline.decode(media_tools, out_mp4, strict=True, audio=True) == 0
    assert result["kept_counts"]["video"] == orig_v
    assert result["kept_counts"]["audio"] == sum(1 for t in first_pass + tail if t[0] == 8)
    mono = _ffprobe_packet_monotonicity(media_tools, out_mp4)
    assert mono["video"]["lt_dts"] == 0 and mono["video"]["eq_dts"] == 0
    assert mono["audio"]["lt_dts"] == 0 and mono["audio"]["eq_dts"] == 0
    assert "av" not in sys.modules


@pytest.mark.parametrize("reset_at_ms", [300, 1800])
def test_t161_unmatched_video_clock_reset_concatenates_new_epoch(
    tmp_path, media_tools, monkeypatch, reset_at_ms
):
    """T161：无重复视频包的成对时钟归零（含 <= 0.5s 与 > 0.5s），清空去重窗并零丢包顺延拼接。"""
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", str(tmp_path))
    # 两段不同画面内容（testsrc2 vs smptebars）+ 相同静音 AAC，保证视频零重复而静音 AAC 逐字节重复。
    part1_flv = _make_h264_aac_flv(
        media_tools,
        tmp_path / f"epoch1_{reset_at_ms}.flv",
        video_src="testsrc2=s=160x96:r=20:d=3",
        audio_src="anullsrc=r=44100:cl=stereo",
        duration="3",
    )
    part2_flv = _make_h264_aac_flv(
        media_tools,
        tmp_path / f"epoch2_{reset_at_ms}.flv",
        video_src="smptebars=s=160x96:r=20:d=3",
        audio_src="anullsrc=r=44100:cl=stereo",
        duration="3",
    )
    header, config1, media1 = _split_flv_config_and_media(part1_flv.read_bytes())
    _, _, media2 = _split_flv_config_and_media(part2_flv.read_bytes())

    seg1 = [t for t in media1 if _read_flv_tag_ts(t) <= reset_at_ms]
    seg2 = [t for t in media2 if _read_flv_tag_ts(t) <= 2000]
    exp_v = sum(1 for t in seg1 if t[0] == 9) + sum(1 for t in seg2 if t[0] == 9)
    exp_a = sum(1 for t in seg1 if t[0] == 8) + sum(1 for t in seg2 if t[0] == 8)
    assert exp_v > 40 and exp_a > 90

    combined = tmp_path / f"clock_reset_{reset_at_ms}.flv"
    combined.write_bytes(header + b"".join(config1 + seg1 + seg2))
    work = tmp_path / f"work_reset_{reset_at_ms}"
    result = child.run_process(manifest_for(work, [combined]))
    out_mp4 = work / "candidate.mp4"
    timeline.check_mp4_index(out_mp4)
    assert timeline.decode(media_tools, out_mp4, strict=True, audio=True) == 0
    # 绝不误删任何一包新画面或新纪元静音 AAC。
    assert result["kept_counts"]["video"] == exp_v
    assert result["kept_counts"]["audio"] == exp_a
    # 总时长约为两段之和（reset_at_ms + 2000ms）。
    expected_sec = (reset_at_ms + 2000) / 1000.0
    assert result["duration_sec"] >= expected_sec - 0.15
    mono = _ffprobe_packet_monotonicity(media_tools, out_mp4)
    assert mono["video"]["lt_dts"] == 0 and mono["video"]["eq_dts"] == 0
    assert mono["audio"]["lt_dts"] == 0 and mono["audio"]["eq_dts"] == 0
    assert "av" not in sys.modules


def test_t161_unpaired_large_single_track_jump_rejected_and_preserves_source(
    setup, media_tools, tmp_path, monkeypatch
):
    """T161 负向护栏：单轨大幅逆跳无配对且无重复视频包时，拒发 media_invalid 并完好保留原 FLV 不删。"""
    store, session, key = setup
    monkeypatch.setenv("MUMU_ORIGIN_LOCK_DIR", session["recording_root"])
    base_flv = _make_h264_aac_flv(media_tools, tmp_path / "single_jump_base.flv")
    header, config, media_tags = _split_flv_config_and_media(base_flv.read_bytes())

    corrupted = []
    for t in media_tags:
        b = bytearray(t)
        ts = _read_flv_tag_ts(b)
        # 仅将 2.5s 之后的视频轨大幅回退 1.5s，音频轨继续单调前进且视频无重复载荷。
        if b[0] == 9 and ts >= 2500:
            _patch_flv_tag_ts(b, ts - 1500)
        corrupted.append(bytes(b))

    row = source(store, session, header + b"".join(config + corrupted))
    pk = reserve(store, key, [row])
    process_volume(store, pk, Finalization(store).check_cancel)
    vol = volume(store)
    assert vol["state"] == "failed"
    assert vol["error_code"] == "media_invalid"
    assert vol["sources_cleaned"] == 0
    assert Path(row["raw_path"]).is_file()
    assert "av" not in sys.modules

