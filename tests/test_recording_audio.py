"""真实轨道、坏包及采集启动故障，所有素材都在本批隔离目录中生成。"""
import json
from pathlib import Path
from queue import Queue
import subprocess
import time

import pytest

from src.worker import segment_verifier as media
from src.worker.continuous_pipeline import ContinuousPipeline
from worker_harness import build_worker
from test_media_queue import sample,step
from contextlib import closing
from src.orchestrator.storage import Store


def generate(tools,path,seconds=4,audio=4,delay=0,silent=False):
    args=[str(tools.ffmpeg),"-v","error","-n","-f","lavfi","-i",
          f"color=c=blue:s=96x64:r=4:d={seconds}"]
    if audio:
        sound = "anullsrc=r=24000:cl=mono" if silent else "sine=frequency=500:sample_rate=24000"
        args += ["-itsoffset",str(delay),"-f","lavfi","-i",f"{sound}:duration={audio}","-c:a","aac"]
    subprocess.run([*args,"-c:v","libx264","-preset","ultrafast","-g","8",str(path)],
                   check=True,capture_output=True,timeout=45)
    return path


@pytest.mark.parametrize("seconds,audio,delay,silent,expected",[
    (4,4,0,False,""),(4,4,0,True,""),(4,0,0,False,"缺音轨"),
    (1800,120,0,False,"疑似局部缺音"),(5,3,2,False,"疑似局部缺音")])
def test_audio_coverage(tmp_path,media_tools,seconds,audio,delay,silent,expected):
    path=generate(media_tools,tmp_path/"source.mp4",seconds,audio,delay,silent)
    trace=[]
    token=media.media_trace.set(trace)
    try:
        result=media.prepare_recorded_mp4(path,media_tools.ffprobe,work_path=tmp_path/"copy.mp4")
    finally:
        media.media_trace.reset(token)
    assert result.has_audio==bool(audio) and result.has_video
    assert len(result.warnings)==int(bool(expected)),result.warnings
    if expected:
        assert result.warnings[0].startswith(expected)
    if seconds==1800:
        assert "120." in result.warnings[0] and "1800.000" in result.warnings[0]
    assert sum(c["stage"]=="媒体信息探测" for c in trace)==2
    assert not any("完整解码" in c["stage"] for c in trace)
    if not audio:
        with pytest.raises(ValueError,match="音频轨缺失"):
            media.verify_playable_mp4(path,media_tools.ffprobe)


def corrupt(tools,path,track,count):
    packets=json.loads(subprocess.check_output([str(tools.ffprobe),"-v","error","-select_streams",track,
        "-show_entries","packet=pos,size","-of","json",str(path)],timeout=15))["packets"]
    with path.open("r+b") as stream:
        for p in packets[1:count+1]:
            stream.seek(int(p["pos"]))
            stream.write(bytes([255])*int(p["size"]))


@pytest.mark.parametrize("count,action",[(1,"已修复音轨"),(1000,"音轨无法修复")])
def test_actual_audio_damage_preserves_original(tmp_path,media_tools,count,action):
    path=generate(media_tools,tmp_path/"source.mp4")
    corrupt(media_tools,path,"a:0",count)
    with closing(Store(tmp_path/"db")) as store:
        _,job,folder=sample(store,tmp_path,path)
        original=folder/"part_000001.mp4"
        saved=original.read_bytes()
        row=step(store,job,1,time.time())
        assert row["phase"]=="validated",(row["detail"],row["trace"])
        result=json.loads(row["decoded"])
        assert result["audio_action"].startswith(action),result
        assert row["preserve_reason"] and result["has_audio"]==(count==1)
        assert step(store,job,1,time.time())["phase"]=="staged"
        row=step(store,job,1,time.time())
        assert original.read_bytes()==saved and row["work"] and Path(row["work"]).is_file()
        from src.orchestrator import session_ledger, simulator_volumes
        key = (row["target_id"], row["session_key"])
        with store.transaction() as db:
            db.execute("UPDATE jobs SET status='finished',stop_reason='manual_stop',ended_at=? WHERE id=?", (time.time(), job))
            session_ledger.close_session(db, *key, "manual_stop", now=time.time(), merge_grace_sec=0)
        mgr = simulator_volumes.SimulatorVolumeManager(store, clock=time.time)
        while mgr.step_once():
            pass
        vol = store.row("SELECT * FROM simulator_volumes WHERE target_id=? AND session_key=? AND volume_index=1", key)
        assert vol and vol["state"] == "published" and vol["sources_cleaned"] == 1
        assert original.read_bytes()==saved
        output=Path(vol["file_path"])
        assert media.verify_playable_mp4(output,media_tools.ffprobe,allow_video_only=True).has_audio==(count==1)
        assert not original.samefile(output)


def test_bad_video_never_becomes_audio_failure(tmp_path,media_tools):
    path=generate(media_tools,tmp_path/"source.mp4")
    corrupt(media_tools,path,"v:0",4)
    stages=[]
    with pytest.raises((ValueError,OSError)):
        media.prepare_recorded_mp4(path,media_tools.ffprobe,work_path=tmp_path/"copy.mp4",save=stages.append)
    assert [s["stage"] for s in stages]==["copied"]


def test_probe_timeout_resumes_same_complete_copy(tmp_path,media_tools,monkeypatch):
    path=generate(media_tools,tmp_path/"source.mp4")
    original=media.verify_playable_mp4
    calls=[]
    def timeout(work,*args,**kwargs):
        calls.append(media.media_file_identity(work))
        if len(calls)==1:
            raise TimeoutError("测试探测超时")
        return original(work,*args,**kwargs)
    monkeypatch.setattr(media,"verify_playable_mp4",timeout)
    with closing(Store(tmp_path/"db")) as store:
        _,job,_=sample(store,tmp_path,path)
        row=step(store,job,1,time.time())
        assert row["phase"]=="retry"
    with closing(Store(tmp_path/"db")) as store:
        row=step(store,job,1,time.time()+60)
        assert row["phase"]=="validated" and calls[0]==calls[1]
        assert json.loads(row["decoded"])["has_audio"] and not row["preserve_reason"]


@pytest.mark.parametrize("line,audio_only", [
    ("[server] ERROR: Could not capture audio playback", True),
    ("[server] ERROR: Could not create default audio encoder for aac", True),
    ("[server] ERROR: Audio encoder 'missing' for aac not found", True),
    ("WARN: Demuxer 'audio': stream explicitly disabled by the device", True),
    ("ERROR: Demuxer 'audio': stream configuration error on the device", True),
    ("ERROR: Demuxer 'audio': stream disabled due to unsupported codec", True),
    ("ERROR: Demuxer 'video': stream configuration error on the device", False),
    ("ERROR: Demuxer 'audio': stream disabled due to connection error", False),
    ("ERROR: Audio encoder 'example' for aac started", False),
    ("ERROR: MediaCodec error", False),
    ("WARN: Device disconnected", False),
])
def test_audio_startup_uses_scrcpy_diagnostics(tmp_path, line, audio_only):
    pipe = ContinuousPipeline("合成", tmp_path/"out", "scrcpy.exe", "adb.exe", 4, "ffmpeg.exe")
    pipe._log_capture_line(line)
    assert pipe.audio_start_error == (line if audio_only else "")
    assert pipe.device_disconnected == line.endswith("Device disconnected")


@pytest.mark.parametrize("failures,expected",[(1,[False,False]),(2,[False,False,True])])
def test_startup_audio_retry(monkeypatch,tmp_path,valid_media,failures,expected):
    h=build_worker(monkeypatch,tmp_path,valid_media,total=3)
    h.controller.config.job_id=h.controller.run_id
    h.controller.config.session_key="synthetic"
    h.controller._admission_replies=Queue()
    monkeypatch.setattr('src.worker.controller.AdbDeviceClient.is_device_ready',lambda _:True)
    send=h.controller.emitter.emit
    def admit(event,**fields):
        send(event,**fields)
        if event.event=="adb_admission":
            h.controller._admission_replies.put([h.controller.config.job_id,"synthetic",event.token])
    monkeypatch.setattr(h.controller.emitter,"emit",admit)
    start=h.pipeline_type.start
    def fail_audio(pipe):
        assert all(p.stopped for p in h.pipelines[:-1])
        start(pipe)
        if pipe.epoch<=failures:
            pipe.audio_start_error="ERROR: Audio disabled"
            pipe.stop()
            raise RuntimeError("启动失败")
    monkeypatch.setattr(h.pipeline_type,"start",fail_audio)
    assert h.controller.run()==0,h.events()[-3:]
    assert [p.video_only for p in h.pipelines]==expected
    assert all(p.stopped for p in h.pipelines)
    assert bool([e for e in h.events() if e.get("flag")=="audio_unavailable"])==expected[-1]


def test_video_only_real_pipe(tmp_path,media_tools):
    source=generate(media_tools,tmp_path/"source.mp4",12,0)
    ff=str(media_tools.ffmpeg)
    def producer(name,directory):
        return subprocess.Popen([ff,"-v","error","-y","-re","-i",str(source),"-map","0:v:0","-c","copy",
            "-cluster_time_limit","200","-flush_packets","1","-f","matroska",name],
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf8",
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    pipe=ContinuousPipeline("合成",tmp_path/"out","scrcpy.exe","adb.exe",4,ff,producer_factory=producer)
    pipe.video_only=True
    try:
        pipe.start(timeout_sec=11)
        assert "--no-audio" in pipe.command and "--require-audio" not in pipe.command
        assert pipe.monitor.first_video_at and pipe.media_time()>0
        deadline=time.monotonic()+10
        while pipe.is_recording() and pipe.media_time()<6 and time.monotonic()<deadline:
            time.sleep(.1)
    finally:
        pipe.stop()
    first=pipe.directory/"part_000001.mp4"
    result=media.prepare_recorded_mp4(first,media_tools.ffprobe,work_path=tmp_path/"first.mp4")
    assert result.has_video and not result.has_audio and result.duration>=3
