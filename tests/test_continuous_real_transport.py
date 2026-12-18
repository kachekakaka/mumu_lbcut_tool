"""真实 Windows 命名管道 + ffmpeg 无重编码分段；不是 MuMu 实机测试。"""
import json,os,subprocess,sys,time
from pathlib import Path
import pytest
import src.worker.stream_monitor as stream_monitor
from src.worker.continuous_pipeline import ContinuousPipeline,NamedPipeBridge
from src.worker.segment_verifier import prepare_recorded_mp4


@pytest.mark.skipif(os.name!='nt',reason='当前产品传输为 Windows 命名管道')
@pytest.mark.parametrize('analyzer',['real','stuck'])
def test_realtime_segments_preserve_every_encoded_packet(monkeypatch,tmp_path,valid_media,media_tools,analyzer):
    ff=str(media_tools.ffmpeg);probe=str(media_tools.ffprobe)
    spawned=[]
    original_init=stream_monitor.Analyzer.__init__
    def track(self,*args,**kwargs):
        original_init(self,*args,**kwargs);spawned.append(self)
    monkeypatch.setattr(stream_monitor.Analyzer,'__init__',track)
    if analyzer=='stuck':
        # 分析一路存活但从不读输入：录像写入不得受反压。
        monkeypatch.setattr(stream_monitor,'build_command',
            lambda exe:[sys.executable,'-c','import time;time.sleep(120)'])
    reference=tmp_path/'transport-reference.mkv'
    original=NamedPipeBridge.start
    class Tee:
        def __init__(self,sink):self.sink=sink;self.file=reference.open('xb')
        def write(self,data):
            written=self.sink.write(data)
            if written:self.file.write(data[:written])
            return written
        def flush(self):self.sink.flush();self.file.flush()
        def close(self):self.file.close();self.sink.close()
    monkeypatch.setattr(NamedPipeBridge,'start',lambda self,sink,tap=None:original(self,Tee(sink),tap))
    def producer(pipe,directory):
        return subprocess.Popen([ff,'-hide_banner','-loglevel','error','-y','-re','-stream_loop','10',
            '-i',str(valid_media),'-t','11','-map','0','-c','copy','-f','matroska',pipe],
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf8',
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    p=ContinuousPipeline('synthetic',tmp_path/'out',Path('scrcpy.exe'),Path('adb.exe'),
                         segment_duration_sec=2,ffmpeg_exe=ff,producer_factory=producer)
    try:
        p.start();capture=p._proc.pid;mux=p._mux.pid
        before_stop=set();deadline=time.monotonic()+20
        while p._proc.poll() is None and time.monotonic()<deadline:
            assert p._proc.pid==capture and p._mux.pid==mux
            before_stop.update(f.index for f in p.fragments() if f.closed)
            time.sleep(.1)
        assert p.stop(),p.failure_details()
        fragments=p.fragments();assert len(fragments)>=3 and len(before_stop)>=2
        assert all(f.closed for f in fragments)
        for f in fragments:
            assert prepare_recorded_mp4(f.path,media_tools.ffprobe).is_valid
        def packets(path,stream):
            data=json.loads(subprocess.check_output([probe,'-v','error','-select_streams',stream,
                '-show_packets','-show_data','-show_entries','packet=data',
                '-of','json',str(path)],timeout=10))
            return [packet['data'] for packet in data['packets']]
        for stream in ('v:0','a:0'):
            expected=packets(reference,stream)
            actual=[packet for f in fragments for packet in packets(f.path,stream)]
            assert expected and actual==expected
        # 循环输入含 AAC padding；不同版本的 CSV 端点可留间隔。
        # 无漏包/重包由上面的全部编码包逐字节、按顺序对比判定。
        for a,b in zip(fragments,fragments[1:]):
            assert a.start_pts < a.end_pts <= b.start_pts < b.end_pts
        assert p.bridge.bytes_forwarded==reference.stat().st_size
        details=p.progress_details()
        assert details['last_read'] <= details['write_started'] <= details['write_finished'] <= details['sampled_at']
        assert details['bridge_stage']=='closed' and details['mux_advance'] is not None
        assert (details['frame_advance'] is not None)==(analyzer=='real')
        assert (p.monitor.frame_seq>0)==(analyzer=='real')
        assert spawned and all(a.proc.poll() is not None for a in spawned)
    finally:
        p.stop()


@pytest.mark.skipif(os.name!='nt',reason='当前产品传输为 Windows 命名管道')
def test_total_duration_is_cut_by_muxer_on_media_timeline(tmp_path,media_tools):
    ff=str(media_tools.ffmpeg);probe=str(media_tools.ffprobe)
    # 与 scrcpy 输出一致：Constrained Baseline、无 B 帧、2 秒一个关键帧（分装器 -t 按 DTS 截止）。
    source=tmp_path/'baseline.mp4'
    subprocess.run([ff,'-v','error','-n','-f','lavfi','-i','testsrc=size=96x64:rate=8','-f','lavfi',
        '-i','sine=frequency=1000:sample_rate=24000','-t','2','-c:v','libx264','-profile:v','baseline',
        '-g','16','-pix_fmt','yuv420p','-c:a','aac','-shortest',str(source)],check=True,capture_output=True,timeout=20)
    def producer(pipe,directory):
        # 生产者比总时长多录 4 秒：截止只能来自分装器，而不是采集端停止。
        return subprocess.Popen([ff,'-hide_banner','-loglevel','error','-y','-re','-stream_loop','20',
            '-i',str(source),'-t','12','-map','0','-c','copy','-f','matroska',pipe],
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding='utf8',
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    p=ContinuousPipeline('synthetic',tmp_path/'out',Path('scrcpy.exe'),Path('adb.exe'),
                         segment_duration_sec=4,ffmpeg_exe=ff,producer_factory=producer,total_duration_sec=8)
    elapsed=[]
    try:
        p.start();deadline=time.monotonic()+30
        while not p.reached_total_duration() and time.monotonic()<deadline:
            p.fragments();elapsed.append(p.get_current_segment_elapsed())
            assert p._mux.poll() is None or p._mux.poll()==0,p.failure_details()
            time.sleep(.1)
        assert p.reached_total_duration(),p.failure_details()
        assert p._proc.poll() is None,'采集端仍在运行时分装器已按总时长结束'
        assert p.stop(),p.failure_details()
        fragments=p.fragments()
        assert [f.index for f in fragments]==[1,2] and all(f.closed for f in fragments)
        assert 7.8<=fragments[-1].end_pts<=8.05
        total=sum(float(subprocess.check_output([probe,'-v','error','-show_entries','format=duration',
            '-of','csv=p=0',str(f.path)],text=True,timeout=10)) for f in fragments)
        assert 7.5<=total<=8.1
        # 分装器进度约每秒刷新一次；换片归零的计算另有确定性用例。
        assert max(elapsed)>0
    finally:
        p.stop()


def test_segment_elapsed_counts_from_last_sealed_cut(tmp_path):
    p=ContinuousPipeline('synthetic',tmp_path,'scrcpy.exe','adb.exe',4,'ffmpeg.exe')
    p.directory.mkdir()
    assert p.get_current_segment_elapsed()==0
    p.progress['out_time_us']='4200000'
    (p.directory/'part_000001.mp4').touch()
    p.fragment_updates()
    assert p.get_current_segment_elapsed()==4.2
    p.progress['out_time_us']='5100000'
    (p.directory/'segments.csv').write_text('part_000001.mp4,0,4\n', encoding='utf8')
    p.fragment_updates()
    assert round(p.get_current_segment_elapsed(),3)==1.1
    p.progress['out_time_us']='N/A';p.progress['out_time_ms']='6000000'
    assert round(p.get_current_segment_elapsed(),3)==2.0


def test_pipe_cancel_without_producer_releases_thread(tmp_path):
    if os.name!='nt':pytest.skip('Windows only')
    import io
    bridge=NamedPipeBridge();bridge.start(io.BytesIO());bridge.cancel.set()
    assert bridge.join(2)
    assert bridge.done.is_set()


@pytest.mark.skipif(os.name != "nt", reason="使用 Windows 录制管线")
@pytest.mark.parametrize("clip", ["静止", "有声无画", "视频中途停住", "有视频轨但无首帧"])
def test_restart_with_real_media(tmp_path, media_tools, clip):
    """实时送入静态 H.264 帧与 AAC，检查真实解码首帧和封装进度。"""
    ff = str(media_tools.ffmpeg)
    source = tmp_path / "sample.mkv"
    command = [ff, "-v", "error", "-f", "lavfi", "-i", "sine=frequency=900:sample_rate=24000:duration=18"]
    if clip != "有声无画":
        duration = 3 if clip == "视频中途停住" else 18
        command += ["-f", "lavfi", "-i", f"color=c=gray:size=128x80:rate=12:duration={duration}",
                    "-map","1:v","-c:v","libx264","-tune","zerolatency","-g","12"]
    command += ["-map","0:a","-c:a","aac",str(source)]
    subprocess.run(command, check=True, capture_output=True, timeout=30)
    def producer(name, directory):
        drop = ["-bsf:v", "noise=drop=1", "-max_interleave_delta", "100000"] if clip == "有视频轨但无首帧" else []
        return subprocess.Popen([ff,"-loglevel","error","-y","-re","-i",str(source),
            "-map","0","-c","copy",*drop,"-cluster_time_limit","250","-flush_packets","1","-f","matroska",name],
            stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True,encoding="utf8",
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP)
    pipe = ContinuousPipeline("合成",tmp_path/"out","scrcpy.exe","adb.exe",5,ff,producer_factory=producer)
    pipe.verify_restart = True
    samples = []
    def tick():
        if pipe.monitor:
            samples.append((time.monotonic(), pipe.monitor.first_video_at, pipe.monitor.frame_seq, pipe.media_time()))
        return True
    pipe.wait_hook = tick
    try:
        if clip == "静止":
            pipe.start(timeout_sec=8)
            assert time.monotonic() - pipe.monitor.first_video_at >= 10
            # T92 改为仅解关键帧（-skip_frame nokey，本样本 rate=12 / -g 12 约每秒 1 关键帧），同时核对分装器真实帧数与媒体时长
            assert pipe.monitor.frame_seq >= 8 and int(pipe.progress.get("frame") or 0) >= 80 and pipe.media_time() >= 8
        elif clip == "有视频轨但无首帧":
            with pytest.raises(TimeoutError, match="首个视频帧"):
                pipe.start(timeout_sec=5)
            assert pipe.bridge.bytes_forwarded > 0 and not any(s[2] for s in samples)
        else:
            with pytest.raises((TimeoutError, RuntimeError)):
                pipe.start(timeout_sec=8)
            assert any(s[1] is not None for s in samples) == (clip == "视频中途停住")
    finally:
        pipe.stop()
        (tmp_path/"restart-samples.json").write_text(json.dumps(samples),encoding="utf8")
