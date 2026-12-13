"""只读核验中断后的原任务自动续录，交接和归档分开判断。"""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.orchestrator import recording_archive
from scripts._longrun_recovery import verified_normal
from src.worker.segment_verifier import verify_segment_file


def recovery_clips(events, job, after_generation):
    """只返回触发中断之后、通过稳定观察的同一次采集所封的常规片。"""
    tokens = set()
    start = request = None
    previous_stop = 0
    generation = 0
    triggered = healed = failed = False
    clips, failures = [], []
    workers = [e for e in events if e['event'] == 'worker_started']
    if len(workers) != 1 or (workers[0]['pid'], workers[0]['vmindex']) != (job['pid'], job['vmindex']):
        raise ValueError('录制进程或实例不符')
    for e in events:
        if (e['job_id'], e['run_id']) != (job['id'], job['worker_run_id']):
            raise ValueError('事件属于其他任务或 Worker')
        kind = e['event']
        if kind == 'adb_admission':
            token = e['token']
            if not token or token in tokens or e['session_key'] != job['session_key']:
                raise ValueError('放行请求重复或场次不符')
            if triggered and (start is not None or e['timestamp'] < previous_stop):
                raise ValueError('旧采集尚未退出或提前申请续录')
            tokens.add(token)
            request = e
        elif kind == 'capture_session' and e['action'] == 'started':
            launch = e['capture_launch_at']
            if (start is not None or e['generation_id'] <= generation or request is None
                    or not previous_stop <= request['timestamp'] <= launch):
                raise ValueError('新采集缺少独立放行或与旧采集重叠')
            generation, start, request = e['generation_id'], e, None
            healed = failed = False
        elif kind == 'capture_session' and e['action'] == 'stopped':
            if start is None or e['generation_id'] != generation or e['capture_stopped_at'] < start['capture_launch_at']:
                raise ValueError('采集起止无法配对')
            if generation == after_generation:
                triggered = True
            previous_stop, start = e['capture_stopped_at'], None
        elif triggered and kind == 'recovery_attempt_failed':
            request = None
            failures.append({'generation': e['generation_id'], 'reason': e['reason'], 'progress': e.get('progress')})
            if e['generation_id'] == generation:
                failed = True
        elif triggered and kind == 'stall_healed' and e['action'] == 'capture_recovered':
            if (start and e['generation_id'] == generation and e['room_identity_status'] == 'verified'
                    and 0 < start['first_media_observed_at'] <= e['timestamp'] - 10):
                healed = True
        elif (triggered and healed and not failed and kind == 'segment_handed_off' and not e['is_final']
              and e.get('closed') and not e.get('interruption_reason') and not e.get('tail')
              and e['generation_id'] == generation):
            clips.append((generation, e['segment_index'], e['file_path']))
    return clips, failures


def check(database, job_id, after_generation, media_bin):
    with closing(sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        job = recording_archive.admitted_job(db, job_id)
        if job is None:
            raise ValueError('找不到指定任务')
        rows = db.execute("""SELECT payload FROM events WHERE job_id=? AND kind IN
            ('worker_started','adb_admission','capture_session','recovery_attempt_failed','stall_healed','segment_handed_off')
            ORDER BY json_extract(payload,'$.event_seq')""", (job_id,))
        events = [json.loads(row[0]) for row in rows]
        clips, failures = recovery_clips(events, job, after_generation)
        starts = {e['generation_id']: e for e in events if e['event'] == 'capture_session' and e['action'] == 'started'}
        for generation, start in starts.items():
            if generation >= after_generation:
                marker = recording_archive.capture_record(job, Path(start['directory']))
                if marker['generation'] != generation:
                    raise ValueError('采集编号与身份台账不一致')
        for generation, index, raw in clips:
            seg = db.execute('SELECT * FROM segments WHERE job_id=? AND segment_index=?', (job_id, index)).fetchone()
            if not seg:
                raise ValueError('已交接片没有对应台账')
            if not verified_normal(db, dict(seg, worker_run_id=job['worker_run_id'])):
                continue
            directory = Path(starts[generation]['directory'])
            path = Path(seg['file_path'])
            if (Path(raw) != directory / f'part_{index:06d}.mp4'
                    or Path(seg['raw_path']) != Path(raw) or seg['status'] != 'finished' or seg['is_final']
                    or path != Path(seg['archive_path']) or not path.is_relative_to(Path(job['recording_root']))):
                raise ValueError('常规成片与本次成功采集不匹配')
            expected = json.loads(seg['archive_identity'])
            break
        else:
            return dict(passed=False, waiting=True, failures=failures,
                        reason='已交接，等待后台校验和归档' if clips else '等待同次稳定续录的常规片交接')
    if recording_archive.identity(path) != expected:
        raise ValueError('正式录像与归档身份不一致')
    info = verify_segment_file(path, ffprobe_exe=media_bin/'ffprobe.exe', require_mp4=True)
    if not info.is_valid:
        raise ValueError(info.reject_reason)
    decoded = subprocess.run([str(media_bin/'ffmpeg.exe'), '-nostdin','-v','error','-xerror',
        '-abort_on','empty_output_stream','-threads','1','-i',str(path),'-map','0:v:0','-map','0:a:0','-f','null','-'],
        stdin=subprocess.DEVNULL, capture_output=True, timeout=max(60, info.duration*2+30))
    if decoded.returncode or recording_archive.identity(path) != expected:
        raise ValueError('双轨完整解码失败或录像在读取期间发生变化 ' + decoded.stderr.decode('utf8','replace')[-400:])
    return dict(passed=True, job=job_id, worker=job['pid'], slot=job['vmindex'], generation=generation,
                segment=index, file=str(path), seconds=info.duration, fully_decoded=True, failures=failures)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--database', type=Path, required=True)
    parser.add_argument('--job-id', required=True)
    parser.add_argument('--after-generation', type=int, required=True, help='被中断的采集编号')
    parser.add_argument('--media-bin', type=Path, required=True, help='候选包自带的 FFmpeg bin 目录')
    args = parser.parse_args()
    try:
        result = check(args.database, args.job_id, args.after_generation, args.media_bin)
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError) as exc:
        result = dict(passed=False, reason=str(exc))
    print(json.dumps(result, ensure_ascii=False))
    return 0 if result['passed'] else 4


if __name__ == '__main__':
    raise SystemExit(main())
