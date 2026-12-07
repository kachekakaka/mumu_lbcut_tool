"""同次续录的稳定回执、放行顺序和常规成片才构成短测证据。"""
import pytest
from scripts.check_recovery_capture import recovery_clips


def trace(failed_attempt):
    job = dict(id='task', worker_run_id='run', pid=123, vmindex=1, session_key='room:1')
    events = []
    def add(kind, time, **kwargs):
        events.append(dict(event=kind, timestamp=time, job_id='task', run_id='run', **kwargs))
    add('worker_started', 1, pid=123, vmindex=1)
    times = [2, 20, 40, 321, 341] if failed_attempt else [2, 20, 40, 321]
    for gen, t in enumerate(times, 1):
        add('adb_admission', t, token=str(gen), session_key='room:1')
        add('capture_session', t+1, generation_id=gen, action='started', capture_launch_at=t+.5,
            first_media_observed_at=t+1)
        # 实机也可能在准备冷却时自行中断，随后在冷却后的第一次尝试再次中断。
        if failed_attempt and gen in (3, 4):
            add('recovery_attempt_failed', t+5, generation_id=gen, reason='video_frozen')
        else:
            add('stall_healed', t+12, generation_id=gen, action='capture_recovered',
                room_identity_status='verified')
            add('segment_finished', t+14, generation_id=gen, segment_index=10+gen, file_path='part.mp4',
                is_final=False, room_identity_status='verified')
        add('capture_session', t+15, generation_id=gen, action='stopped', capture_stopped_at=t+15)
    return job, events


@pytest.mark.parametrize('failed_attempt', [False, True])
def test_cooldown_accepts_first_or_later_stable_capture(failed_attempt):
    job, events = trace(failed_attempt)
    clips, failures = recovery_clips(events, job, 3)
    generation = 5 if failed_attempt else 4
    assert clips == [(generation, 10+generation, 'part.mp4')]
    assert [f['generation'] for f in failures] == ([4] if failed_attempt else [])


@pytest.mark.parametrize('change', ['旧回执', '旧片', '尾片', '身份未核实', '观察不足十秒', '新任务', '重叠', '提前', '旧放行'])
def test_cooldown_rejects_incomplete_or_foreign_evidence(change):
    job, events = trace(True)
    last = {e['event']:e for e in events if e.get('generation_id') == 5}
    if change == '旧回执':
        last['stall_healed']['generation_id'] = 2
    elif change == '旧片':
        last['segment_finished']['generation_id'] = 2
    elif change == '尾片':
        last['segment_finished']['is_final'] = True
    elif change == '身份未核实':
        last['segment_finished']['room_identity_status'] = 'unconfirmed'
    elif change == '观察不足十秒':
        last['stall_healed']['timestamp'] = 350
    elif change == '新任务':
        last['stall_healed']['job_id'] = 'other'
    elif change == '重叠':
        events.remove(next(e for e in events if e.get('generation_id') == 4 and e.get('action') == 'stopped'))
    else:
        admission = next(e for e in events if e.get('token') == '5')
        admission['timestamp' if change == '提前' else 'token'] = 339 if change == '提前' else '4'
    if change in ('新任务', '重叠', '提前', '旧放行'):
        with pytest.raises(ValueError):
            recovery_clips(events, job, 3)
    else:
        assert not recovery_clips(events, job, 3)[0]
