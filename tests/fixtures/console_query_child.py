"""查询执行器测试夹具：模拟网络阶段、部分 IPC 和正常解析器复用。"""
import json
import os
import sys
import time

count = 0
for line in sys.stdin.buffer:
    req = json.loads(line)
    raw = req['raw']
    count += 1
    if raw.startswith('block_'):
        # 分别代表 DNS、游客锁、重试、响应读取或解析永不返回。
        if raw == 'block_partial':
            sys.stdout.buffer.write(b'{"room":')
            sys.stdout.buffer.flush()
        while True:
            time.sleep(10)
    if raw == 'oversize':
        sys.stdout.buffer.write(b'x' * 70000 + b'\n')
        sys.stdout.buffer.flush()
        continue
    if raw == 'stderr_exit':
        sys.stderr.write(r'crash https://live.douyin.com/abc?token=secret ttwid=SECRET_TTWID_999 C:\Users\demo\priv.py boom' + '\n')
        sys.stderr.flush()
        sys.exit(2)
    if raw == 'exit':
        sys.exit(2)
    if raw.startswith('sleep_'):
        time.sleep(float(raw[6:]))
    extra = {}
    room_id = f'{os.getpid()}:{count}'
    if raw == 'ttwid_echo':
        incoming = req.get('ttwid')
        ttwid = incoming or f'TTWID_TOKEN_{os.getpid()}_{count}'
        extra['ttwid'] = ttwid
        tag = 'refreshed' if (incoming or '').startswith('REFRESHED_TTWID_') else ('1' if incoming else '0')
        room_id = f'reused:{tag}:{os.getpid()}'
    elif raw == 'ttwid_refresh':
        extra['ttwid'] = f'REFRESHED_TTWID_{os.getpid()}_{count}'
        room_id = f'refreshed:{os.getpid()}'
    result = dict(room=dict(web_rid=raw, status='live', room_id=room_id,
                           title=None, nickname='合成目标', anchor_uid=None), error=None, **extra)
    sys.stdout.buffer.write(json.dumps(result).encode('utf-8') + b'\n')
    sys.stdout.buffer.flush()
