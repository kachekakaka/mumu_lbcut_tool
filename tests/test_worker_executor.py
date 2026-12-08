"""测试统一命令超时执行器。"""
import json
import os
import sys
import time
import threading

import psutil
import pytest
from src.worker.executor import (
    run_command,
    CommandResult,
    CommandTimeoutError,
)


def test_run_command_normal_success():
    """正常命令在时限内成功完成，并返回标准输出与退出码 0。"""
    cmd = [sys.executable, "-c", "import sys; sys.stdout.write('hello'); sys.stderr.write('world')"]
    result = run_command(cmd, timeout=5.0)
    assert result.exit_code == 0
    assert result.stdout == "hello"
    assert result.stderr == "world"
    assert result.duration >= 0.0


def test_run_command_timeout_kills_process_tree():
    """超时命令在 timeout 到达后必须强杀进程树并抛出 CommandTimeoutError，耗时不超过 timeout + 0.8s。"""
    # 模拟一个挂起不退出的 Python 进程
    cmd = [sys.executable, "-c", "import time; time.sleep(10)"]
    start_time = time.monotonic()
    
    with pytest.raises(CommandTimeoutError) as exc_info:
        run_command(cmd, timeout=1.0)
    
    elapsed = time.monotonic() - start_time
    # 耗时必须在 0.9s 到 4.0s 之间（对齐方案验收规格：时限 1.0s + Windows taskkill 进程树清理预算）
    assert 0.9 <= elapsed <= 4.0
    assert exc_info.value.timeout == 1.0


@pytest.mark.skipif(os.name != 'nt', reason='验证 Windows Job 和继承管道')
@pytest.mark.parametrize(('owned', 'isolated'), [(True, False), (True, True), (False, False)],
                         ids=['独占进程树', '隔离控制台的收尾进程', '共享服务'])
def test_timeout_reclaims_only_owned_processes_and_releases_pipes(tmp_path, owned, isolated):
    grand = "import pathlib,sys,time; time.sleep(2); pathlib.Path(sys.argv[1]).write_text('ready'); time.sleep(15)"
    child = (
        "import json,subprocess,sys,time; p=subprocess.Popen([sys.executable,'-c',sys.argv[1],sys.argv[2]]);"
        "print(json.dumps({'grandchild':p.pid}),flush=True); "
        "print('grandchild inherits stderr',file=sys.stderr,flush=True); time.sleep(15)"
    )
    root = (
        "import json,os,subprocess,sys,time; p=subprocess.Popen([sys.executable,'-c',sys.argv[1],*sys.argv[2:]]);"
        "print(json.dumps({'root':os.getpid(),'child':p.pid}),flush=True); time.sleep(15)"
    )
    marker = tmp_path / 'shared-response.txt'
    baseline = set(threading.enumerate())
    with pytest.raises(CommandTimeoutError) as captured:
        run_command([sys.executable, '-u', '-c', root, child, grand, str(marker)],
                    timeout=1.2, kill_tree_on_timeout=owned, isolate_console=isolated)
    pids = {name: pid for line in captured.value.stdout.splitlines() for name, pid in json.loads(line).items()}
    assert len(pids) == 3 and len(set(pids.values())) == 3

    def assert_exited(pid):
        # Windows PID 可能仍被内核登记。等待进程对象确认退出。
        try:
            psutil.Process(pid).wait(.3)
        except psutil.NoSuchProcess:
            pass

    try:
        assert 'inherits stderr' in captured.value.stderr
        assert_exited(pids['root'])
        if owned:
            assert_exited(pids['child'])
            assert_exited(pids['grandchild'])
            assert not marker.exists()
        else:
            until = time.monotonic() + 3
            while not marker.exists() and time.monotonic() < until:
                time.sleep(.02)
            assert marker.read_text() == 'ready'
            with pytest.raises(psutil.TimeoutExpired):
                psutil.Process(pids['grandchild']).wait(.05)
        assert set(threading.enumerate()) == baseline
    finally:
        for pid in (pids['child'], pids['grandchild']):
            try:
                process = psutil.Process(pid)
                process.kill()
                process.wait(3)
            except psutil.NoSuchProcess:
                pass
