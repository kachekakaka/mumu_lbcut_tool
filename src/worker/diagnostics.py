"""单个 Worker 的文本诊断。诊断线程独占文件，采集线程只更新内存。"""
from collections import Counter, deque
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import sys
import threading
import time


# 每个 CLI 子进程只运行一个任务，导航和探针线程共享它。
current = None


class TaskDiagnostics(logging.Handler):
    WINDOW = 60
    HISTORY = 256
    CAPACITY = 512
    ERROR_RESERVE = 32
    CLOSE_TIMEOUT = 1.0

    def __init__(self, job, instance, path=None, *, clock=time.monotonic, wall=time.time, sink=None):
        super().__init__()
        self.job, self.instance = job, instance
        self.path = Path(path) if path else None
        self.clock, self.wall = clock, wall
        self.cv = threading.Condition()
        self.deadline = clock() + self.WINDOW
        self.counters, self.messages, self.issues = {}, {}, {}
        self.active, self.sequence = {}, 0
        self.history = deque()
        self.queues = {kind: deque() for kind in ('error', 'summary', 'detail')}
        self.dropped = Counter()
        self.problem = ''
        self.detailed = self.closing = False
        self.revision = 0
        self.writing = None
        self.file = None
        try:
            self.stderr_fd = sys.stderr.fileno()
        except (AttributeError, ValueError, OSError):
            self.stderr_fd = None
        self.sink = sink or self._write
        self.thread = threading.Thread(target=self._drain, name='worker-diagnostics', daemon=True)
        self.thread.start()

    def state(self):
        with self.cv:
            return dict(enabled=self.detailed, revision=self.revision, problem=self.problem,
                        dropped=dict(self.dropped))

    def configure(self, enabled, revision):
        with self.cv:
            if not self.closing and revision > self.revision:
                self.detailed, self.revision = enabled, revision
            return self.state()

    def _put(self, kind, level, message, when=None):
        if self.closing:
            return
        queues = self.queues
        size = sum(map(len, queues.values()))
        limit = self.CAPACITY if kind == 'error' else self.CAPACITY - self.ERROR_RESERVE
        if size >= limit:
            victim = next((k for k in ('detail', 'summary') if k != kind and
                           (kind == 'error' or k == 'detail') and queues[k]), None)
            self.dropped[victim or kind] += 1
            self.problem = '诊断队列已满，部分日志缺失'
            if victim is None:
                return
            queues[victim].popleft()
        queues[kind].append((self.wall() if when is None else when, level, message))
        self.cv.notify()

    def _expire(self, now):
        while self.history and self.history[0][0] < now - self.WINDOW:
            self.history.popleft()

    def _roll(self, now, final=False):
        if now < self.deadline and not final:
            return
        for (level, _), row in self.messages.items():
            self._put('summary', level, f"{row['message']} 次数={row['count']} "
                      f"首次={row['first']:.6f} 最近={row['last']:.6f}")
        for kind, row in self.counters.items():
            level = 'WARNING' if row.get('timeout') or row.get('error') or row.get('suspect') else 'INFO'
            self._put('summary', level, '分钟汇总 ' + kind + ' ' + json.dumps(row, ensure_ascii=False))
        self.messages.clear()
        self.counters.clear()
        if now >= self.deadline:
            self.deadline += (1 + int((now - self.deadline) // self.WINDOW)) * self.WINDOW

    def _count(self, kind, result, elapsed, stamp):
        row = self.counters.setdefault(kind, {})
        row[result] = row.get(result, 0) + 1
        row['max_ms'] = max(row.get('max_ms', 0), round(elapsed, 1))
        row.setdefault('first_at', stamp)
        row['last_at'] = stamp
        if result in ('timeout', 'error', 'suspect'):
            row['issue_since'] = self.issues.setdefault(kind, stamp)
            row.setdefault('first_issue_at', stamp)
            row['last_issue_at'] = stamp
        elif kind in self.issues and result != 'sample':
            row['issue_since'] = self.issues.pop(kind)
            row['recovered_at'] = stamp

    def identity(self, result, elapsed, stamp):
        with self.cv:
            self._roll(self.clock())
            self._count('身份复核', result, elapsed, stamp)

    def begin(self, serial, kind, target):
        with self.cv:
            self.sequence += 1
            token = self.sequence
            # 每个实际执行的探针只有一个条目，结束时移除。
            line = f'id={token} serial={serial} target={target} start={self.wall():.6f}'
            self.active[token] = (kind, line)
            if self.detailed:
                self._put('detail', 'INFO', '查询开始 ' + line)
            return token

    def finish(self, token, status, elapsed):
        with self.cv:
            now, stamp = self.clock(), self.wall()
            self._roll(now)
            kind, start = self.active.pop(token)
            line = f'{start} end={stamp:.6f} elapsed_ms={elapsed:.1f} status={status}'
            self._expire(now)
            if len(self.history) == self.HISTORY:
                self.history.popleft()
                self.dropped['history'] += 1
            self.history.append((now, line))
            self._count(kind, status, elapsed, stamp)
            if self.detailed:
                self._put('detail', 'INFO' if status == 'ok' else 'WARNING', '查询结束 ' + line)

    def emit(self, record):
        message = self.format(record)[:4096]
        with self.cv:
            if self.closing:
                return
            now = self.clock()
            self._roll(now)
            if record.levelno >= logging.ERROR:
                self._expire(now)
                self._put('error', record.levelname, message, record.created)
                if self.history or self.active:
                    snapshot = [line for _, line in self.history]
                    snapshot.extend('进行中 ' + line for _, line in self.active.values())
                    self._put('detail', 'INFO', '错误现场 ' + ' | '.join(snapshot), record.created)
            else:
                # 记录调用位置作为分组键，动态路径、窗口编号不会产生无界分组。
                key = (record.levelname, (record.name, record.lineno))
                row = self.messages.setdefault(key, dict(message=message, count=0, first=record.created))
                row.update(count=row['count'] + 1, last=record.created)
                self.cv.notify()

    def _write(self, line):
        # 文件写失败时继续尝试 stderr，各出口都只在本线程执行。
        try:
            if self.path:
                if self.file is None:
                    self.path.parent.mkdir(parents=True, exist_ok=True)
                    self.file = self.path.open('a', encoding='utf-8')
                self.file.write(line)
                self.file.flush()
        finally:
            if self.stderr_fd is None:
                sys.stderr.write(line)
                sys.stderr.flush()
            else:
                # 管道堵塞时不能一直占有 Python 的 stderr 缓冲锁，否则退出仍会卡住。
                data = memoryview(line.encode(sys.stderr.encoding or 'utf-8', errors='replace'))
                while data:
                    data = data[os.write(self.stderr_fd, data):]

    def _drain(self):
        try:
            while True:
                with self.cv:
                    self._roll(self.clock())
                    kind = next((k for k, q in self.queues.items() if q), None)
                    if not kind:
                        if self.closing:
                            return
                        self.cv.wait(max(.01, self.deadline - self.clock()))
                        continue
                    stamp, level, msg = self.queues[kind].popleft()
                    self.writing = kind
                try:
                    moment = datetime.fromtimestamp(stamp).isoformat(sep=' ', timespec='milliseconds')
                    self.sink(f'[{moment}] [{level}] (Worker) {msg} job={self.job} lb={self.instance}\n')
                except Exception as exc:
                    with self.cv:
                        self.dropped[kind] += 1
                        self.problem = f'诊断输出失败：{exc}'
                finally:
                    with self.cv:
                        self.writing = None
        finally:
            if self.file:
                self.file.close()

    def finish_task(self):
        with self.cv:
            if self.closing:
                return
            self._roll(self.clock(), final=True)
            self.closing = True
            self.detailed = False
            self.cv.notify()
        self.thread.join(self.CLOSE_TIMEOUT)
        with self.cv:
            if self.thread.is_alive():
                self.problem = '诊断收尾超时，仍有日志未确认写入'
                for kind, q in self.queues.items():
                    self.dropped[kind] += len(q) + int(self.writing == kind)
                    q.clear()
