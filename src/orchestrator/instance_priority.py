"""日常实例需求、启动尝试与隔离测试让位。只有测试侧能结束本轮测试。"""
import json
from pathlib import Path
import time
from urllib.parse import urlsplit

import requests

from src.worker.naming_lock import WorkerInstanceLock, LockAcquisitionError, get_shared_lock_dir

SCHEMA = """
CREATE TABLE IF NOT EXISTS launch_attempts(
 job_id TEXT, attempt INTEGER, vmindex INTEGER, journal TEXT UNIQUE, admission TEXT, started REAL,
 pid INTEGER, created REAL, run_id TEXT, outcome TEXT, ended REAL, reason TEXT,
 PRIMARY KEY(job_id,attempt)
);
CREATE UNIQUE INDEX IF NOT EXISTS one_launch ON launch_attempts(job_id) WHERE ended IS NULL;
CREATE TABLE IF NOT EXISTS launch_events(
 job_id TEXT, attempt INTEGER, event_id TEXT, payload TEXT,
 PRIMARY KEY(job_id,attempt,event_id)
);
CREATE TABLE IF NOT EXISTS instance_demand(
 job_id TEXT, vmindex INTEGER, since REAL, PRIMARY KEY(job_id,vmindex)
);
CREATE TABLE IF NOT EXISTS instance_waits(
 job_id TEXT PRIMARY KEY, requested REAL, acquired REAL, first_media REAL
);
CREATE TABLE IF NOT EXISTS isolated_test(
 id INTEGER PRIMARY KEY CHECK(id=1), daily TEXT, vmindex INTEGER, directory TEXT,
 started REAL, ended REAL, reason TEXT
);
"""


def busy(vmindex):
    lock = WorkerInstanceLock(vmindex=vmindex)
    try:
        lock.acquire(silent=True)
    except LockAcquisitionError:
        return True
    else:
        lock.release()
        return False


def demand(store, job, vmindex, now):
    with store.transaction() as db:
        db.execute("INSERT OR IGNORE INTO instance_waits(job_id,requested) VALUES(?,?)", (job,now))
        db.execute("INSERT OR IGNORE INTO instance_demand VALUES(?,?,?)", (job,vmindex,now))
        db.execute("UPDATE jobs SET error_reason='instance_busy' WHERE id=? AND status='pending'", (job,))


def status(runtime):
    store = runtime.store
    with store.read_snapshot() as db:
        demands = [dict(row) for row in db.execute("""SELECT d.* FROM instance_demand d JOIN jobs j ON j.id=d.job_id
            WHERE j.status='pending' AND j.stop_reason IS NULL""")]
        slots = [dict(r) for r in db.execute("SELECT vmindex,job_id,status FROM instances")]
        isolated = db.execute("SELECT * FROM isolated_test").fetchone()
    return dict(boot_id=runtime.scheduler.boot_id, updated_at=runtime.last_tick_at, running=runtime.state=="running",
                lock_dir=str(get_shared_lock_dir().resolve()), demands=demands, instances=slots,
                isolated=dict(isolated) if isolated else None)


class DailyObserver:
    CONTACT_GRACE_SEC = 10

    def __init__(self, url, vmindex, directory=None):
        parsed = urlsplit(url)
        if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or not parsed.port
                or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment):
            raise ValueError("日常控制台必须是带端口的本机 127.0.0.1 HTTP 地址")
        self.url, self.vmindex = url.rstrip("/"), vmindex
        self.directory = directory
        self.client = requests.Session()
        self.client.trust_env = False
        self.boot_id = None
        self.failed = 0
        self.failed_since = None
        self.next_at = 0

    def read(self, path):
        return self.client.get(self.url+"/api/"+path, timeout=(.35,.65), allow_redirects=False)

    def inspect(self):
        response = self.read("instance-demand")
        if response.status_code == 404 and self.directory:
            # 旧版没有按实例登记的需求，锁目录须由开测人事先核实并显式指定。
            if Path(self.directory).resolve() != get_shared_lock_dir().resolve():
                return "实例锁目录不同"
            system = self.read("system").json()
            if not system["scheduler_running"] or abs(time.time()-system["last_tick_at"])>5:
                return "日常控制台状态过期"
            jobs = self.read("jobs?active=true&limit=100").json()
            if (jobs["total"] != len(jobs["items"]) or
                    any(j["status"]=="pending" or j["vmindex"] == self.vmindex for j in jobs["items"])):
                return "旧版日常有录制需求"
            instances = self.read("instances?limit=100").json()["items"]
        else:
            response.raise_for_status()
            info = response.json()
            if (not info["running"] or not info["boot_id"] or abs(time.time()-info["updated_at"])>5
                    or info.get("isolated") or Path(info["lock_dir"]).resolve() != get_shared_lock_dir().resolve()):
                return "日常控制台状态或实例锁目录无法确认"
            self.boot_id = info["boot_id"]
            if any(d["vmindex"] == self.vmindex for d in info["demands"]):
                return "日常正在等待实例"
            instances = info["instances"]
        slot = next((i for i in instances if i["vmindex"] == self.vmindex), None)
        if not slot or slot.get("job_id") or slot["status"] not in ("idle", "offline"):
            return "日常实例正在使用或无法核实"
        return ""

    def poll(self, force=False):
        now = time.monotonic()
        if not force and now < self.next_at:
            return None
        self.next_at = now + 1
        try:
            reason = self.inspect()
        except (requests.RequestException, ValueError, OSError, KeyError, TypeError) as exc:
            if self.failed_since is None:
                self.failed_since = now
            self.failed += 1
            # 暂时失联立即暂停新准入。已在录的测试按连续失联时间让位，强制复查不缩短窗口。
            if isinstance(exc, (requests.Timeout, requests.ConnectionError, TimeoutError, ConnectionError)):
                deadline = self.failed_since + self.CONTACT_GRACE_SEC
                self.next_at = min(self.next_at, deadline)
                return "日常控制台失联" if time.monotonic() >= deadline else None
            return "日常控制台失联" if self.failed >= 3 else None
        self.failed = 0
        self.failed_since = None
        return reason


def record_in_tx(db, store, job, event, now, *, replay=False, attempt=None):
    """在调用方已持有的写事务内记录单条事件，供在线批提交与崩溃回放复用。"""
    launch = db.execute("SELECT * FROM launch_attempts WHERE job_id=? AND ended IS NULL", (job,)).fetchone()
    if attempt is not None and (not launch or launch["attempt"] != attempt):
        return False
    if not launch:
        return store.record_event_in_tx(db, job, event, now, replay=replay)
    key = (job, launch["attempt"])
    if launch["outcome"] == "acquired":
        # 迟到的旧尝试已在入口隔离。当前日志混入其他运行号必须留给终态对账。
        return store.record_event_in_tx(db, job, event, now, replay=replay)
    db.execute("INSERT OR IGNORE INTO launch_events VALUES(?,?,?,?)", (*key, event["event_id"], json.dumps(event)))
    if event["event"] != "instance_lock" or launch["outcome"]:
        return False
    slot = db.execute("SELECT job_id FROM instances WHERE vmindex=?", (launch["vmindex"],)).fetchone()
    entries = [json.loads(r[0]) for r in db.execute("""SELECT payload FROM launch_events
        WHERE job_id=? AND attempt=? ORDER BY json_extract(payload,'$.event_seq')""", key)]
    if (not slot or slot[0] != job or event.get("vmindex") != launch["vmindex"]
            or not event.get("run_id") or entries[0]["event"] != "worker_started"
            or (launch["pid"] and entries[0].get("pid") != launch["pid"])
            or any(e.get("run_id") != event["run_id"] or e.get("event_seq") != i
                   for i, e in enumerate(entries, 1))):
        return False
    result = event.get("result")
    if result not in ("acquired", "busy", "error"):
        return False
    db.execute("UPDATE launch_attempts SET outcome=?,run_id=?,reason=? WHERE job_id=? AND attempt=?",
               (result, event["run_id"], event.get("reason"), *key))
    if result != "acquired":
        return False
    db.execute("UPDATE instance_waits SET acquired=? WHERE job_id=?", (event.get("timestamp") or now, job))
    db.execute("INSERT INTO recording_admissions VALUES(?,?,?,?,?,?)", (job, *json.loads(launch["admission"])))
    db.execute("UPDATE targets SET attempts=attempts+1 WHERE id=(SELECT target_id FROM jobs WHERE id=?)", (job,))
    for item in entries:
        store.record_event_in_tx(db, job, item, now, replay=replay)
    return True


def record(store, job, event, now, *, replay=False, attempt=None):
    """取锁前按尝试隔离。只有持锁成功才能登记本次开录和自首条起的有序事件。"""
    with store.transaction() as db:
        return record_in_tx(db, store, job, event, now, replay=replay, attempt=attempt)


def finish(store, job, now, code, isolated, *, process_absent: bool = False):
    """只在已确认进程退出、读取完日志后调用。未知归属禁止自动再次派发。"""
    with store.transaction() as db:
        launch = db.execute("SELECT * FROM launch_attempts WHERE job_id=? AND ended IS NULL", (job,)).fetchone()
        if not launch:
            return None
        key = (job, launch["attempt"])
        outcome = launch["outcome"]
        if outcome == "acquired":
            db.execute("UPDATE launch_attempts SET ended=? WHERE job_id=? AND attempt=?", (now,*key))
            return None
        entries = [json.loads(r[0]) for r in db.execute("""SELECT payload FROM launch_events WHERE job_id=?
            AND attempt=? ORDER BY json_extract(payload,'$.event_seq')""", key)]
        valid = (entries and entries[-1]["event"] == "worker_stopped" and
                 [e["event"] for e in entries] == ["worker_started","instance_lock","worker_failed","worker_stopped"]
                 and all(e.get("event_seq")==i and e.get("run_id")==launch["run_id"]
                         for i,e in enumerate(entries,1)) and entries[-1]["exit_code"] == (21 if outcome=="busy" else 22)
                 and entries[-2].get("exit_code") == entries[-1]["exit_code"]
                 and entries[-1].get("reason") == entries[-2].get("reason") == launch["reason"]
                 and launch["reason"] == ("instance_busy" if outcome=="busy" else "instance_lock_error")
                 and code in (None,entries[-1]["exit_code"]))
        state = db.execute("""SELECT j.*,t.enabled,t.trusted_status,t.session_key current_session FROM jobs j
            JOIN targets t ON t.id=j.target_id WHERE j.id=?""", (job,)).fetchone()
        if not valid or outcome not in ("busy","error"):
            # Worker 启动后可能在取锁前就响应停止。仅完整、同一次的正常退出能证明这条路径。
            if (not outcome and state["stop_reason"] and code in (None, 0)
                    and [e["event"] for e in entries] == ["worker_started", "worker_stopped"]
                    and entries[0].get("run_id") and entries[1].get("exit_code") == 0
                    and entries[0].get("vmindex") == launch["vmindex"] == state["vmindex"]
                    and (not launch["pid"] or entries[0].get("pid") == launch["pid"])
                    and all(e.get("run_id") == entries[0]["run_id"] and e.get("job_id") == job
                            and e.get("event_seq") == i for i, e in enumerate(entries, 1))):
                db.execute("""UPDATE launch_attempts SET ended=?,run_id=?,reason='cancelled'
                              WHERE job_id=? AND attempt=?""", (now, entries[0]["run_id"], *key))
                store.finish_job(job, 0, now, True, "cancelled_before_launch")
                return "cancelled"
            # T154：取锁事件前早夭退出——当进程树已彻底 absent 且非阻塞试探确认共享实例锁空闲时，
            # 直接按启动前失败释放实例并按退避规则重排，不再永久卡入 needs_reconcile。
            if not outcome and process_absent:
                lock_free = False
                try:
                    lock_free = not busy(launch["vmindex"])
                except (OSError, ValueError):
                    lock_free = False
                if lock_free:
                    run_id = entries[0].get("run_id") if entries else None
                    db.execute(
                        """UPDATE launch_attempts SET ended=?,run_id=COALESCE(run_id,?),reason='worker_exited_before_lock'
                           WHERE job_id=? AND attempt=?""",
                        (now, run_id, *key),
                    )
                    exit_code = code if isinstance(code, int) and code != 0 else 30
                    store.finish_job(job, exit_code, now, True, "worker_exited_before_lock")
                    return "exited_before_lock"
            store.mark_waiting_exit(job,now,reason="instance_lock_unconfirmed",quarantine=True)
            return "unknown"
        db.execute("UPDATE launch_attempts SET ended=? WHERE job_id=? AND attempt=?", (now,*key))
        if outcome == "error":
            store.finish_job(job,22,now,True,"instance_lock_error")
            return "error"
        if (isolated or state["stop_reason"] or not state["enabled"] or state["trusted_status"] != "live"
                or state["current_session"] != state["session_key"]):
            store.finish_job(job,0,now,True,"cancelled_before_launch")
        else:
            db.execute("""UPDATE jobs SET status='pending',vmindex=NULL,pid=NULL,process_created=NULL,
                command_json=NULL,event_log_path=NULL,launch_intent_at=NULL,worker_run_id=NULL,started_at=NULL,
                error_reason='instance_busy',old_worker_deadline=NULL WHERE id=? AND event_log_path=?""",
                (job, launch["journal"]))
            db.execute("""UPDATE instances SET job_id=NULL,status='idle',reason='instance_busy',updated_at=?
                WHERE vmindex=? AND job_id=?""", (now,launch["vmindex"],job))
            # 取锁结果已经补齐。同一任务再次排队时不沿用上一次的日志长度和告警。
            db.execute("DELETE FROM job_rechecks WHERE job_id=?", (job,))
            demand(store, job, launch["vmindex"], now)
        return "busy"
