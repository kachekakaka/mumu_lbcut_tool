"""调度层统一观测派发；所有结果逐目标返回，不保留旧批次覆盖入口。"""
import time
import threading


class OriginCache:
    """每个目标最多一份已接纳快照。刷新请求由调度线程并入同一轮查房。"""
    def __init__(self):
        self._lock = threading.Lock()
        self._values = {}
        self._requested = set()

    def clear(self, target):
        with self._lock:
            self._values.pop(target, None)
            self._requested.discard(target)

    def accept(self, db, target, room, stamp):
        row = db.execute("""SELECT t.anchor_uid,t.room_id,t.session_key,o.epoch FROM targets t
            JOIN origin_stream_sessions o ON o.target_id=t.id AND o.session_key=t.session_key
                AND o.anchor_uid=t.anchor_uid AND o.room_id=t.room_id
            JOIN origin_stream_settings c ON c.target_id=t.id AND c.enabled=1
            WHERE t.id=? AND t.enabled=1 AND t.trusted_status='live' AND o.state IN ('recording','queued')""",
            (target,)).fetchone()
        if not row:
            self.clear(target)
        elif getattr(room.status, "value", room.status) == "live" and (room.anchor_uid, room.room_id) == tuple(row)[:2]:
            with self._lock:
                self._values[target] = (tuple(row), stamp, tuple(room.stream_candidates))
                self._requested.discard(target)

    def get(self, session):
        identity = tuple(session[k] for k in ("anchor_uid", "room_id", "session_key", "epoch"))
        with self._lock:
            value = self._values.get(session["target_id"])
            return value[1:] if value and value[0] == identity else (0, ())

    def request(self, target):
        with self._lock:
            self._requested.add(target)

    def take_requests(self):
        with self._lock:
            pending, self._requested = self._requested, set()
            return pending


class ObservationDispatcher:
    """所有来源共用派发序号；没有空槽位时不产生观测。"""
    def __init__(self, store, executor, clock=time.time):
        self.store, self.executor, self.clock = store, executor, clock
        self.pending = {}

    def dispatch(self, source, target, subject=None):
        key = (source, target["id"])
        if key in self.pending or not self.executor.available(source):
            return False
        meta = self.store.begin_observation(target["id"], self.clock())
        future = self.executor.submit(source, target["raw"])
        if future is None:
            raise RuntimeError("已确认的查询槽位在派发时丢失")
        self.pending[key] = (meta, subject, future)
        return True

    def collect(self):
        if self.executor.fatal_error:
            raise RuntimeError(self.executor.fatal_error)
        for key, (meta, subject, future) in list(self.pending.items()):
            if future.done():
                del self.pending[key]
                yield key[0], meta, subject, future.result()
