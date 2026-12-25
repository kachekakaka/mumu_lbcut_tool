"""源段归属、崩溃对账、空间让位与重连。所有文件均在独立临时目录内。"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
import errno
import json
import os
from pathlib import Path
import threading
import time
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest

from src.orchestrator.storage import Store
from src.orchestrator.upload_platform import BridgeError
from src.origin_stream import GIB, MIB, recorder, segments, space, volumes
from src.origin_stream.finalization import Finalization
from src.origin_stream.finalizer_process import ProcessFailure
from src.origin_stream.flv_segmenter import Block
from src.origin_stream.segments import SegmentWriter, identity, checked, recover_segments, next_run
from src.origin_stream.volumes import reserve, recover_volume, process_volume
from tests.test_origin_stream_media import DELTA, EMPTY, KEY, candidate, tag, ts


def add_session(store, root, index="主播A"):
    key = index, f"room:42:{index}"
    with store.transaction() as db:
        db.execute("""INSERT INTO origin_stream_sessions(target_id,session_key,stage_id,recording_root,
            room_id,anchor_uid,web_rid,epoch,target_min_tier,target_max_tier,state,directory,updated_at)
            VALUES(?,?,?,?,'42','100','99',1,2,3,'recording',?,0)""",
            (*key, uuid4().hex, str(root), str(root / "主播" / "场次")))
    return store.row("SELECT * FROM origin_stream_sessions WHERE target_id=? AND session_key=?", key)


@pytest.fixture
def setup(tmp_path, monkeypatch):
    store = Store(tmp_path / "test.db")
    store.db.executescript(segments.SCHEMA + volumes.SCHEMA)
    session = add_session(store, tmp_path)
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=20 * GIB))
    try:
        yield store, session, (session["target_id"], session["session_key"])
    finally:
        store.close()


def raw_row(store, run=1):
    return store.row("SELECT * FROM origin_stream_segments WHERE run_seq=?", (run,))


def volume(store):
    return store.row("SELECT * FROM origin_stream_volumes ORDER BY volume_index LIMIT 1")


def source(store, session, data=EMPTY + KEY):
    w = SegmentWriter(store, session, "flv")
    w.write(Block(data, True))
    w.close()
    return store.row("SELECT * FROM origin_stream_segments WHERE raw_path=?", (str(w.path),))


def prepared(setup, count=1):
    store, session, key = setup
    parts = [source(store, session) for _ in range(count)]
    pk = reserve(store, key, parts)
    return pk, [Path(r["raw_path"]) for r in parts]


def candidate_made(store):
    row = volume(store)
    work = volumes._work(row, create=True)
    file = work / "candidate.mp4"
    file.write_bytes(b"verified")
    with store.transaction() as db:
        db.execute("UPDATE origin_stream_volumes SET candidate_identity=?,work_owner=?",
                   (json.dumps(identity(checked(file))), json.dumps(identity(checked(work, directory=True))[:2])))
    return file, volumes._destination(row, create=True)


def test_three_phase_and_complete_recovery(setup, monkeypatch):
    store, session, key = setup
    writer = SegmentWriter(store, session, "flv")
    original = Path.open

    def watch(path, mode="r", *args, **kwargs):
        if mode == "xb":
            r = raw_row(store)
            assert r["state"] == "recording" and r["file_owner"] is None and r["file_identity"] is None
        return original(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", watch)
    writer._open(Block(b"", False))
    path = writer.path
    row = raw_row(store)
    assert path.name == "r0001_p0001.flv" and ":" not in path.parent.name and path.stat().st_size == 0
    assert identity(checked(path))[:2] == json.loads(row["file_owner"])
    writer.file.write(EMPTY + KEY)
    writer.file.close()
    recover_segments(store, key)
    sealed = raw_row(store)
    assert sealed["state"] == "ready" and sealed["has_media"] == 1
    assert identity(checked(path)) == json.loads(sealed["file_identity"])
    recover_segments(store, key)
    assert raw_row(store) == sealed and next_run(store, key) == 2


@pytest.mark.parametrize("case,expected", [
    ("before_create", "skipped_empty"), ("empty", "skipped_empty"), ("headers", "skipped_empty"),
    ("unowned", "failed"), ("missing", "failed"), ("truncated", "failed"), ("replaced", "failed"),
    ("ready_replaced", "failed"), ("invalid_ino", "failed")])
def test_crash_ownership(setup, monkeypatch, case, expected):
    store, session, key = setup
    w = SegmentWriter(store, session, "flv")
    data = {"empty": b"", "headers": EMPTY, "truncated": EMPTY + KEY[:-1]}.get(case, EMPTY + KEY)
    w.write(Block(data, True))
    if case == "ready_replaced":
        w.close()
    else:
        w.file.close()
    if case in ("before_create", "unowned"):
        store.db.execute("UPDATE origin_stream_segments SET file_owner=NULL")
    if case in ("before_create", "missing"):
        w.path.unlink()
    if case in ("replaced", "ready_replaced"):
        w.path.rename(w.path.with_suffix(".saved"))
        w.path.write_bytes(b"foreign")
        assert identity(checked(w.path))[:2] != json.loads(raw_row(store)["file_owner"])
    if case == "invalid_ino":
        bad = SimpleNamespace(st_ino=0)
        with pytest.raises(BridgeError):
            identity(bad)
        monkeypatch.setattr(segments, "checked", lambda path, directory=False: checked(path, True) if directory else bad)
    recover_segments(store, key)
    assert raw_row(store)["state"] == expected
    if expected == "failed":
        if case != "missing":
            assert w.path.read_bytes() == (b"foreign" if "replaced" in case else data)
        assert store.row("SELECT permanent_error_code AS code FROM origin_stream_sessions")["code"]
        if case == "truncated":
            assert raw_row(store)["error_detail"] == "truncated_on_crash"
    else:
        assert not w.path.exists()


@pytest.mark.parametrize("case", ["preparing", "deferred_space", "retry_io", "linked", "partly_clean",
                                   "foreign_target", "changed_source", "foreign_work"])
def test_volume_crash_cases(setup, case):
    store, session, key = setup
    pk, paths = prepared(setup, 2)
    file, dest = candidate_made(store)
    if case == "foreign_target":
        dest.write_bytes(b"foreign")
    if case in ("linked", "partly_clean", "changed_source"):
        os.link(file, dest)
    if case == "partly_clean":
        store.db.execute("UPDATE origin_stream_volumes SET state='published',file_identity=candidate_identity")
        paths[0].unlink()
    if case == "changed_source":
        paths[0].rename(paths[0].with_suffix(".saved"))
        paths[0].write_bytes(b"foreign")
    if case == "foreign_work":
        (file.parent / "extra").write_bytes(b"foreign")
    if case in ("deferred_space", "retry_io"):
        store.db.execute("UPDATE origin_stream_volumes SET state=?,retry_at=123", (case,))
    recover_volume(store, pk)
    recover_volume(store, pk)
    row = volume(store)
    if case in ("linked", "partly_clean"):
        assert row["state"] == "published" and row["sources_cleaned"]
        assert dest.read_bytes() == b"verified" and not any(p.exists() for p in paths)
        assert not file.parent.exists()
    elif case == "changed_source":
        assert row["state"] == "published" and not row["sources_cleaned"]
        assert row["error_code"] == "sources_cleanup_anomaly"
        assert store.row("SELECT permanent_error_code AS error FROM origin_stream_sessions")["error"] == "sources_cleanup_anomaly"
        assert paths[0].read_bytes() == b"foreign" and dest.read_bytes() == b"verified"
        assert all(p.exists() for p in paths)
    elif case in ("foreign_target", "foreign_work"):
        assert row["state"] == "failed" and row["error_code"] == "foreign_file_conflict"
        assert all(p.exists() for p in paths)
        assert {"foreign_target": dest, "foreign_work": file.parent / "extra"}[case].read_bytes() == b"foreign"
    else:
        assert row["state"] == ("deferred_space" if case == "preparing" else case)
        assert not file.parent.exists() and all(p.exists() for p in paths)
        if case == "preparing":
            assert row["retry_at"] == 0
        assert row["candidate_identity"] is None
        if case != "preparing":
            assert row["retry_at"] == 123


def test_shared_directory_volume_numbers(setup):
    store, first, key = setup
    other = add_session(store, Path(first["recording_root"]), "00012")
    parts = [(key, source(store, first)), (("00012", other["session_key"]), source(store, other))]
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda pair: reserve(store, pair[0], [pair[1]]), parts))
    assert sorted(pk[-1] for pk in results) == [1, 2]
    for table in ("sessions", "segments", "volumes"):
        values = store.rows(f"SELECT target_id,typeof(target_id) AS kind FROM origin_stream_{table}")
        assert {(r["target_id"], r["kind"]) for r in values} == {("主播A", "text"), ("00012", "text")}


def test_defer_then_stop_only_below_floor(setup, monkeypatch):
    store, session, key = setup
    pk, paths = prepared(setup, 2)
    root = Path(session["recording_root"])
    plan = space.planned_peak([GIB, GIB * 2])
    assert plan == (36 * GIB + 9) // 10 + 256 * MIB
    store.db.execute("UPDATE origin_stream_volumes SET planned_peak_bytes=?", (plan,))
    free = [17 * GIB]
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=free[0]))
    initial = space.available(store, root)
    store.db.execute("UPDATE origin_stream_volumes SET work_dir_used_bytes=?", (GIB // 2,))
    free[0] -= GIB // 2
    assert space.available(store, root) == initial >= 10 * GIB
    calls = []

    async def defer(root):
        calls.append(root)
        volumes._mark(store, pk, "disk_full")
    assert asyncio.run(space.can_record(store, root, defer)) and not calls
    free[0] = 12 * GIB
    assert asyncio.run(space.can_record(store, root, defer)) and calls == [root]
    assert volume(store)["state"] == "deferred_space" and volume(store)["io_attempts"] == 0
    free[0] = 10 * GIB - 1
    assert not asyncio.run(space.can_record(store, root, defer)) and all(p.exists() for p in paths)


@pytest.mark.parametrize("mode", ["exhausted", "recover", "space", "media", "cancel"])
def test_retry_and_publish(setup, mode):
    store, session, key = setup
    pk, paths = prepared(setup)
    queue = Finalization(store)
    attempts = []

    def fake(manifest, progress, check_cancel):
        attempts.append(manifest)
        (manifest.parent / "candidate.mp4").write_bytes(b"verified")
        progress("remux")
        if mode == "space":
            raise OSError(errno.ENOSPC, "full")
        if mode == "cancel":
            queue.space_needed.set()
            return {}
        if mode == "media":
            raise ProcessFailure("payload_mismatch")
        if len(attempts) == 1 or mode == "exhausted":
            raise PermissionError()
        return dict(duration_sec=1, has_audio=True, resolution="160x96")

    for i in range(6):
        process_volume(store, pk, queue.check_cancel, run=fake)
        row = volume(store)
        assert not Path(row["work_dir"]).exists()
        if row["state"] != "retry_io":
            break
        assert row["io_attempts"] == i + 1 and paths[0].exists() and row["retry_at"]
        store.db.execute("UPDATE origin_stream_volumes SET retry_at=0")
    if mode == "recover":
        assert row["state"] == "published" and row["sources_cleaned"] and not paths[0].exists()
        assert Path(row["file_path"]).read_bytes() == b"verified"
    else:
        assert paths[0].exists()
        if mode in ("space", "cancel"):
            assert row["state"] == "deferred_space" and row["io_attempts"] == 0
        else:
            assert row["state"] == "failed"
            assert row["error_code"] == ("io_retry_exhausted" if mode == "exhausted" else "payload_mismatch")
    assert [space.retry("io_error", i, 0)[2] for i in range(5)] == [15, 30, 60, 120, 300]


@pytest.mark.parametrize("body", [tag(b"\xaf\1a", 8), DELTA, DELTA + KEY, KEY + tag(b"\xaf\0new", 8) + KEY])
def test_crash_missing_entry_is_never_an_empty_file(setup, body):
    store, session, key = setup
    w = SegmentWriter(store, session, "flv")
    w.write(Block(EMPTY + body, True))
    w.file.close()
    recover_segments(store, key)
    recover_segments(store, key)
    row = raw_row(store)
    assert row["state"] == "failed" and row["error_detail"] == "missing_entry_on_crash"
    assert segments.verified_raw(session, row).read_bytes() == EMPTY + body


def test_audio_only_deadline_then_same_tier_alternative(setup, caplog):
    store, session, key = setup
    now, bindings, calls = [0], [], []

    class HTTP:
        @asynccontextmanager
        async def open(self, url):
            calls.append(url)
            yield url, self

        async def aiter_raw(self, size):
            if len(calls) == 1:
                yield EMPTY
                for i in range(3):
                    now[0] += 10
                    yield tag(b"\xaf\1a", 8)
                pytest.fail("纯音频不能延长媒体截止期限")
            assert not bindings and raw_row(store) is None
            yield EMPTY + KEY

        async def close(self):
            pass

    async def refresh():
        return [candidate(3), dict(candidate(3), url="https://cdn.example/fallback")]

    async def bind():
        bindings.append(now[0])

    async def sleep(seconds):
        assert seconds == 3

    task = recorder.Recorder(store, session, lambda: not bindings, refresh, bind, None,
                             http=HTTP(), sleep=sleep, clock=lambda: now[0])
    asyncio.run(task.run())
    assert len(calls) == 2 and bindings == [30] and "跳过音频=3" in caplog.text
    assert raw_row(store)["state"] == "ready"


def test_recorder_long_outage_headers_and_recovery(setup):
    store, session, key = setup
    waits, binds, refreshes, requests = [], [], [], []
    now = [0]

    class HTTP:
        @asynccontextmanager
        async def open(self, url):
            requests.append(url)
            yield url, self

        async def aiter_raw(self, chunk):
            yield EMPTY if len(waits) < 9 else EMPTY + KEY

        async def close(self):
            pass

    async def refresh():
        refreshes.append(now[0])
        return [] if len(waits) < 2 else [candidate(3)]

    async def bind():
        binds.append(len(waits))

    async def sleep(seconds):
        waits.append(seconds)
        now[0] += seconds

    async def defer(root):
        pytest.fail("空间充足")
    task = recorder.Recorder(store, session, lambda: len(waits) < 10, refresh, bind, defer,
                             http=HTTP(), sleep=sleep, clock=lambda: now[0])
    asyncio.run(task.run())
    assert waits == [3, 6, 12, 24, 30, 60, 60, 60, 60, 3]
    assert binds == [9] and len(refreshes) == 10
    assert len(store.rows("SELECT * FROM origin_stream_segments")) == 1
    row = store.row("SELECT * FROM origin_stream_sessions")
    assert row["reconnect_count"] == 10 and row["estimated_gap_sec"] == sum(waits[:-1])
    assert row["permanent_error_code"] is None and raw_row(store)["state"] == "ready"


def test_cookie_free_redirect_and_incomplete_fragment():
    requests = []

    class Transport:
        async def handle_async_request(self, req):
            requests.append(req)
            if len(requests) == 1:
                return httpx.Response(302, headers={"Location": "https://next.example/2", "Set-Cookie": "bad=1"})
            return httpx.Response(200, headers={"Content-Length": "8"}, stream=httpx.ByteStream(b"half"))

    client = recorder.MediaHTTP()
    client.transport = Transport()
    with pytest.raises(ValueError):
        asyncio.run(client.get("https://cdn.example/1", 1024))
    assert len(requests) == 2 and all("cookie" not in r.headers for r in requests)


@pytest.mark.parametrize("mode", ["flv", "hls", "discontinuity", "gap", "reset", "reconnect", "reconnect_reset"])
def test_transport_fallback_renewal_and_faults(setup, ts, mode, monkeypatch):
    store, session, key = setup
    calls, sleeps, binds = [], [], []
    renew = mode in ("flv", "hls")
    continuous = mode in ("gap", "discontinuity", "reset")
    if mode == "flv":
        cls = recorder.FlvSegmenter
        monkeypatch.setattr(recorder, "FlvSegmenter", lambda: cls(target=1, extra=1))
    if mode == "hls":
        cls = recorder.HlsSegmenter
        monkeypatch.setattr(recorder, "HlsSegmenter", lambda: cls(target=1, extra=1))

    class HTTP:
        @asynccontextmanager
        async def open(self, url):
            calls.append("flv")
            if mode != "flv":
                raise httpx.ConnectError("仅本次连接失败")
            yield url, self

        async def aiter_raw(self, size):
            yield EMPTY + KEY + DELTA

        async def get(self, url, limit):
            if url.endswith(".hls"):
                calls.append("hls")
                start = 10 if not sleeps else (14 if mode in ("gap", "reconnect")
                                               else 1 if mode in ("reset", "reconnect_reset") else 11)
                switch = "#EXT-X-DISCONTINUITY\n" if mode == "discontinuity" and sleeps else ""
                end = "" if continuous and not sleeps else "#EXT-X-ENDLIST\n"
                return url, (f"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:{start}\n{switch}{start}.ts\n"
                             f"{end}").encode()
            return url, ts

        async def close(self):
            pass

    async def refresh():
        return [candidate(2), candidate(3, "hls"), candidate(3)]

    async def bind():
        binds.append(1)

    async def sleep(seconds):
        sleeps.append(seconds)

    async def defer(root):
        pytest.fail("空间充足")
    task = recorder.Recorder(store, session, lambda: len(sleeps) < 2, refresh, bind, defer,
                             http=HTTP(), sleep=sleep)
    asyncio.run(task.run())
    if continuous:
        assert calls == ["flv", "hls", "hls"] and sleeps == [1, 3] and len(binds) == 1
    else:
        # T156：首轮 FLV 建连失败后进入 120s 冷却，短重连直接走已验证可用的 HLS 候选，不再 3 秒重撞坏 FLV。
        assert calls == (["flv", "flv"] if mode == "flv" else ["flv", "hls", "hls"])
        assert sleeps == [3, 3] and len(binds) == 2
    rows = store.rows("SELECT * FROM origin_stream_segments ORDER BY run_seq,part_seq")
    assert [(r["run_seq"], r["part_seq"], r["state"]) for r in rows] == [
        (1, 1, "ready"), (1, 2, "ready") if continuous else (2, 1, "ready")]
    assert all(r["forced_cut_no_entry"] == int(renew) for r in rows)
    assert rows[-1]["discontinuity"] == int(mode in ("discontinuity", "reset"))
    assert rows[-1]["hls_seq_gap"] == (3 if mode == "gap" else 0)
    state = store.row("SELECT * FROM origin_stream_sessions")
    assert state["hls_missing_segments"] == (3 if mode == "gap" else 0)
    assert state["permanent_error_code"] == ("forced_cut_no_entry" if renew else
                                             "hls_segments_missed" if mode == "gap" else None)


def test_cancel_active_volume_before_recorder_stops(setup, monkeypatch):
    from src.origin_stream import finalization
    store, session, key = setup
    pk, paths = prepared(setup)
    active = threading.Event()
    queue = finalization.Finalization(store)
    root = Path(session["recording_root"])

    def work(manifest, progress, check_cancel):
        (manifest.parent / "candidate.mp4").write_bytes(b"writing")
        active.set()
        assert queue.space_needed.wait(5)
        check_cancel()

    monkeypatch.setattr(finalization, "process_volume",
                        lambda s, p, c: process_volume(s, p, c, run=work))

    async def check():
        task = asyncio.create_task(queue.step(key, False))
        assert await asyncio.to_thread(active.wait, 4)
        monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=10 * GIB))
        before = time.time()
        assert await space.can_record(store, root, queue.defer)
        assert await task
        assert queue.active is None and paths[0].exists()
        assert volume(store)["state"] == "deferred_space" and not Path(volume(store)["work_dir"]).exists()
        assert volume(store)["error_code"] == "disk_full"
        assert before + 300 <= volume(store)["retry_at"] <= time.time() + 300
        monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=10 * GIB - 1))
        client = recorder.Recorder(store, session, lambda: True, None, None, queue.defer)
        await client.run()
        assert store.row("SELECT permanent_error_code AS error FROM origin_stream_sessions")["error"] == "disk_space_stopped"
    asyncio.run(check())


@pytest.mark.parametrize("stage", ["before", "after", "linked", "published"])
def test_shutdown_boundary_preserves_published_volume(setup, stage):
    store, session, key = setup
    pk, paths = prepared(setup)
    queue = Finalization(store)
    if stage == "before":
        queue.shutdown.set()

    def interrupted(manifest, progress, check_cancel):
        assert stage != "before"
        file = manifest.parent / "candidate.mp4"
        file.write_bytes(b"verified")
        result = dict(duration_sec=1, has_audio=True, resolution="160x96")
        if stage == "linked":
            store.db.execute("UPDATE origin_stream_volumes SET candidate_identity=?",
                             (json.dumps(identity(checked(file))),))
            os.link(file, volumes._destination(volume(store), create=True))
        if stage == "published":
            volumes.publish(store, pk, result)
        queue.shutdown.set()
        return result

    process_volume(store, pk, queue.check_cancel, run=interrupted)
    row = volume(store)
    assert not row["work_owner"] and not Path(row["work_dir"]).exists() and not row["io_attempts"]
    assert row["error_code"] is None and row["error_detail"] is None
    if stage in ("linked", "published"):
        assert row["state"] == "published" and row["sources_cleaned"] and not paths[0].exists()
        assert Path(row["file_path"]).read_bytes() == b"verified"
    else:
        assert row["state"] == "deferred_space" and row["retry_at"] == 0
        assert paths[0].exists() and not Path(row["file_path"]).exists()
    recover_volume(store, pk)
    assert volume(store) == row


@pytest.mark.parametrize("stage", ["reserve", "start", "progress"])
def test_low_space_keeps_cooldown_across_restart(setup, monkeypatch, stage):
    store, session, key = setup
    part = source(store, session)

    def low_space():
        monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=space.FLOOR - 1))

    def work(manifest, progress, check_cancel):
        assert stage == "progress"
        low_space()
        progress("remux")

    before = time.time()
    if stage == "reserve":
        low_space()
    pk = reserve(store, key, [part])
    if stage == "start":
        low_space()
    process_volume(store, pk, Finalization(store).check_cancel, run=work)
    row = volume(store)
    assert row["state"] == "deferred_space" and row["error_code"] == "disk_full"
    assert before + 300 <= row["retry_at"] <= time.time() + 300 and not row["io_attempts"]
    recover_volume(store, pk)
    assert volume(store)["retry_at"] == row["retry_at"] and volume(store)["error_code"] == "disk_full"
    assert Path(part["raw_path"]).exists() and not Path(row["work_dir"]).exists()


@pytest.mark.asyncio
async def test_active_probe_yields_to_disk_pressure(setup, monkeypatch):
    from src.origin_stream import finalization
    store, session, key = setup
    part = source(store, session)
    queue = Finalization(store)
    active = threading.Event()

    def probe(manifest, check_cancel):
        active.set()
        assert queue.space_needed.wait(5)
        check_cancel()

    monkeypatch.setattr(finalization, "run_process", probe)
    task = asyncio.create_task(queue.step(key, False))
    assert await asyncio.to_thread(active.wait, 5)
    before = time.time()
    await queue.defer(Path(session["recording_root"]))
    assert not await task and not volume(store)
    row = raw_row(store)
    assert row["state"] == "ready" and row["error_detail"] == "disk_full"
    assert before + 300 <= row["probe_retry_at"] <= time.time() + 300 and not row["probe_attempts"]
    assert Path(part["raw_path"]).exists()


def test_published_cleanup_deferred_without_republishing(setup, monkeypatch):
    store, session, key = setup
    pk, paths = prepared(setup)
    candidate, target = candidate_made(store)
    os.link(candidate, target)
    unlink = Path.unlink

    def denied(path, *args, **kwargs):
        if path == paths[0]:
            raise PermissionError()
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(Path, "unlink", denied)
        recover_volume(store, pk)
    row = volume(store)
    assert row["state"] == "published" and row["retry_at"] and not row["sources_cleaned"]
    assert paths[0].exists() and target.read_bytes() == b"verified" and raw_row(store)["state"] == "published"
    store.db.execute("UPDATE origin_stream_volumes SET retry_at=0")
    asyncio.run(Finalization(store).step(key, False))
    assert volume(store)["sources_cleaned"] and not paths[0].exists()
    assert volume(store)["file_identity"] == row["file_identity"] and volume(store)["retry_at"] is None


def test_two_pending_volumes_only_one_reservation(setup, monkeypatch):
    store, first, key = setup
    root = Path(first["recording_root"])
    second = add_session(store, root, "0005")
    pairs = []
    for session in (first, second):
        rows = [source(store, session) for _ in range(2)]
        for r in rows:
            r["size_bytes"] = 3 * GIB // 2
        pairs.append(((session["target_id"], session["session_key"]), rows))
    with ThreadPoolExecutor(2) as pool:
        keys = list(pool.map(lambda pair: reserve(store, *pair), pairs))
    states = {volumes._volume(store, k)["state"]: k for k in keys}
    assert set(states) == {"preparing", "deferred_space"}
    assert space.remaining_origin(store, root) == space.planned_peak([GIB, 2 * GIB])
    assert space.available(store, root) > 10 * GIB

    def complete(manifest, progress, check_cancel):
        (manifest.parent / "candidate.mp4").write_bytes(b"verified")
        return dict(duration_sec=2, has_audio=True, resolution="160x96")

    for state in ("preparing", "deferred_space"):
        pk = states[state]
        process_volume(store, pk, Finalization(store).check_cancel, run=complete)
        assert volumes._volume(store, pk)["state"] == "published"
    assert space.remaining_origin(store, root) == 0
    monkeypatch.setattr(space.shutil, "disk_usage", lambda _: SimpleNamespace(free=10 * GIB))
    store.db.executescript("""CREATE TRIGGER refuse_reservation BEFORE INSERT ON origin_stream_volumes
        WHEN NEW.state='preparing' BEGIN SELECT RAISE(ABORT,'不允许暂时占用预留'); END;
        CREATE TRIGGER refuse_promotion BEFORE UPDATE OF state ON origin_stream_volumes
        WHEN NEW.state='preparing' BEGIN SELECT RAISE(ABORT,'不允许暂时占用预留'); END;""")
    pk = reserve(store, key, [source(store, first)])
    assert volumes._volume(store, pk)["state"] == "deferred_space" and not space.remaining_origin(store, root)
    store.db.execute("UPDATE origin_stream_volumes SET retry_at=0 WHERE state='deferred_space'")
    process_volume(store, pk, Finalization(store).check_cancel, run=complete)
    assert volumes._volume(store, pk)["state"] == "deferred_space" and not space.remaining_origin(store, root)


@pytest.mark.parametrize("reason", ["disk_full", "io_error", "timeout_killed"])
def test_probe_retry_preserves_order_and_bucket(setup, monkeypatch, reason):
    from src.origin_stream import finalization
    store, session, key = setup
    parts = [source(store, session) for _ in range(3)]
    calls = []

    def probe(manifest, check_cancel):
        n = len(json.loads(manifest.read_bytes())["sources"])
        calls.append(n)
        if len(calls) == 1 and reason == "timeout_killed":
            raise ProcessFailure(reason)
        results = [dict(signature=["same"]) for _ in range(n)]
        if len(calls) == 1:
            results[1] = dict(error=reason)
        return dict(signatures=results)

    monkeypatch.setattr(finalization, "run_process", probe)
    queue = Finalization(store)
    assert finalization.prepare_next(store, key, False, queue.check_cancel) is None
    assert not volume(store) and raw_row(store, 2)["probe_retry_at"]
    assert raw_row(store, 2)["probe_attempts"] == int(reason != "disk_full")
    assert all(Path(row["raw_path"]).exists() for row in parts)
    assert not store.row("SELECT permanent_error_code AS code FROM origin_stream_sessions")["code"]
    store.db.execute("UPDATE origin_stream_segments SET probe_retry_at=0")
    assert finalization.prepare_next(store, key, False, queue.check_cancel) == (*key, 1)
    assert volume(store)["source_count"] == 3 and len(calls) == 2


def test_reset_permission_full_then_recover(setup):
    store, session, key = setup
    waits, defers = [], []

    class HTTP:
        @asynccontextmanager
        async def open(self, url):
            if len(waits) < 3:
                raise [ConnectionResetError(), PermissionError(), OSError(errno.ENOSPC, "full")][len(waits)]
            yield url, self

        async def aiter_raw(self, size):
            yield EMPTY + KEY

        async def close(self):
            pass

    async def refresh():
        return [candidate(3)]

    async def bind():
        assert len(waits) == 3

    async def defer(root):
        defers.append(root)

    async def sleep(value):
        waits.append(value)

    task = recorder.Recorder(store, session, lambda: len(waits) < 4, refresh, bind, defer, http=HTTP(), sleep=sleep)
    asyncio.run(task.run())
    assert waits == [3, 6, 12, 3] and defers == [Path(session["recording_root"])]
    assert raw_row(store)["state"] == "ready"
    assert not store.row("SELECT permanent_error_code AS code FROM origin_stream_sessions")["code"]


def test_probe_timeout_exhausts_only_submitted_rows_and_keeps_original_time(setup, monkeypatch):
    from src.origin_stream import finalization
    store, session, key = setup
    first, _, third = [source(store, session) for _ in range(3)]
    store.db.execute("UPDATE origin_stream_segments SET probe_attempts=? WHERE run_seq=1", (len(space.IO_DELAYS),))
    store.db.execute("UPDATE origin_stream_segments SET probe_retry_at=? WHERE run_seq=2", (time.time()+60,))

    def timeout(manifest, check_cancel):
        assert len(json.loads(manifest.read_bytes())["sources"]) == 1
        raise ProcessFailure("timeout_killed")

    monkeypatch.setattr(finalization, "run_process", timeout)
    assert finalization.prepare_next(store, key, False, lambda: None) is None
    assert raw_row(store)["error_detail"] == "probe_retry_exhausted:timeout_killed"
    assert raw_row(store)["ended_at"] == first["ended_at"]
    assert raw_row(store, 2)["state"] == "ready" and raw_row(store, 3) == third
    assert segments.verified_raw(session, first).exists()


def test_unconfirmed_reaping_never_consumes_budget(setup, monkeypatch):
    from src.origin_stream import finalization, timeline
    store, session, key = setup
    first = source(store, session)
    def uncertain(*args, **kwargs):
        raise TimeoutError("未确认退出")

    monkeypatch.setattr(finalization, "run_process", uncertain)
    with pytest.raises(TimeoutError):
        finalization.prepare_next(store, key, False, lambda: None)
    assert raw_row(store) == first
    pk = reserve(store, key, [first])
    with pytest.raises(TimeoutError):
        process_volume(store, pk, lambda: None, run=uncertain)
    assert volume(store)["state"] == "preparing" and Path(volume(store)["work_dir"]).is_dir()
    assert space.error_code(ValueError()) == "finalizer_error"
    assert space.error_code(timeline.MediaInvalid()) == "media_invalid"
    assert space.error_code(timeline.PayloadMismatch()) == "payload_mismatch"


def test_timeout_killed_retries_twice_preserves_code_on_cleanup_oserror_and_surfaces_overview_alert(setup, monkeypatch):
    from src.orchestrator.queries import Queries
    store, session, key = setup
    part = source(store, session)
    pk = reserve(store, key, [part])
    real_cleanup = volumes._cleanup_work
    fail_cleanup = [True]

    def flaky_cleanup(row):
        if fail_cleanup[0]:
            raise PermissionError("Windows 文件句柄占用")
        return real_cleanup(row)

    def timed_out(manifest, progress=None, check_cancel=None):
        (manifest.parent / "candidate.mp4").write_bytes(b"half")
        raise ProcessFailure("timeout_killed")

    monkeypatch.setattr(volumes, "_cleanup_work", flaky_cleanup)
    # 第 1 次超时 + 清目录被占用：必须保留 timeout_killed 进 retry_io，绝不误改写为 foreign_file_conflict。
    process_volume(store, pk, lambda: None, run=timed_out)
    row = volume(store)
    assert row["state"] == "retry_io" and row["io_attempts"] == 1
    assert row["error_code"] == "timeout_killed"
    assert "work_cleanup_pending:PermissionError" in (row["error_detail"] or "")
    assert row["work_owner"] is not None
    alerts = Queries(store).overview()["alerts"]["items"]
    origin_alerts = [a for a in alerts if a["object_type"] == "origin_volume"]
    assert len(origin_alerts) == 1 and origin_alerts[0]["type"] == "origin_volume_cleanup"
    assert origin_alerts[0]["reason"]["code"] == "timeout_killed"

    # 第 2 次重试（句柄已释放，先复清残留目录再重试），仍然超时 -> retry_io (attempts=2)
    fail_cleanup[0] = False
    store.db.execute("UPDATE origin_stream_volumes SET retry_at=0")
    process_volume(store, pk, lambda: None, run=timed_out)
    row = volume(store)
    assert row["state"] == "retry_io" and row["io_attempts"] == 2
    assert row["error_code"] == "timeout_killed"

    # 第 3 次（2 次重试耗尽）-> failed，仍保持 error_code='timeout_killed' 兼容网盘交付，且总览可见失败告警。
    store.db.execute("UPDATE origin_stream_volumes SET retry_at=0")
    process_volume(store, pk, lambda: None, run=timed_out)
    row = volume(store)
    assert row["state"] == "failed" and row["io_attempts"] == 2
    assert row["error_code"] == "timeout_killed"
    alerts = Queries(store).overview()["alerts"]["items"]
    origin_alerts = [a for a in alerts if a["object_type"] == "origin_volume"]
    assert len(origin_alerts) == 1 and origin_alerts[0]["type"] == "origin_volume_failed"
    assert origin_alerts[0]["reason"]["code"] == "timeout_killed"

    # 若 failed 卷仍残留未清理的工作目录，重启对账 recover() 应自动清掉目录并剥离 work_cleanup_pending 标记。
    from src.origin_stream import finalization
    work_dir = Path(row["work_dir"])
    work_dir.mkdir(exist_ok=True)
    owner = segments.identity(segments.checked(work_dir, directory=True))[:2]
    store.db.execute("UPDATE origin_stream_volumes SET work_owner=?, error_detail='work_cleanup_pending:PermissionError'",
                     (json.dumps(owner),))
    finalization.recover(store, key)
    row = volume(store)
    assert row["work_owner"] is None and not work_dir.exists()
    assert row["error_detail"] is None and row["error_code"] == "timeout_killed"


@pytest.mark.parametrize("reason,expected_delays", [
    ("timeout_killed", [300, 300, 300, 300, 300]),
    ("io_error", [15, 30, 60, 120, 300]),
])
def test_probe_timeout_uses_300s_backoff_while_io_error_keeps_io_delays(setup, monkeypatch, reason, expected_delays):
    from src.origin_stream import finalization
    store, session, key = setup
    source(store, session)
    now = 1_700_000_000.0
    monkeypatch.setattr(finalization.time, "time", lambda: now)

    def fail(manifest, check_cancel):
        raise ProcessFailure(reason)

    monkeypatch.setattr(finalization, "run_process", fail)
    actual_delays = []
    for attempt in range(len(expected_delays)):
        assert finalization.prepare_next(store, key, False, lambda: None) is None
        row = raw_row(store)
        assert row["state"] == "ready"
        assert row["probe_attempts"] == attempt + 1
        assert row["error_detail"] == reason
        actual_delays.append(round(row["probe_retry_at"] - now))
        now = row["probe_retry_at"] + 1.0
    assert actual_delays == expected_delays
    # 第 6 次（已用尽 5 次重试预算）必须落入 probe_retry_exhausted 且保留原尝试数兼容百度局部损件白名单。
    assert finalization.prepare_next(store, key, False, lambda: None) is None
    final_row = raw_row(store)
    assert final_row["state"] == "failed"
    assert final_row["probe_attempts"] == 5
    assert final_row["error_detail"] == f"probe_retry_exhausted:{reason}"


def test_finalizer_error_retries_twice_at_60s_and_300s_for_volume_and_probe(setup, monkeypatch):
    from src.origin_stream import finalization
    store, session, key = setup
    now = 1_700_000_000.0
    monkeypatch.setattr(finalization.time, "time", lambda: now)
    monkeypatch.setattr(volumes.time, "time", lambda: now)

    # 1. 探测阶段遇到 finalizer_error：不得首次即连坐标死整批源段，按 60s -> 300s 重试 2 次，恢复后正常分卷。
    source(store, session)
    source(store, session)
    calls = []

    def flaky_probe(manifest, check_cancel):
        calls.append(len(json.loads(manifest.read_bytes())["sources"]))
        if len(calls) <= 2:
            raise ProcessFailure("finalizer_error", "RuntimeError: 启动抖动 https://cdn.example/a?token=secret123")
        return dict(signatures=[dict(signature=["same"]) for _ in range(calls[-1])])

    monkeypatch.setattr(finalization, "run_process", flaky_probe)
    probe_delays = []
    for attempt in range(2):
        assert finalization.prepare_next(store, key, False, lambda: None) is None
        r1, r2 = raw_row(store, 1), raw_row(store, 2)
        assert r1["state"] == "ready" and r2["state"] == "ready"
        assert r1["probe_attempts"] == attempt + 1 and r2["probe_attempts"] == attempt + 1
        assert "secret123" not in (r1["error_detail"] or "")
        assert "https://" not in (r1["error_detail"] or "")
        probe_delays.append(round(r1["probe_retry_at"] - now))
        now = r1["probe_retry_at"] + 1.0
    assert probe_delays == [60, 300]
    pk = finalization.prepare_next(store, key, False, lambda: None)
    assert pk == (*key, 1) and volume(store)["source_count"] == 2

    # 2. 合卷阶段遇到 finalizer_error：按 60s -> 300s 重试 2 次，第 3 次耗尽转 failed 并保留脱敏详情。
    def fail_volume(manifest, progress=None, check_cancel=None):
        raise ProcessFailure("finalizer_error", "RuntimeError: 临时环境错误 https://cdn.example/x?sign=mysecret")

    vol_delays = []
    for attempt in range(2):
        process_volume(store, pk, lambda: None, run=fail_volume)
        row = volume(store)
        assert row["state"] == "retry_io" and row["io_attempts"] == attempt + 1
        assert row["error_code"] == "finalizer_error"
        assert "临时环境错误" in (row["error_detail"] or "")
        assert "mysecret" not in (row["error_detail"] or "")
        vol_delays.append(round(row["retry_at"] - now))
        now = row["retry_at"] + 1.0
    assert vol_delays == [60, 300]

    process_volume(store, pk, lambda: None, run=fail_volume)
    final_vol = volume(store)
    assert final_vol["state"] == "failed" and final_vol["io_attempts"] == 2
    assert final_vol["error_code"] == "finalizer_error"
    assert "临时环境错误" in (final_vol["error_detail"] or "")
    assert "mysecret" not in (final_vol["error_detail"] or "")
    assert len(final_vol["error_detail"] or "") <= 240


def test_probe_finalizer_error_exhaustion_marks_probe_retry_exhausted_finalizer_error(setup, monkeypatch):
    from src.origin_stream import finalization
    store, session, key = setup
    source(store, session)
    now = 1_700_000_000.0
    monkeypatch.setattr(finalization.time, "time", lambda: now)

    def always_fail(manifest, check_cancel):
        raise ProcessFailure("finalizer_error", "RuntimeError: 工具异常")

    monkeypatch.setattr(finalization, "run_process", always_fail)
    for _ in range(2):
        assert finalization.prepare_next(store, key, False, lambda: None) is None
        now = raw_row(store)["probe_retry_at"] + 1.0
    assert finalization.prepare_next(store, key, False, lambda: None) is None
    row = raw_row(store)
    assert row["state"] == "failed" and row["probe_attempts"] == 2
    assert (row["error_detail"] or "").startswith("probe_retry_exhausted:finalizer_error")


def test_tool_timeout_maps_to_timeout_killed_and_sanitizes_recorder_and_cleanup_details(setup, monkeypatch):
    import subprocess
    store, session, key = setup

    # 1. get_media_tools() 超时引发的 RuntimeError 链必须识别为 timeout_killed 且脱敏本机路径与 URL。
    try:
        try:
            raise subprocess.TimeoutExpired(["ffmpeg.exe", "-version"], 20)
        except subprocess.TimeoutExpired as cause:
            raise RuntimeError(r"固定媒体工具无法执行：C:\Users\alice\ffmpeg.exe：https://cdn.example/s?cookie=abc") from cause
    except RuntimeError as wrapped:
        assert space.error_code(wrapped) == "timeout_killed"
        detail = space.format_exception_detail(wrapped)
        assert "alice" not in detail and "https://" not in detail and "cookie=abc" not in detail
        assert "ffmpeg.exe" in detail and len(detail) <= 240

    # 2. 拉流重连记录错误类与脱敏详情，严禁泄露拉流签名 URL。
    waits = []

    class FailHTTP:
        @asynccontextmanager
        async def open(self, url):
            raise httpx.ConnectError("连接失败 https://pull.example/live.flv?auth_key=topsecret999")
            yield  # pragma: no cover

        async def close(self):
            pass

    async def refresh():
        return [candidate(3)]

    async def sleep(sec):
        waits.append(sec)

    task = recorder.Recorder(store, session, lambda: len(waits) < 1, refresh, lambda: None, lambda _: None,
                             http=FailHTTP(), sleep=sleep)
    asyncio.run(task.run())
    sess = store.row("SELECT last_error_code, last_error_detail FROM origin_stream_sessions")
    assert sess["last_error_code"] == "ConnectError"
    assert sess["last_error_detail"] and "topsecret999" not in sess["last_error_detail"]
    assert "https://" not in sess["last_error_detail"]

    # 3. 清源失败记录含 errno 的具体异常摘要，而非裸类名。
    pk, paths = prepared(setup)
    cand, target = candidate_made(store)
    os.link(cand, target)
    orig_unlink = Path.unlink

    def busy(path, *a, **kw):
        if path == paths[0]:
            raise PermissionError(errno.EACCES, "file busy")
        return orig_unlink(path, *a, **kw)

    monkeypatch.setattr(Path, "unlink", busy)
    recover_volume(store, pk)
    vol = volume(store)
    assert vol["error_code"] == "sources_cleanup_retry"
    assert "PermissionError" in (vol["error_detail"] or "") and "file busy" in (vol["error_detail"] or "")


def test_sanitizer_redacts_bearer_multicookie_spaces_paths_and_preserves_cleanup_pending(setup, monkeypatch):
    store, session, key = setup

    # 1. 核验 Bearer、多段 Cookie、带空格 Windows 路径与正斜杠路径均脱敏。
    raw = (
        r"Authorization: Bearer eyJhbGci.secretJWT | Cookie: a=1; sessionid=topsecret2; ttwid=abc | "
        r"C:\Users\Alice Smith\Tools\ffmpeg.exe and D:/Users/bob/private/dir"
    )
    sanitized = space.sanitize_error_detail(raw)
    for leaked in ("eyJhbGci", "secretJWT", "topsecret2", "Alice Smith", "bob"):
        assert leaked not in sanitized
    assert "ffmpeg.exe" in sanitized

    # 2. 2 次 finalizer_error 后首次遇到 timeout_killed，必须至少获得一次 300s 超时重试，绝不 0 重试直出白名单。
    pk, _ = prepared(setup)
    now = 1_700_000_000.0
    for _ in range(2):
        volumes._mark(store, pk, "finalizer_error", "RuntimeError: boot", now=now)
        now += 400
    assert volume(store)["state"] == "retry_io" and volume(store)["io_attempts"] == 2
    volumes._mark(store, pk, "timeout_killed", "first timeout", now=now)
    row = volume(store)
    assert row["state"] == "retry_io" and row["io_attempts"] == 3 and row["error_code"] == "timeout_killed"
    volumes._mark(store, pk, "timeout_killed", "second timeout", now=now + 400)
    assert volume(store)["state"] == "failed" and volume(store)["error_code"] == "timeout_killed"

    # 3. 230 字长错误叠加 io_retry_exhausted 与 work_cleanup_pending 时，标记不被截断且重启恢复可干净剥离。
    pk2 = reserve(store, key, [source(store, session)])
    with store.transaction() as db:
        db.execute("UPDATE origin_stream_volumes SET io_attempts=? WHERE volume_index=?", (len(space.IO_DELAYS), pk2[-1]))
    long_msg = "x" * 230
    volumes._mark(store, pk2, "io_error", long_msg, cleanup_tag="work_cleanup_pending:PermissionError(errno=13)")
    vol2 = volumes._volume(store, pk2)
    assert vol2["error_code"] == "io_retry_exhausted"
    assert len(vol2["error_detail"]) <= 240
    assert vol2["error_detail"].startswith("io_error:")
    assert "; work_cleanup_pending:PermissionError(errno=13)" in vol2["error_detail"]
    stripped = volumes._strip_cleanup_pending(vol2["error_detail"])
    assert stripped and stripped.startswith("io_error:") and "work_cleanup_pending:" not in stripped
