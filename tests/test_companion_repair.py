"""隔离库、合成伴随档案和可控时钟。无网络、无真实账号。"""
import json
import logging
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

from src.companion import archive_repair as repair
from src.companion import manager as capture
from src.companion.archive_writer import COMPANION_SUBDIR, META_FILE
from src.orchestrator.storage import Store


TOKEN = "a" * 32


@pytest.fixture
def history(tmp_path):
    store = Store(tmp_path / "history.sqlite3")
    target = store.add_target("local")
    root = tmp_path / "录像"
    directory = root / "主播" / "场次" / COMPANION_SUBDIR
    directory.mkdir(parents=True)
    path = directory / META_FILE
    (directory / "visitors.jsonl").touch()
    meta = dict(room_id="11", anchor_uid="22", session_key="room:11", state="finished",
                message_count=0, segments=[], visitor_generation=TOKEN, visitors_sealed=True)
    path.write_text(json.dumps(meta), encoding="utf8")
    with store.transaction() as db:
        db.execute("INSERT INTO session_room_bindings VALUES(?,?,?,?,?,1,1)",
                   (str(root), "22", "11", str(directory.parent), "room:11"))
        db.execute("""INSERT INTO companion_sessions(target_id,session_key,room_id,anchor_uid,state,
            directory,updated_at,last_error_code) VALUES(?,'room:11','11','22','finished',?,10,'credential_invalid')""",
                   (target, str(directory)))
    runtime = SimpleNamespace(store=store, config=SimpleNamespace(output_dir=root, data_dir=tmp_path))
    h = SimpleNamespace(store=store, path=path, meta=meta, root=root, key=(target, "11"), now=1000)
    h.manager = capture.CompanionManager(runtime, clock=lambda: h.now)
    try:
        yield h
    finally:
        store.close()


def visitor(h, token=TOKEN):
    h.store.db.execute("INSERT OR REPLACE INTO companion_visitor_work VALUES(?,?,?,0)", (*h.key, token))


def refresh(h, version=1):
    h.store.db.execute("INSERT OR REPLACE INTO companion_refresh VALUES(?,?,?,0)", (*h.key, version))


def fault(h):
    return h.store.row("SELECT * FROM companion_repair_faults WHERE target_id=? AND room_id=?", h.key)


def test_history_busy_backoff_survives_restart(history, monkeypatch):
    h = history
    visitor(h)
    h.path.write_text(json.dumps(dict(h.meta, visitors_sealed=False)), encoding="utf8")
    calls = []
    def locked(*args, **kwargs):
        calls.append(h.now)
        exc = sqlite3.OperationalError("private")
        exc.sqlite_errorcode = sqlite3.SQLITE_LOCKED
        exc.visitor_stage = "commit"
        raise exc
    monkeypatch.setattr(capture, "advance", locked)
    for i, delay in enumerate((5, 15, 60, 60), 1):
        h.manager = capture.CompanionManager(h.manager.runtime, clock=lambda: h.now)
        h.manager._refresh_archives(set())
        assert len(calls) == i
        assert h.store.row("SELECT retry_at FROM companion_visitor_work")["retry_at"] == h.now + delay
        h.now += delay - 1
        h.manager._refresh_archives(set())
        assert len(calls) == i
        h.now += 1


def test_missing_silent_for_an_hour_and_recovers_once(history, monkeypatch, caplog):
    h = history
    version = h.store.row("PRAGMA user_version")["user_version"]
    assert version == 13
    caplog.set_level(logging.INFO)
    visitor(h)
    h.path.unlink()
    reads = []
    original = repair.read_meta
    monkeypatch.setattr(repair, "read_meta", lambda w: reads.append(w) or original(w))
    h.manager._refresh_archives(set())
    assert fault(h) == dict(target_id=h.key[0], room_id="11", session_key="room:11",
                            token=TOKEN, version=0, kind="confirmed", reason="meta_missing")
    for table in ("companion_refresh", "companion_visitor_work"):
        assert h.store.row(f"SELECT retry_at FROM {table}")["retry_at"] == 22600
    assert "room:11" in caplog.text and META_FILE in caplog.text and str(h.root) not in caplog.text
    assert h.store.row("PRAGMA user_version")["user_version"] == version
    for i in range(60):
        h.now += 60
        if i == 10:
            h.manager = capture.CompanionManager(h.manager.runtime, clock=lambda: h.now)
        h.manager._refresh_archives(set())
    assert len(reads) == 1 and caplog.text.count("伴随历史核对延期") == 1
    writes = h.store.db.total_changes
    h.manager._refresh_archives(set())
    assert h.store.db.total_changes == writes
    h.now = 22600
    h.manager._refresh_archives(set())
    assert len(reads) == 2 and caplog.text.count("伴随历史核对延期") == 1
    h.path.write_text(json.dumps(h.meta), encoding="utf8")
    h.now += 21600
    h.manager._refresh_archives(set())
    assert len(reads) == 3 and caplog.text.count("伴随历史核对已恢复") == 1
    assert not fault(h) and not h.store.row("SELECT 1 FROM companion_refresh")
    assert not h.store.row("SELECT 1 FROM companion_visitor_work")
    assert h.store.row("SELECT last_error_code FROM companion_sessions")["last_error_code"] == "credential_invalid"


@pytest.mark.parametrize("reason", ["directory_missing", "path_mismatch", "owner_mismatch", "meta_corrupt",
                                    "visitor_generation_mismatch", "visitor_archive_missing", "messages_missing",
                                    "visitors_missing", "visitor_source_missing"])
def test_reject_before_read_or_export(history, reason, monkeypatch, caplog):
    h = history
    visitor(h)
    if reason == "directory_missing":
        h.path.parent.rename(h.path.parent.with_name("移开"))
    elif reason == "path_mismatch":
        h.store.db.execute("UPDATE companion_sessions SET directory=?", (str(h.root.parent / COMPANION_SUBDIR),))
    elif reason == "visitor_archive_missing":
        h.store.db.execute("UPDATE companion_sessions SET directory=NULL")
    elif reason == "meta_corrupt":
        h.path.write_text('{"private_marker":', encoding="utf8")
    elif reason == "visitor_generation_mismatch":
        visitor(h, "b" * 32)
    elif reason == "messages_missing":
        h.store.db.execute("UPDATE companion_sessions SET message_count=5")
    elif reason == "visitors_missing":
        (h.path.parent / "visitors.jsonl").unlink()
    elif reason == "visitor_source_missing":
        h.meta["visitor_sources"] = {"rank_34_history.jsonl": [5, 50, 10]}
        h.path.write_text(json.dumps(h.meta), encoding="utf8")
    else:
        h.path.write_text(json.dumps(h.meta | {"room_id": "private_marker"}), encoding="utf8")
    for func in ("advance", "count_messages", "_atomic_write_json"):
        monkeypatch.setattr(capture, func, lambda *a, **kw: pytest.fail("无权处理历史文件"))
    h.manager._refresh_archives(set())
    assert fault(h)["kind"] == "confirmed" and fault(h)["reason"] == reason
    assert "private_marker" not in caplog.text
    if reason == "directory_missing":
        assert not h.path.parent.exists()


def test_offline_permission_then_new_archive(history, monkeypatch, caplog):
    h = history
    refresh(h)
    other = h.root.with_name("断盘")
    h.root.rename(other)
    h.manager._refresh_archives(set())
    assert fault(h)["kind"] == "temporary"
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == 1060
    other.rename(h.root)
    original = Path.open
    def denied(path, *args, **kw):
        if path == h.path:
            raise PermissionError(13, "private_marker")
        return original(path, *args, **kw)
    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", denied)
        h.now += 60
        h.manager._refresh_archives(set())
        assert fault(h)["reason"] == "PermissionError_13"
        assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == 1360
    assert "private_marker" not in caplog.text and caplog.text.count("伴随历史核对延期") == 2
    h.store.db.execute("UPDATE companion_refresh SET version=version+1,retry_at=0")
    assert h.manager._refresh_archives({h.key}) == [h.key]
    h.manager._refresh_archives(set())
    assert not fault(h) and not h.store.row("SELECT 1 FROM companion_refresh")


def test_change_on_publish_preserves_replacement_and_retries(history, monkeypatch):
    h = history
    refresh(h)
    write = capture._atomic_write_json
    def replace_first(path, *args, **kwargs):
        write(path, h.meta | {"message_count": 8})
        write(path, *args, **kwargs)
    monkeypatch.setattr(capture, "_atomic_write_json", replace_first)
    monkeypatch.setattr(capture, "count_messages", lambda _: 3)
    h.manager._refresh_archives(set())
    assert json.loads(h.path.read_text("utf8"))["message_count"] == 8
    assert fault(h)["kind"] == "temporary" and fault(h)["reason"] == "archive_changed"
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == h.now + 60
    assert not list(h.path.parent.glob("*.tmp"))


def test_retry_rechecks_archive_changed_during_replace_backoff(history, monkeypatch):
    from src.companion import archive_writer as writer
    h = history
    refresh(h)
    replacement = h.meta | {"message_count": 8}
    attempts = []

    def busy(*args):
        attempts.append(1)
        raise PermissionError(13, "busy")

    def changed(delay):
        h.path.write_text(json.dumps(replacement), encoding="utf8")

    monkeypatch.setattr(capture, "count_messages", lambda _: 3)
    monkeypatch.setattr(writer, "_WINDOWS", True)
    monkeypatch.setattr(writer, "time", SimpleNamespace(monotonic=lambda: 0, sleep=changed))
    monkeypatch.setattr(writer.os, "replace", busy)
    h.manager._refresh_archives(set())
    assert attempts == [1] and json.loads(h.path.read_bytes()) == replacement
    assert fault(h)["reason"] == "archive_changed"
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == h.now + 60
    assert not list(h.path.parent.glob("*.tmp"))


@pytest.mark.parametrize("child", ["messages.jsonl", "rank_34_history.jsonl", "visitors.jsonl"])
def test_disconnect_while_checking_children_is_temporary(history, monkeypatch, child):
    h = history
    visitor(h)
    h.meta.update(message_count=1, visitor_sources={"rank_34_history.jsonl": [23, 42, 100]})
    h.path.write_text(json.dumps(h.meta), encoding="utf8")
    (h.path.parent / "messages.jsonl").touch()
    (h.path.parent / "rank_34_history.jsonl").touch()
    original = repair._checked

    def disconnect(path, **kwargs):
        if path.name == child:
            h.root.rename(h.root.with_name("暂时断盘"))
        return original(path, **kwargs)

    monkeypatch.setattr(repair, "_checked", disconnect)
    h.manager._refresh_archives(set())
    assert fault(h)["kind"] == "temporary"
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == h.now + 60
    assert h.store.row("SELECT retry_at FROM companion_visitor_work")["retry_at"] == h.now + 60


@pytest.mark.parametrize("case", ["exact", "wrong_key", "wrong_anchor", "wrong_dir", "conflict"])
def test_recording_session_binding_requires_exact_match(history, case):
    h = history
    refresh(h)
    target, room = h.key
    session = "room:11" if case != "wrong_key" else "room:other"
    anchor = "22" if case != "wrong_anchor" else "222"
    parent = h.path.parent.parent
    directory = parent if case != "wrong_dir" else parent.with_name("另一场")
    with h.store.transaction() as db:
        if case == "conflict":
            db.execute("UPDATE session_room_bindings SET directory=?", (str(parent.with_name("另一场")),))
        else:
            db.execute("DELETE FROM session_room_bindings")
        db.execute("""INSERT INTO jobs(id,target_id,session_key,room_id,status,created_at)
                   VALUES('first',?,?,?,'finished',1)""", (target, session, room))
        db.execute("""INSERT INTO recording_sessions(target_id,session_key,first_job_id,started_at,room_id,
                   anchor_uid,web_rid,title_step,recording_root,recording_directory)
                   VALUES(?,?,'first',1,?,?,'test','done',?,?)""",
                   (target, session, room, anchor, str(h.root), str(directory)))
    h.path.write_text(json.dumps(h.meta | {"segments": ["old"]}), encoding="utf8")
    h.manager._refresh_archives(set())
    segments = json.loads(h.path.read_text("utf8"))["segments"]
    if case == "exact":
        assert not fault(h) and segments == [] and not h.store.row("SELECT 1 FROM companion_refresh")
    else:
        assert fault(h)["reason"] == "path_mismatch" and segments == ["old"]
    if case != "conflict":
        assert not h.store.row("SELECT 1 FROM session_room_bindings")


@pytest.mark.parametrize("case", ["deleted", "replaced", "corrupt"])
def test_zero_count_must_not_overwrite_nonempty_history(history, monkeypatch, case):
    h = history
    refresh(h)
    h.store.db.execute("UPDATE companion_sessions SET message_count=4")
    h.meta.update(message_count=4)
    h.path.write_text(json.dumps(h.meta), encoding="utf8")
    source = h.path.parent / "messages.jsonl"
    source.write_bytes(b"invalid\n")
    count = capture.count_messages

    def disappear(path):
        if case != "corrupt":
            path.rename(path.with_suffix(".old"))
        if case == "replaced":
            path.touch()
        return count(path)

    monkeypatch.setattr(capture, "count_messages", disappear)
    h.manager._refresh_archives(set())
    assert fault(h)["reason"] == ("messages_corrupt" if case == "corrupt" else "archive_changed")
    assert json.loads(h.path.read_text("utf8")) == h.meta
    assert h.store.row("SELECT message_count FROM companion_sessions")["message_count"] == 4


@pytest.mark.parametrize("mutation", ["new_refresh", "new_token", "new_session", "new_directory"])
@pytest.mark.parametrize("fail", [False, True])
def test_late_repair_never_consumes_or_postpones_new_work(history, monkeypatch, mutation, fail):
    h = history
    h.manager._history_started = True
    visitor(h)
    if mutation != "new_refresh":
        h.store.db.execute("INSERT INTO companion_refresh VALUES(?,?,1,0)", h.key)
    def changed(path):
        db = h.store.db
        if mutation == "new_refresh":
            db.execute("INSERT INTO companion_refresh VALUES(?,?,1,0)", h.key)
        elif mutation == "new_session":
            db.execute("UPDATE companion_sessions SET session_key='new_key'")
        elif mutation == "new_directory":
            db.execute("UPDATE companion_sessions SET directory=NULL")
        else:
            visitor(h, "b" * 32)
        if fail:
            raise ValueError("未归类异常")
        return 1
    monkeypatch.setattr(capture, "count_messages", changed)
    h.manager._refresh_archives(set())
    assert not fault(h)
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == 0
    assert h.store.row("SELECT retry_at FROM companion_visitor_work")["retry_at"] == 0
    assert json.loads(h.path.read_text(encoding="utf8")) == h.meta


def test_visitor_only_survives_restart_and_db_busy(history, monkeypatch, caplog):
    h = history
    visitor(h)
    h.manager._history_started = True
    h.path.unlink()
    with monkeypatch.context() as patch:
        def busy(*args):
            raise sqlite3.OperationalError("locked")
        patch.setattr(repair, "defer", busy)
        h.manager._refresh_archives(set())
        h.now += 1
        h.manager._refresh_archives(set())
        assert not fault(h) and caplog.text.count("数据库暂不可用") == 1
    h.now += 59
    h.manager._refresh_archives(set())
    assert fault(h)["version"] is None
    capture.CompanionManager(h.manager.runtime, clock=lambda: h.now)._refresh_archives(set())
    assert fault(h)["version"] == 0 and fault(h)["token"] == TOKEN
    assert h.store.row("SELECT retry_at FROM companion_refresh")["retry_at"] == h.now + 21600
    assert caplog.text.count("伴随历史核对延期") == 1


def test_due_queries_indexed_and_limit_includes_both_queues(history, monkeypatch):
    h = history
    db = h.store.db
    for query in (repair.SAVED, repair.VISITOR, repair.HISTORY):
        plan = " ".join(r["detail"] for r in db.execute("EXPLAIN QUERY PLAN " + query, (h.now, 8)))
        assert "INDEX" in plan and "TEMP B-TREE" not in plan
    db.executemany("INSERT INTO companion_visitor_work VALUES(?,?,?,0)",
                   [(h.key[0], str(i), TOKEN) for i in range(300)])
    db.execute("INSERT INTO companion_refresh VALUES(?,?,2,0)", h.key)
    calls = []
    def reject(work):
        calls.append(work.key)
        raise ValueError("未归类异常")
    monkeypatch.setattr(h.manager, "_repair_archive", reject)
    h.manager._refresh_archives(set())
    assert len(calls) == len(set(calls)) == 8 and calls[0] == h.key
    for _ in range(37):
        h.manager._refresh_archives(set())
    assert len(calls) == len(set(calls)) == 300
    assert fault(h)["kind"] == "temporary" and fault(h)["reason"] == "ValueError"
    assert h.store.row("SELECT count(*) n FROM companion_repair_faults")["n"] == 300
