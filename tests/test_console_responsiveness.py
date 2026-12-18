"""验证空闲时不争写锁，慢盘和锁等待留在工作线程。"""
import asyncio
from contextlib import closing
from pathlib import Path
import threading
from types import SimpleNamespace

from console_helpers import DeferredQueries
from src.companion.manager import ActiveSessionTarget, CompanionManager
from src.companion.rank_health import RankHealth
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.server import Runtime, ServerConfig
from src.orchestrator.session_deliveries import SessionDeliveries
from src.orchestrator.storage import Store
from test_session_deliveries import close_recording, current, delivery


def test_system_refreshes_frontend_status_without_touching_disk_each_poll(tmp_path, monkeypatch):
    from src.orchestrator import server
    config = ServerConfig(tmp_path / "data", tmp_path / "out", static_root=tmp_path)
    runtime = Runtime(config)
    now = [100.0]
    monkeypatch.setattr(server, "time", SimpleNamespace(monotonic=lambda: now[0], time=lambda: now[0]))
    index = tmp_path / "index.html"
    assert not runtime.system()["frontend_available"]
    index.write_text("ok")
    assert not runtime.system()["frontend_available"]
    now[0] += 5
    assert runtime.system()["frontend_available"]
    index.unlink()
    now[0] += 5
    assert not runtime.system()["frontend_available"]


def test_idle_session_checks_never_take_write_transaction(tmp_path):
    with closing(Store(tmp_path / "idle.db")) as store:
        scheduler = Scheduler(store, tmp_path, pool=SimpleNamespace(refresh=lambda: []),
                              auto_scan=False, query_executor=DeferredQueries())
        try:
            service = SessionDeliveries(SimpleNamespace(store=store), None)
            write_stmts, read_stmts = [], []
            store.db.set_trace_callback(write_stmts.append)
            with store.read_snapshot() as rdb:
                rdb.set_trace_callback(read_stmts.append)
            try:
                for _ in range(3):
                    scheduler._session_titles()
                    service.advance_merge_windows()
            finally:
                store.db.set_trace_callback(None)
                with store.read_snapshot() as rdb:
                    rdb.set_trace_callback(None)
            assert not write_stmts
            assert any("recording_sessions" in sql for sql in read_stmts)
            assert not [s for s in read_stmts if s.startswith(("BEGIN IMMEDIATE", "UPDATE"))]
        finally:
            scheduler.close()


def test_delivery_settings_and_receipt_are_off_event_loop(delivery, monkeypatch):
    store, target, root, platform, services = delivery
    close_recording(store, target, root)
    uploads, service = services()
    main = threading.get_ident()
    reads, sql = [], []
    read = Path.read_text

    def traced(path, *args, **kwargs):
        if path.name == "settings.json":
            reads.append(threading.get_ident())
        return read(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", traced)
    store.db.set_trace_callback(lambda s: sql.append((threading.get_ident(), s)))

    async def deliver():
        for _ in range(2):
            await service.deliver(await asyncio.to_thread(current, store, target))

    asyncio.run(deliver())
    assert reads and main not in reads
    assert sql and not [s for ident, s in sql if ident == main]
    session = current(store, target)
    assert session["status"] == "delivered" and len(platform.tasks) == 1
    assert uploads.store.get(session["arrangement_id"])["task_id"]


def test_companion_stop_resume_and_failed_open_are_off_event_loop(tmp_path, monkeypatch):
    with closing(Store(tmp_path / "data" / "test.db")) as store:
        target = store.add_target("test")
        cfg = ServerConfig(store.path.parent, tmp_path / "output")
        manager = CompanionManager(SimpleNamespace(store=store, config=cfg))
        old = SimpleNamespace(
            task=None, stop_event=asyncio.Event(), health=RankHealth(), scan=30,
            spec=ActiveSessionTarget(target, "old", "123", "987", "test", None, cfg.output_dir),
        )
        manager._runners[target, "old"] = old
        spec = ActiveSessionTarget(target, "new", "456", "987", "test", None, cfg.output_dir)
        monkeypatch.setattr(manager, "_discover_active_targets", lambda: {(target, "new"): spec})

        def unavailable(*args, **kwargs):
            raise OSError("模拟目录暂时不可用")

        monkeypatch.setattr("src.companion.manager._SessionRunner", unavailable)
        main = threading.get_ident()
        sql = []
        store.db.set_trace_callback(lambda s: sql.append((threading.get_ident(), s)))
        asyncio.run(manager.sync_once())
        assert sql and not [s for ident, s in sql if ident == main]
        assert old.stop_event.is_set() and old.manual_disabled
        assert store.row("SELECT last_error_code FROM companion_sessions WHERE session_key='new'") == {
            "last_error_code": "companion_failed"}
