"""统一服务：预留监听资源后启动调度线程，lifespan 负责等待平滑收尾。"""
import asyncio
from collections.abc import Callable
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
import ipaddress
import logging
import sqlite3
from pathlib import Path
import signal
import socket
import threading
import time
import webbrowser

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse
import uvicorn

from src.orchestrator.api import install_api
from src.orchestrator.scheduler import Scheduler
from src.orchestrator.storage import ControlError, Store

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_DATA_DIR = REPO_ROOT.parent / "mumu_lbcut_tool_dev" / "runtime-console-unified"
SERVICE_VERSION = "0.2.0"
logger = logging.getLogger(__name__)


@dataclass
class ServerConfig:
    data_dir: Path
    output_dir: Path
    instances: list[int] | None = None
    host: str = "127.0.0.1"
    port: int = 8000
    scan_interval: float = 30.0
    segment_duration: int = 1800
    navigation_timeout: float = 300.0
    max_runtime: float = 0.0
    static_root: Path = REPO_ROOT / "web" / "dist"
    open_browser: bool = False
    require_local_tools: bool = False
    retry_upload: Callable[[], str] | None = None
    isolated_test: bool = False
    daily_console: str | None = None
    daily_lock_dir: Path | None = None

    def validate(self):
        from src.worker.room_locator import validate_navigation_timeout
        import math
        validate_navigation_timeout(self.navigation_timeout)
        data, media = self.data_dir.resolve(), self.output_dir.resolve()
        if self.isolated_test:
            if not self.daily_console or len(self.instances or []) != 1 or data == DEFAULT_DATA_DIR.resolve():
                raise ValueError("隔离测试须明确独立数据目录、单个实例和日常控制台")
            if self.daily_lock_dir and not self.daily_lock_dir.is_absolute():
                raise ValueError("日常实例锁目录必须为绝对路径")
        elif self.daily_console or self.daily_lock_dir:
            raise ValueError("日常观察参数仅适用于隔离测试")
        if media.is_relative_to(data) or data.is_relative_to(media):
            raise ValueError(f"录像根与调度数据目录重叠：{media}，{data}")
        if (self.instances is not None and (not self.instances or any(i < 0 for i in self.instances))) or not 1 <= self.port <= 65535:
            raise ValueError("实例编号或端口非法")
        if not all(math.isfinite(v) for v in (self.scan_interval, self.navigation_timeout, self.max_runtime)) or self.scan_interval <= 0 or self.segment_duration <= 0 or self.max_runtime < 0:
            raise ValueError("时间参数非法")
        address = ipaddress.ip_address(self.host)
        private = address.is_private or (address.version == 4 and address in ipaddress.ip_network("100.64.0.0/10"))
        if str(address) != "0.0.0.0" and (address.is_unspecified or address.is_multicast or not private):
            raise ValueError("请绑定本机、组网地址或 0.0.0.0")


class Runtime:
    def __init__(self, config, scheduler_factory=Scheduler):
        self.config, self.scheduler_factory = config, scheduler_factory
        self.store = self.scheduler = None
        self.state, self.last_tick_at, self.failure = "closing", None, None
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.ready = threading.Event()
        self.thread = None
        self.on_exit = lambda: None
        self._frontend_status = (0.0, False)

    def start(self):
        self.config.validate()
        self.thread = threading.Thread(target=self._run, name="scheduler-main")
        self.thread.start()
        self.ready.wait()
        if self.failure:
            self.thread.join()
            raise RuntimeError("调度初始化失败") from self.failure

    def _run(self):
        try:
            self.store = Store(self.config.data_dir / "orchestrator.sqlite3")
            self.scheduler = self.scheduler_factory(self.store, self.config.output_dir, self.config.instances,
                scan_interval_sec=self.config.scan_interval, segment_duration_sec=self.config.segment_duration,
                navigation_timeout_sec=self.config.navigation_timeout,
                require_local_tools=self.config.require_local_tools,
                **(dict(daily_console=self.config.daily_console, daily_lock_dir=self.config.daily_lock_dir)
                   if self.config.isolated_test else {}))
            with self.lock:
                if not self.stop.is_set():
                    self.state = "running"
            self.ready.set()
            started = time.monotonic()
            while not self.stop.is_set():
                self.scheduler.tick()
                self.last_tick_at = time.time()
                if self.config.max_runtime and time.monotonic() - started >= self.config.max_runtime:
                    break
                self.stop.wait(.1)
        except BaseException as exc:
            self.failure = exc
            logger.exception("调度线程失败，服务将退出")
        finally:
            self.request_close()
            self.ready.set()
            try:
                try:
                    self.on_exit()
                finally:
                    if self.scheduler:
                        if isinstance(self.failure, sqlite3.Error):
                            self.scheduler.close(preserve_ledger=True)
                        else:
                            self.scheduler.close()
            except BaseException as exc:
                self.failure = self.failure or exc
                logger.exception("调度收尾失败")
            with self.lock:
                self.state = "failed" if self.failure else "closing"

    def request_close(self):
        with self.lock:
            self.state = "failed" if self.failure else "closing"
            self.stop.set()
            if self.scheduler:
                self.scheduler._shutdown = True

    def close(self):
        self.request_close()
        if self.thread:
            self.thread.join()  # 调度器自带媒体收尾预算，不能提前切断它。
        if self.store:
            self.store.close()
            self.store = None

    def submit(self, kind, subject, payload, request_id):
        with self.lock:
            if self.state != "running" or not self.thread or not self.thread.is_alive():
                raise ControlError("service_unavailable", "服务未就绪或正在关闭", 503)
            return self.store.enqueue_command(kind, subject, payload=payload, request_id=request_id)

    def frontend_available(self):
        now = time.monotonic()
        expires, available = self._frontend_status
        if now >= expires:
            available = (self.config.static_root / "index.html").is_file()
            self._frontend_status = (now + 5, available)
        return available

    def system(self):
        from src.companion.credentials import CredentialStore
        cred_state = CredentialStore(self.config.data_dir).public_status()["state"]
        raw_mode = getattr(self.scheduler, "mumu_mode", None) if self.scheduler else None
        raw_detail = getattr(self.scheduler, "mumu_status_detail", None) if self.scheduler else None
        room_queries = getattr(self.scheduler, "room_queries", None) if self.scheduler else None
        raw_q = room_queries.throttle_status() if (room_queries is not None and callable(getattr(room_queries, "throttle_status", None))) else None
        q_status = raw_q if isinstance(raw_q, dict) else None
        return dict(scheduler_running=self.state == "running" and bool(self.thread and self.thread.is_alive()),
                    discovered_instance_count=self.scheduler.discovered_instance_count if self.scheduler else None,
                    mumu_mode=raw_mode if isinstance(raw_mode, str) else "ready",
                    mumu_status_detail=raw_detail if isinstance(raw_detail, str) else "",
                    query_pool_throttled=bool(q_status and q_status.get("throttled")),
                    query_pool_stuck_count=int(q_status.get("stuck_count", 0)) if q_status else 0,
                    service_state=self.state, last_tick_at=self.last_tick_at, server_time=time.time(),
                    upload_retry_available=self.config.retry_upload is not None,
                    companion_credential_state=cred_state,
                    service_version=SERVICE_VERSION, api_version=1,
                    statistics_timezone="Asia/Shanghai", frontend_available=self.frontend_available())


def create_app(config, runtime=None, *, platform=None, companion_transport=None):
    runtime = runtime or Runtime(config)
    if not hasattr(runtime, "config"):
        runtime.config = config

    @asynccontextmanager
    async def lifespan(app):
        deliveries = None
        companion = None
        origin = None
        sim_volumes = None
        stop_deliveries = asyncio.Event()
        stop_companion = asyncio.Event()
        stop_origin = asyncio.Event()
        stop_sim_volumes = asyncio.Event()
        try:
            await asyncio.to_thread(runtime.start)
            from src.orchestrator.simulator_volumes import SimulatorVolumeManager
            app.state.simulator_volume_manager = SimulatorVolumeManager(runtime.store)
            deliveries = asyncio.create_task(app.state.session_deliveries.run(stop_deliveries))
            companion = asyncio.create_task(app.state.companion_manager.run(stop_companion))
            origin = asyncio.create_task(app.state.origin_manager.run(stop_origin))
            sim_volumes = asyncio.create_task(app.state.simulator_volume_manager.run(stop_sim_volumes))
            yield
        finally:
            stop_deliveries.set()
            stop_companion.set()
            stop_origin.set()
            stop_sim_volumes.set()
            try:
                tasks = [t for t in (deliveries, companion, origin, sim_volumes) if t is not None]
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
                if hasattr(app.state, "upload_platform"):
                    await app.state.upload_platform.aclose()
            finally:
                await asyncio.to_thread(runtime.close)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.runtime = runtime
    from src.companion.manager import CompanionManager
    from src.orchestrator.companion_api import install_companion_api
    from src.orchestrator.companion_rooms_api import install_companion_rooms_api
    app.state.companion_manager = CompanionManager(runtime, transport=companion_transport)
    from src.origin_stream.manager import OriginStreamManager
    app.state.origin_manager = OriginStreamManager(runtime)
    install_api(app, runtime)
    install_companion_api(app, config, app.state.companion_manager)
    install_companion_rooms_api(app, runtime)
    from src.orchestrator.segment_upload_api import install_uploads
    install_uploads(app, config, runtime, platform)

    @app.get("/{path:path}")
    def static(path: str):
        if path == "api" or path.startswith("api/"):
            raise ControlError("not_found", "接口不存在", 404)
        root = config.static_root.resolve()
        target = (root / path).resolve()
        if not target.is_relative_to(root):
            raise ControlError("not_found", "资源不存在", 404)
        index = (root / "index.html").resolve()
        if not index.is_relative_to(root):
            raise ControlError("not_found", "资源不存在", 404)
        if not index.is_file():
            return JSONResponse(dict(code="frontend_unavailable", message="前端尚未构建", details=None), status_code=503)
        if target.is_file():
            return FileResponse(target)
        if Path(path).suffix:
            raise ControlError("not_found", "静态资源不存在", 404)
        return FileResponse(index)

    return app


def browser_url(config):
    host = "127.0.0.1" if config.host == "0.0.0.0" else config.host
    if ":" in host:
        host = f"[{host}]"
    return f"http://{host}:{config.port}/segments"


class ConsoleServer(uvicorn.Server):
    def __init__(self, config, runtime):
        super().__init__(config)
        self.runtime = runtime
        self.browser_attempted = False

    def is_running(self):
        runtime = self.runtime
        with runtime.lock:
            return (self.started and not self.should_exit and not runtime.stop.is_set()
                    and runtime.failure is None and runtime.state == "running"
                    and bool(runtime.thread and runtime.thread.is_alive()))

    async def startup(self, sockets=None):
        await super().startup(sockets=sockets)
        if not self.is_running():
            return
        config = self.runtime.config
        url = browser_url(config)
        if not await asyncio.to_thread(self.runtime.frontend_available):
            logger.warning("服务已就绪，但前端尚未构建；构建后可访问 %s", url)
            return
        logger.info("控制台已就绪：%s", url)
        if config.open_browser and not self.browser_attempted:
            self.browser_attempted = True
            try:
                # 系统打开请求可能阻塞；不能占用 HTTP 循环或拖住服务退出。
                threading.Thread(target=self.open_browser, args=(url,),
                                 name="console-browser", daemon=True).start()
            except Exception:
                logger.warning("无法启动浏览器打开线程，请手动访问 %s", url, exc_info=True)

    def open_browser(self, url):
        if not self.is_running():
            return
        try:
            if not webbrowser.open(url):
                logger.warning("默认浏览器未接受打开请求，请手动访问 %s", url)
        except Exception:
            logger.warning("打开默认浏览器失败，请手动访问 %s", url, exc_info=True)

    @contextmanager
    def capture_signals(self):
        old = {}

        def stop(signum, frame):
            self.runtime.request_close()
            self.should_exit = True

        try:
            for sig in (signal.SIGINT, signal.SIGTERM, *([signal.SIGBREAK] if hasattr(signal, "SIGBREAK") else [])):
                old[sig] = signal.signal(sig, stop)
            yield
        finally:
            for sig, handler in old.items():
                signal.signal(sig, handler)


def run_server(config, scheduler_factory=Scheduler):
    config.validate()
    try:
        from src.mvp.dep_manager import DependencyManager
        DependencyManager().get_media_tools()
    except Exception:
        pass
    sock = socket.socket(socket.AF_INET6 if ":" in config.host else socket.AF_INET, socket.SOCK_STREAM)
    runtime = Runtime(config, scheduler_factory)
    try:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        sock.bind((config.host, config.port))
        sock.listen(128)
        app = create_app(config, runtime)

        server = ConsoleServer(uvicorn.Config(app, host=config.host, port=config.port, workers=1,
            lifespan="on", timeout_graceful_shutdown=80, access_log=False, proxy_headers=False), runtime)
        runtime.on_exit = lambda: setattr(server, "should_exit", True)
        server.run(sockets=[sock])
        return 1 if runtime.failure or not server.started else 0
    finally:
        sock.close()
