"""伴随 HTTP 与本机上传共用证书环境，客户端和请求状态各自独立。"""

import asyncio
import ssl
import threading


_lock = threading.Lock()
_context: ssl.SSLContext | None = None
_loading: dict[asyncio.AbstractEventLoop, asyncio.Future[ssl.SSLContext]] = {}


def _load_context() -> ssl.SSLContext:
    global _context
    # 不同事件循环也只创建一份。等锁和读证书都在工作线程中完成。
    with _lock:
        if _context is None:
            import certifi
            _context = ssl.create_default_context(cafile=certifi.where())
        return _context


def _finished(future: asyncio.Future) -> None:
    _loading.pop(future.get_loop(), None)
    if not future.cancelled():
        # 可能所有等待者都已超时。取出异常，仍在等待的调用者照常收到它。
        future.exception()


async def shared_context() -> ssl.SSLContext:
    if _context is not None:
        return _context
    loop = asyncio.get_running_loop()
    pending = _loading.get(loop)
    if pending is None:
        pending = loop.run_in_executor(None, _load_context)
        _loading[loop] = pending
        pending.add_done_callback(_finished)
    return await asyncio.shield(pending)
