"""抖音直播网页伴随采集协议、签名、Protobuf 描述符加载与可注入传输边界。"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import lru_cache
import gzip
import hashlib
import http.cookiejar
import inspect
import json
from pathlib import Path
import random
import re
import threading
from typing import Any, AsyncIterator, Protocol
from urllib.parse import quote, urlencode, urlsplit

from src.mvp.vendor.abogus import ABogus, BrowserFingerprintGenerator
from .http_context import shared_context

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/130.0.0.0 Safari/537.36"
)
LIVE_ORIGIN = "https://live.douyin.com"
ACCOUNT_ME_PATH = "/webcast/user/me/"
IM_FETCH_PATH = "/webcast/im/fetch/"
RANK_THOUSAND_PATH = "/webcast/ranklist/paygrade_seats/"
RANK_AUDIENCE_PATH = "/webcast/ranklist/audience/"
PK_LINKMIC_LIST_PATH = "/webcast/linkmic/list/"
PK_RANKLIST_ARMIES_PATH = "/webcast/linkmic/battle/ranklist_armies/"
WS_PUSH_URL = "wss://webcast5-ws-web-hl.douyin.com/webcast/im/push/v2/"
WS_GUEST_PRIMARY_URL = "wss://webcast100-ws-web-lf.douyin.com/webcast/im/push/v2/"
_WS_PUSH_PATH = "/webcast/im/push/v2/"
_WS_OFFICIAL_SUBDOMAIN_RE = re.compile(r"^webcast(?:[a-z0-9-]*[a-z0-9])?$")

VENDOR_DIR = Path(__file__).resolve().parents[1] / "mvp" / "vendor"
WEBCAST_PB_PATH = VENDOR_DIR / "webcast.pb"
WEBCAST_SIGNATURE_JS_PATH = VENDOR_DIR / "webcast_signature.js"


class ProtocolError(RuntimeError):
    """协议解析、签名或握手错误。"""


@dataclass(frozen=True)
class PreparedRequest:
    url: str
    headers: dict[str, str]


@dataclass(frozen=True)
class HttpResponse:
    status: int
    headers: dict[str, str]
    body: bytes


class WebSocketLike(Protocol):
    async def recv(self) -> bytes | str: ...
    async def send(self, data: bytes) -> None: ...


class CompanionTransport(Protocol):
    """伴随采集唯一网络传输 Seam：用于生产真实请求与测试合成注入。"""

    async def http_get(self, request: PreparedRequest, *, timeout: float = 10.0) -> HttpResponse: ...

    def ws_connect(self, request: PreparedRequest, *, timeout: float = 15.0) -> Any: ...


class WebcastProto:
    """隔离描述符池构建的抖音直播 Protobuf 消息类型集合。"""

    def __init__(self, classes: dict[str, Any]):
        self._classes = classes
        for name, cls in classes.items():
            setattr(self, name, cls)

    def get(self, name: str) -> Any | None:
        return self._classes.get(name)


@lru_cache(maxsize=1)
def load_webcast_proto() -> WebcastProto:
    """加载 src/mvp/vendor/webcast.pb 并应用 OwnRoom.room_ids 本地运行时修正。"""
    from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

    descriptor = descriptor_pb2.FileDescriptorProto.FromString(WEBCAST_PB_PATH.read_bytes())
    own_room = next((m for m in descriptor.message_type if m.name == "OwnRoom"), None)
    if own_room is None:
        raise ProtocolError("webcast.pb 缺少 OwnRoom 定义")
    field = next((f for f in own_room.field if f.number == 1), None)
    if field is None or (descriptor.package, field.name, field.type, field.label) != (
        "douyin",
        "room_ids",
        field.TYPE_STRING,
        field.LABEL_REPEATED,
    ):
        raise ProtocolError("OwnRoom.room_ids 原描述符与预期不符，拒绝加载")
    field.type = field.TYPE_INT64
    field.options.packed = True

    pool = descriptor_pool.DescriptorPool()
    file_desc = pool.AddSerializedFile(descriptor.SerializeToString())
    classes = {
        name: message_factory.GetMessageClass(msg_desc)
        for name, msg_desc in file_desc.message_types_by_name.items()
    }
    return WebcastProto(classes)


def _headers(cookie: str, user_agent: str = USER_AGENT, origin: str = LIVE_ORIGIN) -> dict[str, str]:
    return {
        "User-Agent": user_agent,
        "Referer": origin + "/",
        "Cookie": cookie,
    }


def _serialize_query(params: dict[str, object]) -> str:
    return urlencode(list(params.items()), quote_via=quote, safe="")


def _live_params() -> dict[str, object]:
    return dict(
        aid="6383",
        app_name="douyin_web",
        live_id=1,
        device_platform="web",
        language="zh-CN",
        cookie_enabled="true",
        screen_width=1920,
        screen_height=1080,
        browser_language="zh-CN",
        browser_platform="Win32",
        browser_name="Edge",
        browser_version="130.0.0.0",
        enter_source="",
        is_need_double_stream="false",
    )


def _webcast_params(room_id: str, collector_uid: str, user_agent: str = USER_AGENT) -> dict[str, object]:
    return dict(
        app_name="douyin_web",
        version_code="180800",
        device_platform="web",
        cookie_enabled="true",
        screen_width=1920,
        screen_height=1080,
        browser_language="zh-CN",
        browser_platform="Win32",
        browser_name="Mozilla",
        browser_version=user_agent.removeprefix("Mozilla/"),
        browser_online="true",
        tz_name="Asia/Hong_Kong",
        host=LIVE_ORIGIN,
        aid=6383,
        live_id=1,
        did_rule=3,
        endpoint="live_pc",
        support_wrds=1,
        identity="audience",
        need_persist_msg_count=15,
        insert_task_id="",
        live_reason="",
        room_id=room_id,
        user_unique_id=collector_uid,
    )


def signed_http(path: str, params: dict[str, object], cookie: str, user_agent: str = USER_AGENT) -> PreparedRequest:
    query = _serialize_query(params)
    fp = BrowserFingerprintGenerator.generate_fingerprint("Edge")
    signature = ABogus(fp=fp, user_agent=user_agent).generate_abogus(query)[1]
    url = LIVE_ORIGIN + path + "?" + query + "&a_bogus=" + quote(signature, safe="")
    return PreparedRequest(url=url, headers=_headers(cookie, user_agent))


def account_me_request(cookie: str, *, web_rid: str = "", room_id: str = "", user_agent: str = USER_AGENT) -> PreparedRequest:
    params = dict(_live_params(), web_rid=web_rid, room_id_str=room_id or "")
    if room_id:
        params["room_id"] = room_id
    return signed_http(ACCOUNT_ME_PATH, params, cookie, user_agent)


def im_fetch_request(room_id: str, collector_uid: str, cookie: str, user_agent: str = USER_AGENT) -> PreparedRequest:
    params = dict(
        _webcast_params(room_id, collector_uid, user_agent),
        resp_content_type="protobuf",
        fetch_rule=1,
        last_rtt=0,
        cursor="",
        internal_ext="",
    )
    return signed_http(IM_FETCH_PATH, params, cookie, user_agent)


def thousand_rank_request(
    web_rid: str, room_id: str, anchor_uid: str, cookie: str, user_agent: str = USER_AGENT
) -> PreparedRequest:
    params = dict(
        _live_params(),
        web_rid=web_rid,
        room_id_str=room_id,
        room_id=room_id,
        anchor_id=anchor_uid,
        webcast_sdk_version="2450",
        avatar_format="normal",
        seats_type=2,
    )
    return signed_http(RANK_THOUSAND_PATH, params, cookie, user_agent)


def audience34_rank_request(
    web_rid: str, room_id: str, anchor_uid: str, cookie: str, user_agent: str = USER_AGENT
) -> PreparedRequest:
    params = dict(
        _live_params(),
        web_rid=web_rid,
        room_id_str=room_id,
        room_id=room_id,
        anchor_id=anchor_uid,
        webcast_sdk_version="2450",
        avatar_format="normal",
        rank_type=34,
    )
    return signed_http(RANK_AUDIENCE_PATH, params, cookie, user_agent)


def audience30_rank_request(
    web_rid: str, room_id: str, anchor_uid: str, cookie: str, user_agent: str = USER_AGENT
) -> PreparedRequest:
    params = dict(
        _live_params(),
        web_rid=web_rid,
        room_id_str=room_id,
        room_id=room_id,
        anchor_id=anchor_uid,
        webcast_sdk_version="2450",
        avatar_format="normal",
        rank_type=30,
    )
    return signed_http(RANK_AUDIENCE_PATH, params, cookie, user_agent)


def linkmic_list_request(
    web_rid: str,
    room_id: str,
    anchor_uid: str,
    channel_id: str | None,
    cookie: str,
    user_agent: str = USER_AGENT,
) -> PreparedRequest:
    """中途进房 PK 冷启动单次补查（ADR 0037：仅走纯游客通道，绝不携带登录 Cookie）。"""
    params = dict(
        _live_params(),
        web_rid=web_rid,
        room_id=room_id,
        room_id_str=room_id,
        anchor_id=anchor_uid or "",
        webcast_sdk_version="2450",
    )
    if channel_id:
        params["channel_id"] = str(channel_id)
    return signed_http(PK_LINKMIC_LIST_PATH, params, cookie, user_agent)


def battle_ranklist_armies_request(
    web_rid: str,
    room_id: str,
    anchor_uid: str,
    sec_anchor_uid: str | None,
    channel_id: str | None,
    battle_id: str | None,
    cookie: str,
    user_agent: str = USER_AGENT,
) -> PreparedRequest:
    """PK 完整贡献榜（前 100 名与全员映射）：ADR 0037 仅走登录采集通道。"""
    params = dict(
        _live_params(),
        web_rid=web_rid,
        room_id=room_id,
        room_id_str=room_id,
        anchor_id=anchor_uid or "",
        sec_anchor_id=sec_anchor_uid or "",
        webcast_sdk_version="2450",
    )
    if channel_id:
        params["channel_id"] = str(channel_id)
    if battle_id:
        params["battle_id"] = str(battle_id)
    return signed_http(PK_RANKLIST_ARMIES_PATH, params, cookie, user_agent)


def generate_guest_uid() -> str:
    """生成纯游客直连 WS 所需的随机 19 位数字 user_unique_id。"""
    return str(random.randint(7_000_000_000_000_000_000, 7_999_999_999_999_999_999))


@lru_cache(maxsize=1)
def _load_signature_js() -> str:
    return WEBCAST_SIGNATURE_JS_PATH.read_text(encoding="utf-8")


_SIG_LOCK = threading.Lock()
_SIG_CTX_CACHE: dict[str, Any] = {}


def _reset_signature_context_for_test() -> None:
    with _SIG_LOCK:
        _SIG_CTX_CACHE.clear()


def _create_signature_context(user_agent: str):
    import quickjs

    js_code = _load_signature_js()
    ctx = quickjs.Context()
    ctx.set_memory_limit(32 * 1024 * 1024)
    ctx.set_time_limit(5)
    ctx.eval(
        "var global=globalThis;var console={log:function(){}};"
        "var _window,_document,_history,_screen,_location,window,document,navigator,history;"
        f"var _navigator={{userAgent:{json.dumps(user_agent)}}};\n{js_code}"
    )
    return ctx


def websocket_signature(room_id: str, collector_uid: str, *, user_agent: str = USER_AGENT) -> str:
    """在带 32 MiB 内存与 5 秒超时限制的复用 QuickJS 沙箱内生成 WebSocket X-Bogus 签名（T93）。"""
    raw = (
        "live_id=1,aid=6383,version_code=180800,webcast_sdk_version=1.0.14-beta.0,"
        f"room_id={room_id},sub_room_id=,sub_channel_id=,did_rule=3,"
        f"user_unique_id={collector_uid},device_platform=web,device_type=,ac=,identity=audience"
    )
    stub = hashlib.md5(raw.encode("utf-8")).hexdigest()
    expr = f"JSON.stringify(get_signature({json.dumps(stub)}))"
    with _SIG_LOCK:
        ctx = _SIG_CTX_CACHE.get(user_agent)
        if ctx is None:
            if len(_SIG_CTX_CACHE) >= 4:
                _SIG_CTX_CACHE.clear()
            ctx = _create_signature_context(user_agent)
            _SIG_CTX_CACHE[user_agent] = ctx
        try:
            ctx.set_memory_limit(32 * 1024 * 1024)
            ctx.set_time_limit(5)
            encoded = ctx.eval(expr)
        except Exception:
            # 上下文异常时丢弃并重建一次，防止单次 JS 故障污染后续签名。
            _SIG_CTX_CACHE.pop(user_agent, None)
            ctx = _create_signature_context(user_agent)
            _SIG_CTX_CACHE[user_agent] = ctx
            ctx.set_memory_limit(32 * 1024 * 1024)
            ctx.set_time_limit(5)
            encoded = ctx.eval(expr)
    try:
        result = json.loads(encoded)
    except (TypeError, json.JSONDecodeError) as exc:
        raise ProtocolError("WebSocket 签名运行返回无效 JSON") from exc
    sig = result.get("X-Bogus") if isinstance(result, dict) else None
    if not isinstance(sig, str) or not sig:
        raise ProtocolError("WebSocket 签名未返回 X-Bogus")
    return sig


def normalize_push_server(raw_url: str | None) -> str | None:
    """严格白名单校验抖音官方弹幕推送边缘节点，拒绝非官方域名、内嵌凭据、非常规端口与夹带查询串。"""
    if not isinstance(raw_url, str) or not raw_url:
        return None
    if any(ord(ch) <= 32 or ord(ch) >= 127 or ch in "\\?#" for ch in raw_url):
        return None
    try:
        parsed = urlsplit(raw_url)
    except ValueError:
        return None
    if parsed.scheme != "wss" or parsed.query or parsed.fragment:
        return None
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if ":" in parsed.netloc and port != 443:
        return None
    if port is not None and port != 443:
        return None
    host = (parsed.hostname or "").lower()
    labels = host.split(".")
    if len(labels) != 3 or labels[1] != "douyin" or labels[2] != "com":
        return None
    if not labels[0] or len(labels[0]) > 63 or not _WS_OFFICIAL_SUBDOMAIN_RE.fullmatch(labels[0]):
        return None
    if parsed.path not in ("/webcast/im/push/v2", _WS_PUSH_PATH):
        return None
    return f"wss://{host}{_WS_PUSH_PATH}"


def build_ws_push_candidates(
    *,
    mode: str,
    push_server: str | None = None,
    recent_url: str | None = None,
) -> tuple[str, ...]:
    """按登录／纯游客模式构造去重后的官方 WS 边缘回退序列（最多 3 个节点）。"""
    if mode == "auth":
        raw_nodes = (normalize_push_server(push_server), normalize_push_server(recent_url), WS_PUSH_URL)
    else:
        raw_nodes = (normalize_push_server(recent_url), WS_GUEST_PRIMARY_URL, WS_PUSH_URL)
    ordered_nodes: list[str] = []
    for node in raw_nodes:
        if node and node not in ordered_nodes:
            ordered_nodes.append(node)
    return tuple(ordered_nodes[:3])


def websocket_request(
    room_id: str,
    collector_uid: str,
    cursor: str,
    internal_ext: str,
    signature: str,
    cookie: str,
    user_agent: str = USER_AGENT,
    push_server: str | None = None,
) -> PreparedRequest:
    params = dict(
        _webcast_params(room_id, collector_uid, user_agent),
        webcast_sdk_version="1.0.14-beta.0",
        update_version_code="1.0.14-beta.0",
        compress="gzip",
        im_path=IM_FETCH_PATH,
        heartbeatDuration=0,
        cursor=cursor,
        internal_ext=internal_ext,
        signature=signature,
    )
    base_url = normalize_push_server(push_server) or WS_PUSH_URL
    return PreparedRequest(url=base_url + "?" + _serialize_query(params), headers=_headers(cookie, user_agent))


def parse_im_fetch_response(body: bytes, expected_room_id: str) -> tuple[str, str, list[Any], str | None]:
    """解析 /webcast/im/fetch/ Protobuf 响应，提取 cursor、internal_ext、初始消息与经白名单校验的边缘节点。"""
    from .parser import first_bytes, first_varint

    proto = load_webcast_proto()
    raw = gzip.decompress(body) if body.startswith(b"\x1f\x8b") else body
    response = proto.Response()
    response.ParseFromString(raw)
    rooms: set[str] = set()
    for msg in response.messages:
        msg_type = proto.get(str(msg.method).removeprefix("Webcast"))
        fields = getattr(getattr(msg_type, "DESCRIPTOR", None), "fields_by_name", {})
        if "common" not in fields or fields["common"].number != 1:
            continue
        common = first_bytes(bytes(msg.payload), 1)
        room_num = first_varint(common, 3) if common is not None else None
        if room_num:
            rooms.add(str(room_num))
    if rooms and rooms != {expected_room_id}:
        raise ProtocolError(f"初始化消息房间号不匹配：预期 {expected_room_id}，实际 {sorted(rooms)}")
    if not response.cursor or not response.internal_ext:
        raise ProtocolError("初始化响应缺少 cursor 或 internal_ext")
    push_server = normalize_push_server(str(getattr(response, "push_server", "") or ""))
    return str(response.cursor), str(response.internal_ext), list(response.messages), push_server


def build_ack_frame(log_id: int, internal_ext: str) -> bytes:
    proto = load_webcast_proto()
    ack = proto.PushFrame()
    ack.logId = log_id
    ack.payloadType = "ack"
    ack.payload = internal_ext.encode("utf-8")
    return ack.SerializeToString()


def build_heartbeat_frame(seq_id: int) -> bytes:
    proto = load_webcast_proto()
    ping = proto.PushFrame()
    ping.payloadType = "hb"
    ping.seqId = seq_id
    return ping.SerializeToString()


class _DisabledCookieJar(http.cookiejar.CookieJar):
    """彻底禁用自动 Cookie 持久化的空 CookieJar（T139）：阻断 Set-Cookie 写入与隐式携带。"""

    def extract_cookies(self, response: Any, request: Any) -> None:
        return None

    def set_cookie(self, cookie: Any) -> None:
        return None

    def add_cookie_header(self, request: Any) -> None:
        return None


class DefaultCompanionTransport:
    """生产默认异步传输实现：复用独立无 CookieJar 的 httpx.AsyncClient 连接池，WebSocket 使用 websockets。"""

    def __init__(self, *, http_transport: Any = None) -> None:
        self._http_transport = http_transport
        self._client: Any = None
        self._client_loop: asyncio.AbstractEventLoop | None = None

    async def _get_client(self):
        import httpx

        loop = asyncio.get_running_loop()
        if self._client is not None and not self._client.is_closed and self._client_loop is loop:
            return self._client
        old = self._client
        old_loop = self._client_loop
        self._client = None
        self._client_loop = None
        if old is not None and not old.is_closed and old_loop is loop:
            try:
                await old.aclose()
            except Exception:
                pass
        kwargs: dict[str, Any] = {
            "follow_redirects": False,
            "trust_env": False,
            "cookies": _DisabledCookieJar(),
        }
        if self._http_transport is not None:
            kwargs["transport"] = self._http_transport
        else:
            kwargs["verify"] = await shared_context()
        # 并发冷启动等待证书初始化后再次检查，避免重复创建并遗漏旧连接池。
        if self._client is not None and not self._client.is_closed and self._client_loop is loop:
            return self._client
        self._client = httpx.AsyncClient(**kwargs)
        self._client_loop = loop
        return self._client

    async def reset_http_pool(self) -> None:
        """关闭并摘除当前 HTTP 连接池，下次请求按需建立全新的底层 TCP/TLS 连接（T139）。"""
        client = self._client
        client_loop = self._client_loop
        self._client = None
        self._client_loop = None
        if client is not None and not client.is_closed:
            try:
                current_loop = asyncio.get_running_loop()
            except RuntimeError:
                current_loop = None
            if client_loop is None or client_loop is current_loop:
                await client.aclose()

    async def aclose(self) -> None:
        await self.reset_http_pool()

    async def http_get(self, request: PreparedRequest, *, timeout: float = 10.0) -> HttpResponse:
        client = await self._get_client()
        resp = await client.get(request.url, headers=request.headers, timeout=timeout)
        return HttpResponse(status=resp.status_code, headers=dict(resp.headers), body=resp.content)

    def fetch_guest_ttwid(self) -> str:
        """获取纯游客内存 ttwid（复用无状态匿名注册，不接触任何登录凭据）。"""
        from src.mvp.room_resolver import register_guest_ttwid

        return register_guest_ttwid()

    async def stream_enter(self, request: PreparedRequest, *, timeout: float) -> HttpResponse:
        """单次请求直接走传输层，不跟随跳转、不记录带签名的请求地址。"""
        import httpx
        async with httpx.AsyncHTTPTransport(verify=await shared_context(), trust_env=False) as transport:
            req = httpx.Request("GET", request.url, headers={**request.headers, "Accept-Encoding": "identity"},
                                extensions={"timeout": httpx.Timeout(timeout).as_dict()})
            resp = await transport.handle_async_request(req)
            try:
                body = await resp.aread() if resp.status_code == 200 else b""
                return HttpResponse(status=resp.status_code, headers=dict(resp.headers), body=body)
            finally:
                await resp.aclose()

    @asynccontextmanager
    async def ws_connect(self, request: PreparedRequest, *, timeout: float = 15.0) -> AsyncIterator[Any]:
        import websockets

        kwargs: dict[str, Any] = {
            "origin": LIVE_ORIGIN,
            "open_timeout": timeout,
            "close_timeout": 2,
            "ping_interval": None,
            "max_queue": 64,
            "max_size": None,
        }
        # T162：wss:// 建连与边缘节点回退复用全局共享 SSL 证书上下文；本地 ws:// 替身保持无 SSL。
        if urlsplit(request.url).scheme.lower() == "wss":
            kwargs["ssl"] = await shared_context()
        sig = inspect.signature(websockets.connect)
        if "additional_headers" in sig.parameters:
            kwargs["additional_headers"] = request.headers
        else:
            kwargs["extra_headers"] = request.headers
        async with websockets.connect(request.url, **kwargs) as ws:
            yield ws
