"""上传平台的 HTTP 契约。部署标识须随原数据库保留。"""

import asyncio
import json
import re
from uuid import UUID

import httpx
from pydantic import BaseModel, ConfigDict

from src.companion.http_context import shared_context


ORIGIN = "http://127.0.0.1:8765"
API = "/api/v1"
REQUEST_TIMEOUT = 15
CONNECT_TIMEOUT = 5
SUBMIT_TIMEOUT = 60
PREVIEW_TIMEOUT = 20
PREVIEW_TOTAL_TIMEOUT = 120
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
DEPLOYMENT_HEADER = "X-Upload-Platform-Deployment"
DEFINITE_REJECTIONS = {
    "invalid_request", "invalid_manifest", "invalid_path", "invalid_metadata",
    "invalid_account", "duplicate_target", "unsupported_option", "engine_not_configured",
    "engine_incompatible", "work_id_mismatch", "no_targets", "b18_not_permitted",
    "version_conflict", "preview_expired",
}
MESSAGES = {
    "submission_not_found": "暂未查到原请求的受理回执",
    "version_conflict": "作品 YAML 已变化，请重新预览",
    "preview_expired": "平台预览已失效，请重新预览",
    "invalid_path": "上传平台拒绝了配置或录像目录",
    "invalid_manifest": "上传平台拒绝了作品 YAML",
    "invalid_metadata": "上传平台拒绝了投稿字段，请检查分区、标题和标签",
    "invalid_account": "投稿账号不可用或 MID 已变化",
    "unsupported_option": "当前平台部署不支持所选投稿参数或可见范围",
    "engine_not_configured": "上传平台尚未配置投稿引擎",
}


class BridgeError(Exception):
    def __init__(self, code, message, status=409):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


class DTO(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


def protocol():
    return BridgeError("protocol", "上传平台回执无法核对", 502)


def identifier(value):
    try:
        if str(UUID(value)) == value:
            return value
    except (ValueError, AttributeError, TypeError):
        pass
    raise protocol()


def platform_error(data, status):
    code = data.get("code")
    code = code.lower() if isinstance(code, str) and re.fullmatch(r"[a-zA-Z0-9_]{1,64}", code) else "platform_error"
    return BridgeError(code, MESSAGES.get(code, "上传平台未完成本次请求"), status)


async def read_preview(response, deadline, cutoff):
    """按完整行续期。收到终行后等正常 EOF，不能把半行或重复结果当作可确认的预览。"""
    pending = bytearray()
    final = None
    clock = asyncio.get_running_loop().time
    async for chunk in response.aiter_bytes():
        start = 0
        while start < len(chunk):
            # 已缓冲响应可能连续返回数据而不让出事件循环。
            if clock() >= deadline.when():
                raise httpx.ReadTimeout("预览超时")
            if final is not None:
                raise protocol()
            end = chunk.find(b"\n", start)
            stop = len(chunk) if end < 0 else end
            if len(pending) + stop - start > MAX_RESPONSE_BYTES:
                raise protocol()
            pending.extend(chunk[start:stop])
            if end < 0:
                break
            line = json.loads(pending.decode("utf-8"))
            pending.clear()
            start = end + 1
            if not isinstance(line, dict):
                raise protocol()
            kind = line.get("type")
            if kind == "progress":
                if (line.get("phase") not in ("scan", "manifest", "files", "directories", "finalize")
                        or any(type(line[k]) is not int or line[k] < 0
                               for k in ("found", "done", "total") if k in line)):
                    raise protocol()
                deadline.reschedule(min(cutoff, clock() + PREVIEW_TIMEOUT))
            elif kind in ("result", "error"):
                final = line
            else:
                raise protocol()
    if pending or final is None:
        raise protocol()
    if final["type"] == "error":
        status, error = final.get("status"), final.get("error")
        if (type(status) is not int or not 400 <= status < 600 or not isinstance(error, dict)
                or not all(isinstance(error.get(k), str) for k in ("code","message","request_id"))
                or not isinstance(error.get("details"), dict)):
            raise protocol()
        raise platform_error(error, status)
    data = final.get("data")
    if (not isinstance(data, dict) or not isinstance(data.get("manifest"), dict)
            or not all(isinstance(data.get(k), str) and data[k] for k in
                       ("preview_id", "work_id", "config_version", "expires_at"))
            or not isinstance(data.get("warnings"), list) or not all(isinstance(w, str) for w in data["warnings"])):
        raise protocol()
    return data


class UploadPlatform:
    def __init__(self, *, transport=None):
        self.transport = transport
        self._client = None
        self._client_loop = None
        self._client_transport = None

    async def _get_client(self):
        loop = asyncio.get_running_loop()
        client = self._client
        if (client is not None and not client.is_closed
                and self._client_loop is loop and self._client_transport is self.transport):
            return client
        if client is not None and not client.is_closed and self._client_loop is loop:
            self._client = self._client_loop = self._client_transport = None
            await client.aclose()
        transport = self.transport
        verify = True if transport is not None else await shared_context()
        existing = self._client
        if (existing is not None and not existing.is_closed
                and self._client_loop is loop and self._client_transport is transport):
            return existing
        created = httpx.AsyncClient(
            transport=transport, trust_env=False, follow_redirects=False,
            verify=verify, timeout=httpx.Timeout(REQUEST_TIMEOUT, connect=CONNECT_TIMEOUT),
        )
        self._client = created
        self._client_loop = loop
        self._client_transport = transport
        return created

    async def aclose(self):
        client = self._client
        loop = self._client_loop
        self._client = self._client_loop = self._client_transport = None
        if client is not None and not client.is_closed:
            if loop is None or loop is asyncio.get_running_loop():
                await client.aclose()

    async def request(self, path, *, body=None, key=None, deployment=None, html=False, preview=False, baidu=False):
        headers = {"Accept-Encoding": "identity"}
        if path.startswith(API) and not path.startswith(API + "/submissions"):
            headers["X-Upload-Platform-Client"] = "cli-v1"
        if key:
            headers["Idempotency-Key"] = key
        if deployment:
            headers[DEPLOYMENT_HEADER] = deployment
        limit = PREVIEW_TIMEOUT if preview else REQUEST_TIMEOUT
        if body is not None and path == API + "/submissions":
            limit = SUBMIT_TIMEOUT
        clock = asyncio.get_running_loop().time
        cutoff = clock() + PREVIEW_TOTAL_TIMEOUT
        deadline = asyncio.timeout(limit)
        # 进入客户端后才开始请求。等待共享证书初始化时超时仍按平台不可用处理。
        client = None
        streaming = False
        try:
            async with deadline:
                client = await self._get_client()
                if preview:
                    deadline.reschedule(min(cutoff, clock() + PREVIEW_TIMEOUT))
                async with client.stream(
                    "GET" if body is None else "POST", ORIGIN + path,
                    json=body, headers=headers,
                    timeout=httpx.Timeout(REQUEST_TIMEOUT, connect=CONNECT_TIMEOUT, read=limit),
                ) as response:
                    mime = response.headers.get("content-type", "").split(";")[0].strip().lower()
                    if html:
                        if response.status_code != 200 or mime != "text/html":
                            raise BridgeError("panel_unavailable", "上传平台页面暂不可用", 503)
                        return None
                    reported = response.headers.get_list(DEPLOYMENT_HEADER)
                    if deployment and reported != [deployment]:
                        raise BridgeError("binding", "上传平台部署已切换，请核对原单")
                    if response.headers.get("content-encoding", "identity") != "identity":
                        raise protocol()
                    if preview and response.status_code == 200:
                        if mime != "application/x-ndjson" or not deployment:
                            raise protocol()
                        streaming = True
                        return await read_preview(response, deadline, cutoff)
                    if mime != "application/json" or (preview and response.status_code < 400):
                        raise protocol()
                    raw = bytearray()
                    async for chunk in response.aiter_bytes():
                        raw.extend(chunk)
                        if len(raw) > MAX_RESPONSE_BYTES:
                            raise protocol()
                    data = json.loads(raw)
                    if not isinstance(data, dict):
                        raise protocol()
                    if response.status_code not in (200, 201):
                        raise platform_error(data, response.status_code)
                    return data
        except (httpx.HTTPError, OSError) as exc:
            if preview and client is not None and (
                isinstance(exc, httpx.ReadTimeout) or (isinstance(exc, TimeoutError) and deadline.expired())
            ):
                raise BridgeError("preview_timeout", "等待预览超时，本次未提交上传。请稍后重新预览。", 504) from None
            if streaming:
                raise protocol() from None
            raise BridgeError("platform_offline", "无法连接录制机上的上传平台", 503) from None
        except (ValueError, RecursionError):
            raise protocol() from None

    async def binding(self, expected=None, *, baidu=False):
        data = await self.request(API + "/system/health", **(
            {"deployment": expected, "baidu": True} if baidu else {}))
        deployment = data.get("deployment_id")
        if not isinstance(deployment, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", deployment):
            raise BridgeError("binding", "上传平台未提供可核对的部署标识", 503)
        if expected is not None and expected != deployment:
            raise BridgeError("binding", "请连接这笔安排的原上传平台部署")
        if data.get("api") != "ready" or data.get("database") != "ready":
            raise BridgeError("platform_offline", "上传平台尚未就绪", 503)
        return deployment

    async def bound_request(self, deployment, path, **kwargs):
        return await self.request(API + path, deployment=deployment, **kwargs)

    async def accounts(self, deployment):
        data = await self.bound_request(deployment, "/accounts?view=summary")
        items = data.get("items")
        if not isinstance(items, list) or any(not isinstance(a, dict) for a in items):
            raise protocol()
        return [
            {k: a[k] for k in ("id", "remote_user_id", "display_name")}
            for a in items if a.get("platform") == "bilibili" and a.get("enabled") is True
            and a.get("availability") == "ready" and isinstance(a.get("id"), str)
            and isinstance(a.get("display_name"), str) and isinstance(a.get("remote_user_id"), str)
            and re.fullmatch(r"[1-9][0-9]{0,31}", a["remote_user_id"])
        ]

    async def check_account(self, deployment, expected):
        for account in await self.accounts(deployment):
            if (account["id"], account["remote_user_id"]) == (expected["id"], expected["remote_user_id"]):
                return account
        raise BridgeError("invalid_account", MESSAGES["invalid_account"])

    async def preview(self, deployment, paths):
        return await self.bound_request(deployment, "/submissions/preview?progress=1", body=paths, preview=True)

    async def submit(self, row):
        return await self.bound_request(row["deployment"], "/submissions",
                                        body=json.loads(row["request"]), key=row["request_key"])

    async def result(self, row):
        try:
            return await self.bound_request(row["deployment"], "/submissions/result", key=row["request_key"])
        except BridgeError as exc:
            if exc.status == 404 and exc.code == "submission_not_found":
                return None
            raise

    async def task(self, deployment, task_id):
        return await self.bound_request(deployment, f"/tasks/{identifier(task_id)}")

    async def panel(self, route):
        await self.request("/embed/" + route, html=True)
