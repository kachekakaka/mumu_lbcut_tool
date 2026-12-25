"""本机网页采集凭据管理：支持粘贴 Cookie、导入或只读引用 douyin_live_lab YAML，经 /webcast/user/me/ 核验。"""

from __future__ import annotations

from contextlib import closing
from dataclasses import dataclass
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from src.temp_cleanup import discard_temp
import threading
import time
from typing import Any

import yaml

from .protocol import CompanionTransport, DefaultCompanionTransport, account_me_request

CREDENTIAL_FILENAME = "douyin_web_credential.yaml"


class CredentialError(ValueError):
    def __init__(self, code: str, message: str, status: int = 422, *, transient: bool = False):
        super().__init__(message)
        self.code = code
        self.status = status
        self.transient = bool(transient)


def _is_transient_io_error(exc: BaseException) -> bool:
    if isinstance(exc, PermissionError):
        return True
    if isinstance(exc, OSError):
        winerr = getattr(exc, "winerror", None)
        if winerr in (5, 32, 33):
            return True
        if exc.errno in (11, 13):
            return True
    return False


def _is_sqlite_busy_error(exc: sqlite3.Error) -> bool:
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


@dataclass(frozen=True)
class VerifiedAccount:
    collector_uid: str
    sec_user_id: str | None
    nickname: str | None


@dataclass(frozen=True)
class LoadedCredential:
    mode: str
    cookie: str
    state: str
    collector_uid: str | None
    sec_user_id: str | None
    nickname: str | None
    source_path: str | None
    verified_at: float | None
    last_error: str | None
    version: int


def sanitize_cookie(raw: str) -> str:
    if not isinstance(raw, str):
        raise CredentialError("invalid_cookie", "Cookie 必须是字符串")
    value = raw.strip()
    if value.lower().startswith("cookie:"):
        value = value[7:].strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        value = value[1:-1].strip()
    if not value:
        raise CredentialError("invalid_cookie", "Cookie 不能为空")
    if "\r" in value or "\n" in value:
        raise CredentialError("invalid_cookie", "Cookie 不能包含换行符")
    if "=" not in value:
        raise CredentialError("invalid_cookie", "Cookie 格式无效，缺少键值项")
    return value


def extract_cookie_from_yaml(path: Path | str) -> tuple[str, Path]:
    """只读读取 YAML 凭据文件（或 douyin_live_lab 自由版账号目录）中的有效 Cookie。"""
    source = Path(str(path).strip())
    if not str(path).strip():
        raise CredentialError("invalid_path", "请提供凭据 YAML 或账号目录路径")
    try:
        resolved = source.resolve(strict=True)
    except OSError as exc:
        if _is_transient_io_error(exc):
            raise CredentialError("transient_io", f"凭据路径暂被占用：{source.name}", status=503, transient=True) from exc
        raise CredentialError("path_not_found", f"找不到指定路径：{source}", status=422) from exc

    yaml_file: Path
    if resolved.is_dir():
        yaml_file = _resolve_from_account_directory(resolved)
    elif resolved.suffix.lower() in (".yaml", ".yml"):
        yaml_file = resolved
    elif resolved.name == "directory.sqlite3":
        yaml_file = _resolve_from_directory_db(resolved)
    else:
        raise CredentialError("invalid_path", "只支持 .yaml/.yml 凭据文件或 douyin_live_lab 账号目录")

    raw_text: str | None = None
    last_io_exc: Exception | None = None
    for delay in (0.02, 0.04, None):
        try:
            raw_text = yaml_file.read_text(encoding="utf-8-sig")
            last_io_exc = None
            break
        except OSError as exc:
            last_io_exc = exc
            if _is_transient_io_error(exc):
                if delay is not None:
                    time.sleep(delay)
                    continue
                raise CredentialError(
                    "transient_io",
                    f"外部凭据文件暂被占用：{yaml_file.name}",
                    status=503,
                    transient=True,
                ) from exc
            raise CredentialError("invalid_yaml", f"无法读取或解析凭据 YAML：{yaml_file.name}") from exc
        except UnicodeError as exc:
            raise CredentialError("invalid_yaml", f"无法读取或解析凭据 YAML：{yaml_file.name}") from exc
    if raw_text is None:
        raise CredentialError("invalid_yaml", f"无法读取或解析凭据 YAML：{yaml_file.name}") from last_io_exc

    try:
        root = yaml.safe_load(raw_text)
    except yaml.YAMLError as exc:
        raise CredentialError("invalid_yaml", f"无法读取或解析凭据 YAML：{yaml_file.name}") from exc

    matches: list[str] = []

    def _visit(node: Any) -> None:
        if isinstance(node, dict):
            for key, child in node.items():
                if str(key).lower() in ("cookie", "cookies", "cookie_header") and isinstance(child, str):
                    if child.strip():
                        matches.append(child.strip())
                elif isinstance(child, (dict, list)):
                    _visit(child)
        elif isinstance(node, list):
            for child in node:
                _visit(child)

    _visit(root)
    if len(matches) != 1:
        raise CredentialError("invalid_yaml", "凭据 YAML 必须恰好包含一个非空 cookie 字符串")
    return sanitize_cookie(matches[0]), yaml_file


def _resolve_from_account_directory(directory: Path) -> Path:
    db_candidates = [
        directory / "directory.sqlite3",
        directory / "private" / "accounts" / "directory.sqlite3",
    ]
    for db_path in db_candidates:
        if db_path.is_file():
            return _resolve_from_directory_db(db_path)
    yaml_files = sorted(
        (p for p in directory.glob("*.y*ml") if p.is_file() and p.suffix.lower() in (".yaml", ".yml")),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    if yaml_files:
        return yaml_files[0]
    raise CredentialError("path_not_found", f"目录下未找到可用的凭据 YAML 或账号目录库：{directory}")


def _resolve_from_directory_db(db_path: Path) -> Path:
    try:
        with closing(sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=3.0)) as conn:
            conn.execute("PRAGMA busy_timeout=3000")
            has_table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='credential'"
            ).fetchone()
            if not has_table:
                raise CredentialError("invalid_account_directory", "账号目录库缺少 credential 表")
            rows = conn.execute(
                """SELECT c.slot, c.number, c.version, c.path, c.state
                   FROM credential c
                   WHERE c.version = (
                       SELECT MAX(v.version) FROM credential v
                       WHERE v.slot = c.slot AND v.number = c.number
                   )
                     AND c.state NOT IN ('expired', 'wrong_account')
                   ORDER BY (c.slot != 'A') ASC, c.number ASC, c.version DESC"""
            ).fetchall()
    except sqlite3.Error as exc:
        if _is_sqlite_busy_error(exc):
            raise CredentialError(
                "transient_db_locked",
                f"外部账号目录库暂时忙锁：{db_path.name}",
                status=503,
                transient=True,
            ) from exc
        raise CredentialError("invalid_account_directory", f"只读打开账号目录库失败：{db_path.name}") from exc
    except OSError as exc:
        if _is_transient_io_error(exc):
            raise CredentialError(
                "transient_io",
                f"外部账号目录库暂被占用：{db_path.name}",
                status=503,
                transient=True,
            ) from exc
        raise CredentialError("invalid_account_directory", f"只读打开账号目录库失败：{db_path.name}") from exc

    for _, _, _, raw_path, _ in rows:
        candidate = Path(str(raw_path))
        if not candidate.is_absolute():
            candidate = (db_path.parent / candidate).resolve()
        if candidate.is_file():
            return candidate
    raise CredentialError("credential_unavailable", "账号目录中未找到有效且可读的凭据文件")


def _extract_id(user: dict[str, Any]) -> str:
    for key in ("id_str", "id", "uid"):
        val = user.get(key)
        if val is not None and not isinstance(val, bool):
            text = str(val).strip()
            if text:
                return text
    return ""


async def verify_cookie_live(
    cookie: str, transport: CompanionTransport | None = None, *, timeout: float = 10.0
) -> VerifiedAccount:
    """调用 /webcast/user/me/ 实时核验抖音网页 Cookie 登录状态。"""
    clean_cookie = sanitize_cookie(cookie)
    owns_transport = transport is None
    tx = DefaultCompanionTransport() if owns_transport else transport
    req = account_me_request(clean_cookie)
    try:
        try:
            resp = await tx.http_get(req, timeout=timeout)
        except Exception as exc:
            raise CredentialError("network_error", f"无法连接抖音账号核验接口：{type(exc).__name__}", status=409) from exc
    finally:
        if owns_transport:
            await tx.aclose()

    if resp.status in (401, 403):
        raise CredentialError("credential_invalid", "抖音网页凭据无效或已过期，请重新获取 Cookie", status=422)
    if resp.status == 429:
        raise CredentialError("rate_limited", "触发抖音请求限流（429），请稍后再试", status=409)
    if resp.status != 200:
        raise CredentialError("network_error", f"账号核验请求返回 HTTP {resp.status}", status=409)

    try:
        payload = json.loads(resp.body.decode("utf-8"))
    except (ValueError, UnicodeError) as exc:
        raise CredentialError("invalid_response", "账号核验接口返回无法解析的数据", status=409) from exc

    if not isinstance(payload, dict) or type(payload.get("status_code")) is not int:
        raise CredentialError("invalid_response", "账号核验接口返回结构异常", status=409)
    if payload["status_code"] != 0:
        raise CredentialError("credential_invalid", "抖音账号核验未通过（可能未登录或登录态失效）", status=422)

    data = payload.get("data")
    if not isinstance(data, dict):
        raise CredentialError("credential_invalid", "账号核验未返回登录账号信息", status=422)
    uid = _extract_id(data)
    if not uid or not uid.isascii() or not uid.isdigit() or uid in ("0", "111111"):
        raise CredentialError("credential_invalid", "当前 Cookie 属于游客态或登录已失效，未识别到账号 UID", status=422)
    sec_raw = data.get("sec_uid") or data.get("sec_user_id")
    sec_uid = str(sec_raw).strip() if isinstance(sec_raw, str) and sec_raw.strip() else None
    nick_raw = data.get("nickname")
    nickname = str(nick_raw).strip() if isinstance(nick_raw, str) and nick_raw.strip() else None
    return VerifiedAccount(collector_uid=uid, sec_user_id=sec_uid, nickname=nickname)


class CredentialStore:
    """工作目录下的单个当前生效网页采集凭据存储（绝不对外暴露 Cookie 明文）。"""

    def __init__(self, data_dir: Path):
        self.data_dir = Path(data_dir)
        self.path = self.data_dir / CREDENTIAL_FILENAME
        self._lock = threading.RLock()
        self.version = 0
        self._active_cache: tuple[Any, LoadedCredential] | None = None

    def _check(self, expected):
        if expected is not None and expected != self.version:
            raise CredentialError("credential_changed", "采集凭据已更换，请重新核验", 409)

    def _read_raw_checked(self) -> tuple[dict[str, Any] | None, bool]:
        """返回 (数据, 是否瞬时 IO 失败)；瞬时失败不得写入状态缓存。"""
        try:
            text = self.path.read_text(encoding="utf-8-sig")
        except FileNotFoundError:
            return None, False
        except UnicodeError:
            return None, False
        except OSError:
            return None, True
        try:
            data = yaml.safe_load(text)
        except yaml.YAMLError:
            return None, False
        return (data if isinstance(data, dict) else None), False

    def _read_raw(self) -> dict[str, Any] | None:
        data, _ = self._read_raw_checked()
        return data

    def _invalidate_status_cache(self, *, clear_memory_invalid: bool = True) -> None:
        self._active_cache = None
        resolved = self.path.resolve()
        with self._STATUS_CACHE_LOCK:
            self._STATUS_CACHE.pop(resolved, None)
            if clear_memory_invalid:
                self._MEMORY_INVALID.pop(resolved, None)

    def _active_memory_invalid(
        self,
        resolved: Path,
        main_stamp: tuple[int, int, int] | None,
        source_path: str | None,
    ) -> str | None:
        with self._STATUS_CACHE_LOCK:
            mem = self._MEMORY_INVALID.get(resolved)
        if mem is None:
            return None
        mem_main, mem_yaml, mem_ext, mem_err = mem
        if main_stamp != mem_main:
            with self._STATUS_CACHE_LOCK:
                if self._MEMORY_INVALID.get(resolved) is mem:
                    self._MEMORY_INVALID.pop(resolved, None)
            return None
        if source_path:
            cur_ext = self._external_stamps(source_path, mem_yaml)
            if cur_ext != mem_ext:
                with self._STATUS_CACHE_LOCK:
                    if self._MEMORY_INVALID.get(resolved) is mem:
                        self._MEMORY_INVALID.pop(resolved, None)
                return None
        return mem_err

    @staticmethod
    def _path_stamp(path: Path) -> tuple[int, int, int] | None:
        try:
            st = path.stat()
            return (st.st_ino, st.st_mtime_ns, st.st_size)
        except OSError:
            return None

    def _external_stamps(self, source_path: str | None, yaml_file: Path | None) -> tuple[Any, ...]:
        if not source_path:
            return ()
        src = Path(source_path)
        stamps: list[Any] = [self._path_stamp(src)]
        if yaml_file is not None:
            stamps.append((str(yaml_file), self._path_stamp(yaml_file)))
        if src.is_dir():
            for rel in ("directory.sqlite3", "private/accounts/directory.sqlite3"):
                cand = src / rel
                if cand.is_file():
                    stamps.append((rel, self._path_stamp(cand)))
        return tuple(stamps)

    def _write_raw(self, payload: dict[str, Any]) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        encoded = yaml.safe_dump(payload, allow_unicode=True, sort_keys=False).encode("utf-8")
        fd, tmp_name = tempfile.mkstemp(dir=self.data_dir, prefix=".douyin_web_cred-", suffix=".tmp")
        tmp_path = Path(tmp_name)
        try:
            try:
                os.chmod(tmp_path, 0o600)
            except OSError:
                pass
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(tmp_path, self.path)
            self._invalidate_status_cache()
            try:
                os.chmod(self.path, 0o600)
            except OSError:
                pass
        finally:
            discard_temp(tmp_path)

    _STATUS_CACHE: dict[Path, tuple[tuple[int, int, int] | None, dict[str, Any]]] = {}
    _MEMORY_INVALID: dict[Path, tuple[tuple[int, int, int] | None, Path | None, tuple[Any, ...], str]] = {}
    _STATUS_CACHE_LOCK = threading.Lock()

    def _apply_memory_invalid(
        self,
        resolved: Path,
        stamp: tuple[int, int, int] | None,
        status: dict[str, Any],
    ) -> dict[str, Any]:
        if status.get("state") == "valid":
            mem_err = self._active_memory_invalid(resolved, stamp, status.get("source_path"))
            if mem_err is not None:
                return {**status, "state": "invalid", "last_error": mem_err}
        return status

    def public_status(self) -> dict[str, Any]:
        """脱敏状态摘要，绝不返回 Cookie 原文；按文件印记缓存免重复读盘。"""
        resolved = self.path.resolve()
        transient_stat_err = False
        try:
            st = resolved.stat()
            stamp: tuple[int, int, int] | None = (st.st_ino, st.st_mtime_ns, st.st_size)
        except FileNotFoundError:
            stamp = None
        except OSError:
            stamp = None
            transient_stat_err = True
        if not transient_stat_err:
            cached_hit: dict[str, Any] | None = None
            with self._STATUS_CACHE_LOCK:
                cached = self._STATUS_CACHE.get(resolved)
                if cached is not None and cached[0] == stamp:
                    cached_hit = dict(cached[1])
            if cached_hit is not None:
                return self._apply_memory_invalid(resolved, stamp, cached_hit)
        raw, transient_read_err = self._read_raw_checked()
        if transient_read_err or (transient_stat_err and not raw):
            fallback_hit: tuple[tuple[int, int, int] | None, dict[str, Any]] | None = None
            with self._STATUS_CACHE_LOCK:
                cached = self._STATUS_CACHE.get(resolved)
                if cached is not None:
                    fallback_hit = (cached[0], dict(cached[1]))
            if fallback_hit is not None:
                return self._apply_memory_invalid(resolved, fallback_hit[0], fallback_hit[1])
        if not raw:
            status = {
                "mode": None,
                "state": "unconfigured",
                "collector_uid": None,
                "nickname": None,
                "source_path": None,
                "verified_at": None,
                "last_error": None,
            }
        else:
            state = raw.get("state")
            if state not in ("valid", "invalid"):
                state = "invalid"
            status = {
                "mode": raw.get("mode"),
                "state": state,
                "collector_uid": raw.get("collector_uid"),
                "nickname": raw.get("nickname"),
                "source_path": raw.get("source_path"),
                "verified_at": raw.get("verified_at"),
                "last_error": raw.get("last_error"),
            }
        if not transient_stat_err and not transient_read_err:
            with self._STATUS_CACHE_LOCK:
                if len(self._STATUS_CACHE) > 64:
                    self._STATUS_CACHE.clear()
                self._STATUS_CACHE[resolved] = (stamp, dict(status))
        return self._apply_memory_invalid(resolved, stamp, status)

    def load_active(self) -> LoadedCredential | None:
        with self._lock:
            return self._load_active()

    def _load_active(self) -> LoadedCredential | None:
        resolved = self.path.resolve()
        main_stamp = self._path_stamp(self.path)
        prev_cache = self._active_cache
        if main_stamp is not None and prev_cache is not None:
            cached_key, cached_cred = prev_cache
            c_ver, c_main, c_src, c_yaml, c_ext = cached_key
            if (
                c_ver == self.version
                and c_main == main_stamp
                and self._active_memory_invalid(resolved, main_stamp, c_src) is None
            ):
                if cached_cred.mode != "external_yaml":
                    return cached_cred
                if self._external_stamps(c_src, c_yaml) == c_ext:
                    return cached_cred
        raw, transient_read_err = self._read_raw_checked()
        if transient_read_err:
            if prev_cache is not None and prev_cache[0][0] == self.version:
                return prev_cache[1]
            raise CredentialError("transient_io", "本机凭据文件暂被占用", status=503, transient=True)
        if not raw:
            self._active_cache = None
            return None
        mode = str(raw.get("mode") or "")
        source_path = raw.get("source_path")
        state = raw.get("state") if raw.get("state") in ("valid", "invalid") else "invalid"
        last_error = raw.get("last_error")
        if state == "valid":
            mem_err = self._active_memory_invalid(resolved, main_stamp, source_path)
            if mem_err is not None:
                state = "invalid"
                last_error = mem_err
        cookie = ""
        resolved_yaml: Path | None = None
        if mode == "external_yaml":
            if not source_path:
                last_error = "外部凭据路径缺失"
                self.mark_invalid(last_error)
                state = "invalid"
            else:
                try:
                    cookie, resolved_yaml = extract_cookie_from_yaml(source_path)
                except CredentialError as exc:
                    if exc.transient:
                        # 瞬时文件锁／SQLITE_BUSY：严禁持久化覆写本机 invalid，优先复用同路径内存缓存。
                        if (
                            prev_cache is not None
                            and prev_cache[1].mode == "external_yaml"
                            and prev_cache[1].state == "valid"
                            and prev_cache[1].source_path == source_path
                        ):
                            return prev_cache[1]
                        raise
                    last_error = str(exc)
                    self.mark_invalid(last_error)
                    state = "invalid"
        else:
            cookie_val = raw.get("cookie")
            if isinstance(cookie_val, str) and cookie_val.strip():
                cookie = cookie_val.strip()
            else:
                last_error = "凭据文件缺少有效 Cookie"
                self.mark_invalid(last_error)
                state = "invalid"
        cred = LoadedCredential(
            mode=mode,
            cookie=cookie,
            state=state,
            collector_uid=raw.get("collector_uid"),
            sec_user_id=raw.get("sec_user_id"),
            nickname=raw.get("nickname"),
            source_path=source_path,
            verified_at=raw.get("verified_at"),
            last_error=last_error,
            version=self.version,
        )
        if cred.state == "valid" and main_stamp is not None:
            ext_stamps = self._external_stamps(source_path, resolved_yaml) if mode == "external_yaml" else ()
            self._active_cache = ((self.version, main_stamp, source_path, resolved_yaml, ext_stamps), cred)
        else:
            self._active_cache = None
        return cred

    def save_verified(
        self,
        *,
        mode: str,
        cookie: str | None,
        source_path: str | None,
        account: VerifiedAccount,
        verified_at: float | None = None,
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        if mode not in ("inline", "import_yaml", "external_yaml"):
            raise CredentialError("invalid_mode", "不支持的凭据来源模式")
        payload: dict[str, Any] = {
            "version": 1,
            "mode": mode,
            "state": "valid",
            "collector_uid": account.collector_uid,
            "sec_user_id": account.sec_user_id,
            "nickname": account.nickname,
            "source_path": str(source_path) if source_path else None,
            "verified_at": time.time() if verified_at is None else verified_at,
            "last_error": None,
        }
        if mode != "external_yaml":
            payload["cookie"] = sanitize_cookie(cookie or "")
        with self._lock:
            self._check(expected_version)
            self._write_raw(payload)
            self.version += 1
            return self.public_status()

    def mark_invalid(self, error_message: str, *, expected_version=None, persist: bool = True) -> dict[str, Any]:
        with self._lock:
            self._check(expected_version)
            raw = self._read_raw()
            if not persist:
                if raw:
                    resolved = self.path.resolve()
                    main_stamp = self._path_stamp(self.path)
                    source_path = raw.get("source_path")
                    yaml_file: Path | None = None
                    if self._active_cache is not None and self._active_cache[0][2] == source_path:
                        yaml_file = self._active_cache[0][3]
                    ext_stamps = self._external_stamps(source_path, yaml_file) if source_path else ()
                    entry = (main_stamp, yaml_file, ext_stamps, error_message)
                    with self._STATUS_CACHE_LOCK:
                        prev = self._MEMORY_INVALID.get(resolved)
                        if prev != entry:
                            if len(self._MEMORY_INVALID) > 64:
                                self._MEMORY_INVALID.clear()
                            self._MEMORY_INVALID[resolved] = entry
                            self._active_cache = None
                            self.version += 1
                return self.public_status()
            if raw and (raw.get("state") != "invalid" or raw.get("last_error") != error_message):
                self._write_raw({**raw, "state": "invalid", "last_error": error_message})
                self.version += 1
            return self.public_status()

    def clear(self, *, expected_version=None) -> dict[str, Any]:
        with self._lock:
            self._check(expected_version)
            self.path.unlink(missing_ok=True)
            self._invalidate_status_cache()
            self.version += 1
            return self.public_status()
