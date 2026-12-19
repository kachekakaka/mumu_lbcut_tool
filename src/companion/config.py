"""场次伴随采集与自然下播合场静默等待配置（工作目录持久化）。"""

from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import tempfile
import threading
from src.temp_cleanup import discard_temp

CONFIG_FILENAME = "companion_config.json"
_CONFIG_CACHE_LOCK = threading.Lock()
_CONFIG_CACHE: dict[Path, tuple[tuple[int, int, int] | None, "CompanionConfig"]] = {}


@dataclass(frozen=True)
class CompanionConfig:
    thousand_interval_sec: int = 60
    audience34_interval_sec: int = 120
    http_min_interval_sec: float = 1.5
    merge_grace_sec: int = 300
    save_raw_archive: bool = True

    def validate(self) -> "CompanionConfig":
        if isinstance(self.thousand_interval_sec, bool) or not isinstance(self.thousand_interval_sec, int):
            raise ValueError("千钻排行拉取周期必须为整数秒")
        if not 15 <= self.thousand_interval_sec <= 3600:
            raise ValueError("千钻排行拉取周期需在 15～3600 秒之间")
        if isinstance(self.audience34_interval_sec, bool) or not isinstance(self.audience34_interval_sec, int):
            raise ValueError("34 榜单拉取周期必须为整数秒")
        if not 30 <= self.audience34_interval_sec <= 3600:
            raise ValueError("34 榜单拉取周期需在 30～3600 秒之间")
        if isinstance(self.http_min_interval_sec, bool) or not isinstance(self.http_min_interval_sec, (int, float)):
            raise ValueError("单账号请求最小间隔必须为数值")
        if not math.isfinite(self.http_min_interval_sec) or not 0.5 <= float(self.http_min_interval_sec) <= 60.0:
            raise ValueError("单账号请求最小间隔需在 0.5～60 秒之间")
        if isinstance(self.merge_grace_sec, bool) or not isinstance(self.merge_grace_sec, int):
            raise ValueError("自然下播合场静默等待期必须为整数秒")
        if not 0 <= self.merge_grace_sec <= 3600:
            raise ValueError("自然下播合场静默等待期需在 0～3600 秒之间")
        if not isinstance(self.save_raw_archive, bool):
            raise ValueError("原始报文留存开关必须为布尔值")
        return CompanionConfig(
            thousand_interval_sec=int(self.thousand_interval_sec),
            audience34_interval_sec=int(self.audience34_interval_sec),
            http_min_interval_sec=float(self.http_min_interval_sec),
            merge_grace_sec=int(self.merge_grace_sec),
            save_raw_archive=bool(self.save_raw_archive),
        )

    def to_dict(self) -> dict:
        return asdict(self)


def config_path(data_dir: Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def load_companion_config(data_dir: Path) -> CompanionConfig:
    path = config_path(data_dir).resolve()
    transient_err = False
    try:
        st = path.stat()
        stamp: tuple[int, int, int] | None = (st.st_ino, st.st_mtime_ns, st.st_size)
    except FileNotFoundError:
        stamp = None
    except OSError:
        stamp = None
        transient_err = True
    if not transient_err:
        with _CONFIG_CACHE_LOCK:
            cached = _CONFIG_CACHE.get(path)
            if cached is not None and cached[0] == stamp:
                return cached[1]
    defaults = CompanionConfig()
    if stamp is None:
        result = defaults
    else:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return defaults
        if not isinstance(raw, dict):
            result = defaults
        else:
            try:
                cfg = CompanionConfig(
                    thousand_interval_sec=raw.get("thousand_interval_sec", defaults.thousand_interval_sec),
                    audience34_interval_sec=raw.get("audience34_interval_sec", defaults.audience34_interval_sec),
                    http_min_interval_sec=raw.get("http_min_interval_sec", defaults.http_min_interval_sec),
                    merge_grace_sec=raw.get("merge_grace_sec", defaults.merge_grace_sec),
                    save_raw_archive=raw.get("save_raw_archive", defaults.save_raw_archive),
                )
                result = cfg.validate()
            except ValueError:
                result = defaults
    if not transient_err:
        with _CONFIG_CACHE_LOCK:
            if len(_CONFIG_CACHE) > 64:
                _CONFIG_CACHE.clear()
            _CONFIG_CACHE[path] = (stamp, result)
    return result


def save_companion_config(data_dir: Path, config: CompanionConfig) -> CompanionConfig:
    validated = config.validate()
    target = config_path(data_dir)
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(validated.to_dict(), ensure_ascii=False, indent=2) + "\n"
    fd, tmp_name = tempfile.mkstemp(dir=target.parent, prefix=".companion_config-", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, target)
    finally:
        discard_temp(tmp_path)
    resolved = target.resolve()
    try:
        st = resolved.stat()
        stamp: tuple[int, int, int] | None = (st.st_ino, st.st_mtime_ns, st.st_size)
    except OSError:
        stamp = None
    with _CONFIG_CACHE_LOCK:
        if stamp is None:
            _CONFIG_CACHE.pop(resolved, None)
        else:
            _CONFIG_CACHE[resolved] = (stamp, validated)
    return validated
