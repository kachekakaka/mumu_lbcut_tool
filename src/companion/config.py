"""场次伴随采集与自然下播合场静默等待配置（工作目录持久化）。"""

from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import tempfile
from src.temp_cleanup import discard_temp

CONFIG_FILENAME = "companion_config.json"


@dataclass(frozen=True)
class CompanionConfig:
    thousand_interval_sec: int = 60
    audience34_interval_sec: int = 120
    http_min_interval_sec: float = 1.5
    merge_grace_sec: int = 300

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
        return CompanionConfig(
            thousand_interval_sec=int(self.thousand_interval_sec),
            audience34_interval_sec=int(self.audience34_interval_sec),
            http_min_interval_sec=float(self.http_min_interval_sec),
            merge_grace_sec=int(self.merge_grace_sec),
        )

    def to_dict(self) -> dict:
        return asdict(self)


def config_path(data_dir: Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def load_companion_config(data_dir: Path) -> CompanionConfig:
    path = config_path(data_dir)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return CompanionConfig()
    except (OSError, ValueError):
        return CompanionConfig()
    if not isinstance(raw, dict):
        return CompanionConfig()
    defaults = CompanionConfig()
    try:
        cfg = CompanionConfig(
            thousand_interval_sec=raw.get("thousand_interval_sec", defaults.thousand_interval_sec),
            audience34_interval_sec=raw.get("audience34_interval_sec", defaults.audience34_interval_sec),
            http_min_interval_sec=raw.get("http_min_interval_sec", defaults.http_min_interval_sec),
            merge_grace_sec=raw.get("merge_grace_sec", defaults.merge_grace_sec),
        )
        return cfg.validate()
    except ValueError:
        return defaults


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
    return validated
