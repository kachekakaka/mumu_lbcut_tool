"""模拟器闲时自动关机策略与 720P/1080P 录制清晰度配置（工作目录 JSON 持久化）。"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
import json
import os
from pathlib import Path
import tempfile
import threading
from types import MappingProxyType
from typing import Mapping

from src.temp_cleanup import discard_temp

CONFIG_FILENAME = "emulator_config.json"
CAPTURE_QUALITY_PRESETS: dict[str, tuple[int, str]] = {
    "720p": (1280, "4M"),
    "1080p": (1920, "8M"),
}
DEFAULT_CAPTURE_QUALITY = "720p"
_CONFIG_LOCK = threading.RLock()
_CONFIG_CACHE_MAX = 64
_CONFIG_CACHE: dict[Path, tuple[tuple[int, int, int] | None, "EmulatorConfig"]] = {}


def _cache_put(path: Path, stamp: tuple[int, int, int] | None, cfg: "EmulatorConfig") -> None:
    if path in _CONFIG_CACHE:
        _CONFIG_CACHE.pop(path)
    elif len(_CONFIG_CACHE) >= _CONFIG_CACHE_MAX:
        _CONFIG_CACHE.pop(next(iter(_CONFIG_CACHE)))
    _CONFIG_CACHE[path] = (stamp, cfg)


def _validate_quality(value: object, *, allow_none: bool = False) -> str | None:
    if value is None and allow_none:
        return None
    if not isinstance(value, str) or value not in CAPTURE_QUALITY_PRESETS:
        raise ValueError("录制清晰度必须为 720p 或 1080p")
    return value


def _validate_hour(value: object, label: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 23:
        raise ValueError(f"{label}必须为 0～23 的整数小时")
    return value


def _validate_idle_minutes(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 5 <= value <= 1440:
        raise ValueError("连续空闲时长必须为 5～1440 的整数分钟")
    return value


@dataclass(frozen=True)
class EmulatorConfig:
    idle_shutdown_enabled: bool = True
    idle_shutdown_start_hour: int = 3
    idle_shutdown_end_hour: int = 7
    idle_shutdown_idle_minutes: int = 30
    default_capture_quality: str = DEFAULT_CAPTURE_QUALITY
    target_capture_quality: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))

    def validate(self) -> "EmulatorConfig":
        if not isinstance(self.idle_shutdown_enabled, bool):
            raise ValueError("闲时自动关机开关必须为布尔值")
        start = _validate_hour(self.idle_shutdown_start_hour, "闲时窗口开始小时")
        end = _validate_hour(self.idle_shutdown_end_hour, "闲时窗口结束小时")
        idle_min = _validate_idle_minutes(self.idle_shutdown_idle_minutes)
        default_q = _validate_quality(self.default_capture_quality)
        overrides: dict[str, str] = {}
        if isinstance(self.target_capture_quality, Mapping):
            for tid, qual in self.target_capture_quality.items():
                if isinstance(tid, str) and tid.strip():
                    validated = _validate_quality(qual)
                    assert validated is not None
                    overrides[tid] = validated
        elif self.target_capture_quality is not None:
            raise ValueError("主播清晰度覆盖必须为映射对象")
        assert default_q is not None
        return EmulatorConfig(
            idle_shutdown_enabled=self.idle_shutdown_enabled,
            idle_shutdown_start_hour=start,
            idle_shutdown_end_hour=end,
            idle_shutdown_idle_minutes=idle_min,
            default_capture_quality=default_q,
            target_capture_quality=MappingProxyType(overrides),
        )

    def to_storage_dict(self) -> dict:
        return {
            "idle_shutdown_enabled": self.idle_shutdown_enabled,
            "idle_shutdown_start_hour": self.idle_shutdown_start_hour,
            "idle_shutdown_end_hour": self.idle_shutdown_end_hour,
            "idle_shutdown_idle_minutes": self.idle_shutdown_idle_minutes,
            "default_capture_quality": self.default_capture_quality,
            "target_capture_quality": dict(self.target_capture_quality),
        }


def config_path(data_dir: Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def in_idle_shutdown_window(local_hour: int, start_hour: int, end_hour: int) -> bool:
    """判断本机小时是否位于闲时回收窗口内；起止相等表示全天允许，start > end 表示跨午夜。"""
    if start_hour == end_hour:
        return True
    if start_hour < end_hour:
        return start_hour <= local_hour < end_hour
    return local_hour >= start_hour or local_hour < end_hour


def resolve_capture_preset(config: EmulatorConfig, target_id: str | None = None) -> tuple[str, int, str]:
    """返回指定主播（或默认）的 (quality_key, max_size, bit_rate)。"""
    override = config.target_capture_quality.get(target_id) if target_id else None
    effective = override or config.default_capture_quality
    max_size, bit_rate = CAPTURE_QUALITY_PRESETS[effective]
    return effective, max_size, bit_rate


def capture_presets_payload() -> dict[str, dict[str, int | str]]:
    return {
        key: {"max_size": max_size, "bit_rate": bit_rate}
        for key, (max_size, bit_rate) in CAPTURE_QUALITY_PRESETS.items()
    }


def _stat_stamp(path: Path) -> tuple[tuple[int, int, int] | None, bool]:
    try:
        st = path.stat()
        return (st.st_ino, st.st_mtime_ns, st.st_size), False
    except FileNotFoundError:
        return None, False
    except OSError:
        return None, True


def load_emulator_config(data_dir: Path) -> EmulatorConfig:
    path = config_path(data_dir).resolve()
    defaults = EmulatorConfig()
    with _CONFIG_LOCK:
        stamp, transient_err = _stat_stamp(path)
        if not transient_err:
            cached = _CONFIG_CACHE.get(path)
            if cached is not None and cached[0] == stamp:
                return cached[1]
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
                raw_overrides = raw.get("target_capture_quality")
                clean_overrides: dict[str, str] = {}
                if isinstance(raw_overrides, dict):
                    for tid, qual in raw_overrides.items():
                        if isinstance(tid, str) and tid.strip() and isinstance(qual, str) and qual in CAPTURE_QUALITY_PRESETS:
                            clean_overrides[tid] = qual
                try:
                    result = EmulatorConfig(
                        idle_shutdown_enabled=raw.get("idle_shutdown_enabled", defaults.idle_shutdown_enabled),
                        idle_shutdown_start_hour=raw.get("idle_shutdown_start_hour", defaults.idle_shutdown_start_hour),
                        idle_shutdown_end_hour=raw.get("idle_shutdown_end_hour", defaults.idle_shutdown_end_hour),
                        idle_shutdown_idle_minutes=raw.get("idle_shutdown_idle_minutes", defaults.idle_shutdown_idle_minutes),
                        default_capture_quality=raw.get("default_capture_quality", defaults.default_capture_quality),
                        target_capture_quality=clean_overrides,
                    ).validate()
                except ValueError:
                    return defaults
        if not transient_err:
            _cache_put(path, stamp, result)
        return result


def _save_locked(data_dir: Path, config: EmulatorConfig) -> EmulatorConfig:
    validated = config.validate()
    target = config_path(data_dir).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=target.parent,
            prefix=f".{target.name}.",
            suffix=".tmp",
            delete=False,
        ) as fp:
            tmp_path = Path(fp.name)
            json.dump(validated.to_storage_dict(), fp, ensure_ascii=False, indent=2)
            fp.write("\n")
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp_path, target)
        tmp_path = None
    finally:
        if tmp_path is not None:
            discard_temp(tmp_path)
    stamp, transient_err = _stat_stamp(target)
    if not transient_err:
        _cache_put(target, stamp, validated)
    else:
        _CONFIG_CACHE.pop(target, None)
    return validated


def update_idle_shutdown(
    data_dir: Path,
    *,
    enabled: bool,
    start_hour: int,
    end_hour: int,
    idle_minutes: int,
) -> EmulatorConfig:
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        updated = replace(
            current,
            idle_shutdown_enabled=enabled,
            idle_shutdown_start_hour=start_hour,
            idle_shutdown_end_hour=end_hour,
            idle_shutdown_idle_minutes=idle_minutes,
        )
        return _save_locked(data_dir, updated)


def update_default_capture_quality(data_dir: Path, default_quality: str) -> EmulatorConfig:
    validated_q = _validate_quality(default_quality)
    assert validated_q is not None
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        return _save_locked(data_dir, replace(current, default_capture_quality=validated_q))


def set_target_capture_quality(data_dir: Path, target_id: str, quality: str | None) -> EmulatorConfig:
    if not isinstance(target_id, str) or not target_id.strip():
        raise ValueError("主播标识不能为空")
    validated_q = _validate_quality(quality, allow_none=True)
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        overrides = dict(current.target_capture_quality)
        if validated_q is None:
            overrides.pop(target_id, None)
        else:
            overrides[target_id] = validated_q
        return _save_locked(data_dir, replace(current, target_capture_quality=overrides))


def prune_target_capture_quality(data_dir: Path, target_id: str) -> EmulatorConfig:
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        if target_id not in current.target_capture_quality:
            return current
        overrides = dict(current.target_capture_quality)
        overrides.pop(target_id, None)
        return _save_locked(data_dir, replace(current, target_capture_quality=overrides))
