"""模拟器闲时自动关机策略与录制分辨率／码率／帧率配置（工作目录 JSON 持久化）。"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import tempfile
import threading
from types import MappingProxyType
from typing import Any, Mapping

from src.temp_cleanup import discard_temp

CONFIG_FILENAME = "emulator_config.json"
CAPTURE_RESOLUTION_PRESETS: dict[str, int] = {
    "720p": 1280,
    "1080p": 1920,
}
DEFAULT_CAPTURE_RESOLUTION = "720p"

CAPTURE_BITRATE_PRESETS: tuple[str, ...] = ("2M", "3M", "4M", "6M", "8M")
DEFAULT_CAPTURE_BITRATE = "2M"
MIN_CAPTURE_BITRATE_KBPS = 500
MAX_CAPTURE_BITRATE_KBPS = 20000
_BITRATE_RE = re.compile(r"^(?P<num>\d+(?:\.\d+)?)\s*(?P<unit>[KkMm])$")

CAPTURE_FPS_PRESETS: tuple[int, ...] = (30, 60)
DEFAULT_CAPTURE_FPS = 30
MIN_CAPTURE_FPS = 15
MAX_CAPTURE_FPS = 60

_UNSET: Any = object()
_CONFIG_LOCK = threading.RLock()
_CONFIG_CACHE_MAX = 64
_CONFIG_CACHE: dict[Path, tuple[tuple[int, int, int] | None, "EmulatorConfig"]] = {}


def _cache_put(path: Path, stamp: tuple[int, int, int] | None, cfg: "EmulatorConfig") -> None:
    if path in _CONFIG_CACHE:
        _CONFIG_CACHE.pop(path)
    elif len(_CONFIG_CACHE) >= _CONFIG_CACHE_MAX:
        _CONFIG_CACHE.pop(next(iter(_CONFIG_CACHE)))
    _CONFIG_CACHE[path] = (stamp, cfg)


def validate_capture_resolution(value: object, *, allow_none: bool = False) -> str | None:
    if value is None and allow_none:
        return None
    if not isinstance(value, str) or value not in CAPTURE_RESOLUTION_PRESETS:
        raise ValueError("录制分辨率必须为 720p 或 1080p")
    return value


def normalize_capture_bitrate(value: object, *, allow_none: bool = False) -> str | None:
    """校验并规范化录制码率，支持 2M、2.5M、1500K 等格式（范围 500K～20M），输出 scrcpy 兼容的整数 K/M 字符串。"""
    if value is None and allow_none:
        return None
    if not isinstance(value, str):
        raise ValueError("录制码率格式须如 2M、2.5M 或 1500K（范围 500K～20M）")
    cleaned = value.strip()
    match = _BITRATE_RE.fullmatch(cleaned)
    if not match:
        raise ValueError("录制码率格式须如 2M、2.5M 或 1500K（范围 500K～20M）")
    try:
        num = Decimal(match.group("num"))
    except InvalidOperation:
        raise ValueError("录制码率数值无效") from None
    unit = match.group("unit").upper()
    kbps_dec = num * Decimal(1000) if unit == "M" else num
    if kbps_dec != kbps_dec.to_integral_value():
        raise ValueError("录制码率换算后须为整数 K（例如 2.5M 或 1500K）")
    kbps = int(kbps_dec)
    if not MIN_CAPTURE_BITRATE_KBPS <= kbps <= MAX_CAPTURE_BITRATE_KBPS:
        raise ValueError("录制码率必须在 500K～20M 之间")
    if kbps % 1000 == 0:
        return f"{kbps // 1000}M"
    return f"{kbps}K"


def validate_capture_fps(value: object, *, allow_none: bool = False) -> int | None:
    if value is None and allow_none:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not MIN_CAPTURE_FPS <= value <= MAX_CAPTURE_FPS:
        raise ValueError(f"录制帧率上限必须为 {MIN_CAPTURE_FPS}～{MAX_CAPTURE_FPS} 的整数")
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
    default_capture_resolution: str = DEFAULT_CAPTURE_RESOLUTION
    default_capture_bitrate: str = DEFAULT_CAPTURE_BITRATE
    default_capture_fps: int = DEFAULT_CAPTURE_FPS
    target_capture_resolution: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    target_capture_bitrate: Mapping[str, str] = field(default_factory=lambda: MappingProxyType({}))
    target_capture_fps: Mapping[str, int] = field(default_factory=lambda: MappingProxyType({}))

    def validate(self) -> "EmulatorConfig":
        if not isinstance(self.idle_shutdown_enabled, bool):
            raise ValueError("闲时自动关机开关必须为布尔值")
        start = _validate_hour(self.idle_shutdown_start_hour, "闲时窗口开始小时")
        end = _validate_hour(self.idle_shutdown_end_hour, "闲时窗口结束小时")
        idle_min = _validate_idle_minutes(self.idle_shutdown_idle_minutes)
        default_res = validate_capture_resolution(self.default_capture_resolution)
        default_br = normalize_capture_bitrate(self.default_capture_bitrate)
        default_fps = validate_capture_fps(self.default_capture_fps)

        res_overrides: dict[str, str] = {}
        if isinstance(self.target_capture_resolution, Mapping):
            for tid, val in self.target_capture_resolution.items():
                if isinstance(tid, str) and tid.strip():
                    validated = validate_capture_resolution(val)
                    assert validated is not None
                    res_overrides[tid] = validated
        elif self.target_capture_resolution is not None:
            raise ValueError("主播分辨率覆盖必须为映射对象")

        br_overrides: dict[str, str] = {}
        if isinstance(self.target_capture_bitrate, Mapping):
            for tid, val in self.target_capture_bitrate.items():
                if isinstance(tid, str) and tid.strip():
                    validated = normalize_capture_bitrate(val)
                    assert validated is not None
                    br_overrides[tid] = validated
        elif self.target_capture_bitrate is not None:
            raise ValueError("主播码率覆盖必须为映射对象")

        fps_overrides: dict[str, int] = {}
        if isinstance(self.target_capture_fps, Mapping):
            for tid, val in self.target_capture_fps.items():
                if isinstance(tid, str) and tid.strip():
                    validated = validate_capture_fps(val)
                    assert validated is not None
                    fps_overrides[tid] = validated
        elif self.target_capture_fps is not None:
            raise ValueError("主播帧率覆盖必须为映射对象")

        assert default_res is not None and default_br is not None and default_fps is not None
        return EmulatorConfig(
            idle_shutdown_enabled=self.idle_shutdown_enabled,
            idle_shutdown_start_hour=start,
            idle_shutdown_end_hour=end,
            idle_shutdown_idle_minutes=idle_min,
            default_capture_resolution=default_res,
            default_capture_bitrate=default_br,
            default_capture_fps=default_fps,
            target_capture_resolution=MappingProxyType(res_overrides),
            target_capture_bitrate=MappingProxyType(br_overrides),
            target_capture_fps=MappingProxyType(fps_overrides),
        )

    def to_storage_dict(self) -> dict:
        return {
            "idle_shutdown_enabled": self.idle_shutdown_enabled,
            "idle_shutdown_start_hour": self.idle_shutdown_start_hour,
            "idle_shutdown_end_hour": self.idle_shutdown_end_hour,
            "idle_shutdown_idle_minutes": self.idle_shutdown_idle_minutes,
            "default_capture_resolution": self.default_capture_resolution,
            "default_capture_bitrate": self.default_capture_bitrate,
            "default_capture_fps": self.default_capture_fps,
            "target_capture_resolution": dict(self.target_capture_resolution),
            "target_capture_bitrate": dict(self.target_capture_bitrate),
            "target_capture_fps": dict(self.target_capture_fps),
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


def resolve_capture_settings(config: EmulatorConfig, target_id: str | None = None) -> tuple[str, int, str, int]:
    """返回指定主播（或默认）的 (resolution, max_size, bit_rate, max_fps)。"""
    resolution = (config.target_capture_resolution.get(target_id) if target_id else None) or config.default_capture_resolution
    bit_rate = (config.target_capture_bitrate.get(target_id) if target_id else None) or config.default_capture_bitrate
    fps_override = config.target_capture_fps.get(target_id) if target_id else None
    max_fps = fps_override if fps_override is not None else config.default_capture_fps
    return resolution, CAPTURE_RESOLUTION_PRESETS[resolution], bit_rate, max_fps


def capture_options_payload() -> dict[str, Any]:
    return {
        "resolution_presets": dict(CAPTURE_RESOLUTION_PRESETS),
        "bitrate_presets": list(CAPTURE_BITRATE_PRESETS),
        "fps_presets": list(CAPTURE_FPS_PRESETS),
    }


def _stat_stamp(path: Path) -> tuple[tuple[int, int, int] | None, bool]:
    try:
        st = path.stat()
        return (st.st_ino, st.st_mtime_ns, st.st_size), False
    except FileNotFoundError:
        return None, False
    except OSError:
        return None, True


def _clean_mapping(raw_val: object, validator) -> dict:
    cleaned: dict = {}
    if not isinstance(raw_val, dict):
        return cleaned
    for tid, item in raw_val.items():
        if not isinstance(tid, str) or not tid.strip():
            continue
        try:
            validated = validator(item)
        except ValueError:
            continue
        if validated is not None:
            cleaned[tid] = validated
    return cleaned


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
                try:
                    result = EmulatorConfig(
                        idle_shutdown_enabled=raw.get("idle_shutdown_enabled", defaults.idle_shutdown_enabled),
                        idle_shutdown_start_hour=raw.get("idle_shutdown_start_hour", defaults.idle_shutdown_start_hour),
                        idle_shutdown_end_hour=raw.get("idle_shutdown_end_hour", defaults.idle_shutdown_end_hour),
                        idle_shutdown_idle_minutes=raw.get("idle_shutdown_idle_minutes", defaults.idle_shutdown_idle_minutes),
                        default_capture_resolution=raw.get("default_capture_resolution", defaults.default_capture_resolution),
                        default_capture_bitrate=raw.get("default_capture_bitrate", defaults.default_capture_bitrate),
                        default_capture_fps=raw.get("default_capture_fps", defaults.default_capture_fps),
                        target_capture_resolution=_clean_mapping(raw.get("target_capture_resolution"), validate_capture_resolution),
                        target_capture_bitrate=_clean_mapping(raw.get("target_capture_bitrate"), normalize_capture_bitrate),
                        target_capture_fps=_clean_mapping(raw.get("target_capture_fps"), validate_capture_fps),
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


def update_default_capture_settings(
    data_dir: Path,
    *,
    resolution: str,
    bitrate: str,
    max_fps: int,
) -> EmulatorConfig:
    validated_res = validate_capture_resolution(resolution)
    validated_br = normalize_capture_bitrate(bitrate)
    validated_fps = validate_capture_fps(max_fps)
    assert validated_res is not None and validated_br is not None and validated_fps is not None
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        return _save_locked(
            data_dir,
            replace(
                current,
                default_capture_resolution=validated_res,
                default_capture_bitrate=validated_br,
                default_capture_fps=validated_fps,
            ),
        )


def set_target_capture_settings(
    data_dir: Path,
    target_id: str,
    *,
    resolution: Any = _UNSET,
    bitrate: Any = _UNSET,
    max_fps: Any = _UNSET,
) -> EmulatorConfig:
    if not isinstance(target_id, str) or not target_id.strip():
        raise ValueError("主播标识不能为空")
    val_res = _UNSET if resolution is _UNSET else validate_capture_resolution(resolution, allow_none=True)
    val_br = _UNSET if bitrate is _UNSET else normalize_capture_bitrate(bitrate, allow_none=True)
    val_fps = _UNSET if max_fps is _UNSET else validate_capture_fps(max_fps, allow_none=True)
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        res_overrides = dict(current.target_capture_resolution)
        br_overrides = dict(current.target_capture_bitrate)
        fps_overrides = dict(current.target_capture_fps)
        if val_res is not _UNSET:
            if val_res is None:
                res_overrides.pop(target_id, None)
            else:
                res_overrides[target_id] = val_res
        if val_br is not _UNSET:
            if val_br is None:
                br_overrides.pop(target_id, None)
            else:
                br_overrides[target_id] = val_br
        if val_fps is not _UNSET:
            if val_fps is None:
                fps_overrides.pop(target_id, None)
            else:
                fps_overrides[target_id] = val_fps
        return _save_locked(
            data_dir,
            replace(
                current,
                target_capture_resolution=res_overrides,
                target_capture_bitrate=br_overrides,
                target_capture_fps=fps_overrides,
            ),
        )


def prune_target_capture_settings(data_dir: Path, target_id: str) -> EmulatorConfig:
    with _CONFIG_LOCK:
        current = load_emulator_config(data_dir)
        if (
            target_id not in current.target_capture_resolution
            and target_id not in current.target_capture_bitrate
            and target_id not in current.target_capture_fps
        ):
            return current
        res_overrides = dict(current.target_capture_resolution)
        br_overrides = dict(current.target_capture_bitrate)
        fps_overrides = dict(current.target_capture_fps)
        res_overrides.pop(target_id, None)
        br_overrides.pop(target_id, None)
        fps_overrides.pop(target_id, None)
        return _save_locked(
            data_dir,
            replace(
                current,
                target_capture_resolution=res_overrides,
                target_capture_bitrate=br_overrides,
                target_capture_fps=fps_overrides,
            ),
        )
