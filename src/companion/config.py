"""场次伴随采集、9 项采集开关（全局默认 + 单主播覆盖）与自然下播合场静默等待配置（工作目录持久化）。"""

from __future__ import annotations

from dataclasses import dataclass, field, replace
import json
import math
import os
from pathlib import Path
import tempfile
import threading
from types import MappingProxyType
from typing import Any, Mapping

from src.temp_cleanup import discard_temp

CONFIG_FILENAME = "companion_config.json"

ITEM_KEYS: tuple[str, ...] = (
    "chat",
    "member",
    "gift",
    "social",
    "fansclub",
    "pk",
    "rank_thousand",
    "rank_34",
    "rank_30",
    "like_visitors",
)

_MESSAGE_TYPE_MAP: dict[str, tuple[str, ...]] = {
    "chat": ("chat", "emoji_chat"),
    "member": ("member",),
    "gift": ("gift", "light_gift", "thousand_milestone"),
    "social": ("social",),
    "fansclub": ("fansclub",),
    "pk": ("pk",),
}

_CONFIG_LOCK = threading.RLock()
_CONFIG_CACHE_MAX = 64
_CONFIG_CACHE: dict[Path, tuple[tuple[int, int, int] | None, "CompanionConfig"]] = {}
_CONFIG_MEMORY_REV: dict[Path, int] = {}


def get_config_memory_revision(path: Path) -> int:
    """无磁盘 stat 读取某配置路径在进程内的更新代数（T151）。"""
    return _CONFIG_MEMORY_REV.get(path, 0)


def _cache_put(path: Path, stamp: tuple[int, int, int] | None, cfg: "CompanionConfig") -> None:
    if path in _CONFIG_CACHE:
        _CONFIG_CACHE.pop(path)
    elif len(_CONFIG_CACHE) >= _CONFIG_CACHE_MAX:
        _CONFIG_CACHE.pop(next(iter(_CONFIG_CACHE)))
    _CONFIG_CACHE[path] = (stamp, cfg)


def _stat_stamp(path: Path) -> tuple[tuple[int, int, int] | None, bool]:
    try:
        st = path.stat()
        return (st.st_ino, st.st_mtime_ns, st.st_size), False
    except FileNotFoundError:
        return None, False
    except OSError:
        return None, True


@dataclass(frozen=True)
class CompanionItems:
    """伴随采集 10 项开关：全局默认全开，禁止全部关闭。"""

    chat: bool = True
    member: bool = True
    gift: bool = True
    social: bool = True
    fansclub: bool = True
    pk: bool = True
    rank_thousand: bool = True
    rank_34: bool = True
    rank_30: bool = True
    like_visitors: bool = True

    def validate(self) -> "CompanionItems":
        values: dict[str, bool] = {}
        for key in ITEM_KEYS:
            val = getattr(self, key)
            if not isinstance(val, bool):
                raise ValueError(f"伴随采集开关 {key} 必须为布尔值")
            values[key] = val
        if not any(values.values()):
            raise ValueError("至少保留一项伴随采集内容，如需完全停止请关闭伴随采集总开关")
        return CompanionItems(**values)

    @classmethod
    def from_mapping(
        cls,
        raw: Mapping[str, Any],
        *,
        base: "CompanionItems | None" = None,
        strict_keys: bool = False,
    ) -> "CompanionItems":
        if not isinstance(raw, Mapping):
            raise ValueError("伴随采集项配置必须为对象")
        if strict_keys:
            extra = set(raw.keys()) - set(ITEM_KEYS)
            if extra:
                raise ValueError(f"存在未知的伴随采集项：{', '.join(sorted(extra))}")
            missing = set(ITEM_KEYS) - set(raw.keys())
            if missing:
                raise ValueError(f"缺少伴随采集项字段：{', '.join(sorted(missing))}")
        defaults = base or cls()
        kwargs: dict[str, Any] = {}
        for key in ITEM_KEYS:
            kwargs[key] = raw[key] if key in raw else getattr(defaults, key)
        return cls(**kwargs).validate()

    def to_dict(self) -> dict[str, bool]:
        return {key: bool(getattr(self, key)) for key in ITEM_KEYS}

    def any_enabled(self) -> bool:
        return any(bool(getattr(self, key)) for key in ITEM_KEYS)

    def needs_ws(self) -> bool:
        return any((self.chat, self.member, self.gift, self.social, self.fansclub, self.pk, self.like_visitors))

    def needs_guest_ws_if_degraded(self) -> bool:
        return any((self.chat, self.member, self.social, self.fansclub, self.pk, self.like_visitors))

    def needs_auth_ws(self) -> bool:
        return bool(self.gift)

    def needs_login(self) -> bool:
        return bool(self.gift or self.rank_thousand)

    def any_guest_capable(self) -> bool:
        return any((self.chat, self.member, self.social, self.fansclub, self.pk, self.like_visitors, self.rank_34, self.rank_30))

    def enabled_message_types(self) -> frozenset[str]:
        result: set[str] = set()
        for item_key, types in _MESSAGE_TYPE_MAP.items():
            if getattr(self, item_key):
                result.update(types)
        return frozenset(result)

    def rank_enabled(self, source: str) -> bool:
        if source == "thousand":
            return bool(self.rank_thousand)
        if source == "audience34":
            return bool(self.rank_34)
        if source == "audience30":
            return bool(self.rank_30)
        return False


DEFAULT_ITEMS = CompanionItems()
# 历史旧场次未记录 effective_items 时回退为早期原 7 项（不含 30 在线榜、点赞游客与 PK）。
LEGACY_ITEMS = CompanionItems(rank_30=False, like_visitors=False, pk=False)


@dataclass(frozen=True)
class CompanionConfig:
    thousand_interval_sec: int = 60
    audience34_interval_sec: int = 120
    audience30_interval_sec: int = 30
    http_min_interval_sec: float = 1.5
    merge_grace_sec: int = 300
    save_raw_archive: bool = True
    default_items: CompanionItems = field(default_factory=CompanionItems)
    target_items: Mapping[str, CompanionItems] = field(default_factory=lambda: MappingProxyType({}))

    def validate(self) -> "CompanionConfig":
        if isinstance(self.thousand_interval_sec, bool) or not isinstance(self.thousand_interval_sec, int):
            raise ValueError("千钻排行拉取周期必须为整数秒")
        if not 15 <= self.thousand_interval_sec <= 3600:
            raise ValueError("千钻排行拉取周期需在 15～3600 秒之间")
        if isinstance(self.audience34_interval_sec, bool) or not isinstance(self.audience34_interval_sec, int):
            raise ValueError("34 榜单拉取周期必须为整数秒")
        if not 30 <= self.audience34_interval_sec <= 3600:
            raise ValueError("34 榜单拉取周期需在 30～3600 秒之间")
        if isinstance(self.audience30_interval_sec, bool) or not isinstance(self.audience30_interval_sec, int):
            raise ValueError("30 在线榜拉取周期必须为整数秒")
        if not 10 <= self.audience30_interval_sec <= 3600:
            raise ValueError("30 在线榜拉取周期需在 10～3600 秒之间")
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
        default_items = (
            self.default_items.validate()
            if isinstance(self.default_items, CompanionItems)
            else CompanionItems.from_mapping(self.default_items)
        )
        overrides: dict[str, CompanionItems] = {}
        if isinstance(self.target_items, Mapping):
            for tid, raw_items in self.target_items.items():
                if not isinstance(tid, str) or not tid.strip():
                    continue
                if raw_items is None:
                    continue
                overrides[tid] = (
                    raw_items.validate()
                    if isinstance(raw_items, CompanionItems)
                    else CompanionItems.from_mapping(raw_items)
                )
        elif self.target_items is not None:
            raise ValueError("单主播伴随采集项覆盖必须为映射对象")
        return CompanionConfig(
            thousand_interval_sec=int(self.thousand_interval_sec),
            audience34_interval_sec=int(self.audience34_interval_sec),
            audience30_interval_sec=int(self.audience30_interval_sec),
            http_min_interval_sec=float(self.http_min_interval_sec),
            merge_grace_sec=int(self.merge_grace_sec),
            save_raw_archive=bool(self.save_raw_archive),
            default_items=default_items,
            target_items=MappingProxyType(overrides),
        )

    def resolve_items(self, target_id: str | None = None) -> CompanionItems:
        if target_id and target_id in self.target_items:
            return self.target_items[target_id]
        return self.default_items

    def rank_interval(self, source: str) -> int:
        if source == "thousand":
            return self.thousand_interval_sec
        if source == "audience30":
            return self.audience30_interval_sec
        return self.audience34_interval_sec

    def to_dict(self) -> dict[str, Any]:
        return {
            "thousand_interval_sec": self.thousand_interval_sec,
            "audience34_interval_sec": self.audience34_interval_sec,
            "audience30_interval_sec": self.audience30_interval_sec,
            "http_min_interval_sec": self.http_min_interval_sec,
            "merge_grace_sec": self.merge_grace_sec,
            "save_raw_archive": self.save_raw_archive,
            "default_items": self.default_items.to_dict(),
        }

    def to_storage_dict(self) -> dict[str, Any]:
        return {
            **self.to_dict(),
            "target_items": {tid: items.to_dict() for tid, items in self.target_items.items()},
        }


def config_path(data_dir: Path) -> Path:
    return Path(data_dir) / CONFIG_FILENAME


def load_companion_config(data_dir: Path) -> CompanionConfig:
    path = config_path(data_dir).resolve()
    defaults = CompanionConfig()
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
                    raw_default = raw.get("default_items")
                    default_items = (
                        CompanionItems.from_mapping(raw_default, base=DEFAULT_ITEMS)
                        if isinstance(raw_default, Mapping)
                        else DEFAULT_ITEMS
                    )
                    raw_targets = raw.get("target_items")
                    clean_targets: dict[str, CompanionItems] = {}
                    if isinstance(raw_targets, Mapping):
                        for tid, raw_override in raw_targets.items():
                            if not isinstance(tid, str) or not tid.strip() or not isinstance(raw_override, Mapping):
                                continue
                            try:
                                clean_targets[tid] = CompanionItems.from_mapping(raw_override, base=DEFAULT_ITEMS)
                            except ValueError:
                                continue
                    cfg = CompanionConfig(
                        thousand_interval_sec=raw.get("thousand_interval_sec", defaults.thousand_interval_sec),
                        audience34_interval_sec=raw.get("audience34_interval_sec", defaults.audience34_interval_sec),
                        audience30_interval_sec=raw.get("audience30_interval_sec", defaults.audience30_interval_sec),
                        http_min_interval_sec=raw.get("http_min_interval_sec", defaults.http_min_interval_sec),
                        merge_grace_sec=raw.get("merge_grace_sec", defaults.merge_grace_sec),
                        save_raw_archive=raw.get("save_raw_archive", defaults.save_raw_archive),
                        default_items=default_items,
                        target_items=clean_targets,
                    )
                    result = cfg.validate()
                except ValueError:
                    result = defaults
        if not transient_err:
            _cache_put(path, stamp, result)
        return result


def _save_locked(data_dir: Path, config: CompanionConfig) -> CompanionConfig:
    validated = config.validate()
    target = config_path(data_dir).resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(validated.to_storage_dict(), ensure_ascii=False, indent=2) + "\n"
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
    stamp, transient_err = _stat_stamp(target)
    if not transient_err:
        _cache_put(target, stamp, validated)
    else:
        _CONFIG_CACHE.pop(target, None)
    _CONFIG_MEMORY_REV[target] = _CONFIG_MEMORY_REV.get(target, 0) + 1
    if len(_CONFIG_MEMORY_REV) > _CONFIG_CACHE_MAX * 2:
        _CONFIG_MEMORY_REV.pop(next(iter(_CONFIG_MEMORY_REV)))
    return validated


def save_companion_config(data_dir: Path, config: CompanionConfig) -> CompanionConfig:
    with _CONFIG_LOCK:
        return _save_locked(data_dir, config)


def update_global_companion_config(
    data_dir: Path,
    *,
    thousand_interval_sec: int,
    audience34_interval_sec: int,
    audience30_interval_sec: int,
    http_min_interval_sec: float,
    merge_grace_sec: int,
    save_raw_archive: bool,
    default_items: CompanionItems | Mapping[str, Any] | None = None,
) -> CompanionConfig:
    with _CONFIG_LOCK:
        current = load_companion_config(data_dir)
        next_items = (
            current.default_items
            if default_items is None
            else (
                default_items.validate()
                if isinstance(default_items, CompanionItems)
                else CompanionItems.from_mapping(default_items, strict_keys=True)
            )
        )
        updated = replace(
            current,
            thousand_interval_sec=thousand_interval_sec,
            audience34_interval_sec=audience34_interval_sec,
            audience30_interval_sec=audience30_interval_sec,
            http_min_interval_sec=http_min_interval_sec,
            merge_grace_sec=merge_grace_sec,
            save_raw_archive=save_raw_archive,
            default_items=next_items,
        )
        return _save_locked(data_dir, updated)


def set_target_companion_items(
    data_dir: Path,
    target_id: str,
    items: CompanionItems | Mapping[str, Any] | None,
) -> CompanionConfig:
    if not isinstance(target_id, str) or not target_id.strip():
        raise ValueError("主播标识不能为空")
    validated_items: CompanionItems | None = None
    if items is not None:
        validated_items = (
            items.validate()
            if isinstance(items, CompanionItems)
            else CompanionItems.from_mapping(items, strict_keys=True)
        )
    with _CONFIG_LOCK:
        current = load_companion_config(data_dir)
        overrides = dict(current.target_items)
        if validated_items is None:
            overrides.pop(target_id, None)
        else:
            overrides[target_id] = validated_items
        return _save_locked(data_dir, replace(current, target_items=overrides))


def prune_target_companion_items(data_dir: Path, target_id: str) -> CompanionConfig:
    with _CONFIG_LOCK:
        current = load_companion_config(data_dir)
        if target_id not in current.target_items:
            return current
        overrides = dict(current.target_items)
        overrides.pop(target_id, None)
        return _save_locked(data_dir, replace(current, target_items=overrides))
