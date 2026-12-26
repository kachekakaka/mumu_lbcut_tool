"""冻结素材引用并原子写入独立的作品 YAML。"""

from hashlib import blake2b
import os
from pathlib import Path
import stat
import tempfile
import unicodedata
from src.temp_cleanup import discard_temp

import yaml

from .upload_platform import BridgeError


def file_snapshot(path, root):
    try:
        original = Path(path)
        resolved = original.resolve(strict=True)
        if (not original.is_absolute() or resolved.drive.startswith("\\\\")
            or resolved != Path(os.path.normpath(path)) or not resolved.is_relative_to(root.resolve())
            or resolved.suffix.lower() != ".mp4"):
            raise ValueError
        with resolved.open("rb") as handle:
            info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size <= 0:
            raise ValueError
        return {"path": str(resolved), "size": info.st_size, "mtime_ns": info.st_mtime_ns,
                "device": info.st_dev, "file_id": info.st_ino}
    except FileNotFoundError:
        if not Path(root).is_dir() and not Path(root).parent.parent.is_dir():
            raise BridgeError("file_busy", "原录像盘暂不可用", 503) from None
        raise BridgeError("segment_file_unavailable", "登记的正式录像不存在或已移动") from None
    except OSError as exc:
        raise BridgeError("file_busy", f"读取录像暂时失败（系统错误 {exc.errno}）", 503) from exc
    except (ValueError, RuntimeError, TypeError):
        raise BridgeError("segment_file_unavailable", "正式录像不存在、不可读或不在录像输出目录内") from None


def version(content):
    return blake2b(content, digest_size=32).hexdigest()


def baidu_path(raw):
    """与上传平台 normalize_baidu_remote_path 一致。父目录允许为根。"""
    if not isinstance(raw, str) or raw != raw.strip() or not raw.startswith("/") or "//" in raw:
        raise BridgeError("invalid_directory", "网盘父目录应以 / 开头，不能有连续斜杠或首尾空白", 422)
    if raw == "/":
        return raw
    parts = unicodedata.normalize("NFC", raw.removesuffix("/")).split("/")[1:]
    for part in parts:
        if (part in ("", ".", "..") or any(c in '\\:*?"<>|' or ord(c) < 32 or ord(c) == 127 for c in part)
                or any(0xd800 <= ord(c) <= 0xdfff for c in part) or len(part.encode("utf-16-le")) > 510):
            raise BridgeError("invalid_directory", "网盘路径含无效字符、父级引用或超长目录名", 422)
    return "/" + "/".join(parts)


def _baidu_safe_segment(raw: str) -> str:
    """过滤百度网盘远端 mkdir 不兼容的 4 字节增补平面字符（如 🎤/🐷）及孤立变体选择符。"""
    text = unicodedata.normalize("NFC", raw)
    cleaned = "".join(
        ch for ch in text
        if ord(ch) <= 0xFFFF and ch not in ("\ufe0e", "\ufe0f", "\u200d")
    ).strip().rstrip(" .")
    return cleaned


def baidu_remote_directory(root: Path, parent_raw: str, *, recording_root: Path | None = None) -> str:
    """T168：按 /<父目录>/<本地主播固定目录>/<场次目录> 拼接远端目录；过滤 4 字节表情并在父目录末尾同名时防套娃。"""
    parent = baidu_path(parent_raw)
    raw_streamer = unicodedata.normalize("NFC", root.parent.name).strip()
    valid_streamer = bool(
        raw_streamer
        and raw_streamer not in (".", "..")
        and raw_streamer.casefold() != "_录制中"
        and (recording_root is None or root.parent.resolve() != Path(recording_root).resolve())
    )
    if valid_streamer:
        streamer_dir = _baidu_safe_segment(raw_streamer) or "主播"
        if streamer_dir in (".", "..") or streamer_dir.casefold() == "_录制中":
            streamer_dir = "主播"
        parent_tail = parent.rsplit("/", 1)[-1] if parent != "/" else ""
        if parent_tail.casefold() != streamer_dir.casefold():
            parent = baidu_path(parent.rstrip("/") + "/" + streamer_dir)
    session_name = _baidu_safe_segment(root.name) or root.name
    return baidu_path(parent.rstrip("/") + "/" + session_name)


def baidu_manifest(root, work_id, binding, videos, companions, origin=(), companion_raw=(), *, recording_root=None):
    remote = baidu_remote_directory(Path(root), binding["parent"], recording_root=recording_root)
    paths = [remote]
    directories = []
    if companions or companion_raw:
        directories.append(dict(id="companion", relative_path="伴随数据"))
        paths.append(baidu_path(remote + "/伴随数据"))
    if companion_raw:
        directories.append(dict(id="companion_raw", relative_path="伴随数据/raw"))
        paths.append(baidu_path(remote + "/伴随数据/raw"))
    if origin:
        directories.append(dict(id="origin", relative_path="原始流"))
        paths.append(baidu_path(remote + "/原始流"))
    seen = {p.casefold() for p in paths}
    assets, files = [], []
    sources = [(name, "") for name in videos]
    sources.extend((name, "伴随数据/") for name in companions)
    sources.extend((name, "伴随数据/raw/") for name in companion_raw)
    sources.extend((name, "原始流/") for name in origin)
    for name, prefix in sources:
        if "/" in name or "\\" in name or name.endswith((" ", ".")):
            raise BridgeError("invalid_path", "素材文件名不合法")
        relative = prefix + name
        cloud = baidu_path(remote + "/" + relative)
        if cloud.casefold() in seen:
            raise BridgeError("invalid_path", "网盘文件或目录同名，请核对整场")
        seen.add(cloud.casefold())
        # ADR 0032：所有视频、原始流、伴随与伴随原始报文全部零复制直接引用场次目录内原路径。
        code = f"f{len(files)+1}"
        assets.append(dict(id=code, path=relative))
        files.append(dict(asset=code, relative_path=cloud[len(remote)+1:]))
    target = dict(platform="baidu", account=binding["account"]["id"], enabled=True,
                  options=dict(remote_directory=remote, conflict_policy="fail"))
    manifest = dict(version=2, work=dict(id=work_id, ready=True, title=root.name), assets=dict(files=assets),
                    upload_units=[dict(id="recording", mode="file_set", files=files,
                                       directories=directories, targets=[target])])
    content = yaml.safe_dump(manifest, allow_unicode=True, sort_keys=False).encode("utf8")
    return content, paths


def _part_title(clip, *, is_dual: bool, multipart: bool) -> str | None:
    """多 P 投稿时为分 P 生成清晰标题；单 P（independent）不写 video.metadata.title，避免覆盖 work.title。"""
    if not multipart:
        return None
    if clip.get("part_title"):
        return str(clip["part_title"])
    kind = clip.get("asset_kind", "simulator")
    if kind == "origin_stream":
        return f"原始流-{int(clip['volume_index']):03d}"
    if is_dual:
        suffix = "-中断" if clip.get("interrupted") or Path(clip["file"]["path"]).stem.endswith("-中断") else ""
        vol_no = int(clip.get("volume_index") or clip.get("session_index") or 1)
        return f"模拟器-{vol_no:03d}{suffix}"
    return None


def manifest_for(root, work_id, frozen):
    params = frozen["parameters"]
    clips = frozen["clips"]
    multipart = len(clips) > 1
    is_dual = len({clip.get("asset_kind", "simulator") for clip in clips}) > 1
    videos = []
    for position, clip in enumerate(clips, 1):
        entry = {"id": f"p{position}", "path": Path(clip["file"]["path"]).relative_to(root).as_posix()}
        title = _part_title(clip, is_dual=is_dual, multipart=multipart)
        if title:
            entry["metadata"] = {"title": title}
        videos.append(entry)
    return {
        "version": 1,
        "work": {"id": work_id, "ready": True, **{k: params[k] for k in ("title", "description", "tags")}},
        "assets": {"videos": videos},
        "upload_units": [{
            "id": "recording", "mode": "multipart" if multipart else "independent",
            "videos": [video["id"] for video in videos],
            "targets": [{
                "platform": "bilibili", "account": frozen["account"]["id"], "enabled": True,
                "options": {k: params[k] for k in ("category_id", "copyright", "source", "publish_mode")},
            }],
        }],
    }


def manifest_path(root, segment=None, *, kind="simulator"):
    if segment is None:
        path = root / "upload.yaml"
    elif kind == "origin_stream":
        path = root / "投稿" / f"原始流-{segment:03d}" / "upload.yaml"
    else:
        path = root / "投稿" / f"{segment:03d}" / "upload.yaml"
    if root.drive.startswith("\\\\") or path.resolve() != path or path.is_symlink():
        raise BridgeError("invalid_path", "作品目录越界或包含重解析路径")
    return path


def read_yaml(path):
    if path.resolve() != path or path.is_symlink():
        raise BridgeError("invalid_path", "作品 YAML 路径已变化")
    with path.open("rb") as handle:
        content = handle.read(1024 * 1024 + 1)
    if len(content) > 1024 * 1024:
        raise BridgeError("invalid_manifest", "作品 YAML 超过 1 MiB")
    return content


def save_manifest(root, manifest, previous=None, *, segment=None, kind="simulator"):
    path = manifest_path(root, segment, kind=kind)
    content = yaml.safe_dump(manifest, allow_unicode=True, sort_keys=False).encode("utf-8")
    revision = version(content)
    if len(content) > 1024 * 1024:
        raise BridgeError("invalid_manifest", "作品 YAML 超过 1 MiB")
    try:
        original = read_yaml(path)
    except FileNotFoundError:
        original = None
    if original == content:
        return str(path), revision
    if original is not None:
        try:
            same_work = yaml.safe_load(original)["work"]["id"] == manifest["work"]["id"]
        except (yaml.YAMLError, KeyError, TypeError):
            same_work = False
        if not same_work or version(original) != previous:
            raise BridgeError("version_conflict", "现有作品 YAML 属于其他作品或已被修改，已保留文件供核对")
    path.parent.mkdir(parents=True, exist_ok=True)
    if manifest_path(root, segment, kind=kind) != path:
        raise BridgeError("invalid_path", "作品目录已变化")
    with tempfile.NamedTemporaryFile(dir=path.parent, suffix=".tmp", delete=False) as handle:
        temp = Path(handle.name)
        try:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
            handle.close()
            if original is None:
                try:
                    os.link(temp, path)
                except FileExistsError as exc:
                    raise BridgeError("version_conflict", "作品 YAML 在保存期间已就位，已保留原件") from exc
            else:
                if read_yaml(path) != original:
                    raise BridgeError("version_conflict", "作品 YAML 在保存期间已变化")
                temp.replace(path)
        finally:
            discard_temp(temp, handle)
    return str(path), revision
