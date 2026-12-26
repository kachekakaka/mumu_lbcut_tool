"""一单一个轻量交付目录，仅存放 upload.yaml；录像、原始流与伴随全部零复制直引原件。"""
import json
import os
from pathlib import Path
import re
from uuid import uuid4

from src.companion.archive_writer import COMPANION_SUBDIR
from src.companion.raw_archive import RAW_SUBDIR

from . import baidu_ledger as ledger
from .baidu_evidence import checked, gate, identity, local_root, require, source_id
from .upload_manifest import baidu_manifest, read_yaml, version
from .upload_platform import BridgeError, identifier


def check_space(store, root, remaining):
    from src.origin_stream.space import available, FLOOR
    if available(store, root) - remaining < FLOOR:
        raise BridgeError("disk_space", "录像盘可用空间不足，优先保留录制和验片空间", 503)


def folder_of(snapshot):
    root = Path(snapshot["root"])
    local_root(root)
    return root / "网盘交付" / identifier(snapshot["work_id"])


def check_folder(snapshot):
    folder = folder_of(snapshot)
    checked(folder, directory=True)
    return folder


def register(store, row, info, now, work_id):
    with store.transaction() as db:
        require(gate(db, row, now) == info, "场次已变化，停止准备")
        if not row["work_id"]:
            require(db.execute("""UPDATE baidu_deliveries SET work_id=? WHERE id=? AND version=?
                AND work_id IS NULL""", (work_id, row["id"], row["version"])).rowcount, "已有准备任务")
            db.execute("INSERT INTO baidu_snapshots(work_id,delivery_id,root) VALUES(?,?,?)",
                       (work_id, row["id"], info["root"]))
            row["work_id"] = work_id
        snapshot = dict(db.execute("SELECT * FROM baidu_snapshots WHERE work_id=? AND delivery_id=?",
                                   (row["work_id"], row["id"])).fetchone())
    require(snapshot["root"] == info["root"] and snapshot["cleanup_at"] is None, "原准备目录已失效")
    if not snapshot["owner"]:
        folder = folder_of(snapshot)
        folder.parent.mkdir(exist_ok=True)
        folder.mkdir(exist_ok=True)
        snapshot["owner"] = ledger.encode(identity(checked(folder, directory=True))[:2])
        with store.transaction() as db:
            db.execute("UPDATE baidu_snapshots SET owner=? WHERE work_id=?", (snapshot["owner"], row["work_id"]))
    return snapshot


def write_manifest(store, snapshot, content, *, logical=0):
    path = check_folder(snapshot) / "upload.yaml"
    if path.is_file():
        if read_yaml(path) == content:
            return path
        path.unlink(missing_ok=True)
    with path.open("wb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    written = identity(checked(path))
    with store.transaction() as db:
        db.execute("UPDATE baidu_snapshots SET manifest=?,logical=?,copied=0 WHERE work_id=?",
                   (ledger.encode(written), int(logical), snapshot["work_id"]))
    return path


def cleanup_files(snapshot):
    """零复制模式下只需清理未用或已完结交付目录内的 upload.yaml 与空目录。"""
    try:
        folder = folder_of(snapshot)
    except (BridgeError, FileNotFoundError, OSError):
        return
    if not folder.exists():
        return
    manifest = folder / "upload.yaml"
    manifest.unlink(missing_ok=True)
    try:
        folder.rmdir()
    except OSError:
        pass
    try:
        folder.parent.rmdir()
    except OSError:
        pass


def prepare(store, row, proof, now, stop):
    info = proof["gate"]
    files = proof["files"]
    raw_files = proof.get("raw_files") or {}
    root = Path(info["root"])
    work_id = row["work_id"] or str(uuid4())
    binding = json.loads(row["binding"])
    content, paths = baidu_manifest(
        root, work_id, binding, proof["videos"], files, proof["origin"], raw_files,
        recording_root=info.get("recording_root"),
    )
    check_space(store, root, len(content))
    snapshot = register(store, row, info, now, work_id)
    if stop.is_set():
        raise InterruptedError("主控正在关闭")
    logical = sum(int(v) for v in files.values()) + sum(int(v) for v in raw_files.values())
    path = write_manifest(store, snapshot, content, logical=logical)
    proof.update(
        manifest_id=identity(checked(path)),
        yaml_version=version(content),
        file_count=len(proof["videos"]) + len(proof["origin"]) + len(files) + len(raw_files),
        directories=paths,
    )
    return dict(
        manifest_path=str(path),
        asset_root=str(root),
        expected_version=proof["yaml_version"],
        assets_verified=True,
        execution=dict(type="immediate"),
        source=dict(application="mumu", kind="baidu_session", external_reference=row["id"]),
    )


def verify(store, row, proof):
    """发单前最小必要核实：清单仍存在一致、所列录像／原始流／伴随原件仍可读。"""
    snapshot = store.row("SELECT * FROM baidu_snapshots WHERE work_id=? AND delivery_id=? AND cleanup_at IS NULL",
                         (row["work_id"], row["id"]))
    require(snapshot and snapshot["root"] == proof["gate"]["root"], "交付清单登记已失效")
    folder = check_folder(snapshot)
    root = Path(snapshot["root"])
    for name, expected in proof["videos"].items():
        require(re.fullmatch(r"[0-9]{3,}(?:-中断)?\.mp4", name)
                and identity(checked(root / name)) == expected, "发单前模拟器成片已变化")
    if proof["origin"]:
        origin_dir = root / "原始流"
        checked(origin_dir, directory=True)
        for name, expected in proof["origin"].items():
            require(re.fullmatch(r"[0-9]{3,}\.mp4", name)
                    and identity(checked(origin_dir / name)) == expected, "发单前原始流已变化")
    comp_dir = root / COMPANION_SUBDIR
    if proof["files"] or proof.get("raw_files"):
        checked(comp_dir, directory=True)
    for name in proof["files"]:
        require(checked(comp_dir / name).st_size > 0, "发单前伴随文件缺失或为空")
    raw_dir = comp_dir / RAW_SUBDIR
    if proof.get("raw_files"):
        checked(raw_dir, directory=True)
        for name in proof["raw_files"]:
            require(checked(raw_dir / name).st_size > 0, "发单前伴随原始报文缺失或为空")
    path = folder / "upload.yaml"
    require(path.is_file() and version(read_yaml(path)) == proof["yaml_version"], "发单前清单发生变化")
