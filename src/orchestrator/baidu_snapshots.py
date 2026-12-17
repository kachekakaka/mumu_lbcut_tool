"""一单一个私有目录。录像始终引用原件，伴随只冻结已封口的白名单文件。"""
import errno
import json
import os
from pathlib import Path
import re
from uuid import uuid4

from src.companion.archive_writer import COMPANION_SUBDIR

from . import baidu_ledger as ledger
from .baidu_evidence import APPEND, ATOMIC, checked, gate, identity, local_root, require, source_id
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
    checked(folder.parent, directory=True)
    require(identity(checked(folder, directory=True))[:2] == json.loads(snapshot["owner"]), "交付目录已替换")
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
        checked(folder.parent, directory=True)
        try:
            folder.mkdir()
        except FileExistsError:
            raise BridgeError("invalid_path", "交付目录已存在，无法确认归属") from None
        snapshot["owner"] = ledger.encode(identity(checked(folder, directory=True))[:2])
        with store.transaction() as db:
            db.execute("UPDATE baidu_snapshots SET owner=? WHERE work_id=?", (snapshot["owner"], row["work_id"]))
    return snapshot


def save_entries(store, snapshot, entries):
    logical = sum(e["identity"][2] for e in entries.values() if e["complete"])
    copied = sum(e["identity"][2] for e in entries.values() if e["complete"] and not e["linked"])
    with store.transaction() as db:
        db.execute("""UPDATE baidu_snapshots SET entries=?,logical=?,copied=?
            WHERE work_id=? AND delivery_id=?""", (ledger.encode(entries), logical, copied,
                                                    snapshot["work_id"], snapshot["delivery_id"]))


def check_entry(path, entry):
    actual = source_id(path)
    if actual is not None:
        expected = entry["identity"]
        require(actual == expected if entry["complete"] else actual[:2] == expected[:2],
                "交付副本身份已变化，已保留现场")
    return actual


def write_manifest(store, snapshot, content):
    path = check_folder(snapshot) / "upload.yaml"
    actual = source_id(path)
    if actual:
        recorded = json.loads(snapshot["manifest"] or "null")
        require(recorded and actual[:2] == recorded[:2],
                "交付目录已有其他清单，已保留原件")
        if len(recorded) == 4:
            require(actual == recorded and read_yaml(path) == content, "清单被修改，已保留原件")
            return path
        # 断电时尚未封口，只重建本单登记的未完成文件。
        require(content.startswith(read_yaml(path)) and source_id(path) == actual,
                "清单被修改，已保留原件")
        path.unlink()
    with path.open("xb") as handle:
        owner = identity(os.fstat(handle.fileno()))[:2]
        with store.transaction() as db:
            db.execute("UPDATE baidu_snapshots SET manifest=? WHERE work_id=?",
                       (ledger.encode(owner), snapshot["work_id"]))
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    written = identity(checked(path))
    require(written[:2] == owner and read_yaml(path) == content, "清单被修改，已保留原件")
    with store.transaction() as db:
        db.execute("UPDATE baidu_snapshots SET manifest=? WHERE work_id=?",
                   (ledger.encode(written), snapshot["work_id"]))
    return path


def copy_file(store, snapshot, entries, source, dest, expected, buffer, stop):
    with source.open("rb") as src, dest.open("xb") as out:
        entry = entries[dest.name] = dict(source=expected, identity=identity(os.fstat(out.fileno())),
                                          linked=False, complete=False)
        save_entries(store, snapshot, entries)
        require(identity(os.fstat(src.fileno())) == expected, "复制前伴随已变化")
        remaining = expected[2]
        while remaining:
            if stop.is_set():
                raise InterruptedError("主控正在关闭")
            size = src.readinto(buffer[:remaining])
            require(size, "复制期间伴随文件被截短")
            out.write(buffer[:size])
            remaining -= size
        out.flush()
        os.fsync(out.fileno())
        require(identity(os.fstat(src.fileno())) == expected, "复制中伴随换代")
    actual = check_entry(dest, entry)
    require(actual and actual[2] == expected[2], "交付副本长度不符")
    entry.update(identity=actual, complete=True)


def cleanup_files(store, snapshot, *, incomplete=False):
    owner = json.loads(snapshot["manifest"] or "null")
    if owner and len(owner) == 2:
        manifest = check_folder(snapshot) / "upload.yaml"
        actual = source_id(manifest)
        if actual:
            require(actual[:2] == owner, "未完成清单已被替换，保留现场")
            manifest.unlink()
    entries = json.loads(snapshot["entries"])
    if not entries:
        return
    directory = check_folder(snapshot) / COMPANION_SUBDIR
    checked(directory, directory=True)
    for name, entry in list(entries.items()):
        require(name in APPEND + ATOMIC, "未登记的伴随副本")
        if incomplete and entry["complete"]:
            continue
        path = directory / name
        if check_entry(path, entry):
            path.unlink()
        del entries[name]
        save_entries(store, snapshot, entries)


def prepare(store, row, proof, now, stop):
    info, files = proof["gate"], proof["files"]
    root = Path(info["root"])
    work_id = row["work_id"] or str(uuid4())
    binding = json.loads(row["binding"])
    content, paths = baidu_manifest(root, work_id, binding, proof["videos"], files, proof["origin"])
    if not row["work_id"]:
        check_space(store, root, len(content) + sum(s[2] for n, s in files.items() if n in APPEND))
    snapshot = register(store, row, info, now, work_id)
    folder = check_folder(snapshot)
    entries = json.loads(snapshot["entries"])
    require(set(entries) <= set(files), "已登记快照与本场封口不一致")
    remaining = len(content) + sum(s[2] for n, s in files.items()
                                   if n in APPEND and not entries.get(n, {}).get("complete"))
    check_space(store, root, remaining)
    dest_dir = folder / COMPANION_SUBDIR
    if files:
        dest_dir.mkdir(exist_ok=True)
        checked(dest_dir, directory=True)
    buffer = None
    for name, expected in files.items():
        if stop.is_set():
            raise InterruptedError("主控正在关闭")
        source, dest = root / COMPANION_SUBDIR / name, dest_dir / name
        check_folder(snapshot)
        checked(source.parent, directory=True)
        checked(dest_dir, directory=True)
        require(source_id(source) == expected, "准备期间伴随已变化")
        entry = entries.get(name)
        if entry:
            require(entry["source"] == expected, "已准备的快照与原档不符")
            exists = check_entry(dest, entry)
            if entry["complete"]:
                require(exists, "登记的交付快照缺失")
                continue
            if exists:
                dest.unlink()
        require(source_id(dest) is None, "交付目录已有同名文件")
        linked = False
        if name in ATOMIC:
            try:
                os.link(source, dest)
                linked = True
            except OSError as exc:
                if exc.errno not in (errno.EXDEV, errno.ENOSYS, errno.ENOTSUP) and getattr(exc, "winerror", 0) not in (1, 50):
                    raise
                remaining += expected[2]
        if linked:
            require(source_id(dest) == expected, "硬链接不属于原档")
            entries[name] = dict(source=expected, identity=expected, linked=True, complete=True)
        else:
            check_space(store, root, remaining)
            if buffer is None:
                buffer = memoryview(bytearray(256 * 1024))
            copy_file(store, snapshot, entries, source, dest, expected, buffer, stop)
            remaining -= expected[2]
        save_entries(store, snapshot, entries)
        require(source_id(source) == expected, "伴随归属或内容已变化")
    check_space(store, root, len(content))
    path = write_manifest(store, snapshot, content)
    proof.update(manifest_id=identity(checked(path)), yaml_version=version(content),
                 file_count=len(proof["videos"]) + len(proof["origin"]) + len(files), directories=paths)
    request = dict(manifest_path=str(path), asset_root=str(root), expected_version=proof["yaml_version"],
                   execution=dict(type="immediate"), source=dict(application="mumu", kind="baidu_session",
                                                               external_reference=row["id"]))
    return request


def verify(store, row, proof):
    snapshot = store.row("SELECT * FROM baidu_snapshots WHERE work_id=? AND delivery_id=? AND cleanup_at IS NULL",
                         (row["work_id"], row["id"]))
    require(snapshot and snapshot["root"] == proof["gate"]["root"], "交付快照登记已失效")
    folder = check_folder(snapshot)
    entries = json.loads(snapshot["entries"])
    require(set(entries) == set(proof["files"]), "伴随快照不完整")
    for name, expected in proof["videos"].items():
        require(re.fullmatch(r"[0-9]{3,}(?:-中断)?\.mp4", name)
                and identity(checked(Path(snapshot["root"]) / name)) == expected, "发单前模拟器成片已变化")
    if proof["origin"]:
        directory = Path(snapshot["root"]) / "原始流"
        checked(directory, directory=True)
        for name, expected in proof["origin"].items():
            require(re.fullmatch(r"[0-9]{3,}\.mp4", name)
                    and identity(checked(directory / name)) == expected, "发单前原始流已变化")
    if entries:
        checked(folder / COMPANION_SUBDIR, directory=True)
    for name, entry in entries.items():
        require(name in APPEND + ATOMIC and entry["complete"] and entry["source"] == proof["files"][name]
                and check_entry(folder / COMPANION_SUBDIR / name, entry), "伴随快照已变化")
    path = folder / "upload.yaml"
    require(identity(checked(path)) == proof["manifest_id"] == json.loads(snapshot["manifest"] or "null")
            and version(read_yaml(path)) == proof["yaml_version"],
            "发单前清单发生变化")
