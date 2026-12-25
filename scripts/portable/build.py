"""在仓外独立目录构建 Windows x64 录播 ZIP，每个候选号只写一次。"""
import argparse
from email.parser import BytesParser
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import urllib.request
import zipfile


TEMPLATES = Path(__file__).resolve().parent
ROOT = TEMPLATES.parents[1]
DEV = ROOT.parent / "mumu_lbcut_tool_dev"
PYTHON = "3.11.9"
FFMPEG = "ffmpeg-9.0.2-full_build"
COMBINED_ROOT = "MuMu录播与上传"
SCRCPY = """scrcpy.exe scrcpy-server adb.exe AdbWinApi.dll AdbWinUsbApi.dll SDL3.dll
avcodec-63.dll avformat-63.dll avutil-61.dll swresample-7.dll libusb-1.0.dll
disconnected.png scrcpy.png LICENSE.txt scrcpy-noconsole.vbs open_a_terminal_here.bat""".split()
MVP = {"__init__", "command", "config", "dep_manager", "mumu_client", "room_resolver", "ui_dump", "windows_job"}
TEMPLATE_FILES = ("launcher.py", "启动录播控制台.cmd", "环境自检.cmd", "使用说明.txt",
                  "第三方来源.txt", "requirements-win311.lock")


def git(*args):
    return subprocess.check_output(["git", "-c", "core.quotepath=false", *args], cwd=ROOT,
                                   encoding="utf-8").rstrip("\n")


def copy(src, dst):
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)


def unpack(archive, dest):
    for member in archive.infolist():
        rel = PurePosixPath(member.filename)
        if rel.is_absolute() or ".." in rel.parts or "\\" in member.filename or ":" in member.filename:
            raise ValueError(f"输入存档含非法路径：{member.filename}")
        if not member.is_dir():
            file = dest / rel
            file.parent.mkdir(parents=True, exist_ok=True)
            with file.open("xb") as output, archive.open(member) as source:
                shutil.copyfileobj(source, output)


def _atomic_copy_cache(src, dst):
    try:
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(f"{dst.name}.tmp.{os.getpid()}")
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)
    except OSError:
        pass


def _wheel_package_spec(wheel_path):
    with zipfile.ZipFile(wheel_path) as archive:
        metadata, = (n for n in archive.namelist() if re.fullmatch(r"[^/]+\.dist-info/METADATA", n))
        msg = BytesParser().parsebytes(archive.read(metadata))
        return str(msg["Name"]).lower().replace("_", "-") + "==" + msg["Version"]


def wheelhouse_matches_lock(wheelhouse, lock_path):
    if not wheelhouse or not Path(wheelhouse).is_dir():
        return False
    expected = {line.strip().lower().replace("_", "-")
                for line in Path(lock_path).read_text(encoding="utf-8").splitlines() if line.strip()}
    if not expected:
        return False
    found = set()
    for wheel in Path(wheelhouse).glob("*.whl"):
        try:
            found.add(_wheel_package_spec(wheel))
        except (OSError, ValueError, KeyError, zipfile.BadZipFile):
            continue
    return expected <= found


def resolve_runtime_cache(embed, wheelhouse, lock_path=None, cache_dir=None):
    """未显式指定参数时，自动探测仓外 build_cache/ 中的本地嵌入式 Python 与完整 wheelhouse。"""
    cache_root = Path(cache_dir) if cache_dir is not None else (DEV / "build_cache")
    lock = Path(lock_path) if lock_path is not None else (TEMPLATES / "requirements-win311.lock")
    resolved_embed = Path(embed) if embed is not None else None
    resolved_wheelhouse = Path(wheelhouse) if wheelhouse is not None else None
    if resolved_embed is None:
        candidate = cache_root / f"python-{PYTHON}-embed-amd64.zip"
        if candidate.is_file() and zipfile.is_zipfile(candidate):
            resolved_embed = candidate
            print(f"复用本地嵌入式 Python 缓存 {candidate}", flush=True)
    if resolved_wheelhouse is None:
        candidate = cache_root / "wheelhouse"
        if wheelhouse_matches_lock(candidate, lock):
            resolved_wheelhouse = candidate
            print(f"复用本地 wheel 缓存 {candidate}", flush=True)
    return resolved_embed, resolved_wheelhouse


def runtime(stage, work, embed, wheelhouse, *, cache_dir=None):
    cache_root = Path(cache_dir) if cache_dir is not None else (DEV / "build_cache")
    lock = TEMPLATES / "requirements-win311.lock"
    embed, wheelhouse = resolve_runtime_cache(embed, wheelhouse, lock_path=lock, cache_dir=cache_root)
    downloaded_embed = False
    if embed is None:
        filename = f"python-{PYTHON}-embed-amd64.zip"
        embed = work / filename
        urllib.request.urlretrieve(f"https://www.python.org/ftp/python/{PYTHON}/{filename}", embed)
        downloaded_embed = True
    py_dir = stage / "python"
    with zipfile.ZipFile(embed) as archive:
        unpack(archive, py_dir)
    version = subprocess.check_output([py_dir / "python.exe", "-c",
        "import sys,struct;print(sys.version.split()[0],struct.calcsize('P'))"], encoding="ascii").strip()
    if version != f"{PYTHON} 8":
        raise ValueError(f"需要 Python {PYTHON} x64 的嵌入式发行包，输入为 {version}")
    if downloaded_embed:
        _atomic_copy_cache(embed, cache_root / embed.name)
    (py_dir / "python311._pth").write_text("python311.zip\n.\n../app\nLib/site-packages\n", encoding="ascii")
    wheels = work / "wheels"
    cmd = [sys.executable, "-m", "pip", "download", "--disable-pip-version-check", "--only-binary=:all:",
           "-d", str(wheels), "-r", str(ROOT / "requirements.txt"), "-c", str(lock)]
    if wheelhouse:
        cmd += ["--no-index", "--find-links", str(wheelhouse)]
    subprocess.run(cmd, check=True)
    expected = {line.lower().replace("_", "-") for line in lock.read_text().splitlines() if line}
    actual = set()
    for wheel in sorted(wheels.glob("*.whl")):
        with zipfile.ZipFile(wheel) as archive:
            metadata, = (n for n in archive.namelist() if re.fullmatch(r"[^/]+\.dist-info/METADATA", n))
            msg = BytesParser().parsebytes(archive.read(metadata))
            actual.add(str(msg["Name"]).lower().replace("_", "-") + "==" + msg["Version"])
            # 当前锁定 wheels 的全部运行文件均直接位于 site-packages。
            if any(n.split("/")[0].endswith(".data") for n in archive.namelist()):
                raise ValueError(f"需先核对新 wheel 的安装布局：{wheel.name}")
            unpack(archive, py_dir / "Lib/site-packages")
    if expected != actual:
        raise ValueError(f"解析出的依赖与锁定清单不同：{sorted(actual ^ expected)}")
    if not wheelhouse:
        for wheel in sorted(wheels.glob("*.whl")):
            target = cache_root / "wheelhouse" / wheel.name
            if not target.is_file():
                _atomic_copy_cache(wheel, target)
    return sorted(actual)


def is_portable_app_file(file):
    directory = file.parent.as_posix()
    return (
        (directory in {"src/orchestrator", "src/worker", "src/companion", "src/origin_stream"}
         and file.suffix == ".py")
        or file.as_posix() == "src/temp_cleanup.py"
        or (directory == "src/mvp" and file.suffix == ".py" and file.stem in MVP)
        or (directory == "src/mvp/vendor" and file.name in {
            "__init__.py", "abogus.py", "webcast.pb", "webcast_signature.js", "NOTICE.md", "LICENSE",
        })
    )


def application(stage, work):
    for name in git("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "src", "web").split("\0"):
        if not name:
            continue
        file = Path(name)
        directory = file.parent.as_posix()
        if directory.startswith("web"):
            # 只从受版本控制的源码构建，不带开发机的 .env 或原 dist。
            if not any(p in {"dist", "node_modules"} or p.startswith(".env") for p in file.parts):
                copy(ROOT / file, work / file)
        elif is_portable_app_file(file):
            copy(ROOT / file, stage / "app" / file)
    npm = shutil.which("npm.cmd")
    if not npm:
        raise FileNotFoundError("构建机 PATH 中缺少 npm.cmd")
    subprocess.run([npm, "ci", "--no-audit", "--no-fund", "--prefer-offline"], cwd=work / "web", check=True)
    subprocess.run([npm, "run", "build"], cwd=work / "web", check=True)
    web = work / "web/dist"
    if not (web / ".vite/license.md").is_file() or not (web / "index.html").is_file():
        raise ValueError("生产网页或网页第三方许可未生成")
    shutil.copytree(web, stage / "app/web/dist")


def archive_package(stage, path):
    expected = set()
    with zipfile.ZipFile(path, "x", zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for file in sorted(p for p in stage.rglob("*") if p.is_file()):
            relative = file.relative_to(stage.parent).as_posix()
            expected.add(relative)
            item = zipfile.ZipInfo(relative)  # 固定条目时间，解压路径不进入包。
            item.compress_type = zipfile.ZIP_DEFLATED
            with archive.open(item, "w") as member, file.open("rb") as source:
                shutil.copyfileobj(source, member, 1024 * 1024)
    with zipfile.ZipFile(path) as archive:
        if set(archive.namelist()) != expected or archive.testzip():
            raise ValueError("ZIP 条目或完整性检查失败")


def upload_members(archive, *, combined):
    files = [item for item in archive.infolist() if not item.is_dir()]
    if combined:
        prefix = f"{COMBINED_ROOT}/上传/"
    else:
        roots = {item.filename.partition("/")[0] for item in files}
        if len(roots) != 1 or any("/" not in item.filename for item in files):
            raise ValueError("上传 ZIP 需要唯一包根")
        prefix = roots.pop() + "/"
    members = {}
    for item in files:
        if item.filename.startswith(prefix):
            path = item.filename[len(prefix):]
            if path in members:
                raise ValueError(f"重复的上传文件 {path}")
            members[path] = item
    if not members:
        raise ValueError(f"没有找到上传文件 {prefix}")
    return members


def compare_upload_files(candidate, actual, source, expected):
    missing = expected.keys() - actual.keys()
    extra = actual.keys() - expected.keys()
    if missing:
        raise ValueError(f"新成品缺少 {min(missing)}")
    if extra:
        raise ValueError(f"新成品多出 {min(extra)}")
    for path in sorted(expected):
        if actual[path].file_size != expected[path].file_size:
            raise ValueError(f"文件长度不同 {path}")
        with candidate.open(actual[path]) as left, source.open(expected[path]) as right:
            while True:
                block = left.read(1024 * 1024)
                if block != right.read(1024 * 1024):
                    raise ValueError(f"文件内容不同 {path}")
                if not block:
                    break


def release_field(archive, entry, key):
    value = json.loads(archive.read(entry))
    if not isinstance(value, dict) or not isinstance(value.get(key), str) or not value[key].strip():
        raise ValueError(f"{entry} 缺少 {key}")
    return value[key]


def check_upload_reference(candidate, members, source_path, *, previous):
    label = "上一版对照" if previous else "本次输入核对"
    try:
        with zipfile.ZipFile(source_path) as source:
            expected = upload_members(source, combined=previous)
            compare_upload_files(candidate, members, source, expected)
            description = source_path.name
            if previous:
                name = release_field(source, f"{COMBINED_ROOT}/录播/release.json", "name")
                description = f"{description} （{name}）"
    except (OSError, ValueError, KeyError, zipfile.BadZipFile) as exc:
        raise ValueError(f"{label}失败 {source_path}：{exc}") from exc
    print(f"{label}通过 {description}，{len(members)} 个文件", flush=True)


UPLOAD_REQUIRED_FILES = (
    "runtime/python.exe",
    "release.json",
    "runtime/Lib/site-packages/upload_platform/portable_control.py",
)


def stage_upload_directory(package, work, *, upload_zip=None, previous_combined_zip=None):
    """装配整合包内的「上传/」目录；支持独立上传包或仅凭上一版整合成品包直接复刻。"""
    if upload_zip is not None:
        upload_stage = work / "upload-input"
        with zipfile.ZipFile(upload_zip) as archive:
            unpack(archive, upload_stage)
        (upload,) = upload_stage.iterdir()
        if not all((upload / path).is_file() for path in UPLOAD_REQUIRED_FILES):
            raise ValueError(f"上传 ZIP 不是完整的 Windows 便携包：{upload_zip}")
        upload.rename(package / "上传")
        return upload_zip.name
    if previous_combined_zip is not None:
        upload_stage = work / "upload-input"
        upload_stage.mkdir(parents=True, exist_ok=True)
        try:
            with zipfile.ZipFile(previous_combined_zip) as archive:
                members = upload_members(archive, combined=True)
                for rel_text, member in members.items():
                    rel = PurePosixPath(rel_text)
                    if rel.is_absolute() or ".." in rel.parts or "\\" in rel_text or ":" in rel_text:
                        raise ValueError(f"输入存档含非法路径：{member.filename}")
                    target = upload_stage / rel
                    target.parent.mkdir(parents=True, exist_ok=True)
                    with target.open("xb") as output, archive.open(member) as source:
                        shutil.copyfileobj(source, output)
                try:
                    upload_package_name = release_field(archive, f"{COMBINED_ROOT}/录播/release.json", "upload_package")
                except (KeyError, ValueError, json.JSONDecodeError):
                    upload_package_name = previous_combined_zip.name
        except (OSError, ValueError, KeyError, zipfile.BadZipFile) as exc:
            raise ValueError(f"从上一版整合 ZIP 提取上传目录失败 {previous_combined_zip}：{exc}") from exc
        if not all((upload_stage / path).is_file() for path in UPLOAD_REQUIRED_FILES):
            raise ValueError(f"上一版整合 ZIP 的上传目录不完整：{previous_combined_zip}")
        upload_stage.rename(package / "上传")
        return upload_package_name
    return None


def finish_package(staged_zip, output, upload_zip=None, previous_combined_zip=None):
    if upload_zip is not None or previous_combined_zip is not None:
        with zipfile.ZipFile(staged_zip) as candidate:
            members = upload_members(candidate, combined=True)
            if upload_zip is not None:
                check_upload_reference(candidate, members, upload_zip, previous=False)
            release = release_field(candidate, f"{COMBINED_ROOT}/上传/release.json", "release")
            print(f"配套上传版本 {release}", flush=True)
            if previous_combined_zip is not None:
                check_upload_reference(candidate, members, previous_combined_zip, previous=True)
                print("已验证沿用上一版", flush=True)
    output.parent.mkdir(parents=True, exist_ok=True)
    # 临时目录与产物目录位于同一工作盘。Windows rename 拒绝覆盖并发构建的同名成品。
    staged_zip.rename(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", required=True, type=int)
    parser.add_argument("--embed-zip", type=Path)
    parser.add_argument("--wheelhouse", type=Path)
    parser.add_argument("--tools-dir", type=Path, default=DEV / "tools")
    parser.add_argument("--upload-zip", type=Path, help="同时制作含指定上传便携包的整合候选")
    parser.add_argument("--previous-combined-zip", type=Path, help="与上一版整合成品核对（未传 --upload-zip 时直接复用其上传目录）")
    args = parser.parse_args()
    if os.name != "nt" or sys.version_info[:2] != (3, 11) or struct.calcsize("P") != 8 or args.candidate < 1:
        parser.error("请使用 Windows x64 Python 3.11 和正数候选号")
    combined = bool(args.upload_zip or args.previous_combined_zip)
    version = json.loads((ROOT / "web/package.json").read_text())["version"]
    name = f"mumu_lbcut_tool-{version}-windows-x64-portable-test.{args.candidate}"
    dist = DEV / "mumu_lbcut_tool_dists"
    output = dist / (name + ("-combined" if combined else "") + ".zip")
    if output.exists():
        raise FileExistsError(f"候选已存在，请使用新的编号：{output}")
    temp = DEV / "mumu_lbcut_tool_tmp"
    temp.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(dir=temp, prefix=f"T24-build-{args.candidate}-"))
    package = work / (COMBINED_ROOT if combined else name)
    stage = package / "录播" if combined else package
    stage.mkdir(parents=True)
    print(f"构建目录 {work}", flush=True)
    dependencies = runtime(stage, work, args.embed_zip, args.wheelhouse)
    application(stage, work)
    tools = stage / "mumu_lbcut_tool_dev/tools"
    for file in [*("scrcpy/" + n for n in SCRCPY),
                 *(FFMPEG + "/" + n for n in ("LICENSE", "README.txt", "bin/ffmpeg.exe", "bin/ffprobe.exe"))]:
        copy(args.tools_dir / file, tools / file)
    for name_in in TEMPLATE_FILES:
        if name_in.endswith(".cmd"):
            text = (TEMPLATES / name_in).read_text(encoding="utf-8")
            (stage / name_in).write_bytes(text.replace("\n", "\r\n").encode("ascii"))
        else:
            copy(TEMPLATES / name_in, stage / name_in)
    copy(ROOT / "requirements.txt", stage / "app/requirements.txt")
    upload_package_name = None
    if combined:
        upload_package_name = stage_upload_directory(
            package,
            work,
            upload_zip=args.upload_zip,
            previous_combined_zip=args.previous_combined_zip,
        )
        text = (TEMPLATES / "启动MuMu.cmd").read_text(encoding="ascii")
        (package / "启动MuMu.cmd").write_bytes(text.replace("\n", "\r\n").encode("ascii"))
    status = git("status", "--porcelain", "--untracked-files=all", "--",
                 "src", "web", "scripts/portable", "scripts/build_windows_portable.ps1", "requirements.txt")
    manifest = {"name": name, "version": version, "revision": git("rev-parse", "HEAD"),
                "working_tree_dirty": bool(git("status", "--porcelain")), "build_input_changes": status.splitlines(),
                "frontend": "web/package-lock.json / npm ci / npm run build", "python": PYTHON,
                "dependencies": dependencies, "scrcpy": "5.0.1", "ffmpeg": "9.0.2-full_build-www.gyan.dev",
                "upload_package": upload_package_name}
    (stage / "release.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    staged_zip = work / output.name
    archive_package(package, staged_zip)
    finish_package(staged_zip, output, args.upload_zip, args.previous_combined_zip)
    print(f"候选成品 {output}", flush=True)


if __name__ == "__main__":
    main()
