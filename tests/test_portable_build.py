"""用小型 ZIP 验证正式制包的最后一道核对和成品移入。"""
import json
from pathlib import Path
from zipfile import ZipFile

import pytest

from scripts.portable.build import (
    COMBINED_ROOT,
    PYTHON,
    ROOT,
    TEMPLATES,
    finish_package,
    is_portable_app_file,
    resolve_runtime_cache,
    stage_upload_directory,
    wheelhouse_matches_lock,
)


UPLOAD = {"release.json": b'{"release":"fixture.6"}', "bin/core.dat": b"abc"}


def write_zip(path, files):
    path.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(path, "x") as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return path


def upload_zip(directory, files):
    return write_zip(directory / "upload.zip", {"配套包/" + k: v for k, v in files.items()})


def combined_zip(path, files, name):
    entries = {f"{COMBINED_ROOT}/上传/{k}": v for k, v in files.items()}
    entries[f"{COMBINED_ROOT}/录播/release.json"] = json.dumps({"name": name, "upload_package": "upload.zip"})
    return write_zip(path, entries)


@pytest.mark.parametrize("reuse", [False, True], ids=["specified", "reuse"])
def test_matching_upload_is_published(tmp_path, capsys, reuse):
    source = upload_zip(tmp_path, UPLOAD)
    staged = combined_zip(tmp_path / "work/new.zip", UPLOAD, "test.8")
    previous = combined_zip(tmp_path / "prior.zip", UPLOAD, "test.7") if reuse else None
    output = tmp_path / "dist/new.zip"
    finish_package(staged, output, source, previous)
    assert output.is_file() and not staged.exists()
    log = capsys.readouterr().out
    assert "本次输入核对通过 upload.zip，2 个文件" in log
    assert "配套上传版本 fixture.6" in log
    assert ("已验证沿用上一版" in log) == reuse
    if reuse:
        assert "prior.zip （test.7）" in log


@pytest.mark.parametrize(("files", "problem"), [
    ({"release.json": UPLOAD["release.json"]}, "新成品缺少 bin/core.dat"),
    ({**UPLOAD, "extra": b""}, "新成品多出 extra"),
    ({**UPLOAD, "bin/core.dat": b"abX"}, "文件内容不同 bin/core.dat"),
])
def test_input_difference_keeps_staged_zip(tmp_path, files, problem):
    source = upload_zip(tmp_path, UPLOAD)
    staged = combined_zip(tmp_path / "work/new.zip", files, "test.8")
    output = tmp_path / "dist/new.zip"
    with pytest.raises(ValueError) as failure:
        finish_package(staged, output, source)
    assert "本次输入核对失败" in str(failure.value) and problem in str(failure.value)
    assert staged.is_file() and not output.exists()


def test_same_name_same_size_substitution_is_rejected(tmp_path, capsys):
    # 差异落在第二个读取块，两个来源 ZIP 同名且等长。
    prefix = b"A" * (1024 * 1024)
    old_files = {**UPLOAD, "bin/core.dat": prefix + b"B"}
    new_files = {**UPLOAD, "bin/core.dat": prefix + b"C"}
    old_source = upload_zip(tmp_path / "old", old_files)
    source = upload_zip(tmp_path / "new", new_files)
    assert source.name == old_source.name and source.stat().st_size == old_source.stat().st_size
    previous = combined_zip(tmp_path / "previous.zip", old_files, "test.7")
    staged = combined_zip(tmp_path / "work/new.zip", new_files, "test.8")
    output = tmp_path / "dist/new.zip"
    with pytest.raises(ValueError) as failure:
        finish_package(staged, output, source, previous)
    assert "本次输入核对通过" in capsys.readouterr().out
    assert "上一版对照失败" in str(failure.value) and "bin/core.dat" in str(failure.value)
    assert staged.is_file() and not output.exists()


@pytest.mark.parametrize("exists", [True, False], ids=["damaged", "missing"])
def test_unreadable_previous_zip_prevents_publication(tmp_path, exists):
    source = upload_zip(tmp_path, UPLOAD)
    staged = combined_zip(tmp_path / "work/new.zip", UPLOAD, "test.8")
    previous = tmp_path / "broken.zip"
    if exists:
        previous.write_bytes(b"damaged")
    output = tmp_path / "dist/new.zip"
    with pytest.raises(ValueError, match="上一版对照失败") as failure:
        finish_package(staged, output, source, previous)
    assert previous.name in str(failure.value) and staged.is_file() and not output.exists()


def test_standalone_package_is_published(tmp_path):
    staged = write_zip(tmp_path / "work/recorder.zip", {"录播/release.json": b"{}"})
    output = tmp_path / "dist/recorder.zip"
    finish_package(staged, output)
    with ZipFile(output) as archive:
        assert archive.read("录播/release.json") == b"{}"
    assert not staged.exists()


def test_portable_lock_and_whitelist_include_companion_assets():
    lock_lines = {
        line.strip().lower().replace("_", "-")
        for line in (TEMPLATES / "requirements-win311.lock").read_text(encoding="utf-8").splitlines()
        if line.strip()
    }
    lock_names = {line.partition("==")[0] for line in lock_lines}
    assert {"websockets", "protobuf", "quickjs"} <= lock_names

    req_text = (ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
    for pkg in ("websockets", "protobuf", "quickjs"):
        assert pkg in req_text

    companion_py_files = sorted((ROOT / "src/companion").glob("*.py"))
    assert len(companion_py_files) >= 8
    for py_file in companion_py_files:
        assert is_portable_app_file(py_file.relative_to(ROOT))

    for vendor_name in ("webcast.pb", "webcast_signature.js", "abogus.py", "NOTICE.md", "LICENSE"):
        vendor_file = ROOT / "src/mvp/vendor" / vendor_name
        assert vendor_file.is_file(), f"缺少便携包 vendor 文件：{vendor_name}"
        assert is_portable_app_file(vendor_file.relative_to(ROOT))

    assert not is_portable_app_file(Path("src/companion/scratch.txt"))
    assert not is_portable_app_file(Path("src/mvp/vendor/unexpected.bin"))


def test_origin_package_and_lock():
    for path in (ROOT / "requirements.txt", TEMPLATES / "requirements-win311.lock"):
        assert "av==13.1.0" in path.read_text(encoding="utf-8").splitlines()
    modules = list((ROOT / "src/origin_stream").glob("*.py"))
    assert {"manager", "finalizer_process", "timeline"} <= {m.stem for m in modules}
    assert all(is_portable_app_file(m.relative_to(ROOT)) for m in modules)
    assert not is_portable_app_file(Path("src/origin_stream/sample.flv"))
    assert not is_portable_app_file(Path("src/origin_stream/work/example.py"))


def _write_fake_wheel(directory: Path, pkg_name: str, version: str) -> Path:
    dist_name = pkg_name.replace("-", "_")
    wheel_path = directory / f"{dist_name}-{version}-py3-none-any.whl"
    write_zip(wheel_path, {
        f"{dist_name}-{version}.dist-info/METADATA": f"Metadata-Version: 2.1\nName: {pkg_name}\nVersion: {version}\n".encode("utf-8"),
    })
    return wheel_path


def test_t153_build_cache_auto_detect_embed_and_wheelhouse(tmp_path, capsys):
    cache_dir = tmp_path / "build_cache"
    lock_file = tmp_path / "lock.txt"
    lock_file.write_text("demo_pkg==1.2.3\nother-lib==4.5.0\n", encoding="utf-8")

    # 缓存目录为空时返回 None
    assert resolve_runtime_cache(None, None, lock_path=lock_file, cache_dir=cache_dir) == (None, None)

    # 损坏的嵌入式 ZIP 与不完整 wheelhouse 均不被误命中
    bad_embed = cache_dir / f"python-{PYTHON}-embed-amd64.zip"
    bad_embed.parent.mkdir(parents=True, exist_ok=True)
    bad_embed.write_bytes(b"not-a-zip")
    wheel_dir = cache_dir / "wheelhouse"
    _write_fake_wheel(wheel_dir, "demo-pkg", "1.2.3")
    assert not wheelhouse_matches_lock(wheel_dir, lock_file)
    assert resolve_runtime_cache(None, None, lock_path=lock_file, cache_dir=cache_dir) == (None, None)

    # 补全有效嵌入式 ZIP 与全部锁定 wheel 后自动离线命中
    bad_embed.unlink()
    valid_embed = write_zip(bad_embed, {"python.exe": b"stub"})
    _write_fake_wheel(wheel_dir, "other_lib", "4.5.0")
    assert wheelhouse_matches_lock(wheel_dir, lock_file)
    got_embed, got_wheels = resolve_runtime_cache(None, None, lock_path=lock_file, cache_dir=cache_dir)
    assert got_embed == valid_embed and got_wheels == wheel_dir
    out = capsys.readouterr().out
    assert "复用本地嵌入式 Python 缓存" in out
    assert "复用本地 wheel 缓存" in out

    # 显式传参优先级高于自动缓存
    explicit_embed = tmp_path / "custom.zip"
    explicit_wh = tmp_path / "custom_wh"
    assert resolve_runtime_cache(explicit_embed, explicit_wh, lock_path=lock_file, cache_dir=cache_dir) == (
        explicit_embed,
        explicit_wh,
    )


def test_t153_previous_combined_only_reuses_upload_and_verifies_byte_for_byte(tmp_path, capsys):
    full_upload = {
        "release.json": b'{"release":"fixture.9"}',
        "runtime/python.exe": b"MZstub",
        "runtime/Lib/site-packages/upload_platform/portable_control.py": b"# ok\n",
        "bin/core.dat": b"payload-bytes-1234",
    }
    previous = combined_zip(tmp_path / "prev76.zip", full_upload, "test.76")
    package_dir = tmp_path / "pkg"
    work_dir = tmp_path / "work"
    package_dir.mkdir()
    work_dir.mkdir()

    # 仅传 previous_combined_zip 提取上传目录并保留原 upload_package 元数据
    pkg_name = stage_upload_directory(package_dir, work_dir, previous_combined_zip=previous)
    assert pkg_name == "upload.zip"
    assert (package_dir / "上传/bin/core.dat").read_bytes() == b"payload-bytes-1234"
    assert (package_dir / "上传/runtime/python.exe").read_bytes() == b"MZstub"

    # finish_package 仅凭 previous_combined_zip 逐字节核验并通过
    staged = combined_zip(tmp_path / "work/new77.zip", full_upload, "test.77")
    output = tmp_path / "dist/new77.zip"
    finish_package(staged, output, upload_zip=None, previous_combined_zip=previous)
    assert output.is_file() and not staged.exists()
    out = capsys.readouterr().out
    assert "配套上传版本 fixture.9" in out
    assert "上一版对照通过 prev76.zip （test.76），4 个文件" in out
    assert "已验证沿用上一版" in out

    # 篡改单个字节仍被上一版对照拦截，保留暂存包
    tampered = combined_zip(
        tmp_path / "work/bad77.zip",
        {**full_upload, "bin/core.dat": b"payload-bytes-9999"},
        "test.77",
    )
    bad_output = tmp_path / "dist/bad77.zip"
    with pytest.raises(ValueError, match="上一版对照失败"):
        finish_package(tampered, bad_output, upload_zip=None, previous_combined_zip=previous)
    assert tampered.is_file() and not bad_output.exists()

    # 缺少上传核心文件的坏上一版整合包在提取阶段即被拒绝
    incomplete_prev = combined_zip(tmp_path / "incomplete.zip", {"release.json": b'{"release":"x"}'}, "test.75")
    with pytest.raises(ValueError, match="上传目录不完整"):
        stage_upload_directory(tmp_path / "pkg2", tmp_path / "work2", previous_combined_zip=incomplete_prev)
