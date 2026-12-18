#!/usr/bin/env python3
"""Build and verify tinycorgi release archives from a prebuilt binary.

The ``build`` command reads the package version, lock hash, and license files
from ``--root`` (default: the current working directory), copies an externally
supplied binary into a versioned archive, and writes a sibling SHA-256 checksum
file. The ``verify`` command checks that external checksum, extracts the archive
into a clean temporary directory, validates its metadata and contents, installs
the binary into a temporary prefix, checks ``--version``, and uninstalls it.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path

import tomllib

NAME = "tinycorgi"
METADATA_NAME = "release-metadata.json"
NOTES_NAME = "RELEASE_NOTES.md"
LICENSE_NAMES = ("LICENSE-APACHE", "LICENSE-MIT")
METADATA_SCHEMA = "tinycorgi.release-metadata"
DEFAULT_OUTPUT = "dist"
HASH_CHUNK = 1024 * 1024
MAX_METADATA_BYTES = 1024 * 1024
MAX_CHECKSUM_BYTES = 4096
MAX_ARCHIVE_ENTRIES = 64
MAX_EXTRACTED_BYTES = 1024 * 1024 * 1024
HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")
VERSION_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z0-9.+-]{0,63}")
TARGET_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}")


class PackagingError(Exception):
    """Raised for invalid inputs or failed package verification."""


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            while chunk := stream.read(HASH_CHUNK):
                digest.update(chunk)
    except OSError as error:
        raise PackagingError(f"cannot read {path}: {error}") from error
    return digest.hexdigest()


def load_cargo_version(root: Path) -> str:
    manifest = root / "Cargo.toml"
    if manifest.is_symlink() or not manifest.is_file():
        raise PackagingError(f"Cargo.toml is missing from {root}")
    try:
        with manifest.open("rb") as stream:
            data = tomllib.load(stream)
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise PackagingError(f"Cargo.toml is unreadable: {error}") from error
    version = None
    workspace = data.get("workspace")
    if isinstance(workspace, dict):
        package = workspace.get("package")
        if isinstance(package, dict):
            version = package.get("version")
    if version is None:
        package = data.get("package")
        if isinstance(package, dict):
            version = package.get("version")
    if not isinstance(version, str):
        raise PackagingError("Cargo.toml does not define a package version")
    if not VERSION_RE.fullmatch(version):
        raise PackagingError(f"invalid package version in Cargo.toml: {version!r}")
    return version


def load_licenses(root: Path) -> dict[str, bytes]:
    licenses: dict[str, bytes] = {}
    for name in LICENSE_NAMES:
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise PackagingError(f"{name} is missing from {root}")
        try:
            data = path.read_bytes()
        except OSError as error:
            raise PackagingError(f"cannot read {name}: {error}") from error
        if not data:
            raise PackagingError(f"{name} is empty")
        licenses[name] = data
    return licenses


def load_lock_hash(root: Path) -> str:
    lock = root / "Cargo.lock"
    if lock.is_symlink() or not lock.is_file():
        raise PackagingError(f"Cargo.lock is missing from {root}")
    return sha256_file(lock)


def validate_git_id(value: object, label: str) -> str:
    if not isinstance(value, str) or not HEX40.fullmatch(value):
        raise PackagingError(f"{label} must be 40 lowercase hex characters")
    return value


def validate_target(value: object) -> str:
    if not isinstance(value, str) or not TARGET_RE.fullmatch(value):
        raise PackagingError(f"invalid target triple: {value!r}")
    return value


def resolve_git_id(root: Path, explicit: str | None, label: str, spec: str) -> str:
    if explicit is not None:
        return validate_git_id(explicit, label)
    try:
        completed = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--verify", spec],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PackagingError(f"cannot determine {label} with git: {error}") from error
    if completed.returncode != 0:
        detail = completed.stderr.strip()[:200]
        raise PackagingError(f"cannot determine {label} with git: {detail}")
    return validate_git_id(completed.stdout.strip(), label)


def detect_toolchain() -> str:
    try:
        completed = subprocess.run(
            ["rustc", "-vV"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PackagingError("--toolchain is required when rustc is unavailable") from error
    output = completed.stdout.strip()
    if completed.returncode != 0 or not output:
        raise PackagingError("--toolchain is required when rustc is unavailable")
    return output


def detect_target() -> str:
    try:
        completed = subprocess.run(
            ["rustc", "-vV"],
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired):
        completed = None
    if completed is not None and completed.returncode == 0:
        for line in completed.stdout.splitlines():
            if line.startswith("host: "):
                host = line[len("host: ") :].strip()
                if TARGET_RE.fullmatch(host):
                    return host
    system = platform.system().lower()
    machine = platform.machine().lower()
    if system == "linux":
        mapping = {"x86_64": "x86_64", "amd64": "x86_64", "aarch64": "aarch64", "arm64": "aarch64"}
        arch = mapping.get(machine)
        if arch is not None:
            return f"{arch}-unknown-linux-gnu"
    elif system == "windows":
        if machine in ("x86_64", "amd64"):
            return "x86_64-pc-windows-msvc"
        if machine in ("aarch64", "arm64"):
            return "aarch64-pc-windows-msvc"
    elif system == "darwin":
        if machine == "x86_64":
            return "x86_64-apple-darwin"
        if machine in ("arm64", "aarch64"):
            return "aarch64-apple-darwin"
    raise PackagingError("cannot determine target triple; pass --target")


def binary_filename(target: str) -> str:
    return f"{NAME}.exe" if "windows" in target else NAME


def resolve_format(target: str, requested: str) -> str:
    if requested == "auto":
        return "zip" if "windows" in target else "tar.gz"
    if requested not in ("zip", "tar.gz"):
        raise PackagingError(f"unsupported archive format: {requested}")
    return requested


def archive_base(version: str, target: str) -> str:
    return f"{NAME}-v{version}-{target}"


def archive_filename(version: str, target: str, archive_format: str) -> str:
    return f"{archive_base(version, target)}.{archive_format}"


def archive_stem(filename: str) -> str:
    if filename.endswith(".tar.gz"):
        return filename[: -len(".tar.gz")]
    if filename.endswith(".zip"):
        return filename[: -len(".zip")]
    raise PackagingError("archive name must end with .tar.gz or .zip")


def archive_format_from_name(filename: str) -> str:
    if filename.endswith(".tar.gz"):
        return "tar.gz"
    if filename.endswith(".zip"):
        return "zip"
    raise PackagingError("archive name must end with .tar.gz or .zip")


def release_notes(version: str, target: str, ref: str, binary_sha: str) -> str:
    binary = binary_filename(target)
    return (
        f"# {NAME} v{version} ({target})\n\n"
        f"This archive contains the {NAME} binary built from commit `{ref}`.\n\n"
        "Contents:\n"
        f"- `{binary}`\n"
        "- `LICENSE-APACHE`\n"
        "- `LICENSE-MIT`\n"
        f"- `{NOTES_NAME}`\n"
        f"- `{METADATA_NAME}`\n\n"
        "Verify the external SHA-256 checksum, then extract the archive and "
        f"place `{binary}` on your PATH.\n\n"
        f"Binary SHA-256: `{binary_sha}`\n\n"
        "Licensed under MIT OR Apache-2.0.\n"
    )


def metadata_document(
    *,
    version: str,
    target: str,
    archive_name: str,
    archive_format: str,
    ref: str,
    tree: str,
    toolchain: str,
    lock_sha: str,
    binary_sha: str,
) -> dict[str, object]:
    binary = binary_filename(target)
    files = sorted(
        [binary, *LICENSE_NAMES, NOTES_NAME, METADATA_NAME]
    )
    return {
        "schema": METADATA_SCHEMA,
        "schema_version": 1,
        "name": NAME,
        "version": version,
        "target": target,
        "archive": archive_name,
        "format": archive_format,
        "ref": ref,
        "tree": tree,
        "toolchain": toolchain,
        "lock_file": "Cargo.lock",
        "lock_sha256": lock_sha,
        "binary_file": binary,
        "binary_sha256": binary_sha,
        "files": files,
    }


def _deterministic_tar_info(name: str, *, mode: int, size: int = 0, directory: bool = False) -> tarfile.TarInfo:
    info = tarfile.TarInfo(name)
    if directory:
        info.type = tarfile.DIRTYPE
    info.mode = mode
    info.size = size
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    return info


def _write_tar_gz(
    destination: Path,
    base: str,
    entries: list[tuple[str, bytes | Path, int]],
) -> None:
    with tarfile.open(destination, "w:gz") as bundle:
        bundle.addfile(_deterministic_tar_info(base, mode=0o755, directory=True))
        for name, source, mode in entries:
            arcname = f"{base}/{name}"
            if isinstance(source, bytes):
                info = _deterministic_tar_info(arcname, mode=mode, size=len(source))
                bundle.addfile(info, io.BytesIO(source))
                continue
            size = source.stat().st_size
            info = _deterministic_tar_info(arcname, mode=mode, size=size)
            with source.open("rb") as stream:
                bundle.addfile(info, stream)


def _write_zip(
    destination: Path,
    base: str,
    entries: list[tuple[str, bytes | Path, int]],
) -> None:
    timestamp = (1980, 1, 1, 0, 0, 0)
    with zipfile.ZipFile(destination, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
        root_info = zipfile.ZipInfo(f"{base}/", date_time=timestamp)
        root_info.create_system = 3
        root_info.external_attr = (stat.S_IFDIR | 0o755) << 16
        root_info.compress_type = zipfile.ZIP_STORED
        bundle.writestr(root_info, b"")
        for name, source, mode in entries:
            info = zipfile.ZipInfo(f"{base}/{name}", date_time=timestamp)
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | mode) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            if isinstance(source, bytes):
                bundle.writestr(info, source)
                continue
            with source.open("rb") as stream, bundle.open(info, "w") as out:
                shutil.copyfileobj(stream, out, HASH_CHUNK)


def build_package(args: argparse.Namespace) -> tuple[Path, Path]:
    root = Path(args.root).resolve()
    if not root.is_dir():
        raise PackagingError(f"repository root not found: {args.root}")
    version = load_cargo_version(root)
    licenses = load_licenses(root)
    lock_sha = load_lock_hash(root)
    target = validate_target(args.target if args.target else detect_target())
    archive_format = resolve_format(target, args.format)
    binary_path = Path(args.binary)
    if not binary_path.is_absolute():
        binary_path = Path.cwd() / binary_path
    if not binary_path.is_file():
        raise PackagingError(f"binary not found: {args.binary}")
    if binary_path.stat().st_size == 0:
        raise PackagingError("binary is empty")
    binary_sha = sha256_file(binary_path)
    ref = resolve_git_id(root, args.ref, "ref", "HEAD")
    tree = resolve_git_id(root, args.tree, "tree", "HEAD^{tree}")
    toolchain = (args.toolchain if args.toolchain is not None else detect_toolchain()).strip()
    if not toolchain:
        raise PackagingError("toolchain metadata must not be empty")

    base = archive_base(version, target)
    archive_name = archive_filename(version, target, archive_format)
    metadata = metadata_document(
        version=version,
        target=target,
        archive_name=archive_name,
        archive_format=archive_format,
        ref=ref,
        tree=tree,
        toolchain=toolchain,
        lock_sha=lock_sha,
        binary_sha=binary_sha,
    )
    metadata_bytes = (
        json.dumps(metadata, indent=2, sort_keys=True, ensure_ascii=True) + "\n"
    ).encode("utf-8")
    notes_bytes = release_notes(version, target, ref, binary_sha).encode("utf-8")
    entries: list[tuple[str, bytes | Path, int]] = [
        (binary_filename(target), binary_path, 0o755),
        ("LICENSE-APACHE", licenses["LICENSE-APACHE"], 0o644),
        ("LICENSE-MIT", licenses["LICENSE-MIT"], 0o644),
        (NOTES_NAME, notes_bytes, 0o644),
        (METADATA_NAME, metadata_bytes, 0o644),
    ]
    output_dir = Path(args.output_dir) if args.output_dir else root / DEFAULT_OUTPUT
    output_dir.mkdir(parents=True, exist_ok=True)
    archive_path = output_dir / archive_name
    checksum_path = output_dir / f"{archive_name}.sha256"
    temporary = output_dir / f"{archive_name}.tmp"
    try:
        if archive_format == "tar.gz":
            _write_tar_gz(temporary, base, entries)
        else:
            _write_zip(temporary, base, entries)
        os.replace(temporary, archive_path)
    finally:
        if temporary.exists():
            temporary.unlink()
    archive_sha = sha256_file(archive_path)
    temporary_checksum = output_dir / f"{archive_name}.sha256.tmp"
    try:
        with temporary_checksum.open(
            "w", encoding="utf-8", newline="\n"
        ) as stream:
            stream.write(f"{archive_sha}  {archive_name}\n")
        os.replace(temporary_checksum, checksum_path)
    finally:
        if temporary_checksum.exists():
            temporary_checksum.unlink()
    return archive_path, checksum_path


def read_checksum(checksum_path: Path, archive_name: str, archive: Path) -> str:
    try:
        with checksum_path.open("rb") as stream:
            data = stream.read(MAX_CHECKSUM_BYTES + 1)
    except OSError as error:
        raise PackagingError(f"cannot read checksum file: {error}") from error
    if len(data) > MAX_CHECKSUM_BYTES:
        raise PackagingError("checksum file is too large")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise PackagingError(f"checksum file is not UTF-8: {error}") from error
    lines = text.splitlines()
    if len(lines) != 1:
        raise PackagingError("checksum file must contain exactly one line")
    parts = lines[0].split()
    if len(parts) != 2:
        raise PackagingError("checksum file must contain a digest and filename")
    digest, filename = parts
    if not HEX64.fullmatch(digest):
        raise PackagingError("checksum digest must be 64 lowercase hex characters")
    if filename.startswith("*"):
        filename = filename[1:]
    if filename != archive_name:
        raise PackagingError("checksum file names a different archive")
    actual = sha256_file(archive)
    if actual != digest:
        raise PackagingError("archive SHA-256 does not match checksum file")
    return actual


def _safe_member_parts(name: str) -> list[str]:
    if (
        not name
        or name.startswith("/")
        or "\\" in name
        or "\x00" in name
    ):
        raise PackagingError(f"unsafe archive path: {name!r}")
    parts = name.split("/")
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise PackagingError(f"unsafe archive path: {name!r}")
    return parts


def _extract_tar_gz(archive: Path, destination: Path) -> None:
    try:
        with tarfile.open(archive, "r:gz") as bundle:
            members = bundle.getmembers()
            if len(members) > MAX_ARCHIVE_ENTRIES:
                raise PackagingError("archive contains too many entries")
            seen: set[str] = set()
            total = 0
            for member in members:
                is_dir = member.isdir()
                raw_name = member.name
                if is_dir and raw_name.endswith("/"):
                    raw_name = raw_name[:-1]
                parts = _safe_member_parts(raw_name)
                key = "/".join(parts)
                if key in seen:
                    raise PackagingError(f"duplicate archive entry: {key}")
                seen.add(key)
                target = destination.joinpath(*parts)
                if is_dir:
                    if member.mode & ~0o777:
                        raise PackagingError(f"invalid directory mode for {key}")
                    target.mkdir(parents=True, exist_ok=True)
                    continue
                if not member.isfile():
                    raise PackagingError(f"unsupported archive entry type: {key}")
                if member.mode & ~0o777:
                    raise PackagingError(f"invalid file mode for {key}")
                if member.size < 0 or total + member.size > MAX_EXTRACTED_BYTES:
                    raise PackagingError("archive exceeds extracted size limit")
                total += member.size
                stream = bundle.extractfile(member)
                if stream is None:
                    raise PackagingError(f"cannot read archive entry: {key}")
                data = stream.read(member.size + 1)
                if len(data) != member.size:
                    raise PackagingError(f"truncated archive entry: {key}")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
                permission = stat.S_IMODE(member.mode) or 0o644
                os.chmod(target, permission)
    except PackagingError:
        raise
    except (OSError, tarfile.TarError, EOFError) as error:
        raise PackagingError(f"cannot extract archive: {error}") from error


def _extract_zip(archive: Path, destination: Path) -> None:
    try:
        with zipfile.ZipFile(archive) as bundle:
            infos = bundle.infolist()
            if len(infos) > MAX_ARCHIVE_ENTRIES:
                raise PackagingError("archive contains too many entries")
            seen: set[str] = set()
            total = 0
            for info in infos:
                is_dir = info.is_dir()
                raw_name = info.filename
                if is_dir and raw_name.endswith("/"):
                    raw_name = raw_name[:-1]
                parts = _safe_member_parts(raw_name)
                key = "/".join(parts)
                if key in seen:
                    raise PackagingError(f"duplicate archive entry: {key}")
                seen.add(key)
                if info.flag_bits & 0x1:
                    raise PackagingError("encrypted archive entries are not supported")
                mode = info.external_attr >> 16
                if mode:
                    file_type = stat.S_IFMT(mode)
                    if file_type == stat.S_IFLNK:
                        raise PackagingError("symlinks are not allowed in archives")
                    if file_type not in (0, stat.S_IFREG, stat.S_IFDIR):
                        raise PackagingError(f"unsupported archive entry type: {key}")
                    if file_type == stat.S_IFDIR and not is_dir:
                        raise PackagingError(f"invalid directory entry: {key}")
                    if file_type == stat.S_IFREG and is_dir:
                        raise PackagingError(f"invalid file entry: {key}")
                    if stat.S_IMODE(mode) & ~0o777:
                        raise PackagingError(f"invalid file mode for {key}")
                target = destination.joinpath(*parts)
                if is_dir:
                    target.mkdir(parents=True, exist_ok=True)
                    continue
                if info.file_size < 0 or total + info.file_size > MAX_EXTRACTED_BYTES:
                    raise PackagingError("archive exceeds extracted size limit")
                total += info.file_size
                with bundle.open(info, "r") as stream:
                    data = stream.read(info.file_size + 1)
                if len(data) != info.file_size:
                    raise PackagingError(f"truncated archive entry: {key}")
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
                permission = (stat.S_IMODE(mode) if mode else 0o644) or 0o644
                os.chmod(target, permission)
    except PackagingError:
        raise
    except (OSError, zipfile.BadZipFile, RuntimeError) as error:
        raise PackagingError(f"cannot extract archive: {error}") from error


def _expect_string(mapping: dict[str, object], key: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str):
        raise PackagingError(f"metadata field {key} must be a string")
    return value


def _expect_digest(mapping: dict[str, object], key: str) -> str:
    value = mapping.get(key)
    if not isinstance(value, str) or not HEX64.fullmatch(value):
        raise PackagingError(
            f"metadata field {key} must be 64 lowercase hex characters"
        )
    return value


def check_temporary_install(
    top: Path, binary_file: str, version: str, *, smoke: bool = False
) -> None:
    source = top / binary_file
    with tempfile.TemporaryDirectory(prefix="tinycorgi-install-") as scratch:
        base = Path(scratch)
        prefix = base / "prefix"
        bin_dir = prefix / "bin"
        bin_dir.mkdir(parents=True)
        installed = bin_dir / binary_file
        try:
            shutil.copy2(source, installed)
            executable = os.name == "nt" or os.access(installed, os.X_OK)
        except OSError as error:
            raise PackagingError(
                f"temporary install failed: {error}"
            ) from error
        if not executable:
            raise PackagingError("archive binary is not executable")
        work = base / "work"
        work.mkdir()
        try:
            completed = subprocess.run(
                [str(installed), "--version"],
                cwd=work,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise PackagingError(
                f"temporary install could not run --version: {error}"
            ) from error
        if completed.returncode != 0:
            detail = completed.stderr.strip().replace("\n", " ")[:300]
            raise PackagingError(
                f"installed binary --version exited {completed.returncode}: {detail}"
            )
        lines = completed.stdout.strip().splitlines()
        expected = f"{NAME} {version}"
        if not lines or lines[0].strip() != expected:
            observed = completed.stdout.strip()[:200]
            raise PackagingError(
                f"installed binary --version reported {observed!r}, expected {expected!r}"
            )
        if smoke:
            smoke_environment = os.environ.copy()
            for name in (
                "TINYCORGI_LEASE",
                "TINYCORGI_SOCKET",
                "TINYCORGI_DB",
                "TINYCORGI_BENCH_JOB_TRACE",
                "TINYCORGI_SLICE",
            ):
                smoke_environment.pop(name, None)
            try:
                smoke_result = subprocess.run(
                    [str(installed), "doctor", "--smoke", "--json"],
                    cwd=work,
                    env=smoke_environment,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=45,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                raise PackagingError(
                    f"installed binary doctor --smoke could not run: {error}"
                ) from error
            try:
                smoke_report = json.loads(smoke_result.stdout)
            except (TypeError, ValueError) as error:
                raise PackagingError(
                    f"doctor --smoke did not return JSON: {error}"
                ) from error
            if (
                smoke_result.returncode != 0
                or not isinstance(smoke_report, dict)
                or smoke_report.get("schema") != "tinycorgi.doctor.smoke"
                or smoke_report.get("status") != "passed"
                or smoke_report.get("lease_verified") is not True
                or smoke_report.get("cleanup_verified") is not True
            ):
                detail = smoke_result.stderr.strip().replace("\n", " ")[:300]
                raise PackagingError(
                    f"installed binary doctor --smoke failed: "
                    f"{smoke_report!r} {detail}"
                )
        try:
            installed.unlink()
        except OSError as error:
            raise PackagingError(f"temporary uninstall failed: {error}") from error
        if installed.exists():
            raise PackagingError("temporary uninstall left the binary behind")
        try:
            bin_dir.rmdir()
            prefix.rmdir()
        except OSError as error:
            raise PackagingError(
                f"temporary uninstall left directories behind: {error}"
            ) from error


def validate_package(
    *,
    top: Path,
    archive: Path,
    archive_format: str,
    root: Path,
    root_version: str,
    root_lock_sha: str,
    root_licenses: dict[str, bytes],
    expected_target: str | None,
) -> dict[str, object]:
    metadata_path = top / METADATA_NAME
    if metadata_path.is_symlink() or not metadata_path.is_file():
        raise PackagingError("archive is missing release metadata")
    try:
        raw_metadata = metadata_path.read_bytes()
    except OSError as error:
        raise PackagingError(f"cannot read release metadata: {error}") from error
    if len(raw_metadata) > MAX_METADATA_BYTES:
        raise PackagingError("release metadata is too large")
    try:
        decoded = json.loads(raw_metadata.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PackagingError(f"release metadata is invalid: {error}") from error
    if not isinstance(decoded, dict):
        raise PackagingError("release metadata must be a JSON object")
    metadata: dict[str, object] = decoded
    if _expect_string(metadata, "schema") != METADATA_SCHEMA:
        raise PackagingError("release metadata schema is not supported")
    schema_version = metadata.get("schema_version")
    if type(schema_version) is not int or schema_version != 1:
        raise PackagingError("release metadata schema_version must be 1")
    if _expect_string(metadata, "name") != NAME:
        raise PackagingError("release metadata name does not match")
    version = _expect_string(metadata, "version")
    if not VERSION_RE.fullmatch(version):
        raise PackagingError("release metadata version is invalid")
    if version != root_version:
        raise PackagingError(
            f"release version {version} does not match Cargo.toml version {root_version}"
        )
    target = validate_target(_expect_string(metadata, "target"))
    if expected_target is not None and target != expected_target:
        raise PackagingError(
            f"release target {target} does not match expected target {expected_target}"
        )
    if _expect_string(metadata, "archive") != archive.name:
        raise PackagingError("release metadata archive does not match filename")
    if _expect_string(metadata, "format") != archive_format:
        raise PackagingError("release metadata format does not match archive")
    ref = validate_git_id(_expect_string(metadata, "ref"), "metadata ref")
    validate_git_id(_expect_string(metadata, "tree"), "metadata tree")
    toolchain = _expect_string(metadata, "toolchain")
    if not toolchain.strip():
        raise PackagingError("release metadata toolchain is empty")
    if _expect_string(metadata, "lock_file") != "Cargo.lock":
        raise PackagingError("release metadata lock_file must be Cargo.lock")
    if metadata.get("lock_sha256") != root_lock_sha:
        raise PackagingError("lock SHA-256 does not match Cargo.lock")
    binary_file = _expect_string(metadata, "binary_file")
    if binary_file != binary_filename(target):
        raise PackagingError("release metadata binary_file does not match target")
    binary_path = top / binary_file
    if binary_path.is_symlink() or not binary_path.is_file():
        raise PackagingError("archive is missing the binary")
    binary_sha = sha256_file(binary_path)
    if metadata.get("binary_sha256") != binary_sha:
        raise PackagingError("binary SHA-256 does not match metadata")

    expected_files = {
        binary_file,
        *LICENSE_NAMES,
        NOTES_NAME,
        METADATA_NAME,
    }
    listed = metadata.get("files")
    if not isinstance(listed, list) or not all(
        isinstance(item, str) for item in listed
    ):
        raise PackagingError("release metadata files must be a list of names")
    if listed != sorted(expected_files):
        raise PackagingError("release metadata files list is inconsistent")
    actual_files: set[str] = set()
    for child in top.iterdir():
        if child.is_symlink() or not child.is_file():
            raise PackagingError(f"unexpected archive entry: {child.name}")
        actual_files.add(child.name)
    if actual_files != expected_files:
        raise PackagingError(
            f"archive contents mismatch: expected {sorted(expected_files)}, "
            f"got {sorted(actual_files)}"
        )

    for name, expected in root_licenses.items():
        license_path = top / name
        try:
            actual = license_path.read_bytes()
        except OSError as error:
            raise PackagingError(f"cannot read {name}: {error}") from error
        if actual != expected:
            raise PackagingError(f"{name} does not match the repository license")
    notes_path = top / NOTES_NAME
    try:
        notes = notes_path.read_bytes().decode("utf-8")
    except (OSError, UnicodeDecodeError) as error:
        raise PackagingError(f"cannot read release notes: {error}") from error
    expected_notes = release_notes(version, target, ref, binary_sha)
    if notes != expected_notes:
        raise PackagingError("release notes do not match metadata")
    return metadata


def verify_native(top: Path, metadata: dict[str, object], previous: Path, receipt: Path) -> None:
    if receipt.exists():
        raise PackagingError("native receipt already exists")
    previous = previous.resolve(strict=True)
    previous_sha = sha256_file(previous)
    if previous_sha == metadata["binary_sha256"]:
        raise PackagingError("upgrade requires two distinct binaries")
    if metadata["target"] != detect_target():
        raise PackagingError("native verification requires the host target")
    binary = top / _expect_string(metadata, "binary_file")
    with tempfile.TemporaryDirectory(prefix="tinycorgi-check-") as work:
        report = Path(work) / "native.json"
        try:
            subprocess.run(
                [sys.executable, "-B", str(Path(__file__).with_name("native_check.py")),
                 "--binary", str(binary), "--previous", str(previous), "--receipt", str(report)],
                check=True,
            )
            result = json.loads(report.read_text(encoding="utf-8"))
        except (subprocess.CalledProcessError, ValueError) as error:
            raise PackagingError(f"native verification failed: {error}") from error
    system = platform.system().lower()
    identity = {
        "platform": "macos" if system == "darwin" else system,
        "version": metadata["version"],
        "binary_sha256": metadata["binary_sha256"],
        "previous_sha256": previous_sha,
    }
    if not isinstance(result, dict) or result.get("native") is not True:
        raise PackagingError("expected a native receipt")
    if any(result.get(key) != value for key, value in identity.items()):
        raise PackagingError("native receipt does not match host or binaries")
    checks = result.get("checks")
    required = (
        "cancel",
        "reclaim_after_client_loss",
        "lock_release",
        "preset_profiles",
        "working_directory",
        "upgrade_compat",
    )
    if not isinstance(checks, dict) or any(checks.get(key) is not True for key in required):
        raise PackagingError("native receipt lacks a successful lifecycle check")
    cleanup = result.get("cleanup")
    if (not isinstance(cleanup, dict) or cleanup.get("daemons_stopped") is not True
            or cleanup.get("temp_removed") is not True or cleanup.get("residual_work") is not False):
        raise PackagingError("native cleanup is incomplete")
    previous_version = _expect_string(result, "previous_version")
    if not VERSION_RE.fullmatch(previous_version):
        raise PackagingError("invalid baseline version")
    record = {
        **metadata,
        **identity,
        "schema": "tinycorgi.native-verification",
        "native": True,
        "previous_version": previous_version,
        "cleanup": cleanup,
        "checks": {key: checks[key] for key in required},
    }
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump(record, stream, indent=2)
        stream.write("\n")


def verify_package(args: argparse.Namespace) -> dict[str, object]:
    if (args.previous is None) != (args.receipt is None):
        raise PackagingError("--previous and --receipt must be supplied together")
    root = Path(args.root).resolve()
    if not root.is_dir():
        raise PackagingError(f"repository root not found: {args.root}")
    root_version = load_cargo_version(root)
    root_lock_sha = load_lock_hash(root)
    root_licenses = load_licenses(root)
    expected_target: str | None = None
    if args.target is not None:
        expected_target = validate_target(args.target)
    if args.archive is not None:
        archive = Path(args.archive)
    else:
        if expected_target is None:
            expected_target = validate_target(detect_target())
        archive_format = resolve_format(expected_target, args.format)
        output_dir = (
            Path(args.output_dir) if args.output_dir else root / DEFAULT_OUTPUT
        )
        archive = output_dir / archive_filename(
            root_version, expected_target, archive_format
        )
    if not archive.is_file():
        raise PackagingError(f"archive not found: {archive}")
    archive_format = archive_format_from_name(archive.name)
    checksum_path = (
        Path(args.checksum)
        if args.checksum
        else archive.with_name(f"{archive.name}.sha256")
    )
    if not checksum_path.is_file():
        raise PackagingError(f"checksum file not found: {checksum_path}")
    read_checksum(checksum_path, archive.name, archive)
    base = archive_stem(archive.name)

    with tempfile.TemporaryDirectory(prefix="tinycorgi-verify-") as scratch:
        destination = Path(scratch) / "extract"
        destination.mkdir()
        if archive_format == "tar.gz":
            _extract_tar_gz(archive, destination)
        else:
            _extract_zip(archive, destination)
        entries = list(destination.iterdir())
        if len(entries) != 1 or entries[0].is_symlink() or not entries[0].is_dir():
            raise PackagingError("archive must contain exactly one top-level directory")
        top = entries[0]
        if top.name != base:
            raise PackagingError(
                "archive top-level directory does not match the archive name"
            )
        metadata = validate_package(
            top=top,
            archive=archive,
            archive_format=archive_format,
            root=root,
            root_version=root_version,
            root_lock_sha=root_lock_sha,
            root_licenses=root_licenses,
            expected_target=expected_target,
        )
        check_temporary_install(
            top,
            _expect_string(metadata, "binary_file"),
            _expect_string(metadata, "version"),
            smoke=args.smoke,
        )
        if args.previous is not None:
            verify_native(top, metadata, Path(args.previous), Path(args.receipt))
        return metadata


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Build or verify tinycorgi release archives from a prebuilt binary."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    build = subparsers.add_parser(
        "build",
        help="package a prebuilt binary with licenses, notes, and metadata",
    )
    build.add_argument("--root", default=".", help="public repository root (default: cwd)")
    build.add_argument("--binary", required=True, help="path to the prebuilt binary")
    build.add_argument("--target", help="Rust target triple (default: rustc host)")
    build.add_argument(
        "--format",
        choices=("auto", "tar.gz", "zip"),
        default="auto",
        help="archive format (default: zip for Windows, tar.gz otherwise)",
    )
    build.add_argument("--ref", help="40-character commit SHA (default: git HEAD)")
    build.add_argument("--tree", help="40-character tree SHA (default: git HEAD^{tree})")
    build.add_argument("--toolchain", help="toolchain description (default: rustc -vV)")
    build.add_argument(
        "--output-dir",
        help=f"output directory (default: <root>/{DEFAULT_OUTPUT})",
    )

    verify = subparsers.add_parser(
        "verify",
        help="verify checksum, extract, test temporary install and uninstall",
    )
    verify.add_argument("--root", default=".", help="public repository root (default: cwd)")
    verify.add_argument("--archive", help="archive path (default: derive from target)")
    verify.add_argument("--checksum", help="external checksum path (default: <archive>.sha256)")
    verify.add_argument("--target", help="expected Rust target triple")
    verify.add_argument("--previous", help="previous native binary for upgrade and rollback checks")
    verify.add_argument("--receipt", help="new JSON file for native check results and package identity")
    verify.add_argument(
        "--smoke",
        action="store_true",
        help="run doctor --smoke on the extracted installed binary",
    )
    verify.add_argument(
        "--format",
        choices=("auto", "tar.gz", "zip"),
        default="auto",
        help="archive format when deriving the archive path",
    )
    verify.add_argument(
        "--output-dir",
        help=f"archive directory when deriving the path (default: <root>/{DEFAULT_OUTPUT})",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "build":
            archive, checksum = build_package(args)
            print(f"Packaged {archive}")
            print(f"Checksum {checksum}")
        else:
            metadata = verify_package(args)
            print(
                f"Verified {metadata['archive']} "
                f"({metadata['version']}, {metadata['target']})"
            )
            print("Temporary install --version passed and was uninstalled")
    except PackagingError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except OSError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
