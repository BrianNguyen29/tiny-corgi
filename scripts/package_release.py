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
RELEASE_VERSION_RE = re.compile(
    r"^(0|[1-9][0-9]*)"
    r"\.(0|[1-9][0-9]*)"
    r"\.(0|[1-9][0-9]*)"
    r"(?:-((?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)"
    r"(?:\.(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?"
    r"(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$"
)
RUN_NUMBER_RE = re.compile(r"[0-9]{1,20}")
RELEASE_TARGETS = (
    "x86_64-unknown-linux-gnu",
    "x86_64-pc-windows-msvc",
    "aarch64-apple-darwin",
)
TARGET_PLATFORMS = {
    "x86_64-unknown-linux-gnu": "linux",
    "x86_64-pc-windows-msvc": "windows",
    "aarch64-apple-darwin": "macos",
}
PLATFORMS = ("linux", "windows", "macos")
PLATFORM_TARGETS = {platform: target for target, platform in TARGET_PLATFORMS.items()}
REQUIRED_NATIVE_CHECKS = (
    "cancel",
    "reclaim_after_client_loss",
    "lock_release",
    "preset_profiles",
    "working_directory",
    "upgrade_compat",
)
REQUIRED_RC_CHECKS = (
    "cancel",
    "reclaim_after_client_loss",
    "lock_release",
    "upgrade_compat",
)
NATIVE_SCHEMA = "tinycorgi.native-verification"
MATRIX_SCHEMA = "tinycorgi.native-lifecycle-matrix"
RC_EVIDENCE_SCHEMA = "tinycorgi.rc-evidence"
STABLE_GATE_SCHEMA = "tinycorgi.stable-gate"
PROVENANCE_SCHEMA = "tinycorgi.release-provenance"
PROVENANCE_SCHEMA_VERSION = 1
RELEASE_WORKFLOW = ".github/workflows/release.yml"
RELEASE_NOTES_NAME = NOTES_NAME
PROVENANCE_NAME = "release-provenance.json"
CHECKSUMS_NAME = "SHA256SUMS"
MATRIX_NAME = "native-lifecycle-matrix.json"
STABLE_GATE_NAME = "stable-gate.json"
RC_EVIDENCE_NAME = "rc-evidence.json"
MAX_RECEIPT_BYTES = 1024 * 1024
MAX_RECEIPTS = 16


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


def parse_release_tag(tag: object) -> str:
    if not isinstance(tag, str) or not tag.startswith("v") or len(tag) > 80:
        raise PackagingError("release tag must have the form v<version>")
    version = tag[1:]
    match = RELEASE_VERSION_RE.fullmatch(version)
    if match is None:
        raise PackagingError(f"release tag does not name a semantic version: {tag!r}")
    return version


def release_channel(version: str) -> str:
    match = RELEASE_VERSION_RE.fullmatch(version)
    if match is None:
        raise PackagingError(f"invalid release version: {version!r}")
    prerelease = match.group(4)
    if prerelease is None:
        return "stable"
    first = prerelease.split(".", 1)[0]
    return "beta" if first == "beta" else "prerelease"


def validate_run_number(value: object, label: str) -> str:
    if not isinstance(value, str) or not RUN_NUMBER_RE.fullmatch(value):
        raise PackagingError(f"{label} must be a positive decimal run number")
    if int(value) <= 0:
        raise PackagingError(f"{label} must be a positive decimal run number")
    return value


def _git(root: Path, *arguments: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ["git", "-C", str(root), *arguments],
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PackagingError(f"git {' '.join(arguments)} failed: {error}") from error


def _git_output(root: Path, *arguments: str) -> str:
    completed = _git(root, *arguments)
    if completed.returncode != 0:
        detail = completed.stderr.strip().replace("\n", " ")[:300]
        raise PackagingError(f"git {' '.join(arguments)} failed: {detail}")
    return completed.stdout.strip()


def verify_release_source(
    root: Path,
    *,
    tag: str | None = None,
    ref: str | None = None,
    tree: str | None = None,
    require_clean: bool = True,
) -> dict[str, str]:
    """Bind tag, Cargo package version, commit, tree, and checked-out files."""
    root = root.resolve()
    if not root.is_dir():
        raise PackagingError(f"repository root not found: {root}")
    version = load_cargo_version(root)
    resolved_ref = validate_git_id(ref, "ref") if ref is not None else None
    resolved_tree = validate_git_id(tree, "tree") if tree is not None else None
    resolved_tag: str | None = None
    if tag is not None:
        tag_version = parse_release_tag(tag)
        if tag_version != version:
            raise PackagingError(
                f"release tag {tag} names version {tag_version}, "
                f"but Cargo.toml has version {version}"
            )
        resolved_tag = tag
        tag_ref = _git_output(
            root, "rev-parse", "--verify", f"refs/tags/{tag}^{{commit}}"
        )
        validate_git_id(tag_ref, "tag commit")
        if resolved_ref is not None and resolved_ref != tag_ref:
            raise PackagingError(
                f"release tag {tag} points to {tag_ref}, not requested commit {resolved_ref}"
            )
        resolved_ref = tag_ref
        manifest_text = _git_output(root, "show", f"{resolved_ref}:Cargo.toml")
        try:
            data = tomllib.loads(manifest_text)
        except tomllib.TOMLDecodeError as error:
            raise PackagingError(f"tagged Cargo.toml is unreadable: {error}") from error
        tagged_version = None
        workspace = data.get("workspace")
        if isinstance(workspace, dict) and isinstance(workspace.get("package"), dict):
            tagged_version = workspace["package"].get("version")
        if tagged_version is None and isinstance(data.get("package"), dict):
            tagged_version = data["package"].get("version")
        if tagged_version != version:
            raise PackagingError(
                f"tagged Cargo.toml version {tagged_version!r} "
                f"does not match checked source version {version}"
            )
    if resolved_ref is None:
        resolved_ref = validate_git_id(_git_output(root, "rev-parse", "--verify", "HEAD"), "ref")
    head = _git_output(root, "rev-parse", "--verify", "HEAD")
    if head != resolved_ref:
        raise PackagingError(
            f"checked out HEAD {head} does not match release commit {resolved_ref}"
        )
    actual_tree = validate_git_id(
        _git_output(root, "rev-parse", "--verify", f"{resolved_ref}^{{tree}}"), "tree"
    )
    if resolved_tree is not None and resolved_tree != actual_tree:
        raise PackagingError(
            f"checked out tree {actual_tree} does not match requested tree {resolved_tree}"
        )
    resolved_tree = actual_tree
    for name in ("Cargo.toml", "Cargo.lock", *LICENSE_NAMES):
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise PackagingError(f"{name} is missing from {root}")
        working_hash = _git_output(root, "hash-object", "--no-filters", name)
        committed_hash = _git_output(root, "rev-parse", f"{resolved_ref}:{name}")
        if working_hash != committed_hash:
            raise PackagingError(
                f"checked source file {name} differs from release commit {resolved_ref}"
            )
    if require_clean:
        status = _git_output(root, "status", "--porcelain", "--untracked-files=no")
        if status:
            raise PackagingError("release source working tree has tracked modifications")
    return {
        "version": version,
        "tag": resolved_tag or "",
        "channel": release_channel(version),
        "ref": resolved_ref,
        "tree": resolved_tree,
    }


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
    tag: str | None = None,
    channel: str | None = None,
    run_id: str | None = None,
    run_attempt: str | None = None,
) -> dict[str, object]:
    binary = binary_filename(target)
    files = sorted(
        [binary, *LICENSE_NAMES, NOTES_NAME, METADATA_NAME]
    )
    metadata: dict[str, object] = {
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
    if tag is not None:
        metadata["tag"] = tag
        metadata["channel"] = channel if channel is not None else release_channel(version)
    if run_id is not None:
        metadata["run_id"] = run_id
    if run_attempt is not None:
        metadata["run_attempt"] = run_attempt
    return metadata


def _validate_release_inputs(
    *,
    version: str,
    tag: str | None,
    run_id: str | None,
    run_attempt: str | None,
) -> tuple[str | None, str | None, str | None, str | None]:
    channel = None
    resolved_tag = None
    if tag is not None:
        tag_version = parse_release_tag(tag)
        if tag_version != version:
            raise PackagingError(
                f"release tag {tag} does not match package version {version}"
            )
        resolved_tag = tag
        channel = release_channel(version)
    if (run_id is None) != (run_attempt is None):
        raise PackagingError("--run-id and --run-attempt must be supplied together")
    if run_id is not None:
        run_id = validate_run_number(run_id, "run id")
        run_attempt = validate_run_number(run_attempt, "run attempt")
    return resolved_tag, channel, run_id, run_attempt


def _check_metadata_release_fields(
    metadata: dict[str, object],
    *,
    version: str,
    expected_tag: str | None,
    expected_channel: str | None,
    expected_run_id: str | None,
    expected_run_attempt: str | None,
) -> tuple[str | None, str | None, str | None, str | None]:
    raw_tag = metadata.get("tag")
    raw_channel = metadata.get("channel")
    raw_run_id = metadata.get("run_id")
    raw_run_attempt = metadata.get("run_attempt")
    tag = None
    channel = None
    if raw_tag is not None or raw_channel is not None:
        if not isinstance(raw_tag, str):
            raise PackagingError("release metadata tag must be a string")
        if not isinstance(raw_channel, str):
            raise PackagingError("release metadata channel must be a string")
        tag = raw_tag
        channel = raw_channel
        if parse_release_tag(tag) != version:
            raise PackagingError("release metadata tag does not match version")
        if channel != release_channel(version):
            raise PackagingError("release metadata channel does not match version")
        if expected_tag is not None and tag != expected_tag:
            raise PackagingError(
                f"release metadata tag {tag} does not match expected tag {expected_tag}"
            )
        if expected_channel is not None and channel != expected_channel:
            raise PackagingError(
                f"release metadata channel {channel} does not match expected {expected_channel}"
            )
    elif expected_tag is not None:
        raise PackagingError("release metadata is missing the release tag")
    run_id = None
    run_attempt = None
    if raw_run_id is not None or raw_run_attempt is not None:
        run_id = validate_run_number(raw_run_id, "metadata run_id")
        run_attempt = validate_run_number(raw_run_attempt, "metadata run_attempt")
        if expected_run_id is not None and run_id != expected_run_id:
            raise PackagingError(
                f"release metadata run_id {run_id} does not match expected {expected_run_id}"
            )
        if expected_run_attempt is not None and run_attempt != expected_run_attempt:
            raise PackagingError(
                f"release metadata run_attempt {run_attempt} does not match expected {expected_run_attempt}"
            )
    elif expected_run_id is not None or expected_run_attempt is not None:
        raise PackagingError("release metadata is missing workflow run provenance")
    return tag, channel, run_id, run_attempt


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
    tag, channel, run_id, run_attempt = _validate_release_inputs(
        version=version,
        tag=args.tag,
        run_id=args.run_id,
        run_attempt=args.run_attempt,
    )
    if tag is not None:
        identity = verify_release_source(root, tag=tag, ref=ref, tree=tree)
        version = identity["version"]
        channel = identity["channel"]
        ref = identity["ref"]
        tree = identity["tree"]
        archive_name = archive_filename(version, target, archive_format)
        base = archive_base(version, target)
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
        tag=tag,
        channel=channel,
        run_id=run_id,
        run_attempt=run_attempt,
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
    expected_ref: str | None = None,
    expected_tree: str | None = None,
    expected_tag: str | None = None,
    expected_channel: str | None = None,
    expected_run_id: str | None = None,
    expected_run_attempt: str | None = None,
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
    tree = validate_git_id(_expect_string(metadata, "tree"), "metadata tree")
    if expected_ref is not None and ref != expected_ref:
        raise PackagingError(
            f"release metadata ref {ref} does not match source commit {expected_ref}"
        )
    if expected_tree is not None and tree != expected_tree:
        raise PackagingError(
            f"release metadata tree {tree} does not match source tree {expected_tree}"
        )
    _check_metadata_release_fields(
        metadata,
        version=version,
        expected_tag=expected_tag,
        expected_channel=expected_channel,
        expected_run_id=expected_run_id,
        expected_run_attempt=expected_run_attempt,
    )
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
    if previous_version == metadata["version"]:
        raise PackagingError("upgrade and rollback require a distinct previous version")
    record = {
        **metadata,
        **identity,
        "schema": NATIVE_SCHEMA,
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
    expected_tag_input = getattr(args, "tag", None)
    expected_run_id = getattr(args, "run_id", None)
    expected_run_attempt = getattr(args, "run_attempt", None)
    if (expected_run_id is None) != (expected_run_attempt is None):
        raise PackagingError("--run-id and --run-attempt must be supplied together")
    if expected_run_id is not None:
        expected_run_id = validate_run_number(expected_run_id, "run id")
        expected_run_attempt = validate_run_number(expected_run_attempt, "run attempt")
    expected_source: dict[str, str] | None = None
    if expected_tag_input is not None:
        expected_source = verify_release_source(root, tag=expected_tag_input)
        expected_ref = expected_source["ref"]
        expected_tree = expected_source["tree"]
        expected_channel = expected_source["channel"]
        if expected_source["version"] != root_version:
            raise PackagingError("release source version mismatch")
    else:
        expected_ref = None
        expected_tree = None
        expected_channel = None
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
            expected_ref=expected_ref,
            expected_tree=expected_tree,
            expected_tag=expected_tag_input,
            expected_channel=expected_channel,
            expected_run_id=expected_run_id,
            expected_run_attempt=expected_run_attempt,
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



def _load_json_object(path: Path, label: str, *, max_bytes: int = MAX_RECEIPT_BYTES) -> dict[str, object]:
    if path.is_symlink() or not path.is_file():
        raise PackagingError(f"{label} not found: {path}")
    try:
        data = path.read_bytes()
    except OSError as error:
        raise PackagingError(f"cannot read {label}: {error}") from error
    if len(data) > max_bytes:
        raise PackagingError(f"{label} is too large")
    try:
        value = json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PackagingError(f"{label} is not valid JSON: {error}") from error
    if not isinstance(value, dict):
        raise PackagingError(f"{label} must be a JSON object")
    return value


def _require_object(value: object, label: str) -> dict[str, object]:
    if not isinstance(value, dict):
        raise PackagingError(f"{label} must be an object")
    return value


def _find_unique(directory: Path, name: str) -> Path:
    matches = []
    try:
        for path in directory.rglob(name):
            if path.is_file() and not path.is_symlink():
                matches.append(path)
    except OSError as error:
        raise PackagingError(f"cannot search {directory}: {error}") from error
    if len(matches) != 1:
        raise PackagingError(
            f"expected exactly one {name} under {directory}, found {len(matches)}"
        )
    return matches[0]


def _target_platform(target: str) -> str:
    platform = TARGET_PLATFORMS.get(target)
    if platform is None:
        raise PackagingError(f"unsupported release target: {target}")
    return platform


def _archive_extension(target: str) -> str:
    return "zip" if "windows" in target else "tar.gz"


def _archive_name(version: str, target: str) -> str:
    return archive_filename(version, target, _archive_extension(target))


def inspect_archive_static(
    root: Path,
    archive: Path,
    *,
    version: str,
    target: str,
    ref: str,
    tree: str,
    tag: str,
    channel: str,
    run_id: str,
    run_attempt: str,
) -> dict[str, object]:
    """Verify an archive and its metadata without executing the binary."""
    if archive.name != _archive_name(version, target):
        raise PackagingError(f"archive name does not match version and target: {archive.name}")
    checksum = archive.with_name(f"{archive.name}.sha256")
    archive_sha = read_checksum(checksum, archive.name, archive)
    archive_format = archive_format_from_name(archive.name)
    with tempfile.TemporaryDirectory(prefix="tinycorgi-inspect-") as scratch:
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
        expected_base = archive_stem(archive.name)
        if top.name != expected_base:
            raise PackagingError("archive top-level directory does not match the archive name")
        metadata = validate_package(
            top=top,
            archive=archive,
            archive_format=archive_format,
            root=root,
            root_version=version,
            root_lock_sha=load_lock_hash(root),
            root_licenses=load_licenses(root),
            expected_target=target,
            expected_ref=ref,
            expected_tree=tree,
            expected_tag=tag,
            expected_channel=channel,
            expected_run_id=run_id,
            expected_run_attempt=run_attempt,
        )
    return {
        "name": archive.name,
        "archive_sha256": archive_sha,
        "binary_file": metadata["binary_file"],
        "binary_sha256": metadata["binary_sha256"],
        "metadata": metadata,
    }


def _validate_receipt(
    path: Path,
    *,
    expected: dict[str, str],
    binary_sha256: str,
    asset_name: str,
) -> dict[str, object]:
    receipt = _load_json_object(path, f"native receipt {path.name}")
    if receipt.get("schema") != NATIVE_SCHEMA:
        raise PackagingError(f"native receipt {path.name} has an unsupported schema")
    if receipt.get("native") is not True:
        raise PackagingError(f"native receipt {path.name} is not a native verification")
    platform = receipt.get("platform")
    if platform not in PLATFORMS:
        raise PackagingError(f"native receipt {path.name} has an unsupported platform")
    for field in ("version", "ref", "tree", "tag", "channel", "run_id", "run_attempt"):
        value = receipt.get(field)
        if not isinstance(value, str) or value != expected[field]:
            raise PackagingError(
                f"native receipt {path.name} {field} does not match the release source"
            )
    if receipt.get("binary_sha256") != binary_sha256:
        raise PackagingError(
            f"native receipt {path.name} binary_sha256 does not match the package"
        )
    previous_sha = receipt.get("previous_sha256")
    if not isinstance(previous_sha, str) or not HEX64.fullmatch(previous_sha):
        raise PackagingError(f"native receipt {path.name} has an invalid previous_sha256")
    if previous_sha == binary_sha256:
        raise PackagingError(f"native receipt {path.name} did not upgrade from another binary")
    previous_version = receipt.get("previous_version")
    if not isinstance(previous_version, str) or not VERSION_RE.fullmatch(previous_version):
        raise PackagingError(f"native receipt {path.name} has an invalid previous_version")
    if previous_version == expected["version"]:
        raise PackagingError(f"native receipt {path.name} did not upgrade from another version")
    checks = receipt.get("checks")
    if not isinstance(checks, dict) or any(
        checks.get(name) is not True for name in REQUIRED_NATIVE_CHECKS
    ):
        raise PackagingError(f"native receipt {path.name} lacks a lifecycle check")
    cleanup = receipt.get("cleanup")
    if (
        not isinstance(cleanup, dict)
        or cleanup.get("daemons_stopped") is not True
        or cleanup.get("temp_removed") is not True
        or cleanup.get("residual_work") is not False
    ):
        raise PackagingError(f"native receipt {path.name} has incomplete cleanup")
    return {
        "platform": platform,
        "asset": asset_name,
        "receipt_sha256": sha256_file(path),
        "version": receipt["version"],
        "ref": receipt["ref"],
        "tree": receipt["tree"],
        "tag": receipt["tag"],
        "channel": receipt["channel"],
        "run_id": receipt["run_id"],
        "run_attempt": receipt["run_attempt"],
        "binary_sha256": binary_sha256,
        "previous_sha256": previous_sha,
        "previous_version": previous_version,
        "checks": {name: True for name in REQUIRED_NATIVE_CHECKS},
        "cleanup": {
            "daemons_stopped": True,
            "temp_removed": True,
            "residual_work": False,
        },
    }


def collect_native_receipts(
    directory: Path,
    *,
    expected: dict[str, str],
    binary_sha256: dict[str, str],
) -> dict[str, dict[str, object]]:
    if not directory.is_dir():
        raise PackagingError(f"native receipts directory not found: {directory}")
    try:
        paths = sorted(
            path for path in directory.rglob("native.json")
            if path.is_file() and not path.is_symlink()
        )
    except OSError as error:
        raise PackagingError(f"cannot search native receipts: {error}") from error
    if not paths:
        raise PackagingError("no native receipts were found")
    if len(paths) > MAX_RECEIPTS:
        raise PackagingError("too many native receipt files")
    found: dict[str, dict[str, object]] = {}
    for path in paths:
        platform = None
        try:
            candidate = _load_json_object(path, f"native receipt {path.name}")
        except PackagingError:
            raise
        platform = candidate.get("platform")
        if platform not in PLATFORMS:
            raise PackagingError(f"native receipt {path.name} has an unsupported platform")
        if platform in found:
            raise PackagingError(f"duplicate native receipt for {platform}")
        if platform not in binary_sha256:
            raise PackagingError(f"native receipt for {platform} has no matching package")
        asset_name = f"native-{platform}.json"
        found[platform] = _validate_receipt(
            path,
            expected=expected,
            binary_sha256=binary_sha256[platform],
            asset_name=asset_name,
        )
    missing = [platform for platform in PLATFORMS if platform not in found]
    if missing:
        raise PackagingError("missing native receipts: " + ", ".join(missing))
    previous_versions = {record["previous_version"] for record in found.values()}
    if len(previous_versions) != 1:
        raise PackagingError("native receipts disagree on the previous version")
    digests = [record["binary_sha256"] for record in found.values()]
    if len(digests) != len(set(digests)):
        raise PackagingError("native receipt binary SHA-256 values must be distinct")
    return found


def _validate_matrix(
    matrix: dict[str, object],
    *,
    source: dict[str, str],
    receipts: dict[str, dict[str, object]],
) -> None:
    if matrix.get("schema") != MATRIX_SCHEMA or matrix.get("schema_version") != 1:
        raise PackagingError("native lifecycle matrix has an unsupported schema")
    if matrix.get("status") != "COMPLETE":
        raise PackagingError("native lifecycle matrix is not COMPLETE")
    raw_source = _require_object(matrix.get("source"), "native lifecycle matrix source")
    for field in ("version", "ref", "tree"):
        if raw_source.get(field) != source[field]:
            raise PackagingError(f"native lifecycle matrix source {field} does not match")
    platforms = matrix.get("platforms")
    if not isinstance(platforms, list) or len(platforms) != len(PLATFORMS):
        raise PackagingError("native lifecycle matrix must contain three platforms")
    seen: set[str] = set()
    for entry in platforms:
        record = _require_object(entry, "native lifecycle matrix platform")
        platform = record.get("platform")
        if platform not in PLATFORMS or platform in seen:
            raise PackagingError("native lifecycle matrix has an invalid platform")
        seen.add(platform)
        receipt = receipts[platform]
        for field in (
            "version", "ref", "tree", "binary_sha256", "previous_sha256",
            "receipt_sha256", "checks", "cleanup",
        ):
            if record.get(field) != receipt[field]:
                raise PackagingError(
                    f"native lifecycle matrix {platform} {field} does not match its receipt"
                )
    if seen != set(PLATFORMS):
        raise PackagingError("native lifecycle matrix is missing a platform")


def validate_rc_evidence(
    evidence: dict[str, object],
    *,
    source: dict[str, str],
    binary_sha256: dict[str, str],
) -> dict[str, object]:
    if evidence.get("schema") != RC_EVIDENCE_SCHEMA or evidence.get("schema_version") != 1:
        raise PackagingError("release-candidate evidence has an unsupported schema")
    raw_source = _require_object(evidence.get("source"), "release-candidate evidence source")
    for field in ("version", "ref", "tree"):
        if raw_source.get(field) != source[field]:
            raise PackagingError(f"release-candidate evidence source {field} does not match")
    raw_digests = _require_object(
        raw_source.get("platform_sha256"), "release-candidate platform_sha256"
    )
    if set(raw_digests) != set(PLATFORMS):
        raise PackagingError("release-candidate evidence must name all three platforms")
    for platform in PLATFORMS:
        if raw_digests.get(platform) != binary_sha256[platform]:
            raise PackagingError(
                f"release-candidate evidence {platform} digest does not match the package"
            )
    native_platforms = evidence.get("native_platforms")
    if not isinstance(native_platforms, list) or len(native_platforms) != len(PLATFORMS):
        raise PackagingError("release-candidate evidence must contain three native receipts")
    seen: set[str] = set()
    for entry in native_platforms:
        record = _require_object(entry, "release-candidate native platform")
        platform = record.get("platform")
        if platform not in PLATFORMS or platform in seen:
            raise PackagingError("release-candidate evidence has an invalid platform")
        seen.add(platform)
        if record.get("native") is not True:
            raise PackagingError("release-candidate native receipt is not native")
        for field in ("version", "ref", "tree", "binary_sha256"):
            if record.get(field) != (
                source["version"] if field == "version" else
                source["ref"] if field == "ref" else
                source["tree"] if field == "tree" else
                binary_sha256[platform]
            ):
                raise PackagingError(
                    f"release-candidate native {platform} {field} does not match"
                )
        checks = record.get("checks")
        if not isinstance(checks, dict) or any(
            checks.get(name) is not True for name in REQUIRED_RC_CHECKS
        ):
            raise PackagingError(
                f"release-candidate native {platform} lacks a required check"
            )
    if seen != set(PLATFORMS):
        raise PackagingError("release-candidate evidence is missing a platform")
    soak = _require_object(evidence.get("soak"), "release-candidate soak")
    if soak.get("binary_sha256") != binary_sha256["linux"]:
        raise PackagingError("release-candidate soak binary does not match the Linux package")
    cycles = soak.get("cycles")
    if type(cycles) is not int or cycles <= 0:
        raise PackagingError("release-candidate soak has no completed cycles")
    oom_kills = soak.get("oom_kills")
    if type(oom_kills) is not int or oom_kills != 0:
        raise PackagingError("release-candidate soak recorded OOM kills")
    if soak.get("residual_work") is not False:
        raise PackagingError("release-candidate soak left residual work")
    return {"cycles": cycles, "oom_kills": 0, "residual_work": False}


def _validate_stable_gate(
    gate: dict[str, object],
    *,
    source: dict[str, str],
    binary_sha256: dict[str, str],
    rc_evidence: dict[str, object],
    rc_evidence_sha256: str,
) -> dict[str, object]:
    if gate.get("schema") != STABLE_GATE_SCHEMA or gate.get("schema_version") != 1:
        raise PackagingError("stable gate has an unsupported schema")
    if gate.get("status") != "COMPLETE" or gate.get("channel") != "stable":
        raise PackagingError("stable gate did not complete for a stable release")
    raw_source = _require_object(gate.get("source"), "stable gate source")
    for field in ("version", "ref", "tree"):
        if raw_source.get(field) != source[field]:
            raise PackagingError(f"stable gate source {field} does not match")
    raw_digests = _require_object(gate.get("platform_sha256"), "stable gate platform_sha256")
    if raw_digests != binary_sha256:
        raise PackagingError("stable gate platform digests do not match the packages")
    if gate.get("rc_evidence_sha256") != rc_evidence_sha256:
        raise PackagingError("stable gate does not name the supplied release-candidate evidence")
    soak_run_id = gate.get("soak_run_id")
    if not isinstance(soak_run_id, str) or not RUN_NUMBER_RE.fullmatch(soak_run_id):
        raise PackagingError("stable gate soak_run_id is invalid")
    verifier = _require_object(gate.get("verifier"), "stable gate verifier")
    if verifier.get("status") != "COMPLETE":
        raise PackagingError("stable gate verifier did not complete")
    result = validate_rc_evidence(
        rc_evidence, source=source, binary_sha256=binary_sha256
    )
    return {
        "required": True,
        "status": "COMPLETE",
        "soak_run_id": soak_run_id,
        "rc_evidence_sha256": rc_evidence_sha256,
        "cycles": result["cycles"],
        "oom_kills": 0,
        "residual_work": False,
    }


def _release_notes(
    source: dict[str, str],
    archives: list[dict[str, object]],
    receipts: dict[str, dict[str, object]],
    stable_gate: dict[str, object],
) -> str:
    lines = [
        f"# TinyCorgi {source['tag']}",
        "",
        f"- Channel: {source['channel']}",
        f"- Source commit: `{source['ref']}`",
        f"- Source tree: `{source['tree']}`",
        "- License: MIT OR Apache-2.0",
    ]
    if source["channel"] == "stable":
        lines.append(
            f"- Stable H09 gate: COMPLETE (soak run {stable_gate.get('soak_run_id')})"
        )
    else:
        lines.append("- Stable H09 gate: not required for a prerelease")
    lines.extend(["", "## Packages", ""])
    for archive in archives:
        lines.append(
            f"- `{archive['name']}` SHA-256 `{archive['archive_sha256']}` "
            f"({archive['platform']}, binary `{archive['binary_sha256']}`)"
        )
    lines.extend(["", "## Native upgrade and rollback receipts", ""])
    for platform in PLATFORMS:
        record = receipts[platform]
        lines.append(
            f"- {platform}: `{record['binary_sha256']}` from "
            f"{record['previous_version']} (`{record['previous_sha256']}`), "
            "all lifecycle checks passed"
        )
    lines.extend(
        [
            "",
            "Verify every file with `sha256sum -c SHA256SUMS`; `release-provenance.json` "
            "binds the assets to this workflow run, source commit, tag, and native receipts.",
            "",
        ]
    )
    return "\n".join(lines)


def _write_checksums(assets_dir: Path, names: list[str]) -> Path:
    path = assets_dir / CHECKSUMS_NAME
    if path.exists():
        raise PackagingError("checksum manifest already exists")
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        for name in sorted(names):
            stream.write(f"{sha256_file(assets_dir / name)}  {name}\n")
    return path


def _parse_checksums(path: Path) -> dict[str, str]:
    try:
        data = path.read_bytes()
    except OSError as error:
        raise PackagingError(f"cannot read checksum manifest: {error}") from error
    if len(data) > MAX_CHECKSUM_BYTES * 1024:
        raise PackagingError("checksum manifest is too large")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        raise PackagingError(f"checksum manifest is not UTF-8: {error}") from error
    result: dict[str, str] = {}
    for line in text.splitlines():
        if not line:
            continue
        parts = line.split("  ", 1)
        if len(parts) != 2:
            raise PackagingError("checksum manifest line must contain a digest and file")
        digest, name = parts
        if not HEX64.fullmatch(digest):
            raise PackagingError("checksum manifest digest is invalid")
        if (
            not name
            or name.startswith("/")
            or "\\" in name
            or "\x00" in name
            or "/" in name
            or name in (".", "..")
        ):
            raise PackagingError("checksum manifest names an unsafe file")
        if name in result:
            raise PackagingError(f"checksum manifest repeats {name}")
        result[name] = digest
    if not result:
        raise PackagingError("checksum manifest is empty")
    return result


def build_provenance(args: argparse.Namespace) -> dict[str, object]:
    root = Path(args.root).resolve()
    source = verify_release_source(root, tag=args.tag, ref=args.ref, tree=args.tree)
    if args.version is not None and args.version != source["version"]:
        raise PackagingError("--version does not match the release source")
    channel = release_channel(source["version"])
    if args.channel is not None and args.channel != channel:
        raise PackagingError("--channel does not match the release tag")
    source["channel"] = channel
    run_id = validate_run_number(args.run_id, "run id")
    run_attempt = validate_run_number(args.run_attempt, "run attempt")
    packages_dir = Path(args.packages_dir).resolve()
    receipts_dir = Path(args.receipts_dir).resolve()
    assets_dir = Path(args.assets_dir).resolve()
    if assets_dir.exists() and (not assets_dir.is_dir() or any(assets_dir.iterdir())):
        raise PackagingError("assets directory must be absent or empty")

    files_to_copy: list[tuple[Path, str]] = []
    archives: list[dict[str, object]] = []
    binary_sha256: dict[str, str] = {}
    for target in RELEASE_TARGETS:
        platform = _target_platform(target)
        archive_path = _find_unique(packages_dir, _archive_name(source["version"], target))
        inspected = inspect_archive_static(
            root,
            archive_path,
            version=source["version"],
            target=target,
            ref=source["ref"],
            tree=source["tree"],
            tag=source["tag"],
            channel=channel,
            run_id=run_id,
            run_attempt=run_attempt,
        )
        binary_sha256[platform] = str(inspected["binary_sha256"])
        checksum = archive_path.with_name(f"{archive_path.name}.sha256")
        files_to_copy.append((archive_path, archive_path.name))
        files_to_copy.append((checksum, checksum.name))
        archives.append(
            {
                "platform": platform,
                "target": target,
                "name": archive_path.name,
                "archive_sha256": inspected["archive_sha256"],
                "binary_file": inspected["binary_file"],
                "binary_sha256": inspected["binary_sha256"],
            }
        )

    receipts = collect_native_receipts(
        receipts_dir,
        expected={
            "version": source["version"],
            "ref": source["ref"],
            "tree": source["tree"],
            "tag": source["tag"],
            "channel": channel,
            "run_id": run_id,
            "run_attempt": run_attempt,
        },
        binary_sha256=binary_sha256,
    )
    receipt_source: dict[str, Path] = {}
    try:
        paths = sorted(
            path for path in receipts_dir.rglob("native.json")
            if path.is_file() and not path.is_symlink()
        )
    except OSError as error:
        raise PackagingError(f"cannot search native receipts: {error}") from error
    for path in paths:
        candidate = _load_json_object(path, f"native receipt {path.name}")
        platform = candidate.get("platform")
        if platform in PLATFORMS:
            receipt_source[str(platform)] = path
    for platform in PLATFORMS:
        files_to_copy.append((receipt_source[platform], str(receipts[platform]["asset"])))

    matrix_path = _find_unique(Path(args.matrix_dir).resolve(), MATRIX_NAME)
    matrix = _load_json_object(matrix_path, "native lifecycle matrix")
    _validate_matrix(matrix, source=source, receipts=receipts)
    files_to_copy.append((matrix_path, MATRIX_NAME))

    stable_gate_summary: dict[str, object] = {
        "required": False,
        "status": "NOT_REQUIRED",
        "reason": "prerelease",
    }
    if channel == "stable":
        if args.stable_gate is None or args.rc_evidence is None:
            raise PackagingError(
                "stable releases require --stable-gate and --rc-evidence"
            )
        gate_path = Path(args.stable_gate).resolve()
        rc_path = Path(args.rc_evidence).resolve()
        gate = _load_json_object(gate_path, "stable gate")
        rc_evidence = _load_json_object(rc_path, "release-candidate evidence")
        rc_sha = sha256_file(rc_path)
        stable_gate_summary = _validate_stable_gate(
            gate,
            source=source,
            binary_sha256=binary_sha256,
            rc_evidence=rc_evidence,
            rc_evidence_sha256=rc_sha,
        )
        stable_gate_summary["gate_sha256"] = sha256_file(gate_path)
        files_to_copy.append((gate_path, STABLE_GATE_NAME))
        files_to_copy.append((rc_path, RC_EVIDENCE_NAME))
    elif args.stable_gate is not None or args.rc_evidence is not None:
        raise PackagingError("stable gate evidence is only valid for a stable release")

    notes = _release_notes(source, archives, receipts, stable_gate_summary)
    notes_bytes = notes.encode("utf-8")
    notes_sha = hashlib.sha256(notes_bytes).hexdigest()
    provenance: dict[str, object] = {
        "schema": PROVENANCE_SCHEMA,
        "schema_version": PROVENANCE_SCHEMA_VERSION,
        "status": "COMPLETE",
        "repository_workflow": RELEASE_WORKFLOW,
        "run_id": run_id,
        "run_attempt": run_attempt,
        "tag": source["tag"],
        "channel": channel,
        "prerelease": channel != "stable",
        "version": source["version"],
        "ref": source["ref"],
        "tree": source["tree"],
        "archives": sorted(archives, key=lambda item: str(item["platform"])),
        "native_receipts": [
            receipts[platform] for platform in PLATFORMS
        ],
        "native_lifecycle_matrix": {
            "asset": MATRIX_NAME,
            "sha256": sha256_file(matrix_path),
            "status": "COMPLETE",
        },
        "stable_gate": stable_gate_summary,
        "release_notes": {
            "asset": RELEASE_NOTES_NAME,
            "sha256": notes_sha,
        },
    }
    assets_dir.parent.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=f".{assets_dir.name}-", dir=assets_dir.parent))
    try:
        for source_path, name in files_to_copy:
            shutil.copy2(source_path, staging / name)
        notes_path = staging / RELEASE_NOTES_NAME
        notes_path.write_bytes(notes_bytes)
        provenance_path = staging / PROVENANCE_NAME
        with provenance_path.open("x", encoding="utf-8", newline="\n") as stream:
            json.dump(provenance, stream, indent=2, sort_keys=True, ensure_ascii=True)
            stream.write("\n")
        asset_names = sorted(
            path.name for path in staging.iterdir()
            if path.is_file() and path.name != CHECKSUMS_NAME
        )
        _write_checksums(staging, asset_names)
        if assets_dir.exists():
            assets_dir.rmdir()
        os.replace(staging, assets_dir)
    except BaseException:
        shutil.rmtree(staging, ignore_errors=True)
        raise
    return provenance


def _expected_bundle_names(
    version: str, channel: str, archives: list[dict[str, object]]
) -> set[str]:
    names = {str(archive["name"]) for archive in archives}
    names |= {f"{name}.sha256" for name in names}
    names |= {
        PROVENANCE_NAME,
        CHECKSUMS_NAME,
        MATRIX_NAME,
        RELEASE_NOTES_NAME,
        *(f"native-{platform}.json" for platform in PLATFORMS),
    }
    if channel == "stable":
        names |= {STABLE_GATE_NAME, RC_EVIDENCE_NAME}
    return names


def _require_equal(value: object, expected: object, label: str) -> None:
    if value != expected:
        raise PackagingError(f"{label} does not match the release")


def verify_publish(args: argparse.Namespace) -> dict[str, object]:
    root = Path(args.root).resolve()
    source = verify_release_source(root, tag=args.tag, ref=args.ref, tree=args.tree)
    channel = release_channel(source["version"])
    source["channel"] = channel
    run_id = validate_run_number(args.run_id, "run id")
    run_attempt = validate_run_number(args.run_attempt, "run attempt")
    bundle = Path(args.bundle_dir).resolve()
    run_dir = Path(args.run_dir).resolve() if args.run_dir else bundle
    if not bundle.is_dir():
        raise PackagingError(f"release bundle not found: {bundle}")
    provenance_path = bundle / PROVENANCE_NAME
    provenance = _load_json_object(provenance_path, "release provenance")
    if (
        provenance.get("schema") != PROVENANCE_SCHEMA
        or provenance.get("schema_version") != PROVENANCE_SCHEMA_VERSION
        or provenance.get("status") != "COMPLETE"
    ):
        raise PackagingError("release provenance has an unsupported schema or status")
    for field, expected in (
        ("repository_workflow", RELEASE_WORKFLOW),
        ("run_id", run_id),
        ("run_attempt", run_attempt),
        ("tag", source["tag"]),
        ("channel", channel),
        ("prerelease", channel != "stable"),
        ("version", source["version"]),
        ("ref", source["ref"]),
        ("tree", source["tree"]),
    ):
        _require_equal(provenance.get(field), expected, f"release provenance {field}")

    raw_archives = provenance.get("archives")
    if not isinstance(raw_archives, list) or len(raw_archives) != len(RELEASE_TARGETS):
        raise PackagingError("release provenance must list three archives")
    seen_targets: set[str] = set()
    binary_sha256: dict[str, str] = {}
    archive_by_platform: dict[str, dict[str, object]] = {}
    for entry in raw_archives:
        archive = _require_object(entry, "release provenance archive")
        target = archive.get("target")
        platform = archive.get("platform")
        if target not in RELEASE_TARGETS or platform != TARGET_PLATFORMS[target]:
            raise PackagingError("release provenance archive target is invalid")
        if target in seen_targets:
            raise PackagingError("release provenance repeats an archive target")
        seen_targets.add(target)
        expected_name = _archive_name(source["version"], target)
        _require_equal(archive.get("name"), expected_name, "release provenance archive name")
        run_archive = _find_unique(run_dir, expected_name)
        bundle_archive = bundle / expected_name
        if bundle_archive.is_symlink() or not bundle_archive.is_file():
            raise PackagingError(f"release bundle is missing {expected_name}")
        inspected = inspect_archive_static(
            root,
            run_archive,
            version=source["version"],
            target=target,
            ref=source["ref"],
            tree=source["tree"],
            tag=source["tag"],
            channel=channel,
            run_id=run_id,
            run_attempt=run_attempt,
        )
        run_sha = sha256_file(run_archive)
        bundle_sha = sha256_file(bundle_archive)
        _require_equal(archive.get("archive_sha256"), run_sha, "release provenance archive digest")
        _require_equal(run_sha, bundle_sha, "release bundle archive digest")
        _require_equal(
            archive.get("binary_sha256"), inspected["binary_sha256"],
            "release provenance binary digest",
        )
        binary_sha256[str(platform)] = str(inspected["binary_sha256"])
        archive_by_platform[str(platform)] = archive
    if seen_targets != set(RELEASE_TARGETS):
        raise PackagingError("release provenance is missing an archive target")

    expected = {
        "version": source["version"],
        "ref": source["ref"],
        "tree": source["tree"],
        "tag": source["tag"],
        "channel": channel,
        "run_id": run_id,
        "run_attempt": run_attempt,
    }
    receipts = collect_native_receipts(
        run_dir, expected=expected, binary_sha256=binary_sha256
    )
    raw_receipts = provenance.get("native_receipts")
    if not isinstance(raw_receipts, list) or len(raw_receipts) != len(PLATFORMS):
        raise PackagingError("release provenance must list three native receipts")
    provenance_receipts: dict[str, dict[str, object]] = {}
    for entry in raw_receipts:
        record = _require_object(entry, "release provenance native receipt")
        platform = record.get("platform")
        if platform not in PLATFORMS or platform in provenance_receipts:
            raise PackagingError("release provenance native receipt platform is invalid")
        provenance_receipts[str(platform)] = record
    if set(provenance_receipts) != set(PLATFORMS):
        raise PackagingError("release provenance is missing a native receipt")
    for platform in PLATFORMS:
        receipt = receipts[platform]
        raw = provenance_receipts[platform]
        for field in (
            "asset", "receipt_sha256", "binary_sha256", "previous_sha256",
            "previous_version", "checks", "cleanup",
        ):
            _require_equal(raw.get(field), receipt[field], f"release provenance {platform} {field}")
        bundle_receipt = bundle / str(receipt["asset"])
        if bundle_receipt.is_symlink() or not bundle_receipt.is_file():
            raise PackagingError(f"release bundle is missing {receipt['asset']}")
        _require_equal(
            sha256_file(bundle_receipt), receipt["receipt_sha256"],
            f"release bundle {platform} receipt digest",
        )

    matrix = _load_json_object(_find_unique(run_dir, MATRIX_NAME), "native lifecycle matrix")
    _validate_matrix(matrix, source=source, receipts=receipts)
    raw_matrix = _require_object(
        provenance.get("native_lifecycle_matrix"), "release provenance native lifecycle matrix"
    )
    _require_equal(raw_matrix.get("status"), "COMPLETE", "release provenance matrix status")
    _require_equal(
        raw_matrix.get("sha256"), sha256_file(_find_unique(run_dir, MATRIX_NAME)),
        "release provenance matrix digest",
    )
    _require_equal(
        sha256_file(bundle / MATRIX_NAME), raw_matrix.get("sha256"),
        "release bundle matrix digest",
    )

    raw_gate = _require_object(provenance.get("stable_gate"), "release provenance stable gate")
    if channel == "stable":
        _require_equal(raw_gate.get("required"), True, "release provenance stable gate requirement")
        _require_equal(raw_gate.get("status"), "COMPLETE", "release provenance stable gate status")
        gate_path = _find_unique(run_dir, STABLE_GATE_NAME)
        rc_path = _find_unique(run_dir, RC_EVIDENCE_NAME)
        gate = _load_json_object(gate_path, "stable gate")
        rc_evidence = _load_json_object(rc_path, "release-candidate evidence")
        rc_sha = sha256_file(rc_path)
        summary = _validate_stable_gate(
            gate,
            source=source,
            binary_sha256=binary_sha256,
            rc_evidence=rc_evidence,
            rc_evidence_sha256=rc_sha,
        )
        for field in ("soak_run_id", "rc_evidence_sha256", "cycles", "oom_kills", "residual_work"):
            _require_equal(raw_gate.get(field), summary[field], f"release provenance stable gate {field}")
        _require_equal(raw_gate.get("gate_sha256"), sha256_file(gate_path), "release provenance gate digest")
        for name in (STABLE_GATE_NAME, RC_EVIDENCE_NAME):
            bundle_file = bundle / name
            if bundle_file.is_symlink() or not bundle_file.is_file():
                raise PackagingError(f"release bundle is missing {name}")
            source_file = gate_path if name == STABLE_GATE_NAME else rc_path
            _require_equal(sha256_file(bundle_file), sha256_file(source_file), f"release bundle {name} digest")
    else:
        _require_equal(raw_gate.get("required"), False, "release provenance stable gate requirement")
        _require_equal(raw_gate.get("status"), "NOT_REQUIRED", "release provenance stable gate status")
        for directory in (run_dir, bundle):
            for gate_name in (STABLE_GATE_NAME, RC_EVIDENCE_NAME):
                if any(path.is_file() for path in directory.rglob(gate_name)):
                    raise PackagingError(
                        "prerelease artifacts contain stable gate evidence"
                    )

    expected_names = _expected_bundle_names(source["version"], channel, raw_archives)
    actual_names = {path.name for path in bundle.iterdir()}
    if actual_names != expected_names:
        raise PackagingError(
            "release bundle contents mismatch: "
            f"expected {sorted(expected_names)}, got {sorted(actual_names)}"
        )
    for name in expected_names:
        path = bundle / name
        if path.is_symlink() or not path.is_file():
            raise PackagingError(f"release bundle entry is not a regular file: {name}")
    checksums = _parse_checksums(bundle / CHECKSUMS_NAME)
    expected_checksum_names = expected_names - {CHECKSUMS_NAME}
    if set(checksums) != expected_checksum_names:
        raise PackagingError("checksum manifest does not cover exactly the release bundle")
    for name, digest in checksums.items():
        if sha256_file(bundle / name) != digest:
            raise PackagingError(f"release bundle checksum mismatch for {name}")
    for archive in raw_archives:
        name = str(archive["name"])
        read_checksum(
            bundle / f"{name}.sha256", name, bundle / name
        )
    notes_path = bundle / RELEASE_NOTES_NAME
    raw_notes = _require_object(provenance.get("release_notes"), "release provenance notes")
    _require_equal(raw_notes.get("asset"), RELEASE_NOTES_NAME, "release provenance notes asset")
    _require_equal(raw_notes.get("sha256"), sha256_file(notes_path), "release provenance notes digest")
    return {
        "status": "COMPLETE",
        "tag": source["tag"],
        "version": source["version"],
        "channel": channel,
        "prerelease": channel != "stable",
        "ref": source["ref"],
        "tree": source["tree"],
        "run_id": run_id,
        "run_attempt": run_attempt,
        "archives": sorted(str(archive["name"]) for archive in raw_archives),
    }


def stable_gate(args: argparse.Namespace) -> dict[str, object]:
    root = Path(args.root).resolve()
    source = verify_release_source(root, tag=args.tag, ref=args.ref, tree=args.tree)
    if release_channel(source["version"]) != "stable":
        raise PackagingError("stable gate evidence is only valid for a stable tag")
    source["channel"] = "stable"
    run_id = validate_run_number(args.run_id, "run id")
    run_attempt = validate_run_number(args.run_attempt, "run attempt")
    soak_run_id = validate_run_number(args.soak_run_id, "soak run id")
    packages_dir = Path(args.packages_dir).resolve()
    binary_sha256: dict[str, str] = {}
    linux_archive: Path | None = None
    for target in RELEASE_TARGETS:
        platform = _target_platform(target)
        archive_path = _find_unique(packages_dir, _archive_name(source["version"], target))
        inspected = inspect_archive_static(
            root,
            archive_path,
            version=source["version"],
            target=target,
            ref=source["ref"],
            tree=source["tree"],
            tag=source["tag"],
            channel="stable",
            run_id=run_id,
            run_attempt=run_attempt,
        )
        binary_sha256[platform] = str(inspected["binary_sha256"])
        if platform == "linux":
            linux_archive = archive_path
    if linux_archive is None:
        raise PackagingError("Linux package is missing")

    soak_dir = Path(args.soak_dir).resolve()
    rc_path = _find_unique(soak_dir, RC_EVIDENCE_NAME)
    rc_evidence = _load_json_object(rc_path, "release-candidate evidence")
    validate_rc_evidence(rc_evidence, source=source, binary_sha256=binary_sha256)
    stage_candidates = [
        path for path in soak_dir.rglob("stage-28800")
        if path.is_dir() and (path / "cycles.jsonl").is_file()
        and (path / "summary.json").is_file()
    ]
    if len(stage_candidates) != 1:
        raise PackagingError("expected exactly one completed 28800 second soak directory")
    compat_candidates = [
        path for path in soak_dir.rglob("compat")
        if path.is_dir() and (path / "cycles.jsonl").is_file()
        and (path / "summary.json").is_file()
    ]
    if len(compat_candidates) != 1:
        raise PackagingError("expected exactly one soak compatibility directory")
    stage = stage_candidates[0]
    compat = compat_candidates[0]

    verifier = Path(__file__).resolve().parents[1] / "bench/tinycorgi-bench/scripts/verify-release-candidate.py"
    if not verifier.is_file():
        raise PackagingError("release candidate verifier is missing")
    with tempfile.TemporaryDirectory(prefix="tinycorgi-stable-gate-") as scratch:
        candidate = Path(scratch) / "tinycorgi"
        extract_dir = Path(scratch) / "extract"
        extract_dir.mkdir()
        _extract_tar_gz(linux_archive, extract_dir)
        top_entries = list(extract_dir.iterdir())
        if len(top_entries) != 1 or not top_entries[0].is_dir():
            raise PackagingError("Linux archive has an invalid top-level layout")
        shutil.copy2(top_entries[0] / binary_filename("x86_64-unknown-linux-gnu"), candidate)
        completed = subprocess.run(
            [
                sys.executable, "-B", str(verifier),
                "--binary", str(candidate),
                "--soak", str(stage),
                "--compat", str(compat),
                "--evidence", str(rc_path),
            ],
            capture_output=True,
            text=True,
            check=False,
            timeout=120,
        )
        if completed.returncode != 0:
            detail = completed.stderr.strip().replace("\n", " ")[:300]
            raise PackagingError(f"release-candidate verification failed: {detail}")
        try:
            report = json.loads(completed.stdout)
        except json.JSONDecodeError as error:
            raise PackagingError(f"release-candidate verifier output is invalid: {error}") from error
        if not isinstance(report, dict) or report.get("status") != "COMPLETE":
            raise PackagingError("release-candidate verification did not complete")

    out_dir = Path(args.out_dir).resolve()
    if out_dir.exists() and any(out_dir.iterdir()):
        raise PackagingError("stable gate output directory must be absent or empty")
    out_dir.mkdir(parents=True, exist_ok=True)
    gate = {
        "schema": STABLE_GATE_SCHEMA,
        "schema_version": 1,
        "status": "COMPLETE",
        "channel": "stable",
        "source": {
            "version": source["version"],
            "ref": source["ref"],
            "tree": source["tree"],
        },
        "tag": source["tag"],
        "platform_sha256": binary_sha256,
        "rc_evidence_sha256": sha256_file(rc_path),
        "soak_run_id": soak_run_id,
        "verifier": {"status": "COMPLETE"},
    }
    gate_path = out_dir / STABLE_GATE_NAME
    with gate_path.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(gate, stream, indent=2, sort_keys=True, ensure_ascii=True)
        stream.write("\n")
    shutil.copy2(rc_path, out_dir / RC_EVIDENCE_NAME)
    return gate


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
    build.add_argument("--tag", help="release tag v<version> bound to this package")
    build.add_argument("--run-id", help="GitHub Actions workflow run id for provenance")
    build.add_argument("--run-attempt", help="GitHub Actions workflow run attempt")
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
    verify.add_argument("--tag", help="release tag v<version> required for release verification")
    verify.add_argument("--run-id", help="expected GitHub Actions workflow run id")
    verify.add_argument("--run-attempt", help="expected GitHub Actions workflow run attempt")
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

    source_check = subparsers.add_parser(
        "check-source",
        help="verify tag, Cargo version, commit, tree, and checked source files",
    )
    source_check.add_argument("--root", default=".", help="repository root (default: cwd)")
    source_check.add_argument("--tag", required=True, help="release tag v<version>")
    source_check.add_argument("--ref", help="expected commit SHA for the release tag")
    source_check.add_argument("--tree", help="expected tree SHA")
    source_check.add_argument(
        "--allow-dirty",
        action="store_true",
        help="allow unrelated tracked changes in the checkout",
    )

    gate = subparsers.add_parser(
        "stable-gate",
        help="verify the H09 soak evidence for a stable tag and write a gate receipt",
    )
    gate.add_argument("--root", default=".", help="repository root (default: cwd)")
    gate.add_argument("--tag", required=True, help="stable release tag v<version>")
    gate.add_argument("--ref", help="expected commit SHA for the release tag")
    gate.add_argument("--tree", help="expected tree SHA")
    gate.add_argument("--packages-dir", required=True, help="downloaded package artifacts")
    gate.add_argument("--soak-dir", required=True, help="downloaded 28800 second soak artifact")
    gate.add_argument("--soak-run-id", required=True, help="workflow run that produced the soak")
    gate.add_argument("--run-id", required=True, help="release packaging workflow run id")
    gate.add_argument("--run-attempt", required=True, help="release packaging run attempt")
    gate.add_argument("--out-dir", required=True, help="new stable gate evidence directory")

    provenance = subparsers.add_parser(
        "provenance",
        help="verify packages and native receipts, then write provenance and checksums",
    )
    provenance.add_argument("--root", default=".", help="repository root (default: cwd)")
    provenance.add_argument("--tag", required=True, help="release tag v<version>")
    provenance.add_argument("--ref", help="expected commit SHA for the release tag")
    provenance.add_argument("--tree", help="expected tree SHA")
    provenance.add_argument("--version", help="expected package version")
    provenance.add_argument("--channel", help="expected release channel")
    provenance.add_argument("--run-id", required=True, help="release workflow run id")
    provenance.add_argument("--run-attempt", required=True, help="release workflow run attempt")
    provenance.add_argument("--packages-dir", required=True, help="downloaded package artifacts")
    provenance.add_argument("--receipts-dir", required=True, help="downloaded native receipts")
    provenance.add_argument("--matrix-dir", required=True, help="downloaded native lifecycle matrix")
    provenance.add_argument("--stable-gate", help="stable-gate.json for a stable release")
    provenance.add_argument("--rc-evidence", help="rc-evidence.json for a stable release")
    provenance.add_argument("--assets-dir", required=True, help="new release asset bundle directory")

    verify_publish_parser = subparsers.add_parser(
        "verify-publish",
        help="verify a release bundle, checksums, provenance, and same-run artifacts",
    )
    verify_publish_parser.add_argument("--root", default=".", help="repository root (default: cwd)")
    verify_publish_parser.add_argument("--tag", required=True, help="release tag v<version>")
    verify_publish_parser.add_argument("--ref", help="expected commit SHA for the release tag")
    verify_publish_parser.add_argument("--tree", help="expected tree SHA")
    verify_publish_parser.add_argument("--run-id", required=True, help="release workflow run id")
    verify_publish_parser.add_argument("--run-attempt", required=True, help="release run attempt")
    verify_publish_parser.add_argument("--bundle-dir", required=True, help="release asset bundle")
    verify_publish_parser.add_argument("--run-dir", help="all artifacts downloaded from the run")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "build":
            archive, checksum = build_package(args)
            print(f"Packaged {archive}")
            print(f"Checksum {checksum}")
        elif args.command == "check-source":
            source = verify_release_source(
                Path(args.root),
                tag=args.tag,
                ref=args.ref,
                tree=args.tree,
                require_clean=not args.allow_dirty,
            )
            print(json.dumps(source, indent=2, sort_keys=True))
        elif args.command == "stable-gate":
            gate = stable_gate(args)
            print(json.dumps(gate, indent=2, sort_keys=True))
        elif args.command == "provenance":
            provenance = build_provenance(args)
            print(json.dumps(provenance, indent=2, sort_keys=True))
        elif args.command == "verify-publish":
            report = verify_publish(args)
            print(json.dumps(report, indent=2, sort_keys=True))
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
