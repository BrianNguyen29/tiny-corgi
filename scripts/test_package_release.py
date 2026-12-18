#!/usr/bin/env python3
"""Offline regression tests for package_release.py using synthetic fixtures."""

from __future__ import annotations

import hashlib
import io
import json
import os
import stat
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import package_release

SCRIPT = Path(__file__).with_name("package_release.py")
REF = "a" * 40
TREE = "b" * 40
VERSION = "0.3.1"
TARGET_LINUX = "x86_64-unknown-linux-gnu"
TARGET_WINDOWS = "x86_64-pc-windows-msvc"
TARGET_MACOS = "aarch64-apple-darwin"
TOOLCHAIN = "rustc 1.95.0 (fixture)"
LICENSE_APACHE = "Apache License 2.0 fixture\n"
LICENSE_MIT = "MIT License fixture\n"


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def write_binary(path: Path, version: str = VERSION, exit_code: int = 0) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    if exit_code == 0:
        body = f"#!/usr/bin/env python3\nprint({f'tinycorgi {version}'!r})\n"
    else:
        body = (
            "#!/usr/bin/env python3\n"
            "import sys\n"
            "sys.stderr.write('fixture failure\\n')\n"
            f"sys.exit({exit_code})\n"
        )
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)
    return path


def build_fixture(base: Path, version: str = VERSION) -> dict[str, Path]:
    root = base / "public"
    root.mkdir(parents=True, exist_ok=True)
    (root / "Cargo.toml").write_text(
        "[workspace]\n"
        'members = ["crates/tinycorgi"]\n'
        "\n"
        "[workspace.package]\n"
        f'version = "{version}"\n',
        encoding="utf-8",
    )
    (root / "Cargo.lock").write_text(
        "# synthetic lock fixture\nversion = 3\n", encoding="utf-8"
    )
    (root / "LICENSE-APACHE").write_text(LICENSE_APACHE, encoding="utf-8")
    (root / "LICENSE-MIT").write_text(LICENSE_MIT, encoding="utf-8")
    (root / "README.md").write_text("# tinycorgi fixture\n", encoding="utf-8")
    binary = write_binary(base / "external" / "tinycorgi")
    return {"root": root, "binary": binary, "out": base / "dist", "base": base}


def archive_base(target: str, version: str = VERSION) -> str:
    return f"tinycorgi-v{version}-{target}"


def archive_path(fixture: dict[str, Path], target: str) -> Path:
    extension = "zip" if "windows" in target else "tar.gz"
    return fixture["out"] / f"{archive_base(target)}.{extension}"


def checksum_path(archive: Path) -> Path:
    return archive.with_name(archive.name + ".sha256")


def rewrite_checksum(archive: Path) -> None:
    checksum_path(archive).write_text(
        f"{sha256_path(archive)}  {archive.name}\n", encoding="utf-8"
    )


def read_tar_member(
    archive: tarfile.TarFile, member: tarfile.TarInfo | str
) -> bytes:
    stream = archive.extractfile(member)
    if stream is None:
        raise AssertionError(f"not a readable tar member: {member}")
    return stream.read()


def rewrite_tar(
    archive: Path,
    *,
    replace: dict[str, bytes] | None = None,
    drop: set[str] | None = None,
    extra: dict[str, bytes] | None = None,
) -> None:
    replace = replace or {}
    drop = drop or set()
    with tarfile.open(archive, "r:gz") as source:
        entries = []
        for member in source.getmembers():
            if member.name in drop:
                continue
            content = read_tar_member(source, member) if member.isfile() else None
            entries.append((member, content))
    for name, data in (extra or {}).items():
        member = tarfile.TarInfo(name)
        member.mode = 0o644
        member.mtime = 0
        entries.append((member, data))
    temporary = archive.with_name(archive.name + ".tmp")
    with tarfile.open(temporary, "w:gz") as target:
        for member, content in entries:
            if member.name in replace:
                content = replace[member.name]
                member.size = len(content)
            stream = io.BytesIO(content) if content is not None else None
            target.addfile(member, stream)
    temporary.replace(archive)


def rewrite_zip(archive: Path, replace: dict[str, bytes]) -> None:
    temporary = archive.with_name(archive.name + ".tmp")
    with zipfile.ZipFile(archive, "r") as source, zipfile.ZipFile(
        temporary, "w", compression=zipfile.ZIP_DEFLATED
    ) as target:
        for info in source.infolist():
            data = source.read(info)
            if info.filename in replace:
                data = replace[info.filename]
            target.writestr(info, data)
    temporary.replace(archive)


class PackageReleaseTest(unittest.TestCase):
    def invoke(
        self,
        args: list[str],
        *,
        cwd: Path,
        env: dict[str, str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-B", str(SCRIPT), *args],
            cwd=cwd,
            env=env,
            capture_output=True,
            text=True,
            check=False,
            timeout=30,
        )

    def build(
        self,
        fixture: dict[str, Path],
        *,
        target: str = TARGET_LINUX,
        extra: list[str] | None = None,
    ) -> subprocess.CompletedProcess[str]:
        args = [
            "build",
            "--binary",
            str(fixture["binary"]),
            "--target",
            target,
            "--ref",
            REF,
            "--tree",
            TREE,
            "--toolchain",
            TOOLCHAIN,
            "--output-dir",
            str(fixture["out"]),
        ]
        if extra:
            args.extend(extra)
        return self.invoke(args, cwd=fixture["root"])

    def verify(
        self,
        fixture: dict[str, Path],
        *,
        target: str = TARGET_LINUX,
        extra: list[str] | None = None,
        env: dict[str, str] | None = None,
        cwd: Path | None = None,
    ) -> subprocess.CompletedProcess[str]:
        args = [
            "verify",
            "--target",
            target,
            "--output-dir",
            str(fixture["out"]),
        ]
        if extra:
            args.extend(extra)
        return self.invoke(
            args,
            cwd=fixture["root"] if cwd is None else cwd,
            env=env,
        )

    def assert_ok(self, result: subprocess.CompletedProcess[str]) -> None:
        self.assertEqual(
            result.returncode,
            0,
            msg=f"stdout={result.stdout!r}\nstderr={result.stderr!r}",
        )

    def assert_failed(self, result: subprocess.CompletedProcess[str]) -> None:
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertNotIn("Traceback", result.stderr)
        self.assertTrue(result.stderr.strip(), "expected a diagnostic on stderr")

    def isolated_environment(self, directory: Path) -> dict[str, str]:
        env = os.environ.copy()
        env.update(
            {
                "TMPDIR": str(directory),
                "TMP": str(directory),
                "TEMP": str(directory),
            }
        )
        return env

    def test_build_linux_tar_and_verify_clean_install(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            result = self.build(fixture)
            self.assert_ok(result)
            archive = archive_path(fixture, TARGET_LINUX)
            checksum = checksum_path(archive)
            self.assertEqual(
                sorted(path.name for path in fixture["out"].iterdir()),
                sorted([archive.name, checksum.name]),
            )
            digest = sha256_path(archive)
            self.assertEqual(
                checksum.read_text(encoding="utf-8"),
                f"{digest}  {archive.name}\n",
            )

            base = archive_base(TARGET_LINUX)
            expected_files = {
                "tinycorgi",
                "LICENSE-APACHE",
                "LICENSE-MIT",
                "RELEASE_NOTES.md",
                "release-metadata.json",
            }
            with tarfile.open(archive, "r:gz") as tar:
                members = {member.name: member for member in tar.getmembers()}
                self.assertEqual(
                    set(members),
                    {base} | {f"{base}/{name}" for name in expected_files},
                )
                self.assertEqual(len(members), 1 + len(expected_files))
                for member in members.values():
                    self.assertEqual(
                        (member.uid, member.gid, member.uname, member.gname),
                        (0, 0, "", ""),
                    )
                binary_member = members[f"{base}/tinycorgi"]
                self.assertEqual(stat.S_IMODE(binary_member.mode), 0o755)
                binary_bytes = read_tar_member(tar, binary_member)
                self.assertEqual(
                    binary_bytes, fixture["binary"].read_bytes()
                )
                self.assertEqual(
                    read_tar_member(tar, f"{base}/LICENSE-APACHE"),
                    LICENSE_APACHE.encode(),
                )
                self.assertEqual(
                    read_tar_member(tar, f"{base}/LICENSE-MIT"),
                    LICENSE_MIT.encode(),
                )
                metadata_text = read_tar_member(
                    tar, f"{base}/release-metadata.json"
                ).decode("utf-8")
                notes = read_tar_member(tar, f"{base}/RELEASE_NOTES.md").decode(
                    "utf-8"
                )

            metadata = json.loads(metadata_text)
            self.assertEqual(metadata["schema"], "tinycorgi.release-metadata")
            self.assertEqual(metadata["schema_version"], 1)
            self.assertEqual(metadata["name"], "tinycorgi")
            self.assertEqual(metadata["version"], VERSION)
            self.assertEqual(metadata["target"], TARGET_LINUX)
            self.assertEqual(metadata["archive"], archive.name)
            self.assertEqual(metadata["format"], "tar.gz")
            self.assertEqual(metadata["ref"], REF)
            self.assertEqual(metadata["tree"], TREE)
            self.assertEqual(metadata["toolchain"], TOOLCHAIN)
            self.assertEqual(
                metadata["lock_sha256"],
                sha256_path(fixture["root"] / "Cargo.lock"),
            )
            self.assertEqual(metadata["binary_file"], "tinycorgi")
            self.assertEqual(
                metadata["binary_sha256"], sha256_bytes(binary_bytes)
            )
            self.assertEqual(
                metadata["files"], sorted(expected_files)
            )
            self.assertNotIn(str(fixture["root"]), metadata_text)
            self.assertNotIn(str(fixture["binary"]), metadata_text)
            self.assertIn(VERSION, notes)
            self.assertIn(TARGET_LINUX, notes)
            self.assertLessEqual(len(notes), 2000)

            before_root = {
                path.name: sha256_path(path)
                for path in fixture["root"].iterdir()
                if path.is_file()
            }
            before_archive = sha256_path(archive)
            temp = Path(scratch) / "verify-tmp"
            temp.mkdir()
            verified = self.verify(
                fixture, env=self.isolated_environment(temp)
            )
            self.assert_ok(verified)
            self.assertIn(VERSION, verified.stdout)
            self.assertEqual(list(temp.iterdir()), [])
            self.assertEqual(sha256_path(archive), before_archive)
            self.assertEqual(
                {
                    path.name: sha256_path(path)
                    for path in fixture["root"].iterdir()
                    if path.is_file()
                },
                before_root,
            )

    def test_native_check_requires_both_inputs_and_propagates_failure(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture))
            receipt = Path(scratch) / "receipt.json"
            previous = ["--previous", str(Path(scratch) / "missing")]
            output = ["--receipt", str(receipt)]
            for extra in (previous, output, previous + output):
                with self.subTest(extra=extra):
                    result = self.verify(fixture, extra=extra)
                    self.assert_failed(result)
                    self.assertFalse(receipt.exists())
            self.assert_failed(self.verify(
                fixture, extra=["--previous", str(fixture["binary"]), *output]
            ))
            self.assertFalse(receipt.exists())

    def test_native_receipt_is_bound_to_archive_and_all_five_checks(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            previous = Path(scratch) / "old"
            previous.write_bytes(b"previous version")
            receipt = Path(scratch) / "result.json"
            self.assert_ok(self.build(fixture))
            args = package_release.build_parser().parse_args([
                "verify", "--root", str(fixture["root"]), "--target", TARGET_LINUX,
                "--output-dir", str(fixture["out"]), "--previous", str(previous),
                "--receipt", str(receipt),
            ])
            checks = dict(
                cancel=True,
                reclaim_after_client_loss=True,
                lock_release=True,
                preset_profiles=True,
                working_directory=True,
                upgrade_compat=True,
            )
            digest = sha256_path(fixture["binary"])
            native = {
                "binary_sha256": digest,
                "previous_sha256": sha256_path(previous),
                "previous_version": "0.3.0-beta",
                "cleanup": dict(daemons_stopped=True, temp_removed=True, residual_work=False),
                "version": VERSION,
                "native": True,
                "platform": "linux",
                "checks": checks,
            }
            real_run = subprocess.run

            def run(command, **kwargs):
                if "--receipt" not in command:
                    return real_run(command, **kwargs)
                binary = Path(command[command.index("--binary") + 1])
                self.assertNotEqual(binary, fixture["binary"])
                self.assertEqual(sha256_path(binary), digest)
                Path(command[-1]).write_text(json.dumps(native), encoding="utf-8")

            with (
                patch.object(package_release, "detect_target", return_value=TARGET_LINUX),
                patch.object(package_release.platform, "system", return_value="Linux"),
                patch.object(subprocess, "run", side_effect=run),
            ):
                for key, value in [
                    ("binary_sha256", "0" * 64),
                    ("previous_sha256", digest),
                    ("previous_version", ""),
                    ("cleanup", {}),
                    ("cleanup", dict(native["cleanup"], residual_work=True)),
                    ("platform", "macos"),
                    ("native", 1),
                    ("version", "other"),
                    ("checks", {}),
                    ("checks", dict(checks, cancel=1)),
                ]:
                    with patch.dict(native, {key: value}), self.assertRaises(package_release.PackagingError):
                        package_release.verify_package(args)
                    self.assertFalse(receipt.exists())
                package_release.verify_package(args)
                result = json.loads(receipt.read_text(encoding="utf-8"))
                self.assertEqual(result["checks"], checks)
                self.assertEqual(result["cleanup"], native["cleanup"])
                self.assertEqual(result["previous_version"], native["previous_version"])
                self.assertEqual(result["ref"], REF)
                self.assertEqual(result["tree"], TREE)
                self.assertEqual(result["previous_sha256"], sha256_path(previous))
                with self.assertRaises(package_release.PackagingError):
                    package_release.verify_package(args)

    def test_build_windows_zip_and_macos_tar(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            base = Path(scratch)
            windows = build_fixture(base / "windows")
            result = self.build(windows, target=TARGET_WINDOWS)
            self.assert_ok(result)
            archive = archive_path(windows, TARGET_WINDOWS)
            self.assertEqual(archive.suffix, ".zip")
            base_name = archive_base(TARGET_WINDOWS)
            expected_files = {
                "tinycorgi.exe",
                "LICENSE-APACHE",
                "LICENSE-MIT",
                "RELEASE_NOTES.md",
                "release-metadata.json",
            }
            with zipfile.ZipFile(archive) as bundle:
                names = set(bundle.namelist())
                self.assertEqual(
                    names,
                    {f"{base_name}/"}
                    | {f"{base_name}/{name}" for name in expected_files},
                )
                binary_info = bundle.getinfo(f"{base_name}/tinycorgi.exe")
                self.assertEqual(
                    stat.S_IMODE(binary_info.external_attr >> 16) & 0o777,
                    0o755,
                )
                metadata = json.loads(
                    bundle.read(f"{base_name}/release-metadata.json")
                )
            self.assertEqual(metadata["target"], TARGET_WINDOWS)
            self.assertEqual(metadata["archive"], archive.name)
            self.assertEqual(metadata["format"], "zip")
            self.assertEqual(metadata["binary_file"], "tinycorgi.exe")
            self.assertNotIn(str(windows["root"]), json.dumps(metadata))
            temp = base / "windows-tmp"
            temp.mkdir()
            verified = self.verify(
                windows,
                target=TARGET_WINDOWS,
                env=self.isolated_environment(temp),
            )
            self.assert_ok(verified)
            self.assertEqual(list(temp.iterdir()), [])

            macos = build_fixture(base / "macos")
            result = self.build(macos, target=TARGET_MACOS)
            self.assert_ok(result)
            mac_archive = archive_path(macos, TARGET_MACOS)
            self.assertEqual(mac_archive.name, f"{archive_base(TARGET_MACOS)}.tar.gz")
            verified = self.verify(macos, target=TARGET_MACOS)
            self.assert_ok(verified)

    def test_build_rejects_invalid_inputs_without_artifacts(self) -> None:
        cases = [
            ("missing-apache", "remove", "LICENSE-APACHE"),
            ("missing-mit", "remove", "LICENSE-MIT"),
            ("missing-lock", "remove", "Cargo.lock"),
            ("missing-manifest", "remove", "Cargo.toml"),
            ("unsafe-version", "version", "../0.3.1"),
            ("short-ref", "ref", "a" * 39),
            ("uppercase-tree", "tree", "B" * 40),
            ("unsafe-target", "target", "../linux"),
            ("missing-binary", "binary", "external/missing"),
        ]
        for label, operation, value in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as scratch:
                fixture = build_fixture(Path(scratch))
                if operation == "remove":
                    (fixture["root"] / value).unlink()
                elif operation == "version":
                    (fixture["root"] / "Cargo.toml").write_text(
                        "[workspace.package]\n"
                        f'version = "{value}"\n',
                        encoding="utf-8",
                    )
                elif operation == "binary":
                    fixture["binary"] = fixture["base"] / value
                args = [
                    "build",
                    "--binary",
                    str(fixture["binary"]),
                    "--target",
                    TARGET_LINUX if operation != "target" else value,
                    "--ref",
                    REF if operation != "ref" else value,
                    "--tree",
                    TREE if operation != "tree" else value,
                    "--toolchain",
                    TOOLCHAIN,
                    "--output-dir",
                    str(fixture["out"]),
                ]
                result = self.invoke(args, cwd=fixture["root"])
                self.assert_failed(result)
                self.assertFalse(
                    fixture["out"].exists()
                    and any(fixture["out"].iterdir()),
                    f"{label} left artifacts behind",
                )

    def test_verify_rejects_checksum_problems_and_wrong_filename(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture))
            archive = archive_path(fixture, TARGET_LINUX)
            checksum = checksum_path(archive)
            good_archive = archive.read_bytes()
            good_checksum = checksum.read_text(encoding="utf-8")

            archive.write_bytes(good_archive + b"tampered")
            self.assert_failed(self.verify(fixture))
            archive.write_bytes(good_archive)
            checksum.write_text(
                f"{sha256_path(archive)}  renamed.tar.gz\n", encoding="utf-8"
            )
            self.assert_failed(self.verify(fixture))
            checksum.unlink()
            self.assert_failed(self.verify(fixture))
            checksum.write_text(good_checksum, encoding="utf-8")
            self.assert_ok(self.verify(fixture))

    def test_verify_checks_checksum_then_internal_binary_hash(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture))
            archive = archive_path(fixture, TARGET_LINUX)
            base_name = archive_base(TARGET_LINUX)
            binary_member = f"{base_name}/tinycorgi"

            rewrite_tar(archive, replace={binary_member: b"different binary"})
            self.assert_failed(self.verify(fixture))

            rewrite_checksum(archive)
            result = self.verify(fixture)
            self.assert_failed(result)
            self.assertIn("binary", result.stderr.lower())

            valid = build_fixture(Path(scratch) / "notes")
            self.assert_ok(self.build(valid))
            valid_archive = archive_path(valid, TARGET_LINUX)
            rewrite_tar(
                valid_archive,
                replace={f"{archive_base(TARGET_LINUX)}/RELEASE_NOTES.md": b"short\n"},
            )
            rewrite_checksum(valid_archive)
            self.assert_failed(self.verify(valid))

            metadata_member = f"{base_name}/release-metadata.json"
            with tarfile.open(archive, "r:gz") as tar:
                metadata = json.loads(read_tar_member(tar, metadata_member))
            metadata["binary_sha256"] = "0" * 64
            rewrite_tar(
                archive,
                replace={metadata_member: json.dumps(metadata).encode("utf-8")},
            )
            rewrite_checksum(archive)
            self.assert_failed(self.verify(fixture))

    def test_verify_rejects_tampered_zip_member_with_updated_checksum(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture, target=TARGET_WINDOWS))
            archive = archive_path(fixture, TARGET_WINDOWS)
            base_name = archive_base(TARGET_WINDOWS)
            rewrite_zip(
                archive,
                replace={f"{base_name}/tinycorgi.exe": b"other executable bytes"},
            )
            rewrite_checksum(archive)
            self.assert_failed(
                self.verify(fixture, target=TARGET_WINDOWS)
            )

    def test_verify_rejects_mismatched_root_inputs_and_target(self) -> None:
        cases = [
            ("version", "Cargo.toml", "[workspace.package]\nversion = \"9.9.9\"\n"),
            ("lock", "Cargo.lock", "changed lock\n"),
            ("license", "LICENSE-MIT", "different license\n"),
        ]
        for label, filename, content in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as scratch:
                fixture = build_fixture(Path(scratch))
                self.assert_ok(self.build(fixture))
                (fixture["root"] / filename).write_text(content, encoding="utf-8")
                self.assert_failed(self.verify(fixture))

        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture))
            archive = archive_path(fixture, TARGET_LINUX)
            result = self.invoke(
                [
                    "verify",
                    "--archive",
                    str(archive),
                    "--target",
                    TARGET_MACOS,
                ],
                cwd=fixture["root"],
            )
            self.assert_failed(result)

    def test_verify_rejects_wrong_version_output_and_failing_binary(self) -> None:
        cases: list[tuple[str, str, int]] = [
            ("wrong-version", "9.9.9", 0),
            ("failing-binary", VERSION, 3),
        ]
        for label, version, exit_code in cases:
            with self.subTest(label=label), tempfile.TemporaryDirectory() as scratch:
                fixture = build_fixture(Path(scratch))
                write_binary(
                    fixture["binary"], version=version, exit_code=exit_code
                )
                self.assert_ok(self.build(fixture))
                temp = Path(scratch) / "tmp"
                temp.mkdir()
                result = self.verify(
                    fixture, env=self.isolated_environment(temp)
                )
                self.assert_failed(result)
                self.assertEqual(list(temp.iterdir()), [])

    def test_verify_rejects_unsafe_extra_and_incomplete_archives(self) -> None:
        with tempfile.TemporaryDirectory() as scratch:
            fixture = build_fixture(Path(scratch))
            self.assert_ok(self.build(fixture))
            archive = archive_path(fixture, TARGET_LINUX)
            base_name = archive_base(TARGET_LINUX)

            with tarfile.open(archive, "r:gz") as tar:
                baseline_members = len(tar.getmembers())
            self.assertEqual(baseline_members, 6)
            rewrite_tar(
                archive,
                extra={f"{base_name}/unexpected.txt": b"extra\n"},
            )
            rewrite_checksum(archive)
            with tarfile.open(archive, "r:gz") as tar:
                self.assertEqual(len(tar.getmembers()), baseline_members + 1)
            self.assert_failed(self.verify(fixture))

            rewrite_tar(
                archive,
                drop={f"{base_name}/LICENSE-MIT"},
                extra={f"{base_name}/unexpected.txt": b"extra\n"},
            )
            rewrite_checksum(archive)
            self.assert_failed(self.verify(fixture))

            escape_fixture = build_fixture(Path(scratch) / "escape")
            self.assert_ok(self.build(escape_fixture))
            escape_archive = archive_path(escape_fixture, TARGET_LINUX)
            rewrite_tar(
                escape_archive,
                extra={"../escape.txt": b"escaped\n"},
            )
            rewrite_checksum(escape_archive)
            result = self.verify(escape_fixture)
            self.assert_failed(result)
            self.assertFalse((Path(scratch) / "escape.txt").exists())
            self.assertFalse((escape_fixture["base"] / "escape.txt").exists())

            symlink_fixture = build_fixture(Path(scratch) / "symlink")
            self.assert_ok(self.build(symlink_fixture))
            symlink_archive = archive_path(symlink_fixture, TARGET_LINUX)
            symlink_base = archive_base(TARGET_LINUX)
            with tarfile.open(symlink_archive, "r:gz") as source:
                entries = [
                    (
                        member,
                        read_tar_member(source, member)
                        if member.isfile()
                        else None,
                    )
                    for member in source.getmembers()
                ]
            temporary = symlink_archive.with_name(symlink_archive.name + ".tmp")
            with tarfile.open(temporary, "w:gz") as target:
                for member, content in entries:
                    if member.name == f"{symlink_base}/tinycorgi":
                        member.type = tarfile.SYMTYPE
                        member.linkname = "/bin/sh"
                        member.size = 0
                        target.addfile(member)
                    else:
                        target.addfile(
                            member,
                            io.BytesIO(content) if content is not None else None,
                        )
            temporary.replace(symlink_archive)
            rewrite_checksum(symlink_archive)
            self.assert_failed(self.verify(symlink_fixture))


if __name__ == "__main__":
    unittest.main()
