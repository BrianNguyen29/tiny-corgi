"""Verify release-candidate soak, compatibility and platform evidence offline.

CLI contract
============

    python3 -B verify-release-candidate.py --binary PATH --soak DIR \
        [--evidence PATH] [--compat DIR]

The verifier only reads local files and never runs workloads. It prints a JSON
report with ``"status": "COMPLETE"`` and exits 0 only when every check below
passes. Missing, corrupt, oversized or inconsistent inputs add bounded reasons
and produce ``"status": "INCOMPLETE"`` with exit code 3.

Receipt contract
================

``--binary PATH``
    Linux candidate binary. Every soak/compatibility receipt and the Linux
    platform receipt must name its SHA-256 digest, computed in bounded
    streaming chunks. An unreadable binary makes the result INCOMPLETE.

``--soak DIR``
    Output directory from ``lease-soak.py --seconds 28800``. The bounded
    parser from soak-stats.py is reused for cycles.jsonl and summary.json:
    at most 1 MiB summary, 64 KiB per line, 16 MiB total cycles, 100000 lines,
    50000 cycles and 200 reasons. Required fields:

    start.json:
        binary_sha256     64 lowercase hex, equal to --binary
        requested_seconds integer exactly 28800
        guarded           boolean true
    summary.json:
        binary_sha256            equal to start.json and --binary
        requested_seconds        equal to start.json (28800)
        elapsed_s                number >= 28800 and >= every cycle elapsed_s
        cycles                   integer matching valid cycles.jsonl rows
        status_cli_p95_ms        nonnegative number matching nearest-rank p95
                                 of cycles.jsonl status_ms
        guarded                  boolean true
        previous_binary_checked  boolean
    cycles.jsonl:
        valid bounded lease-soak rows with unique leases/cycles, increasing
        cycle IDs and elapsed_s and no missing cycles (checked by soak-stats).
        The last cycle elapsed_s must be at least requested_seconds, so an
        interrupted run cannot be made valid by editing only elapsed_s.

``--compat DIR``
    Output directory from ``lease-soak.py --previous ... --out ...`` for the
    SAME candidate (for example the 20 second compatibility run). It uses the
    same start.json/summary.json fields and bounded parser as the soak, with
    matching binary_sha256, positive requested_seconds, elapsed_s at least
    requested_seconds, last cycle elapsed_s at least requested_seconds,
    guarded true in both files and summary.previous_binary_checked true.
    A 20 second run is valid here but is never valid as ``--soak`` evidence.
    ``--compat`` and ``--soak`` must be distinct artifacts (same path or
    identical start/summary receipts are rejected). Omitting ``--compat`` is
    INCOMPLETE.

``--evidence PATH``
    JSON file (at most 1 MiB) containing versioned source, native platform and
    soak receipts. ``source.platform_sha256`` maps each published platform to
    its own candidate binary digest; the three digests must be distinct and
    the Linux digest must equal ``--binary``. Every native receipt digest must
    equal ``source.platform_sha256[platform]``, the soak receipt must equal
    the Linux digest, and every version/ref/tree must agree with the source
    receipt:

    {
      "schema": "tinycorgi.rc-evidence",
      "schema_version": 1,
      "source": {
        "version": "0.3.1",
        "ref": "<40 lowercase hex git commit>",
        "tree": "<40 lowercase hex git tree>",
        "platform_sha256": {
          "linux": "<64 lowercase hex>",
          "windows": "<64 lowercase hex>",
          "macos": "<64 lowercase hex>"
        }
      },
      "native_platforms": [
        {
          "platform": "linux" | "windows" | "macos",
          "native": true,
          "version": "0.3.1",
          "ref": "<40 lowercase hex>",
          "tree": "<40 lowercase hex>",
          "binary_sha256": "<64 lowercase hex>",
          "checks": {
            "cancel": true,
            "reclaim_after_client_loss": true,
            "lock_release": true,
            "upgrade_compat": true
          }
        }
      ],
      "soak": {
        "binary_sha256": "<64 lowercase hex>",
        "cycles": <integer equal to the verified soak cycle count>,
        "oom_kills": 0,
        "residual_work": false
      }
    }

    Exactly one native receipt is required for each of linux, windows and
    macos. All four checks must be literal true. ``soak.oom_kills`` must be
    the integer 0 and ``soak.residual_work`` must be literal false; missing,
    wrong-typed or mismatched fields are INCOMPLETE.
"""
import argparse
import hashlib
import json
import math
import os
import re
import runpy
from pathlib import Path

SOAK = runpy.run_path(str(Path(__file__).with_name("soak-stats.py")))

EVIDENCE_SCHEMA = "tinycorgi.rc-evidence"
EVIDENCE_SCHEMA_VERSION = 1
SOAK_SECONDS = 28800
MAX_START_BYTES = 64 * 1024
MAX_EVIDENCE_BYTES = SOAK["MAX_SUMMARY_BYTES"]
MAX_VERSION_CHARS = 64
MAX_PLATFORMS = 8
REQUIRED_PLATFORMS = ("linux", "windows", "macos")
REQUIRED_CHECKS = (
    "cancel",
    "reclaim_after_client_loss",
    "lock_release",
    "upgrade_compat",
)

HEX40 = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")


def note(reasons, message):
    text = str(message)
    if text in reasons:
        return
    SOAK["add_reason"](reasons, text)


def load_bounded_json(path, max_bytes, label, reasons):
    try:
        with path.open("rb") as stream:
            data = stream.read(max_bytes + 1)
    except FileNotFoundError:
        note(reasons, f"{label}: missing")
        return None
    except OSError as error:
        note(reasons, f"{label}: unreadable: {error}")
        return None
    if len(data) > max_bytes:
        note(reasons, f"{label}: exceeds {max_bytes} bytes")
        return None
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError as error:
        note(reasons, f"{label}: unreadable UTF-8 ({error})")
        return None
    try:
        value = json.loads(text)
    except json.JSONDecodeError as error:
        note(reasons, f"{label}: invalid JSON ({error.msg})")
        return None
    except (ValueError, RecursionError) as error:
        note(reasons, f"{label}: invalid JSON ({error})")
        return None
    if value is None:
        note(reasons, f"{label}: expected an object, got null")
        return None
    return value


def hash_binary(path, reasons):
    try:
        with path.open("rb") as stream:
            digest = hashlib.sha256()
            while True:
                chunk = stream.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
    except OSError as error:
        note(reasons, f"binary unreadable: {error}")
        return None
    return digest.hexdigest()


def valid_sha(value):
    return isinstance(value, str) and HEX64.fullmatch(value) is not None


def valid_git_id(value):
    return isinstance(value, str) and HEX40.fullmatch(value) is not None


def valid_version(value):
    return (isinstance(value, str) and 0 < len(value) <= MAX_VERSION_CHARS
            and all(character.isprintable() for character in value))


def check_sha(value, label, reasons):
    if not valid_sha(value):
        note(reasons, f"{label}: binary_sha256 must be 64 lowercase hex characters")
        return None
    return value


def compare_digest(actual, value, label, reasons):
    if actual is not None and value is not None and value != actual:
        note(reasons, f"{label}: binary_sha256 does not match --binary")


def artifact_identity(start, summary):
    if start is None or summary is None:
        return None
    try:
        payload = json.dumps([start, summary], sort_keys=True,
                             separators=(",", ":"), ensure_ascii=True).encode()
    except (TypeError, ValueError, RecursionError, MemoryError):
        return None
    return hashlib.sha256(payload).hexdigest()


def same_artifact_path(left, right):
    try:
        return os.path.samefile(left, right)
    except OSError:
        try:
            return left.resolve() == right.resolve()
        except OSError:
            return False


def analyze_run(directory, label, reasons):
    report = SOAK["analyze"](directory)
    for reason in report["reasons"]:
        note(reasons, f"{label}: {reason}")
    if report["status"] != "COMPLETE" and not report["reasons"]:
        note(reasons, f"{label}: soak-stats reported INCOMPLETE")
    return report


def validate_run(directory, label, reasons, actual_sha, soak_mode):
    report = analyze_run(directory, label, reasons)
    cycle_reasons = []
    rows = SOAK["load_cycles"](directory / "cycles.jsonl", cycle_reasons)
    start = load_bounded_json(directory / "start.json", MAX_START_BYTES,
                              f"{label} start.json", reasons)
    summary = load_bounded_json(directory / "summary.json", SOAK["MAX_SUMMARY_BYTES"],
                                f"{label} summary.json", reasons)

    start_sha = start_requested = start_guarded = None
    if start is not None and not isinstance(start, dict):
        note(reasons, f"{label} start.json: expected an object")
    elif isinstance(start, dict):
        start_sha = check_sha(start.get("binary_sha256"), f"{label} start.json", reasons)
        compare_digest(actual_sha, start_sha, f"{label} start.json", reasons)
        start_requested = SOAK["nonnegative_int"](start.get("requested_seconds"))
        if start_requested is None:
            note(reasons, f"{label} start.json: requested_seconds must be a nonnegative integer")
        start_guarded = start.get("guarded")
        if start_guarded is not True:
            note(reasons, f"{label} start.json: guarded must be true")

    summary_sha = summary_requested = summary_guarded = None
    elapsed = summary_p95 = previous_checked = None
    if summary is not None and not isinstance(summary, dict):
        note(reasons, f"{label} summary.json: expected an object")
    elif isinstance(summary, dict):
        summary_sha = check_sha(summary.get("binary_sha256"), f"{label} summary.json", reasons)
        compare_digest(actual_sha, summary_sha, f"{label} summary.json", reasons)
        summary_requested = SOAK["nonnegative_int"](summary.get("requested_seconds"))
        if summary_requested is None:
            note(reasons, f"{label} summary.json: requested_seconds must be a nonnegative integer")
        elapsed = SOAK["nonnegative_number"](summary.get("elapsed_s"))
        if elapsed is None:
            note(reasons, f"{label} summary.json: elapsed_s must be a nonnegative number")
        summary_p95 = SOAK["nonnegative_number"](summary.get("status_cli_p95_ms"))
        if summary_p95 is None:
            note(reasons, f"{label} summary.json: status_cli_p95_ms must be a nonnegative number")
        summary_guarded = summary.get("guarded")
        if summary_guarded is not True:
            note(reasons, f"{label} summary.json: guarded must be true")
        previous_checked = summary.get("previous_binary_checked")
        if not isinstance(previous_checked, bool):
            note(reasons, f"{label} summary.json: previous_binary_checked must be a boolean")
            previous_checked = None

    if start_sha and summary_sha and start_sha != summary_sha:
        note(reasons, f"{label}: start.json and summary.json binary_sha256 differ")
    if (start_requested is not None and summary_requested is not None
            and start_requested != summary_requested):
        note(reasons, f"{label}: start.json and summary.json requested_seconds differ")
    if (isinstance(start_guarded, bool) and isinstance(summary_guarded, bool)
            and start_guarded != summary_guarded):
        note(reasons, f"{label}: start.json and summary.json guarded differ")

    if start_requested is not None:
        if soak_mode and start_requested != SOAK_SECONDS:
            note(reasons, f"{label} start.json: requested_seconds {start_requested} must be {SOAK_SECONDS}")
        if not soak_mode and start_requested <= 0:
            note(reasons, f"{label} start.json: requested_seconds must be positive")
    if summary_requested is not None:
        if soak_mode and summary_requested != SOAK_SECONDS:
            note(reasons, f"{label} summary.json: requested_seconds {summary_requested} must be {SOAK_SECONDS}")
        if not soak_mode and summary_requested <= 0:
            note(reasons, f"{label} summary.json: requested_seconds must be positive")
    if soak_mode and elapsed is not None and elapsed < SOAK_SECONDS:
        note(reasons, f"{label} summary.json: elapsed_s {elapsed} is shorter than {SOAK_SECONDS}")
    if not soak_mode and previous_checked is not True:
        note(reasons, f"{label} summary.json: previous_binary_checked must be true")

    requested_target = summary_requested if summary_requested is not None else start_requested
    if rows and requested_target is not None:
        last_cycle_elapsed = rows[-1]["elapsed_s"]
        if last_cycle_elapsed < requested_target:
            note(reasons,
                 f"{label}: last cycle elapsed_s {last_cycle_elapsed} is earlier than requested_seconds {requested_target}")

    computed_p95 = report["status_ms"]["p95"]
    if summary_p95 is not None:
        if computed_p95 is None:
            note(reasons, f"{label} summary.json: no cycle p95 to compare")
        elif not math.isclose(summary_p95, computed_p95, rel_tol=1e-9, abs_tol=1e-9):
            note(reasons,
                 f"{label} summary.json: status_cli_p95_ms {summary_p95} does not match cycles p95 {computed_p95}")

    identity = artifact_identity(start, summary)
    if identity is None and start is not None and summary is not None:
        note(reasons, f"{label}: cannot compute artifact identity")
    return {
        "status": report["status"],
        "cycles": report["cycles"],
        "elapsed_s": elapsed,
        "requested_seconds": summary_requested,
        "guarded": summary_guarded if isinstance(summary_guarded, bool) else None,
        "p95_ms": computed_p95,
        "summary_p95_ms": summary_p95,
        "previous_binary_checked": previous_checked,
        "_identity": identity,
    }


def validate_checks(checks, label, reasons):
    if not isinstance(checks, dict):
        note(reasons, f"{label}: checks must be an object")
        return
    missing = [name for name in REQUIRED_CHECKS if checks.get(name) is not True]
    if missing:
        note(reasons, f"{label}: checks must be true: " + SOAK["join_bounded"](missing))


def validate_native_platforms(platforms, source, actual_sha, reasons):
    seen = {}
    if not isinstance(platforms, list):
        note(reasons, "evidence native_platforms: expected an array")
        return seen
    if len(platforms) > MAX_PLATFORMS:
        note(reasons, f"evidence native_platforms: exceeds {MAX_PLATFORMS} entries")
    for index, entry in enumerate(platforms[:MAX_PLATFORMS]):
        label = f"evidence native_platforms[{index}]"
        if not isinstance(entry, dict):
            note(reasons, f"{label}: expected an object")
            continue
        name = entry.get("platform")
        if not valid_version(name) or name not in REQUIRED_PLATFORMS:
            note(reasons, f"{label}: platform must be one of {', '.join(REQUIRED_PLATFORMS)}")
            name = None
        elif name in seen:
            note(reasons, f"{label}: duplicate native receipt for {name}")
            name = None
        if entry.get("native") is not True:
            note(reasons, f"{label}: native must be true")
        version = entry.get("version")
        if not valid_version(version):
            note(reasons, f"{label}: version must be a nonempty printable string up to {MAX_VERSION_CHARS} characters")
        elif (source is not None and source.get("version") is not None
              and version != source["version"]):
            note(reasons, f"{label}: version does not match source receipt")
        ref = entry.get("ref")
        if not valid_git_id(ref):
            note(reasons, f"{label}: ref must be 40 lowercase hex characters")
        elif source is not None and source.get("ref") is not None and ref != source["ref"]:
            note(reasons, f"{label}: ref does not match source receipt")
        tree = entry.get("tree")
        if not valid_git_id(tree):
            note(reasons, f"{label}: tree must be 40 lowercase hex characters")
        elif source is not None and source.get("tree") is not None and tree != source["tree"]:
            note(reasons, f"{label}: tree does not match source receipt")
        digest = check_sha(entry.get("binary_sha256"), label, reasons)
        if name == "linux":
            compare_digest(actual_sha, digest, label, reasons)
        expected = (source.get("platform_sha256", {}).get(name)
                    if source is not None and name is not None else None)
        if (digest is not None and expected is not None and digest != expected):
            note(reasons,
                 f"{label}: binary_sha256 does not match source.platform_sha256[{name}]")
        validate_checks(entry.get("checks"), label, reasons)
        if name is not None:
            seen[name] = True
    for required in REQUIRED_PLATFORMS:
        if required not in seen:
            note(reasons, f"evidence native_platforms: missing {required} receipt")
    return seen


def validate_evidence(path, actual_sha, soak_cycles, reasons):
    if path is None:
        note(reasons, "evidence: missing receipt (--evidence is required for RC readiness)")
        return None
    data = load_bounded_json(path, MAX_EVIDENCE_BYTES, "evidence", reasons)
    if data is None:
        return None
    if not isinstance(data, dict):
        note(reasons, "evidence: expected an object")
        return None
    if data.get("schema") != EVIDENCE_SCHEMA:
        note(reasons, f"evidence: schema must be {EVIDENCE_SCHEMA}")
    schema_version = data.get("schema_version")
    if (not isinstance(schema_version, int) or isinstance(schema_version, bool)
            or schema_version != EVIDENCE_SCHEMA_VERSION):
        note(reasons, f"evidence: schema_version must be {EVIDENCE_SCHEMA_VERSION}")

    source = None
    raw_source = data.get("source")
    if not isinstance(raw_source, dict):
        note(reasons, "evidence source: expected an object")
    else:
        version = raw_source.get("version")
        ref = raw_source.get("ref")
        tree = raw_source.get("tree")
        if not valid_version(version):
            note(reasons, f"evidence source: version must be a nonempty printable string up to {MAX_VERSION_CHARS} characters")
            version = None
        if not valid_git_id(ref):
            note(reasons, "evidence source: ref must be 40 lowercase hex characters")
            ref = None
        if not valid_git_id(tree):
            note(reasons, "evidence source: tree must be 40 lowercase hex characters")
            tree = None
        raw_digests = raw_source.get("platform_sha256")
        platform_sha256 = {}
        if not isinstance(raw_digests, dict):
            note(reasons, "evidence source: platform_sha256 must be an object")
        else:
            if len(raw_digests) > MAX_PLATFORMS:
                note(reasons, f"evidence source.platform_sha256: exceeds {MAX_PLATFORMS} entries")
            for platform in REQUIRED_PLATFORMS:
                if platform not in raw_digests:
                    note(reasons,
                         f"evidence source.platform_sha256.{platform}: missing digest")
                    platform_sha256[platform] = None
                    continue
                value = raw_digests[platform]
                if not valid_sha(value):
                    note(reasons,
                         f"evidence source.platform_sha256.{platform}: must be 64 lowercase hex characters")
                    platform_sha256[platform] = None
                else:
                    platform_sha256[platform] = value
            for platform in raw_digests:
                if platform not in REQUIRED_PLATFORMS:
                    note(reasons, "evidence source.platform_sha256: unknown platform entry")
            known = [value for value in platform_sha256.values() if value is not None]
            if len(known) != len(set(known)):
                note(reasons, "evidence source.platform_sha256: platform digests must be distinct")
            linux_sha = platform_sha256.get("linux")
            if actual_sha is not None and linux_sha is not None and linux_sha != actual_sha:
                note(reasons, "evidence source: linux platform_sha256 does not match --binary")
        source = {
            "version": version,
            "ref": ref,
            "tree": tree,
            "platform_sha256": platform_sha256,
        }

    platforms = validate_native_platforms(
        data.get("native_platforms"), source, actual_sha, reasons)

    soak = data.get("soak")
    soak_summary = None
    if not isinstance(soak, dict):
        note(reasons, "evidence soak: expected an object")
    else:
        digest = check_sha(soak.get("binary_sha256"), "evidence soak", reasons)
        compare_digest(actual_sha, digest, "evidence soak", reasons)
        expected_linux = (source.get("platform_sha256", {}).get("linux")
                          if source is not None else None)
        if (digest is not None and expected_linux is not None
                and digest != expected_linux):
            note(reasons,
                 "evidence soak: binary_sha256 does not match source.platform_sha256[linux]")
        cycles = SOAK["nonnegative_int"](soak.get("cycles"))
        if cycles is None:
            note(reasons, "evidence soak: cycles must be a nonnegative integer")
        elif soak_cycles is not None and cycles != soak_cycles:
            note(reasons, f"evidence soak: cycles {cycles} does not match soak cycles {soak_cycles}")
        oom_kills = SOAK["nonnegative_int"](soak.get("oom_kills"))
        if oom_kills is None:
            note(reasons, "evidence soak: oom_kills must be a nonnegative integer")
        elif oom_kills != 0:
            note(reasons, f"evidence soak: oom_kills must be 0, got {oom_kills}")
        residual_work = soak.get("residual_work")
        if not isinstance(residual_work, bool):
            note(reasons, "evidence soak: residual_work must be a boolean")
        elif residual_work is not False:
            note(reasons, "evidence soak: residual_work must be false")
        soak_summary = {
            "cycles": cycles,
            "oom_kills": oom_kills,
            "residual_work": residual_work if isinstance(residual_work, bool) else None,
        }

    return {
        "schema": data.get("schema") if isinstance(data.get("schema"), str) else None,
        "schema_version": (schema_version if isinstance(schema_version, int)
                           and not isinstance(schema_version, bool) else None),
        "source": source,
        "platforms": sorted(platforms),
        "soak": soak_summary,
    }


def analyze(binary, soak_dir, evidence_path, compat_dir):
    reasons = []
    actual_sha = hash_binary(binary, reasons)
    soak = validate_run(soak_dir, "soak", reasons, actual_sha, soak_mode=True)
    soak_identity = soak.pop("_identity", None)
    if compat_dir is None:
        note(reasons, "compat: missing compatibility run (--compat is required for RC readiness)")
        compat = None
    else:
        compat = validate_run(compat_dir, "compat", reasons, actual_sha, soak_mode=False)
        compat_identity = compat.pop("_identity", None)
        if (same_artifact_path(soak_dir, compat_dir)
                or (soak_identity is not None and soak_identity == compat_identity)):
            note(reasons, "compat and soak must be different artifacts")
    evidence = validate_evidence(evidence_path, actual_sha, soak["cycles"], reasons)
    return {
        "status": "INCOMPLETE" if reasons else "COMPLETE",
        "binary_sha256": actual_sha,
        "soak": soak,
        "compat": compat,
        "evidence": evidence,
        "reasons": reasons,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--soak", required=True, type=Path)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--compat", type=Path)
    args = parser.parse_args()
    report = analyze(args.binary, args.soak, args.evidence, args.compat)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "COMPLETE" else 3


if __name__ == "__main__":
    raise SystemExit(main())
