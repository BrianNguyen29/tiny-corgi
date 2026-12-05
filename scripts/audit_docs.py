#!/usr/bin/env python3
"""Verify internal links, heading anchors, Mermaid label syntax, and stale terms across docs."""

import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def slugify_gh(title: str) -> str:
    s = title.strip().lower()
    s = re.sub(r"`([^`]*)`", r"\1", s)
    out = [ch for ch in s if ch.isalnum() or ch in (" ", "-")]
    return "".join(out).replace(" ", "-")


def markdown_files(root: str) -> list[str]:
    if os.path.exists(os.path.join(root, ".git")):
        listing = subprocess.check_output(
            ["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z", "--", "*.md"],
            cwd=root,
        )
        paths = {os.path.join(root, os.fsdecode(entry)) for entry in listing.split(b"\0") if entry}
    else:
        paths = set()
        for directory, children, files in os.walk(root):
            children[:] = [name for name in children if name not in {".git", "target", "node_modules"}]
            paths.update(os.path.join(directory, name) for name in files if name.endswith(".md"))
    return sorted(path for path in paths if os.path.isfile(path) and not os.path.islink(path))


def main() -> int:
    files = markdown_files(ROOT)
    cjk_cyrillic = re.compile(r"[\u0400-\u04FF\u4E00-\u9FFF\u3040-\u30FF]")
    link_re = re.compile(r"\[([^\]]+)\]\(([^)]+)\)")
    heading_re = re.compile(r"^#{1,6}\s+(.*)$")

    lines_by_file: dict[str, list[str]] = {}
    headings_by_file: dict[str, set[str]] = {}
    for path in files:
        try:
            with open(path, encoding="utf-8") as fh:
                lines = fh.read().splitlines()
        except (OSError, UnicodeError) as error:
            print(f"[READ-ERROR] {os.path.relpath(path, ROOT)}: {error}", file=sys.stderr)
            return 1
        lines_by_file[path] = lines
        slugs: set[str] = set()
        in_code = False
        for line in lines:
            if line.strip().startswith("```"):
                in_code = not in_code
                continue
            if not in_code:
                m = heading_re.match(line)
                if m:
                    slugs.add(slugify_gh(m.group(1)))
        headings_by_file[os.path.normpath(path)] = slugs

    forbidden = [
        ("Lúu ý", "typo"),
        ("Giả định25", "typo"),
        ("` lock file", "leading space in code span"),
        ("exec_real_binary_Bypassing", "mixed case identifier"),
        ("11 shims active", "stale shim count"),
        ("PIDs = [shim_or_child_pid]", "unsafe cgroup PID spec"),
        ("FailureClass", "stale enum name (renamed to OutcomeClass)"),
        ("est_wait_s", "stale IPC field name"),
        ("deadline_s`", "stale IPC field name"),
        ("run/submit/wait", "stale MCP tool list"),
        ('"nextest", "go"', "stale binary shim name"),
    ]

    issues = 0
    for path, lines in lines_by_file.items():
        rel = os.path.relpath(path, ROOT)
        in_code = False
        code_lang = ""
        mermaid_lines: list[tuple[int, str]] = []
        for idx, line in enumerate(lines, 1):
            m = cjk_cyrillic.search(line)
            if m:
                print(f"[BAD-CHAR] {rel}:{idx}: {m.group(0)!r} -> {line.strip()[:120]}")
                issues += 1
            for pat, desc in forbidden:
                if pat in line:
                    print(f"[STALE/TYPO] {rel}:{idx} ({desc}): {line.strip()[:120]}")
                    issues += 1
            if line.strip().startswith("```"):
                if not in_code:
                    in_code = True
                    code_lang = line.strip()[3:].strip()
                    mermaid_lines = []
                else:
                    if code_lang == "mermaid":
                        for ml_idx, ml in mermaid_lines:
                            stripped = ml.strip()
                            if not stripped or stripped.startswith((
                                "flowchart", "graph", "sequenceDiagram", "stateDiagram",
                                "subgraph", "end", "participant", "loop",
                            )):
                                continue
                            if re.search(r'\[[^"\]]*\([^)]*\)[^"\]]*\]', stripped):
                                print(f"[MERMAID-UNQUOTED] {rel}:{ml_idx}: {stripped}")
                                issues += 1
                            if re.search(r'\{[^"\}]*\([^)]*\)[^"\}]*\}', stripped):
                                print(f"[MERMAID-UNQUOTED-DIAMOND] {rel}:{ml_idx}: {stripped}")
                                issues += 1
                    in_code = False
                    code_lang = ""
            elif in_code and code_lang == "mermaid":
                mermaid_lines.append((idx, line))

        in_code = False
        for idx, line in enumerate(lines, 1):
            if line.strip().startswith("```"):
                in_code = not in_code
                continue
            if in_code:
                continue
            for m in link_re.finditer(line):
                label, target = m.group(1), m.group(2)
                if target.startswith(("http://", "https://")):
                    continue
                parts = target.split("#", 1)
                path_part = parts[0]
                anchor = parts[1] if len(parts) > 1 else None
                if path_part:
                    resolved = os.path.normpath(os.path.join(os.path.dirname(path), path_part))
                    if not os.path.exists(resolved):
                        print(f"[BROKEN-LINK] {rel}:{idx}: [{label}]({target}) -> {resolved}")
                        issues += 1
                        continue
                else:
                    resolved = os.path.normpath(path)
                if anchor and resolved in headings_by_file and anchor not in headings_by_file[resolved]:
                    print(f"[BROKEN-ANCHOR] {rel}:{idx}: [{label}]({target})")
                    issues += 1

    print(f"Verified {len(files)} markdown files; issues={issues}")
    return 1 if issues else 0


if __name__ == "__main__":
    sys.exit(main())
