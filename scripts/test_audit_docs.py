"""Regression tests for the scope of the Markdown audit."""

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

AUDIT_SCRIPT = Path(__file__).with_name("audit_docs.py")


class AuditScopeTest(unittest.TestCase):
    def test_audits_new_and_tracked_docs_but_skips_generated_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.git(root, "init", "-q")
            self.write(root, ".gitignore", "/target/\n/node_modules/\n")
            self.write(root, "README.md", "[New](docs/new page.md#new-page)\n")
            self.git(root, "add", "README.md")
            self.write(root, "docs/new page.md", "# New page\n")
            self.write(root, "target/replay/README.md", "[Broken](missing.md)\n")
            self.write(root, "node_modules/data/README.md", "[Broken](missing.md)\n")
            self.write(root, ".git/README.md", "[Broken](missing.md)\n")

            result = self.audit(root)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Verified 2 markdown files; issues=0", result.stdout)

            self.write(root, "docs/new page.md", "# New page\n[Broken](missing.md)\n")
            result = self.audit(root)
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            self.assertIn("[BROKEN-LINK] docs/new page.md:2", result.stdout)
            self.assertIn("Verified 2 markdown files; issues=1", result.stdout)

    def test_audits_source_export_without_git_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.write(root, "README.md", "[Guide](docs/guide.md#guide)\n")
            self.write(root, "docs/guide.md", "# Guide\n")
            self.write(root, "target/generated/README.md", "[Broken](missing.md)\n")
            self.write(root, "node_modules/data/README.md", "[Broken](missing.md)\n")
            result = self.audit(root)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("Verified 2 markdown files; issues=0", result.stdout)

    @staticmethod
    def write(root: Path, path: str, content: str) -> None:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")

    @staticmethod
    def git(root: Path, *args: str) -> None:
        subprocess.run(["git", *args], cwd=root, check=True, capture_output=True)

    @staticmethod
    def audit(root: Path) -> subprocess.CompletedProcess[str]:
        script = root / "scripts" / AUDIT_SCRIPT.name
        AuditScopeTest.write(
            root, "scripts/" + AUDIT_SCRIPT.name, AUDIT_SCRIPT.read_text(encoding="utf-8")
        )
        return subprocess.run([sys.executable, script], capture_output=True, text=True)


if __name__ == "__main__":
    unittest.main()
