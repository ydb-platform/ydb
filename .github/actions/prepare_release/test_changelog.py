import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().with_name("changelog.py")
CLI = SCRIPT.parents[3] / "ydb/apps/ydb"


class ChangelogTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.fragments = self.root / "changelog.d"
        self.fragments.mkdir()
        for path in ("towncrier.toml", "changelog.d/template.md", "changelog.d/README.md"):
            shutil.copyfile(CLI / path, self.root / path)
        self.history = self.root / "CHANGELOG.md"
        self.history.write_text("## 1.0.0 ##\n\n* First release.\n")
        (self.root / "version.txt").write_text("1.0.0\n")

    def changelog(self, *args, error=None):
        result = subprocess.run(
            [sys.executable, SCRIPT, *args], cwd=self.root, capture_output=True, text=True
        )
        if error is not None:
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(error, result.stderr)
        else:
            self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_preview_and_release(self):
        previous = self.history.read_text()
        (self.fragments / "a.bugfix.md").write_text("Fixed a bug.\n")
        (self.fragments / "b.feature.md").write_text("Added a command.\n")
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)

        entries = "### Features\n\n* Added a command.\n\n### Bug fixes\n\n* Fixed a bug.\n\n"
        self.assertIn(entries, self.changelog())
        self.assertEqual(self.history.read_text(), previous)

        self.changelog("--release-version", "1.1.0")
        self.assertEqual(self.history.read_text(), "## 1.1.0 ##\n\n" + entries + previous)
        self.assertEqual({p.name for p in self.fragments.iterdir()}, {"README.md", "template.md"})
        subprocess.run(["git", "diff", "--exit-code"], cwd=self.root, check=True)

        self.changelog()
        self.changelog("--release-version", "1.1.1", error="No pending changelog entries")

    def test_invalid_fragments(self):
        for name, text, error in [
            ("typo.fix.md", "Text", "Invalid fragment name"),
            ("empty.feature.md", "  \n", "Write a changelog entry"),
            ("list.bugfix.md", "* Text", "without a heading or bullet"),
        ]:
            with self.subTest(name=name):
                fragment = self.fragments / name
                fragment.write_text(text)
                self.changelog(error=error)
                fragment.unlink()


if __name__ == "__main__":
    unittest.main()
