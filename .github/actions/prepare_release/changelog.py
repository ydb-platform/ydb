"""Validate and preview Towncrier fragments, or consume them on a release branch."""

import argparse
from pathlib import Path
import re
import subprocess


def check_fragments():
    fragments = []
    for path in sorted(Path("changelog.d").iterdir()):
        if path.name in {"README.md", "template.md"}:
            continue
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*\.(feature|improvement|bugfix)\.md", path.name):
            raise SystemExit(f"Invalid fragment name: {path}. See changelog.d/README.md")
        if path.is_symlink() or not path.is_file():
            raise SystemExit(f"Expected a regular file: {path}")
        text = path.read_text(encoding="utf-8").strip()
        if not text or re.match(r"(?:#{1,6}|[-*+])\s", text):
            raise SystemExit(f"Write a changelog entry without a heading or bullet in {path}")
        fragments.append(path)
    return fragments


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-version", help="Update CHANGELOG.md and remove the fragments")
    args = parser.parse_args()

    fragments = check_fragments()
    if args.release_version:
        if not fragments:
            raise SystemExit("No pending changelog entries")
        current = Path("version.txt").read_text(encoding="utf-8").strip()
        if not Path("CHANGELOG.md").read_text(encoding="utf-8").startswith(f"## {current} ##\n"):
            raise SystemExit("Expected the latest release first in CHANGELOG.md. Move pending entries to changelog.d/")

    subprocess.run(
        [
            "pipx", "run", "--spec", "towncrier==25.8.0", "towncrier", "build",
            "--version", args.release_version or "Unreleased",
            "--yes" if args.release_version else "--draft",
        ],
        check=True,
    )
    if args.release_version and any(path.exists() for path in fragments):
        raise SystemExit("Towncrier did not remove all changelog fragments")


if __name__ == "__main__":
    main()
