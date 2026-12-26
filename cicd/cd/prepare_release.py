## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Preview or write synchronized release files; never commit, tag or publish."""

import argparse
import datetime
import difflib
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from typing import Final

ROOT: "Final" = Path(__file__).resolve().parents[2]
RELEASE: "Final" = r"0\.9\.[0-9]{8}(?:\.post[1-9][0-9]*)?"  # .postN repeats a date (PEP 440)


def iso_date(version):
    """Return the date inside a version as YYYY-MM-DD."""
    return datetime.datetime.strptime(version[4:12], "%Y%m%d").strftime("%Y-%m-%d")


def release_plan(root, VERSION, files):
    """Validate a date version and return all file edits without changing files.

    files hold the version, and maybe its date; the first is the package's, {version} in a name renames it.
    """
    if not re.fullmatch(RELEASE, VERSION):
        raise ValueError("expected 0.9.YYYYMMDD or 0.9.YYYYMMDD.postN")
    date = iso_date(VERSION)
    match = re.search(r'__version__ = "([^"]+)"', (root / files[0]).read_text())
    if match is None:
        raise ValueError("package version assignment was not found")
    old = match.group(1)
    if VERSION <= old:
        raise ValueError("release version must advance")
    changelog = (root / "CHANGELOG.md").read_text()
    if "## " + VERSION in changelog:
        raise ValueError("release already exists in changelog")
    if "## Unreleased\n" not in changelog:
        changelog = changelog.replace("\n## ", "\n## Unreleased\n\n## ", 1)
    intro, pending = changelog.split("## Unreleased\n", 1)
    notes, history = pending.split("\n## ", 1)
    notes = notes.strip()
    changelog = intro + "## " + VERSION + "\n\n" + (notes + "\n" if notes else "")
    changelog += "- Release: update version metadata to " + VERSION + "\n\n## " + history
    edits = {"CHANGELOG.md": changelog}
    for name in files:
        before, after = name.format(version=old), name.format(version=VERSION)
        if after != before:
            if (root / after).exists():
                raise ValueError(after + " already exists")
            edits[before] = None
        edits[after] = (root / before).read_text().replace(iso_date(old), date).replace(old, VERSION)
    return edits


def main():
    """Preview the branch-derived release, requiring --write to edit files."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", help="files that hold the version, the package's first; {version} stands for it in a name")
    parser.add_argument("--version")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    branch = subprocess.check_output(["git", "branch", "--show-current"], cwd=str(ROOT), universal_newlines=True).strip()
    VERSION = args.version or "0.9." + branch[:8]
    try:
        edits = release_plan(ROOT, VERSION, args.files)
        for tag in (VERSION, "v" + VERSION):
            if subprocess.call(["git", "show-ref", "--verify", "--quiet", "refs/tags/" + tag], cwd=str(ROOT)) == 0:
                raise ValueError("release tag already exists: " + tag)
        dirty = subprocess.check_output(["git", "diff", "--name-only", "HEAD", "--"] + list(edits), cwd=str(ROOT), universal_newlines=True)
        if args.write and dirty:
            raise ValueError("release files have uncommitted edits: " + dirty.strip())
        for name, content in edits.items():
            path = ROOT / name
            before = path.read_text() if path.exists() else ""
            print("".join(difflib.unified_diff(before.splitlines(True), (content or "").splitlines(True), fromfile=name, tofile=name)), end="")
        if args.write:
            for name, content in edits.items():
                path = ROOT / name
                if content is not None:
                    path.write_text(content)
                    continue
                renamed = re.sub(RELEASE, VERSION, name)
                if renamed == name or renamed not in edits or subprocess.call(["git", "mv", "--", name, renamed], cwd=str(ROOT)) != 0:
                    path.unlink()
            # Bare (October) and lightweight tags crept in by hand; name the one way to make them, signed.
            print("next: after the release PR merges, sign its merge commit and push the tag:", file=sys.stderr)
            print("  make cd-release-sign", file=sys.stderr)
    except (ValueError, OSError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
