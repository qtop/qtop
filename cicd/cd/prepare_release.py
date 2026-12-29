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
# MAJOR.MINOR.YYYYMMDD or MAJOR.MINOR.PATCH; .postN repeats a release (PEP 440)
RELEASE: "Final" = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:[0-9]{8}|0|[1-9][0-9]{0,2})(?:\.post[1-9][0-9]*)?"
ISO_DATE: "Final" = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"


def version_key(version):
    """Order versions by their numbers: 0.9.20261226 < 1.0.9 < 1.0.10 < 1.0.10.post1."""
    return [int(part) for part in re.findall(r"[0-9]+", version)]


def is_dated(version):
    """Whether the third number of a version is a date, YYYYMMDD."""
    return len(version.split(".")[2]) == 8


def iso_date(version):
    """Return a version's date as YYYY-MM-DD: the one inside it, else today."""
    day = datetime.datetime.strptime(version.split(".")[2], "%Y%m%d") if is_dated(version) else datetime.datetime.now()
    return day.strftime("%Y-%m-%d")


def package_version(path):
    """Return the version that a package's file assigns."""
    match = re.search(r'__version__ = "([^"]+)"', path.read_text())
    if match is None:
        raise ValueError("package version assignment was not found")
    return match.group(1)


def next_dated(old, day):
    """Return the version of a day, YYYYMMDD, on the line of the last version, which has to be dated too."""
    if not is_dated(old):
        raise ValueError("the last version, %s, has no date to follow: pass --version" % old)
    return ".".join(old.split(".")[:2] + [day])


def new_text(text, old, VERSION):
    """Return text with VERSION for old where a quote follows it, and VERSION's date on those lines."""
    quoted = re.compile(r"(?<![\w.])" + re.escape(old) + r"(?=[\"'])")
    lines = text.splitlines(True)
    return "".join(re.sub(ISO_DATE, iso_date(VERSION), quoted.sub(VERSION, line)) if quoted.search(line) else line for line in lines)


def release_plan(root, VERSION, files):
    """Validate a version and return all file edits without changing files.

    files hold the version, and maybe its date; the first is the package's, {version} in a name renames it.
    """
    if not re.fullmatch(RELEASE, VERSION):
        raise ValueError("expected MAJOR.MINOR.YYYYMMDD or MAJOR.MINOR.PATCH, and maybe .postN")
    iso_date(VERSION)  # refuses a date that does not exist
    old = package_version(root / files[0])
    if version_key(VERSION) <= version_key(old):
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
    changelog += "- Release: update version metadata to `" + VERSION + "`\n\n## " + history
    edits = {"CHANGELOG.md": changelog}
    for name in files:
        before, after = name.format(version=old), name.format(version=VERSION)
        if after != before:
            if (root / after).exists():
                raise ValueError(after + " already exists")
            edits[before] = None
        edits[after] = new_text((root / before).read_text(), old, VERSION)
    return edits


def main():
    """Preview the branch-derived release, requiring --write to edit files."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", help="files that hold the version, the package's first; {version} stands for it in a name")
    parser.add_argument("--version")
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    branch = subprocess.check_output(["git", "branch", "--show-current"], cwd=str(ROOT), universal_newlines=True).strip()
    try:
        VERSION = args.version or next_dated(package_version(ROOT / args.files[0]), branch[:8])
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
                names = list(edits)
                renamed = names[names.index(name) + 1]  # release_plan lists the new name right after the old one
                if subprocess.call(["git", "mv", "--", name, renamed], cwd=str(ROOT)) != 0:
                    path.unlink()
            # Bare (October) and lightweight tags crept in by hand; name the one way to make them, signed.
            print("next: after the release PR merges, sign its merge commit and push the tag:", file=sys.stderr)
            print("  make cd-release", file=sys.stderr)
    except (ValueError, OSError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
