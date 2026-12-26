#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Print the GitHub release notes of a version from its CHANGELOG section; read-only.

Each item gets the emoji of its prefix (cicd/cd/changelog.py). With --pr, the pull requests are
listed by title and author, read with the gh CLI; the leading date and tags of a title are left
out. The suggested release title and the gh command that drafts the release go to stderr.
--pr-summary prints the section's items as the Summary bullets of a pull request description instead.
"""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

try:
    from cicd.cd.changelog import EMOJI, prefix_of, sections
except ImportError:
    from changelog import EMOJI, prefix_of, sections

ROOT = Path(__file__).resolve().parents[2]
TITLE_TAGS = re.compile(r"^(?:\d{8}\s+)?(?:\([^)]*\)\s*)*")


def gh_pull_request(repo, number):
    """Return (title, author login, url) of a pull request, read with the gh CLI."""
    output = subprocess.check_output(["gh", "pr", "view", str(number), "--repo", repo, "--json", "title,author,url"], universal_newlines=True)
    data = json.loads(output)
    return data["title"], data["author"]["login"], data["url"]


def notes(changelog, version, repo, pull_requests=()):
    """Return the release notes of version: items with emoji, pull requests and the compare link."""
    found = sections(changelog)
    versions = [name for name, _ in found]
    if version not in versions:
        raise ValueError("no CHANGELOG section %s" % version)
    index = versions.index(version)
    lines = ["## What's Changed"]
    lines += ["* %s %s" % (EMOJI[prefix_of(item)], item) if prefix_of(item) in EMOJI else "* " + item for item in found[index][1]]
    if pull_requests:
        lines += ["", "### Pull requests"]
        lines += ["* %s by @%s in %s" % (TITLE_TAGS.sub("", title), author, url) for title, author, url in pull_requests]
    if index + 1 < len(found):
        lines += ["", "**Full Changelog**: https://github.com/%s/compare/v%s...v%s" % (repo, versions[index + 1], version)]
    return "\n".join(lines) + "\n"


def pr_summary(changelog, version):
    """Return the items of version as pull request Summary bullets, one per CHANGELOG line."""
    found = dict(sections(changelog))
    if version not in found:
        raise ValueError("no CHANGELOG section %s" % version)
    return "".join("- %s\n" % item for item in found[version])


def parse_args(argv=None):
    """Parse the version, pull requests, theme and repository."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--version", help="CHANGELOG version (default: the latest)")
    parser.add_argument("--pr", type=int, action="append", default=[], help="pull request number to list; repeatable")
    parser.add_argument("--theme", default="", help="words after 'v<version>: ' in the suggested title")
    parser.add_argument("--repo", help="GitHub repository, <owner>/<name>; only --pr-summary does without")
    parser.add_argument("--pr-summary", action="store_true", help="print only the items, as pull request Summary bullets")
    args = parser.parse_args(argv)
    if not (args.repo or args.pr_summary):
        parser.error("--repo is needed")
    return args


def main(argv=None, read_pr=gh_pull_request):
    """Print the notes to stdout and the suggested title and draft command to stderr."""
    args = parse_args(argv)
    changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
    version = args.version or sections(changelog)[0][0]
    try:
        if args.pr_summary:
            sys.stdout.write(pr_summary(changelog, version))
            return 0
        body = notes(changelog, version, args.repo, [read_pr(args.repo, number) for number in args.pr])
    except (ValueError, subprocess.CalledProcessError, OSError) as exc:
        print("cd-release-notes: %s" % exc, file=sys.stderr)
        return 2
    sys.stdout.write(body)
    title = "v%s: %s" % (version, args.theme) if args.theme else "v" + version
    print("\nDraft it with:\n  gh release create v%s --repo %s --draft --verify-tag --title %r --notes-file <this output>" % (version, args.repo, title), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
