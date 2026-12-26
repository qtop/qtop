#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Print the test files that cover the files changed since a base ref, for a quick inner loop.

A changed test runs itself. A changed module qtop_py/a/b.py maps to tests/test_b.py,
tests/plugins/test_b.py and every test that imports it. Any other file maps to the tests that
name its path or file name. This is a heuristic for speed, not a gate: make test still runs all.
"""

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def changed_files(base):
    """Return the paths changed since base, staged, unstaged and untracked included."""

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=str(ROOT), universal_newlines=True).split("\n")

    committed = git("diff", "--name-only", git("merge-base", base, "HEAD")[0])
    return sorted({path for path in committed + git("ls-files", "--others", "--exclude-standard") if path and (ROOT / path).exists()})


def module_patterns(path):
    """Return the regular expressions an import of module path would match."""
    parts = Path(path).with_suffix("").parts
    dotted, package, name = ".".join(parts), ".".join(parts[:-1]), parts[-1]
    return [re.escape(dotted) + r"\b", r"from %s import [^\n]*\b%s\b" % (re.escape(package), re.escape(name))]


def covering_tests(paths, tests):
    """Return the sorted test files of tests ({path: text}) that cover paths."""
    found = set()
    for path in paths:
        if path in tests:
            found.add(path)
            continue
        if path.startswith("qtop_py/") and path.endswith(".py"):
            stem = Path(path).stem
            found |= {test for test in ("tests/test_%s.py" % stem, "tests/plugins/test_%s.py" % stem) if test in tests}
            patterns = [re.compile(pattern) for pattern in module_patterns(path)]
        else:
            patterns = [re.compile(re.escape(path)), re.compile(r"\b%s\b" % re.escape(Path(path).name))]
        found |= {test for test, text in tests.items() if any(pattern.search(text) for pattern in patterns)}
    return sorted(found)


def main(argv=None):
    """Print the covering test files, space-separated, for make dev-test-changed."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-ref", default="origin/develop")
    args = parser.parse_args(argv)
    tests = {str(path.relative_to(ROOT)): path.read_text(encoding="utf-8") for path in (ROOT / "tests").rglob("test_*.py")}
    print(" ".join(covering_tests(changed_files(args.base_ref), tests)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
