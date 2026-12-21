#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Check every commit since a base ref on its own: ruff, ruff format and the tests that cover its changes.

The branch tip passing is not enough when commits are split by prefix: an earlier commit may
not build. Each commit is checked out in a temporary git worktree, so the working tree is never
touched. Uncommitted changes are not checked. A commit is not checked again when its tree, its
parent's tree, this checker's code, the interpreter command and the pytest arguments already passed
together: passes are kept in qtop-check-commits.passed in git's common directory, shared by every
worktree; --fresh ignores them.
"""

import argparse
import hashlib
import json
import os
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

try:
    from tools.changed_tests import covering_tests
except ImportError:
    from changed_tests import covering_tests

ROOT = Path(__file__).resolve().parents[1]


def git(*args, cwd=ROOT):
    """Return git's output lines."""
    return [line for line in subprocess.check_output(["git", *args], cwd=str(cwd), universal_newlines=True).split("\n") if line]


def check(commit, python, cwd=ROOT, pytest_args=""):
    """Return the names of the checks commit fails, run in a temporary worktree of it."""
    failed = []
    with tempfile.TemporaryDirectory(prefix="qtop-commit-") as parent:
        tree = os.path.join(parent, commit[:12])
        git("worktree", "add", "--detach", "--quiet", tree, commit, cwd=cwd)
        try:
            changed = git("diff-tree", "--no-commit-id", "--name-only", "-r", "--root", commit, cwd=cwd)
            tests = {str(path.relative_to(tree)): path.read_text(encoding="utf-8") for path in Path(tree).glob("tests/**/test_*.py")}
            steps = [("ruff check", ["-m", "ruff", "check", "--quiet", "."]), ("ruff format", ["-m", "ruff", "format", "--check", "--quiet", "."])]
            selected = covering_tests([path for path in changed if os.path.exists(os.path.join(tree, path))], tests)
            steps += [("tests", ["-m", "pytest", "-q", "-p", "no:cacheprovider", *shlex.split(pytest_args), *selected])] if selected else []
            env = dict(os.environ, PYTHONPATH=tree)
            for name, args in steps:
                if subprocess.call([*shlex.split(python), *args], cwd=tree, env=env) != 0:
                    failed.append(name)
        finally:
            git("worktree", "remove", "--force", tree, cwd=cwd)
    return failed


# The checker's own code decides which checks and tests run, so a pass is only valid for the same code.
CHECKER = hashlib.sha256(b"".join((ROOT / "tools" / name).read_bytes() for name in ("check_commits.py", "changed_tests.py"))).hexdigest()[:16]


def pass_key(commit, python, pytest_args="", cwd=ROOT):
    """Return what decides a commit's result: its tree, its parent's tree (the changed files), the checker and how it runs."""
    tree, *parents = git("show", "-s", "--format=%T %P", commit, cwd=cwd)[0].split()
    parent_tree = git("show", "-s", "--format=%T", parents[0], cwd=cwd)[0] if parents else "root"
    return " ".join((tree, parent_tree, CHECKER, json.dumps([python, pytest_args])))


def main(argv=None, cwd=ROOT):
    """Check the branch commits oldest first; return 1 when any fails."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base-ref", default="origin/develop")
    parser.add_argument("--python", default=sys.executable, help="interpreter command, may carry arguments (uv run ... python)")
    parser.add_argument("--pytest-args", default="", help="extra pytest arguments, such as -n auto")
    parser.add_argument("--fresh", action="store_true", help="check every commit again, ignoring earlier passes")
    args = parser.parse_args(argv)
    cache = Path(cwd, git("rev-parse", "--git-common-dir", cwd=cwd)[0], "qtop-check-commits.passed")
    passed = set() if args.fresh or not cache.exists() else set(cache.read_text(encoding="utf-8").splitlines())
    commits = git("rev-list", "--reverse", "--no-merges", args.base_ref + "..HEAD", cwd=cwd)
    keys = {commit: pass_key(commit, args.python, args.pytest_args, cwd) for commit in commits}
    failures = [(commit, None if keys[commit] in passed else check(commit, args.python, cwd, args.pytest_args)) for commit in commits]
    for commit, failed in failures:
        subject = git("log", "-1", "--format=%s", commit, cwd=cwd)[0]
        print("%s %s %s" % (commit[:9], "FAIL " + ", ".join(failed) if failed else "ok" if failed == [] else "ok (passed before)", subject))
    with cache.open("a", encoding="utf-8") as stream:
        stream.writelines(keys[commit] + "\n" for commit, failed in failures if failed == [])
    return 1 if any(failed for _, failed in failures) else 0


if __name__ == "__main__":
    sys.exit(main())
