#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run the tests that cover some code: of the changed files, of each commit, or against mutants of the code.

changed  prints the test files that cover the files changed since a base ref, for a quick inner loop.
  A changed test runs itself. A changed module qtop_py/a/b.py maps to tests/test_b.py,
  tests/plugins/test_b.py and every test that imports it. Any other file maps to the tests that
  name its path or file name. This is a heuristic for speed, not a gate: make test still runs all.

commits  checks every commit since a base ref on its own: ruff, ruff format and its covering tests.
  The branch tip passing is not enough when commits are split by prefix: an earlier commit may
  not build. Uncommitted changes are not checked. A commit is not checked again when its tree, its
  parent's tree, this script, the interpreter command and the pytest arguments already passed
  together: passes are kept in qtop-check-commits.passed in git's common directory, shared by every
  worktree; --fresh ignores them.

mutants  mutates a random sample of operators and constants and reports what the tests let pass.
  A survivor is a change of behaviour no test notices: a missing assertion, or dead code. Each
  mutant flips one token (== to !=, < to >=, and to or, True to False, 0 to 1, ...) and runs the
  tests that cover that file. It is a sample for review, not a gate: the seed is printed so a run
  can be repeated.

Commits and mutants run in a temporary git worktree, so the working tree is never touched.
"""

import argparse
import ast
import contextlib
import hashlib
import io
import json
import os
import random
import re
import shlex
import subprocess
import sys
import tempfile
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
# This script decides which checks and tests run, so a commit's pass is only valid for the same script.
CHECKER = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:16]
SWAPS = {
    "==": "!=",
    "!=": "==",
    "<": ">=",
    ">=": "<",
    ">": "<=",
    "<=": ">",
    "+": "-",
    "-": "+",
    "and": "or",
    "or": "and",
    "True": "False",
    "False": "True",
    "0": "1",
    "1": "0",
}


def git(*args, cwd=ROOT):
    """Return git's output lines."""
    return [line for line in subprocess.check_output(["git", *args], cwd=str(cwd), universal_newlines=True).split("\n") if line]


def test_files(root):
    """Return {path: text} of the test files under root."""
    return {str(path.relative_to(root)): path.read_text(encoding="utf-8") for path in Path(root).glob("tests/**/test_*.py")}


@contextlib.contextmanager
def worktree(commit, cwd):
    """Give the path of a temporary worktree of commit, removed afterwards."""
    with tempfile.TemporaryDirectory(prefix="qtop-tests-") as parent:
        tree = os.path.join(parent, commit[:12])
        git("worktree", "add", "--detach", "--quiet", tree, commit, cwd=cwd)
        try:
            yield tree
        finally:
            git("worktree", "remove", "--force", tree, cwd=cwd)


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


def changed(args, cwd):
    """Print the covering test files, space-separated; staged, unstaged and untracked changes count too."""
    base = git("merge-base", args.base_ref, "HEAD", cwd=cwd)[0]
    paths = set(git("diff", "--name-only", base, cwd=cwd) + git("ls-files", "--others", "--exclude-standard", cwd=cwd))
    print(" ".join(covering_tests(sorted(path for path in paths if Path(cwd, path).exists()), test_files(cwd))))
    return 0


def check(commit, python, cwd=ROOT, pytest_args=""):
    """Return the names of the checks commit fails, run in a temporary worktree of it."""
    failed = []
    with worktree(commit, cwd) as tree:
        paths = git("diff-tree", "--no-commit-id", "--name-only", "-r", "--root", commit, cwd=cwd)
        steps = [("ruff check", ["-m", "ruff", "check", "--quiet", "."]), ("ruff format", ["-m", "ruff", "format", "--check", "--quiet", "."])]
        selected = covering_tests([path for path in paths if os.path.exists(os.path.join(tree, path))], test_files(tree))
        steps += [("tests", ["-m", "pytest", "-q", "-p", "no:cacheprovider", *shlex.split(pytest_args), *selected])] if selected else []
        env = dict(os.environ, PYTHONPATH=tree)
        for name, command in steps:
            if subprocess.call([*shlex.split(python), *command], cwd=tree, env=env) != 0:
                failed.append(name)
    return failed


def pass_key(commit, python, pytest_args="", cwd=ROOT):
    """Return what decides a commit's result: its tree, its parent's tree (the changed files), the checker and how it runs."""
    tree, *parents = git("show", "-s", "--format=%T %P", commit, cwd=cwd)[0].split()
    parent_tree = git("show", "-s", "--format=%T", parents[0], cwd=cwd)[0] if parents else "root"
    return " ".join((tree, parent_tree, CHECKER, json.dumps([python, pytest_args])))


def commits(args, cwd):
    """Check the branch commits oldest first; return 1 when any fails."""
    cache = Path(cwd, git("rev-parse", "--git-common-dir", cwd=cwd)[0], "qtop-check-commits.passed")
    passed = set() if args.fresh or not cache.exists() else set(cache.read_text(encoding="utf-8").splitlines())
    found = git("rev-list", "--reverse", "--no-merges", args.base_ref + "..HEAD", cwd=cwd)
    keys = {commit: pass_key(commit, args.python, args.pytest_args, cwd) for commit in found}
    failures = [(commit, None if keys[commit] in passed else check(commit, args.python, cwd, args.pytest_args)) for commit in found]
    for commit, failed in failures:
        subject = git("log", "-1", "--format=%s", commit, cwd=cwd)[0]
        print("%s %s %s" % (commit[:9], "FAIL " + ", ".join(failed) if failed else "ok" if failed == [] else "ok (passed before)", subject))
    with cache.open("a", encoding="utf-8") as stream:
        stream.writelines(keys[commit] + "\n" for commit, failed in failures if failed == [])
    return 1 if any(failed for _, failed in failures) else 0


def flips(path, source):
    """Return (path, line, column, old, new) for every token of source that SWAPS can flip and that runs."""
    found = []
    typing_only = set()  # lines under if TYPE_CHECKING:, which only type checkers read
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.If) and isinstance(node.test, ast.Name) and node.test.id == "TYPE_CHECKING":
            typing_only.update(range(node.lineno, 1 + max(getattr(part, "lineno", 0) for child in node.body for part in ast.walk(child))))
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type in (tokenize.OP, tokenize.NAME, tokenize.NUMBER) and token.string in SWAPS and token.start[0] not in typing_only:
            found.append((path, token.start[0], token.start[1], token.string, SWAPS[token.string]))
    return found


def mutated(source, mutant):
    """Return source with mutant applied."""
    _, line, column, old, new = mutant
    lines = source.splitlines(True)
    text = lines[line - 1]
    lines[line - 1] = text[:column] + new + text[column + len(old) :]
    return "".join(lines)


def mutants(args, cwd):
    """Run a sample of mutants; return 1 if any survived and --strict, 2 if the tests fail unmutated."""
    seed = random.randrange(10**6) if args.seed is None else args.seed
    survivors = []
    checked = set()
    with worktree("HEAD", cwd) as tree:
        tests = test_files(tree)
        # no bytecode: a mutant of the same size and second as the last one would run its stale .pyc
        env = dict(os.environ, PYTHONPATH=tree, PYTHONDONTWRITEBYTECODE="1")

        def tests_pass(selected):
            command = [*shlex.split(args.python), "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", *shlex.split(args.pytest_args), *selected]
            try:
                return subprocess.call(command, cwd=tree, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=args.timeout) == 0
            except subprocess.TimeoutExpired:
                return False

        paths = args.paths or sorted(str(path.relative_to(tree)) for path in Path(tree).glob("qtop_py/core_*.py")) + ["qtop_py/configuration.py"]
        pool = [mutant for path in paths for mutant in flips(path, (Path(tree) / path).read_text(encoding="utf-8"))]
        sample = pool if args.count <= 0 or args.count >= len(pool) else random.Random(seed).sample(pool, args.count)
        print("mutation-sample: %d of %d mutants, seed %d" % (len(sample), len(pool), seed))
        for mutant in sorted(sample):
            target = Path(tree) / mutant[0]
            original = target.read_text(encoding="utf-8")
            selected = covering_tests([mutant[0]], tests) or ["tests"]  # no test names the file: run them all
            if tuple(selected) not in checked:  # a test that fails anyway would count every mutant as killed
                if not tests_pass(selected):
                    print("mutation-sample: the tests fail before any mutation: " + " ".join(selected))
                    return 2
                checked.add(tuple(selected))
            target.write_text(mutated(original, mutant), encoding="utf-8")
            try:
                passed = tests_pass(selected)
            finally:
                target.write_text(original, encoding="utf-8")
            label = "%s:%d: %s -> %s" % (mutant[0], mutant[1], mutant[3], mutant[4])
            if passed:
                survivors.append(label)
            print(("SURVIVED " if passed else "killed   ") + label + (" (whole suite)" if selected == ["tests"] else ""))
    print("mutation-sample: %d survived of %d" % (len(survivors), len(sample)))
    return 1 if survivors and args.strict else 0


def main(argv=None, cwd=ROOT):
    """Run the verb that the arguments name."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    verbs = parser.add_subparsers(dest="verb", metavar="VERB")
    verbs.required = True
    base = argparse.ArgumentParser(add_help=False)
    base.add_argument("--base-ref", default="origin/develop")
    runner = argparse.ArgumentParser(add_help=False)
    runner.add_argument("--python", default=sys.executable, help="interpreter command, may carry arguments (uv run ... python)")
    runner.add_argument("--pytest-args", default="", help="extra pytest arguments, such as -n auto")
    verbs.add_parser("changed", parents=[base], help="print the tests that cover the changed files").set_defaults(run=changed)
    verb = verbs.add_parser("commits", parents=[base, runner], help="check every commit since the base ref on its own")
    verb.add_argument("--fresh", action="store_true", help="check every commit again, ignoring earlier passes")
    verb.set_defaults(run=commits)
    verb = verbs.add_parser("mutants", parents=[runner], help="report the mutants of a random sample that the tests let pass")
    verb.add_argument("paths", nargs="*", help="files to mutate (default: the core modules and configuration.py)")
    verb.add_argument("--count", type=int, default=10, help="mutants to run; 0 runs them all")
    verb.add_argument("--seed", type=int, default=None)
    verb.add_argument("--timeout", type=float, default=300, help="seconds per mutant; a timeout counts as killed")
    verb.add_argument("--strict", action="store_true", help="exit 1 when a mutant survives")
    verb.set_defaults(run=mutants)
    args = parser.parse_args(argv)
    return args.run(args, cwd)


if __name__ == "__main__":
    sys.exit(main())
