#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Mutate a random sample of operators and constants and report the mutants the tests let pass.

A survivor is a change of behaviour no test notices: a missing assertion, or dead code. Each
mutant flips one token (== to !=, < to >=, and to or, True to False, 0 to 1, ...) in a temporary
git worktree of HEAD and runs the tests that cover that file; the working tree is never touched.
It is a sample for review, not a gate: the seed is printed so a run can be repeated.
"""

import argparse
import ast
import io
import os
import random
import shlex
import subprocess
import sys
import tempfile
import tokenize
from pathlib import Path

try:
    from tools.changed_tests import covering_tests
except ImportError:
    from changed_tests import covering_tests

ROOT = Path(__file__).resolve().parents[1]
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


def mutants(path, source):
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


def apply(source, mutant):
    """Return source with mutant applied."""
    _, line, column, old, new = mutant
    lines = source.splitlines(True)
    text = lines[line - 1]
    lines[line - 1] = text[:column] + new + text[column + len(old) :]
    return "".join(lines)


def main(argv=None, cwd=ROOT):
    """Run a sample of mutants; return 1 if any survived and --strict, 2 if the tests fail unmutated."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", help="files to mutate (default: the core modules and configuration.py)")
    parser.add_argument("--count", type=int, default=10, help="mutants to run; 0 runs them all")
    parser.add_argument("--seed", type=int, default=None)
    parser.add_argument("--python", default=sys.executable, help="interpreter command, may carry arguments (uv run ... python)")
    parser.add_argument("--pytest-args", default="", help="extra pytest arguments, such as -n auto")
    parser.add_argument("--timeout", type=float, default=300, help="seconds per mutant; a timeout counts as killed")
    parser.add_argument("--strict", action="store_true", help="exit 1 when a mutant survives")
    args = parser.parse_args(argv)
    seed = random.randrange(10**6) if args.seed is None else args.seed
    survivors = []
    checked = set()
    with tempfile.TemporaryDirectory(prefix="qtop-mutants-") as parent:
        tree = os.path.join(parent, "tree")
        subprocess.check_call(["git", "worktree", "add", "--detach", "--quiet", tree, "HEAD"], cwd=str(cwd))
        try:
            tests = {str(path.relative_to(tree)): path.read_text(encoding="utf-8") for path in Path(tree).glob("tests/**/test_*.py")}
            # no bytecode: a mutant of the same size and second as the last one would run its stale .pyc
            env = dict(os.environ, PYTHONPATH=tree, PYTHONDONTWRITEBYTECODE="1")

            def tests_pass(selected):
                command = [*shlex.split(args.python), "-m", "pytest", "-x", "-q", "-p", "no:cacheprovider", *shlex.split(args.pytest_args), *selected]
                try:
                    return subprocess.call(command, cwd=tree, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=args.timeout) == 0
                except subprocess.TimeoutExpired:
                    return False

            paths = args.paths or sorted(str(path.relative_to(tree)) for path in Path(tree).glob("qtop_py/core_*.py")) + ["qtop_py/configuration.py"]
            pool = [mutant for path in paths for mutant in mutants(path, (Path(tree) / path).read_text(encoding="utf-8"))]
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
                target.write_text(apply(original, mutant), encoding="utf-8")
                try:
                    passed = tests_pass(selected)
                finally:
                    target.write_text(original, encoding="utf-8")
                label = "%s:%d: %s -> %s" % (mutant[0], mutant[1], mutant[3], mutant[4])
                if passed:
                    survivors.append(label)
                print(("SURVIVED " if passed else "killed   ") + label + (" (whole suite)" if selected == ["tests"] else ""))
        finally:
            subprocess.call(["git", "worktree", "remove", "--force", tree], cwd=str(cwd))
    print("mutation-sample: %d survived of %d" % (len(survivors), len(sample)))
    return 1 if survivors and args.strict else 0


if __name__ == "__main__":
    sys.exit(main())
