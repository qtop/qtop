#!/usr/bin/env python3
##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2026 qtop contributors
##
## SPDX-License-Identifier: MIT
##

"""Compare committed sample-gate timings across CPython and PyPy."""

import argparse
import json
import random
import subprocess
import sys
import tempfile
import time
from pathlib import Path

try:
    from tools.private_output import private_output_dir, write_private_file
except ImportError:  # run as a script: tools/ is sys.path[0]
    from private_output import private_output_dir, write_private_file

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_GATE = ROOT / "tools" / "validate_scheduler_samples.py"
RUNTIMES = ("CPython", "CPython -O", "PyPy")


def median(values):
    """Return the median of a non-empty list of durations."""
    ordered = sorted(values)
    middle = len(ordered) // 2
    if len(ordered) % 2:
        return ordered[middle]
    return (ordered[middle - 1] + ordered[middle]) / 2.0


def markdown_report(results, versions, cases, revision):
    """Format benchmark timings as a compact Markdown report."""
    baseline = median(results["CPython"])
    lines = [
        "# Committed sample-gate timing",
        "",
        "Revision: `%s`  " % revision,
        "Sample cases: %s  " % cases,
        "Runs per runtime: %s" % len(results["CPython"]),
        "",
        "| Runtime | Median | Range | Relative to CPython |",
        "|---|---:|---:|---:|",
    ]
    for runtime in RUNTIMES:
        durations = results[runtime]
        ratio = median(durations) / baseline
        lines.append("| %s (%s) | %.3f s | %.3f-%.3f s | %.2fx |" % (runtime, versions[runtime], median(durations), min(durations), max(durations), ratio))
    lines.extend(
        [
            "",
            ("Each timing covers the complete sample gate, including subprocess startup and artifact generation."),
            "",
        ]
    )
    return "\n".join(lines)


def run_gate(EXECUTABLE, OPTIMIZE, ARTIFACT_DIR):
    """Run all committed sample cases; return elapsed seconds and case count."""
    command = [EXECUTABLE]
    if OPTIMIZE:
        command.append("-O")
    command.extend(
        [
            str(SAMPLE_GATE),
            "--schedulers",
            "all",
            "--max-failures",
            "0",
            "--artifact-dir",
            str(ARTIFACT_DIR),
        ]
    )
    started = time.perf_counter()
    completed = subprocess.run(
        command,
        cwd=str(ROOT),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    elapsed = time.perf_counter() - started
    if completed.returncode:
        raise RuntimeError("sample gate failed under %s:\n%s%s" % (EXECUTABLE, completed.stdout, completed.stderr))
    with open(str(ARTIFACT_DIR / "summary.json"), encoding="utf-8") as summary_file:
        summary = json.load(summary_file)
    if summary["failed"] or summary["passed"] != summary["cases"]:
        raise RuntimeError("sample gate did not pass every committed case")
    return elapsed, summary["cases"]


def parse_args():
    """Parse benchmark options."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpython", dest="CPYTHON", default=sys.executable, help="CPython executable")
    parser.add_argument("--pypy", dest="PYPY", required=True, help="PyPy executable")
    parser.add_argument("--runs", dest="RUNS", type=int, default=5, help="Runs per runtime")
    parser.add_argument("--seed", dest="SEED", type=int, default=649, help="Seed used to shuffle runtime order")
    parser.add_argument("--artifact-dir", dest="ARTIFACT_DIR", default="artifacts/sample-benchmark", help="Report output directory")
    return parser.parse_args()


def interpreter_version(INTERPRETER):
    """Return the version string reported by an interpreter."""
    version = subprocess.check_output([INTERPRETER, "--version"], universal_newlines=True)
    return version.splitlines()[0].strip()


def main():
    """Benchmark all three runtimes and write Markdown and JSON reports."""
    args = parse_args()
    if args.RUNS < 1:
        raise SystemExit("--runs must be at least one")

    ARTIFACT_DIR = Path(args.ARTIFACT_DIR)
    if not ARTIFACT_DIR.is_absolute():
        ARTIFACT_DIR = ROOT / ARTIFACT_DIR
    try:
        ARTIFACT_DIR = private_output_dir(ARTIFACT_DIR)
    except ValueError as error:
        raise SystemExit("error: %s" % error) from None

    executables = {
        "CPython": (args.CPYTHON, False),
        "CPython -O": (args.CPYTHON, True),
        "PyPy": (args.PYPY, False),
    }
    versions = {RUNTIME: interpreter_version(EXECUTABLE) for RUNTIME, (EXECUTABLE, _) in executables.items()}
    results = dict((runtime, []) for runtime in RUNTIMES)
    CASE_COUNT = None
    order = list(RUNTIMES)
    generator = random.Random(args.SEED)
    for _ in range(args.RUNS):
        generator.shuffle(order)
        for RUNTIME in order:
            EXECUTABLE, OPTIMIZE = executables[RUNTIME]
            with tempfile.TemporaryDirectory(prefix="qtop-sample-benchmark-") as temporary_dir:
                elapsed, cases = run_gate(EXECUTABLE, OPTIMIZE, Path(temporary_dir))
            if CASE_COUNT is None:
                CASE_COUNT = cases
            elif cases != CASE_COUNT:
                raise RuntimeError("sample gate case count changed between runs")
            results[RUNTIME].append(elapsed)
            print("%s: %.3f s (%s cases)" % (RUNTIME, elapsed, cases), flush=True)

    try:
        revision = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=str(ROOT),
            universal_newlines=True,
        ).strip()
    except subprocess.CalledProcessError:
        revision = "unknown"
    report = markdown_report(results, versions, CASE_COUNT, revision)
    data = {
        "revision": revision,
        "cases": CASE_COUNT,
        "runs": args.RUNS,
        "seed": args.SEED,
        "interpreter_versions": versions,
        "timings_seconds": results,
    }
    write_private_file(ARTIFACT_DIR / "report.md", report)
    write_private_file(ARTIFACT_DIR / "timings.json", json.dumps(data, indent=2, sort_keys=True) + "\n")
    print(report, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
