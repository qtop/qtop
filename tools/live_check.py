#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run qtop against a live scheduler and compare its jobs, nodes and users with the scheduler's own.

Usage (inside a scheduler container, see cicd-tests/live/):
    python3 tools/live_check.py --backend slurm --jobs 9 --nodes 1 --users alice,a_very_long_username_01

The expected numbers come from the scheduler's own commands; qtop's come from its -E export.
Exits non-zero on any difference, after printing qtop's screen and both sides.
"""

import argparse
import glob
import json
import os
import subprocess
import sys
import tempfile
from typing import Dict, List

QTOP = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "qtop")


def observed(backend: str) -> Dict[str, object]:
    """Run qtop once with -E and return its job count, node count and sorted users."""
    with tempfile.TemporaryDirectory() as savepath:
        proc = subprocess.run(
            [sys.executable, QTOP, "-b", backend, "-c", "OFF", "-E", "-o", "savepath=" + savepath],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            universal_newlines=True,
            timeout=120,
            check=False,
        )
        print(proc.stdout)
        exports = sorted(glob.glob(os.path.join(savepath, "qtop_json_*.json")))
        if proc.returncode != 0 or not exports:
            raise SystemExit("qtop -b %s failed (exit %d) or exported nothing" % (backend, proc.returncode))
        with open(exports[0], encoding="utf-8") as stream:
            state = json.load(stream)
    return {"jobs": len(state["jobs"]), "nodes": len(state["nodes"]), "users": sorted({job["user"] for job in state["jobs"]})}


def main(argv: List[str]) -> int:
    """Compare qtop's view of a live scheduler with the expected counts; return 1 on any difference."""
    parser = argparse.ArgumentParser(description="Compare qtop's jobs, nodes and users with a live scheduler's own.")
    parser.add_argument("--backend", required=True)
    parser.add_argument("--jobs", type=int, required=True, help="jobs and array tasks the scheduler lists")
    parser.add_argument("--nodes", type=int, required=True)
    parser.add_argument("--users", required=True, help="comma-separated owners of those jobs")
    args = parser.parse_args(argv)
    expected = {"jobs": args.jobs, "nodes": args.nodes, "users": sorted(set(args.users.split(",")))}
    seen = observed(args.backend)
    for key, value in expected.items():
        print("%-6s scheduler %-40s qtop %s%s" % (key, value, seen[key], "" if seen[key] == value else "   <-- differs"))
    return 0 if seen == expected else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
