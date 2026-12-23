#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Time one qtop render of a large synthetic Slurm cluster with a base checkout and this one.

Usage:
    python3 tools/perf_budget.py --base ../base [--jobs 100000 --nodes 10000 --budget 5]

A measurement alternates base and head renders --repeats times on the same machine and keeps each
side's fastest wall time, the least noisy estimate. When the head is more than --budget percent
slower, a second measurement follows and both are reported, so a one-off fluctuation shows as
such; the check fails only when both measurements exceed the budget. The report goes to
$GITHUB_STEP_SUMMARY when set, else to stdout.
"""

import argparse
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import List, Tuple

HEAD = Path(__file__).resolve().parents[1]
CORES = 16


def write_cluster(directory: Path, jobs: int, nodes: int) -> None:
    """Write squeue.txt and sinfo.txt of a full cluster: two-core jobs, a quarter of them pending."""
    running = min(jobs * 3 // 4, nodes * CORES // 2)
    with open(str(directory / "sinfo.txt"), "w", encoding="utf-8") as stream:
        stream.writelines("cn%05d|batch*|%s|%d\n" % (node, "mix" if node % 10 == 0 else "alloc", CORES) for node in range(nodes))
    with open(str(directory / "squeue.txt"), "w", encoding="utf-8") as stream:
        stream.writelines(
            "%d|user%03d|%s|batch|2|%s\n" % (100000 + job, job * 7 % 250, "R" if job < running else "PD", "cn%05d" % (job % nodes) if job < running else "(Priority)")
            for job in range(jobs)
        )


def render_seconds(checkout: Path, source: Path) -> float:
    """Return the wall time of one qtop -b slurm render of source by checkout's qtop."""
    command = [sys.executable, str(checkout / "qtop"), "-b", "slurm", "-s", str(source), "-c", "ON", "-F"]
    # Both checkouts compile into a fresh cache: one with .pyc files already would look 5% faster.
    env = dict(os.environ, XDG_STATE_HOME=str(source), PYTHONPYCACHEPREFIX=str(source / "pycache"), PYTHONDONTWRITEBYTECODE="")
    start = time.perf_counter()
    subprocess.run(command, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, env=env)
    return time.perf_counter() - start


def measure(base: Path, source: Path, repeats: int) -> Tuple[float, float]:
    """Alternate base and head renders repeats times; return each side's fastest seconds."""
    pairs = [(render_seconds(base, source), render_seconds(HEAD, source)) for _ in range(repeats)]
    return min(pair[0] for pair in pairs), min(pair[1] for pair in pairs)


def slower_percent(timing: Tuple[float, float]) -> float:
    """Return how much slower the head is than the base, in percent (negative when faster)."""
    return 100.0 * (timing[1] - timing[0]) / timing[0]


def report(timings: List[Tuple[float, float]], budget: float, jobs: int, nodes: int) -> str:
    """Return the Markdown table of every measurement and the verdict."""
    over = all(slower_percent(timing) > budget for timing in timings)
    lines = ["## Render time, %d jobs on %d nodes (budget +%g%%)" % (jobs, nodes, budget), "", "| run | base s | head s | head vs base |", "|---|---|---|---|"]
    lines += ["| %d | %.3f | %.3f | %+.1f%% |" % (number, timing[0], timing[1], slower_percent(timing)) for number, timing in enumerate(timings, 1)]
    if len(timings) > 1:
        lines += ["", "The first run exceeded the budget, so a second one ran: %s." % ("both exceed it" if over else "the second is within it, a fluctuation")]
    return "\n".join(lines + ["", "**%s**" % ("Over budget" if over else "Within budget"), ""])


def main(argv: List[str]) -> int:
    """Measure base and head render times; rerun once when over budget; return 1 if both runs are."""
    parser = argparse.ArgumentParser(description="Time a large synthetic qtop render with a base checkout and this one.")
    parser.add_argument("--base", type=Path, required=True, help="checkout of the base commit")
    parser.add_argument("--jobs", type=int, default=100000)
    parser.add_argument("--nodes", type=int, default=10000)
    parser.add_argument("--repeats", type=int, default=5, help="alternating base/head renders per run (default: %(default)s)")
    parser.add_argument("--budget", type=float, default=5.0, help="allowed slowdown in percent (default: %(default)s)")
    args = parser.parse_args(argv)
    with tempfile.TemporaryDirectory() as scratch:
        source = Path(scratch).resolve()
        write_cluster(source, args.jobs, args.nodes)
        timings = [measure(args.base.resolve(), source, args.repeats)]
        if slower_percent(timings[0]) > args.budget:
            timings.append(measure(args.base.resolve(), source, args.repeats))
    text = report(timings, args.budget, args.jobs, args.nodes)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    with open(summary, "a", encoding="utf-8") if summary else os.fdopen(os.dup(1), "w") as stream:
        stream.write(text)
    return 1 if all(slower_percent(timing) > args.budget for timing in timings) else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
