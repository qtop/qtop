#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Render the committed sample screens with a base checkout and this one, and report which changed.

Usage:
    python3 tools/render_diff.py --base ../base --out artifacts/render-diff
    python3 tools/render_diff.py --since 2026-12-01   # every release since, to see when a screen changed

The sample gate (tools/validate_scheduler_samples.py) renders every committed fixture in each
checkout; this checkout renders twice, so a case that differs between its own runs (the
time-seeded demo) is reported as unstable, not as changed. Timestamps and the version line are
blanked before comparing. The report goes to $GITHUB_STEP_SUMMARY when set, else to stdout; the
changed screens are copied under --out. It reports and never fails: a deliberate change is fine.

With --since, it renders the last release tag before that date, each release tag from it on
(dated by a YYYYMMDD in its name, else by the day it was made) and this checkout, and reports the changes step by step,
so the release in which a screen changed is the first step that lists it.
"""

import argparse
import difflib
import os
import re
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List

ANSI = re.compile(r"\x1b\[[0-9;]*m")
VOLATILE = re.compile(r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d|v\d+\.\d+\.\d+(?:\.post\d+)?")
MAX_DIFF_LINES = 40
RELEASE_TAG = re.compile(r"v\d+\.\d+\.(\d+) (\d{8})")  # with the day it was made, for a version without a date


def render(checkout: Path, artifact_dir: Path) -> Dict[str, str]:
    """Render every sample case with checkout's own gate; return {case: normalized screen}."""
    subprocess.run(
        [sys.executable, "tools/validate_scheduler_samples.py", "--max-failures", "999", "--artifact-dir", str(artifact_dir)],
        cwd=str(checkout),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,  # a failing case still leaves its screen, which is what is compared
    )
    return {path.parent.name: VOLATILE.sub("<volatile>", path.read_text(encoding="utf-8", errors="replace")) for path in Path(artifact_dir).glob("*/stdout.ans")}


def classify(base: Dict[str, str], head: Dict[str, str], head_again: Dict[str, str]) -> Dict[str, List[str]]:
    """Return the case names grouped as changed, new, removed, unstable and unchanged."""
    unstable = sorted(case for case in head if head_again.get(case) != head[case])
    stable = [case for case in sorted(head) if case not in unstable]
    return {
        "changed": [case for case in stable if case in base and base[case] != head[case]],
        "new": [case for case in stable if case not in base],
        "removed": sorted(set(base) - set(head)),
        "unstable": unstable,
        "unchanged": [case for case in stable if base.get(case) == head[case]],
    }


def report(groups: Dict[str, List[str]], base: Dict[str, str], head: Dict[str, str], title: str = "## Rendered sample screens") -> str:
    """Return the Markdown report: counts, then a colourless diff of each changed screen."""
    lines = [title, "", " | ".join("%s: %d" % (name, len(cases)) for name, cases in groups.items()), ""]
    for name in ("new", "removed", "unstable"):
        if groups[name]:
            lines.append("**%s:** %s" % (name.capitalize(), ", ".join(groups[name])))
    for case in groups["changed"]:
        diff = list(difflib.unified_diff(ANSI.sub("", base[case]).splitlines(), ANSI.sub("", head[case]).splitlines(), "base/" + case, "head/" + case, lineterm="", n=1))
        lines += ["", "<details><summary>%s</summary>" % case, "", "```diff"] + diff[:MAX_DIFF_LINES] + (["..."] if len(diff) > MAX_DIFF_LINES else []) + ["```", "</details>"]
    if not groups["changed"] and not groups["removed"]:
        lines += ["", "No committed sample screen changed."]
    return "\n".join(lines) + "\n"


def release_tags(since: str, cwd: Path) -> List[str]:
    """Return the last release tag dated before since (YYYYMMDD) and every one from it on, oldest first."""
    command = ["git", "tag", "--list", "v*", "--format=%(refname:short) %(creatordate:format:%Y%m%d)"]
    names = subprocess.run(command, cwd=str(cwd), stdout=subprocess.PIPE, universal_newlines=True, check=True).stdout.splitlines()
    dated = sorted((match.group(1) if len(match.group(1)) == 8 else match.group(2), name.split()[0]) for name in names for match in [RELEASE_TAG.fullmatch(name)] if match)
    return [name for day, name in dated if day < since][-1:] + [name for day, name in dated if day >= since]


def timeline_report(since: str, refs: List[str], screens: Dict[str, Dict[str, str]], unstable: List[str]) -> str:
    """Return one section per step from a release to the next, so the first step listing a screen dates its change."""
    stable = {ref: {case: text for case, text in screens[ref].items() if case not in unstable} for ref in refs}
    sections = ["## Rendered sample screens since %s" % since, "", "Unstable between two renders, left out: %s" % (", ".join(unstable) or "none")]
    for old, new in zip(refs, refs[1:]):
        sections.append(report(classify(stable[old], stable[new], stable[new]), stable[old], stable[new], "### %s to %s" % (old, new)))
    return "\n".join(sections) + "\n"


def timeline(since: str, head_checkout: Path) -> str:
    """Render each release tag since the date and this checkout, each in its own worktree; return the report."""
    refs = release_tags(since.replace("-", ""), head_checkout)
    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch).resolve()
        checkouts = {ref: root / ref for ref in refs}
        for ref, path in checkouts.items():
            subprocess.run(["git", "worktree", "add", "--quiet", "--detach", str(path), ref], cwd=str(head_checkout), check=True)
        try:
            jobs = dict(checkouts, HEAD=head_checkout, again=head_checkout)
            with ThreadPoolExecutor(4) as pool:  # independent renders, a few CPUs each
                screens = dict(zip(jobs, pool.map(render, jobs.values(), [root / ("render-" + name) for name in jobs])))
        finally:
            for path in checkouts.values():
                subprocess.run(["git", "worktree", "remove", "--force", str(path)], cwd=str(head_checkout), check=False)
    unstable = sorted(case for case in screens["HEAD"] if screens["again"].get(case) != screens["HEAD"][case])
    return timeline_report(since, refs + ["HEAD"], screens, unstable)


def write_report(text: str) -> None:
    """Append the report to $GITHUB_STEP_SUMMARY when set, else print it."""
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write(text)
    else:
        sys.stdout.write(text)


def main() -> None:
    """Render with --base (or every release --since a date) and this checkout, and report what changed."""
    parser = argparse.ArgumentParser(description="Render the committed sample screens with a base checkout and this one, and report which changed.")
    choice = parser.add_mutually_exclusive_group(required=True)
    choice.add_argument("--base", type=Path, help="checkout of the base commit")
    choice.add_argument("--since", help="YYYY-MM-DD: compare each release tag since this date, and this checkout, with the one before")
    parser.add_argument("--out", type=Path, default=Path("artifacts/render-diff"), help="where changed screens are copied (default: %(default)s)")
    args = parser.parse_args()
    head_checkout = Path(__file__).resolve().parents[1]
    if args.since:
        if not re.fullmatch(r"\d{4}-\d\d-\d\d", args.since):
            parser.error("--since takes YYYY-MM-DD")
        write_report(timeline(args.since, head_checkout))
        return
    with tempfile.TemporaryDirectory() as scratch:
        runs = {name: Path(scratch).resolve() / name for name in ("base", "head", "head-again")}
        with ThreadPoolExecutor(3) as pool:  # three independent subprocess runs
            base, head, head_again = pool.map(render, (args.base, head_checkout, head_checkout), runs.values())
        groups = classify(base, head, head_again)
        for case in groups["changed"]:
            for side in ("base", "head"):
                (args.out / case).mkdir(parents=True, exist_ok=True)
                shutil.copy(str(runs[side] / case / "stdout.ans"), str(args.out / case / (side + ".ans")))
    write_report(report(groups, base, head))
    if groups["changed"] or groups["removed"]:
        print("::notice::%d sample screens changed, %d removed; see the job summary" % (len(groups["changed"]), len(groups["removed"])))


if __name__ == "__main__":
    main()
