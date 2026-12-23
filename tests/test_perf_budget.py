## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/perf_budget.py: synthetic cluster, the 10% budget and the confirming second run."""

import tempfile
from pathlib import Path

from tools import perf_budget


def test_the_synthetic_cluster_has_the_requested_jobs_and_nodes(tmp_path):
    perf_budget.write_cluster(tmp_path, jobs=40, nodes=4)
    squeue = (tmp_path / "squeue.txt").read_text().splitlines()
    assert len(squeue) == 40 and len((tmp_path / "sinfo.txt").read_text().splitlines()) == 4
    assert sum("|R|" in line for line in squeue) == 30


def _run(monkeypatch, tmp_path, timings):
    calls = iter(timings)
    monkeypatch.setattr(perf_budget, "measure", lambda base, source, repeats: next(calls))
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary.md"))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))  # the synthetic cluster too
    code = perf_budget.main(["--base", str(Path(".")), "--jobs", "8", "--nodes", "2"])
    return code, (tmp_path / "summary.md").read_text()


def test_within_budget_measures_once(monkeypatch, tmp_path):
    code, text = _run(monkeypatch, tmp_path, [(1.0, 1.09)])
    assert code == 0 and "| 1 | 1.000 | 1.090 | +9.0% |" in text and "| 2 |" not in text


def test_over_budget_reruns_and_fails_only_when_both_runs_exceed(monkeypatch, tmp_path):
    code, text = _run(monkeypatch, tmp_path, [(1.0, 1.2), (1.0, 1.05)])
    assert code == 0 and "+20.0%" in text and "+5.0%" in text and "a fluctuation" in text
    code, text = _run(monkeypatch, tmp_path, [(1.0, 1.2), (1.0, 1.15)])
    assert code == 1 and "both exceed it" in text and "Over budget" in text
