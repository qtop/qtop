## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/live_check.py: qtop's view of a live scheduler against the scheduler's own counts."""

from tools import live_check


def test_matching_counts_pass_and_any_difference_fails(monkeypatch, capsys):
    monkeypatch.setattr(live_check, "observed", lambda backend: {"jobs": 9, "nodes": 1, "users": ["alice", "bob"]})
    assert live_check.main(["--backend", "slurm", "--jobs", "9", "--nodes", "1", "--users", "bob,alice"]) == 0
    assert live_check.main(["--backend", "slurm", "--jobs", "9", "--nodes", "1", "--users", "alice,a_very_long_use"]) == 1
    assert "<-- differs" in capsys.readouterr().out
