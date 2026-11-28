## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/state_compat.py: which cross-release results fail the check (the git worktree run is make state-compat)."""

import sys

import pytest

from tools import state_compat


@pytest.mark.parametrize(
    "forward, backward, flags, documented, status",
    [
        ({"a": ""}, {"a": ""}, [], False, 0),
        ({"a": "rejected"}, {"a": ""}, [], True, 0),  # the break has a row in the compatibility table
        ({"a": "rejected"}, {"a": ""}, [], False, 1),
        ({"a": "rejected"}, {"a": ""}, ["--allow-forward-break"], False, 0),
        ({"a": ""}, {"a": "rejected"}, ["--allow-forward-break"], True, 1),  # newer must always read older
    ],
    ids=["compatible", "documented-break", "undocumented-break", "allowed-break", "backward-break"],
)
def test_only_documented_or_allowed_forward_breaks_pass(monkeypatch, capsys, forward, backward, flags, documented, status):
    monkeypatch.setattr(state_compat, "compare", lambda base, scratch: (forward, backward))
    monkeypatch.setattr(state_compat, "documented_break", lambda version: documented)
    monkeypatch.setattr(sys, "argv", ["state_compat.py", "--base", "v0.9.1"] + flags)
    assert state_compat.main() == status
    from qtop_py import __version__

    out = capsys.readouterr().out
    here = "v%s (this checkout)" % __version__
    assert "v0.9.1 reads %s:" % here in out and "%s reads v0.9.1:" % here in out  # both sides named as tags


def test_the_compatibility_table_documents_a_known_break():
    ## a fixed release: the current version has a row only if it breaks older readers
    assert state_compat.documented_break("0.9.20261127") and not state_compat.documented_break("0.0.0")
