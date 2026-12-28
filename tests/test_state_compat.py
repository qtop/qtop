## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/state_compat.py: which cross-release results fail the check (the git worktree run is make dev-state-compat)."""

import os
import shutil
import subprocess  # nosec B404 - runs make on this repo, argv list
import sys
from pathlib import Path

import pytest
import yaml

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


@pytest.mark.skipif(not shutil.which("git"), reason="needs git")
def test_a_base_that_looks_like_an_option_is_refused(monkeypatch, tmp_path):
    ## --lock is an option of git worktree add: without "--" git would obey it and check out HEAD
    monkeypatch.setattr(state_compat, "ROOT", tmp_path)
    monkeypatch.setattr(state_compat, "run", lambda *arguments: pytest.fail("git accepted the option"))
    for command in (["init", "-q"], ["-c", "user.name=t", "-c", "user.email=t@example.org", "commit", "-q", "--allow-empty", "-m", "x"]):
        subprocess.check_call(["git"] + command, cwd=str(tmp_path))  # nosec B603 B607
    with pytest.raises(subprocess.CalledProcessError):
        state_compat.compare("--lock", tmp_path / "scratch")


ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.checkout
def test_both_ci_providers_run_the_check():
    github = yaml.safe_load((ROOT / ".github/workflows/build.yml").read_text(encoding="utf-8"))["jobs"]["audits"]
    gitlab = yaml.safe_load((ROOT / "cicd/ci/test.gitlab-ci.yml").read_text(encoding="utf-8"))["state-compat"]
    assert github["steps"][-1]["run"] == "make ci-state-compat PYTHON=python" and github["steps"][0]["with"]["fetch-depth"] == 0
    # GitLab has no recent tags to compare with, so it names the base commit.
    assert gitlab["script"] == ['make ci-state-compat PYTHON=python STATE_COMPAT_BASE="$(git merge-base "$FORTIFY_BASE_REF" HEAD)"'] and gitlab["variables"]["GIT_DEPTH"] == "0"


@pytest.mark.skipif(not shutil.which("make"), reason="needs make")
def test_a_skip_note_bypasses_the_ci_check():
    ## the PR text is read before git: the nightly lane's checkout is owned by another user
    env = dict(os.environ, GIT_DIR=os.devnull, STATE_COMPAT_NOTE="Summary\n\nstate-compat: skipped (throwaway branch)")  # git unusable
    result = subprocess.run(  # nosec B603 B607
        ["make", "-s", "ci-state-compat", "FORTIFY_BASE_REF=HEAD", "PYTHON=false"],
        cwd=str(ROOT),
        env=env,
        stdout=subprocess.PIPE,
        universal_newlines=True,
        check=True,
    )
    assert result.stdout.strip() == "state-compat: skipped, as the PR or one of its commits says"  # PYTHON=false: never ran
