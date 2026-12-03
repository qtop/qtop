## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The closed prefix list: commit subjects, CHANGELOG sections and the release notes made from them."""

import subprocess

import pytest

from tools import repo_sanity as fortifications
from tools.changelog import NAMES, prefix_problem, section_problems, subject_problems

CHANGELOG = """# Changelog

## 0.9.20261203

- Bugfix: a fix
- Feature: a feature
- Tools: a tool
- Release: update version metadata to 0.9.20261203

## 0.9.20261202

- Release: update version metadata to 0.9.20261202
"""


def test_the_list_is_alphabetical_with_release_last():
    assert list(NAMES[:-1]) == sorted(NAMES[:-1]) and NAMES[-1] == "Release"


@pytest.mark.parametrize(
    ("text", "hint"),
    (("Feature: x", None), ("Feature(hwmap): x", "Feature"), ("fix: x", "Bugfix"), ("feat(ui): x", "Feature"), ("Documentation: x", "Docs"), ("no prefix", "")),
)
def test_prefixes_are_spelled_exactly_and_common_spellings_get_a_hint(text, hint):
    problem = prefix_problem(text)
    if hint is None:
        assert problem is None
    else:
        assert problem and ("here %s:" % hint in problem if hint else "here" not in problem)


def test_reverts_pass_and_other_subjects_need_a_prefix():
    assert subject_problems(['Revert "Feature: x"', "Docs: y"]) == []
    assert len(subject_problems(["fix: a", "Bugfix: b", "wip"])) == 2


@pytest.mark.parametrize(
    ("items", "message"),
    (
        (["Bugfix: a", "Docs: b", "Release: notes", "Release: update version metadata to 1"], None),
        (["Docs: b", "Bugfix: a", "Release: update version metadata to 1"], "sort items by prefix"),
        (["Release: notes", "Tools: t", "Release: update version metadata to 1"], "sort items by prefix"),
        (["Bugfix: a", "Release: update version metadata to 1", "Release: notes"], "MUST stay last"),
        (["Fix: a", "Release: update version metadata to 1"], "here Bugfix:"),
        (["Bugfix: " + "x" * 91, "Release: update version metadata to 1"], "101 characters"),
    ),
)
def test_the_latest_section_is_checked_for_prefix_order_and_length(items, message):
    problems = section_problems(items)
    assert (not problems) if message is None else any(message in problem for problem in problems)


def test_fortifications_name_the_branch_commits_without_a_prefix(monkeypatch, tmp_path, capsys):
    def git(*args):
        config = ["-c", "user.name=Qtop test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=" + str(tmp_path / "none")]
        return subprocess.check_output(["git", *config, *args], cwd=str(tmp_path), universal_newlines=True).strip()

    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "anything before the branch")
    base = git("rev-parse", "HEAD")
    git("commit", "-q", "--allow-empty", "-m", "Docs: fine")
    monkeypatch.setattr(fortifications, "ROOT", tmp_path)
    assert fortifications.check_diff(base) == 0
    git("commit", "-q", "--allow-empty", "-m", "feat: not our spelling")
    assert fortifications.check_diff(base) == 1
    assert "commit subject 'feat: not our spelling'" in capsys.readouterr().err
