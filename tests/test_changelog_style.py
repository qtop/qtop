## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The closed prefix list: commit subjects, CHANGELOG sections and the release notes made from them."""

import subprocess

import pytest

from cicd.cd import release_notes
from cicd.cd.changelog import NAMES, PREFIXES, prefix_problem, section_problems, subject_problems
from tools import repo_sanity as fortifications

CHANGELOG = """# Changelog

## 0.9.20261203

- Bugfix: a fix
- Feature: a feature
- Tools: a tool
- Release: update version metadata to 0.9.20261203

## 0.9.20261202

- Release: update version metadata to 0.9.20261202
"""


def test_the_list_is_alphabetical_with_release_last_and_documented_with_rfc_2119_terms():
    assert list(NAMES[:-1]) == sorted(NAMES[:-1]) and NAMES[-1] == "Release"
    page = (fortifications.ROOT / "docs" / "changelog-style.md").read_text(encoding="utf-8")
    assert all("| `%s` |" % name in page for name, _, _, _ in PREFIXES)
    assert "RFC 2119" in page and "RFC 8174" in page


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


def test_release_notes_add_emoji_pull_requests_and_the_compare_link():
    pull = ("20261203 (ORCID) (human) release sprint: prefixes", "someone", "https://github.com/qtop/qtop/pull/1")
    assert release_notes.notes(CHANGELOG, "0.9.20261203", "qtop/qtop", [pull]).splitlines() == [
        "## What's Changed",
        "* \U0001f41b Bugfix: a fix",
        "* \u2728 Feature: a feature",
        "* \U0001f6e0\ufe0f Tools: a tool",
        "* \U0001f516 Release: update version metadata to 0.9.20261203",
        "",
        "### Pull requests",
        "* release sprint: prefixes by @someone in https://github.com/qtop/qtop/pull/1",
        "",
        "**Full Changelog**: https://github.com/qtop/qtop/compare/v0.9.20261202...v0.9.20261203",
    ]
    assert "Full Changelog" not in release_notes.notes(CHANGELOG, "0.9.20261202", "qtop/qtop")
    with pytest.raises(ValueError, match="no CHANGELOG section 0.9.1"):
        release_notes.notes(CHANGELOG, "0.9.1", "qtop/qtop")


def test_release_notes_main_prints_notes_and_the_draft_command(monkeypatch, tmp_path, capsys):
    (tmp_path / "CHANGELOG.md").write_text(CHANGELOG, encoding="utf-8")
    monkeypatch.setattr(release_notes, "ROOT", tmp_path)
    assert release_notes.main(["--repo", "o/r", "--pr", "7", "--theme", "Prefixes"], read_pr=lambda repo, number: ("t", "a", "u/%d" % number)) == 0
    out, err = capsys.readouterr()
    assert "* t by @a in u/7" in out and "--title 'v0.9.20261203: Prefixes'" in err
    assert release_notes.main(["--repo", "o/r", "--version", "0.9.1"]) == 2
    with pytest.raises(SystemExit):
        release_notes.main([])


def test_the_pr_summary_is_the_changelog_section_as_bullets(monkeypatch, tmp_path, capsys):
    (tmp_path / "CHANGELOG.md").write_text(CHANGELOG, encoding="utf-8")
    monkeypatch.setattr(release_notes, "ROOT", tmp_path)
    assert release_notes.main(["--pr-summary"]) == 0
    out, err = capsys.readouterr()
    items = release_notes.sections(CHANGELOG)[0][1]
    assert out == "".join("- %s\n" % item for item in items) and not err
    assert release_notes.main(["--pr-summary", "--version", "0.9.1"]) == 2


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
