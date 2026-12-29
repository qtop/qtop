## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/render_diff.py: grouping and report of base and pull-request screens."""

import os
import subprocess

from tools import render_diff


def test_cases_are_grouped_and_unstable_ones_are_not_called_changed():
    base = {"same": "a", "moved": "old", "gone": "x", "demo": "1"}
    head = {"same": "a", "moved": "new", "added": "y", "demo": "2"}
    again = dict(head, demo="3")
    groups = render_diff.classify(base, head, again)
    assert groups == {"changed": ["moved"], "new": ["added"], "removed": ["gone"], "unstable": ["demo"], "unchanged": ["same"]}


def test_report_shows_a_colourless_diff_of_each_changed_screen():
    base, head = {"moved": "\x1b[1;37mtotal 1\x1b[0m\n"}, {"moved": "\x1b[1;37mtotal 2\x1b[0m\n"}
    text = render_diff.report(render_diff.classify(base, head, head), base, head)
    assert "changed: 1" in text and "-total 1\n+total 2" in text and "\x1b" not in text


def test_volatile_timestamps_and_versions_are_blanked():
    assert render_diff.VOLATILE.sub("-", "v0.9.20261213 at 2026-12-21 04:12:05") == "- at -"


def test_the_timeline_names_each_screen_at_the_step_that_changed_it_and_skips_unstable_ones():
    screens = {"v1": {"a": "1", "demo": "x"}, "v2": {"a": "2", "demo": "y"}, "HEAD": {"a": "2", "demo": "z"}}
    text = render_diff.timeline_report("2026-12-01", ["v1", "v2", "HEAD"], screens, ["demo"])
    first, second = text.split("### ")[1:]
    assert first.startswith("v1 to v2") and "changed: 1" in first and "-1\n+2" in first
    assert second.startswith("v2 to HEAD") and "No committed sample screen changed." in second
    assert "left out: demo" in text and "demo" not in first + second


def test_only_release_tags_count_and_the_one_before_the_start_is_kept(tmp_path):
    def git(*args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=str(tmp_path), check=True, stdout=subprocess.DEVNULL)

    git("init", "-q")
    git("commit", "-q", "--allow-empty", "-m", "c")
    for tag in ("v0.9.20261130", "v0.9.20261128", "v0.9.20261202", "v1.0-rc1", "v0.9.20261201"):
        git("tag", tag)
    assert render_diff.release_tags("20261201", tmp_path) == ["v0.9.20261130", "v0.9.20261201", "v0.9.20261202"]
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", "tag", "-a", "-m", "r", "v1.0.0"],
        cwd=str(tmp_path),
        check=True,
        env=dict(os.environ, GIT_COMMITTER_DATE="2027-02-01T12:00:00Z"),
    )
    assert render_diff.release_tags("20261202", tmp_path) == ["v0.9.20261201", "v0.9.20261202", "v1.0.0"]
