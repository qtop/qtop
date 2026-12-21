## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make check-commits: an earlier commit that fails is named, even when the branch tip passes."""

import subprocess
import sys

from tools import check_commits


def test_a_broken_middle_commit_fails_although_the_tip_is_clean(tmp_path, capsys, monkeypatch):
    def git(*args):
        config = ["-c", "user.name=Qtop test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=" + str(tmp_path / "none")]
        subprocess.check_call(["git", *config, *args], cwd=str(tmp_path), stdout=subprocess.DEVNULL)

    git("init", "-q", "-b", "main")
    (tmp_path / "a.py").write_text('"""A."""\n')
    git("add", "a.py")
    git("commit", "-q", "-m", "base")
    git("branch", "base")
    for subject, text in (("Tools: broken", '"""A."""\n\nimport os\n'), ("Bugfix: drop the import", '"""A."""\n')):
        (tmp_path / "a.py").write_text(text)
        git("commit", "-q", "-am", subject)
    assert check_commits.main(["--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(" ", 1)[1] for line in lines] == ["FAIL ruff check Tools: broken", "ok Bugfix: drop the import"]
    assert "a.py" in [path.name for path in tmp_path.iterdir()]  # the working tree is left alone

    # A second run reuses the pass and checks only the failing commit again; --fresh checks both.
    assert check_commits.main(["--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    assert [line.split(" ", 1)[1] for line in capsys.readouterr().out.splitlines()] == ["FAIL ruff check Tools: broken", "ok (passed before) Bugfix: drop the import"]
    assert check_commits.main(["--base-ref", "base", "--python", sys.executable, "--fresh"], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"
    # Other pytest arguments, or other checker code, select other checks: an earlier pass does not count.
    assert check_commits.main(["--base-ref", "base", "--python", sys.executable, "--pytest-args=-x"], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"
    monkeypatch.setattr(check_commits, "CHECKER", "changed")
    assert check_commits.main(["--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"
