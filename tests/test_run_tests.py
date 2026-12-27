## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/run_tests.py: make dev-test-changed, check-commits and dev-mutation-sample."""

import subprocess
import sys

from tools import run_tests
from tools.run_tests import covering_tests

TESTS = {
    "tests/test_collector.py": "",
    "tests/plugins/test_slurm.py": "from qtop_py.plugins.slurm import SlurmBatchSystem\n",
    "tests/test_poll_policy.py": "from qtop_py.schedulers import collector, registry\n",
    "tests/test_configuration.py": "parse(ROOT / 'qtopconf.yaml')\n",
    "tests/test_other.py": "from qtop_py.schedulers import registry\n",
}
SOURCE = "def over(x):\n    return x > 1\n\n\nTYPE_CHECKING = None\nif TYPE_CHECKING:\n    total = False\n"


def _git(path, *args):
    config = ["-c", "user.name=Qtop test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=" + str(path / "none")]
    subprocess.check_call(["git", *config, *args], cwd=str(path), stdout=subprocess.DEVNULL)


def test_a_module_maps_to_its_namesake_and_its_importers():
    assert covering_tests(["qtop_py/schedulers/collector.py"], TESTS) == ["tests/test_collector.py", "tests/test_poll_policy.py"]
    assert covering_tests(["qtop_py/plugins/slurm.py"], TESTS) == ["tests/plugins/test_slurm.py"]


def test_a_test_runs_itself_and_other_files_map_by_name():
    assert covering_tests(["tests/test_other.py", "qtopconf.yaml"], TESTS) == ["tests/test_configuration.py", "tests/test_other.py"]
    assert covering_tests(["docs/unrelated.md"], TESTS) == []


def test_changed_prints_the_tests_of_uncommitted_and_new_files(tmp_path, capsys):
    (tmp_path / "tests").mkdir()
    (tmp_path / "tests" / "test_a.py").write_text("")
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "base")
    (tmp_path / "tests" / "test_a.py").write_text("changed = 1\n")
    (tmp_path / "tests" / "test_new.py").write_text("")
    assert run_tests.main(["changed", "--base-ref", "HEAD"], cwd=tmp_path) == 0
    assert capsys.readouterr().out == "tests/test_a.py tests/test_new.py\n"


def test_a_broken_middle_commit_fails_although_the_tip_is_clean(tmp_path, capsys, monkeypatch):
    _git(tmp_path, "init", "-q", "-b", "main")
    (tmp_path / "a.py").write_text('"""A."""\n')
    _git(tmp_path, "add", "a.py")
    _git(tmp_path, "commit", "-q", "-m", "base")
    _git(tmp_path, "branch", "base")
    for subject, text in (("Tools: broken", '"""A."""\n\nimport os\n'), ("Bugfix: drop the import", '"""A."""\n')):
        (tmp_path / "a.py").write_text(text)
        _git(tmp_path, "commit", "-q", "-am", subject)
    assert run_tests.main(["commits", "--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    lines = capsys.readouterr().out.splitlines()
    assert [line.split(" ", 1)[1] for line in lines] == ["FAIL ruff check Tools: broken", "ok Bugfix: drop the import"]
    assert "a.py" in [path.name for path in tmp_path.iterdir()]  # the working tree is left alone

    # A second run reuses the pass and checks only the failing commit again; --fresh checks both.
    assert run_tests.main(["commits", "--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    assert [line.split(" ", 1)[1] for line in capsys.readouterr().out.splitlines()] == ["FAIL ruff check Tools: broken", "ok (passed before) Bugfix: drop the import"]
    assert run_tests.main(["commits", "--base-ref", "base", "--python", sys.executable, "--fresh"], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"
    # Other pytest arguments, or other checker code, select other checks: an earlier pass does not count.
    assert run_tests.main(["commits", "--base-ref", "base", "--python", sys.executable, "--pytest-args=-x"], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"
    monkeypatch.setattr(run_tests, "CHECKER", "changed")
    assert run_tests.main(["commits", "--base-ref", "base", "--python", sys.executable], cwd=tmp_path) == 1
    assert capsys.readouterr().out.splitlines()[1].split(" ", 1)[1] == "ok Bugfix: drop the import"


def test_the_mutant_no_test_notices_survives_and_the_tree_is_left_alone(tmp_path, capsys):
    (tmp_path / "tests").mkdir()
    (tmp_path / "qtop_py").mkdir()
    (tmp_path / "qtop_py" / "a.py").write_text(SOURCE)
    (tmp_path / "tests" / "test_a.py").write_text("from qtop_py.a import over\n\n\ndef test_over():\n    assert over(2) and not over(0)\n")
    _git(tmp_path, "init", "-q")
    _git(tmp_path, "add", ".")
    _git(tmp_path, "commit", "-q", "-m", "base")
    (tmp_path / "qtop_py" / "a.py").write_text("# uncommitted\n" + SOURCE)  # mutants come from HEAD, where over() returns on line 2
    assert run_tests.main(["mutants", "qtop_py/a.py", "--python", "false"], cwd=tmp_path) == 2  # no pytest: nothing is killed
    assert "killed" not in capsys.readouterr().out
    assert run_tests.main(["mutants", "qtop_py/a.py", "--count", "0", "--python", sys.executable, "--strict"], cwd=tmp_path) == 1
    out = capsys.readouterr().out
    assert "2 of 2 mutants" in out  # total = False is read by type checkers only
    assert "killed   qtop_py/a.py:2: > -> <=" in out
    assert "SURVIVED qtop_py/a.py:2: 1 -> 0" in out  # over(1) is never asked
    assert (tmp_path / "qtop_py" / "a.py").read_text() == "# uncommitted\n" + SOURCE
