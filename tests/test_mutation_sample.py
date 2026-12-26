## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make dev-mutation-sample: a mutant the tests miss is reported, one they catch is not."""

import subprocess
import sys

from tools import mutation_sample

SOURCE = "def over(x):\n    return x > 1\n\n\nTYPE_CHECKING = None\nif TYPE_CHECKING:\n    total = False\n"


def test_the_mutant_no_test_notices_survives_and_the_tree_is_left_alone(tmp_path, capsys):
    def git(*args):
        config = ["-c", "user.name=Qtop test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=" + str(tmp_path / "none")]
        subprocess.check_call(["git", *config, *args], cwd=str(tmp_path), stdout=subprocess.DEVNULL)

    (tmp_path / "tests").mkdir()
    (tmp_path / "qtop_py").mkdir()
    (tmp_path / "qtop_py" / "a.py").write_text(SOURCE)
    (tmp_path / "tests" / "test_a.py").write_text("from qtop_py.a import over\n\n\ndef test_over():\n    assert over(2) and not over(0)\n")
    git("init", "-q")
    git("add", ".")
    git("commit", "-q", "-m", "base")
    (tmp_path / "qtop_py" / "a.py").write_text("# uncommitted\n" + SOURCE)  # mutants come from HEAD, where over() returns on line 2
    assert mutation_sample.main(["qtop_py/a.py", "--python", "false"], cwd=tmp_path) == 2  # no pytest: nothing is killed
    assert "killed" not in capsys.readouterr().out
    assert mutation_sample.main(["qtop_py/a.py", "--count", "0", "--python", sys.executable, "--strict"], cwd=tmp_path) == 1
    out = capsys.readouterr().out
    assert "2 of 2 mutants" in out  # total = False is read by type checkers only
    assert "killed   qtop_py/a.py:2: > -> <=" in out
    assert "SURVIVED qtop_py/a.py:2: 1 -> 0" in out  # over(1) is never asked
    assert (tmp_path / "qtop_py" / "a.py").read_text() == "# uncommitted\n" + SOURCE
