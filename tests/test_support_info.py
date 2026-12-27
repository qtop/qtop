## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""--support-info: what a bug report needs, without the user's name."""

import os

import pytest
from support import run_cli

from qtop_py import __version__

pytestmark = pytest.mark.skipif(os.name == "nt", reason="stands in scheduler commands with shell scripts")


def _command(directory, name, script):
    path = directory / name
    path.write_text("#!/bin/sh\n" + script)
    path.chmod(0o755)


def test_support_info_names_versions_and_files_but_not_the_home(tmp_path):
    home, commands = tmp_path / "alice", tmp_path / "bin"
    (home / ".local/qtop").mkdir(parents=True)
    (home / ".local/qtop/qtopconf.yaml").write_text("a: [1,\n")  # a broken file must not stop the report
    commands.mkdir()
    _command(commands, "sinfo", '[ "$1" = --version ] && echo slurm 25.05.1\n')
    _command(commands, "qacct", "exit 1\n")
    env = {"PATH": "%s:/usr/bin:/bin" % commands, "XDG_CONFIG_HOME": "", "XDG_STATE_HOME": ""}
    result = run_cli(home, "qtop_py", "--support-info", extra_env=env)
    assert result.returncode == 0, result.stderr
    for expected in ("qtop: " + __version__, "Python: ", "slurm (sinfo: slurm 25.05.1)", "sge (qacct: version unknown)", "~/.local/qtop/qtopconf.yaml", "Log: ~/"):
        assert expected in result.stdout
    assert "alice" not in result.stdout and "demo" not in result.stdout
