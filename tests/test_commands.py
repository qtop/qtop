## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for the commands that other installed packages add to qtop."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
PLUGIN = """import sys


def main(argv):
    print("plugin", argv)
    return 3
"""


def qtop(tmp_path, *args, module="qtop_py.qtop"):
    env = dict(os.environ, HOME=str(tmp_path), PYTHONPATH=os.pathsep.join([str(ROOT), str(tmp_path)]))
    done = subprocess.run([sys.executable, "-m", module] + list(args), cwd=str(tmp_path), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    return done.returncode, done.stdout, done.stderr


def install(tmp_path, name):
    (tmp_path / "plugin_for_test.py").write_text(PLUGIN)
    info = tmp_path / "plugin_for_test-1.dist-info"
    info.mkdir()
    (info / "METADATA").write_text("Metadata-Version: 2.1\nName: plugin-for-test\nVersion: 1\n")
    (info / "entry_points.txt").write_text("[qtop.commands]\n%s = plugin_for_test:main\n" % name)


@pytest.mark.skipif(sys.version_info < (3, 8), reason="importlib.metadata")
def test_an_installed_command_gets_the_arguments_and_sets_the_exit_status(tmp_path):
    install(tmp_path, "mcp")
    assert qtop(tmp_path, "mcp", "serve", "--", "-b", "demo") == (3, "plugin ['serve', '--', '-b', 'demo']\n", "")


def test_mcp_path_runs_the_given_program_instead_of_the_installed_one(tmp_path):
    install(tmp_path, "mcp")
    (tmp_path / "other one.py").write_text("import sys\n\nprint('other', sys.argv[1:])\nsys.exit(4)\n")
    assert qtop(tmp_path, "mcp", "--mcp-path", "other one.py", "serve", "--", "-A") == (4, "other ['serve', '--', '-A']\n", "")
    for wrong in ([], ["absent.py"], ["."]):
        code, output, errors = qtop(tmp_path, "mcp", "--mcp-path", *wrong)
        assert (code, output) == (2, "") and "--mcp-path needs the path" in errors
    if os.name == "posix":
        (tmp_path / "data").write_text("not a program")
        assert qtop(tmp_path, "mcp", "--mcp-path", "data") == (2, "", "qtop mcp: cannot run data: Permission denied\n")


def test_only_known_names_are_commands(tmp_path):
    install(tmp_path, "other")
    code, output, errors = qtop(tmp_path, "mcp")
    assert (code, output, errors) == (2, "", "qtop mcp: no installed package provides this command\n")
    code, _, errors = qtop(tmp_path, "other")
    assert code == 2 and "unrecognized arguments: other" in errors


@pytest.mark.skipif(sys.version_info < (3, 8), reason="importlib.metadata")
def test_the_former_mcp_server_hands_its_options_to_the_installed_package(tmp_path):
    install(tmp_path, "mcp")
    status, output, errors = qtop(tmp_path, "--max-age=60", "--state", "s.json", "--timeout", "9", "--", "-b", "slurm", "-A", module="qtop_py.mcp")
    assert (status, output) == (3, "plugin ['serve', '--cache-ttl', '60', '--input', 's.json', '--timeout', '9', '--', '-b', 'slurm', '-A']\n")
    assert "qtop mcp serve" in errors


def test_the_former_mcp_server_says_what_to_install(tmp_path):
    status, output, errors = qtop(tmp_path, "--", "-b", "demo", module="qtop_py.mcp")
    assert (status, output) == (2, "") and "https://github.com/qtop/qtop-mcp" in errors
