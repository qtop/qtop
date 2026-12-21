## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Native Windows paths, run elsewhere without the calls Windows lacks; build.yml runs tools/smoke_cli.py on Windows itself."""

import io
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from qtop_py import windows
from tools import smoke_cli

ROOT = Path(__file__).resolve().parents[1]
# What the os, signal and select modules lack on Windows; the standard library is imported first, as it picks its own code.
AS_ON_WINDOWS = """
import bz2, ctypes, gzip, logging.handlers, lzma, os, pathlib, select, shutil, signal, subprocess, sys, tarfile, tempfile, types
for name in "geteuid getuid fchmod killpg fork O_NOFOLLOW O_DIRECTORY O_NONBLOCK O_CLOEXEC O_PATH".split():
    if hasattr(os, name):
        delattr(os, name)
del signal.SIGKILL, signal.SIGHUP, signal.SIGPIPE, signal.SIGWINCH, signal.SIGCONT
for name in ("termios", "fcntl", "pwd", "grp"):
    sys.modules[name] = None
def no_descriptors(*args, **kwargs):
    raise OSError("not a socket")
select.select = no_descriptors
sys.modules["msvcrt"] = types.SimpleNamespace(get_osfhandle=no_descriptors)
real_open, real_call = os.open, subprocess.call
def windows_open(path, flags, mode=0o777, *, dir_fd=None):
    assert dir_fd is None and not os.path.isdir(path), path
    return real_open(path, flags, mode)
os.open = windows_open
def no_unix_tools(command, **kwargs):
    raise FileNotFoundError(command[0])
subprocess.call = no_unix_tools
home = os.environ.pop("HOME")
os.environ.pop("USER", None)
os.path.expanduser = lambda path: path.replace("~", home, 1)  # without pwd
for module in (pathlib, sys.modules[pathlib.Path.__module__]):  # pathlib._local in 3.13
    module.WindowsPath = pathlib.PosixPath  # os.name picks the class
tempfile.TemporaryDirectory._rmtree = classmethod(lambda *args, **kwargs: None)  # it uses descriptors here; pytest removes tmp_path
os.name = "nt"
sys.path.insert(0, sys.argv.pop(1))
from qtop_py.qtop import cli_main
sys.exit(cli_main())
"""


@pytest.mark.skipif(os.name != "posix", reason="simulates Windows on POSIX")
def test_every_smoke_case_runs_without_the_calls_windows_lacks(tmp_path):
    env = dict(os.environ, XDG_STATE_HOME=str(tmp_path / "state"), XDG_CONFIG_HOME=str(tmp_path / "config"), USERNAME="Josh", TMPDIR=str(tmp_path))
    env["PATH"] = str(tmp_path)  # no echo or getent
    cases = smoke_cli.smoke_cases(tmp_path) + [("default savepath", ["-b", "demo"], "", "Worker Nodes occupancy")]
    for case, arguments, keys, expected in cases:
        command = [sys.executable, "-c", AS_ON_WINDOWS, str(ROOT)] + arguments
        result = subprocess.run(command, input=keys.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, cwd=str(tmp_path), timeout=60)
        assert result.returncode == 0 and expected in result.stdout.decode(), (case, result.stderr.decode())
        assert "warning" not in result.stderr.decode(), case
    assert (tmp_path / "qtop_results_Josh").is_dir()  # not /tmp/qtop_results_Josh, C:\tmp on Windows
    assert list(tmp_path.rglob("state/qtop/logs/qtop.log"))  # moved below TMPDIR when tmp_path itself is under /tmp


def test_the_smoke_script_passes_with_python_running_the_launcher(capsys):
    assert smoke_cli.main() == 0, capsys.readouterr().out


def test_console_keys_have_the_names_of_terminal_keys(monkeypatch):
    typed = list("j\r\b\xe0H\x00Q\xe0\x03")
    console = types.SimpleNamespace(kbhit=lambda: bool(typed), getwch=lambda: typed.pop(0))
    monkeypatch.setitem(sys.modules, "msvcrt", console)
    keyboard = windows.ConsoleKeyboard(None)
    assert [keyboard.read() for _ in range(5)] == ["j", "\n", "\x7f", "up", "pagedown"]
    typed[:] = ["\xe0"]
    assert keyboard.ready(0) and keyboard.read() == "\xe0"  # a typed a-grave, not a key prefix
    assert not keyboard.ready(0)
    typed[:] = ["\x03"]
    with pytest.raises(KeyboardInterrupt):
        keyboard.read()


@pytest.mark.skipif(os.name != "posix", reason="creating symlinks needs privileges on Windows")
def test_linked_directories_and_logs_are_refused(tmp_path):
    (tmp_path / "real").mkdir()
    (tmp_path / "link").symlink_to(tmp_path / "real")
    (tmp_path / "real/qtop.log").symlink_to(tmp_path / "elsewhere")
    with pytest.raises(PermissionError):
        windows.private_directory(str(tmp_path / "link"))
    with pytest.raises(PermissionError):
        windows.log_stream(str(tmp_path / "real/qtop.log")).close()


def test_the_log_stream_appends_text_lines(tmp_path):
    for line in ("one\n", "two\n"):
        with windows.log_stream(str(tmp_path / "logs/qtop.log")) as stream:
            stream.write(line)
    assert (tmp_path / "logs/qtop.log").read_bytes() == "one{0}two{0}".format(os.linesep).encode()


def test_a_watch_page_clears_the_screen_first(tmp_path):
    (tmp_path / "page").write_text("\u2588 frame\n", encoding="utf-8")
    output = io.StringIO()
    windows.print_file(str(tmp_path / "page"), output, clear=True)
    assert output.getvalue() == windows.CLEAR_SCREEN + "\u2588 frame\n"
