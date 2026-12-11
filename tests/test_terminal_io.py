##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
## Copyright (c) 2026 Jacob Hatchett
##
## SPDX-License-Identifier: MIT
##

import os
import re
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py import qtop as qtop_module
from qtop_py.mvu import MVU_Model
from qtop_py.qtop import (
    get_output_size,
)
from qtop_py.ui import mvu_view
from qtop_py.ui import terminal as terminal_io

WATCH_ARGS = SimpleNamespace(ONLYSAVETOFILE=False, WATCH=True)


def test_raw_mode_allows_watch_mode_without_terminal_attrs(monkeypatch):
    class NonTerminalFile:
        def fileno(self):
            raise OSError("not a terminal")

    entered_context = False
    with terminal_io.raw_mode(NonTerminalFile(), WATCH_ARGS):
        entered_context = True

    assert entered_context


class FakeTermios:
    ECHO, ICANON, TCSADRAIN, TCSAFLUSH = 8, 2, 1, 2

    class error(Exception):
        pass

    def __init__(self, fail_set=False):
        self.calls, self.fail_set = [], fail_set

    def tcgetattr(self, fd):
        return [0, 0, 0, 8 | 2 | 1, 0, 0]

    def tcsetattr(self, fd, when, attrs):
        if self.fail_set:
            raise self.error("cannot set")
        self.calls.append((when, attrs[3]))


class TerminalFile:
    def fileno(self):
        return 0


@pytest.mark.parametrize("failure", (None, RuntimeError))
def test_raw_mode_yields_cbreak_attrs_and_restores_flushing(monkeypatch, failure):
    fake = FakeTermios()
    monkeypatch.setattr(terminal_io, "termios", fake)
    try:
        with terminal_io.raw_mode(TerminalFile(), WATCH_ARGS) as (old_attrs, new_attrs):
            assert (old_attrs[3], new_attrs[3]) == (11, 1)  # echo and line buffering off; other flags kept
            if failure:
                raise failure()
    except RuntimeError:
        assert failure
    assert fake.calls == [(fake.TCSADRAIN, 1), (fake.TCSAFLUSH, 11)]  # restored even after an error


def test_raw_mode_restores_the_terminal_on_sigterm_and_reapplies_cbreak_on_sigcont(monkeypatch):
    import signal

    fake = FakeTermios()
    monkeypatch.setattr(terminal_io, "termios", fake)
    previous = signal.getsignal(signal.SIGTERM)
    with pytest.raises(SystemExit) as exited:
        with terminal_io.raw_mode(TerminalFile(), WATCH_ARGS):
            os.kill(os.getpid(), signal.SIGCONT)  # as after fg
            os.kill(os.getpid(), signal.SIGTERM)  # as from kill
    assert exited.value.code == 128 + signal.SIGTERM
    assert fake.calls == [(fake.TCSADRAIN, 1), (fake.TCSADRAIN, 1), (fake.TCSAFLUSH, 11)]
    assert signal.getsignal(signal.SIGTERM) is previous


@pytest.mark.filterwarnings("ignore::pytest.PytestUnraisableExceptionWarning")
@pytest.mark.parametrize(("name", "expected"), (("SIGINT", KeyboardInterrupt), ("SIGTERM", SystemExit)))
def test_a_signal_python_drops_in_a_finalizer_still_leaves_watch_mode(monkeypatch, name, expected):
    import signal

    class Finalized:
        def __del__(self):
            os.kill(os.getpid(), getattr(signal, name))
            time.sleep(0.01)  # the handler runs here, where Python ignores what it raises

    monkeypatch.setattr(terminal_io, "termios", FakeTermios())
    previous, dropped = signal.getsignal(signal.SIGINT), False
    with pytest.raises(expected):
        with terminal_io.raw_mode(TerminalFile(), WATCH_ARGS):
            Finalized()
            dropped = True
            terminal_io.wait_for_keypress_or_autorefresh(qtop_module.Viewport(), {}, (40, 120), 0)
    assert dropped and signal.getsignal(signal.SIGINT) is previous
    with terminal_io.raw_mode(TerminalFile(), WATCH_ARGS):
        assert not terminal_io._quitting  # a later watch starts afresh


def test_raw_mode_degrades_when_the_terminal_refuses_new_attrs(monkeypatch):
    monkeypatch.setattr(terminal_io, "termios", FakeTermios(fail_set=True))
    caught = False
    try:
        with terminal_io.raw_mode(TerminalFile(), WATCH_ARGS) as attrs:
            assert attrs == ("", "")
            raise ValueError("in the watch loop")
    except ValueError as raised:
        assert raised.__context__ is None  # the loop no longer runs inside the termios except block
        caught = True
    assert caught, "raw_mode swallowed the watch-loop error"


def test_raw_mode_does_not_swallow_unexpected_fileno_errors(monkeypatch):
    class BrokenFile:
        def fileno(self):
            raise RuntimeError("unexpected")

    with pytest.raises(RuntimeError, match="unexpected"):
        with terminal_io.raw_mode(BrokenFile(), WATCH_ARGS):
            pass


def test_terminal_resize_redraws_without_cycling_core_lines(monkeypatch):
    viewport = qtop_module.Viewport()
    viewport.set_term_size(40, 120)
    monkeypatch.setattr(terminal_io.select, "select", lambda *_args: ([], [], []))  # no key within the refresh interval
    monkeypatch.setattr(terminal_io, "calculate_term_size", lambda *_args: (50, 160))  # the terminal was resized
    assert terminal_io.wait_for_keypress_or_autorefresh(viewport, {}, (40, 120), 0) == "\n"
    assert viewport.get_term_size() == (50, 160)


@pytest.mark.skipif(terminal_io.SIGWINCH is None, reason="no SIGWINCH on this platform")
def test_terminal_resize_redraws_at_once_on_sigwinch(monkeypatch):
    import signal

    def resize_while_waiting(*_args):
        os.kill(os.getpid(), signal.SIGWINCH)  # the user resizes the window mid-wait
        raise AssertionError("SIGWINCH should end the wait")

    viewport = qtop_module.Viewport()
    viewport.set_term_size(40, 120)
    monkeypatch.setattr(terminal_io.select, "select", resize_while_waiting)
    monkeypatch.setattr(terminal_io, "calculate_term_size", lambda *_args: (50, 160))
    previous = signal.getsignal(signal.SIGWINCH)
    assert terminal_io.wait_for_keypress_or_autorefresh(viewport, {}, (40, 120), 60) == "\n"
    assert viewport.get_term_size() == (50, 160) and signal.getsignal(signal.SIGWINCH) is previous


def test_reset_sigpipe_is_noop_when_platform_has_no_sigpipe(monkeypatch):
    calls = []

    monkeypatch.setattr(terminal_io, "SIGPIPE", None)
    monkeypatch.setattr(terminal_io, "signal", lambda *args: calls.append(args))

    terminal_io.reset_sigpipe()

    assert calls == []


def test_reset_sigpipe_restores_default_when_available(monkeypatch):
    calls = []

    monkeypatch.setattr(terminal_io, "SIGPIPE", 13)
    monkeypatch.setattr(terminal_io, "SIG_DFL", "default")
    monkeypatch.setattr(terminal_io, "signal", lambda *args: calls.append(args))

    terminal_io.reset_sigpipe()

    assert calls == [(13, "default")]


def test_raw_mode_is_noop_when_platform_has_no_termios(monkeypatch):
    monkeypatch.setattr(terminal_io, "termios", None)

    with terminal_io.raw_mode(sys.stdin, WATCH_ARGS):
        pass


@pytest.mark.parametrize("max_height", [0, 9])
@pytest.mark.parametrize("max_line_len", [0, 7])
def test_get_output_size_ignores_ansi_sequences(tmp_path, max_height, max_line_len):
    output_file = tmp_path / "qtop.out"
    output_file.write_text("\x1b[1;31mred\x1b[0;m\nplain\n", encoding="utf-8")

    assert get_output_size(max_line_len, str(output_file), max_height) == (max_height or 2, max_line_len or 5)


@pytest.mark.parametrize(
    "scheduler, watch, color, key_style",
    (("demo", True, "ON", "\x1b[1;33m"), ("demo", True, "OFF", "\x1b[1m"), ("demo", False, "OFF", None), ("slurm", True, "OFF", "\x1b[1m"), ("slurm", False, "ON", None)),
)
def test_watch_mode_lists_keys_above_the_summary(capsys, scheduler, watch, color, key_style):
    cluster = SimpleNamespace(remap=False, total_running_jobs=0, total_queued_jobs=0, queues_dict={}, total_wn=0, offdown_nodes=0, available_wn=0, working_cores=0, total_cores=0)
    args = SimpleNamespace(CLASSIC=False, WATCH=watch, ANONYMIZE=True, COLOR=color)
    model = MVU_Model({}, args, None, backend=qtop_module.scheduler_backend(scheduler))
    mvu_view.TextDisplay(None, {}, None, None, cluster, args, MVU_model=model).display_job_accounting_summary(cluster, None)

    lines = capsys.readouterr().out.splitlines()
    plain = [re.sub(r"\x1b\[[0-9;]*m", "", line) for line in lines]
    summary = next(index for index, line in enumerate(plain) if "Job accounting summary" in line)
    assert ("\n".join(plain[summary - 2 : summary]) == mvu_view.WATCH_KEYS_TEXT) is (key_style is not None)
    assert "\n".join(plain).count(mvu_view.WATCH_KEYS_TEXT) == (key_style is not None)
    if key_style:
        keys = ("\x1b[1;34mq\x1b[0;m\x1b[1;33m quit", "\x1b[1;34m1,2,3,4\x1b[0;m") if color == "ON" else ("\x1b[4mq\x1b[24m quit", "\x1b[4m1,2,3,4\x1b[24m")
        assert lines[summary - 2].startswith(key_style + "Keys: ")
        assert keys[0] in lines[summary - 2] and keys[1] in lines[summary - 1]
        assert plain[summary - 2].endswith("s sort,") and plain[summary - 1].startswith("      Q queue layout,")  # keys stand out from their labels


def test_output_size_with_known_dimensions_does_not_read_file(tmp_path):
    assert get_output_size(7, str(tmp_path / "missing.out"), 9) == (9, 7)


@pytest.mark.parametrize("width, height", [(0, 0), (8, 0), (0, 8)])
def test_output_size_rejects_empty_file_when_dimensions_are_missing(tmp_path, width, height):
    output = tmp_path / "empty.out"
    output.write_text("")
    with pytest.raises(ValueError, match="no output"):
        get_output_size(width, str(output), height)


@pytest.mark.parametrize("invalid_utf8", (False, True), ids=("large-frame", "decode-failure"))
def test_viewport_closes_its_output_on_success_and_failure(tmp_path, monkeypatch, invalid_utf8):
    source = tmp_path / "frame with spaces.out"
    source.write_bytes(b"\xff" if invalid_utf8 else "".join("%s\n" % number for number in range(100000)).encode())
    display = mvu_view.TextDisplay.__new__(mvu_view.TextDisplay)
    display.config = {"savepath": str(tmp_path)}
    temporary_file = mvu_view.tempfile.NamedTemporaryFile
    outputs = []

    def track_file(**kwargs):
        output = temporary_file(**kwargs)
        outputs.append(output)
        return output

    monkeypatch.setattr(mvu_view.tempfile, "NamedTemporaryFile", track_file)
    if invalid_utf8:
        with pytest.raises(UnicodeDecodeError):
            display.show_part_view("test", str(source), 2, 3)
    else:
        result = display.show_part_view("test", str(source), 2, 3)
        assert Path(result).read_text() == "2\n3\n"
    assert len(outputs) == 1 and outputs[0].closed
