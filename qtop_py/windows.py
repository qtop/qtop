## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Native Windows stand-ins for the POSIX console, keyboard and private-directory calls; used only if os.name is nt."""

import contextlib
import errno
import importlib
import io
import os
import shutil
import sys
import tempfile
import time
from typing import TYPE_CHECKING, Any, TextIO

from qtop_py.ui.controls import KeyboardInput

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

CLEAR_SCREEN: "Final" = "\x1b[H\x1b[2J\x1b[3J"
ENABLE_VIRTUAL_TERMINAL_PROCESSING: "Final" = 4
IO_REPARSE_TAG_MOUNT_POINT: "Final" = 0xA0000003  # a directory junction, which os.path.islink does not report
KEY_POLL_INTERVAL: "Final" = 0.02  # in sec; the console has no select()
# The second character of a key that msvcrt.getwch reports as a pair.
CONSOLE_KEYS: "Final" = {"H": "up", "P": "down", "M": "right", "K": "left", "G": "home", "O": "end", "I": "pageup", "Q": "pagedown", "S": "\x7f"}


def prepare_process() -> None:
    """Set HOME and USER, which qtop's path templates use, write UTF-8 and let the console interpret colours."""
    os.environ.setdefault("HOME", os.path.expanduser("~"))
    os.environ.setdefault("USER", os.environ.get("USERNAME", "user"))
    for stream in (sys.stdout, sys.stderr):
        reconfigure: Any = getattr(stream, "reconfigure", None)  # Python 3.7+
        if reconfigure is not None:
            reconfigure(encoding="utf-8", errors="replace")
    with contextlib.suppress(OSError, ValueError):  # redirected output has no console mode
        ctypes: Any = importlib.import_module("ctypes")  # by name: type checkers on Linux know neither module's members
        console: Any = importlib.import_module("msvcrt")
        handle, mode = ctypes.c_void_p(console.get_osfhandle(sys.stdout.fileno())), ctypes.c_ulong()
        if ctypes.windll.kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
            ctypes.windll.kernel32.SetConsoleMode(handle, mode.value | ENABLE_VIRTUAL_TERMINAL_PROCESSING)


def private_directory(path: str) -> str:
    """Create path and return it absolute; a template under /tmp goes to the user's own temporary directory.

    Windows has no POSIX owner or mode: privacy comes from the access list inherited from the user's
    profile, which holds the default directories. The drive's own /tmp, which any user may create, is never used.
    """
    path = os.path.expandvars(path)
    if path.startswith("/tmp/"):  # nosec B108 - replaced, never opened
        path = os.path.join(tempfile.gettempdir(), path[len("/tmp/") :])  # nosec B108
    path = os.path.abspath(path)
    os.makedirs(path, mode=0o700, exist_ok=True)
    if os.path.islink(path) or getattr(os.lstat(path), "st_reparse_tag", 0) == IO_REPARSE_TAG_MOUNT_POINT:
        raise PermissionError(errno.EACCES, "Save directory must not be a link", path)
    return path


def log_stream(path: str) -> io.TextIOWrapper:
    """Open a log file for appending in its private directory."""
    directory, name = os.path.split(os.path.expandvars(path))
    path = os.path.join(private_directory(directory), name)
    if os.path.islink(path):
        raise PermissionError(errno.EACCES, "Log must be a regular file", path)
    # os.open + fdopen, as private_log_stream does, so CodeQL sees the stream handed to the caller (py/file-not-closed)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND | getattr(os, "O_BINARY", 0), 0o600)
    return os.fdopen(descriptor, "a", encoding="utf-8")


def print_file(path: str, output: TextIO, clear: bool = False) -> None:
    """Copy a rendered frame to output, clearing the screen first if asked."""
    if clear:
        output.write(CLEAR_SCREEN)
    with open(path, encoding="utf-8") as source:
        shutil.copyfileobj(source, output)
    output.flush()


class ConsoleKeyboard(KeyboardInput):
    """Read keys from the Windows console, under the names KeyboardInput gives them."""

    def __init__(self, stream: Any) -> None:
        super().__init__(stream)
        self.console: Any = importlib.import_module("msvcrt")

    def ready(self, timeout: float) -> bool:
        """Return True once a key waits, or False after timeout seconds."""
        deadline = time.monotonic() + timeout
        while not self.console.kbhit():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(remaining, KEY_POLL_INTERVAL))
        return True

    def read(self) -> str:
        """Read one character or navigation key."""
        char: str = self.console.getwch()
        if char == "\x00" or (char == "\xe0" and self.console.kbhit()):  # \xe0 alone is the letter a-grave
            return CONSOLE_KEYS.get(self.console.getwch(), "")
        if char == "\x03":
            raise KeyboardInterrupt
        return {"\r": "\n", "\b": "\x7f"}.get(char, char)
