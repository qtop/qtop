## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Terminal modes, signal handling, geometry and refresh waits."""

import contextlib
import datetime
import logging
import os
import shutil
import signal as _signal
import subprocess  # nosec B404 - stty size via shutil.which, argv list, never a shell
import sys
from types import ModuleType
from typing import TYPE_CHECKING, Any, Dict, Generator, Iterable, List, Optional, Sequence, Tuple, Union

from qtop_py.constants import QTOPCONF_YAML
from qtop_py.core_errors import OperationalError
from qtop_py.ui.controls import KeyboardInput
from qtop_py.ui.viewport import Viewport

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

    from qtop_py.mvu import TerminalInfo

logger = logging.getLogger(__name__)

SIGWINCH: "Final" = getattr(_signal, "SIGWINCH", None)
termios: Optional[ModuleType]
try:
    import termios
except ImportError:
    termios = None


_quitting: List[BaseException] = []  # raised by _quit, and raised again before the next key if Python dropped it


def _quit(signum: int, _frame: Any) -> None:
    """Leave watch mode on a signal.

    Python drops an exception raised while it finalizes an object, such as the Popen of a finished command,
    so the exception is kept too: otherwise a Ctrl-C at that moment is lost.
    """
    _quitting.append(KeyboardInterrupt() if signum == _signal.SIGINT else SystemExit(128 + signum))
    raise _quitting[-1]


@contextlib.contextmanager
def raw_mode(file: Any, args: Any) -> Generator[Tuple[Any, Any], None, None]:
    """Put a watch-mode terminal in cbreak mode (no echo or line buffering; Ctrl-C still works); yield (old, new) attrs.

    Without a terminal, or outside watch mode, nothing changes and the attrs are empty, so keys need Enter.
    Unread keys are dropped on exit, rather than spilling into the shell. SIGTERM and SIGHUP (kill, a closed
    ssh session) exit through the restore too, and SIGCONT (fg after Ctrl-Z) re-applies cbreak mode.
    """
    old_attrs: Any = ""
    new_attrs: Any = ""
    if args.WATCH and not args.ONLYSAVETOFILE and termios is not None:
        try:
            old_attrs = termios.tcgetattr(file.fileno())
            new_attrs = old_attrs[:]
            new_attrs[3] &= ~(termios.ECHO | termios.ICANON)
            new_attrs[6] = list(old_attrs[6])
            new_attrs[6][termios.VMIN], new_attrs[6][termios.VTIME] = 1, 0  # the default, except on Solaris: Ctrl-D's code, 4, is in VMIN's place
            termios.tcsetattr(file.fileno(), termios.TCSADRAIN, new_attrs)
        except (AttributeError, OSError, termios.error):
            old_attrs = new_attrs = ""  # not a terminal: nothing to restore
    if not old_attrs or termios is None:
        yield "", ""
        return
    tty = termios

    def resume(_signum: int, _frame: Any) -> None:
        tty.tcsetattr(file.fileno(), tty.TCSADRAIN, new_attrs)

    del _quitting[:]
    wanted = [(_signal.SIGTERM, _quit), (_signal.SIGHUP, _quit), (_signal.SIGCONT, resume)]
    if _signal.getsignal(_signal.SIGINT) is _signal.default_int_handler:  # not where the caller ignores Ctrl-C
        wanted.append((_signal.SIGINT, _quit))
    handlers = [(sig, _signal.signal(sig, handler)) for sig, handler in wanted]
    try:
        yield old_attrs, new_attrs
    finally:
        for sig, previous in handlers:
            _signal.signal(sig, previous)
        termios.tcsetattr(file.fileno(), termios.TCSAFLUSH, old_attrs)


def _dimensions(values: Iterable[Any]) -> Tuple[int, int]:
    """Return values as a height and width; raise ValueError unless they are two positive integers."""
    height, columns = [int(value) for value in values]
    if height <= 0 or columns <= 0:
        raise ValueError("dimensions must be positive")
    return height, columns


def calculate_term_size(config: Dict[str, Any], FALLBACK_TERM_SIZE: Sequence[int], viewport: Viewport) -> Tuple[int, int]:
    """Gets the dimensions of the terminal window where qtop will be displayed.

    ``viewport`` is passed explicitly so this helper does not depend on global
    state. If ``stty`` is absent, cannot be started, or returns unusable output,
    the viewport size is used before the configured fallback.
    """
    fallback_term_size = config.get("term_size", FALLBACK_TERM_SIZE)
    try:
        _dimensions(fallback_term_size)
    except (TypeError, ValueError) as error:
        raise OperationalError("Invalid configuration: term_size must contain two positive integers.") from error

    if os.name == "nt" or sys.platform.startswith("sunos"):  # no stty, or one without "size"
        stream = sys.__stdout__ if os.name == "nt" else sys.__stdin__  # stdin, as stty: still the terminal in "qtop | less"
        with contextlib.suppress(AttributeError, OSError, ValueError):  # no console: redirected output
            size = os.get_terminal_size(stream.fileno())  # type: ignore[union-attr]  # None raises AttributeError
            return _dimensions((size.lines, size.columns))

    stty = shutil.which("stty") if os.name != "nt" else None
    stty_error: Union[bytes, OSError] = b"stty not found"
    tty_size = b""
    if stty:
        try:
            command = subprocess.Popen([stty, "size"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)  # nosec B603 # nosemgrep - stty from shutil.which
            tty_size, stty_error = command.communicate()
        except OSError as exc:
            stty_error = exc

    if not stty_error:
        try:
            term_height, term_columns = _dimensions(tty_size.split())
        except (TypeError, ValueError):
            logger.debug("Ignoring unusable terminal dimensions reported by stty: %r", tty_size)
        else:
            logger.debug('terminal size v, h from "stty size": %s, %s', term_height, term_columns)
            return term_height, term_columns

    logger.warning("Failed to autodetect terminal size. (Running in an IDE? in a pipe?) Falling back via %s / viewport.", QTOPCONF_YAML)
    try:
        term_height, term_columns = _dimensions(viewport.get_term_size())
    except (AttributeError, KeyError, OSError, TypeError, ValueError):
        term_height, term_columns = _dimensions(fallback_term_size)
        logger.debug("(hardcoded) fallback terminal size v, h: %s, %s", term_height, term_columns)
    else:
        logger.debug("viewport-provided terminal size v, h: %s, %s", term_height, term_columns)

    return term_height, term_columns


def keyboard_input(stream: Any) -> KeyboardInput:
    """Return the reader for stream: the Windows console needs its own."""
    if os.name == "nt" and stream.isatty():
        from qtop_py.windows import ConsoleKeyboard

        return ConsoleKeyboard(stream)
    return KeyboardInput(stream)


class TerminalResized(Exception):
    """SIGWINCH arrived while qtop waited for a key."""


def _raise_resized(_signum: int, _frame: Any) -> None:
    raise TerminalResized


def wait_for_keypress_or_autorefresh(
    viewport: Viewport, config: Dict[str, Any], FALLBACK_TERMSIZE: Sequence[int], KEYPRESS_TIMEOUT: float = 1, keyboard: Optional[KeyboardInput] = None
) -> str:
    """Return the key pressed within the refresh interval, or a newline to redraw: at its end, or at once on a resize (SIGWINCH)."""
    if _quitting:
        raise _quitting[-1]
    previous = _signal.signal(SIGWINCH, _raise_resized) if SIGWINCH is not None else None  # only while waiting, never mid-frame
    try:
        reader = keyboard or KeyboardInput(sys.stdin)
        if reader.ready(KEYPRESS_TIMEOUT):
            read_char = reader.read()
            logger.debug("Pressed %s", read_char)
            return read_char
    except TerminalResized:
        logger.debug("Terminal resized")
    finally:
        if SIGWINCH is not None:
            _signal.signal(SIGWINCH, previous)
    viewport.set_term_size(*calculate_term_size(config, FALLBACK_TERMSIZE, viewport))  # a resize just redraws ("r" cycles core lines)
    return "\n"


def capture_terminal() -> "TerminalInfo":
    """Read the frame time and terminal facts the view needs, once per frame, at the runtime boundary."""
    from qtop_py.mvu import TerminalInfo

    wide = "256color" in os.environ.get("TERM", "") or bool(os.environ.get("COLORTERM"))
    stdout = sys.__stdout__
    return TerminalInfo(str(datetime.datetime.today())[:-7], wide, stdout is not None and stdout.isatty())
