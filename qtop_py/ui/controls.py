## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Small keyboard operations independent of runtime globals."""

import codecs
import os
import select
from typing import TYPE_CHECKING, Any

from qtop_py.constants import KEY_SEQUENCE_TIMEOUT

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

NAVIGATION_KEYS: "Final" = {
    "j": ("scroll_down", "Scrolling down...", True),
    " ": ("scroll_down", "Scrolling down...", True),
    "k": ("scroll_up", "Scrolling up...", True),
    "\x7f": ("scroll_up", "Scrolling up...", True),
    "l": ("scroll_right", "Scrolling right...", False),
    "h": ("scroll_left", "Scrolling left...", False),
    "$": ("scroll_far_right", "Scrolling far right...", False),
    "0": ("scroll_far_left", "Scrolling far left...", False),
    "J": ("scroll_bottom", "Scrolling to the bottom...", True),
    "G": ("scroll_bottom", "Scrolling to the bottom...", True),
    "K": ("scroll_top", "Scrolling to the top...", False),
    "g": ("scroll_top", "Scrolling to the top...", False),
    "R": ("reset_display", "Resetting display...", False),
    "up": ("scroll_line_up", "Scrolling up...", True),
    "down": ("scroll_line_down", "Scrolling down...", True),
    "left": ("scroll_left", "Scrolling left...", False),
    "right": ("scroll_right", "Scrolling right...", False),
    "home": ("scroll_top", "Scrolling to the top...", False),
    "end": ("scroll_bottom", "Scrolling to the bottom...", True),
    "pageup": ("scroll_up", "Scrolling up...", False),
    "pagedown": ("scroll_down", "Scrolling down...", True),
}


class KeyboardInput:
    """Read complete terminal keys without hiding queued bytes in TextIO buffers."""

    def __init__(self, stream: Any) -> None:
        self.stream, self.pending = stream, ""

    def _character(self) -> str:
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        while True:
            raw = os.read(self.stream.fileno(), 1)
            if not raw:
                raise EOFError
            char = decoder.decode(raw)
            if char:
                return char

    def ready(self, timeout: float) -> bool:
        """Return True once a key waits, or False after timeout seconds."""
        if self.pending or os.name == "nt":  # Windows cannot select() a pipe: read() waits instead
            return True
        return bool(select.select([self.stream], [], [], timeout)[0])

    def read(self) -> str:
        """Read one character or a bounded CSI/SS3 navigation sequence."""
        if self.pending:
            char, self.pending = self.pending, ""
        else:
            char = self._character()
        if char != "\x1b" or not self.ready(KEY_SEQUENCE_TIMEOUT):
            return char
        prefix = self._character()
        if prefix not in ("[", "O"):
            self.pending = prefix
            return char
        sequence = ""
        while len(sequence) < 16 and self.ready(KEY_SEQUENCE_TIMEOUT):
            sequence += self._character()
            if sequence[-1].isalpha() or sequence[-1] == "~":
                break
        return {
            "A": "up",
            "B": "down",
            "C": "right",
            "D": "left",
            "H": "home",
            "F": "end",
            "1~": "home",
            "7~": "home",
            "4~": "end",
            "8~": "end",
            "5~": "pageup",
            "6~": "pagedown",
        }.get(sequence, "")
