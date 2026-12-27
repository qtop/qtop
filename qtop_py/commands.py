## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Commands that other installed packages add to qtop, through the qtop.commands entry-point group."""

import sys
from typing import TYPE_CHECKING, Any, Sequence

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotation keeps 3.6 working
    from typing import Final

COMMANDS: "Final" = ("mcp",)  # the only names looked up


def run_command(NAME: str, argv: Sequence[str]) -> int:
    """Run the command registered as NAME in this process and return its exit status."""
    try:
        from importlib.metadata import entry_points
    except ImportError:  # Python 3.6/3.7
        group: Any = ()
    else:
        found: Any = entry_points()
        group = found.select(group="qtop.commands") if hasattr(found, "select") else found.get("qtop.commands", ())
    for entry in group:
        if entry.name == NAME:
            return int(entry.load()(list(argv)) or 0)
    sys.stderr.write("qtop %s: no installed package provides this command\n" % NAME)
    return 2
