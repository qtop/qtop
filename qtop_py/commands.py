## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Commands that other installed packages add to qtop, through the qtop.commands entry-point group."""

import os
import subprocess  # nosec B404 - runs what the user names on the command line, never a shell
import sys
from typing import TYPE_CHECKING, Any, Sequence

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotation keeps 3.6 working
    from typing import Final

COMMANDS: "Final" = ("mcp",)  # the only names looked up


def run_command(NAME: str, argv: Sequence[str]) -> int:
    """Run the command registered as NAME in this process, or the program after --NAME-path, and return its exit status."""
    if argv[:1] == ["--%s-path" % NAME]:
        program = argv[1:2]
        if not os.path.isfile("".join(program)):
            sys.stderr.write("qtop %s: --%s-path needs the path of a program or Python file\n" % (NAME, NAME))
            return 2
        command = [sys.executable] * program[0].endswith(".py") + [os.path.abspath(program[0])] + list(argv[2:])
        try:
            return subprocess.call(command)  # nosec B603 # nosemgrep - the user's own choice of program, no shell
        except OSError as error:
            sys.stderr.write("qtop %s: cannot run %s: %s\n" % (NAME, program[0], error.strerror))
            return 2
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
