## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The former MCP server, now the package qtop-mcp: python -m qtop_py.mcp hands over to it, so that client configurations keep working."""

import argparse
import sys
from typing import TYPE_CHECKING, List, Optional, Sequence

from qtop_py.commands import run_command

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotation keeps 3.6 working
    from typing import Final

MOVED: "Final" = "python -m qtop_py.mcp is now: qtop mcp serve, from the package https://github.com/qtop/qtop-mcp (Python 3.8+)\n"


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run qtop mcp serve with the options of the former server; return its exit status, or 2 if qtop-mcp is not installed."""
    argv = list(sys.argv[1:] if argv is None else argv)
    split = argv.index("--") if "--" in argv else len(argv)
    parser = argparse.ArgumentParser(prog="python -m qtop_py.mcp", description=MOVED)
    parser.add_argument("--state", dest="--input", help="now --input")
    parser.add_argument("--max-age", dest="--cache-ttl", help="now --cache-ttl")
    parser.add_argument("--timeout", dest="--timeout", help="unchanged")
    command: List[str] = ["serve"]
    for option, value in sorted(vars(parser.parse_args(argv[:split])).items()):
        command += [] if value is None else [option, value]
    sys.stderr.write(MOVED)  # stdout carries only protocol messages
    return run_command("mcp", command + argv[split:])


if __name__ == "__main__":
    sys.exit(main())
