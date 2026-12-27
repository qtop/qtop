## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""What a bug report needs to say about where qtop runs, for --support-info."""

import os
import platform
import shutil
import subprocess  # nosec B404 - only its exception; core_process runs the commands
import sys
from typing import Any, List, Mapping

from qtop_py import __version__, core_process
from qtop_py.constants import QTOP_LOGFILE, QTOPCONF_YAML, SYSTEM_CONF, SYSTEMCONFDIR, USERPATH, xdg_path
from qtop_py.core_errors import OperationalError
from qtop_py.core_safety import visible_text
from qtop_py.schedulers.registry import backend_defaults

# Each asks only the local program, never the scheduler's server; the others take --version.
VERSION_ARGUMENTS = {"condor_status": ["-version"], "bhosts": ["-V"], "qacct": ["-help"], "kubectl": ["version", "--client"]}


def command_version(command: str) -> str:
    """Return the first line command prints about its version, or "version unknown"."""
    try:
        process = core_process.start_command([command] + VERSION_ARGUMENTS.get(command, ["--version"]), os.environ)
        output, errors = core_process.communicate_with_timeout(process, 5)
    except (OSError, OperationalError, subprocess.SubprocessError):
        return "version unknown"
    lines = ((output or b"") + errors).decode("utf-8", "replace").strip().splitlines()
    return visible_text(lines[0][:100]) if lines and process.returncode == 0 else "version unknown"


def support_info(backends: Mapping[str, Any]) -> List[str]:
    """Return the report's lines; the home directory shows as ~, as its name may be a user's."""
    commands = backend_defaults({name: backend for name, backend in backends.items() if not backend.is_simulated})["signature_commands"]
    found = ["%s (%s: %s)" % (name, command, command_version(command)) for name, command in sorted(commands.items()) if shutil.which(command)]
    layers = [os.path.join(SYSTEMCONFDIR, SYSTEM_CONF), os.path.join(xdg_path("XDG_CONFIG_HOME", USERPATH), QTOPCONF_YAML)]
    lines = [
        "qtop: %s in %s" % (__version__, os.path.dirname(os.path.realpath(__file__))),
        "Python: %s %s" % (platform.python_implementation(), platform.python_version()),
        "System: %s" % platform.platform(),
        "Terminal: TERM=%s, %s" % (os.environ.get("TERM", ""), sys.stdout.encoding),
        "Schedulers: %s" % ("; ".join(found) or "none found on PATH"),
        "Configuration: %s" % (", ".join(path for path in layers if os.path.isfile(path)) or "defaults only"),
        "Log: %s" % xdg_path("XDG_STATE_HOME", QTOP_LOGFILE, "logs", "qtop.log"),
    ]
    home = os.path.expanduser("~")
    return [visible_text(line.replace(home, "~") if len(home) > 1 else line) for line in lines]
