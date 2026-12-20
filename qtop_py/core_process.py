## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Bound subprocess output while draining both pipes and preserving deadlines."""

import contextlib
import io
import logging
import os
import shlex
import signal
import subprocess  # nosec B404 - scheduler commands run as argv lists, never a shell
import sys
import tempfile
import threading
import time
from math import isfinite
from typing import IO, TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Tuple, cast

from qtop_py import core_inputs as inputs
from qtop_py.core_errors import CommandFailed, OperationalError

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

logger = logging.getLogger(__name__)

MAX_STDOUT_BYTES: "Final" = 256 * 1024 * 1024
MAX_STDERR_BYTES: "Final" = 1024 * 1024
DEFAULT_SCHEDULER_COMMAND_TIMEOUT: "Final" = 180


def terminate(command: "subprocess.Popen[bytes]") -> None:
    """Kill a command and, on POSIX, its whole process group."""
    if os.name == "posix":
        # EPERM: macOS reports it for a group whose remaining members are zombies.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.killpg(command.pid, signal.SIGKILL)
    else:
        command.kill()


def _kill_group_stragglers(command: "subprocess.Popen[bytes]", timeout: float = 1.0) -> None:
    """Kill group members that escaped terminate(), until the group is gone.

    A process forked while killpg() is delivered can miss it (seen on macOS), and would hold the
    output pipes open. Only after the leader is reaped: the group then contains just stragglers.
    """
    if os.name != "posix" or command.returncode is None:
        return
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.killpg(command.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):  # gone, or only zombies left (macOS: EPERM)
            return
        time.sleep(0.01)


def _join_readers(readers: List[threading.Thread], deadline: float, cancel: Optional[threading.Event]) -> None:
    """Wait for the pipe readers until deadline; raise OperationalError if cancel is set meanwhile."""
    for reader in readers:
        if cancel is None:
            reader.join(max(0, deadline - time.monotonic()))
            continue
        while reader.is_alive() and time.monotonic() < deadline:
            if cancel.is_set():
                raise OperationalError("Scheduler collection cancelled")
            reader.join(min(0.1, max(0, deadline - time.monotonic())))


def _drain(command: "subprocess.Popen[bytes]", stream: IO[bytes], target: IO[bytes], limit: int, failures: List[BaseException]) -> None:
    """Copy stream to target up to limit bytes; on failure, record it for the caller and stop the command."""
    try:
        with stream:
            remaining = limit
            while True:
                chunk = os.read(stream.fileno(), min(65536, remaining + 1))
                if not chunk:
                    break
                if len(chunk) > remaining:
                    raise OperationalError("Scheduler command output exceeds %s-byte limit" % limit)
                target.write(chunk)
                remaining -= len(chunk)
    except Exception as error:  # noqa: BLE001 - re-raise reader failures on the caller thread after killing and reaping the child.
        failures.append(error)
        terminate(command)


def communicate_with_timeout(
    command: "subprocess.Popen[bytes]", timeout: float, stdout: Optional[IO[bytes]] = None, cancel: Optional[threading.Event] = None
) -> Tuple[Optional[bytes], bytes]:
    """Drain binary pipes with fixed memory/write limits; kill and reap on failure."""
    output: IO[bytes] = stdout if stdout is not None else io.BytesIO()
    errors = io.BytesIO()
    failures: List[BaseException] = []

    readers = [
        threading.Thread(target=_drain, args=(command, stream, target, limit, failures), daemon=True)
        for stream, target, limit in ((command.stdout, output, MAX_STDOUT_BYTES), (command.stderr, errors, MAX_STDERR_BYTES))
        if stream is not None
    ]
    deadline = time.monotonic() + timeout
    failed = True
    try:
        for reader in readers:
            reader.start()
        if cancel is None:
            command.wait(timeout=timeout)
        else:
            _wait_for_command(command, timeout, deadline, cancel)
        _join_readers(readers, deadline, cancel)
        if any(reader.is_alive() for reader in readers):
            raise subprocess.TimeoutExpired(command.args, timeout)  # nosemgrep - raises the timeout exception; runs nothing
        if failures:
            raise failures[0]
        failed = False
    finally:
        if failed:
            terminate(command)
            with contextlib.suppress(subprocess.TimeoutExpired):
                command.wait(timeout=1)
            _kill_group_stragglers(command)
            for reader in readers:
                if reader.ident is not None:
                    reader.join(1)
    return (None if stdout is not None else cast(io.BytesIO, output).getvalue()), errors.getvalue()


def _wait_for_command(command: "subprocess.Popen[bytes]", timeout: float, deadline: float, cancel: threading.Event) -> None:
    """Wait against the original deadline while allowing collection shutdown."""
    while command.poll() is None:
        if cancel.is_set():
            raise OperationalError("Scheduler collection cancelled")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise subprocess.TimeoutExpired(command.args, timeout)  # nosemgrep - raises the timeout exception; runs nothing
        try:
            command.wait(timeout=min(0.1, remaining))
        except subprocess.TimeoutExpired:
            continue


def scheduler_env(base: Mapping[str, str]) -> Dict[str, str]:
    """Return base (the caller's environment) with LC_ALL=C, so dates and messages parse the same everywhere.

    Variables a scheduler needs come from its backend (command_env), which the caller merges into base.
    """
    env = dict(base)
    env["LC_ALL"] = "C"
    return env


def positive_timeout(value: Any) -> float:
    """Return value as seconds, or raise ValueError unless it is a positive finite number."""
    try:
        seconds = float(value)
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("scheduler_command_timeout must be a positive finite number of seconds") from error
    if not isfinite(seconds) or seconds <= 0:
        raise ValueError("scheduler_command_timeout must be a positive finite number of seconds")
    return seconds


def start_command(argv: List[str], env: Mapping[str, str], cwd: Optional[str] = None) -> "subprocess.Popen[bytes]":
    """Start argv in its own session (POSIX) with piped output and the scheduler environment."""
    if os.name == "nt" and argv[:1] == ["echo"]:  # the demos' command; in Windows only its shells have it
        argv = [sys.executable, "-I", "-c", "import sys; print(*sys.argv[1:])"] + argv[1:]
    return subprocess.Popen(  # nosec B603 # nosemgrep - shlex-split configured command, argv list, never a shell
        argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=(os.name == "posix"), env=scheduler_env(env), cwd=cwd
    )


def _is_inside(directory: str, path: str) -> bool:
    try:
        return os.path.commonpath((directory, path)) == directory
    except ValueError:
        return False


def execute_shell_batch_commands(
    batch_system_commands: Mapping[str, str],
    filenames: Dict[str, str],
    _file: str,
    _savepath: str,
    timeout: float = DEFAULT_SCHEDULER_COMMAND_TIMEOUT,
    cancel: Optional[threading.Event] = None,
    cwd: Optional[str] = None,
    input_options: Any = None,
    *,
    env: Mapping[str, str],
    config_name: str = "the scheduler command configuration",
) -> str:
    """Run a configured scheduler command, saving its output atomically to its trace file.

    env is the environment to start from (the CLI passes os.environ); config_name names where the
    commands come from, for error messages.
    """
    _batch_system_command = batch_system_commands[_file].strip()
    destination = os.path.abspath(filenames[_file])
    save_directory = os.path.realpath(_savepath)
    if not _is_inside(save_directory, os.path.realpath(os.path.dirname(destination))):
        raise OperationalError("Scheduler trace output must stay inside savepath")
    tempname = None
    try:
        if not _batch_system_command:
            raise OperationalError("Empty scheduler command for %s; check %s." % (_file, config_name))
        try:
            timeout = positive_timeout(timeout)
        except ValueError as error:
            raise OperationalError(str(error)) from error
        with tempfile.NamedTemporaryFile("wb", dir=_savepath, delete=False) as fin:
            logger.debug("\tFile state before subprocess call: %(fin)s", {"fin": fin})
            logger.debug("\tWaiting on subprocess.call...")

            # splitting the command passed in so only the first item in a command
            # from the yaml file is executed with the rest of the line treated as
            # arguments, this enables shell=False, and keeps us from having
            # injected commands
            tempname = fin.name
            try:
                command_args = shlex.split(_batch_system_command)
                logger.debug(
                    "Trace collection command: (cd %s && %s > %s)",
                    shlex.quote(os.getcwd()),
                    " ".join(shlex.quote(arg) for arg in command_args),
                    shlex.quote(os.path.abspath(filenames[_file])),
                )
                command = start_command(command_args, env, cwd)
            except OSError as error:
                raise OperationalError("Cannot execute scheduler command %r: %s. Check PATH or load the scheduler module." % (_batch_system_command, error.strerror)) from error
            except ValueError as error:
                raise OperationalError("Invalid scheduler command %r: %s. Check command quoting in %s." % (_batch_system_command, error, config_name)) from error
            with inputs.input_source(input_options, destination):
                try:
                    stderr_data = communicate_with_timeout(command, timeout, stdout=fin, **({"cancel": cancel} if cancel is not None else {}))[1]
                except subprocess.TimeoutExpired as failure:
                    raise OperationalError("Scheduler command %r timed out after %g seconds" % (_batch_system_command, timeout)) from failure
            if command.returncode:
                detail = " ".join(stderr_data.decode("utf-8", errors="replace").splitlines())[:300] or "no diagnostic output"
                raise CommandFailed("Scheduler command %r failed (exit %s): %s" % (_batch_system_command, command.returncode, detail), command.returncode)
            if stderr_data:
                logger.warning("A message from your shell: %s", stderr_data.decode("utf-8", errors="replace").strip())
            logger.debug("File state after subprocess call: %(fin)s", {"fin": fin})
        # Sonar path finding: destination already contained (checked against the real savepath above); see docs/sonar-review.md
        os.replace(tempname, filenames[_file])

        return filenames[_file]
    finally:
        if tempname is not None:
            with contextlib.suppress(OSError):
                os.unlink(tempname)
