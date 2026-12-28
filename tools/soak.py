#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Soak-test qtop in a real terminal, on a demo, saved traces or a live scheduler.

watch   exercises watch mode: a key, a resize, captures, refresh and resource budgets, and a clean exit; writes a report.
replay  repeats for as long as asked: a fresh watch, then a step through every state it recorded with -R.
  At the first failure it captures one anonymized sample.
"""

import argparse
import contextlib
import datetime
import json
import os
import re
import select
import shutil
import signal
import struct
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
VERSION_COMMANDS = {"slurm": ["sinfo", "--version"], "pbs": ["qstat", "--version"], "sge": ["qstat", "-help"], "oar": ["oarstat", "--version"]}
QTOP = [sys.executable, "-m", "qtop_py.qtop"]
STEP_TIMEOUT = 20  # seconds for one replayed state to appear
SAMPLE_TIMEOUT = 300  # seconds; a live query may first wait for the polling policy


def _resident_kib(pid: int) -> int:
    status = Path("/proc/%s/status" % pid)
    if status.exists():
        for line in status.read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1])
    return 0


def _revision() -> Optional[str]:
    """Return the revision when Git can read this checkout."""
    try:
        return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=str(ROOT), universal_newlines=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _scheduler_version(backend: str) -> Optional[str]:
    """Return the first line of the live scheduler's version command, or None without one."""
    try:
        output = subprocess.run(VERSION_COMMANDS[backend], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True, timeout=30).stdout
    except (KeyError, OSError, subprocess.TimeoutExpired):
        return None
    return next(iter(output.strip().splitlines()), None)


def probe(directory: Path, duration: float, backend: str = "demo", source: Optional[str] = None, shutdown: str = "q") -> Dict[str, Any]:
    """Run qtop in a PTY, exercise keys/resize, and verify terminal restoration."""
    if os.name != "posix":
        raise RuntimeError("PTY checks require POSIX; on Windows use WSL")
    import pty

    with contextlib.ExitStack() as terminals:
        master, slave = pty.openpty()
        terminals.callback(os.close, slave)
        terminals.callback(os.close, master)
        return _probe(master, slave, directory, duration, backend, source, shutdown)


def _read_frames(master: int, transcript: bytearray, frame_times: List[float]) -> None:
    """Append what the PTY has to transcript (16 MiB budget) and a time for each new screen clear."""
    if select.select([master], [], [], 0.05)[0]:
        transcript.extend(os.read(master, 65536))
    if len(transcript) > 16 * 1024 * 1024:
        raise AssertionError("terminal output exceeded 16 MiB budget")
    frames = transcript.count(b"\x1b[2J")
    while len(frame_times) < frames:
        frame_times.append(time.monotonic())


def _shut_down(process: "subprocess.Popen[bytes]", master: int, transcript: bytearray, shutdown: str) -> None:
    """Ask the watch process to quit, by key or signal, and wait until it has."""
    if shutdown == "q":
        os.write(master, b"q")
    else:
        os.kill(process.pid, getattr(signal, shutdown))
    # Drain during shutdown, so writing a final frame cannot fill the PTY.
    deadline = time.monotonic() + 10
    while process.poll() is None and time.monotonic() < deadline:
        if select.select([master], [], [], 0.05)[0]:
            transcript.extend(os.read(master, 65536))
    assert process.poll() is not None, "watch did not exit within 10 seconds"


def _check_captures(output: Path) -> Tuple[int, int, int]:
    """Check the exported snapshots and support captures; return how many there are of each, and the most nodes seen."""
    snapshots = sorted(output.glob("qtop_json_*.json"))
    assert snapshots, "watch did not export any snapshots"
    nodes = 0
    for snapshot in snapshots:
        state = json.loads(snapshot.read_text())
        assert all(key in state for key in ("jobs", "nodes", "queues"))
        nodes = max(nodes, len(state["nodes"]))
    archives = sorted(output.glob("*.tar"))
    assert archives, "watch did not produce support captures"
    # Raw captures are scheduler traces, not portable snapshots; inspect archive integrity.
    import tarfile

    for archive in archives:
        with tarfile.open(str(archive)) as captured:
            assert captured.getmembers(), "empty capture archive"
    return len(snapshots), len(archives), nodes


def _probe(master: int, slave: int, directory: Path, duration: float, backend: str, source: Optional[str], shutdown: str) -> Dict[str, Any]:
    """Exercise a watch process while the caller owns its terminal descriptors."""
    import fcntl
    import termios

    previous = termios.tcgetattr(slave)
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 60, 160, 0, 0))
    home = directory / "home"
    home.mkdir()
    output = directory / "output"
    env = os.environ.copy()
    env.update(HOME=str(home), TERM="xterm", QTOP_COLOR="ON")
    env.pop("QTOP_SCHEDULER", None)
    command = QTOP + ["-b", backend, "-w", "1", "-c", "ON", "-L", "-E", "-o", "savepath=" + str(output)]
    if source:
        command.extend(["-s", source])
    process = subprocess.Popen(command, cwd=str(ROOT), env=env, stdin=slave, stdout=slave, stderr=slave, start_new_session=True)
    transcript = bytearray()
    frame_times = []
    peak_rss_kib = peak_files = 0
    key_sent = False
    exercised = False
    started = time.monotonic()
    deadline = started + 20
    try:
        while True:
            _read_frames(master, transcript, frame_times)
            if not key_sent and b"Job accounting summary" in transcript:
                attrs = termios.tcgetattr(slave)
                assert not attrs[3] & (termios.ECHO | termios.ICANON), "watch terminal is not in cbreak mode"
                os.write(master, b"F")
                key_sent = True
                deadline = time.monotonic() + 20
            if key_sent and not exercised and b"Toggling full-name" in transcript:
                # A resize signal can interrupt stdin.read(1). Wait for the
                # key's observable effect before exercising resize separately.
                fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 45, 120, 0, 0))
                os.kill(process.pid, signal.SIGWINCH)
                exercised = True
                deadline = time.monotonic() + duration
            peak_rss_kib = max(peak_rss_kib, _resident_kib(process.pid))
            if output.exists():
                peak_files = max(peak_files, sum(1 for path in output.rglob("*") if path.is_file()))
            if process.poll() is not None:
                raise AssertionError("watch exited before shutdown: " + transcript[-4000:].decode("utf-8", "replace"))
            if time.monotonic() >= deadline + (0 if len(frame_times) > 1 else 20):  # a busy machine may be late with its second frame
                break
        assert exercised and len(frame_times) >= 2, "watch did not acknowledge input and refresh: " + transcript[-4000:].decode("utf-8", "replace")
        assert b"Toggling full-name" in transcript, "single-key input did not reach the watch loop"
        _shut_down(process, master, transcript, shutdown)
        expected = 128 + signal.SIGTERM if shutdown == "SIGTERM" else 0
        assert process.returncode == expected, transcript[-4000:].decode("utf-8", "replace")
        assert termios.tcgetattr(slave) == previous, "terminal attributes were not restored"
        assert b"Traceback" not in transcript, transcript[-4000:].decode("utf-8", "replace")
        snapshots, captures, nodes = _check_captures(output)
        return {
            "revision": _revision(),
            "python": sys.version,
            "backend": backend,
            "source": source,
            "cluster_nodes": nodes,
            "shutdown": shutdown,
            "elapsed_seconds": time.monotonic() - started,
            "frames": len(frame_times),
            "max_frame_gap_seconds": max(b - a for a, b in zip(frame_times, frame_times[1:])),
            "peak_rss_kib": peak_rss_kib,
            "peak_output_files": peak_files,
            "snapshots": snapshots,
            "captures": captures,
            "terminal_restored": True,
        }
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
        process.wait()
        termios.tcsetattr(slave, termios.TCSANOW, previous)
        (directory / "terminal.ans").write_bytes(transcript)


def _env(home: Path) -> Dict[str, str]:
    env = dict(os.environ, HOME=str(home), TERM="xterm")
    env.pop("QTOP_SCHEDULER", None)
    return env


def step_through(directory: Path, start: datetime.datetime) -> int:
    """Replay what was recorded in directory since start, stepping to the last state; return how many there were."""
    import pty

    window = "%ds" % (int((datetime.datetime.now() - start).total_seconds()) + 2)
    command = QTOP + ["-R", start.strftime("%Y%m%dT%H%M%S"), window, "-c", "OFF", "-o", "savepath=%s" % (directory / "output")]
    with contextlib.ExitStack() as cleanups:
        master, slave = pty.openpty()
        cleanups.callback(os.close, slave)
        cleanups.callback(os.close, master)
        process = subprocess.Popen(command, cwd=str(ROOT), env=_env(directory / "home"), stdin=slave, stdout=slave, stderr=slave, start_new_session=True)
        cleanups.callback(process.wait)
        cleanups.callback(lambda: process.poll() is None and os.killpg(process.pid, signal.SIGKILL))
        shown = total = 0
        screen = b""
        deadline = time.monotonic() + STEP_TIMEOUT
        while not total or shown < total:
            assert time.monotonic() < deadline and process.poll() is None, "replay stopped at state %d of %d: %s" % (shown, total, screen[-4000:].decode("utf-8", "replace"))
            if not select.select([master], [], [], 0.05)[0]:
                continue
            screen = (screen + os.read(master, 65536))[-65536:]
            for match in re.finditer(rb"Replay (\d+)/(\d+)", screen):
                shown, total = int(match.group(1)), int(match.group(2))
            if b": step" in screen:  # the notice is complete: ask for the next state
                screen, deadline = b"", time.monotonic() + STEP_TIMEOUT
                os.write(master, b".")
        return total


def soak(duration: float, cycle: float, scheduler: List[str]) -> int:
    """Run watch-then-replay cycles for duration seconds, one at least; return how many ran."""
    deadline = time.monotonic() + duration
    cycles = 0
    while not cycles or time.monotonic() < deadline:
        with tempfile.TemporaryDirectory(prefix="qtop-replay-soak-") as name:
            start = datetime.datetime.now() - datetime.timedelta(seconds=1)
            seconds = max(2.0, min(cycle, deadline - time.monotonic()))
            frames = probe(Path(name), seconds, *scheduler)["frames"]
            states = step_through(Path(name), start)
        cycles += 1
        print("cycle %d: %d frames watched, %d states replayed" % (cycles, frames, states), flush=True)
    return cycles


def capture_sample(scheduler: List[str], destination: Path) -> List[Path]:
    """Run qtop once for an anonymized support sample; return the archives, the only files kept."""
    with tempfile.TemporaryDirectory(prefix="qtop-soak-sample-") as name:
        # The savepath also receives unmasked scheduler output, so only the archive leaves it.
        command = QTOP + ["-b", scheduler[0], "-L", "-A", "-O", "-o", "savepath=%s/output" % name]
        if len(scheduler) > 1:
            command += ["-s", scheduler[1]]
        subprocess.run(command, cwd=str(ROOT), env=_env(Path(name)), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, timeout=SAMPLE_TIMEOUT, check=True)
        destination.mkdir(parents=True, exist_ok=True)
        stamp = time.strftime("%Y%m%dT%H%M%S")  # a later failure keeps this one's sample
        archives = Path(name).glob("output/qtop_sample_anonymous*.tar")
        return [Path(shutil.copy(str(path), str(destination / ("%s_%s.tar" % (path.stem, stamp))))) for path in archives]


def watch(args: argparse.Namespace, scheduler: List[str]) -> int:
    """Run one soak and retain a JSON report; fail when it exceeded a budget."""
    try:
        from tools.private_output import private_output_path, write_private_file
    except ImportError:
        from private_output import private_output_path, write_private_file

    args.report = private_output_path(args.report)
    with tempfile.TemporaryDirectory(prefix="qtop-soak-") as directory:
        result = probe(Path(directory), args.duration, *scheduler)
        result["scheduler_version"] = _scheduler_version(args.backend) if args.live else None
        result["limits"] = {"rss_mib": args.max_rss_mib, "files": args.max_files, "frame_gap_seconds": args.max_frame_gap}
        write_private_file(args.report, json.dumps(result, indent=2) + "\n")
        write_private_file(args.report.with_suffix(".ans"), (Path(directory) / "terminal.ans").read_bytes())
        assert result["peak_rss_kib"] <= args.max_rss_mib * 1024, "RSS budget exceeded"
        assert result["peak_output_files"] <= args.max_files, "file budget exceeded"
        assert result["max_frame_gap_seconds"] <= args.max_frame_gap, "refresh budget exceeded"
        print(json.dumps(result, indent=2))
    return 0


def replay(args: argparse.Namespace, scheduler: List[str]) -> int:
    """Soak; on failure print it, capture one sample and return 1."""
    try:
        soak(args.duration, args.cycle, scheduler)
    except Exception:  # noqa: BLE001 - whatever failed, the sample helps debug it
        traceback.print_exc()
        print("Soak failed; capturing one anonymized sample.", file=sys.stderr, flush=True)
        try:
            archives = capture_sample(scheduler, args.samples)
        except (OSError, subprocess.SubprocessError) as error:
            print("The sample capture failed too: %s" % error, file=sys.stderr)
        else:
            print("Sample: %s" % (", ".join(map(str, archives)) or "none was written"), file=sys.stderr)
        return 1
    return 0


def main() -> int:
    """Run the verb that the arguments name."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    verbs = parser.add_subparsers(dest="verb", metavar="VERB")
    verbs.required = True
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--source", help="saved scheduler traces to read")
    common.add_argument("--live", action="store_true", help="allow contacting a live scheduler")
    verb = verbs.add_parser("watch", parents=[common], help="one watch, its budgets and a report")
    verb.add_argument("--duration", type=float, default=60, help="seconds, 2 to 86400 (default %(default)s)")
    verb.add_argument("--backend", default="demo")
    verb.add_argument("--max-rss-mib", type=int, default=256)
    verb.add_argument("--max-files", type=int, default=1000)
    verb.add_argument("--max-frame-gap", type=float, default=10)
    verb.add_argument("--report", type=Path, default=Path("artifacts/soak/report.json"))
    verb.set_defaults(run=watch)
    verb = verbs.add_parser("replay", parents=[common], help="watch and replay over and over")
    verb.add_argument("--duration", type=float, default=600, help="seconds to soak in all (default %(default)s)")
    verb.add_argument("--cycle", type=float, default=60, help="seconds of watching before each replay (default %(default)s)")
    verb.add_argument("--backend", default="demo72")
    verb.add_argument("--samples", type=Path, default=Path("artifacts/soak"), help="where a failure's sample goes (default %(default)s)")
    verb.set_defaults(run=replay)
    args = parser.parse_args()
    if os.name != "posix":
        parser.error("PTY checks require POSIX; on Windows use WSL")
    if args.run is watch and not 2 <= args.duration <= 86400:
        parser.error("duration must be between 2 and 86400 seconds")
    if not args.backend.startswith("demo") and not (args.source or args.live):
        parser.error("non-demo backends require --source or explicit --live")
    return args.run(args, [args.backend] + ([str(Path(args.source).resolve())] if args.source else []))


if __name__ == "__main__":
    sys.exit(main())
