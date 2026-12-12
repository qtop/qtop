## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Soak-test recording and replay for as long as asked; at the first failure, capture one anonymized sample.

Each cycle spins up a fresh watch (tools.terminal_probe), then steps through every state it recorded with -R.
"""

import argparse
import contextlib
import datetime
import os
import re
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from pathlib import Path
from typing import Dict, List

from tools.terminal_probe import ROOT, probe

QTOP = [sys.executable, "-m", "qtop_py.qtop"]
STEP_TIMEOUT = 20  # seconds for one replayed state to appear
SAMPLE_TIMEOUT = 300  # seconds; a live query may first wait for the polling policy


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


def main() -> int:
    """Soak; on failure print it, capture one sample and return 1."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=float, default=600, help="seconds to soak in all (default %(default)s)")
    parser.add_argument("--cycle", type=float, default=60, help="seconds of watching before each replay (default %(default)s)")
    parser.add_argument("--backend", default="demo72")
    parser.add_argument("--source", help="saved scheduler traces to read")
    parser.add_argument("--live", action="store_true", help="allow contacting a live scheduler")
    parser.add_argument("--samples", type=Path, default=Path("artifacts/soak"), help="where a failure's sample goes (default %(default)s)")
    args = parser.parse_args()
    if not args.backend.startswith("demo") and not (args.source or args.live):
        parser.error("non-demo backends require --source or explicit --live")
    scheduler = [args.backend] + ([str(Path(args.source).resolve())] if args.source else [])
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


if __name__ == "__main__":
    sys.exit(main())
