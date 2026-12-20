#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run the checkout's qtop on committed samples; standard library only, so it also runs on native Windows."""

import os
import subprocess  # nosec B404 - fixed argv lists, never a shell
import sys
import tarfile
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "tests/plugins/slurm_samples/basic"


def smoke_cases(directory):
    """Return (name, arguments, keys typed, text the output must contain) for each run."""
    archive = directory / "traces.tar"
    with tarfile.open(str(archive), "w") as output:
        for trace in sorted(SAMPLE.glob("*.txt")):
            output.add(str(trace), arcname=trace.name)
    save = ["-o", "savepath=%s" % (directory / "out")]
    frame = "Worker Nodes occupancy"
    cases = [
        ("version", ["--version"], "", "qtop current version"),
        ("demo", ["-b", "demo", "-FGT", "-c", "ON"] + save, "", frame),
        ("traces", ["-b", "slurm", "-s", str(SAMPLE), "-E"] + save, "", "node001|"),
        ("trace archive", ["-b", "slurm", "-s", str(archive)] + save, "", "node001|"),
        ("support archive", ["-b", "slurm", "-s", str(SAMPLE), "-L", "-A"] + save, "", frame),
        ("watch", ["-b", "demo", "-FGTw"] + save, "jq", "Thank you"),
        ("job array demo", ["-b", "demo_arrays", "-G"] + save, "", frame),
        ("rack demo", ["-b", "demo72", "-G"] + save, "", frame),
    ]
    if os.name == "nt":  # elsewhere the default is the shared /tmp
        cases.append(("default savepath", ["-b", "demo"], "", frame))
    return cases


def main():
    """Run every case; return 1 if one fails."""
    failed = 0
    with tempfile.TemporaryDirectory(prefix="qtop-smoke-") as name:
        directory = Path(os.path.realpath(name))
        env = dict(os.environ, XDG_STATE_HOME=str(directory / "state"), XDG_CONFIG_HOME=str(directory / "config"))
        if os.name == "nt":  # a user's PATH: CI runners also have Git's echo.exe and getent.exe
            env["PATH"] = os.path.join(os.environ["SystemRoot"], "System32")
        for case, arguments, keys, expected in smoke_cases(directory):
            command = [sys.executable, str(ROOT / "qtop")] + arguments
            result = subprocess.run(  # nosec B603 # nosemgrep - this interpreter, the checkout's launcher, fixed arguments
                command, input=keys.encode(), stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, cwd=str(directory), timeout=60
            )
            output, errors = (stream.decode("utf-8", "replace") for stream in (result.stdout, result.stderr))
            passed = result.returncode == 0 and expected in output and "Traceback" not in errors and "warning" not in errors
            print("%s: %s" % (case, "ok" if passed else "FAILED (exit %s)\n%s\n%s" % (result.returncode, output[-2000:], errors[-4000:])))
            failed += not passed
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
