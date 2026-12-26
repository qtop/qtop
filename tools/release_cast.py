#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Write qtop-<version>.cast: an asciinema v2 recording of this checkout rendering one fixed sample.

Every line is its own event: asciinema on macOS drops what a large one writes past 1024 bytes.
The sample's traces and the terminal size never change, so two releases' recordings differ only
where qtop's output did: asciinema play shows one, a diff of two shows what a release changed.
The release workflow attaches it to each release; like the expected-states exports, the files
can be collected in the qtop-artifacts repository later.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = ROOT / "tests" / "plugins" / "slurm_samples" / "nvl72"
ROWS, COLUMNS = 56, 166  # the README demo's window
LINE_SECONDS = 0.05  # a slow terminal must read 1024 bytes before more than that waits


def render(version):
    """Return the asciicast v2 text of qtop rendering SAMPLE in colour, line by line."""
    gate = json.loads((SAMPLE / "sample-gate.json").read_text(encoding="utf-8"))
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(SAMPLE), "-c", "ON", *gate.get("args", []), "-o", "term_size=[%d, %d]" % (ROWS, COLUMNS)]
    with tempfile.TemporaryDirectory(prefix="qtop-cast-") as home:
        run = subprocess.run(command, cwd=str(ROOT), env=dict(os.environ, HOME=home), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if run.returncode:
        raise SystemExit("qtop failed:\n" + run.stderr)
    # The last line names the temporary log path, which differs on every run and shows nothing of the cluster.
    lines = [line for line in run.stdout.splitlines() if not line.startswith("Log file created in ")]
    header = {"version": 2, "width": COLUMNS, "height": max(ROWS, len(lines)), "title": "qtop %s: Slurm sample %s" % (version, SAMPLE.name), "env": {"TERM": "xterm-256color"}}
    events = [[round(index * LINE_SECONDS, 2), "o", line + "\r\n"] for index, line in enumerate(lines)]
    return "".join(json.dumps(entry) + "\n" for entry in [header] + events)


def main(argv=None):
    """Write the recording into --output-dir and print its path."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--output-dir", default=str(ROOT / "artifacts" / "release"), help="where qtop-<version>.cast is written")
    OUTPUT_DIR = Path(parser.parse_args(argv).output_dir)
    sys.path.insert(0, str(ROOT))
    from qtop_py import __version__

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    cast = OUTPUT_DIR / ("qtop-%s.cast" % __version__)
    cast.write_text(render(__version__), encoding="utf-8")
    print(cast)
    return 0


if __name__ == "__main__":
    sys.exit(main())
