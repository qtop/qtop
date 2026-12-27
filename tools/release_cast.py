#!/usr/bin/env python3
## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Write qtop-<version>.cast: the session of the README's demo GIF, as this checkout draws it (asciinema v2).

qtop -b demo_slurm_arrays -Gw runs once per scene and quits after its first screen, so the recording takes a
moment to make and, its clock stopped, is the same on every run: a diff of two releases' recordings shows what changed.
A new scene redraws only the lines that differ, and every line is its own event: asciinema on macOS
drops what a large one writes past 1024 bytes. The release workflow attaches it to each release; like
the expected-states exports, the files can be collected in the qtop-artifacts repository later.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
from itertools import zip_longest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ROWS, COLUMNS = 56, 166  # the window of make dev-demo-gif, as are the command and its pause
COMMAND = "./qtop -b demo_slurm_arrays -Gw"
START_SECONDS = 1.5
LINE_SECONDS = 0.02
CLOCK = "2026-01-01 12:00:00"
CLEAR = "\x1bc"  # what a screen of watch mode starts with
SCENE = "import sys; from qtop_py import qtop; from qtop_py.plugins import demo_slurm_arrays as demo; demo.STARTED -= int(sys.argv.pop(1)) * demo.PERIOD; sys.exit(qtop.cli_main())"


def screen(scene, home):
    """Return the lines that a watch session shows in this scene, and those it leaves on quitting."""
    command = [sys.executable, "-c", SCENE, str(scene), *COMMAND.split()[1:], "-c", "ON", "-o", "term_size=[%d, %d]" % (ROWS, COLUMNS)]
    env = dict(os.environ, HOME=home, TERM="xterm-256color")
    run = subprocess.run(command, cwd=str(ROOT), env=env, input="q", stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if run.returncode or CLEAR not in run.stdout:
        raise SystemExit("qtop failed:\n" + run.stderr)
    # The log path and the clock differ on every run and show nothing of the cluster.
    shown, _, left = run.stdout.split(CLEAR)[1].partition("Log file created in ")
    return re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", CLOCK, shown).splitlines(), left.splitlines()[1:]


def render(version):
    """Return the asciicast v2 text of the whole session."""
    sys.path.insert(0, str(ROOT))
    from qtop_py.plugins.demo_slurm_arrays import PERIOD, SCENES

    events, drawn = [[0.0, "o", "$ %s\r\n" % COMMAND]], []
    with tempfile.TemporaryDirectory(prefix="qtop-cast-") as home:
        for scene in range(len(SCENES)):
            lines, left = screen(scene, home)
            changed = [(row, new or "") for row, (old, new) in enumerate(zip_longest(drawn, lines), 1) if new != old]
            for index, (row, line) in enumerate(changed):
                clear = "" if drawn or index else CLEAR
                text = "%s\x1b[%d;1H\x1b[2K%s\x1b[%d;1H" % (clear, row, line, len(lines) + 1)  # the cursor waits below the screen
                events.append([round(START_SECONDS + scene * PERIOD + index * LINE_SECONDS, 2), "o", text])
            drawn = lines
    end = START_SECONDS + len(SCENES) * PERIOD
    events += [[end, "o", "\r\n".join(left) + "\r\n"], [end + 1, "o", ""]]  # a player that stops at once can lose its last output
    header = {"version": 2, "width": COLUMNS, "height": ROWS, "title": "qtop %s: %s" % (version, COMMAND), "env": {"TERM": "xterm-256color"}}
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
