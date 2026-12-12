#!/usr/bin/env python3
##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2026 qtop contributors
##
## SPDX-License-Identifier: MIT
##

"""Record qtop replaying a synthetic day on a rack-scale GPU system as an asciinema cast.

Needs a source checkout: tools/gen_rack_trace.py simulates the Slurm trace, then each snapshot is
rendered by qtop itself (-b slurm -c ON -F) and becomes one frame of an asciicast v2 file. A banner
above each frame shows the simulated time, busy GPUs and the scheduler events since the last frame.
qtop's own output is kept except for three lines that would date or locate the recording: the
summary header shows the simulated time instead of the wall clock, and the "Please try it with
watch" hint and "Log file created in ..." line are dropped.

    python3 qtop_py/contrib/gpu_rack_cast.py --out gpu-rack.cast --play
"""

import argparse
import contextlib
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess  # nosec B404 - fixed argv lists for qtop and asciinema, no shell
import sys
import tempfile
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Sequence, Tuple

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

REPO_ROOT: "Final" = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GENERATOR: "Final" = os.path.join(REPO_ROOT, "tools", "gen_rack_trace.py")
QTOP_COLUMNS: "Final" = 160
CAST_WIDTH: "Final" = 172
CAST_HEIGHT: "Final" = 56
GPUS_PER_RACK: "Final" = 72
DIM: "Final" = "\x1b[2m"
BOLD_YELLOW: "Final" = "\x1b[1;33m"
CYAN: "Final" = "\x1b[36m"
GREEN: "Final" = "\x1b[1;32m"
BLUE: "Final" = "\x1b[1;34m"
RESET: "Final" = "\x1b[0m"
CLEAR: "Final" = "\x1b[H\x1b[2J\x1b[3J"
PROMPT: "Final" = GREEN + "user@login01" + RESET + ":" + BLUE + "~" + RESET + "$ "
ANSI: "Final" = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")
# qtopconf queue_color_mappings for the recording: GPU partitions green, CPU batch partitions blue.
QUEUE_COLOURS: "Final" = (("gpu.*", "Green_L"), ("batch.*", "Blue_L"))
WALL_CLOCK: "Final" = re.compile(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d")
# --accounts lhc: the simulated users become pool accounts of the four LHC experiments (and the ops VO), as
# on the WLCG sites qtop was first written for, each with a GECOS name and its experiment's colour.
LHC_ACCOUNTS: "Final" = {
    "alice": ("atlasprd", "ATLAS VO production pool account"),
    "bob": ("atlas042", "ATLAS VO pool account user"),
    "ivan": ("atlas107", "ATLAS VO pool account user"),
    "carol": ("cmsprd", "CMS VO production pool account"),
    "dave": ("cms017", "CMS VO pool account user"),
    "erin": ("alicesgm", "ALICE VO software manager"),
    "frank": ("alice023", "Alice VO pool account user"),
    "grace": ("lhcbprd", "LHCb VO production pool account"),
    "heidi": ("lhcb008", "LHCb VO pool account user"),
    "oncall": ("ops001", "OPS VO monitoring pool account"),
}
LHC_COLOURS: "Final" = (("atlas.*", "Red_L"), ("cms.*", "Green_L"), ("alice.*", "Cyan"), ("lhcb.*", "Purple"), ("ops.*", "Gray_L"))


class Cast(object):
    """Collect asciicast v2 output events on a running clock."""

    def __init__(self) -> None:
        self.clock = 0.0
        self.events: List[List[Any]] = []

    def out(self, text: str, delay: float = 0.0) -> None:
        """Print text after delay seconds."""
        self.clock += delay
        self.events.append([round(self.clock, 6), "o", text])

    def type(self, command: str, PER_CHAR: float = 0.03) -> None:
        """Type a command at the prompt, one character at a time, and press Enter."""
        self.out(PROMPT, 0.4)
        for char in command:
            self.out(char, PER_CHAR)
        self.out("\r\n", 0.35)

    def write(self, path: str, title: str) -> None:
        """Write the cast as asciicast v2: a header line, then one event per line."""
        header = {"version": 2, "width": CAST_WIDTH, "height": CAST_HEIGHT, "env": {"SHELL": "/bin/sh", "TERM": "xterm-256color"}, "title": title}
        with open(path, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(json.dumps(header) + "\n")
            for event in self.events:
                stream.write(json.dumps(event) + "\n")


def crlf(text: str) -> str:
    """Return text with terminal line endings."""
    return text.replace("\r\n", "\n").replace("\n", "\r\n")


def load_generator() -> Any:
    """Import tools/gen_rack_trace.py from the source checkout."""
    if not os.path.isfile(GENERATOR):
        raise SystemExit("gpu_rack_cast.py needs a qtop source checkout: %s is missing" % GENERATOR)
    spec = importlib.util.spec_from_file_location("gen_rack_trace", GENERATOR)
    if spec is None or spec.loader is None:
        raise SystemExit("cannot load %s" % GENERATOR)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def generate(trace: str, ARGS: Sequence[str]) -> str:
    """Simulate the trace into the trace directory; return the generator's summary line."""
    summary = io.StringIO()
    with contextlib.redirect_stdout(summary):
        load_generator().main(list(ARGS) + ["--out", trace])
    return summary.getvalue().strip()


def render(snapshot: str, stamp: str, SAVEPATH: str, CONFFILE: str, EXTRA: Sequence[str] = ()) -> str:
    """Return qtop's coloured frame for one snapshot, dated with the simulated time; its stderr is left out."""
    env = dict(os.environ, COLUMNS=str(QTOP_COLUMNS), LINES=str(CAST_HEIGHT), PYTHONPATH=REPO_ROOT)
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", snapshot, "-c", "ON", "-F"]
    command += ["-f", CONFFILE, "-o", "experimental_nvlink_blocks=true", "-o", "savepath=" + SAVEPATH] + list(EXTRA)
    result = subprocess.run(  # nosec B603 # nosemgrep - fixed argv: this interpreter running qtop
        command, cwd=REPO_ROOT, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, check=True
    )
    lines = []
    for line in result.stdout.splitlines():
        plain = ANSI.sub("", line).strip()
        if plain and (plain.startswith(("Please try it with watch", "Log file created")) or not plain.strip(".")):
            continue  # the progress dots and the two lines that name local paths
        if "Job accounting summary" in plain:
            line = WALL_CLOCK.sub(stamp + " (simulated)", line)
        lines.append(line)
    while lines and not lines[-1].strip():
        lines.pop()
    return "\n".join(lines)


def read_trace(trace: str) -> Tuple[Dict[str, Tuple[int, int, int]], List[Tuple[str, str, str]], List[str]]:
    """Return the utilization rows, the events and the partitions (with tiers) of a trace."""
    utilization = {}
    with open(os.path.join(trace, "utilization.csv"), encoding="utf-8") as stream:
        next(stream)
        for row in stream:
            stamp, running, pending, busy = row.strip().split(",")[:4]
            utilization[stamp] = (int(running), int(pending), int(busy))
    events = []
    with open(os.path.join(trace, "events.log"), encoding="utf-8") as stream:
        for row in stream:
            when, text = row.rstrip("\n").split(" ", 1)
            events.append((when.replace("-", "").replace(":", ""), when[11:16], text))
    with open(os.path.join(trace, "slurm.conf.snippet"), encoding="utf-8") as stream:
        partitions = [re.sub(r"^PartitionName=(\S+) .*PriorityTier=(\d+).*$", r"\1 (tier \2)", line.strip()) for line in stream if line.startswith("PartitionName=")]
    return utilization, events, partitions


def use_lhc_accounts(trace: str) -> str:
    """Rename the trace's users to LHC pool accounts; return the getent passwd file that gives their GECOS names."""
    names = re.compile(r"\b(%s)\b" % "|".join(LHC_ACCOUNTS))
    for folder, _, files in os.walk(trace):
        for name in files:
            path = os.path.join(folder, name)
            with open(path, encoding="utf-8") as stream:
                text = stream.read()
            with open(path, "w", encoding="utf-8") as stream:
                stream.write(names.sub(lambda match: LHC_ACCOUNTS[match.group(1)][0], text))
    passwd = os.path.join(trace, "getent_passwd.txt")
    with open(passwd, "w", encoding="utf-8") as stream:
        for index, (account, gecos) in enumerate(LHC_ACCOUNTS.values()):
            stream.write("%s:x:%d:2000:%s:/home/%s:/bin/bash\n" % (account, 20001 + index, gecos, account))
    return passwd


def write_conf(conffile: str, PASSWD: Optional[str]) -> None:
    """Write the recording's qtopconf: queue colours, and with LHC accounts their colours and GECOS names."""
    lines = ["queue_color_mappings:"] + ["  - %s: %s" % pair for pair in QUEUE_COLOURS]
    if PASSWD:
        lines += ["user_color_mappings:"] + ["  - %s: %s" % pair for pair in LHC_COLOURS]
        lines += ["extract_info:", "  user_details_cache: cat %s" % PASSWD, "  user_details_realtime: 'false %s'", "  field_to_use: 5"]
    with open(conffile, "w", encoding="utf-8") as stream:
        stream.write("\n".join(lines) + "\n")


def build(trace: str, summary: str, ARGS: argparse.Namespace) -> Cast:
    """Turn a trace into a cast: an introduction, the typed commands, then one frame per snapshot."""
    utilization, events, partitions = read_trace(trace)
    snapshots = sorted(os.listdir(os.path.join(trace, "snapshots")))
    cast = Cast()
    cast.out(CLEAR)
    intro = [
        "# qtop on a synthetic Slurm trace of a rack-scale GPU system: 18 nodes x 4 GPUs x 144 cores per topology block",
        "# Partitions, by Slurm PriorityTier: " + ", ".join(partitions),
        "# Each node row: one cell per GPU (gpu_map), then one per core, with the user IDs listed below the matrix.",
        "# Queue names: gpu* partitions in green, batch* in blue (queue_color_mappings).",
        "# Users: pool accounts of ATLAS, CMS, ALICE, LHCb and ops, coloured by experiment, with GECOS names (-G)." if ARGS.ACCOUNTS == "lhc" else "",
        "# No real cluster: tools/gen_rack_trace.py simulates %s h, one frame per %d simulated minutes." % (ARGS.HOURS, ARGS.INTERVAL // 60),
    ]
    for line in filter(None, intro):
        cast.out(DIM + line + RESET + "\r\n", 0.25)
    cast.type("python3 tools/gen_rack_trace.py " + " ".join(generator_args(ARGS)) + " --out rack-trace")
    cast.out(crlf(summary) + "\r\n", 0.6)
    gecos = " -G" if ARGS.ACCOUNTS == "lhc" else ""
    cast.type('for snap in rack-trace/snapshots/*; do clear; qtop -b slurm -s "$snap" -c ON -F%s -o experimental_nvlink_blocks=true; sleep 1; done' % gecos)
    savepath = os.path.join(trace, "qtop-output")
    os.makedirs(savepath, exist_ok=True)
    conffile = os.path.join(savepath, "cast-colours.yaml")
    passwd = use_lhc_accounts(trace) if ARGS.ACCOUNTS == "lhc" else None
    write_conf(conffile, passwd)
    previous, held, last = "", False, None
    for index, stamp in enumerate(snapshots):
        when = "%s-%s-%s %s:%s UTC" % (stamp[0:4], stamp[4:6], stamp[6:8], stamp[9:11], stamp[11:13])
        fresh = [event for event in events if previous < event[0] <= stamp]
        running, pending, busy = utilization[stamp]
        banner = CYAN + "[ %s | GPUs busy %d/%d | jobs running %d, pending %d ]" % (when, busy, ARGS.RACKS * GPUS_PER_RACK, running, pending) + RESET
        if fresh:
            last = fresh[-1]
            notes = [BOLD_YELLOW + "  >> %s %s" % (event[1], event[2]) + RESET for event in fresh[-4:]]
        else:
            notes = [DIM + ("     last: %s %s" % (last[1], last[2]) if last else "     (no scheduler events yet)") + RESET]
        frame = render(os.path.join(trace, "snapshots", stamp), when, savepath, conffile, ["-G"] if passwd else [])
        cast.out(CLEAR + banner + "\r\n" + "\r\n".join(notes) + "\r\n" + crlf(frame) + "\r\n", 0.0 if index == 0 else (ARGS.HOLD if held else ARGS.FRAME))
        held, previous = bool(fresh), stamp
    cast.out(DIM + "# end of the simulated run" + RESET + "\r\n" + PROMPT, ARGS.HOLD)
    return cast


def generator_args(ARGS: argparse.Namespace) -> List[str]:
    """Return the gen_rack_trace.py options this cast uses."""
    return ["--partitions", ARGS.PARTITIONS, "--racks", str(ARGS.RACKS), "--hours", "%g" % ARGS.HOURS, "--interval", str(ARGS.INTERVAL), "--seed", str(ARGS.SEED)]


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Return the command-line options."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--out", default="gpu-rack.cast", dest="OUT", help="cast file to write")
    parser.add_argument("--partitions", choices=("simple", "tiered"), default="tiered", dest="PARTITIONS", help="gen_rack_trace.py partition scheme")
    parser.add_argument("--accounts", choices=("simple", "lhc"), default="simple", dest="ACCOUNTS", help="simple user names, or LHC pool accounts with GECOS names")
    parser.add_argument("--racks", type=int, default=1, dest="RACKS")
    parser.add_argument("--hours", type=float, default=24, dest="HOURS", help="simulated hours shown")
    parser.add_argument("--interval", type=int, default=600, dest="INTERVAL", help="simulated seconds per frame")
    parser.add_argument("--seed", type=int, default=2026, dest="SEED")
    parser.add_argument("--frame", type=float, default=0.75, dest="FRAME", help="seconds each frame shows")
    parser.add_argument("--hold", type=float, default=3.0, dest="HOLD", help="seconds a frame with events shows")
    parser.add_argument("--trace", dest="TRACE", help="keep the simulated trace in this directory (default: a temporary one)")
    parser.add_argument("--play", action="store_true", dest="PLAY", help="play the cast with asciinema when it is written")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Simulate, record and optionally play the cast."""
    ARGS = parse_args(argv)
    with contextlib.ExitStack() as cleanup:
        trace = ARGS.TRACE or cleanup.enter_context(tempfile.TemporaryDirectory(prefix="qtop-rack-cast-"))
        summary = generate(trace, generator_args(ARGS))
        cast = build(trace, summary, ARGS)
    cast.write(ARGS.OUT, "qtop on a synthetic rack-scale GPU system (%s partitions, %s accounts)" % (ARGS.PARTITIONS, ARGS.ACCOUNTS))
    print("%s: %d events, %.0f s" % (ARGS.OUT, len(cast.events), cast.clock))
    if not ARGS.PLAY:
        return 0
    player = shutil.which("asciinema")
    if player is None:
        print("asciinema is not installed; play the cast with: asciinema play %s" % ARGS.OUT, file=sys.stderr)
        return 1
    return subprocess.call([player, "play", ARGS.OUT])  # nosec B603 # nosemgrep - fixed argv: the asciinema on PATH


if __name__ == "__main__":
    raise SystemExit(main())
