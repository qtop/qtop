## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The commands that the quickstart and the README show: all parse, and those on committed traces run."""

import re
import shlex
import sys
import tarfile
from pathlib import Path

import pytest

from qtop_py import utils

ROOT = Path(__file__).resolve().parents[1]
SAMPLE = "tests/plugins/slurm_samples/basic"


def qtop_commands(page):
    """Return the arguments of each qtop command in a page's shell blocks."""
    blocks = re.findall(r"^```(?:sh|console)\n(.*?)^```", (ROOT / page).read_text(encoding="utf-8"), re.M | re.S)
    lines = [shlex.split(line, comments=True) for block in blocks for line in block.splitlines()]
    return [words[1:] for words in lines if words and words[0] == "./qtop"]


@pytest.mark.parametrize("page", ("docs/quickstart.md", "README.md"))
def test_every_documented_command_line_is_valid(page, monkeypatch):
    commands = qtop_commands(page)
    assert len(commands) >= 8
    for arguments in commands:
        monkeypatch.setattr(sys, "argv", ["qtop"] + arguments)
        utils.parse_qtop_cmdline_args()  # exits on an unknown option


def test_quickstart_trace_commands_run_in_order(runtime, tmp_path):
    capture = tmp_path / "capture.tar.gz"
    with tarfile.open(str(capture), "w:gz") as archive:
        for trace in sorted((ROOT / SAMPLE).glob("*.txt")):
            archive.add(str(trace), arcname=trace.name)
    commands = [arguments for arguments in qtop_commands("docs/quickstart.md") if "-s" in arguments or "--load-sample" in arguments]
    assert len(commands) == 5
    saved = []
    for arguments in commands:
        paths = {"/path/to/capture.tar.gz": str(capture), "/path/to/qtop_sample_anonymous.tar": str(saved[-1]) if saved else ""}
        code, output = runtime(*[paths.get(word, word) for word in arguments])
        assert code == 0, arguments
        saved.extend(output.glob("*anonymous*.tar"))
