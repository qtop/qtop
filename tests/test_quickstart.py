## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The commands that the quickstart, the README and the guide show: all parse, and those on committed traces run."""

import json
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
    blocks = re.findall(r"^```(?:sh|console)\n(.*?)^```", (ROOT / page).read_text(encoding="utf-8").replace("\\\n", " ").replace("\n$ ", "\n"), re.M | re.S)
    lines = [shlex.split(line, comments=True) for block in blocks for line in block.splitlines()]
    return [words[1 : words.index("|") if "|" in words else None] for words in lines if words and words[0] in ("./qtop", "qtop")]


@pytest.mark.parametrize("page", ("docs/quickstart.md", "README.md", "docs/documentation.md"))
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


def test_the_guide_commands_on_committed_traces_run(runtime):
    commands = [arguments for arguments in qtop_commands("docs/documentation.md") if any(word.startswith(("tests/", "qtop_py/")) for word in arguments)]
    assert len(commands) >= 12
    for arguments in commands:
        assert runtime(*arguments)[0] == 0, arguments  # its own savepath comes last and wins


def test_the_guide_shows_the_export_as_it_is(runtime):
    code, output = runtime("-b", "slurm", "-s", SAMPLE)
    export = json.loads(next(output.glob("qtop_json_*.json")).read_text(encoding="utf-8"))
    shown = re.search(r"^```json\n(.*?)^```", (ROOT / "docs/documentation.md").read_text(encoding="utf-8"), re.M | re.S)
    assert code == 0 and json.loads(shown.group(1)) == {name: records[:1] for name, records in export.items()}
