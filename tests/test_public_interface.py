## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The options and the --json keys that scripts rely on: tests/public_interface.txt lists each, so none goes by accident."""

import json
from pathlib import Path

import pytest

from qtop_py import utils

ROOT = Path(__file__).resolve().parents[1]
BLOCKS = (ROOT / "tests/public_interface.txt").read_text(encoding="utf-8").split("\n\n")
STAY, MAY_CHANGE = ([line for line in block.splitlines() if not line.startswith("#")] for block in BLOCKS)


def options(monkeypatch):
    """Return every option string of qtop's parser."""
    parsers = []
    parse_args = utils.ArgumentParser.parse_args
    monkeypatch.setattr(utils.ArgumentParser, "parse_args", lambda self, *args: parsers.append(self) or parse_args(self, []))
    utils.parse_qtop_cmdline_args()
    return {name for action in parsers[0]._actions for name in action.option_strings}


def json_keys():
    """Return the keys of the published schema: those of a state, then those of each record in it."""
    schema = json.loads((ROOT / "schema/cluster-state.schema.json").read_text(encoding="utf-8"))
    records = {name: record for name, record in schema["$defs"].items() if not name.startswith("v")}  # v1..: versions of the whole
    return set(schema["properties"]) | {"%s.%s" % (name, key) for name, record in records.items() for key in record["properties"]}


@pytest.mark.parametrize("kind", ("option", "json"))
def test_the_public_names_are_the_listed_ones(monkeypatch, kind):
    now = options(monkeypatch) if kind == "option" else json_keys()
    stay, listed = ({name for name in names if name.startswith("-") == (kind == "option")} for names in (STAY, STAY + MAY_CHANGE))
    gone, new = sorted(stay - now), sorted(now - listed)
    assert not gone, "gone or renamed, which breaks scripts: bring it back, or take it out of tests/public_interface.txt with a Removed: CHANGELOG line"
    assert not new, "add it to tests/public_interface.txt: it has to stay, unless it goes under May change"
    assert not sorted(listed - now), "gone: take it out of tests/public_interface.txt"


def test_the_list_is_sorted_and_names_each_once():
    assert not set(STAY) & set(MAY_CHANGE)
    for names in (STAY, MAY_CHANGE):
        assert names == sorted(set(names), key=lambda name: (not name.startswith("-"), name))


def test_former_spellings_still_work(monkeypatch):
    monkeypatch.setattr("sys.argv", ["qtop", "--batchSystem", "demo", "--COLOR", "OFF", "--SetSourceDir", "traces", "--noaccounttotals"])
    old = utils.parse_qtop_cmdline_args()
    monkeypatch.setattr("sys.argv", ["qtop", "--batch-system", "demo", "--color", "OFF", "--source-dir", "traces", "--no-account-totals"])
    assert old == utils.parse_qtop_cmdline_args() and old.SOURCEDIR == "traces" and not old.SHOW_ACCOUNT_TOTALS
