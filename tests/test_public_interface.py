## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The options and the --json keys that scripts rely on: tests/public_interface.txt lists each, so none goes by accident."""

import json
from pathlib import Path

import pytest

from qtop_py import utils

ROOT = Path(__file__).resolve().parents[1]
LISTED = [line for line in (ROOT / "tests/public_interface.txt").read_text(encoding="utf-8").splitlines() if line and not line.startswith("#")]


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
    listed = {name for name in LISTED if name.startswith("-") == (kind == "option")}
    gone, new = sorted(listed - now), sorted(now - listed)
    assert not gone, "gone or renamed, which breaks scripts: bring it back, or take it out of tests/public_interface.txt with a Removed: CHANGELOG line"
    assert not new, "add it to tests/public_interface.txt; from then on it has to stay"


def test_the_list_is_sorted_and_names_each_once():
    assert LISTED == sorted(set(LISTED), key=lambda name: (not name.startswith("-"), name))
