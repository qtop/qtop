## Copyright (c) 2027 qtop contributors
## SPDX-License-Identifier: MIT
"""Each case in tests/recorded/<scheduler>.txt: what its commands printed, and what qtop must make of it.

"#### title" starts a case, "== file" a trace (left out: no jobs, or one idle node) and
"== expected" JSON: parts of the state, "error" or "warning" text ("" for no warning at all). Only the parts given are compared.
"""

import json
from pathlib import Path

import pytest

from qtop_py.core_api import BackendOptions, collect_state
from qtop_py.schedulers.registry import discover_qtop_batch_systems

DEFAULTS = {"pbs": {"pbsnodes_a.txt": "n0\n    state = free\n    np = 1\n", "qstat_q.txt": '{"pbs_server": "", "Queue": {}}', "qstat.txt": ""}}


def cases():
    for path in sorted((Path(__file__).parent / "recorded").glob("*.txt")):
        for text in path.read_text(encoding="utf-8").split("#### ")[1:]:
            title, _, body = text.partition("\n")
            files = dict(section.split("\n", 1) for section in body.split("== ")[1:])
            yield pytest.param(path.stem, files, json.loads(files.pop("expected")), id="%s: %s" % (path.stem, title))


def part(actual, expected):
    """Return actual without what expected does not mention."""
    if isinstance(expected, dict) and isinstance(actual, dict):
        return {key: part(actual.get(key), value) for key, value in expected.items()}
    if isinstance(expected, list) and isinstance(actual, list) and len(actual) == len(expected):
        return [part(*pair) for pair in zip(actual, expected)]
    return actual


@pytest.mark.parametrize("scheduler, files, expected", list(cases()))
def test_recorded_output_is_read_as_expected(tmp_path, caplog, scheduler, files, expected):
    for name, text in dict(DEFAULTS[scheduler], **files).items():
        (tmp_path / name).write_text(text)
    warning, error = expected.pop("warning", None), expected.pop("error", None)
    try:
        state = collect_state(discover_qtop_batch_systems()[scheduler], str(tmp_path), BackendOptions(SOURCEDIR=str(tmp_path)))
    except ValueError as problem:
        assert error and error in str(problem)
        return
    assert error is None and part(state, expected) == expected
    warnings = "".join(record.getMessage() for record in caplog.records if record.levelname == "WARNING")
    assert warning is None or (warning in warnings if warning else not warnings)
