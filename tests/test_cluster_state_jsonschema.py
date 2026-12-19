## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""schema/cluster-state.schema.json: the JSON Schema of qtop -E exports, kept in step with schema/cluster-state.cue."""

import json
import re
from pathlib import Path

import pytest
from test_plugin_conformance import SAMPLE_CASES, _export

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "schema/cluster-state.schema.json").read_text(encoding="utf-8"))
CUE = (ROOT / "schema/cluster-state.cue").read_text(encoding="utf-8")


def cue_block(name):
    """Return the body of a CUE definition such as #Node, up to its closing brace."""
    return re.search(r"^#%s: \{\n(.*?)^\}" % name, CUE, re.M | re.S).group(1)


def cue_required(name):
    """Fields a CUE definition requires: those without ? (and not forbidden with _|_)."""
    return sorted(set(re.findall(r"\b([a-z_]+): (?!_\|_)", cue_block(name))) - set(re.findall(r"\b([a-z_]+)\?:", cue_block(name))))


@pytest.mark.parametrize("cue, record", [("Job", "job"), ("Node", "node"), ("Queue", "queue")])
def test_records_require_the_fields_the_cue_contract_requires(cue, record):
    assert sorted(SCHEMA["$defs"][record]["required"]) == cue_required(cue)


def test_diagnostics_counters_and_job_kinds_match_the_cue_contract():
    for block in ("slurm_diagnostics", "oar_diagnostics", "flux_diagnostics"):
        cue_counters = re.findall(r"(\w+)\?: int", re.search(block + r"\?: \{(.*?)\}", CUE, re.S).group(1))
        assert list(SCHEMA["properties"][block]["properties"]) == cue_counters
    assert SCHEMA["$defs"]["job"]["properties"]["kind"]["enum"] == re.findall(r'"(\w+)"', re.search(r"kind\?: (.*)", cue_block("Job")).group(1))
    assert "<=65536" in cue_block("Node") and SCHEMA["$defs"]["node"]["properties"]["np"]["anyOf"][0]["maximum"] == 65536


@pytest.mark.parametrize("case", [case for case in SAMPLE_CASES if case["scheduler"] not in ("demo", "demo72", "demo_arrays")], ids=lambda case: case["name"])
def test_every_backend_export_validates_against_the_json_schema(case, runtime):
    jsonschema = pytest.importorskip("jsonschema")  # optional: pip install jsonschema
    jsonschema.validate(_export(runtime, case), SCHEMA, cls=jsonschema.Draft202012Validator)


@pytest.mark.parametrize(
    "state",
    [
        {"jobs": [{"id": "1", "user": "u", "state": "R", "queue": "q", "qid": "x:y:1"}], "nodes": [], "queues": []},  # qid needs version 2
        {"schema_version": 2, "jobs": [], "nodes": [], "queues": []},  # version 2 needs source
        {"jobs": [], "nodes": [{"domainname": "n", "state": "-", "np": -1, "qname": [], "core_job_map": {}}], "queues": []},
        {"jobs": [], "nodes": [], "queues": [], "cost": 0},  # no fields outside the contract
    ],
)
def test_the_json_schema_rejects_what_the_contract_rejects(state):
    jsonschema = pytest.importorskip("jsonschema")
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(state, SCHEMA, cls=jsonschema.Draft202012Validator)
