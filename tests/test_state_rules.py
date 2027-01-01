## Copyright (c) 2027 qtop contributors
## SPDX-License-Identifier: MIT
"""Rules for every field of schema/cluster-state.schema.json, so a new field is checked without a new test."""

import copy
import json

import pytest
from support import ROOT

from qtop_py.core_api import validate_cluster_state
from qtop_py.core_sample import anonymize_state

DEFS = json.loads((ROOT / "schema/cluster-state.schema.json").read_text(encoding="utf-8"))["$defs"]
SECRET = "zqsecret"
GPU = {"type": "a100", "count": 1, "device_indices": [0], "mig_profile": None, "parent_gpu_uuid": SECRET + "-gpu"}
JOB_ID = "42_3"
# What the type alone does not say: fields tied to another one, and texts with a form of their own.
FULL = {
    "job": {"id": JOB_ID, "slurm_array_job_id": "42", "slurm_array_task_id": "3", "queue": SECRET + "-q", "slurm_partitions": [SECRET + "-q"], "reason": SECRET + " said so"},
    "node": {
        "np": 2, "qname": [SECRET + "-q"], "core_job_map": {"0": JOB_ID}, "cpu_allocation_source": "scheduler", "existing_busy_cores": 1,
        "gpu_configured": [GPU], "gpu_used": [GPU],
        "gpu_bindings": [dict(GPU, job_id=JOB_ID)], "oar_job_ids": [JOB_ID], "slurm_job_ids": [JOB_ID], "slurm_node_state": "idle", "reason": SECRET + " broke it",
    },
    "queue": {},
}  # fmt: skip
LEFT_OUT = {"qid", "kind", "parent_qid", "slurm_het_job_id", "slurm_het_job_offset", "tier"}  # schema 2, or instead of an array task
TYPES = {"string": str, "integer": int, "number": (int, float), "array": list, "object": dict, "null": type(None)}
WRONG = (None, True, -1, 1.5, "", "1", [], [1], [None], {}, {"0": 1}, {"x": "1"})


def full_state():
    """Return a valid state with every field of the schema, holding SECRET wherever text is free."""
    state = {}
    for record, fixed in FULL.items():
        fields = {name: field for name, field in DEFS[record]["properties"].items() if name not in LEFT_OUT}
        made = {name: field["enum"][0] if "enum" in field else 1 if field.get("type") in ("integer", "number") else "%s-%s" % (SECRET, name) for name, field in fields.items()}
        state[record + "s"] = [dict(made, **copy.deepcopy(fixed))]
    return state


def allows(field, value):
    """Return whether the schema's type, enum and limits accept value."""
    if "anyOf" in field:
        return any(allows(option, value) for option in field["anyOf"])
    if "$ref" in field:
        return allows(DEFS[field["$ref"].rsplit("/", 1)[1]], value)
    if "enum" in field:
        return value in field["enum"] and not isinstance(value, bool)
    kinds = field.get("type", "object")
    if isinstance(value, bool) or not any(isinstance(value, TYPES[kind]) for kind in (kinds if isinstance(kinds, list) else [kinds])):
        return False
    inside = [(field["items"], item) for item in value] if isinstance(value, list) else []
    inside += [(field["additionalProperties"], item) for item in value.values()] if isinstance(value, dict) and field.get("additionalProperties") else []
    return field.get("minimum", -1e9) <= value <= field.get("maximum", 1e12) if isinstance(value, (int, float)) else all(allows(*pair) for pair in inside)


def test_no_field_leaks_a_name_under_anonymize():
    masked, _ = anonymize_state(validate_cluster_state(full_state()))
    masked["jobs"][0].pop("state"), masked["nodes"][0].pop("state"), masked["queues"][0].pop("state"), masked["queues"][0].pop("limit")  # the scheduler's words
    assert SECRET not in json.dumps(masked), masked


@pytest.mark.parametrize("record, name", [(record, name) for record in FULL for name in DEFS[record]["properties"] if name not in LEFT_OUT])
def test_a_field_takes_no_value_that_the_schema_refuses(record, name):
    accepted = []
    for value in WRONG:
        state = full_state()
        state[record + "s"][0][name] = copy.deepcopy(value)
        if not allows(DEFS[record]["properties"][name], value):
            try:
                accepted.append((value, validate_cluster_state(state)))
            except (TypeError, ValueError):
                continue
    assert accepted == []
