## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT

import json
from pathlib import Path

import pytest

from qtop_py.core_api import SchedulerInputError
from qtop_py.core_cluster_state import build_cluster_state, cluster_state_totals, salvage_cluster_state, validate_cluster_state
from qtop_py.snapshot import Snapshot


def sample_state():
    return build_cluster_state(
        ["42[]"],
        ["alice"],
        ["R"],
        ["debug"],
        [{"domainname": "node001", "state": "-", "qname": ["debug"], "np": 2, "core_job_map": {}}],
        [{"queue_name": "debug", "lm": "2", "queued": "0", "run": "1", "state": "E"}],
    )


@pytest.mark.parametrize("diagnostics", [{"rejected_squeue_rows": -1}, {"unknown": 1}, {"jobs_with_missing_nodes": True}, {"rejected_sinfo_rows": "1"}])
def test_invalid_slurm_diagnostics_are_rejected(diagnostics):
    state = sample_state()
    state["slurm_diagnostics"] = diagnostics
    with pytest.raises(ValueError, match="Slurm diagnostics"):
        validate_cluster_state(state)


def test_a_node_may_have_no_cores_but_no_count_is_negative():
    state = sample_state()
    state["nodes"][0]["np"] = "0"
    assert validate_cluster_state(state) is state
    for owner, key in ((state["queues"][0], "queued"), (state["nodes"][0], "np")):
        kept, owner[key] = owner[key], -1
        with pytest.raises(ValueError, match=key):
            validate_cluster_state(state)
        owner[key] = kept


def test_cluster_state_rejects_nontext_slurm_node_state():
    state = sample_state()
    state["nodes"][0]["slurm_node_state"] = ["idle*"]
    with pytest.raises(ValueError, match="slurm_node_state"):
        validate_cluster_state(state)


def test_cluster_state_is_plain_and_has_only_the_public_keys():
    state = sample_state()

    assert list(state) == ["jobs", "nodes", "queues"]
    assert state["jobs"] == [{"id": "42", "user": "alice", "state": "R", "queue": "debug"}]
    assert state["queues"][0]["running"] == 1
    assert cluster_state_totals(state) == {"running_jobs": 1, "queued_jobs": 0}


def test_cluster_state_hands_nodes_over_and_snapshot_isolates_them():
    """Ownership: the builder passes nodes through uncopied; Snapshot is the one copy boundary."""
    nodes = [{"domainname": "node001", "np": 2, "state": "j", "qname": ["debug"], "core_job_map": {"0": "1"}}]
    state = build_cluster_state(["1"], ["alice"], ["R"], ["debug"], nodes, [])
    assert state["nodes"][0] is nodes[0]

    snapshot = Snapshot.from_cluster_state(state)
    nodes[0]["qname"].append("batch")
    nodes[0]["core_job_map"]["1"] = "1"

    assert snapshot.worker_nodes[0]["qname"] == ["debug"]
    assert snapshot.worker_nodes[0]["core_job_map"] == {"0": "1"}
    assert snapshot.to_cluster_state()["nodes"][0]["qname"] == ["debug"]


def test_snapshot_round_trip_and_save_use_cluster_state(tmp_path):
    state = sample_state()
    snapshot = Snapshot.from_cluster_state(state)
    output = tmp_path / "cluster-state.json"

    snapshot.save(str(output))

    assert snapshot.to_cluster_state() == state
    assert json.loads(output.read_text()) == state


@pytest.mark.parametrize(
    "invalid",
    (
        [],
        {"jobs": [], "nodes": []},
        {"jobs": (), "nodes": [], "queues": []},
    ),
)
def test_cluster_state_rejects_invalid_shapes(invalid):
    with pytest.raises((TypeError, ValueError)):
        validate_cluster_state(invalid)


def test_states_from_before_neutral_node_fields_load_as_current_ones():
    """Exports and snapshots from before 0.9.20261127 named the accelerator fields slurm_gpu_* and the source slurm."""
    state = sample_state()
    gpu = {"type": None, "count": 1, "device_indices": [0], "mig_profile": None, "parent_gpu_uuid": None}
    state["nodes"][0].update(slurm_gpu_configured=[gpu], slurm_gpu_used=[gpu], cpu_allocation_source="slurm")
    node = validate_cluster_state(state)["nodes"][0]
    assert node["gpu_configured"] == node["gpu_used"] == [gpu] and node["cpu_allocation_source"] == "scheduler"
    assert not any(key.startswith("slurm_gpu_") for key in node)
    state["nodes"][0]["slurm_gpu_used"] = [gpu]
    with pytest.raises(SchedulerInputError, match="both slurm_gpu_used and gpu_used"):
        validate_cluster_state(state)


def newer_state():
    """A state as a future qtop might write it: an unknown backend's counters, a new counter and placement source."""
    state = sample_state()
    state["nodes"][0]["cpu_allocation_source"] = "measured"
    state["future_diagnostics"] = {"rows": 1}
    state["slurm_diagnostics"] = {"rejected_squeue_rows": 2, "new_counter": 3}
    return state


def test_live_states_stay_strict_about_what_this_qtop_does_not_know():
    with pytest.raises(SchedulerInputError):
        validate_cluster_state(newer_state())


def test_a_newer_qtop_state_loads_tolerantly_with_one_warning(caplog):
    with caplog.at_level("WARNING"):
        state = validate_cluster_state(newer_state(), tolerant=True)
    assert "future_diagnostics" not in state and state["slurm_diagnostics"] == {"rejected_squeue_rows": 2}
    assert state["nodes"][0]["cpu_allocation_source"] == "none"
    (record,) = [record for record in caplog.records if "newer qtop" in record.getMessage()]
    assert "future_diagnostics" in record.getMessage() and "slurm_diagnostics.new_counter" in record.getMessage()
    assert "cpu_allocation_source measured" in record.getMessage()


def test_best_effort_keeps_each_record_that_is_valid_on_its_own():
    state = sample_state()
    state["nodes"].append({"domainname": "node002", "state": "-", "np": "x", "qname": [], "core_job_map": {}})
    state["queues"].append({"name": "broken"})
    state["oar_diagnostics"] = "not counters"
    state["future_relation"] = []
    readable, dropped = salvage_cluster_state(state)
    assert [node["domainname"] for node in readable["nodes"]] == ["node001"] and len(readable["queues"]) == 1
    assert "oar_diagnostics" not in readable and "future_relation" not in readable and len(readable["jobs"]) == 1
    assert [item.split(" ", 1)[0] for item in dropped] == ["future_relation", "oar_diagnostics", "nodes[1]", "queues[1]"]
    assert state["nodes"][1]["np"] == "x"  # the input is left as it was


def test_best_effort_drops_rules_across_records_last():
    state = sample_state()
    state["jobs"].append(dict(state["jobs"][0], id="43"))
    state["jobs"][0]["accounting_state"] = "running"  # present on one job only: rejected as a whole
    readable, dropped = salvage_cluster_state(state)
    assert len(readable["jobs"]) == 2 and not any("accounting_state" in job for job in readable["jobs"])
    assert dropped[-1].startswith("cross-record checks")


def test_best_effort_reads_a_newer_schema_and_drops_only_the_repeated_qid():
    state = sample_state()
    state.update(schema_version=3, schema_revision="beta1", source={"backend": "slurm", "cluster_id": "c"}, slurm_diagnostics={"rejected_squeue_rows": 2})
    state["jobs"] = [dict(state["jobs"][0], qid="slurm:c:42"), dict(state["jobs"][0], qid="slurm:c:42", state="Q"), dict(state["jobs"][0], state="C")]
    state["jobs"][0]["parent_qid"] = "slurm:c:41"
    readable, dropped = salvage_cluster_state(state)
    assert [job["state"] for job in readable["jobs"]] == ["R", "C"] and "parent_qid" not in readable["jobs"][0] and len(dropped) == 1
    assert readable["schema_version"] == 3 and readable["slurm_diagnostics"] == {"rejected_squeue_rows": 2}
    assert salvage_cluster_state(dict(sample_state(), queues={}))[1] == ["queues (not a list)"]


def test_best_effort_cannot_read_an_unsupported_envelope():
    state = sample_state()
    state["schema_version"] = 99
    with pytest.raises(ValueError, match="schema_version"):
        salvage_cluster_state(state)


@pytest.mark.parametrize("source", [[], {}, None, "physical"])
def test_cluster_state_rejects_invalid_cpu_allocation_source(source):
    state = sample_state()
    state["nodes"][0]["cpu_allocation_source"] = source
    with pytest.raises(ValueError, match="cpu_allocation_source"):
        validate_cluster_state(state)


@pytest.mark.parametrize(
    "fields",
    [
        {"slurm_array_job_id": "42"},
        {"slurm_array_task_id": "3"},
        {"slurm_array_job_id": "42", "slurm_array_task_id": "3-7"},
        {"slurm_array_job_id": "42", "slurm_array_task_id": 3},
        {"slurm_array_job_id": "42", "slurm_array_task_id": "4"},
        {"slurm_array_job_id": "42", "slurm_array_task_id": "3", "slurm_het_job_id": "42", "slurm_het_job_offset": "3"},
    ],
)
def test_cluster_state_rejects_inconsistent_structured_job_identity(fields):
    state = sample_state()
    state["jobs"][0]["id"] = "42_3"
    state["jobs"][0].update(fields)
    with pytest.raises(ValueError, match="Slurm identity|both Slurm"):
        validate_cluster_state(state)


@pytest.mark.parametrize(
    "field,value",
    [("slurm_partitions", []), ("slurm_partitions", "debug"), ("slurm_partitions", ["other"]), ("slurm_partitions", [1]), ("slurm_partitions", [""]), ("accounting_state", "R")],
)
def test_invalid_job_membership_metadata_is_rejected(field, value):
    state = sample_state()
    state["jobs"][0][field] = value
    with pytest.raises(ValueError):
        validate_cluster_state(state)


@pytest.mark.parametrize(
    "field,value",
    [("slurm_job_ids", "42"), ("slurm_job_ids", [1]), ("slurm_job_ids", [""]), ("slurm_unmapped_cpus", -1), ("slurm_unmapped_cpus", True), ("slurm_unmapped_cpus", "1")],
)
def test_invalid_node_membership_metadata_is_rejected(field, value):
    state = sample_state()
    state["nodes"][0][field] = value
    with pytest.raises(ValueError):
        validate_cluster_state(state)


def test_mixed_accounting_metadata_is_rejected():
    state = sample_state()
    state["jobs"].append(dict(state["jobs"][0], id="43", accounting_state="running"))
    with pytest.raises(ValueError, match="all jobs or none"):
        validate_cluster_state(state)


def test_snapshot_owns_lossless_state_independently_of_input_and_rendering_views(tmp_path):
    import copy

    state = sample_state()
    state["jobs"][0]["slurm_tres_alloc"] = "cpu=2,gres/gpu=1"
    state["queues"][0]["site_description"] = "retained metadata"
    state["slurm_diagnostics"] = {"jobs_with_missing_nodes": 1}
    expected = copy.deepcopy(state)
    snapshot = Snapshot.from_cluster_state(state)
    state["jobs"][0]["user"] = "changed input"
    snapshot.worker_nodes[0]["qname"].append("render-only queue")
    snapshot.jobs_dict.clear()
    snapshot.queues_dict.clear()
    exported = snapshot.to_cluster_state()
    assert exported == expected
    exported["nodes"][0]["qname"].append("changed export")
    assert snapshot.to_cluster_state() == expected
    path = tmp_path / "state.json"
    snapshot.save(str(path))
    assert json.loads(path.read_text()) == expected


@pytest.mark.parametrize("np, valid", [(65536, True), ("65536", True), (65537, False), ("100000000", False)])
def test_node_core_counts_are_bounded_for_every_backend_and_replay(np, valid):
    state = sample_state()
    state["nodes"][0]["np"] = np
    if valid:
        validate_cluster_state(state)
    else:
        with pytest.raises(ValueError, match="must not exceed 65536 cores"):
            validate_cluster_state(state)


@pytest.mark.parametrize(
    "cores, valid",
    [
        ({0: "42", 1: "42"}, True),
        ({"0": "42", "1": "42"}, True),
        ({2: "42"}, False),
        ({-1: "42"}, False),
        ({"2": "42"}, False),
        ({0: "42", "0": "42"}, False),
        ({"01": "42"}, False),
        ({"\u00b2": "42"}, False),
        ({"x": "42"}, False),
    ],
    ids=["ints", "texts", "beyond-np", "negative", "text-beyond-np", "int-and-text-twice", "leading-zero", "superscript-digit", "not-a-number"],
)
def test_node_cores_must_be_within_np_and_listed_once(cores, valid):
    state = sample_state()
    state["nodes"][0]["core_job_map"] = cores
    if valid:
        validate_cluster_state(state)
    else:
        with pytest.raises(SchedulerInputError, match="node node001 lists core .*, outside its 2 cores or repeated"):
            validate_cluster_state(state)


def observation(**source):
    state = sample_state()
    state["schema_version"] = 2
    state["source"] = dict({"backend": "slurm", "cluster_id": "cluster-a"}, **source)
    state["jobs"][0].update(qid="slurm:cluster-a:42", kind="job")
    state["nodes"][0]["qid"] = "slurm:cluster-a:node001"
    state["queues"][0]["qid"] = "slurm:cluster-a:" + state["queues"][0]["name"]
    return state


def test_a_core_count_in_text_becomes_a_number():
    """As some schedulers give it, and as exports from before 0.9.20261226 hold it."""
    state = sample_state()
    state["nodes"][0]["np"] = "2"
    assert validate_cluster_state(state) == sample_state()


def test_schema_1_states_stay_valid_and_cannot_carry_schema_2_fields():
    assert validate_cluster_state(sample_state()) == sample_state()
    assert validate_cluster_state(dict(sample_state(), schema_version=1))["schema_version"] == 1
    for key, value in (("qid", "slurm:cluster-a:42"), ("kind", "job")):
        state = sample_state()
        state["jobs"][0][key] = value
        with pytest.raises(ValueError, match="schema_version 2"):
            validate_cluster_state(state)
    with pytest.raises(ValueError, match="source requires schema_version 2"):
        validate_cluster_state(dict(sample_state(), source={"backend": "slurm", "cluster_id": "a"}))


@pytest.mark.parametrize("version", [0, 3, "2", True, None])
def test_unknown_schema_versions_are_rejected(version):
    with pytest.raises(ValueError, match="schema_version"):
        validate_cluster_state(dict(observation(), schema_version=version))


@pytest.mark.parametrize(
    "change",
    [
        lambda state: state.pop("source"),
        lambda state: state["source"].update(cluster_id=""),
        lambda state: state["source"].update(cluster_id="a:b"),  # ":" would make qid namespaces ambiguous
        lambda state: state["source"].update(region="eu"),
        lambda state: state["jobs"][0].update(qid="slurm:cluster-b:42"),  # another cluster's namespace
        lambda state: state["jobs"][0].update(qid="slurm:cluster-a:"),
        lambda state: state["jobs"][0].update(qid=42),
        lambda state: state["nodes"][0].update(qid="slurm:cluster-a:42"),  # not the node's domainname
        lambda state: state["jobs"][0].update(qid="slurm:cluster-a:43"),  # not the job's id
        lambda state: state["jobs"][0].update(qid="slurm:cluster-a:42:x"),
        lambda state: state["jobs"][0].update(qid="SLURM:cluster-a:42"),  # another backend's namespace
        lambda state: state["jobs"].append(dict(state["jobs"][0])),  # a duplicate job qid
        lambda state: state["queues"][0].update(qid="slurm:cluster-a:other"),  # not the queue's name
        lambda state: state["queues"].append(dict(state["queues"][0])),  # a duplicate queue qid
        lambda state: state["jobs"][0].update(kind="container"),
        lambda state: state["nodes"][0].update(kind="vm"),
    ],
)
def test_schema_2_envelope_and_identities_are_unambiguous(change):
    state = observation()
    change(state)
    with pytest.raises((TypeError, ValueError)):
        validate_cluster_state(state)


@pytest.mark.parametrize("version", [1, 2, 3])
def test_top_level_is_closed_so_unknown_collections_are_rejected_not_dropped(version):
    # Issue #593: a new collection needs a new schema version; until then an unknown key is an error, by name.
    state = sample_state() if version == 1 else observation()
    if version == 3:
        state.update(schema_version=3, schema_revision="beta1")
    state["allocations"] = []
    with pytest.raises(ValueError, match="unknown in schema_version %d: allocations" % version):
        validate_cluster_state(state)


def test_qids_are_unique_per_relation_so_a_job_and_node_may_share_a_native_id():
    state = observation()
    state["nodes"][0].update(domainname="42", qid="slurm:cluster-a:42")
    assert validate_cluster_state(state) is state


def test_schema_2_metadata_survives_snapshot_json_round_trip(tmp_path):
    state = observation()
    assert validate_cluster_state(state) is state
    snapshot = Snapshot.from_cluster_state(state)
    assert snapshot.to_cluster_state() == state
    path = tmp_path / "state.json"
    snapshot.save(str(path))
    assert Snapshot.from_cluster_state(json.loads(path.read_text())).to_cluster_state() == state
    assert len(snapshot) == 5 and snapshot.worker_nodes[0]["qid"] == "slurm:cluster-a:node001"


@pytest.mark.parametrize("parent", [None, 42, "slurm:other:parent", "slurm:cluster-a:", "slurm:cluster-a:42"])
def test_beta1_rejects_invalid_workload_parents(parent):
    state = observation()
    state.update(schema_version=3, schema_revision="beta1")
    state["jobs"][0]["parent_qid"] = parent
    with pytest.raises(ValueError):
        validate_cluster_state(state)


def test_beta1_rejects_cycles_missing_child_identity_and_nonworkload_parents():
    state = observation()
    state.update(schema_version=3, schema_revision="beta1")
    child = state["jobs"][0]
    child["parent_qid"] = "slurm:cluster-a:parent"
    state["jobs"].append(dict(child, id="parent", qid=child["parent_qid"], parent_qid=child["qid"]))
    with pytest.raises(ValueError, match="cycle"):
        validate_cluster_state(state)
    state["jobs"].pop()
    child.pop("qid")
    with pytest.raises(ValueError, match="workload qid"):
        validate_cluster_state(state)
    child.pop("parent_qid")
    state["nodes"][0]["parent_qid"] = "slurm:cluster-a:parent"
    with pytest.raises(ValueError, match="workload"):
        validate_cluster_state(state)


@pytest.mark.parametrize("version,revision", [(1, None), (2, None), (3, None), (3, "beta2")])
def test_beta1_parent_requires_explicit_version_and_revision(version, revision):
    state = sample_state() if version == 1 else observation()
    state["schema_version"] = version
    if version == 3:
        state["schema_revision"] = revision
    state["jobs"][0]["parent_qid"] = "slurm:cluster-a:parent"
    with pytest.raises(ValueError):
        validate_cluster_state(state)


@pytest.mark.parametrize("case", json.loads((Path(__file__).parent / "schema_cases.json").read_text()), ids=lambda case: case["name"])
def test_shared_schema_corpus(case):
    if case["semantic"]:
        assert validate_cluster_state(case["state"]) == case["state"]
    else:
        with pytest.raises((ValueError, TypeError, KeyError)):
            validate_cluster_state(case["state"])
