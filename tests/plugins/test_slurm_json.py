## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py.core_api import BackendOptions
from qtop_py.core_cluster_state import validate_cluster_state
from qtop_py.core_errors import SchedulerInputError
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins.slurm import SlurmBatchSystem
from qtop_py.plugins.slurm_json import SUPPORTED_PARSERS, SlurmJSONBatchSystem, UnsupportedSlurmJSON

SAMPLES = Path(__file__).parent / "slurm_json_samples"
REAL_2611 = SAMPLES / "v0.0.46_slurm_26_11_special"  # captured from Slurm 26.11.0, see README


@pytest.fixture(params=SUPPORTED_PARSERS, ids=SUPPORTED_PARSERS)
def json_files(request, tmp_path):
    family = request.param if (SAMPLES / request.param).is_dir() else "v0.0.43"
    paths = {}
    for key in ("jobs", "nodes", "partitions"):
        data = json.loads((SAMPLES / family / ("slurm_" + key + ".json")).read_text())
        data["meta"]["plugin"]["data_parser"] = "data_parser/" + request.param
        path = tmp_path / ("slurm_" + key + ".json")
        path.write_text(json.dumps(data))
        paths[key + "_json"] = str(path)
    return paths


def backend(paths, anonymize=False):
    return SlurmJSONBatchSystem(paths, {}, SimpleNamespace(ANONYMIZE=anonymize, SOURCEDIR=True))


def mutate(paths, key, change):
    path = Path(paths[key + "_json"])
    data = json.loads(path.read_text())
    change(data)
    path.write_text(json.dumps(data))


def test_versions_preserve_inventory_identities_allocations_and_gpu(json_files, tmp_path):
    system = backend(json_files)
    state = validate_cluster_state(system.get_cluster_state(system.options))
    jobs = {job["id"]: job for job in state["jobs"]}
    assert set(jobs) == {"80+1", "80+0", "42_7"}
    assert jobs["42_7"]["user"] == "bob"
    assert jobs["42_7"]["slurm_partitions"] == ["debug", "batch"]
    assert jobs["80+1"]["slurm_het_job_offset"] == "1"
    queues = {row["name"]: row for row in state["queues"]}
    assert queues["batch"]["running"] == 1 and queues["batch"]["queued"] == 1
    assert queues["batch"]["state"] == "DRAIN"
    assert queues["empty"]["state"] == "INACTIVE" and queues["empty"]["running"] == 0
    nodes = {row["domainname"]: row for row in state["nodes"]}
    assert len(nodes) == 3 and nodes["node03"]["state"] == "d"
    assert nodes["node03"]["qname"] == []
    assert nodes["node01"]["np"] == 8
    assert nodes["node01"]["qname"] == ["batch", "debug"]  # a node's partitions in name order, as -b slurm
    assert nodes["node01"]["core_job_map"] == {4: "80+1", 5: "80+1", 0: "80+0", 1: "80+0"}
    assert nodes["node02"]["core_job_map"] == {index: "80+1" for index in range(4)}
    assert nodes["node01"]["cpu_allocation_source"] == nodes["node02"]["cpu_allocation_source"] == "scheduler"
    resource = nodes["node02"]["gpu_bindings"][0]
    assert resource == {"job_id": "80+1", "type": "a100_1g.5gb", "count": 1, "device_indices": [1], "mig_profile": "1g.5gb", "parent_gpu_uuid": None}
    assert nodes["node01"]["gpu_configured"][0]["type"] == "a100"
    assert nodes["node01"]["gpu_used"][0]["device_indices"] == [3]
    legacy = tmp_path / "scontrol.txt"
    legacy.write_text("JobId=80+1\n Nodes=node01 CPU_IDs=4-5\n Nodes=node02 CPU_IDs=0-3\nJobId=80+0\n Nodes=node01 CPU_IDs=0-1\n")
    old = SlurmBatchSystem({"scontrol_file": str(legacy)}, {}, system.options)._read_cpu_allocations()
    assert old == {job: {host: tuple(values[0]) for host, values in hosts.items()} for job, hosts in system._allocations.items()}


def test_grouped_pending_arrays_use_existing_bounded_expansion(json_files):
    def change(data):
        job = data["jobs"][1]
        job["array_task_id"] = {"set": False, "number": 0, "infinite": False}
        job["array_task_string"] = "1-5:2%2"

    mutate(json_files, "jobs", change)
    state = backend(json_files).get_cluster_state(BackendOptions())
    assert [job["id"] for job in state["jobs"]] == ["80+1", "42_1", "42_3", "42_5", "80+0"]


def test_node_fields_added_after_review_are_ignored(json_files):
    """Slurm 26.11.0 added the node field hres (HRES layers) to v0.0.46 after rc1; qtop does not read it."""
    before = backend(json_files).get_cluster_state(BackendOptions())
    mutate(json_files, "nodes", lambda data: [node.__setitem__("hres", [{"layer": "rack", "name": "r1"}]) for node in data["nodes"]])
    assert backend(json_files).get_cluster_state(BackendOptions()) == before


def test_empty_clusters_have_valid_empty_lists(json_files):
    for kind in ("jobs", "nodes", "partitions"):
        mutate(json_files, kind, lambda data, kind=kind: data.__setitem__(kind, []))
    state = backend(json_files).get_cluster_state(BackendOptions())
    assert state == {"jobs": [], "nodes": [], "queues": []}


@pytest.mark.parametrize("damage", ["version", "errors", "missing-list", "duplicate", "bad-resource", "bad-gpu", "bad-topology", "missing-allocation"])
def test_malformed_or_unsupported_responses_are_not_silently_accepted(json_files, damage):
    def change(data):
        if damage == "version":
            data["meta"]["plugin"]["data_parser"] = "v0.0.999"
        elif damage == "errors":
            data["errors"] = [{"error": "RPC failed"}]
        elif damage == "missing-list":
            del data["jobs"]
        elif damage == "duplicate":
            data["jobs"].append(copy.deepcopy(data["jobs"][0]))
        elif damage == "bad-resource":
            data["jobs"][0]["job_resources"] = []
        elif damage == "bad-gpu":
            data["jobs"][0]["gres_detail"] = ["gpu:a100:2(IDX:3)", ""]
        elif damage == "bad-topology":
            data["jobs"][0]["job_resources"] = {"nodes": {"allocation": []}, "allocated_nodes": []}
        else:
            data["jobs"][0]["job_resources"] = {}

    mutate(json_files, "jobs", change)
    with pytest.raises(ValueError):
        backend(json_files)


def test_empty_output_is_capability_failure_but_empty_json_cluster_is_not(json_files):
    Path(json_files["jobs_json"]).write_text("")
    with pytest.raises(UnsupportedSlurmJSON, match="slurm-json-squeue"):
        backend(json_files)


def test_anonymization_preserves_references_without_names_or_gpu_types(json_files):
    system = backend(json_files)
    original = system.get_cluster_state(system.options)
    masked, _ = anonymize_state(original)
    validate_cluster_state(masked)
    assert not any(value in json.dumps(masked) for value in ("alice", "bob", "node01", "a100", '"debug"'))
    assert original["jobs"][0]["user"] == "alice"


@pytest.mark.parametrize("all_partitions", [False, True], ids=["visible", "all"])
@pytest.mark.parametrize("squeue", [False, True], ids=["scontrol", "squeue"])
def test_live_commands_respect_all_and_jobs_override(all_partitions, squeue):
    options = SimpleNamespace(ALL_PARTITIONS=all_partitions, SLURM_JSON_SQUEUE=squeue, SOURCEDIR=None)
    for key in ("partitions_json", "nodes_json", "jobs_json"):
        command = SlurmJSONBatchSystem.collection_command(key, "scontrol --json show " + key[:-5], options)
        assert (" --all" in command) is all_partitions
        assert command.startswith("squeue --json --states=all") is (squeue and key == "jobs_json")
    options.SOURCEDIR = "/saved"
    assert " --all" not in SlurmJSONBatchSystem.collection_command("nodes_json", "scontrol --json show nodes", options)


@pytest.mark.parametrize("value,expected", [(0, 0), (65534, 65534), (65535, 65535), ({"set": True, "number": 3, "infinite": False}, 3)])
def test_json_integers_preserve_real_ids(value, expected):
    from qtop_py.plugins.slurm_json import integer

    assert integer(value) == expected


@pytest.mark.parametrize("value", [None, -1, True, 1.5, "2", {"set": False, "number": 3}, {"set": True, "infinite": True, "number": 3}])
def test_invalid_or_unset_required_json_integers_fail(value):
    from qtop_py.plugins.slurm_json import integer

    with pytest.raises(ValueError):
        integer(value)


@pytest.mark.parametrize("payload", ["[]", '{"meta":null}', '{"meta":{"plugin":{}}}', '{"jobs":[],"jobs":[{}]}', '{"meta":{"plugin":{"data_parser":"v0.0.43"}},"jobs":{}}'])
def test_response_structure_and_duplicate_fields_fail_closed(tmp_path, payload):
    from qtop_py.plugins.slurm_json import read_response

    path = tmp_path / "payload.json"
    path.write_text(payload)
    with pytest.raises(ValueError):
        read_response(str(path), "jobs")


@pytest.mark.parametrize("field,value", [("cpus", True), ("cpus", 65537), ("partitions", [""]), ("state", []), ("gres", 1), ("gres", "gpu:a100:2(IDX:0)")])
def test_node_inventory_errors_are_rejected(json_files, field, value):
    mutate(json_files, "nodes", lambda data: data["nodes"][0].__setitem__(field, value))
    with pytest.raises(ValueError):
        backend(json_files)


@pytest.mark.parametrize("field,value", [("cpus", -1), ("partition", None), ("nodes", "node["), ("user_name", None), ("tres_per_node", []), ("array_job_id", 5)])
def test_job_fields_cannot_drop_allocations(json_files, field, value):
    mutate(json_files, "jobs", lambda data: data["jobs"][0].__setitem__(field, value))
    with pytest.raises(ValueError):
        backend(json_files)


def damage_allocation(data, damage):
    resource = data["jobs"][0]["job_resources"]
    old = "allocated_nodes" in resource
    allocations = resource["allocated_nodes"] if old else resource["nodes"]["allocation"]
    if damage == "wrong-total":
        if old:
            resource["allocated_cores"] = 10
        else:
            resource["cpus"] = 10
    elif damage == "incomplete-nodes":
        allocations.pop()
    elif damage == "unknown-core-state":
        if old:
            allocations[0]["sockets"]["1"]["cores"]["0"] = "invented"
        else:
            allocations[0]["sockets"][0]["cores"][0]["status"] = ["INVENTED"]
    elif damage == "duplicate-cores":
        if old:
            allocations.append(allocations[0])
        else:
            socket = next(socket for socket in allocations[0]["sockets"] if any("ALLOCATED" in core["status"] for core in socket["cores"]))
            socket["cores"].append(next(core for core in socket["cores"] if "ALLOCATED" in core["status"]))
    elif old:
        allocations[0]["sockets"] = {"99": {"cores": {"0": "allocated"}}}
    else:
        next(socket for socket in allocations[0]["sockets"] if any("ALLOCATED" in core["status"] for core in socket["cores"]))["index"] = 99


@pytest.mark.parametrize(
    "damage", ["duplicate-node", "missing-node", "schema-mismatch", "bad-topology", "unknown-core-state", "duplicate-cores", "outside-topology", "wrong-total", "incomplete-nodes"]
)
def test_allocation_inconsistencies_reject_the_whole_collection(json_files, damage):
    if damage == "duplicate-node":
        mutate(json_files, "nodes", lambda data: data["nodes"].append(data["nodes"][0]))
    elif damage == "missing-node":
        mutate(json_files, "nodes", lambda data: data["nodes"].pop(0))
    elif damage == "schema-mismatch":
        mutate(json_files, "jobs", lambda data: data["meta"]["plugin"].__setitem__("data_parser", "v0.0.41" if data["meta"]["plugin"]["data_parser"].endswith("40") else "v0.0.40"))
    elif damage == "bad-topology":
        mutate(json_files, "nodes", lambda data: data["nodes"][0].__setitem__("threads", 1000000000))
    else:
        mutate(json_files, "jobs", lambda data: damage_allocation(data, damage))
    with pytest.raises(ValueError):
        backend(json_files)


def test_partial_smt_is_never_labelled_exact(json_files):
    def change(data):
        job = data["jobs"][0]
        job["nodes"], job["cpus"], job["gres_detail"] = "node01", 1, []
        resource = job["job_resources"]
        if "allocated_nodes" in resource:
            resource["allocated_nodes"] = resource["allocated_nodes"][:1]
            resource["allocated_cores"] = 1
        else:
            resource["nodes"]["allocation"] = resource["nodes"]["allocation"][:1]
            resource["nodes"]["allocation"][0]["cpus"]["count"] = resource["cpus"] = 1

    mutate(json_files, "jobs", change)
    system = backend(json_files)
    node = system.get_cluster_state(system.options)["nodes"][0]
    assert node["cpu_allocation_source"] == "estimated"
    assert node["core_job_map"][4] == "80+1"
    assert 5 not in node["core_job_map"]


def test_unavailable_details_are_explicitly_estimated_and_flags_are_retained(json_files):
    def change(data):
        data["jobs"][0]["job_resources"] = None
        data["jobs"][0]["job_state"] = ["RUNNING", "COMPLETING"]

    mutate(json_files, "jobs", change)
    system = backend(json_files)
    state = anonymize_state(system.get_cluster_state(BackendOptions()))[0]  # -A masks after the state is built
    assert state["jobs"][0]["state"] == "RUNNING+COMPLETING"
    assert state["nodes"][0]["cpu_allocation_source"] == "estimated"
    assert "alice" not in str(state)


def test_source_json_is_omitted_instead_of_leaking_unknown_fields(json_files):
    with pytest.raises(ValueError, match="portable"):
        backend(json_files).mask_source_trace("jobs_json", "unreviewed names", None)


def test_null_optional_inventory_does_not_invent_gpu_counts(json_files):
    def change(data):
        data["nodes"][2].update(partitions=None, gres=None, gres_used=None)

    mutate(json_files, "nodes", change)
    system = backend(json_files)
    node = system.get_cluster_state(system.options)["nodes"][2]
    assert node["qname"] == []
    assert "gpu_configured" not in node and "gpu_used" not in node


def test_nonintegral_core_indices_cannot_be_truncated(json_files):
    def change(data):
        resource = data["jobs"][0]["job_resources"]
        if "allocated_nodes" in resource:
            resource["allocated_nodes"][0]["sockets"]["1"]["cores"] = {"0.5": "allocated"}
        else:
            next(core for socket in resource["nodes"]["allocation"][0]["sockets"] for core in socket["cores"] if "ALLOCATED" in core["status"])["index"] = 0.5

    mutate(json_files, "jobs", change)
    with pytest.raises(ValueError):
        backend(json_files)


@pytest.mark.parametrize(
    "state,expected",
    [
        ("RUNNING+COMPLETING", "CG"),
        ("PENDING+CONFIGURING", "CF"),
        ("RUNNING+STAGE_OUT+COMPLETING", "CG"),
        ("RUNNING+LAUNCH_FAILED", "R"),
        ("SUSPENDED", "S"),
        ("FUTURE_STATE", "FUTURE_STATE"),
    ],
)
def test_slurm_state_flag_precedence_matches_legacy_display(state, expected):
    assert SlurmJSONBatchSystem.display_job_state(state) == expected


def test_squeue_override_keeps_a_configured_parser_version():
    options = SimpleNamespace(SLURM_JSON_SQUEUE=True, ALL_PARTITIONS=True, SOURCEDIR=None)
    assert SlurmJSONBatchSystem.collection_command("jobs_json", "scontrol --json=v0.0.43 show jobs", options) == "squeue --json=v0.0.43 --states=all --all"


def test_nonresponding_nodes_are_not_displayed_as_healthy(json_files):
    mutate(json_files, "nodes", lambda data: data["nodes"][2].__setitem__("state", ["IDLE", "NOT_RESPONDING"]))
    system = backend(json_files)
    assert system.get_cluster_state(system.options)["nodes"][2]["state"] == "?"  # cannot vouch for it; never counted up


def test_exact_cpu_assignments_take_priority_over_estimates(json_files):
    mutate(json_files, "jobs", lambda data: data["jobs"][0].__setitem__("job_resources", None))
    system = backend(json_files)
    node = system.get_cluster_state(system.options)["nodes"][0]
    assert node["core_job_map"][0] == node["core_job_map"][1] == "80+0"
    assert node["cpu_allocation_source"] == "estimated"
    assert sum(value == "80+1" for value in node["core_job_map"].values()) == 3


def test_missing_node_cannot_lose_a_reported_gpu_binding(json_files):
    mutate(json_files, "jobs", lambda data: data["jobs"][0].__setitem__("job_resources", None))
    mutate(json_files, "nodes", lambda data: data["nodes"].pop(0))
    with pytest.raises(ValueError, match="missing node"):
        backend(json_files)


@pytest.mark.parametrize("estimated", (False, True), ids=("overlapping-exact", "estimated-overcapacity"))
def test_unrepresentable_cpu_allocations_cannot_be_silently_dropped(json_files, estimated):
    def change(data):
        job = copy.deepcopy(data["jobs"][0])
        job.update(job_id=90, het_job_id=0)
        if estimated:
            job.update(job_resources=None, cpus=200)
        data["jobs"].append(job)

    mutate(json_files, "jobs", change)
    system = backend(json_files)
    with pytest.raises(ValueError, match="overlap or exceed"):
        system.get_cluster_state(system.options)


@pytest.mark.parametrize("version", ["v0.0.44", "v0.0.45", "v0.0.46"])
def test_version_specific_fixtures_preserve_replay_and_allocation_flags(version, tmp_path):
    from qtop_py.snapshot import Snapshot

    files = {key + "_json": str(SAMPLES / version / ("slurm_" + key + ".json")) for key in ("jobs", "nodes", "partitions")}
    system = backend(files)
    for job in system._jobs:
        assert job["JobId"] in {"80+0", "80+1", "42_7"}
    original = system.get_cluster_state(system.options)
    reference = backend({key + "_json": str(SAMPLES / "v0.0.43" / ("slurm_" + key + ".json")) for key in ("jobs", "nodes", "partitions")})
    assert original == reference.get_cluster_state(reference.options)
    path = tmp_path / "state.json"
    Snapshot.from_cluster_state(original).save(str(path))
    restored = Snapshot.from_cluster_state(json.loads(path.read_text()))
    assert json.loads(json.dumps(restored.to_cluster_state())) == json.loads(json.dumps(original))
    masked, _ = anonymize_state(original)
    assert Snapshot.from_cluster_state(masked).total_queued_jobs == restored.total_queued_jobs == 1


def xjson(paths, key, field, token):
    """Add field: token (raw JSON text, e.g. 1.5e+00 or -NaN) to every key record, as serializer/xjson writes it."""
    path = Path(paths[key + "_json"])
    data = json.loads(path.read_text())
    for row in data[key]:
        row[field] = "@TOKEN@"
    path.write_text(json.dumps(data).replace('"@TOKEN@"', token))


def test_serializer_xjson_default_output_reads_like_serializer_json(json_files, caplog):
    """Slurm 26.11 serializer/xjson: exponent floats, null for non-finite numbers and U+FFFD in strings."""
    expected = backend(json_files).get_cluster_state(BackendOptions())
    xjson(json_files, "nodes", "cpu_load", "1.5e+00")
    xjson(json_files, "nodes", "temperature", "null")
    xjson(json_files, "nodes", "reason", '"bad \\ufffd byte"')
    xjson(json_files, "jobs", "billable_tres", '{"set": true, "infinite": false, "number": 4.0e+00}')
    state = backend(json_files).get_cluster_state(BackendOptions())
    reasons = {node.pop("reason") for node in state["nodes"]}
    assert reasons == {"bad \ufffd byte"}
    assert state == expected
    assert "not strict" not in caplog.text


NON_STRICT = {"nan": "NaN", "minus-nan": "-NaN", "infinity": "Infinity", "minus-infinity": "-Infinity", "hex-escape": '"\\x41\\u0042"'}


@pytest.mark.parametrize("token", NON_STRICT.values(), ids=NON_STRICT.keys())
def test_complex_and_json6_tokens_warn_by_default_and_stop_with_strict(json_files, caplog, token):
    expected = backend(json_files).get_cluster_state(BackendOptions())
    xjson(json_files, "nodes", "power", token)
    assert backend(json_files).get_cluster_state(BackendOptions()) == expected
    assert "Slurm JSON is not strict RFC 8259 JSON" in caplog.text and "slurm_nodes.json" in caplog.text
    with pytest.raises(ValueError, match=r"not strict RFC 8259 JSON \(serializer/xjson SerializerParameters=complex or json6\?\).*--strict"):
        SlurmJSONBatchSystem(json_files, {}, SimpleNamespace(ANONYMIZE=False, SOURCEDIR=True, STRICT=True))


def test_non_strict_json_warns_once_per_run_not_every_collection(json_files, caplog):
    xjson(json_files, "nodes", "power", "-NaN")
    xjson(json_files, "jobs", "power", "NaN")
    for _collection in range(3):
        backend(json_files)
    warnings = [record.getMessage() for record in caplog.records if "not strict RFC 8259" in record.getMessage()]
    assert len(warnings) == 2 and "found -NaN or \\x escapes" in warnings[0] and "found NaN" in warnings[1]


def test_non_finite_numbers_read_as_unset_where_an_integer_has_a_default(tmp_path):
    from qtop_py.plugins.slurm_json import integer, read_response

    path = tmp_path / "jobs.json"
    path.write_text('{"meta":{"plugin":{"data_parser":"v0.0.43"}},"jobs":[{"array_task_id":-NaN,"cpus":Infinity,"het_job_id":null}]}')
    (row,) = read_response(str(path), "jobs")[1]
    assert row == {"array_task_id": None, "cpus": None, "het_job_id": None}
    assert [integer(row[field], 7) for field in row] == [7, 7, 7]


@pytest.mark.parametrize(
    "text,expected",
    [
        ('["\\x41"]', '["\\u0041"]'),
        ('["\\\\x41"]', '["\\\\x41"]'),  # an escaped backslash, then a plain x41
        ('["-NaN", -NaN]', '["-NaN", NaN]'),
        ('{"a": "\\"\\x7f"}', '{"a": "\\"\\u007f"}'),
    ],
    ids=("escape", "escaped-backslash", "string-left-alone", "after-escaped-quote"),
)
def test_lenient_json_rewrites_only_tokens_outside_or_escapes_inside_strings(text, expected):
    from qtop_py.plugins.slurm_json import lenient_json

    assert lenient_json(text) == expected


def test_an_unclosed_string_is_read_once():  # and not again from each quote in it: 32 kB took 2 s
    from qtop_py.plugins.slurm_json import _NON_STRICT_TOKENS

    assert len(_NON_STRICT_TOKENS.findall('{"a": "' + '\\"' * 50 + "\\")) == 2


def test_undecodable_json_is_not_repaired_into_something_else(tmp_path):
    from qtop_py.plugins.slurm_json import read_response

    path = tmp_path / "jobs.json"
    path.write_text('{"meta": ')
    with pytest.raises(ValueError, match="Expecting value"):
        read_response(str(path), "jobs")


def test_whole_core_allocations_above_job_resources_cpus_are_the_cores_held(json_files):
    ## Slurm 26.11 under CR_Core on two-thread cores: job_resources.cpus 1, node allocation and job cpus 2
    expected = backend(json_files).get_cluster_state(SimpleNamespace(ANONYMIZE=False, SOURCEDIR=True))["nodes"]
    expected = [dict(node, np=int(node["np"])) for node in expected]

    def change(data):
        resource = next(row for row in data["jobs"] if row["job_id"] == 81)["job_resources"]
        if "cpus" in resource:  # v0.0.40 reports allocated_cpus/allocated_cores instead
            resource["cpus"] -= 1

    mutate(json_files, "jobs", change)
    system = backend(json_files)
    assert validate_cluster_state(system.get_cluster_state(system.options))["nodes"] == expected


def test_a_suspended_job_lends_its_cpus_to_a_running_one(json_files):
    ## both report the same CPUs; Slurm counts only the running job as allocated
    def change(data):
        lent = copy.deepcopy(next(row for row in data["jobs"] if row["job_id"] == 80))
        lent.update(job_id=99, job_state=["SUSPENDED"], het_job_id=None, het_job_offset=None)
        data["jobs"].insert(0, lent)

    mutate(json_files, "jobs", change)
    system = backend(json_files)
    state = validate_cluster_state(system.get_cluster_state(system.options))
    assert {job["id"]: job["state"] for job in state["jobs"]}["99"] == "S"
    node01 = next(node for node in state["nodes"] if node["domainname"] == "node01")
    assert "99" not in node01["core_job_map"].values() and "80+0" in node01["core_job_map"].values()


def real_2611_files(tmp_path):
    paths = {}
    for key in ("jobs", "nodes", "partitions"):
        path = tmp_path / ("slurm_" + key + ".json")
        path.write_text((REAL_2611 / path.name).read_text())
        paths[key + "_json"] = str(path)
    return paths


def test_slurm_26_11_whole_core_allocations_count_the_cores_held(tmp_path):
    ## CR_Core on two-thread cores: job_resources.cpus is 1 for a one-task job, while its node allocation and
    ## top-level cpus are 2 (squeue's NumCPUs). This real response was once rejected: "totals disagree".
    paths = real_2611_files(tmp_path)
    raw = {row["job_id"]: row for row in json.loads(Path(paths["jobs_json"]).read_text())["jobs"]}
    assert raw[18]["job_resources"]["cpus"] == 1 and raw[18]["cpus"]["number"] == 2
    system = backend(paths)
    state = validate_cluster_state(system.get_cluster_state(system.options))
    nodes = {node["domainname"]: node for node in state["nodes"]}
    assert nodes["g01"]["core_job_map"] == {8: "5+1", 9: "5+1", 10: "10", 11: "10", 12: "11", 13: "11"}
    assert nodes["n01"]["core_job_map"] == {index: "1_%d" % (index // 2 + 1) for index in range(8)}


def test_per_node_cpus_matching_neither_job_total_are_still_rejected(tmp_path):
    paths = real_2611_files(tmp_path)

    def change(data):
        for row in data["jobs"]:
            if row["job_id"] == 18:
                row["cpus"]["number"] = 3

    mutate(paths, "jobs", change)
    with pytest.raises(SchedulerInputError, match="totals disagree"):
        backend(paths)


def test_slurm_26_11_running_job_takes_the_cpus_of_a_suspended_one(tmp_path):
    ## both report CPU_IDs 4-5 on n04; this response was once rejected as overlapping allocations
    system = backend(real_2611_files(tmp_path))
    state = validate_cluster_state(system.get_cluster_state(system.options))
    jobs = {job["id"]: job for job in state["jobs"]}
    assert jobs["28"]["state"] == "S" and jobs["16"]["state"] == "R"
    nodes = {node["domainname"]: node for node in state["nodes"]}
    assert nodes["n04"]["core_job_map"] == {0: "5+0", 1: "5+0", 2: "27", 3: "27", 4: "16", 5: "16"}
    assert nodes["x01"]["state"] == "?"


def test_running_jobs_sharing_cpus_are_still_rejected(tmp_path):
    paths = real_2611_files(tmp_path)

    def change(data):
        for row in data["jobs"]:
            if row["job_id"] == 28:
                row["job_state"] = ["RUNNING"]

    mutate(paths, "jobs", change)
    system = backend(paths)
    with pytest.raises(SchedulerInputError, match="overlap"):
        system.get_cluster_state(system.options)


@pytest.mark.parametrize("state, loads", [(["CANCELLED"], True), (["PENDING"], False)])
def test_an_array_record_without_tasks_is_its_plain_job_unless_pending(json_files, state, loads):
    ## Slurm 26.11 keeps a held array cancelled before any task split off: array_job_id set, no task, empty string
    def change(data):
        record = copy.deepcopy(next(row for row in data["jobs"] if row["job_id"] == 90))
        record.update(job_id=44, array_job_id=44, array_task_id=None, array_task_string="", job_state=state)
        data["jobs"].append(record)

    mutate(json_files, "jobs", change)
    if not loads:
        with pytest.raises(SchedulerInputError, match="missing Slurm array task identity"):
            backend(json_files)
        return
    system = backend(json_files)
    jobs = {job["id"]: job for job in validate_cluster_state(system.get_cluster_state(system.options))["jobs"]}
    assert "44" in jobs
