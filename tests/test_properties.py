## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Bounded, shrinkable checks for qtop's data and parser contracts."""

import calendar
import copy
import os
import sys
import tarfile
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

# Modern tools are optional on the legacy runtime lanes, mandatory on 3.12+.
if sys.version_info < (3, 12):
    pytest.skip("property tests run in the modern tooling lane", allow_module_level=True)

from hypothesis import given, settings
from hypothesis import strategies as st

from qtop_py import core_sample as sample
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_cluster_state import build_cluster_state, cluster_state_totals, validate_cluster_state
from qtop_py.plugins.pbs import PBSBatchSystem, PBSStatExtractor
from qtop_py.plugins.slurm import SlurmBatchSystem
from qtop_py.snapshot import Snapshot
from qtop_py.ui.viewport import Viewport

settings.register_profile("ci", max_examples=100, derandomize=True, deadline=None)
settings.register_profile("nightly", max_examples=1000, deadline=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "ci"))

NAMES = st.from_regex(r"[a-z][a-z0-9]{0,8}", fullmatch=True)


@st.composite
def cluster_states(draw):
    users = draw(st.lists(NAMES, min_size=1, max_size=4, unique=True))
    queues = draw(st.lists(NAMES, min_size=1, max_size=3, unique=True))
    ids = [str(number) for number in draw(st.lists(st.integers(1, 9999), max_size=8, unique=True))]
    jobs = [{"id": job, "user": draw(st.sampled_from(users)), "queue": draw(st.sampled_from(queues)), "state": draw(st.sampled_from(("R", "Q", "F")))} for job in ids]
    nodes = []
    for index in range(draw(st.integers(0, 5))):
        cores = draw(st.integers(1, 8))
        assignments = draw(st.dictionaries(st.integers(0, cores - 1).map(str), st.sampled_from(ids))) if ids else {}
        nodes.append(
            {
                "domainname": "node%s" % index,
                "state": "-",
                "np": str(cores),
                "qname": draw(st.lists(st.one_of(st.none(), st.sampled_from(queues)), max_size=3)),
                "core_job_map": assignments,
            }
        )
    state = {
        "jobs": jobs,
        "nodes": nodes,
        "queues": [
            {
                "name": queue,
                "limit": "0",
                "state": "E",
                "running": sum(job["queue"] == queue and job["state"] == "R" for job in jobs),
                "queued": sum(job["queue"] == queue and job["state"] == "Q" for job in jobs),
            }
            for queue in queues
        ],
    }

    version = draw(st.sampled_from((1, 2, 3)))
    if version >= 2:
        cluster_id = draw(NAMES)
        state.update(schema_version=version, source={"backend": "slurm", "cluster_id": cluster_id})
        prefix = "slurm:%s:" % cluster_id
        for collection, native in (("jobs", "id"), ("nodes", "domainname"), ("queues", "name")):
            for record in state[collection]:
                record["qid"] = prefix + record[native]
        if version == 3:
            state["schema_revision"] = "beta1"
            for index in range(1, len(jobs)):
                if draw(st.booleans()):
                    jobs[index]["parent_qid"] = jobs[draw(st.integers(0, index - 1))]["qid"]
    return state


@given(cluster_states())
def test_snapshot_round_trip_preserves_cluster_state(state):
    assert validate_cluster_state(state) is state
    assert Snapshot.from_cluster_state(state).to_cluster_state() == state
    assert cluster_state_totals(state) == {
        "running_jobs": sum(job["state"] == "R" for job in state["jobs"]),
        "queued_jobs": sum(job["state"] == "Q" for job in state["jobs"]),
    }


@given(cluster_states())
def test_anonymization_preserves_identity_and_core_links(state):
    state = validate_cluster_state(state)  # core counts in text become numbers
    original = copy.deepcopy(state)
    masked, mappings = sample.anonymize_state(state)
    assert state == original
    for mapping in mappings.values():
        assert len(set(mapping.values())) == len(mapping)
    for before, after in zip(state["jobs"], masked["jobs"]):
        assert after["id"] == mappings["job"][before["id"]]
        assert after["user"] == mappings["user"][before["user"]]
        assert after["queue"] == mappings["queue"][before["queue"]]
        assert after["state"] == before["state"]
    for before, after in zip(state["nodes"], masked["nodes"]):
        assert after["np"] == before["np"]
        assert after["core_job_map"] == {core: mappings["job"][job] for core, job in before["core_job_map"].items()}
    assert cluster_state_totals(masked) == cluster_state_totals(state)
    assert sample.anonymize_state(state)[0] == masked


@given(cluster_states())
def test_portable_snapshot_round_trip(state):
    masked, _mappings = sample.anonymize_state(state)
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory) / "sample.tar")
        with tarfile.open(path, "w") as archive:
            sample.save_snapshot(archive, masked, {"extract_info": None}, SimpleNamespace(ANONYMIZE=True, COLOR="OFF"), "slurm", "test", [])
        loaded = sample.load_snapshot(path)
        assert loaded["state"] == masked
        assert abs(time.time() - calendar.timegm(time.strptime(loaded["captured_at_utc"], "%Y-%m-%dT%H:%M:%SZ"))) < 60


@given(st.integers(0, 90), st.integers(0, 8), st.integers(1, 3))
def test_slurm_ranges_preserve_padding_cartesian_order_and_deduplicate(start, length, racks):
    end = start + length
    hosts = SlurmBatchSystem.expand_nodelist("rack[1-%s]n[%02d-%02d],rack1n%02d" % (racks, start, end, start))
    assert hosts == ["rack%sn%02d" % (rack, node) for rack in range(1, racks + 1) for node in range(start, end + 1)]


@given(st.integers(0, 999))
def test_slurm_rejects_reversed_and_incomplete_ranges(start):
    assert SlurmBatchSystem.expand_nodelist("node[%s-%s]" % (start + 1, start)) == []
    assert SlurmBatchSystem.expand_nodelist("node[%s" % start) == []


@given(st.integers(0, 100), st.integers(0, 10), st.integers(1, 9999))
def test_pbs_core_ranges_are_inclusive(start, length, job):
    expected = [(str(core), str(job)) for core in range(start, start + length + 1)]
    assert list(PBSBatchSystem.get_corejob_from_range("%s-%s" % (start, start + length), str(job))) == expected


@given(
    st.integers(0, 200),
    st.integers(0, 200),
    st.integers(1, 50),
    st.integers(1, 50),
    st.lists(
        st.sampled_from(("scroll_up", "scroll_down", "scroll_left", "scroll_right", "scroll_top", "scroll_bottom", "scroll_far_left", "scroll_far_right", "reset_display")),
        max_size=50,
    ),
)
def test_viewport_movements_remain_within_bounds(height, width, rows, columns, movements):
    view = Viewport()
    view.max_height, view.max_width = height, width
    view.set_term_size(rows, columns)
    for movement in movements:
        getattr(view, movement)()
        assert 0 <= view.v_start <= max(height - max(rows - 1, 1), 0)  # a page is one row short: notices use the last (#121)
        assert 0 <= view.h_start <= max(width - columns, 0)


YAML_VALUES = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(), st.text(max_size=10)),
    lambda children: st.one_of(st.lists(children, max_size=4), st.dictionaries(st.sampled_from(("-", "state", "items", "count")), children, max_size=4)),
    max_leaves=20,
)


@given(st.dictionaries(st.sampled_from(("items", "state", "count")), YAML_VALUES, max_size=3))
def test_yaml_normalization_is_idempotent_and_does_not_mutate_input(value):
    original = copy.deepcopy(value)
    normalized = yaml_parser.convert_dash_key_in_dict(value)
    assert value == original
    assert yaml_parser.convert_dash_key_in_dict(normalized) == normalized


def test_yaml_normalization_preserves_siblings_and_literal_state_dash():
    value = {"count": 3, "items": {"-": [{"nested": {"-": ["value"]}}]}, "mixed": {"-": ["value"], "description": "keep"}, "state": {"-": ["Q", "R"]}}
    result = yaml_parser.convert_dash_key_in_dict(value)
    assert result["items"] == [{"nested": ["value"]}]
    assert result["mixed"] == value["mixed"]
    assert result["state"] == value["state"]


@given(cluster_states(), st.sampled_from(("jobs", "nodes", "queues")))
def test_imported_state_rejects_non_record_collections(state, key):
    state[key] = [None]
    with pytest.raises(TypeError):
        validate_cluster_state(state)


@pytest.mark.parametrize("field, invalid", (("np", -1), ("np", True), ("qname", "queue"), ("core_job_map", {"0": None})))
def test_imported_state_rejects_invalid_node_fields(field, invalid):
    state = {"jobs": [], "queues": [], "nodes": [{"domainname": "node1", "state": "-", "np": 1, "qname": [], "core_job_map": {}}]}
    state["nodes"][0][field] = invalid
    with pytest.raises((TypeError, ValueError)):
        validate_cluster_state(state)


def test_build_rejects_misaligned_job_columns():
    with pytest.raises(ValueError, match="equal lengths"):
        build_cluster_state(["42"], [], ["R"], ["debug"], [], [])


@pytest.mark.parametrize("change", ("scheduler", "state", "options"))
def test_snapshot_import_rejects_malformed_nested_metadata(tmp_path, change):
    snapshot = {"format_version": 1, "scheduler": "slurm", "state": {"jobs": [], "nodes": [], "queues": []}, "config": {}, "options": {}}
    snapshot[change] = {"scheduler": 42, "state": {"jobs": [None], "nodes": [], "queues": []}, "options": {"CLASSIC": "yes"}}[change]
    path = str(tmp_path / "bad.tar")
    with tarfile.open(path, "w") as archive:
        sample.add_json(archive, sample.SNAPSHOT_NAME, snapshot)
    with pytest.raises((TypeError, ValueError)):
        sample.load_snapshot(path)


def test_pbs_json_queue_rows_keep_raw_names_for_masking_after_the_state(tmp_path):
    path = tmp_path / "qstat_q.json"
    path.write_text('{"Queue":{"private_queue":{"enabled":true,"state_count":"Transit:0 Queued:2 Held:0 Waiting:0 Running:1 Exiting:0"}}}')
    rows = PBSStatExtractor({}, SimpleNamespace(SOURCEDIR=None)).extract_qstatq(str(path))
    assert rows[0]["queue_name"] == "private_queue"  # -A masks the built state, not the parser
    assert rows[0]["run"] == "1" and rows[0]["queued"] == "2"


class _Text(str):
    """A str subclass, as a plugin might hand over."""


JSON_LEAVES = st.one_of(st.none(), st.booleans(), st.integers(), st.floats(allow_nan=False), st.text(max_size=6), st.text(max_size=3).map(_Text))
JSON_KEYS = st.one_of(st.text(max_size=4), st.integers(-2, 9), st.booleans(), st.text(max_size=3).map(_Text))
JSON_SHAPED = st.recursive(JSON_LEAVES, lambda children: st.lists(children, max_size=4) | st.dictionaries(JSON_KEYS, children, max_size=4), max_leaves=24)


def _containers(value, found):
    if isinstance(value, (dict, list)):
        found.append(value)
        for item in value.values() if isinstance(value, dict) else value:
            _containers(item, found)
    return found


@given(JSON_SHAPED)
def test_raw_and_visible_matches_both_passes_and_owns_every_container(value):
    from qtop_py.core_safety import raw_and_visible, rebuild, visible_data

    raw, safe = raw_and_visible(value)
    assert repr(raw) == repr(rebuild(value)) and repr(safe) == repr(visible_data(value))  # repr: key order and str subclasses
    owned = {id(container) for container in _containers(value, [])}
    raw_ids, safe_ids = ({id(container) for container in _containers(copy_, [])} for copy_ in (raw, safe))
    assert not raw_ids & owned and not safe_ids & owned and not raw_ids & safe_ids


@given(st.dictionaries(JSON_KEYS | st.floats(allow_nan=False) | st.none(), JSON_LEAVES, max_size=6))
def test_core_job_map_fast_path_accepts_exactly_what_isinstance_accepts(cores):
    from qtop_py.core_cluster_state import _core_job_map_types_valid

    assert _core_job_map_types_valid(cores) == all(isinstance(core, (str, int)) and isinstance(job, str) for core, job in cores.items())


@given(st.lists(JSON_LEAVES, max_size=6))
def test_nonempty_texts_fast_path_matches_isinstance_check(values):
    from qtop_py.schedulers.extensions import nonempty_texts

    assert nonempty_texts(values) == all(isinstance(value, str) and value for value in values)


@given(cluster_states())
def test_versioned_identity_links_survive_anonymization(state):
    masked, _ = sample.anonymize_state(state)
    assert validate_cluster_state(masked) is masked
    assert masked.get("schema_version", 1) == state.get("schema_version", 1)
    if "source" not in masked:
        return
    prefix = "slurm:%s:" % masked["source"]["cluster_id"]
    identities = {old["qid"]: new["qid"] for old, new in zip(state["jobs"], masked["jobs"])}
    for collection, native in (("jobs", "id"), ("nodes", "domainname"), ("queues", "name")):
        assert all(record["qid"] == prefix + record[native] for record in masked[collection])
    for before, after in zip(state["jobs"], masked["jobs"]):
        if "parent_qid" in before:
            assert after["parent_qid"] == identities[before["parent_qid"]]
