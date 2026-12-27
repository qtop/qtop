## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Why a Slurm job waits or a node is out of use, and since when."""

import json

import pytest

from qtop_py.core_api import BackendOptions, SchedulerInputError, TraceMasker, collect_state, validate_cluster_state
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins import slurm
from qtop_py.schedulers.details import details

SUBMITTED = 1793700000
SQUEUE = "1|alice|PD|q|1|||||1|N/A|%d|Nodes held | ask bob\n2|alice|PD|q|1|||||2|N/A|2026-11-03T11:00:00|Priority\n3|alice|R|q|1|n1||||3|N/A|%d|None\n" % ((SUBMITTED,) * 2)


def test_slurm_gives_reasons_and_only_unambiguous_times(tmp_path):
    (tmp_path / "squeue.txt").write_text(SQUEUE)
    (tmp_path / "sinfo.txt").write_text("n1|q|drain|1|||up|%d|bad | fan\n" % SUBMITTED)
    state = collect_state(slurm.SlurmBatchSystem, str(tmp_path / "work"), BackendOptions(SOURCEDIR=str(tmp_path)))
    assert [(job.get("submit_time"), job.get("reason")) for job in state["jobs"]] == [(SUBMITTED, "Nodes held | ask bob"), (None, "Priority"), (SUBMITTED, None)]
    assert (state["nodes"][0]["reason"], state["nodes"][0]["reason_time"]) == ("bad | fan", SUBMITTED)
    masked = json.dumps(validate_cluster_state(anonymize_state(state)[0]))
    assert "bob" not in masked and "fan" not in masked and "Priority" in masked and str(SUBMITTED) in masked


def test_slurm_traces_are_masked_without_reasons():
    _, text = slurm.SlurmBatchSystem({}, {}, BackendOptions()).mask_source_trace("squeue_file", SQUEUE, TraceMasker({}))
    assert "bob" not in text and str(SUBMITTED) in text


def test_only_real_times_and_reasons_are_kept():
    assert details("None") == details(" ") == details(None, submit_time=0) == details(submit_time="N/A") == {}
    state = {"jobs": [{"id": "1", "user": "a", "state": "R", "queue": "q"}], "nodes": [], "queues": []}
    for field, value in (("submit_time", "today"), ("submit_time", True), ("reason", "")):
        with pytest.raises(SchedulerInputError, match=field):
            validate_cluster_state(dict(state, jobs=[dict(state["jobs"][0], **{field: value})]))
