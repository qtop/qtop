## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Why a job waits or a node is out of use, and since when: the same fields from every backend."""

import json
import time

import pytest

from qtop_py.core_api import BackendOptions, SchedulerInputError, TraceMasker, collect_state, validate_cluster_state
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins import lsf, oar, pbs, sge, slurm
from qtop_py.schedulers.details import details, node_load, utc_seconds, validate

SUBMITTED = 1793700000
LOCAL = time.localtime(SUBMITTED)  # schedulers print the zone of their host, without naming it
PBS_JOBS = "Job Id: %s.s\n    Job_Name = j\n    Job_Owner = alice@h\n    job_state = %s\n    queue = q\n    ctime = " + time.asctime(LOCAL) + "\n    comment = %s\n\n"
QSTATQ = "\nserver: s\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\nq -- -- -- -- 1 1 -- E R\n1 1\n"
SGE = """<job_info><queue_info><Queue-List><name>q@n1</name><slots_total>1</slots_total><resource name="num_proc" type="hl">1</resource>
<resource name="qname" type="qf">q</resource><resource name="hostname" type="qf">n1</resource>
<resource name="load_avg" type="hl">12.310000</resource></Queue-List></queue_info><job_info>
<job_list state="pending"><JB_job_number>2</JB_job_number><JB_name>j</JB_name><JB_owner>alice</JB_owner><state>qw</state>
<JB_submission_time>%s.123</JB_submission_time><slots>1</slots></job_list></job_info></job_info>""" % time.strftime("%Y-%m-%dT%H:%M:%S", LOCAL)
SQUEUE = "1|alice|PD|q|1|||||1|N/A|%s|Nodes held | ask bob\n2|alice|R|q|1|n1||||2|N/A|%s|None\n" % (SUBMITTED, time.strftime("%Y-%m-%dT%H:%M:%S", LOCAL))
CASES = {
    "pbs": (
        pbs.PBSBatchSystem,
        {
            "pbsnodes_a.txt": "n1\n    state = free\n    np = 1\n    status = rectime=%d,jobs=,loadave=0.04,ncpus=8\n\n" % SUBMITTED,
            "qstat_q.txt": QSTATQ,
            "qstat.txt": PBS_JOBS % (1, "Q", "Not Running: no\n\t free nodes") + PBS_JOBS % (2, "R", "Job run at noon"),
        },
        {"1": "Not Running: no free nodes", "2": None},
    ),
    "sge": (sge.SGEBatchSystem, {"qstat.F.xml.stdout": SGE}, {"2": None}),
    "oar": (
        oar.OARBatchSystem,
        {
            "oarnodes_s_Y.txt": "---\nn1:\n    1: Alive\n",
            "oarnodes_Y.txt": "---\n1:\n    maintenance: on\n    state: Alive\n",
            "oarstat.txt": "Job id Name User Submission Date S Queue\n------ ---- ---- --- - ---\n1 j alice %s W q\n" % time.strftime("%Y-%m-%d %H:%M:%S", LOCAL),
        },
        {"1": None},
    ),
    "slurm": (slurm.SlurmBatchSystem, {"squeue.txt": SQUEUE, "sinfo.txt": "n1|q|drain|1|||up|%d|bad | fan\n" % SUBMITTED}, {"1": "Nodes held | ask bob", "2": None}),
}


@pytest.mark.parametrize("name", CASES)
def test_backends_give_submit_times_in_utc_seconds_and_why_a_job_waits(tmp_path, name):
    backend, traces, reasons = CASES[name]
    for trace, text in traces.items():
        (tmp_path / trace).write_text(text)
    state = collect_state(backend, str(tmp_path / "work"), BackendOptions(SOURCEDIR=str(tmp_path)))
    assert {job["id"]: job.get("reason") for job in state["jobs"]} == reasons
    assert {job["submit_time"] for job in state["jobs"]} == {SUBMITTED}
    if name == "slurm":
        assert (state["nodes"][0]["reason"], state["nodes"][0]["reason_time"]) == ("bad | fan", SUBMITTED)
    if name == "oar":
        assert state["nodes"][0]["reason"] == "maintenance"
    masked = json.dumps(validate_cluster_state(anonymize_state(state)[0]))
    assert "bob" not in masked and "fan" not in masked and str(SUBMITTED) in masked


@pytest.mark.parametrize("name, expected", (("pbs", {"load": 0.04, "load_time": SUBMITTED}), ("sge", {"load": 12.31}), ("oar", {})))
def test_a_node_carries_the_load_it_reported_itself(tmp_path, name, expected):
    backend, traces, _ = CASES[name]
    for trace, text in traces.items():
        (tmp_path / trace).write_text(text)
    state = collect_state(backend, str(tmp_path / "work"), BackendOptions(SOURCEDIR=str(tmp_path)))
    for shown in (state, anonymize_state(state)[0]):
        assert {name: value for name, value in shown["nodes"][0].items() if name.startswith("load")} == expected


def test_an_unreadable_load_is_left_out_and_a_wrong_one_in_a_file_is_refused():
    assert [node_load(text, "0") for text in (None, "", "-1", "nan", "1.2.3", "9" * 400)] == [{}] * 6
    for wrong in ({"load": -1}, {"load": True}, {"load": float("nan")}, {"load": "1"}, {"load_time": 0}):
        with pytest.raises(SchedulerInputError):
            validate(wrong, "node")


@pytest.mark.parametrize("extra", ["", "|PEND_REASON"], ids=("default", "with-reasons"))
def test_lsf_dates_without_a_year_are_the_latest_past_ones(tmp_path, extra):
    now = time.localtime()
    lines = [
        "JOBID|JOBINDEX|STAT|USER|QUEUE|EXEC_HOST|SUBMIT_TIME" + extra,
        "1|0|PEND|alice|q|-|%s%s" % (time.strftime("%b %d %H:%M", now), extra and "|Load | too high;"),
        "2|0|RUN|alice|q|h1|%s%s" % (time.strftime("%b %d %H:%M", time.localtime(time.time() + 40 * 86400)), extra and "|-"),
    ]
    (tmp_path / "bjobs.txt").write_text("\n".join(lines) + "\n")
    backend = lsf.LSFBatchSystem({"bjobs_file": str(tmp_path / "bjobs.txt")}, {}, BackendOptions())
    backend.get_jobs_info()
    first, second = backend.job_details["1"], backend.job_details["2"]
    assert 0 <= time.time() - first["submit_time"] < 120 and first.get("reason") == ("Load | too high;" if extra else None)
    assert 300 * 86400 < time.time() - second["submit_time"] < 366 * 86400 and "reason" not in second
    _, masked = backend.mask_source_trace("bjobs_file", "\n".join(lines) + "\n", TraceMasker({}))
    assert "too high" not in masked


def test_slurm_traces_are_masked_without_reasons():
    _, text = slurm.SlurmBatchSystem({}, {}, BackendOptions()).mask_source_trace("squeue_file", SQUEUE, TraceMasker({}))
    assert "bob" not in text and str(SUBMITTED) in text


def test_dates_of_one_minute_keep_their_own_seconds():
    texts = [time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(SUBMITTED + step)) for step in range(0, 180, 7)]
    assert [utc_seconds(text, "%Y-%m-%dT%H:%M:%S") for text in texts] == list(range(SUBMITTED, SUBMITTED + 180, 7))
    assert utc_seconds(time.asctime(LOCAL)[:-7] + "99" + time.asctime(LOCAL)[-5:], "%a %b %d %H:%M:%S %Y") is None


def test_only_real_dates_and_reasons_are_kept():
    assert [utc_seconds(text, "%Y") for text in ("", "N/A", "Unknown", "0", None)] == [None] * 5
    assert details("None") == details(" ") == details(None, submit_time=0) == {}
    state = {"jobs": [{"id": "1", "user": "a", "state": "R", "queue": "q"}], "nodes": [], "queues": []}
    for field, value in (("submit_time", "today"), ("submit_time", True), ("reason", "")):
        with pytest.raises(SchedulerInputError, match=field):
            validate_cluster_state(dict(state, jobs=[dict(state["jobs"][0], **{field: value})]))
