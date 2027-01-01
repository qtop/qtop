##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
##
## SPDX-License-Identifier: MIT
##

import json
import os
import time
from io import StringIO

import pytest

from qtop_py.core_api import BackendOptions, OperationalError, SchedulerInputError, TraceMasker, collect_state
from qtop_py.plugins import oar, pbs, slurm


def test_read_block_ignores_incomplete_values_and_stops_at_eof():
    block = pbs.PBSBatchSystem._read_block(StringIO("node01\nstate = free\njobs =\n"))

    assert block == {"domainname": "node01", "state": "free"}


@pytest.mark.parametrize(
    "rows",
    [
        pytest.param(["!/42"], id="malformed-first"),
        pytest.param(["0/17.server", "!/42"], id="malformed-after-valid"),
    ],
)
def test_invalid_core_job_prefix_is_rejected(rows):
    with pytest.raises(ValueError, match="Invalid PBS allocation"):
        list(pbs.PBSBatchSystem._get_jobs_cores(rows))


def torque_job(job_id, name, owner, state):
    """One job of Torque's qstat -f, with a tab-continued Variable_List as Torque prints it."""
    return (
        "Job Id: %s.torquehost\n    Job_Name = %s\n    Job_Owner = %s@torquehost\n    job_state = %s\n    queue = batch\n"
        "    Variable_List = PBS_O_QUEUE=batch,PBS_O_HOME=/home/%s,\n\tPBS_O_LOGNAME=%s,job_state = X\n\n" % (job_id, name, owner, state, owner, owner)
    )


TORQUE_JOBS = (
    torque_job("0", "job_with_long_name_1", "a_very_long_username_01", "R") + torque_job("6[1]", "STDIN-1", "biomed013", "R") + torque_job("6[2]", "STDIN-2", "biomed013", "Q")
)
TORQUE_QUEUES = """
server: torquehost

Queue            Memory CPU Time Walltime Node  Run Que Lm  State
---------------- ------ -------- -------- ----  --- --- --  -----
batch              --      --       --      --    2   1 --   E R
                                               ----- -----
                                                   2     1
"""


@pytest.mark.skipif(os.name != "posix", reason="the stand-in clients are shell scripts")
@pytest.mark.parametrize("has_t", (True, False), ids=("torque", "torque-without-t"))
def test_live_torque_without_json_is_read_from_its_tables(tmp_path, has_t):
    """Torque's qstat exits 2 on -F (checked on 6.1.3), so qstat -f -t and the queue table are collected instead."""
    jobs = TORQUE_JOBS if has_t else torque_job("0", "job_with_long_name_1", "a_very_long_username_01", "R") + torque_job("6[]", "STDIN", "biomed013", "R")
    tables = {"pbsnodes": "torquehost\n     state = free\n     np = 4\n     jobs = 0/0.torquehost,1/6[1].torquehost\n", "jobs": jobs, "queues": TORQUE_QUEUES}
    for name, text in tables.items():
        (tmp_path / (name + ".out")).write_text(text)
    scripts = {
        "pbsnodes": 'cat "%s/pbsnodes.out"' % tmp_path,
        "qstat": 'cd "%s"; case "$*" in -q) cat queues.out;; "%s") cat jobs.out;; *) echo "qstat: invalid option" >&2; exit 2;; esac' % (tmp_path, "-f -t" if has_t else "-f"),
    }
    for name, script in scripts.items():
        (tmp_path / name).write_text("#!/bin/sh\n%s\n" % script)
        (tmp_path / name).chmod(0o755)
    state = collect_state(pbs.PBSBatchSystem, str(tmp_path), env={"PATH": "%s:/usr/bin:/bin" % tmp_path})
    assert [job["state"] for job in state["jobs"]] == (["R", "R", "Q"] if has_t else ["R", "R"])
    assert state["jobs"][0]["user"] == "a_very_long_username_01"  # Torque's table would show a_very_long_use
    assert state["nodes"][0]["core_job_map"] == {"0": "0", "1": "6[1]" if has_t else "6"}
    assert [queue["name"] for queue in state["queues"]] == ["batch"]


@pytest.mark.skipif(os.name != "posix", reason="the stand-in clients are shell scripts")
def test_only_a_usage_error_changes_the_command(tmp_path):
    for name, status in (("pbsnodes", 0), ("qstat", 1)):
        (tmp_path / name).write_text("#!/bin/sh\necho no server >&2\nexit %d\n" % status)
        (tmp_path / name).chmod(0o755)
    with pytest.raises(OperationalError, match=r"-F json' failed \(exit 1\): no server"):
        collect_state(pbs.PBSBatchSystem, str(tmp_path), env={"PATH": "%s:/usr/bin:/bin" % tmp_path})


@pytest.mark.parametrize(
    "make_extractor, method",
    (
        (lambda: pbs.PBSStatExtractor({}, BackendOptions()), "extract_qstat"),
        (lambda: slurm.SlurmStatExtractor({}, BackendOptions()), "extract_squeue"),
        (lambda: oar.OarStatExtractor({}, BackendOptions()), "extract_qstat"),
    ),
)
def test_an_idle_cluster_empty_job_list_is_not_an_error(tmp_path, caplog, make_extractor, method):
    """Torque's qstat, squeue -h and oarstat print nothing without jobs: no jobs, no ERROR."""
    (tmp_path / "jobs.txt").write_text("")
    assert getattr(make_extractor(), method)(str(tmp_path / "jobs.txt")) == []
    assert not [record for record in caplog.records if record.levelname == "ERROR"]


def test_qstat_full_text_trace_is_masked_and_saved_as_json():
    backend = pbs.PBSBatchSystem({}, {}, BackendOptions())
    name, text = backend.mask_source_trace("qstat_file", TORQUE_JOBS, TraceMasker({}))
    assert name == "qstat.txt" and "a_very_long_username_01" not in text and "PBS_O_HOME" not in text
    jobs = json.loads(text)["Jobs"]
    assert len(jobs) == 3 and {job["job_state"] for job in jobs.values()} == {"R", "Q"}


def test_a_malformed_job_list_is_refused_without_backtracking():
    line = "jobs = " + ",".join(["1/1.server"] * 18) + ",?"
    started = time.perf_counter()
    with pytest.raises(SchedulerInputError, match="unsupported scalar"):
        pbs.PBSBatchSystem({}, {}, BackendOptions())._mask_pbsnodes_attribute(line, TraceMasker({}))
    assert time.perf_counter() - started < 5  # 18 jobs took 20 s, and three times as long with each one more


def test_a_malformed_state_count_is_refused_without_backtracking():
    started = time.perf_counter()
    text = json.dumps({"Queue": {"workq": {"state_count": "1" * 29 + "!"}}})
    with pytest.raises(SchedulerInputError, match="unsupported scalar"):
        pbs.PBSBatchSystem({}, {}, BackendOptions()).mask_source_trace("qstatq_file", text, TraceMasker({}))
    assert time.perf_counter() - started < 5  # this took 20 s, and twice as long with each digit more


@pytest.mark.parametrize("row", ["1.server" + " " * 2000 + "!", "1 1." + "1" * 60000 + " !", "1.server a u 1:" + "1" * 60000 + "!"], ids=("name", "prior", "time"))
def test_a_malformed_job_row_is_skipped_without_backtracking(tmp_path, row):
    (tmp_path / "qstat.txt").write_text(row + "\n1.server sim bob 0 R workq\n")
    started = time.perf_counter()
    records = pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(tmp_path / "qstat.txt"))
    assert time.perf_counter() - started < 5
    assert [job["UnixAccount"] for job in records] == ["bob"]


def test_a_job_row_without_a_name_is_read_and_masked(tmp_path):
    row = "1.server" + " " * 18 + "bob 0 R workq"
    (tmp_path / "qstat.txt").write_text(row + "\n")
    records = pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(tmp_path / "qstat.txt"))
    assert [(job["JobId"], job["UnixAccount"]) for job in records] == [("1", "bob")]
    _, text = pbs.PBSBatchSystem({}, {}, BackendOptions()).mask_source_trace("qstat_file", "header\n---\n" + row + "\n", TraceMasker({}))
    assert "bob" not in text and "None" not in text
