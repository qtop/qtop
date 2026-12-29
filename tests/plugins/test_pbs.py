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


@pytest.mark.parametrize("raw, invalid", [(None, False), ("0", False), ("2", False), ("", True), ("N/A", True), ("two", True), ("1.5", True), ("-1", True)])
def test_optional_gpu_counts_cannot_hide_pbs_nodes_or_jobs(tmp_path, caplog, raw, invalid):
    path = tmp_path / "pbsnodes.txt"
    path.write_text("node1\n    state = free\n    np = 2\n    jobs = 0/101.server\n" + ("    gpus = %s\n" % raw if raw is not None else ""))
    options = BackendOptions()
    backend = pbs.PBSBatchSystem({"pbsnodes_file": str(path)}, {}, options)
    nodes = backend.get_worker_nodes(["101"], ["workq"], options)
    assert len(nodes) == 1
    assert nodes[0]["domainname"] == "node1"
    assert nodes[0]["core_job_map"] == {"0": "101"}
    assert nodes[0]["qname"] == ["workq"]
    assert nodes[0].get("gpus") == ("2" if raw == "2" else None)
    assert ("Ignoring invalid PBS GPU count" in caplog.text) is invalid


@pytest.mark.parametrize(
    "core_selections, result",
    (
        ("0-4,30-31", ["0", "1", "2", "3", "4", "30", "31"]),
        ("5-9", ["5", "6", "7", "8", "9"]),
        ("0,3,5-7,11", ["0", "3", "5", "6", "7", "11"]),
        ("1,2-4,5-6,9", ["1", "2", "3", "4", "5", "6", "9"]),
    ),
)
def test_get_corejob_from_range(core_selections, result):
    result = iter(result)
    for core, _job in pbs.PBSBatchSystem.get_corejob_from_range(core_selections, None):
        assert core == next(result)


@pytest.mark.parametrize(
    "jobs, result",
    (
        (["0/10102182.f-batch01.grid.sinica.edu.tw", "1/10102106.f-batch01.grid.sinica.edu.tw"], [("10102182", "0"), ("10102106", "1")]),
        (["2/10102339.f-batch01.grid.sinica.edu.tw", "3/10104007.f-batch01.grid.sinica.edu.tw"], [("10102339", "2"), ("10104007", "3")]),
        (["3-5/10102339.f-batch01.grid.sinica.edu.tw"], [("10102339", "3"), ("10102339", "4"), ("10102339", "5")]),
        (["2257887.cluster-pbs5/0", "2257887.cluster-pbs5/1"], [("2257887", "0"), ("2257887", "1")]),
        (["2257887.cluster-pbs5/2", "2257887.cluster-pbs5/3"], [("2257887", "2"), ("2257887", "3")]),
    ),
)
def test_get_jobs_cores(jobs, result):
    result = iter(result)
    for job, core in pbs.PBSBatchSystem._get_jobs_cores(jobs):
        assert (job, core) == next(result)


def test_read_block_ignores_incomplete_values_and_stops_at_eof():
    block = pbs.PBSBatchSystem._read_block(StringIO("node01\nstate = free\njobs =\n"))

    assert block == {"domainname": "node01", "state": "free"}


def test_blank_separators_and_wrapped_allocations_preserve_every_node(tmp_path):
    path = tmp_path / "pbsnodes.txt"
    path.write_text(
        "\n\nnode1\n    state = free\n    np = 2\n    jobs = 0/101.server,\n        1/102.server\n\n \n\nnode2\n    state = free\n    np = 1\n    jobs = 0/103.server\n"
    )
    options = BackendOptions()
    backend = pbs.PBSBatchSystem({"pbsnodes_file": str(path)}, {}, options)
    nodes = backend.get_worker_nodes(["101", "102", "103"], ["workq"] * 3, options)
    assert [node["domainname"] for node in nodes] == ["node1", "node2"]
    assert [node["core_job_map"] for node in nodes] == [{"0": "101", "1": "102"}, {"0": "103"}]


@pytest.mark.parametrize("allocation", ["0/101[7].server", "0-1/101[7].server", "101[7].server/0", "101[7].server/0-1"])
def test_task_identity_does_not_depend_on_slot_format(allocation):
    jobs = list(pbs.PBSBatchSystem._get_jobs_cores([allocation]))
    assert {job for job, _ in jobs} == {"101[7]"}
    assert [core for _, core in jobs] == (["0", "1"] if "0-1" in allocation else ["0"])


@pytest.mark.parametrize("known, expected", [(["101[7]", "101"], "101[7]"), (["101"], "101"), (["101[]"], "101[]"), (["999"], "101[7]")])
def test_array_allocations_resolve_only_against_reported_jobs(tmp_path, known, expected):
    path = tmp_path / "pbsnodes.txt"
    path.write_text("node1\n    state = free\n    np = 2\n    jobs = 0-1/101[7].server\n")
    options = BackendOptions()
    backend = pbs.PBSBatchSystem({"pbsnodes_file": str(path)}, {}, options)
    node = backend.get_worker_nodes(known, ["workq"] * len(known), options)[0]
    assert node["core_job_map"] == {"0": expected, "1": expected}
    assert node["qname"] == (["workq"] if expected in known else [None])


def _qstat(tmp_path, *lines):
    path = tmp_path / "qstat.txt"
    path.write_text("\n".join(lines) + "\n")
    return pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(path))


PRIOR_HEADER = (
    "job-ID  prior   name       user         state submit/start at     queue                          slots ja-task-ID",
    "-----------------------------------------------------------------------------------------------------------------",
)


@pytest.mark.parametrize(
    "row, state",
    [
        ("7214025 0.50103 cccreamcel dteam018     r     08/10/2012 01:46:35 medium@ccwsge0454.in2p3.fr         1", "r"),
        ("7214025 0.50103 cccreamcel dteam018     r     08/10/12 01:46:35 medium@ccwsge0454.in2p3.fr         1", "r"),
        ("7214025 0.50103 cccreamcel dteam018     qw    08/10/2012 01:46:35 medium@ccwsge0454.in2p3.fr         4 1-10:1", "qw"),
    ],
)
def test_prior_format_accepts_four_digit_years_multiletter_states_and_task_ranges(tmp_path, row, state):
    assert _qstat(tmp_path, *PRIOR_HEADER, row) == [{"JobId": "7214025", "UnixAccount": "dteam018", "S": state, "Queue": "medium@ccwsge0454.in2p3.fr"}]


@pytest.mark.parametrize("pending_first", [False, True])
def test_prior_format_keeps_queueless_pending_jobs(tmp_path, pending_first):
    running = "7214025 0.50103 cccreamcel dteam018     r     08/10/2012 01:46:35 medium@ccwsge0454.in2p3.fr         1"
    pending = "7214018 0.00000 cccreamcel dteam042     qw    08/10/2012 01:46:00                                    1"
    rows = [pending, running] if pending_first else [running, pending]
    records = {
        running: {"JobId": "7214025", "UnixAccount": "dteam018", "S": "r", "Queue": "medium@ccwsge0454.in2p3.fr"},
        pending: {"JobId": "7214018", "UnixAccount": "dteam042", "S": "qw", "Queue": "Pending"},
    }
    assert _qstat(tmp_path, *PRIOR_HEADER, *rows) == [records[row] for row in rows]


def test_nqs_request_rows_inherit_their_queue_header(tmp_path):
    assert _qstat(
        tmp_path,
        "cert;  type=BATCH;  [ENABLED];  pri=90",
        "1 run;   0 wait;",
        "        REQUEST NAME        REQUEST ID          USER   STATE",
        "   1:   cream_878672            238085     dteam031  RUNNING",
        "short;  type=BATCH;  [ENABLED];  pri=40",
        "   2:   cr001_215824            625164     dteam032  WAITING",
        "   3:   cr001_215825            625165     dteam032  HELD",
    ) == [
        {"JobId": "238085", "UnixAccount": "dteam031", "S": "R", "Queue": "cert"},
        {"JobId": "625164", "UnixAccount": "dteam032", "S": "W", "Queue": "short"},
        {"JobId": "625165", "UnixAccount": "dteam032", "S": "H", "Queue": "short"},
    ]


def test_nqs_unknown_or_malformed_requests_are_skipped_not_guessed(tmp_path, caplog):
    assert _qstat(
        tmp_path,
        "cert;  type=BATCH;  [ENABLED];  pri=90",
        "   1:   cream_878672            238085     dteam031  STAGING",
        "   2:   cream_878673",
        "   3:   cream_878674            238087     dteam031  QUEUED",
    ) == [{"JobId": "238087", "UnixAccount": "dteam031", "S": "Q", "Queue": "cert"}]
    assert "Unknown NQS request state STAGING" in caplog.text
    assert "not properly parsed as an NQS request" in caplog.text


def test_nqs_headers_do_not_hijack_a_detected_pbs_table(tmp_path):
    assert _qstat(
        tmp_path,
        "Job id           Name             User             Time Use S Queue",
        "---------------- ---------------- ---------------- -------- - -----",
        "807140.delta     job              alice            22:41:42 R gpu",
        "cert;  type=BATCH;  [ENABLED];  pri=90",
        "808000.delta     job              bob              0 Q gpu",
    ) == [
        {"JobId": "807140", "UnixAccount": "alice", "S": "R", "Queue": "gpu"},
        {"JobId": "808000", "UnixAccount": "bob", "S": "Q", "Queue": "gpu"},
    ]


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


def test_idle_pbs_pro_json_without_jobs_is_an_empty_job_list(tmp_path):
    (tmp_path / "qstat.txt").write_text('{"timestamp": 1, "pbs_version": "23.06.06", "pbs_server": "pbs"}')
    assert pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(tmp_path / "qstat.txt")) == []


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


def test_qstat_full_text_needs_each_job_field(tmp_path):
    (tmp_path / "qstat.txt").write_text("Job Id: 1.torquehost\n    Job_Name = sim\n    job_state = R\n    queue = batch\n")
    with pytest.raises(SchedulerInputError, match="Job_Owner"):
        pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(tmp_path / "qstat.txt"))


def test_qstat_full_text_trace_is_masked_and_saved_as_json():
    backend = pbs.PBSBatchSystem({}, {}, BackendOptions())
    name, text = backend.mask_source_trace("qstat_file", TORQUE_JOBS, TraceMasker({}))
    assert name == "qstat.txt" and "a_very_long_username_01" not in text and "PBS_O_HOME" not in text
    jobs = json.loads(text)["Jobs"]
    assert len(jobs) == 3 and {job["job_state"] for job in jobs.values()} == {"R", "Q"}


def _pbspro_node(tmp_path, body, job_ids):
    (tmp_path / "pbsnodes.txt").write_text("pbs\n" + "".join("     %s\n" % line for line in body))
    options = BackendOptions()
    backend = pbs.PBSBatchSystem({"pbsnodes_file": str(tmp_path / "pbsnodes.txt")}, {}, options)
    return backend.get_worker_nodes(job_ids, ["workq"] * len(job_ids), options)[0]


@pytest.mark.parametrize("ncpus", ("8", "3"), ids=("more-than-physical", "fewer-than-physical"))
def test_pbs_pro_cores_are_the_cpus_offered_not_the_physical_ones(tmp_path, ncpus):
    jobs = ", ".join("%d.pbs/%d" % (36 + core, core) for core in range(int(ncpus) - 1))
    node = _pbspro_node(tmp_path, ["state = free", "pcpus = 5", "jobs = " + jobs, "resources_available.ncpus = " + ncpus], [])
    assert node["np"] == ncpus
    assert node["core_job_map"] == {str(core): str(36 + core) for core in range(int(ncpus) - 1)}


def test_pbs_pro_vnodes_of_one_host_keep_every_running_job(tmp_path):
    """From pbsnodes -a on OpenPBS 23.06.06: two vnodes of 4 CPUs each number theirs from 0."""
    jobs = "1001.pbs/0, 1001.pbs/1, 1002[6].pbs/3, 1004[1].pbs/0, 1002[7].pbs/1, 1004[0].pbs/3"
    ids = ["1001", "1002[6]", "1002[7]", "1004[0]", "1004[1]"]
    node = _pbspro_node(tmp_path, ["state = <various>", "pcpus = 5", "jobs = " + jobs, "resources_available.ncpus = 8"], ids)
    assert node["state"] == "v"
    assert node["core_job_map"] == {"0": "1001", "1": "1001", "3": "1002[6]", "2": "1004[1]", "4": "1002[7]", "5": "1004[0]"}


def test_pbs_pro_jobs_without_cpus_do_not_overflow_a_full_node(tmp_path):
    node = _pbspro_node(tmp_path, ["state = job-busy", "jobs = 1.pbs/0, 1.pbs/1, 2.pbs/0", "resources_available.ncpus = 2"], ["1", "2"])
    assert node["core_job_map"] == {"0": "1", "1": "1"}


@pytest.mark.parametrize("core, ncpus", (("x", "2"), ("0", "two")))
def test_pbs_pro_cores_and_cpu_counts_must_be_numbers(tmp_path, core, ncpus):
    with pytest.raises(SchedulerInputError, match="Invalid PBS core or CPU count"):
        _pbspro_node(tmp_path, ["state = free", "jobs = 1.pbs/" + core, "resources_available.ncpus = " + ncpus], ["1"])


def test_pbs_pro_array_tasks_replace_their_array_and_finished_ones_are_left_out(tmp_path):
    states = {"1000.pbs": "R", "1002[].pbs": "B", "1002[0].pbs": "X", "1002[6].pbs": "R", "1002[7].pbs": "Q", "1003[].pbs": "B", "1004[].pbs": "Q"}
    jobs = {job_id: {"Job_Name": "sim", "Job_Owner": "bob@pbs", "job_state": state, "queue": "workq"} for job_id, state in states.items()}
    (tmp_path / "qstat.txt").write_text(json.dumps({"pbs_version": "23.06.06", "Jobs": jobs}))
    records = pbs.PBSStatExtractor({}, BackendOptions()).extract_qstat(str(tmp_path / "qstat.txt"))
    # 1003[] has no tasks listed, as without -t, so the array itself stands for them
    assert [(job["JobId"], job["S"]) for job in records] == [("1000", "R"), ("1002[6]", "R"), ("1002[7]", "Q"), ("1003[]", "B"), ("1004[]", "Q")]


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
