## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from xml.etree import ElementTree as etree

import pytest
from support import ROOT, run_cli

from qtop_py import configuration
from qtop_py import core_process as process_io
from qtop_py.schedulers import collector


@pytest.mark.parametrize("queue_row", ["", "workq -- -- -- -- 0 0 -- E R\n"])
def test_empty_pbs_named_cluster_without_queue_totals_renders(tmp_path, queue_row):

    (tmp_path / "pbsnodes_a.txt").write_text("")
    (tmp_path / "qstat.txt").write_text('{"Jobs": {}}')
    (tmp_path / "qstat_q.txt").write_text("\nserver: empty\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\n" + queue_row)
    output = tmp_path / "output"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "pbs", "-s", str(tmp_path), "-F", "-E", "-o", "savepath=%s" % output)
    assert result.returncode == 0, result.stderr
    assert "Summary  : Total:0 Up:0 Free:0 Nodes | 0/0 cpus |   0=0+0+0 jobs" in result.stdout
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert state["jobs"] == state["nodes"] == []
    assert [(queue["name"], queue["running"], queue["queued"]) for queue in state["queues"]] == ([("workq", 0, 0)] if queue_row else [])


def test_pbs_mixed_hostnames_preserve_nodes_jobs_and_allocations(tmp_path):

    blocks = []
    for host, state, first_job in [("wn001", "free", 0), ("trueno_ita00", "job-exclusive", 1001), ("wn003", "job-exclusive", 1005), ("wn004", "down", 0)]:
        jobs = "    jobs = " + ",".join("%s/%s.server" % (core, first_job + core // 2) for core in range(8)) + "\n" if first_job else ""
        blocks.append("%s.cluster.local\n    state = %s\n    np = 8\n%s\n" % (host, state, jobs))
    (tmp_path / "pbsnodes_a.txt").write_text("".join(blocks))
    (tmp_path / "qstat.txt").write_text(
        "Job id Name User Time Use S Queue\n----- ---- ---- -------- - -----\n"
        + "".join("%s.server job alice 00:01:00 R workq\n" % job for job in range(1001, 1009))
        + "1009.server pending bob 00:00:00 Q workq\n"
    )
    (tmp_path / "qstat_q.txt").write_text("\nserver: mixed\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\nworkq -- -- -- -- 8 1 -- E R\n8 1\n")
    output = tmp_path / "output"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "pbs", "-s", str(tmp_path), "-F", "-E", "-o", "savepath=%s" % output)
    assert result.returncode == 0, result.stderr
    assert "Summary  : Total:4 Up:3 Free:1 Nodes | 16/32 cpus |   9=8+1+0 jobs" in result.stdout
    assert "trueno_ita00" in result.stdout
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    nodes = {node["domainname"].split(".")[0]: node for node in state["nodes"]}
    assert set(nodes) == {"wn001", "trueno_ita00", "wn003", "wn004"}
    assert set(nodes["trueno_ita00"]["core_job_map"].values()) == {"1001", "1002", "1003", "1004"}
    assert set(nodes["wn003"]["core_job_map"].values()) == {"1005", "1006", "1007", "1008"}
    assert len(state["jobs"]) == 9
    assert [(queue["running"], queue["queued"]) for queue in state["queues"]] == [(8, 1)]


NODES_101_116 = {
    (): ["%d|%s|" % (n, "00|j|w" if n == 110 else "__|d| " if n == 113 else "__|-| ") for n in range(101, 117)],
    ("-m",): ["%03d|##|?|?|" % n for n in range(1, 101)] + ["%d|%s|" % (n, "00|j|w" if n == 110 else "__|d| " if n == 113 else "__|-| ") for n in range(101, 117)],
    ("-T",): ["1111111111111111={_Worker_}", "0000000001111111={__Node__}", "1234567890123456={___ID___}", "---------j--d---=Node state"],
}


@pytest.mark.parametrize("flags", [(), ("-m",), ("-T",), ("-T", "-o", "sorting={'user_sort':[],'reverse':False}")])
def test_pbs_matrix_columns_follow_node_numbers_and_masking(tmp_path, runtime, flags):
    order = [103, 101, 116, 102] + list(range(104, 116))  # discovery order is not node order; nodes 1-100 do not exist
    states = {110: "job-exclusive\n    jobs = 0/1001.server,1/1001.server", 113: "down"}
    (tmp_path / "pbsnodes_a.txt").write_text("".join("wn%d\n    state = %s\n    np = 2\n\n" % (n, states.get(n, "free")) for n in order))
    (tmp_path / "qstat.txt").write_text("Job id Name User Time Use S Queue\n-----\n1001.server job alice 00:01:00 R workq\n")
    (tmp_path / "qstat_q.txt").write_text("\nserver: m\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\nworkq -- -- -- -- 1 0 -- E R\n1 0\n")
    result, output = runtime("-b", "pbs", "-s", str(tmp_path), "--numbered-nodes", *flags)
    assert result == 0
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    matrix = frame.split("Worker Nodes occupancy", 1)[1].split("User accounts", 1)[0].splitlines()[1:]
    expected = NODES_101_116[flags[:1]]
    assert matrix[: len(expected)] == expected  # masked by default, -m keeps nodes 1-100, wn110 and wn113 in their own columns


@pytest.mark.parametrize("job_format", ["json", "text"])
def test_pbs_array_tasks_and_legacy_queue_limits_preserve_activity(tmp_path, job_format):

    (tmp_path / "pbsnodes_a.txt").write_text(
        "\nnode1\n    state = job-exclusive\n    np = 3\n    jobs = 0/101[7].server,\n        1-2/101[8].server\n\n\nnode2\n    state = free\n    np = 3\n"
    )
    jobs = {"101[7].server.domain": {"Job_Owner": "alice_smith@host", "Job_Name": "job with spaces", "queue": "gpu-long", "job_state": "R"}}
    jobs["101[8].server.domain"] = dict(jobs["101[7].server.domain"], queue="debug.v1")
    (tmp_path / "qstat.txt").write_text(
        json.dumps({"Jobs": jobs})
        if job_format == "json"
        else "Job id Name User Time Use S Queue\n-----\n" + "".join("%s job with spaces alice_smith 00:01:00 R %s\n" % (job_id, job["queue"]) for job_id, job in jobs.items())
    )
    (tmp_path / "qstat_q.txt").write_text(
        "\nserver: test\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\ngpu-long -- -- -- 1 1 0 -- E R\ndebug.v1 -- -- -- 2 1 0 -- E R\n2 0\n"
    )
    output = tmp_path / "output"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "pbs", "-s", str(tmp_path), "-F", "-S", "-E", "-o", "savepath=%s" % output)
    assert result.returncode == 0, result.stderr
    assert "Summary  : Total:2 Up:2 Free:1 Nodes | 3/6 cpus |   2=2+0+0 jobs" in result.stdout
    assert "MISMATCH" not in result.stdout
    matrix = result.stdout.split("Worker Nodes occupancy", 1)[1].split("User accounts", 1)[0]
    assert "|?|" not in matrix
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert {job["id"] for job in state["jobs"]} == {"101[7]", "101[8]"}
    assert {job["user"] for job in state["jobs"]} == {"alice_smith"}
    assert {queue["name"] for queue in state["queues"]} == {"gpu-long", "debug.v1"}
    assert state["nodes"][0]["core_job_map"] == {"0": "101[7]", "1": "101[8]", "2": "101[8]"}
    assert set(state["nodes"][0]["qname"]) == {"gpu-long", "debug.v1"}


def test_queue_nodes_requires_experimental_option(tmp_path):
    result = run_cli(tmp_path, "qtop_py.qtop", "--queue-nodes")
    assert result.returncode == 2
    assert "--queue-nodes requires -e" in result.stderr


@pytest.mark.parametrize("enabled", (False, True))
def test_queue_node_summary_is_opt_in_and_uses_full_slurm_names(tmp_path, enabled):
    flags = ["-e", "--queue-nodes"] if enabled else []
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/basic"), "-F", "-o", "savepath=%s" % (tmp_path / "output"), *flags)
    assert result.returncode == 0, result.stderr
    assert ("Queue nodes (experimental, idle/total): compute: 0/2 | long: 1/1" in result.stdout) is enabled


@pytest.mark.parametrize("labels", (["--numbered-nodes"], []), ids=("numbered", "named"))
@pytest.mark.parametrize("colour", ("OFF", "ON"))
def test_vertical_separators_render_in_every_matrix_line(runtime, labels, colour):
    sample = str(ROOT / "tests/plugins/slurm_samples/large_cluster")
    options = ["-o", "transpose_wn_matrices=False", "-o", "vertical_separator_every_X_columns=4"]
    result, output = runtime("-b", "slurm", "-s", sample, "-c", colour, *labels, *options)
    assert result == 0
    plain = re.sub(r"\x1b\[[0-9;]*m", "", next(output.glob("qtop_fullview_*.out")).read_text())
    matrix = [line.split("=")[0] for line in plain.splitlines() if re.search(r"=(\{_*[A-Za-z_]*_*\}|Node state|queue name|Core\d+)$", line)]
    assert any(line.endswith("=Node state") for line in plain.splitlines()) and len(matrix) > 3
    separator_columns = {tuple(index for index, char in enumerate(line) if char == "|") for line in matrix}
    assert separator_columns == {(4, 9, 14, 19, 22)}  # 18 nodes: every line splits after each 4 columns


def test_oar_job_summary_counts_jobs_instead_of_resource_slots(tmp_path):

    (tmp_path / "oarstat.txt").write_text(
        "Job id Name User Submission Date S Queue\n------ ---- ---- --------------- - -----\n101 job alice 2026-10-29 10:00:00 R default\n102 job bob 2026-10-29 10:00:00 W debug\n"
    )
    (tmp_path / "oarnodes_s_Y.txt").write_text("---\nnode1:\n    1: Alive\n    2: Alive\n")
    (tmp_path / "oarnodes_Y.txt").write_text("---\n1:\n    jobs: 101\n2:\n    jobs: 101\n")
    output = tmp_path / "output"
    result = run_cli(
        tmp_path,
        "qtop_py.qtop",
        "-b",
        "oar",
        "-s",
        str(tmp_path),
        "-F",
        "-S",
        "-e",
        "--queue-nodes",
        "-E",
        "-o",
        "experimental_queue_nodes={'default':'node1','debug':'node1'}",
        "-o",
        "savepath=%s" % output,
    )
    assert result.returncode == 0, result.stderr
    assert "2=1+1+0 jobs (Total=R+Q+Other)" in result.stdout
    assert "default: 1" in result.stdout
    assert "debug: 0 + 1" in result.stdout
    assert "Queue nodes (experimental, idle/total): default: 0/1 | debug: 0/1" in result.stdout
    assert "MISMATCH" not in result.stdout
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert [(queue["name"], queue["running"], queue["queued"]) for queue in state["queues"]] == [("default", 1, 0), ("debug", 0, 1)]
    assert state["nodes"][0]["core_job_map"] == {"0": "101", "1": "101"}


def test_oar_unlisted_allocation_is_visible_in_matrix_export_and_replay(tmp_path):

    (tmp_path / "oarstat.txt").write_text("Job id Name User Submission Date S Queue\n------ ---- ---- --------------- - -----\n")
    (tmp_path / "oarnodes_s_Y.txt").write_text("---\nnode1:\n    1: Alive\n")
    (tmp_path / "oarnodes_Y.txt").write_text("---\n1:\n    jobs: '999'\n")
    output = tmp_path / "output"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", "-s", str(tmp_path), "-F", "-L", "-A", "-e", "-E", "-o", "savepath=%s" % output)
    assert result.returncode == 0, result.stderr
    assert "1 job IDs absent from oarstat" in result.stdout
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert state["nodes"][0]["core_job_map"]
    assert state["oar_diagnostics"] == {"unlisted_jobs": 1}
    assert "|?|" in result.stdout
    replay_output = tmp_path / "replay"
    replay = run_cli(tmp_path, "qtop_py.qtop", "--load-sample", str(next(output.glob("*.tar"))), "-E", "-o", "savepath=%s" % replay_output)
    assert replay.returncode == 0, replay.stderr
    assert "1 job IDs absent from oarstat" in replay.stdout
    assert json.loads(next(replay_output.glob("qtop_json_*.json")).read_text()) == state


@pytest.mark.skipif(os.name != "posix", reason="Compare qtop execution with a POSIX shell")
@pytest.mark.parametrize("all_partitions", (False, True))
@pytest.mark.parametrize(
    "scheduler_file, expected",
    (
        (
            "squeue_file",
            [
                "--states=all",
                "-h",
                "-O",
                "JobID:0|,UserName:0|,StateCompact:0|,Partition:0|,NumCPUs:0|,NodeList:0|,tres-alloc:0|,tres-per-node:0|,tres-per-task:0|,ArrayJobID:0|,ArrayTaskID:0|,SubmitTime:0|,Reason:0",
            ],
        ),
        ("sinfo_file", ["-N", "-h", "-O", "NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0|,Gres:0|,GresUsed:0|,Available:0|,Timestamp:0|,Reason:0"]),
        ("scontrol_file", ["--details", "show", "jobs"]),
    ),
)
def test_slurm_config_command_matches_shell_execution(tmp_path, monkeypatch, scheduler_file, expected, all_partitions):

    from qtop_py import core_yaml_parser as yaml_parser
    from qtop_py import qtop

    config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    configured_command = config["schedulers"]["slurm"][scheduler_file].split(", ", 1)[1]
    executable = configured_command.split()[0]
    script = tmp_path / executable
    script.write_text("#!%s\nimport json, sys\nprint(json.dumps(sys.argv[1:]))\n" % sys.executable, encoding="utf-8")
    script.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path) + os.pathsep + os.environ.get("PATH", ""))
    args = type("Options", (), {"SOURCEDIR": None, "workdir": str(tmp_path), "ALL_PARTITIONS": all_partitions})()
    finalized = collector.finalize_filepaths_schedulercommands(args, config, qtop.scheduler_backend("slurm"))
    output_path, command = finalized[scheduler_file]
    assert command == configured_command + (" --all" if all_partitions else "")
    expected = expected + (["--all"] if all_partitions else [])
    shell_output = subprocess.check_output(["/bin/sh", "-c", command], universal_newlines=True)
    process_io.execute_shell_batch_commands({scheduler_file: command}, {scheduler_file: output_path}, scheduler_file, str(tmp_path), env=os.environ)
    assert json.loads(shell_output) == expected
    assert json.loads(Path(output_path).read_text()) == expected
    # Old user configs continue to produce the same scheduler arguments.
    path_template = config["schedulers"]["slurm"][scheduler_file].split(", ", 1)[0]
    legacy_command = configured_command.replace("'", "").replace("%", "%%")
    config["schedulers"]["slurm"][scheduler_file] = path_template + ", " + legacy_command
    legacy_path, legacy_command = collector.finalize_filepaths_schedulercommands(args, config, qtop.scheduler_backend("slurm"))[scheduler_file]
    process_io.execute_shell_batch_commands({scheduler_file: legacy_command}, {scheduler_file: legacy_path}, scheduler_file, str(tmp_path), env=os.environ)
    assert json.loads(Path(legacy_path).read_text()) == expected


@pytest.mark.skipif(os.name != "posix", reason="Executable scheduler stand-ins require POSIX")
@pytest.mark.parametrize("all_partitions", (False, True))
@pytest.mark.parametrize("summary", (False, True), ids=("detailed", "summary"))
def test_live_slurm_collects_suspended_jobs_and_optional_hidden_partitions(tmp_path, all_partitions, summary):

    scripts = {
        "squeue": ("if '--states=all' in sys.argv:\n    print('101|alice|S|batch|2|node1')\n    if '--all' in sys.argv:\n        print('102|bob|R|hidden|2|node2')\n"),
        "sinfo": "print('node1|batch|mix|4')\nif '--all' in sys.argv:\n    print('node2|hidden|mix|4')\n",
        "scontrol": ("print('JobId=101\\n Nodes=node1 CPU_IDs=0-1')\nif '--all' in sys.argv:\n    print('JobId=102\\n Nodes=node2 CPU_IDs=2-3 GRES=gpu:h100_nvl:2(IDX:2-3)')\n"),
    }
    scripts["scontrol"] = "open(__file__ + '.called', 'w').close()\n" + scripts["scontrol"]
    for name, body in scripts.items():
        path = tmp_path / name
        path.write_text("#!%s\nimport sys\n%s" % (sys.executable, body), encoding="utf-8")
        path.chmod(0o755)
    output = tmp_path / "output"
    flags = (["--all"] if all_partitions else []) + (["--slurm-summary"] if summary else [])
    result = run_cli(
        tmp_path,
        "qtop_py.qtop",
        "-b",
        "slurm",
        "-F",
        "-E",
        "-O",
        "-o",
        "savepath=%s" % output,
        *flags,
        extra_env={"PATH": str(tmp_path) + os.pathsep + os.environ.get("PATH", "")},
    )
    assert result.returncode == 0, result.stderr
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert [job["id"] for job in state["jobs"]] == (["101", "102"] if all_partitions else ["101"])
    assert state["jobs"][0]["state"] == "S"
    assert state["nodes"][0]["core_job_map"] == {"0": "101", "1": "101"}
    assert [queue["name"] for queue in state["queues"]] == (["batch", "hidden"] if all_partitions else ["batch"])
    assert (tmp_path / "scontrol.called").exists() == (not summary)
    if summary:
        assert all(node["cpu_allocation_source"] == "estimated" for node in state["nodes"])
        assert all("gpu_bindings" not in node for node in state["nodes"])
    if all_partitions:
        assert state["nodes"][1]["core_job_map"] == ({"0": "102", "1": "102"} if summary else {"2": "102", "3": "102"})
        if not summary:
            assert state["nodes"][1]["gpu_bindings"][0]["device_indices"] == [2, 3]


@pytest.mark.parametrize("slots", [1, 16])
@pytest.mark.parametrize("array_tasks", [False, True])
def test_sge_repeated_job_numbers_preserve_core_ownership(tmp_path, runtime, array_tasks, slots):
    job = (
        '<job_list state="running"><JB_job_number>{number}</JB_job_number><JB_name>job</JB_name>'
        "<JB_owner>{user}</JB_owner><state>r</state><JAT_start_time>now</JAT_start_time><slots>{slots}</slots>{task}</job_list>"
    )
    jobs = "".join(
        job.format(number=number, user=user, slots=slots, task="<tasks>%s</tasks>" % task if array_tasks else "")
        for number, user, task in [(100, "alice", 1), (100, "alice", 2), (200, "bob", 1)]
    )
    trace = (
        f"<job_info><queue_info><Queue-List><name>batch@node01</name><slots_used>{3 * slots}</slots_used><slots_total>{3 * slots}</slots_total>"
        f'<resource name="qname">batch</resource><resource name="hostname">node01</resource><resource name="num_proc">{3 * slots}</resource>'
        + jobs
        + "</Queue-List></queue_info><job_info/></job_info>"
    )
    (tmp_path / "qstat.F.xml.stdout").write_text(trace)
    result, output = runtime("-b", "sge", "-s", str(tmp_path))
    assert result == 0
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    rows = dict(re.findall(r"\[\s*\d+\]\s+(\w+)\s*\|[^|]*\|\s*(\d+)\s*\|", frame))
    assert rows == {"alice": "1", "bob": "1"}
    assert "%s/%s cpus" % (3 * slots, 3 * slots) in frame
    assert "3=3+0+0 jobs (Total=R+Q+Other)" in frame


def test_sge_summary_marks_errors_from_later_queue_instances(tmp_path):
    tree = etree.parse(str(ROOT / "qtop_py/contrib/qstat.F.xml.stdout"))
    queues = tree.getroot().findall("queue_info/Queue-List")
    name = queues[0].find("resource[@name='qname']").text
    for queue in queues:
        state = queue.find("state")
        if state is not None:
            queue.remove(state)
    instances = [queue for queue in queues if queue.find("resource[@name='qname']").text == name]
    assert len(instances) > 1
    etree.SubElement(instances[-1], "state").text = "E"
    tree.write(str(tmp_path / "qstat.F.xml.stdout"))
    output = tmp_path / "results"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "sge", "-s", str(tmp_path), "-O", "-c", "OFF", "-o", "savepath=" + str(output))
    assert result.returncode == 0, result.stderr
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert name + "*: " in frame
    assert "Pending*: " not in frame
    assert "* implies blocked (at least one queue instance)" in frame


@pytest.mark.parametrize(
    "rule, cores",
    [
        ({"include_name_patterns": ["^node03$"]}, 1),
        ({"exclude_name_patterns": ["^N/A$"]}, 2),
    ],
)
def test_sge_filters_work_without_blind_remapping(tmp_path, rule, cores):
    template = (
        "<Queue-List><name>batch@node0{number}</name><slots_used>1</slots_used>"
        '<resource name="qname">batch</resource><resource name="hostname">node0{number}</resource>'
        '<resource name="num_proc">1</resource><job_list state="running"><JB_job_number>{number}</JB_job_number>'
        "<JB_name>job</JB_name><JB_owner>alice</JB_owner><state>r</state><JAT_start_time>now</JAT_start_time>"
        "<slots>1</slots></job_list></Queue-List>"
    )
    trace = "<job_info><queue_info>" + "".join(template.format(number=n) for n in [1, 3]) + "</queue_info><job_info/></job_info>"
    (tmp_path / "qstat.F.xml.stdout").write_text(trace)
    output = tmp_path / "results"
    result = run_cli(
        tmp_path,
        "qtop_py.qtop",
        "-b",
        "sge",
        "-s",
        str(tmp_path),
        "-O",
        "-F",
        "-c",
        "OFF",
        "-o",
        "savepath=" + str(output),
        "-o",
        "filtering=" + repr([rule]),
    )
    assert result.returncode == 0, result.stderr
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert "%s/%s cpus" % (cores, cores) in frame
    assert "N/A" not in frame.replace("!node:^N/A$", "")  # the status line names the filter
    assert "User accounts and pool mappings" in frame


@pytest.mark.parametrize("details", [False, True])
def test_slurm_cpu_placement_legend_and_resource_export(tmp_path, details):
    import shutil

    source = tmp_path / "trace"
    shutil.copytree(str(ROOT / "tests/plugins/slurm_samples/cpu_allocations"), str(source))
    if not details:
        (source / "scontrol.txt").unlink()
    output = tmp_path / "results"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(source), "-E", "-O", "-c", "OFF", "-o", "savepath=" + str(output))
    assert result.returncode == 0, result.stderr
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert ("scheduler CPU IDs" if details else "estimated where") in frame
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert state["jobs"][0]["slurm_tres_alloc"] == "cpu=4,gres/gpu=2"
    assert state["nodes"][0]["slurm_gres_used"] == "gpu:a100:1(IDX:1)"
    if details:
        assert state["nodes"][1]["core_job_map"] == {"1": "101", "3": "101", "5": "101"}


def test_slurm_array_tasks_and_heterogeneous_components_render_consistently(tmp_path):

    source = ROOT / "tests/plugins/slurm_samples/arrays_and_het"
    output = tmp_path / "results"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(source), "-E", "-O", "-c", "OFF", "-o", "savepath=" + str(output))
    assert result.returncode == 0, result.stderr
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert "8=4+4+0 jobs" in frame
    assert "7/16 cpus" in frame
    assert "individual array tasks and heterogeneous components" in frame
    rows = {row[0]: tuple(map(int, row[1:])) for row in re.findall(r"\[\s*\d+\]\s+(\w+)\s*\|\s*(\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s*\|\s*(\d+)\s*\|", frame)}
    assert rows["alice"] == (6, 2, 4, 0, 2)  # jobs, R, Q, Other, nodes
    assert rows["bob"] == (2, 2, 0, 0, 2)
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert len(state["jobs"]) == 8
    assert state["jobs"][0]["slurm_array_job_id"] == "101"
    assert state["jobs"][0]["slurm_array_task_id"] == "1"
    assert state["jobs"][-1]["slurm_het_job_id"] == "201"
    assert state["jobs"][-1]["slurm_het_job_offset"] == "1"
    assert state["nodes"][1]["core_job_map"]["7"] == "201+1"


@pytest.mark.parametrize("availability", ["up", "down", "drain", "inact"])
@pytest.mark.parametrize("expanded", [False, True])
def test_slurm_queueing_line_marks_blocked_partitions(tmp_path, runtime, availability, expanded):
    import shutil

    source = tmp_path / "trace"
    shutil.copytree(str(ROOT / "tests/plugins/slurm_samples/cpu_allocations"), str(source))
    info = source / "sinfo.txt"
    rows = [line.split("|") for line in info.read_text().splitlines()]
    for row in rows:
        if row[1].rstrip("*") == "compute":
            row[-1] = availability
    info.write_text("".join("|".join(row) + "\n" for row in rows))
    flags = ["--expand-queues"] if expanded else []
    result, output = runtime("-b", "slurm", "-s", str(source), *flags)
    assert result == 0
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    if availability == "up":
        assert re.search(r"compute\s*: ", frame)
        assert not re.search(r"compute\*\s*: ", frame)
    else:
        assert re.search(r"compute\*\s*: ", frame)
    assert re.search(r"long\*\s*: ", frame)  # compact "long*: " or expanded "long*    : "
    assert "partition closed to submissions or scheduling" in frame
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert next(queue for queue in state["queues"] if queue["name"] == "compute")["state"] == availability
    assert "3=2+1+0 jobs" in frame


@pytest.mark.parametrize("scheduler_name", ("pbs", "slurm"))
def test_classic_labels_follow_selected_backend(tmp_path, scheduler_name):
    if scheduler_name == "pbs":
        (tmp_path / "pbsnodes_a.txt").write_text("")
        (tmp_path / "qstat.txt").write_text('{"Jobs": {}}')
        (tmp_path / "qstat_q.txt").write_text('{"Queue": {}}')
    else:
        (tmp_path / "squeue.txt").write_text("101|alice|R|batch|2|node1\n")
        (tmp_path / "sinfo.txt").write_text("node1|batch|idle|4\n")
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", scheduler_name, "-s", str(tmp_path), "-C", "-F", "-o", "savepath=" + str(tmp_path / "output"))
    assert result.returncode == 0, result.stderr
    assert ("reported by qstat - q" in result.stdout) is (scheduler_name == "pbs")
    assert ("C and W states, as reported by qstat" in result.stdout) is (scheduler_name == "pbs")
    assert ("PBS \n" if scheduler_name == "pbs" else "qtop \n") in result.stdout


@pytest.mark.parametrize("selection", ([], ["-b", "slurm"], ["-b", "auto"], ["-b", "SLURM"]))
def test_slurm_summary_explicitly_selects_legacy_backend(monkeypatch, selection):
    from qtop_py import utils

    monkeypatch.setenv("QTOP_SCHEDULER", "slurm_json")
    monkeypatch.setattr(sys, "argv", ["qtop", "--slurm-summary"] + selection)
    args = utils.parse_qtop_cmdline_args()
    assert args.BATCH_SYSTEM == "slurm" and args.SLURM_SUMMARY


@pytest.mark.parametrize("conflict", (["-b", "slurm_json"], ["-b", "pbs"], ["-b", "sge"], ["-b", "oar"], ["-b", "demo"], ["--slurm-json-squeue"]))
def test_slurm_summary_rejects_conflicting_selection(monkeypatch, capsys, conflict):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "--slurm-summary"] + conflict)
    with pytest.raises(SystemExit) as raised:
        utils.parse_qtop_cmdline_args()
    assert raised.value.code == 2
    assert "--slurm-summary" in capsys.readouterr().err


def test_account_totals_count_distinct_nodes_not_the_per_user_sum(tmp_path):
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (tmp_path / "out"))
    assert result.returncode == 0, result.stderr
    up = int(re.search(r"Up:(\d+)", result.stdout).group(1))
    users = re.findall(r"^\[ ?\w\] (?!Totals)\S+ +\|[^|]*\| +(\d+) \|", result.stdout, re.M)
    total = int(re.search(r"^\[ T\] Totals +\|[^|]*\| +(\d+) \|", result.stdout, re.M).group(1))
    assert max(map(int, users)) <= total <= up < sum(map(int, users))
