## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tarfile
from pathlib import Path
from xml.etree import ElementTree as etree

import pytest

from qtop_py import configuration, runtime
from qtop_py import core_process as process_io
from qtop_py import core_sample as sample
from qtop_py.schedulers import collector

ROOT = Path(__file__).resolve().parents[1]


def run_cli(tmp_path, module, *args, extra_env=None):
    env = os.environ.copy()
    env["HOME"] = str(tmp_path)
    env.pop("QTOP_SCHEDULER", None)
    # Keep the best-effort log/savepath fallback inside the test directory.
    env["QTOP_FALLBACK_DIR"] = str(tmp_path / "fallback")
    (tmp_path / "fallback").mkdir(exist_ok=True)
    env.update(extra_env or {})
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    return subprocess.run(
        [sys.executable, "-m", module, *args],
        cwd=str(ROOT),
        env=env,
        universal_newlines=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=10,
    )


@pytest.mark.parametrize(
    "args, expected",
    (
        (("-d",), "No scheduler could be auto-detected"),
        (("-bb",), "Selected scheduler system not supported"),
        (("-b", "not-a-scheduler"), "Selected scheduler system not supported"),
    ),
)
def test_expected_cli_scheduler_errors_are_concise(tmp_path, args, expected):
    result = run_cli(tmp_path, "qtop_py.qtop", *args)
    output = result.stdout + result.stderr

    assert result.returncode != 0
    assert expected in output
    assert "Traceback" not in output
    assert "SchedulerNotSpecified" not in output
    assert "InvalidScheduler" not in output
    assert "SyntaxWarning" not in output


def test_packaging_entry_points_use_cli_wrapper():
    packaging_config = (ROOT / "pyproject.toml").read_text()

    assert "[project.scripts]" in packaging_config
    assert 'qtop = "qtop_py.qtop:cli_main"' in packaging_config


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
    result, output = runtime("-b", "pbs", "-s", str(tmp_path), *flags)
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


@pytest.mark.parametrize("labels", ([], ["-F"]), ids=("numbered", "named"))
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


def test_a_snapshot_that_does_not_load_suggests_best_effort_which_shows_the_rest(tmp_path):
    output = tmp_path / "output"
    taken = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/basic"), "-L", "-A", "-O", "-o", "savepath=%s" % output)
    assert taken.returncode == 0, taken.stderr
    with tarfile.open(str(next(output.glob("*.tar")))) as saved:
        snapshot = json.load(saved.extractfile(sample.SNAPSHOT_NAME))
    snapshot["state"]["nodes"][1]["np"] = "two"  # one damaged node of three
    archive = tmp_path / "damaged.tar"
    with tarfile.open(str(archive), "w") as damaged:
        sample.add_json(damaged, sample.SNAPSHOT_NAME, snapshot)
    strict = run_cli(tmp_path, "qtop_py.qtop", "--load-sample", str(archive), "-c", "OFF")
    assert strict.returncode != 0 and "--best-effort shows what can still be read" in strict.stderr
    shown = run_cli(tmp_path, "qtop_py.qtop", "--load-sample", str(archive), "--best-effort", "-c", "OFF")
    assert shown.returncode == 0, shown.stderr
    assert "best effort: 1 unreadable parts of the snapshot dropped (nodes[1]" in shown.stderr and "Total:2" in shown.stdout
    lone = run_cli(tmp_path, "qtop_py.qtop", "--best-effort", "-b", "demo", "-c", "OFF")
    assert lone.returncode != 0 and "--best-effort applies to --load-sample" in lone.stderr


def test_no_scheduler_message_is_not_duplicated(tmp_path):
    result = run_cli(tmp_path, "qtop_py.qtop", extra_env={"QTOP_SCHEDULER": "nonsense"})
    output = result.stdout + result.stderr

    assert result.returncode == 1
    assert output.count("No suitable scheduler was found") == 1
    assert "Traceback" not in output


def write(path, text):
    path.write_text(text, encoding="utf-8")
    return str(path)


def unusable_local_directory(tmp_path):
    # An unusable ~/.local, without chmod/root behavior differences between CI and developer
    # machines: the log falls back with a warning (#615), then reading the user configuration fails.
    write(tmp_path / ".local", "not a directory")
    return []


def non_strict_slurm_json(tmp_path):
    """The v0.0.43 slurm_json sample with one SerializerParameters=complex token, -NaN."""
    source = tmp_path / "xjson"
    source.mkdir()
    for path in (ROOT / "tests/plugins/slurm_json_samples/v0.0.43").glob("*.json"):
        text = path.read_text(encoding="utf-8")
        write(source / path.name, text.replace('"cpus": ', '"cpu_load": -NaN, "cpus": ', 1) if path.name == "slurm_nodes.json" else text)
    return str(source)


def pbs_core_beyond_np(tmp_path):
    """The contrib PBS traces with one node listing core 99 of its 8 cores."""
    source = tmp_path / "pbs"
    source.mkdir()
    for name in ("pbsnodes_a.txt", "qstat.txt", "qstat_q.txt"):
        text = (ROOT / "qtop_py/contrib" / name).read_text(encoding="utf-8")
        write(source / name, text.replace("jobs = 0/", "jobs = 99/", 1) if name == "pbsnodes_a.txt" else text)
    return str(source)


MISSING_COMMAND = "savepath: %s\nschedulers:\n  slurm:\n    squeue_file: %%(savepath)s/squeue%%(pid)s.txt, qtop-missing-scheduler-command\n"

# Each failure: arguments built in tmp_path, and the texts its one-line qtop: error must contain.
OPERATIONAL_FAILURES = {
    "source": (lambda tmp: ["-b", "slurm", "-s", str(tmp / "missing-source")], ["missing-source"]),
    "trace": (lambda tmp: ["-b", "slurm", "-s", str(tmp)], ["Scheduler input file"]),
    "config": (lambda tmp: ["-b", "slurm", "-f", str(tmp / "missing.yaml")], ["missing.yaml"]),
    "empty-config": (lambda tmp: ["-b", "slurm", "-f", write(tmp / "custom.yaml", "")], ["empty"]),
    "invalid-config": (lambda tmp: ["-b", "slurm", "-f", write(tmp / "custom.yaml", "sorting: wrong-type\n")], ["Invalid configuration", "custom.yaml"]),
    "replay-config": (lambda tmp: ["-R", "0000", "-f", write(tmp / "invalid.yaml", "sorting: wrong-type\n")], ["Invalid configuration", "invalid.yaml"]),
    "option": (lambda tmp: ["-b", "slurm", "-o", "missing-equals"], ["expected KEY=VALUE"]),
    "option-bool": (lambda tmp: ["-b", "slurm", "-o", "transpose_wn_matrices=false"], ["transpose_wn_matrices: expected True or False, not 'false'"]),
    "option-key": (lambda tmp: ["-b", "slurm", "-o", "savepth=/tmp"], ["Unknown -o key 'savepth'; did you mean 'savepath'?"]),
    "term-size": (lambda tmp: ["-b", "slurm", "-o", "term_size=[0,80]"], ["two positive integers"]),
    "missing-command": (
        lambda tmp: ["-b", "slurm", "-f", write(tmp / "commands.yaml", MISSING_COMMAND % tmp)],
        ["Cannot execute scheduler command 'qtop-missing-scheduler-command'", "Check PATH"],
    ),
    "malformed-xml": (lambda tmp: ["-b", "sge", "-s", os.path.dirname(write(tmp / "qstat.F.xml.stdout", "<unfinished"))], ["Cannot parse sge scheduler input"]),
    "log-directory": (lambda tmp: ["-b", "slurm"] + unusable_local_directory(tmp), [".local", "qtop: warning: cannot use log"]),
    "pbs-core-beyond-np": (lambda tmp: ["-b", "pbs", "-s", pbs_core_beyond_np(tmp)], ["Cannot parse pbs scheduler input", "lists core '99', outside its 8 cores"]),
    "strict-slurm-json": (lambda tmp: ["--strict", "-b", "slurm_json", "-s", non_strict_slurm_json(tmp)], ["not strict RFC 8259 JSON", "found -NaN", "without --strict"]),
}


@pytest.mark.parametrize("failure", OPERATIONAL_FAILURES)
def test_operational_failures_are_actionable(tmp_path, failure):
    arguments, expected = OPERATIONAL_FAILURES[failure]
    result = run_cli(tmp_path, "qtop_py.qtop", *arguments(tmp_path))
    assert result.returncode == 1
    assert "qtop: " in result.stderr and "Traceback" not in result.stderr
    assert [text for text in expected if text not in result.stderr] == []
    if failure == "log-directory":
        assert (tmp_path / "fallback" / ("qtop_fallback_%d" % os.geteuid()) / "qtop.log").is_file()
    if failure == "malformed-xml":
        assert str(tmp_path) in result.stderr  # names the source directory
    assert not list(tmp_path.glob("tmp*"))  # no temporary trace is left behind


@pytest.mark.parametrize("debug", (False, True))
def test_operational_tracebacks_are_logged_and_opt_in_on_console(tmp_path, debug):
    args = ["-b", "slurm", "-s", str(tmp_path / "missing")]
    if debug:
        args.append("-d")
    result = run_cli(tmp_path, "qtop_py.qtop", *args)
    assert result.returncode == 1
    assert ("Traceback" in result.stderr) is debug
    assert result.stderr.count("qtop: ") == 1
    log = (tmp_path / ".local/qtop/logs/qtop.log").read_text(encoding="utf-8")
    assert "Traceback" in log
    assert "FileNotFoundError" in log


def test_cli_permission_error_restores_output(monkeypatch, capsys):
    import io

    from qtop_py import qtop

    original = sys.stdout
    redirected = io.StringIO()

    def fail(_resources):
        sys.stdout = redirected
        raise PermissionError(13, "Permission denied", "/restricted/trace")

    monkeypatch.setattr(qtop, "main", fail)
    assert qtop.cli_main() == 1
    assert sys.stdout is original
    assert redirected.closed
    assert "Permission denied (/restricted/trace)" in capsys.readouterr().err


def test_cli_does_not_hide_unexpected_programming_errors(monkeypatch):
    from qtop_py import qtop

    def fail(_resources):
        raise RuntimeError("programming defect")

    monkeypatch.setattr(qtop, "main", fail)
    with pytest.raises(RuntimeError, match="programming defect"):
        qtop.cli_main()


@pytest.mark.parametrize("exit_code", (0, 7))
def test_scheduler_command_checks_exit_status_and_cleans_up(tmp_path, exit_code):
    from qtop_py import qtop

    script = tmp_path / "command.py"
    script.write_text("import sys\nprint('usable output')\nsys.stderr.write('scheduler warning\\n')\nsys.exit(%s)\n" % exit_code, encoding="utf-8")
    output = tmp_path / "trace.txt"
    output.write_text("previous snapshot", encoding="utf-8")
    arguments = ({"trace": "%s %s" % (sys.executable, script)}, {"trace": str(output)}, "trace", str(tmp_path))
    if exit_code:
        with pytest.raises(qtop.OperationalError, match="failed \\(exit 7\\): scheduler warning"):
            process_io.execute_shell_batch_commands(*arguments, env=os.environ)
        assert output.read_text() == "previous snapshot"
    else:
        assert process_io.execute_shell_batch_commands(*arguments, env=os.environ) == str(output)
        assert output.read_text() == "usable output\n"
    assert {path.name for path in tmp_path.iterdir()} == {"command.py", "trace.txt"}


@pytest.mark.parametrize("spawn_child,interrupt", ((False, False), (True, False), (False, True)))
def test_scheduler_timeout_or_interrupt_reaps_client_and_preserves_previous_trace(tmp_path, monkeypatch, spawn_child, interrupt):
    import time

    from qtop_py import qtop

    if spawn_child and os.name != "posix":
        pytest.skip("process-group cleanup is POSIX-specific")
    script = tmp_path / "command.py"
    child = "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\nopen('child.pid', 'w').write(str(child.pid))\n" if spawn_child else ""
    script.write_text("import subprocess, sys, time\n" + child + "open('ready', 'w').close()\nprint('partial output', flush=True)\ntime.sleep(60)\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    output = tmp_path / "trace.txt"
    output.write_text("previous snapshot", encoding="utf-8")
    processes = []
    popen = qtop.subprocess.Popen

    def track_process(*args, **kwargs):
        process = popen(*args, **kwargs)
        processes.append(process)
        deadline = time.monotonic() + 10
        while not (tmp_path / "ready").exists():
            if process.poll() is not None or time.monotonic() >= deadline:
                process.kill()
                process.wait()
                pytest.fail("scheduler stand-in did not become ready")
            time.sleep(0.01)
        if interrupt:
            wait = process.wait

            def interrupt_once(*args, **kwargs):
                process.wait = wait
                raise KeyboardInterrupt

            process.wait = interrupt_once
        return process

    monkeypatch.setattr(qtop.subprocess, "Popen", track_process)
    with pytest.raises(KeyboardInterrupt if interrupt else qtop.OperationalError, match=None if interrupt else "timed out after 0.3 seconds"):
        process_io.execute_shell_batch_commands(
            {"trace": shlex.quote(sys.executable) + " " + shlex.quote(str(script))}, {"trace": str(output)}, "trace", str(tmp_path), timeout=0.3, env=os.environ
        )
    assert processes[0].poll() is not None
    assert output.read_text() == "previous snapshot"
    if spawn_child:
        child_pid = int((tmp_path / "child.pid").read_text())
        deadline = time.monotonic() + 5
        while True:
            try:
                os.kill(child_pid, 0)
                # A killed orphan can remain a zombie until init reaps it.
                status = Path("/proc/%s/stat" % child_pid)
                if status.exists() and status.read_text().split(") ", 1)[1].startswith("Z"):
                    break
            except ProcessLookupError:
                break
            if time.monotonic() >= deadline:
                os.kill(child_pid, 9)
                pytest.fail("scheduler child survived process-group cleanup")
            time.sleep(0.01)
    expected_files = {"command.py", "trace.txt", "ready"} | ({"child.pid"} if spawn_child else set())
    assert {path.name for path in tmp_path.iterdir()} == expected_files


@pytest.mark.parametrize("timeout", (0, -1, "nan", "inf", "bad", None))
def test_scheduler_timeout_rejects_invalid_limits(tmp_path, timeout):
    from qtop_py import qtop

    with pytest.raises(qtop.OperationalError, match="positive finite number"):
        process_io.execute_shell_batch_commands({"trace": "unused"}, {"trace": str(tmp_path / "trace.txt")}, "trace", str(tmp_path), timeout=timeout, env=os.environ)
    assert list(tmp_path.iterdir()) == []


def test_live_scheduler_timeout_is_configurable_and_reported_without_traceback(tmp_path):
    commands = tmp_path / "bin"
    commands.mkdir()
    client = commands / "squeue"
    client.write_text("#!%s\nimport time\ntime.sleep(5)\n" % sys.executable, encoding="utf-8")
    client.chmod(0o755)
    result = run_cli(
        tmp_path,
        "qtop_py.qtop",
        "-b",
        "slurm",
        "-O",
        "-o",
        "scheduler_command_timeout=0.1",
        "-o",
        "savepath=" + str(tmp_path / "output"),
        extra_env={"PATH": str(commands) + os.pathsep + os.environ["PATH"]},
    )
    assert result.returncode == 1
    assert "timed out after 0.1 seconds" in result.stderr
    assert "Traceback" not in result.stderr


def test_interrupted_nonanonymous_capture_exits_cleanly_and_finalizes_archive(tmp_path):
    import tarfile

    output = tmp_path / "capture"
    script = """
from qtop_py import qtop
from qtop_py.ui import mvu_view
display = mvu_view.TextDisplay.display_selected_sections
def interrupt_after_display(self, *args, **kwargs):
    display(self, *args, **kwargs)
    raise KeyboardInterrupt
mvu_view.TextDisplay.display_selected_sections = interrupt_after_display
raise SystemExit(qtop.cli_main())
"""
    result = subprocess.run(
        [sys.executable, "-c", script, "-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/basic"), "-L", "-F", "-O", "-o", "savepath=" + str(output)],
        cwd=str(ROOT),
        env=dict(os.environ, HOME=str(tmp_path), PYTHONPATH=str(ROOT)),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
        timeout=20,
    )
    assert result.returncode == 0, result.stderr
    assert "Traceback" not in result.stderr
    archive = next(output.glob("qtop_sample_*.tar"))
    assert result.stderr.rstrip().endswith("Sample files saved in " + str(archive))
    with tarfile.open(str(archive)) as saved:
        assert saved.getnames().count("qtop.log") == 1
        assert saved.extractfile("squeue.txt").read() == (ROOT / "tests/plugins/slurm_samples/basic/squeue.txt").read_bytes()
        assert "sinfo.txt" in saved.getnames()


def test_logged_trace_collection_command_can_be_pasted_into_shell(tmp_path, monkeypatch, caplog):

    script = tmp_path / "command with spaces.py"
    script.write_text("import json, sys\nprint(json.dumps(sys.argv[1:]))\n", encoding="utf-8")
    expected = ["*", "JobID:0|,UserName:0", "literal$(touch injected)", "quote'and space"]
    argv = [sys.executable, str(script)] + expected
    command = " ".join(shlex.quote(arg) for arg in argv)
    target = tmp_path / "trace '$HOME;.txt"
    monkeypatch.chdir(tmp_path)
    with caplog.at_level("DEBUG"):
        process_io.execute_shell_batch_commands({"trace": command}, {"trace": target.name}, "trace", str(tmp_path), env=os.environ)
    prefix = "Trace collection command: "
    logged = next(record.getMessage()[len(prefix) :] for record in caplog.records if record.getMessage().startswith(prefix))
    assert json.loads(target.read_text()) == expected
    target.unlink()
    subprocess.check_call(["/bin/sh", "-c", logged], cwd=str(tmp_path.parent))
    assert json.loads(target.read_text()) == expected
    assert not (tmp_path / "injected").exists()


@pytest.mark.parametrize("flags,expected", (([], None), (["-w"], 2), (["-w", "5"], 5)))
def test_watch_arguments_use_argparse(monkeypatch, flags, expected):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop"] + flags)
    assert utils.parse_qtop_cmdline_args().WATCH == expected


def test_option_value_can_contain_equals():
    from qtop_py.configuration import get_key_val_from_option_string

    assert get_key_val_from_option_string("label=a=b") == ("label", "a=b")


def test_unreadable_optional_config_is_not_ignored(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from qtop_py import core_yaml_parser as yaml_parser
    from qtop_py import qtop

    parse = yaml_parser.parse
    optional_path = str(tmp_path / "etc" / "qtop.conf")

    def deny_optional(path):
        if path == optional_path:
            raise PermissionError(13, "Permission denied", path)
        return parse(path)

    monkeypatch.setattr(yaml_parser, "parse", deny_optional)
    with pytest.raises(PermissionError):
        qtop.configuration.load_yaml_config(SimpleNamespace(CONFFILE=None), str(ROOT), str(tmp_path), str(tmp_path / "etc"), str(tmp_path / "user"))


@pytest.mark.skipif(os.name != "posix", reason="Compare qtop execution with a POSIX shell")
@pytest.mark.parametrize("all_partitions", (False, True))
@pytest.mark.parametrize(
    "scheduler_file, expected",
    (
        (
            "squeue_file",
            [
                "--states=all",
                "-r",
                "-h",
                "-O",
                "JobID:0|,UserName:0|,StateCompact:0|,Partition:0|,NumCPUs:0|,NodeList:0|,tres-alloc:0|,tres-per-node:0|,tres-per-task:0|,ArrayJobID:0|,ArrayTaskID:0",
            ],
        ),
        ("sinfo_file", ["-N", "-h", "-O", "NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0|,Gres:0|,GresUsed:0|,Available:0"]),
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


@pytest.mark.parametrize("scheduler_name, source", (("slurm", "traces"), ("pbs", None)))
def test_all_partitions_does_not_change_saved_traces_or_other_backends(tmp_path, monkeypatch, scheduler_name, source):
    from types import SimpleNamespace

    from qtop_py import core_yaml_parser as yaml_parser
    from qtop_py import qtop

    config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    args = SimpleNamespace(SOURCEDIR=source, workdir=str(tmp_path), ALL_PARTITIONS=False)
    default = collector.finalize_filepaths_schedulercommands(args, config, qtop.scheduler_backend(scheduler_name))
    args.ALL_PARTITIONS = True
    assert collector.finalize_filepaths_schedulercommands(args, config, qtop.scheduler_backend(scheduler_name)) == default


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


def test_malformed_scheduler_command_quotes_are_actionable(tmp_path):
    from qtop_py import qtop

    with pytest.raises(qtop.OperationalError, match="Check command quoting"):
        process_io.execute_shell_batch_commands({"trace": "squeue -o 'unterminated"}, {"trace": str(tmp_path / "trace.txt")}, "trace", str(tmp_path), env=os.environ)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("all_rejected", (False, True))
@pytest.mark.parametrize("sections", ((), ("-1", "-2", "-3")))
def test_partial_slurm_snapshot_has_visible_warning_and_exported_diagnostics(tmp_path, all_rejected, sections):

    (tmp_path / "squeue.txt").write_text("bad-job\n" + ("" if all_rejected else "101|alice|R|batch|2|node2\n"))
    (tmp_path / "sinfo.txt").write_text("bad-node\n" + ("" if all_rejected else "node1|batch|idle|4\n"))
    output = tmp_path / "output"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(tmp_path), "-F", "-E", "-o", "savepath=%s" % output, *sections)
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("qtop notes:") == 1
    messages = result.stdout.split("qtop notes:\n", 1)[1].split("\n\n", 1)[0].splitlines()
    assert messages[0].startswith("WARNING: Slurm snapshot incomplete: 1 rejected job rows; 1 rejected node rows;")
    assert "INFO: Slurm job counts include individual array tasks and heterogeneous components." in messages
    assert all(line.startswith(("INFO: ", "WARNING: ")) for line in messages)
    assert not re.search(r"^Slurm", result.stdout, re.MULTILINE)
    if not all_rejected:
        assert "1 active jobs reference missing nodes" in result.stdout
    assert ("try qtop --all" in result.stdout) is not all_rejected  # only jobs on unlisted nodes earn the hint
    assert "INFO: Rejected rows: check the squeue/sinfo formats" in result.stdout and "Invalid node lists:" not in result.stdout
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert state["slurm_diagnostics"]["rejected_squeue_rows"] == 1
    assert len(state["jobs"]) == (0 if all_rejected else 1)


@pytest.mark.parametrize("flags, include_sources, include_raw", ((["-L"], False, True), (["-LL"], True, True), (["-L", "-A", "-e"], False, False)))
def test_documented_capture_and_export_modes(tmp_path, flags, include_sources, include_raw):
    import tarfile

    output = tmp_path / "capture"
    output.mkdir()
    fixture = ROOT / "tests/plugins/slurm_samples/basic"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(fixture), "-F", "-E", "-O", "-o", "savepath=%s" % output, *flags)
    assert result.returncode == 0, result.stderr
    exports = list(output.glob("qtop_json_*.json"))
    assert len(exports) == 1
    state = json.loads(exports[0].read_text())
    assert {key: len(value) for key, value in state.items()} == {"jobs": 3, "nodes": 3, "queues": 2}
    assert state["jobs"][0]["id"] == ("101" if include_raw else "100000")
    assert (state["jobs"][0]["user"] == "alice") is include_raw
    assert state["nodes"][0]["core_job_map"] == dict.fromkeys(("0", "1"), state["jobs"][0]["id"])
    assert isinstance(state["queues"][0]["running"], int)
    archives = list(output.glob("qtop_sample_*.tar"))
    assert len(archives) == 1
    assert result.stderr.rstrip().endswith("Sample files saved in " + str(archives[0]))
    with tarfile.open(archives[0]) as archive:
        names = set(archive.getnames())
        if include_sources:
            effective = json.load(archive.extractfile("qtop-effective-config.json"))
            assert effective["savepath"] == str(output)
            assert {"helpfile.txt", "LICENSE", "qtop", "qtop_py/web/index.html"} <= names
            unpacked = tmp_path / "unpacked"
            for member in archive.getmembers():
                if member.name in {"qtop", "qtopconf.yaml", "helpfile.txt", "LICENSE"} or member.name.startswith("qtop_py/"):
                    target = unpacked / member.name
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(archive.extractfile(member).read())
            replay_env = dict(os.environ, PYTHONPATH="", HOME=str(tmp_path))
            standalone = subprocess.run(
                [sys.executable, str(unpacked / "qtop"), "-b", "demo", "-F", "-o", "savepath=%s" % (tmp_path / "standalone")],
                cwd=str(unpacked),
                env=replay_env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=20,
            )
            assert standalone.returncode == 0, standalone.stderr
    assert ("qtop.log" in names) is include_raw
    assert ("qtop-snapshot.json" in names) is not include_raw
    assert any(name.startswith("qtop_fullview_") for name in names)
    assert ("squeue.txt" in names) is include_raw
    assert ("sinfo.txt" in names) is include_raw
    assert ("qtopconf.yaml" in names) is include_sources
    assert ("qtop_py/qtop.py" in names) is include_sources
    assert ("qtop_py/plugins/slurm.py" in names) is include_sources
    assert exports[0].name not in names


@pytest.mark.skipif(os.name != "posix", reason="POSIX private output directories")
@pytest.mark.parametrize("override", (False, True))
@pytest.mark.parametrize("directory_mode, log_mode", [(0o777, 0o666), (0o000, 0o400)])
def test_cli_repairs_owned_savepath_before_writing(tmp_path, override, directory_mode, log_mode):
    log = tmp_path / ".local" / "qtop" / "logs" / "qtop.log"
    log.parent.mkdir(parents=True)
    log.write_text("previous log\n")
    log.chmod(log_mode)
    log.parent.chmod(directory_mode)
    log.parent.parent.chmod(directory_mode)
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o777)
    if override:
        flags = ["-o", "savepath=" + str(shared)]
    else:
        config = tmp_path / "config.yaml"
        config.write_text("savepath: %s\n" % shared)
        flags = ["-f", str(config)]
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo", *flags)
    assert result.returncode == 0, result.stderr
    assert "Traceback" not in result.stderr
    assert shared.stat().st_mode & 0o777 == 0o700
    assert list(shared.iterdir())
    assert log.parent.parent.stat().st_mode & 0o777 == 0o700
    assert log.parent.stat().st_mode & 0o777 == 0o700
    assert log.stat().st_mode & 0o777 == 0o600
    assert log.read_text().startswith("previous log\n")


@pytest.mark.parametrize("realtime", [False, True])
@pytest.mark.parametrize("command", [None, "", "/qtop-nonexistent-user-details-%s"])
def test_optional_user_details_failures_do_not_stop_rendering(tmp_path, realtime, command):
    key = "user_details_realtime" if realtime else "user_details_cache"
    fixture = ROOT / "tests/plugins/slurm_samples/basic"
    output = tmp_path / "results"
    flags = ["-G"]
    result = run_cli(
        tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(fixture), "-O", "-c", "OFF", "-o", "savepath=" + str(output), "-o", "extract_info=" + repr({key: command}), *flags
    )
    assert result.returncode == 0, result.stderr
    assert "Traceback" not in result.stdout + result.stderr
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert "User accounts and pool mappings" in frame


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


@pytest.mark.parametrize("available", [False, True])
def test_default_live_slurm_details_command_failure_keeps_monitoring(tmp_path, available):
    import shlex

    source = ROOT / "tests/plugins/slurm_samples/cpu_allocations"
    commands = tmp_path / "commands"
    commands.mkdir()
    for command in ("squeue", "sinfo", "scontrol"):
        executable = commands / command
        body = "exit 1" if command == "scontrol" and not available else "cat " + shlex.quote(str(source / (command + ".txt")))
        executable.write_text("#!/bin/sh\n" + body + "\n")
        executable.chmod(0o755)
    output = tmp_path / "results"
    result = run_cli(
        tmp_path,
        "qtop_py.qtop",
        "-b",
        "slurm",
        "-E",
        "-O",
        "-c",
        "OFF",
        "-o",
        "savepath=" + str(output),
        extra_env={"PATH": str(commands) + os.pathsep + os.environ.get("PATH", "")},
    )
    assert result.returncode == 0, result.stderr
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert len(state["jobs"]) == 3
    assert state["nodes"][0]["cpu_allocation_source"] == ("scheduler" if available else "estimated")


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


def test_truncated_slurm_array_row_is_reported_not_fatal(tmp_path):
    """qtop/qtop#606: a cut array range costs that row, flagged as rejected, not the whole run."""

    (tmp_path / "squeue.txt").write_text("101_[1-...]|alice|PD|compute|1|(Priority)\n102|bob|R|compute|1|node001\n")
    (tmp_path / "sinfo.txt").write_text("node001|compute|alloc|8\n")
    output = tmp_path / "results"
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(tmp_path), "-E", "-O", "-o", "savepath=" + str(output))
    assert result.returncode == 0, result.stderr
    assert "Traceback" not in result.stderr
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert [job["id"] for job in state["jobs"]] == ["102"]
    assert state["slurm_diagnostics"]["rejected_squeue_rows"] == 1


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


def test_experimental_web_uses_configured_address_and_port(tmp_path):
    import socket

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config = tmp_path / "web.yaml"
    config.write_text("experimental_web_host: 127.0.0.1\nexperimental_web_port: %s\n" % port)
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo", "-B", "-e", "-F", "-O", "-f", str(config), "-o", "savepath=" + str(tmp_path / "output"))
    assert result.returncode == 0, result.stderr
    assert "Experimental web interface at http://127.0.0.1:%s" % port in (tmp_path / ".local/qtop/logs/qtop.log").read_text()


def test_no_package_module_imports_the_main_module():
    """`python -m qtop_py.qtop` runs qtop.py as __main__; a back-import would load a second copy with split globals."""
    import ast

    offenders = []
    for path in sorted((ROOT / "qtop_py").rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(), str(path))):
            names = [alias.name for alias in node.names] if isinstance(node, (ast.Import, ast.ImportFrom)) else []
            module = node.module if isinstance(node, ast.ImportFrom) else None
            if "qtop_py.qtop" in names or module == "qtop_py.qtop" or (module == "qtop_py" and "qtop" in names):
                offenders.append("%s:%s" % (path.relative_to(ROOT), node.lineno))
    assert offenders == []


@pytest.mark.parametrize("kind", ["parent", "sibling", "symlink"], ids=["dotdot-escape", "prefix-collision", "symlink-escape"])
def test_trace_collection_rejects_output_outside_savepath(tmp_path, monkeypatch, kind):
    from qtop_py import qtop

    savepath = tmp_path / "output"
    savepath.mkdir()
    victim = tmp_path / "output-other"
    victim.mkdir()
    if kind == "symlink":
        if os.name != "posix":
            pytest.skip("creating symlinks needs POSIX or Windows privileges")
        (savepath / "link").symlink_to(victim, target_is_directory=True)
        destination = savepath / "link/trace.txt"
    else:
        destination = savepath / "../trace.txt" if kind == "parent" else victim / "trace.txt"
    monkeypatch.setattr(qtop.subprocess, "Popen", lambda *args, **kwargs: pytest.fail("must reject before starting a command"))
    with pytest.raises(qtop.OperationalError, match="inside savepath"):
        process_io.execute_shell_batch_commands({"trace": "unused"}, {"trace": str(destination)}, "trace", str(savepath), env=os.environ)
    assert list(victim.iterdir()) == []
    assert not (tmp_path / "trace.txt").exists()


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


def test_clipped_and_expanded_queue_flags_are_mutually_exclusive(monkeypatch):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "--no-wrap-queues", "--expand-queues"])
    with pytest.raises(SystemExit) as stopped:
        utils.parse_qtop_cmdline_args()
    assert stopped.value.code == 2


@pytest.mark.parametrize(("values", "expected"), ((["1823"], ["1823"]), (["1118T1823", "1h"], ["1118T1823", "1h"])))
def test_replay_takes_a_start_time_and_an_optional_duration(monkeypatch, values, expected):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "-R"] + values)
    assert utils.parse_qtop_cmdline_args().REPLAY == expected


def test_replay_rejects_a_third_value(monkeypatch, capsys):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "-R", "1823", "1h", "extra"])
    with pytest.raises(SystemExit) as stopped:
        utils.parse_qtop_cmdline_args()
    assert stopped.value.code == 2 and "takes a start time and an optional duration" in capsys.readouterr().err


def test_replay_shows_a_saved_frame_and_reports_missing_ones(tmp_path):
    savepath = tmp_path / "results"
    savepath.mkdir()
    (savepath / "qtop_partview_20261118T182310_abcd1234.out").write_text("REPLAYED-FRAME-MARKER\n")
    options = ["-o", "savepath=%s" % savepath, "-c", "OFF"]
    replayed = run_cli(tmp_path, "qtop_py.qtop", "-R", "20261118T182300", "1m", *options)
    assert replayed.returncode == 0, replayed.stderr
    assert "REPLAYED-FRAME-MARKER" in replayed.stdout
    missing = run_cli(tmp_path, "qtop_py.qtop", "-R", "20261118T190000", *options)
    assert missing.returncode == 0, missing.stderr
    assert "REPLAYED-FRAME-MARKER" not in missing.stdout
    assert "No (more) recorded instances available to show" in missing.stdout + missing.stderr


@pytest.mark.parametrize("flags,clipped,expanded", (([], True, False), (["--no-wrap-queues"], True, False), (["--expand-queues"], False, True)))
def test_queue_layout_defaults_to_clipping_and_respects_explicit_expansion(monkeypatch, flags, clipped, expanded):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop"] + flags)
    args = utils.parse_qtop_cmdline_args()
    assert args.NO_WRAP_QUEUES is clipped and args.EXPAND_QUEUES is expanded


@pytest.mark.parametrize(
    "backend, source, flags, dots",
    [
        ("slurm", "slurm_samples/cpu_allocations", [], 6),
        ("slurm", "slurm_samples/basic", [], 4),
        ("slurm", "slurm_samples/cpu_allocations", ["--slurm-summary"], 4),
        ("slurm_json", "slurm_json_samples/v0.0.43", [], 6),
    ],
    ids=["detailed", "optional-missing", "summary", "json"],
)
@pytest.mark.parametrize("watch", [False, True], ids=["one-shot", "two-watch-cycles"])
def test_startup_progress_counts_sources_once(tmp_path, backend, source, flags, dots, watch):
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", backend, "-s", str(ROOT / "tests/plugins" / source), "-c", "OFF", "-o", "savepath=" + str(tmp_path / "output")]
    command += flags + (["-w", "1"] if watch else [])
    env = dict(os.environ, HOME=str(tmp_path), TERM="xterm")
    env.pop("QTOP_SCHEDULER", None)
    result = subprocess.run(command, cwd=str(ROOT), env=env, input="Fq" if watch else "", universal_newlines=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
    assert result.returncode == 0, result.stderr
    assert result.stderr.splitlines().count("." * dots) == 1
    assert not any(re.fullmatch(r"\.+", line) for line in result.stdout.splitlines())
    assert result.stdout.count("1. Job accounting summary") == (2 if watch else 1)


@pytest.mark.parametrize("valid", [False, True], ids=["bad-archive", "valid-archive"])
def test_archive_workspace_uses_savepath_and_is_removed(tmp_path, monkeypatch, valid):
    import tarfile
    from types import SimpleNamespace

    from qtop_py.runtime import RunResources

    source = tmp_path / "source.tar"
    if valid:
        with tarfile.open(str(source), "w"):
            pass
    else:
        source.write_text("not a tar archive")
    output = tmp_path / "configured"
    output.mkdir()
    elsewhere = tmp_path / "system-temp"
    elsewhere.mkdir()
    monkeypatch.setattr("tempfile.tempdir", str(elsewhere))
    monkeypatch.chdir(tmp_path)
    with RunResources() as resources:
        args = resources.options = SimpleNamespace(SOURCEDIR=str(source))
        runtime.init_dirs(args, str(output))
        workspace = Path(args.workdir)
        assert workspace.parent == output
        assert workspace.stat().st_mode & 0o777 == 0o700
        assert list(elsewhere.iterdir()) == []
    assert not workspace.exists()
    assert list(output.iterdir()) == []


def test_writable_parent_of_savepath_stops_only_with_strict_parents(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o775)
    output = shared / "results"
    lenient = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % output)
    assert lenient.returncode == 0, lenient.stderr
    assert stat.S_IMODE(output.stat().st_mode) == 0o700
    strict_output = shared / "strict"
    strict = run_cli(tmp_path, "qtop_py.qtop", "--strict-parents", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % strict_output)
    assert strict.returncode != 0
    assert "untrusted parent" in strict.stderr
    assert not strict_output.exists()


def test_account_totals_count_distinct_nodes_not_the_per_user_sum(tmp_path):
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (tmp_path / "out"))
    assert result.returncode == 0, result.stderr
    up = int(re.search(r"Up:(\d+)", result.stdout).group(1))
    users = re.findall(r"^\[ ?\w\] (?!Totals)\S+ +\|[^|]*\| +(\d+) \|", result.stdout, re.M)
    total = int(re.search(r"^\[ T\] Totals +\|[^|]*\| +(\d+) \|", result.stdout, re.M).group(1))
    assert max(map(int, users)) <= total <= up < sum(map(int, users))


def test_strict_turns_on_strict_parents_and_strict_check(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o775)
    refused = run_cli(tmp_path, "qtop_py.qtop", "--strict", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (shared / "out"))
    assert refused.returncode != 0
    assert "untrusted parent" in refused.stderr
    checked = run_cli(tmp_path, "qtop_py.qtop", "--demanding", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (tmp_path / "out"))
    assert checked.returncode == 0, checked.stderr


@pytest.mark.parametrize("argv, strict", ((["-b", "demo"], False), (["--strict", "-b", "demo"], True), (["--demanding", "-b", "demo"], True)))
def test_strict_expands_to_the_strict_flags(monkeypatch, argv, strict):
    from qtop_py import qtop, utils

    monkeypatch.setattr(sys, "argv", ["qtop"] + argv)
    args = utils.parse_qtop_cmdline_args()
    qtop.apply_strict(args)
    assert (args.STRICT, args.STRICTCHECK, args.STRICT_PARENTS) == (strict, strict, strict)


def test_filter_highlight_and_sort_flags_start_the_view_and_bad_queries_are_usage_errors(tmp_path):
    fixture = ROOT / "tests/plugins/slurm_samples/basic"
    output = tmp_path / "results"
    flags = ["--filter", "!state:d", "--highlight", "user:alice,bob", "--sort", "cores,state reverse"]
    result = run_cli(tmp_path, "qtop_py.qtop", "-b", "slurm", "-s", str(fixture), "-O", "-c", "OFF", "-o", "savepath=" + str(output), *flags)
    assert result.returncode == 0, result.stderr
    assert "ERROR" not in result.stderr  # a filter the user asked for is not an error
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert "filter: !state:d  sort: cores,state reverse  highlight: user:alice,bob\n" in frame
    for flag, query, message in (("--filter", "colour:red", "unknown filter field colour:"), ("--sort", "colour", "unknown sort key colour")):
        result = run_cli(tmp_path, "qtop_py.qtop", flag, query)
        assert result.returncode == 2 and "argument %s: %s" % (flag, message) in result.stderr
