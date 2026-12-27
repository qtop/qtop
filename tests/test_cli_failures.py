## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest
from support import ROOT, run_cli, wait_until

from qtop_py import core_process as process_io
from qtop_py import core_sample as sample


@pytest.mark.parametrize(
    "args, expected",
    (
        (("-d",), "No scheduler could be auto-detected"),
        (("-bb",), "Selected scheduler system not supported"),
        (("-b", "not-a-scheduler"), "Selected scheduler system not supported: not-a-scheduler. Available"),
        (("-b", "SLRUM"), "not supported: SLRUM. Did you mean slurm? Available choices are"),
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
    "option-bool": (lambda tmp: ["-b", "slurm", "-T", "-o", "transpose_wn_matrices=no"], ["transpose_wn_matrices: expected True, False, 0 or 1, not 'no'"]),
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
        wait_until(lambda: (tmp_path / "ready").exists() or process.poll() is not None, 10)
        if not (tmp_path / "ready").exists():
            process.kill()
            process.wait()
            pytest.fail("scheduler stand-in did not become ready")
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

        def gone():
            try:
                os.kill(child_pid, 0)
            except ProcessLookupError:
                return True
            status = Path("/proc/%s/stat" % child_pid)  # a killed orphan can remain a zombie until init reaps it
            return status.exists() and status.read_text().split(") ", 1)[1].startswith("Z")

        if not wait_until(gone):
            os.kill(child_pid, 9)
            pytest.fail("scheduler child survived process-group cleanup")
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


def test_unreadable_optional_config_is_not_ignored(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from qtop_py import core_yaml_parser as yaml_parser
    from qtop_py import qtop

    parse = yaml_parser.parse
    optional_path = str(tmp_path / "etc" / "qtop.conf")

    def deny_optional(path, **kwargs):
        if path == optional_path:
            raise PermissionError(13, "Permission denied", path)
        return parse(path)

    monkeypatch.setattr(yaml_parser, "parse", deny_optional)
    with pytest.raises(PermissionError):
        qtop.configuration.load_yaml_config(SimpleNamespace(CONFFILE=None), str(ROOT), str(tmp_path), str(tmp_path / "etc"), str(tmp_path / "user"))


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
