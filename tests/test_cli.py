## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import gzip
import json
import os
import re
import shlex
import stat
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest
from support import ROOT, run_cli

from qtop_py import configuration, runtime
from qtop_py import core_process as process_io
from qtop_py.schedulers import collector


def test_packaging_entry_points_use_cli_wrapper():
    packaging_config = (ROOT / "pyproject.toml").read_text()

    assert "[project.scripts]" in packaging_config
    assert 'qtop = "qtop_py.qtop:cli_main"' in packaging_config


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


@pytest.mark.parametrize("value", ("0", "1.5", "x"))
def test_a_refresh_interval_is_a_positive_whole_number(monkeypatch, capsys, value):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "-w", value])
    with pytest.raises(SystemExit):
        utils.parse_qtop_cmdline_args()
    assert "%r is not a whole number of seconds, 1 or more" % value in capsys.readouterr().err


def test_json_prints_the_export_alone_and_only_once(tmp_path):
    from qtop_py import __version__
    from qtop_py.core_api import validate_cluster_state
    from qtop_py.metrics import node_tier
    from qtop_py.plugins.slurm import SlurmBatchSystem

    fixture = ("-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/basic"), "-o", "savepath=%s" % (tmp_path / "out"))
    printed = run_cli(tmp_path, "qtop_py.qtop", *fixture, "--json")
    assert printed.returncode == 0, printed.stderr
    saved = run_cli(tmp_path, "qtop_py.qtop", *fixture, "-E", "-O")
    assert saved.returncode == 0 and saved.stdout == ""
    state, exported = json.loads(printed.stdout), json.loads(next((tmp_path / "out").glob("qtop_json_*.json")).read_text())
    assert validate_cluster_state(json.loads(printed.stdout)) == state  # qtop reads back what it prints
    assert state.pop("qtop_version") == __version__
    assert [node.pop("tier") for node in state["nodes"]] == [node_tier(node, SlurmBatchSystem) for node in exported["nodes"]]
    assert state == exported
    for mode in (["-w"], ["-R", "10m"]):
        refused = run_cli(tmp_path, "qtop_py.qtop", *fixture, "--json", *mode)
        assert refused.returncode == 2 and "--json prints one state" in refused.stderr


def test_option_value_can_contain_equals():
    from qtop_py.configuration import get_key_val_from_option_string

    assert get_key_val_from_option_string("label=a=b") == ("label", "a=b")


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


@pytest.mark.parametrize("flags, include_sources, include_raw", ((["-L"], False, True), (["-LL"], True, True), (["-L", "-A", "-e"], False, False)))
def test_documented_capture_and_export_modes(tmp_path, flags, include_sources, include_raw):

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


def test_clipped_and_expanded_queue_flags_are_mutually_exclusive(monkeypatch):
    from qtop_py import utils

    monkeypatch.setattr(sys, "argv", ["qtop", "--no-wrap-queues", "--expand-queues"])
    with pytest.raises(SystemExit) as stopped:
        utils.parse_qtop_cmdline_args()
    assert stopped.value.code == 2


@pytest.mark.parametrize(("values", "expected"), ((["1823"], ["1823"]), (["1118T1823", "1h"], ["1118T1823", "1h"]), ([], [""])))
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
    state = {
        "jobs": [{"id": "1", "user": "replayeduser", "state": "Q", "queue": "batch"}],
        "nodes": [],
        "queues": [{"name": "replayedqueue", "limit": "--", "queued": 1, "running": 0, "state": "E"}],
    }
    saved = json.dumps({"scheduler": "pbs", "state": state}).encode()
    (savepath / "qtop_state_20261118T182310_pid7_abcd1234.json.gz").write_bytes(gzip.compress(saved))
    options = ["-o", "savepath=%s" % savepath, "-c", "OFF"]
    replayed = run_cli(tmp_path, "qtop_py.qtop", "-R", "20261118T182300", "1m", *options)
    assert replayed.returncode == 0, replayed.stderr
    assert "replayeduser" in replayed.stdout
    missing = run_cli(tmp_path, "qtop_py.qtop", "-R", "20261118T190000", *options)
    assert missing.returncode == 0, missing.stderr
    assert "replayeduser" not in missing.stdout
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


@pytest.mark.skipif(os.name == "nt", reason="no SIGPIPE on Windows")
@pytest.mark.parametrize("option", ("--json", "--capacity-check", "--schema", "--list-backends"))
def test_a_reader_that_has_gone_ends_qtop_quietly(tmp_path, option):
    read, write = os.pipe()
    os.close(read)
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "demo72", option, "-o", "savepath=%s" % (tmp_path / "out")]
    ended = subprocess.run(command, cwd=str(Path(__file__).resolve().parents[1]), stdout=write, stderr=subprocess.PIPE, universal_newlines=True)
    os.close(write)
    assert ended.returncode == 141
    assert "Traceback" not in ended.stderr and "pipe" not in ended.stderr.lower()


def test_strict_turns_on_strict_parents_and_strict_check(tmp_path):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o775)
    refused = run_cli(tmp_path, "qtop_py.qtop", "--strict", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (shared / "out"))
    assert refused.returncode != 0
    assert "untrusted parent" in refused.stderr
    checked = run_cli(tmp_path, "qtop_py.qtop", "--strict", "-b", "demo", "-c", "OFF", "-o", "savepath=%s" % (tmp_path / "out"))
    assert checked.returncode == 0, checked.stderr


@pytest.mark.parametrize("argv, strict", ((["-b", "demo"], False), (["--strict", "-b", "demo"], True), (["-b", "demo", "--strict"], True)))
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
