## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT

import io
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tarfile
from pathlib import Path

import pytest

from qtop_py import configuration
from qtop_py import core_sample as sample
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_api import BackendOptions
from qtop_py.core_cluster_state import validate_cluster_state

ROOT = Path(__file__).resolve().parents[1]


def run_cli(home, *args, extra_env=None):
    home.mkdir(exist_ok=True)
    env = dict(os.environ, HOME=str(home), USER="private_operator", PYTHONHASHSEED="488", PYTHONPATH=str(ROOT), QTOP_SCHEDULER="nonsense")
    env.update(extra_env or {})
    return subprocess.run(
        [sys.executable, "-m", "qtop_py.qtop"] + list(args), cwd=str(home), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=20
    )


@pytest.mark.parametrize(
    "backend,files",
    (
        ("slurm", {"squeue_file": "squeue.txt", "sinfo_file": "sinfo.txt"}),
        ("pbs", {"qstat_file": "qstat.txt", "qstatq_file": "qstat_q.txt", "pbsnodes_file": "pbsnodes_a.txt"}),
        ("oar", {"oarstat_file": "oarstat.txt", "oarnodes_s_file": "oarnodes_s_Y.txt", "oarnodes_y_file": "oarnodes_Y.txt"}),
        ("sge", {"sge_file": "qstat.F.xml.stdout"}),
        ("lsf", {"bhosts_file": "bhosts.txt", "bqueues_file": "bqueues.txt", "bjobs_file": "bjobs.txt"}),
    ),
)
def test_source_trace_archives_preserve_private_input_and_replay_masked_formats(tmp_path, backend, files):
    samples = {"slurm": ROOT / "tests/plugins/slurm_samples/basic", "lsf": ROOT / "tests/plugins/lsf_samples/basic"}
    source = samples.get(backend, ROOT / "qtop_py/contrib")
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    originals = {key: (source / name).read_bytes() for key, name in files.items()}
    for key, name in files.items():
        (inputs / name).write_bytes(originals[key])
    output = tmp_path / "output"
    capture = run_cli(tmp_path / "home", "-b", backend, "-s", str(inputs), "-L", "-A", "-e", "--masked-traces", "--raw-companion", "-E", "-O", "-o", "savepath=" + str(output))
    assert capture.returncode == 0, capture.stderr
    raw = next(output.glob("qtop_raw_traces_*.tar"))
    assert raw.stat().st_mode & 0o777 == 0o600
    assert "PRIVATE unmasked scheduler traces:" in capture.stderr
    assert capture.stderr.splitlines()[-2:] == [
        "Sample files saved in " + str(next(output.glob("qtop_sample_anonymous*.tar"))),
        "PRIVATE unmasked scheduler traces: " + str(raw),
    ]
    with tarfile.open(str(raw)) as archive:
        assert set(archive.getnames()) == set(files)
        for key, original in originals.items():
            assert archive.extractfile(key).read() == original
            assert archive.getmember(key).uname == ""
    masked_inputs = tmp_path / "masked"
    masked_inputs.mkdir()
    with tarfile.open(str(next(output.glob("qtop_sample_anonymous*.tar")))) as archive:
        report = json.load(archive.extractfile("masked-traces/report.json"))
        assert report["omitted"] == []
        assert set(report["included"]) == set(files)
        assert not any(name.startswith("qtop_raw") or name in files.values() for name in archive.getnames())
        for name in files.values():
            (masked_inputs / name).write_bytes(archive.extractfile("masked-traces/" + name).read())
        expected = json.load(archive.extractfile(sample.SNAPSHOT_NAME))["state"]
    replay_output = tmp_path / "replayed"
    replay = run_cli(tmp_path / "replay_home", "-b", backend, "-s", str(masked_inputs), "-E", "-O", "-o", "savepath=" + str(replay_output))
    assert replay.returncode == 0, replay.stderr
    actual = json.loads(next(replay_output.glob("qtop_json_*.json")).read_text())
    # Both raw input-key members and native masked filenames can be replayed directly.
    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    for index, source_archive in enumerate((raw, next(output.glob("qtop_sample_anonymous*.tar")))):
        original_archive = source_archive.read_bytes()
        archive_output = tmp_path / ("archive_replay_%s" % index)
        result = run_cli(
            tmp_path / ("archive_home_%s" % index),
            "-b",
            backend,
            "-s",
            str(source_archive),
            "-E",
            "-O",
            "-o",
            "savepath=" + str(archive_output),
            extra_env={"TMPDIR": str(workspaces)},
        )
        assert result.returncode == 0, result.stderr
        assert source_archive.read_bytes() == original_archive
        assert list(workspaces.glob("qtop-traces-*")) == []
        state = json.loads(next(archive_output.glob("qtop_json_*.json")).read_text())
        if index == 1:
            assert state == actual
        else:
            assert len(state["jobs"]) == len(actual["jobs"])
    # SGE synthesizes the literal Pending queue; it is not a source XML field.
    if backend == "sge":
        expected_jobs = {job["id"]: job for job in expected["jobs"]}
        for job in actual["jobs"]:
            if job["queue"] == "Pending":
                job["queue"] = expected_jobs[job["id"]]["queue"]
    for job in expected["jobs"]:  # masked traces hold no real dates
        job.pop("submit_time", None)
    named = {job.pop("name", "text_trace_0")[:11] for job in actual["jobs"]}  # placeholders, which the anonymous state leaves out
    assert named == {"text_trace_"} and actual["jobs"] == expected["jobs"]
    assert {node["domainname"]: (node["np"], node["core_job_map"]) for node in actual["nodes"]} == {
        node["domainname"]: (node["np"], node["core_job_map"]) for node in expected["nodes"]
    }


@pytest.mark.parametrize("flag", ("--raw-companion", "--masked-traces"))
@pytest.mark.parametrize("given", ((), ("-L", "-A")), ids=("alone", "without-e"))
def test_source_trace_flags_require_anonymous_capture_and_experimental(tmp_path, flag, given):
    result = run_cli(tmp_path / "home", flag, *given)
    assert result.returncode != 0
    assert "require -L -A -e" in result.stderr


def test_archive_source_selects_matching_pid_traces_with_cpu_details(tmp_path):
    source = ROOT / "tests/plugins/slurm_samples/cpu_allocations"
    archive_path = tmp_path / "captures.tar.gz"
    with tarfile.open(str(archive_path), "w:gz") as archive:
        for stem in ("squeue", "sinfo", "scontrol"):
            archive.add(str(source / (stem + ".txt")), arcname="frames/" + stem + "_123.txt")
        for stem in ("squeue", "sinfo"):
            archive.add(str(ROOT / "tests/plugins/slurm_samples/basic" / (stem + ".txt")), arcname="frames/" + stem + "_999.txt")
    expected = None
    for index, location in enumerate((source, archive_path, source / "squeue.txt")):
        output = tmp_path / ("out_%s" % index)
        result = run_cli(tmp_path / ("home_%s" % index), "-b", "slurm", "-s", str(location), "-E", "-O", "-o", "savepath=" + str(output))
        assert result.returncode == 0, result.stderr
        state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
        assert state["nodes"][0]["cpu_allocation_source"] == "scheduler"
        if expected is None:
            expected = state
        assert state == expected


def test_invalid_archive_source_fails_cleanly_and_cleans_workspace(tmp_path):
    archive = tmp_path / "broken.tar"
    archive.write_text("not a tarball")
    workspaces = tmp_path / "workspaces"
    workspaces.mkdir()
    result = run_cli(tmp_path / "home", "-b", "slurm", "-s", str(archive), "-O", "-o", "savepath=" + str(tmp_path / "output"), extra_env={"TMPDIR": str(workspaces)})
    assert result.returncode != 0
    assert "Cannot read scheduler trace archive" in result.stderr
    assert "Traceback" not in result.stderr
    assert list(workspaces.glob("qtop-traces-*")) == []


def test_malformed_source_remains_in_private_companion_and_is_omitted_from_masked_archive(tmp_path):
    inputs = tmp_path / "inputs"
    shutil.copytree(str(ROOT / "tests/plugins/slurm_samples/basic"), str(inputs))
    with (inputs / "squeue.txt").open("a") as stream:
        stream.write("private_alice private_node secret_partition malformed\n")
    original = (inputs / "squeue.txt").read_bytes()
    output = tmp_path / "output"
    result = run_cli(tmp_path / "home", "-b", "slurm", "-s", str(inputs), "-L", "-A", "-e", "--masked-traces", "--raw-companion", "-O", "-o", "savepath=" + str(output))
    assert result.returncode == 0, result.stderr
    with tarfile.open(str(next(output.glob("qtop_raw_traces_*.tar")))) as archive:
        assert archive.extractfile("squeue_file").read() == original
    with tarfile.open(str(next(output.glob("qtop_sample_anonymous*.tar")))) as archive:
        report = json.load(archive.extractfile("masked-traces/report.json"))
        assert report["omitted"] == ["squeue_file"]
        assert "masked-traces/squeue.txt" not in archive.getnames()
        for member in archive.getmembers():
            assert b"private_alice" not in archive.extractfile(member).read()


def test_raw_companion_survives_parser_failure(tmp_path):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    broken = b"<job_info>private_parser_failure"
    (inputs / "qstat.F.xml.stdout").write_bytes(broken)
    output = tmp_path / "output"
    result = run_cli(tmp_path / "home", "-b", "sge", "-s", str(inputs), "-L", "-A", "-e", "--raw-companion", "-O", "-o", "savepath=" + str(output))
    assert result.returncode != 0
    with tarfile.open(str(next(output.glob("qtop_raw_traces_*.tar")))) as archive:
        assert archive.extractfile("sge_file").read() == broken


def test_masked_details_and_array_ids_keep_source_structure():
    from qtop_py.core_source_trace import TraceMasker
    from qtop_py.plugins.slurm import SlurmBatchSystem

    mask = TraceMasker({"job": {"42": "100000"}, "node": {"node001": "n_anon_wn_0", "node002": "n_anon_wn_1"}})
    assert mask("42_[0-3%2]", "job") == "100000_[0-3%2]"
    assert mask("42_1", "job") == "100000_1"
    assert mask("42+1", "job") == "100000+1"
    backend = SlurmBatchSystem({}, {}, BackendOptions())
    _, text = backend.mask_source_trace("scontrol_file", "JobId=42 UserId=private_alice(999)\n   Nodes=node[001-002] CPU_IDs=0-3,7 Mem=12 GRES=gpu:h100:2\n", mask)
    assert "Nodes=n_anon_wn_0,n_anon_wn_1 CPU_IDs=0-3,7 Mem=12" in text
    assert "JobId=100000" in text
    assert "private_alice" not in text and "999" not in text and "h100" not in text


def test_json_traces_redact_unused_fields_and_keep_native_identifiers(tmp_path):
    from qtop_py.core_source_trace import TraceMasker
    from qtop_py.plugins.pbs import PBSBatchSystem

    backend = PBSBatchSystem({}, {}, BackendOptions())
    mask = TraceMasker({"job": {"17": "100000"}, "user": {"alice": "u_anon_user_0"}, "queue": {"batch": "q_anon_q_0"}})
    jobs = {
        "Jobs": {"17.private-server": {"Job_Owner": "alice@private-host", "Job_Name": "private-name", "queue": "batch", "job_state": "R", "secret": {"private-label": 7654321}}}
    }
    _, text = backend.mask_source_trace("qstat_file", json.dumps(jobs), mask)
    assert "private" not in text and "7654321" not in text and "alice" not in text
    result = json.loads(text)["Jobs"]["100000.server"]
    assert result["queue"] == "q_anon_q_0" and result["job_state"] == "R"
    # pragma: allowlist nextline secret - a fixture value the masking must hide
    queues = {"Queue": {"batch": {"state_count": "Running:1 Queued:2 Held:0", "enabled": True, "started": "True", "max_run": 12, "secret": "private-value"}}}
    _, text = backend.mask_source_trace("qstatq_file", json.dumps(queues), mask)
    assert "private" not in text
    assert json.loads(text)["Queue"]["q_anon_q_0"]["state_count"] == "Running:1 Queued:2 Held:0"
    queues["Queue"]["batch"]["enabled"] = {"private-label": "private-value"}
    with pytest.raises(ValueError):
        backend.mask_source_trace("qstatq_file", json.dumps(queues), mask)


@pytest.mark.parametrize("payload", ("<job_info><private_tag>secret</private_tag></job_info>", '<!DOCTYPE job_info [<!ENTITY secret "private">]><job_info>&secret;</job_info>'))
def test_unsupported_xml_traces_are_omitted_without_exception_details(tmp_path, payload):
    from qtop_py.core_source_trace import save_masked_traces
    from qtop_py.plugins.sge import SGEBatchSystem

    path = tmp_path / "private.xml"
    path.write_text(payload)
    archive = tmp_path / "masked.tar"
    with tarfile.open(str(archive), "w") as stream:
        save_masked_traces(stream, SGEBatchSystem({}, {}, BackendOptions()), {"sge_file": str(path)}, {})
    with tarfile.open(str(archive)) as stream:
        assert stream.getnames() == ["masked-traces/report.json"]
        report = stream.extractfile("masked-traces/report.json").read()
        assert b"private" not in report and b"secret" not in report
        assert json.loads(report)["omitted"] == ["sge_file"]


@pytest.mark.parametrize("backend", ("slurm", "pbs", "sge", "oar"))
@pytest.mark.parametrize("extended", (False, True))
def test_anonymous_archive_reproduces_state_and_rendering_without_originals(tmp_path, backend, extended):
    source = ROOT / "tests/plugins/slurm_samples/basic" if backend == "slurm" else ROOT / "qtop_py/contrib"
    inputs = tmp_path / "private_inputs"
    shutil.copytree(str(source), str(inputs))
    if backend == "slurm":
        with (inputs / "squeue.txt").open("a") as stream:
            stream.write("\nprivate_alice private_node secret_partition malformed\n")
    output = tmp_path / "private_output"
    output.mkdir()
    capture = run_cli(
        tmp_path / "capture_home",
        "-b",
        backend,
        "-s",
        str(inputs),
        "-LL" if extended else "-L",
        "-A",
        "-e",
        "--queue-nodes",
        "-E",
        "-O",
        "-F",
        "-T",
        "-r",
        "-c",
        "OFF",
        "-o",
        "sorting={'user_sort':['sort by core occupancy'],'reverse':True}",
        "-o",
        "savepath=" + str(output),
    )
    assert capture.returncode == 0, capture.stderr
    archive = next(output.glob("*.tar"))
    assert "private_operator" not in archive.name
    with tarfile.open(str(archive)) as saved:
        snapshot = json.load(saved.extractfile(sample.SNAPSHOT_NAME))
        names = saved.getnames()
        assert "qtop.log" not in names
        assert "qtopconf.yaml" not in names
        assert "qtop-effective-config.json" not in names
        assert ("helpfile.txt" in names) == extended
        assert bool("qtop_py/qtop.py" in names) == extended
        assert all(member.uid == 0 and member.gid == 0 and not member.uname and not member.gname for member in saved.getmembers())
        screen = saved.extractfile(next(name for name in names if name.endswith(".out"))).read().decode()
        for name in names:
            if name.endswith(".py"):
                continue
            data = saved.extractfile(name).read().decode()
            for private in ("private_alice", "private_node", "secret_partition", "private_operator", str(inputs), str(output)):
                assert private not in data
    assert json.loads(next(output.glob("qtop_json_*.json")).read_text()) == snapshot["state"]
    shutil.rmtree(str(inputs))
    replay_home = tmp_path / "replay_home"
    (replay_home / ".local/qtop").mkdir(parents=True)
    (replay_home / ".local/qtop/qtopconf.yaml").write_text("invalid configuration\n")
    replay_output = tmp_path / "replayed"
    replay_output.mkdir()
    replay = run_cli(replay_home, "--load-sample", str(archive), "-E", "-O", "-o", "savepath=" + str(replay_output))
    assert replay.returncode == 0, replay.stderr
    assert json.loads(next(replay_output.glob("qtop_json_*.json")).read_text()) == snapshot["state"]
    replay_screen = next(replay_output.glob("qtop_fullview_*.out")).read_text()

    # The wall-clock header changes; all cluster-dependent output must agree.
    def normalize(text):
        return re.sub(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", "TIME", text.replace("\r", "\n"))

    assert normalize(replay_screen) == normalize(screen)


def test_anonymization_preserves_array_job_links_and_removes_extra_node_fields():
    state = {
        "jobs": [{"id": "42", "user": "alice", "queue": "private", "state": "R"}],
        "queues": [{"name": "private", "running": 1, "queued": 0, "limit": "0", "state": "E"}],
        "nodes": [{"domainname": "private-node", "state": "-", "np": 2, "qname": ["private"], "core_job_map": {0: "42[7]"}, "comment": "private secret", "slurm_block": "rack-7"}],
    }
    masked, mappings = sample.anonymize_state(state)
    assert masked["nodes"][0]["core_job_map"]["0"] == masked["jobs"][0]["id"] + "[7]"
    assert masked["jobs"][0]["queue"] == masked["queues"][0]["name"] == masked["nodes"][0]["qname"][0]
    assert "comment" not in masked["nodes"][0]
    assert state["jobs"][0]["user"] == "alice"
    assert mappings["user"]["alice"] == masked["jobs"][0]["user"]
    assert masked["nodes"][0]["slurm_block"] == mappings["block"]["rack-7"] != "rack-7"
    bob = dict(state, jobs=[dict(state["jobs"][0], user="bob")])
    assert sample.anonymize_state(bob, mappings)[0]["jobs"][0]["user"] not in ("bob", masked["jobs"][0]["user"])  # the same names keep the same masks


@pytest.mark.parametrize("kind", ("missing", "invalid-json", "version", "symlink", "oversize"))
def test_invalid_snapshot_has_actionable_error(tmp_path, kind):
    archive = tmp_path / "broken.tar"
    data = b"bad json" if kind == "invalid-json" else b'{"format_version": 999}'
    with tarfile.open(str(archive), "w") as saved:
        member = tarfile.TarInfo("other.json" if kind == "missing" else sample.SNAPSHOT_NAME)
        if kind == "symlink":
            member.type = tarfile.SYMTYPE
            member.linkname = "/etc/passwd"
        elif kind == "oversize":
            member.type = tarfile.DIRTYPE
            member.size = 65 * 1024 * 1024
        else:
            member.size = len(data)
        saved.addfile(member, io.BytesIO(data) if member.isfile() else None)
    result = run_cli(tmp_path / "home", "--load-sample", str(archive), "-O")
    assert result.returncode == 1
    assert "Cannot load support snapshot" in result.stderr
    assert "Traceback" not in result.stderr


def test_schema_2_observations_replay_and_anonymize_without_original_identifiers(tmp_path):
    from tests.test_cluster_state import observation

    state = observation(cluster_id="prod-west")
    state["jobs"][0].update(id="4242", qid="slurm:prod-west:4242")
    state["nodes"][0].update(domainname="secret-node", qid="slurm:prod-west:secret-node", core_job_map={0: "4242"})
    state["queues"][0].update(qid="slurm:prod-west:" + state["queues"][0]["name"], owner="secret-owner")  # extra fields may hold names
    masked, _mappings = sample.anonymize_state(state)
    text = json.dumps(masked)
    assert not any(original in text for original in ("prod-west", "alice", "secret", "debug", "4242"))
    assert masked["schema_version"] == 2 and masked["source"]["backend"] == "slurm" and masked["jobs"][0]["kind"] == "job"
    prefix = "slurm:%s:" % masked["source"]["cluster_id"]
    job, node, queue = masked["jobs"][0], masked["nodes"][0], masked["queues"][0]
    assert (job["qid"], node["qid"], queue["qid"]) == (prefix + job["id"], prefix + node["domainname"], prefix + queue["name"])  # from masked parts
    assert "owner" not in queue
    assert node["core_job_map"] == {"0": job["id"]}  # references still resolve to the masked job
    assert validate_cluster_state(masked) is masked
    assert sample.anonymize_state(state)[0] == masked  # deterministic masking
    archive = tmp_path / "sample.tar"
    with tarfile.open(str(archive), "w") as saved:
        sample.add_json(saved, sample.SNAPSHOT_NAME, {"format_version": 1, "scheduler": "slurm", "state": masked, "config": {}, "options": {}})
    assert sample.load_snapshot(str(archive))["state"] == masked


def test_config_masking_translates_regexes_without_changing_control_strings():
    defaults = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    config = dict(defaults)
    config.update(
        {
            "savepath": "/private/place",
            "extract_info": {"user_details_cache": "private command"},
            "user_color_mappings": [{"R|alice": "Red"}],
            "filtering": [{"include_name_patterns": ["^private-"]}, {"include_queues": ["^state$"]}],
            "highlight": [{"or_include_user_pat": ["R|alice"]}],
        }
    )
    mappings = {"user": {"R": "u_anon_user_0", "alice": "u_anon_user_1"}, "node": {"private-node": "n_anon_wn_0"}, "queue": {"state": "q_anon_q_0"}}
    sanitized, omitted = sample.sanitize_config(config, mappings)
    assert sanitized["state_abbreviations"] == defaults["state_abbreviations"]
    assert sanitized["sorting"] == defaults["sorting"]
    assert sanitized["extract_info"] is None
    assert sanitized["savepath"] == defaults["savepath"]
    assert "extract_info" in omitted
    assert sanitized["filtering"] == [{"include_name_patterns": ["^n_anon_wn_0$"]}, {"include_queues": ["q_anon_q_0"]}]
    assert sanitized["highlight"] == [{"or_include_user_pat": ["^u_anon_user_0$", "^u_anon_user_1$"]}]
    assert sanitized["user_color_mappings"] == [{"^u_anon_user_0$": "Red"}, {"^u_anon_user_1$": "Red"}]
    assert config["savepath"] == "/private/place"


def test_every_setting_named_as_omitted_leaves_the_anonymous_config():
    names = sample.sanitize_config({}, {"user": {}, "node": {}, "queue": {}})[1]
    config = dict({name: "site-secret" for name in names}, queue_color_mappings=[{"^sho": "Red"}], filtering=[{"include_numbers": ["1"]}])
    sanitized, omitted = sample.sanitize_config(config, {"user": {}, "node": {}, "queue": {"short": "q0", "long": "q1"}})
    assert omitted == names and "site-secret" not in json.dumps(sanitized)
    assert not {name for name in names if "web" in name or "header" in name} & set(sanitized) and sanitized["schedulers"] == {}
    assert sanitized["queue_color_mappings"] == [{"^q0$": "Red"}] and sanitized["filtering"] == [{"include_numbers": ["1"]}]


def test_a_support_snapshot_from_a_newer_qtop_still_opens(tmp_path, caplog):
    """--load-sample reads tolerantly: what a newer release adds is ignored with a warning, not an error."""
    archive = tmp_path / "newer.tar"
    node = {"domainname": "n1", "state": "-", "np": 1, "qname": [], "core_job_map": {}, "cpu_allocation_source": "measured"}
    with tarfile.open(str(archive), "w") as saved:
        sample.add_json(
            saved,
            sample.SNAPSHOT_NAME,
            {
                "format_version": 1,
                "scheduler": "slurm",
                "state": {"jobs": [], "nodes": [node], "queues": [], "future_diagnostics": {"rows": 1}},
                "config": {},
                "options": {},
            },
        )
    with caplog.at_level("WARNING"):
        loaded = sample.load_snapshot(str(archive))
    assert "future_diagnostics" not in loaded["state"] and loaded["state"]["nodes"][0]["cpu_allocation_source"] == "none"
    assert "newer qtop" in caplog.text


def test_loading_disables_lookup_commands_from_archive(tmp_path):
    archive = tmp_path / "sample.tar"
    with tarfile.open(str(archive), "w") as saved:
        sample.add_json(
            saved,
            sample.SNAPSHOT_NAME,
            {
                "format_version": 1,
                "scheduler": "slurm",
                "state": {"jobs": [], "nodes": [], "queues": []},
                "config": {
                    "extract_info": {"user_details_cache": "private command"},
                    "experimental_web_host": "0.0.0.0",
                    "experimental_web_port": 8181,
                    "experimental_web_public": True,
                },
                "options": {"GET_GECOS": True, "SHOW_GROUPS": True},
            },
        )
    loaded = sample.load_snapshot(str(archive))
    assert loaded["config"]["extract_info"] is None
    assert "experimental_web_host" not in loaded["config"]
    assert "experimental_web_port" not in loaded["config"]
    assert "experimental_web_public" not in loaded["config"]
    assert loaded["options"]["GET_GECOS"] is False
    assert loaded["options"]["SHOW_GROUPS"] is False


def test_live_capture_replays_without_pid_filename_repair(tmp_path):
    commands = tmp_path / "bin"
    commands.mkdir()
    fixture = ROOT / "tests/plugins/slurm_samples/basic"
    for command, filename in (("squeue", "squeue.txt"), ("sinfo", "sinfo.txt")):
        executable = commands / command
        executable.write_text("#!/bin/sh\ncat " + shlex.quote(str(fixture / filename)) + "\n")
        executable.chmod(0o755)
    output = tmp_path / "capture"
    output.mkdir()
    capture = run_cli(
        tmp_path / "capture_home",
        "-b",
        "slurm",
        "-L",
        "-A",
        "-e",
        "-d",
        "-E",
        "-O",
        "-o",
        "savepath=" + str(output),
        extra_env={"PATH": str(commands) + os.pathsep + os.environ.get("PATH", "")},
    )
    assert capture.returncode == 0, capture.stderr
    log = (tmp_path / "capture_home/.local/qtop/logs/qtop.log").read_text()
    logged_commands = [line.split("Trace collection command: ", 1)[1] for line in log.splitlines() if "Trace collection command: " in line]
    assert any("squeue " in command and " > " in command for command in logged_commands)
    assert any("sinfo " in command and " > " in command for command in logged_commands)
    expected = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    archive = next(output.glob("*.tar"))
    shutil.rmtree(str(commands))
    replayed = tmp_path / "replayed"
    replayed.mkdir()
    replay = run_cli(tmp_path / "replay_home", "--load-sample", str(archive), "-E", "-O", "-o", "savepath=" + str(replayed))
    assert replay.returncode == 0, replay.stderr
    assert json.loads(next(replayed.glob("qtop_json_*.json")).read_text()) == expected


@pytest.mark.parametrize("anonymous", [False, True])
@pytest.mark.parametrize("sample_name", ["cpu_allocations", "arrays_and_het"])
def test_slurm_cpu_details_and_resources_survive_snapshot_replay(tmp_path, anonymous, sample_name):
    source = ROOT / "tests/plugins/slurm_samples" / sample_name
    output = tmp_path / "captured"
    output.mkdir()
    flags = ["-A", "-e"] if anonymous else []
    captured = run_cli(tmp_path / "capture_home", "-b", "slurm", "-s", str(source), "-L", "-E", "-O", "-o", "savepath=" + str(output), *flags)
    assert captured.returncode == 0, captured.stderr
    expected = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    assert expected["nodes"][0]["cpu_allocation_source"] == "scheduler"
    if sample_name == "cpu_allocations":
        assert any(queue["state"] == "drain" for queue in expected["queues"])
    assert ("slurm_tres_alloc" in expected["jobs"][0]) is not anonymous
    archive = next(output.glob("*.tar"))
    replayed = tmp_path / "replayed"
    replayed.mkdir()
    if anonymous:
        replay_args = ["--load-sample", str(archive)]
    else:
        inputs = tmp_path / "inputs"
        inputs.mkdir()
        with tarfile.open(str(archive)) as stream:
            for filename in ("squeue.txt", "sinfo.txt", "scontrol.txt"):
                with stream.extractfile(filename) as member:
                    (inputs / filename).write_bytes(member.read())
        replay_args = ["-b", "slurm", "-s", str(inputs)]
    result = run_cli(tmp_path / "replay_home", *replay_args, "-E", "-O", "-o", "savepath=" + str(replayed))
    assert result.returncode == 0, result.stderr
    assert json.loads(next(replayed.glob("qtop_json_*.json")).read_text()) == expected
    assert "scheduler CPU IDs" in next(replayed.glob("qtop_fullview_*.out")).read_text()


def test_anonymized_slurm_parent_and_child_ids_remain_consistent():

    from qtop_py.plugins.slurm import SlurmBatchSystem

    source = ROOT / "tests/plugins/slurm_samples/arrays_and_het"
    files = {name + "_file": str(source / (name + ".txt")) for name in ("squeue", "sinfo", "scontrol")}
    options = BackendOptions()
    original = SlurmBatchSystem(files, {}, options).get_cluster_state(options)
    masked, mappings = sample.anonymize_state(original)
    array_parents = set()
    het_parents = set()
    ids = {job["id"] for job in masked["jobs"]}
    for old, job in zip(original["jobs"], masked["jobs"]):
        if "slurm_array_job_id" in job:
            parent = job["slurm_array_job_id"]
            array_parents.add(parent)
            assert parent != "101"
            assert job["id"] == parent + "_" + job["slurm_array_task_id"]
            assert job["slurm_array_task_id"] == old["slurm_array_task_id"]
        else:
            parent = job["slurm_het_job_id"]
            het_parents.add(parent)
            assert parent != "201"
            assert job["id"] == parent + "+" + job["slurm_het_job_offset"]
        assert job["id"] == mappings["job"][old["id"]]
    assert len(array_parents) == len(het_parents) == 1
    assert array_parents != het_parents
    assert all(job in ids for node in masked["nodes"] for job in node["core_job_map"].values())
    assert sample.validate_cluster_state(masked) == masked


@pytest.mark.parametrize("anonymous", [False, True])
def test_slurm_shared_cpus_and_partition_memberships_survive_cli_replay(tmp_path, anonymous):
    inputs = tmp_path / "inputs"
    inputs.mkdir()
    (inputs / "squeue.txt").write_text("1|alice|R|batch|4|node1\n2|bob|R|batch|4|node1\n3|carol|PD|batch,gpu|1|(Priority)\n")
    (inputs / "sinfo.txt").write_text("node1|batch|mix|4\nnode1|gpu|mix|4\n")
    output = tmp_path / "captured"
    output.mkdir()
    captured = run_cli(
        tmp_path / "capture_home", "-b", "slurm", "-s", str(inputs), "-L", "-E", "-O", "-c", "OFF", "-o", "savepath=" + str(output), *(["-A", "-e"] if anonymous else ["-e"])
    )
    assert captured.returncode == 0, captured.stderr
    state = json.loads(next(output.glob("qtop_json_*.json")).read_text())
    frame = next(output.glob("qtop_fullview_*.out")).read_text()
    assert "3=2+1+0 jobs" in frame
    assert "global job counts are unique" in frame
    assert "omits 4 shared/excess CPU assignments" in frame
    assert state["nodes"][0]["state"] == "b"
    assert len(state["nodes"][0]["slurm_job_ids"]) == 2
    assert [queue["queued"] for queue in state["queues"]] == [1, 1]
    if not anonymous:
        assert "batch: 2 + 1" in frame and "gpu: 0 + 1" in frame
    else:
        replayed = tmp_path / "replayed"
        replayed.mkdir()
        result = run_cli(tmp_path / "replay_home", "--load-sample", str(next(output.glob("*.tar"))), "-E", "-O", "-c", "OFF", "-o", "savepath=" + str(replayed))
        assert result.returncode == 0, result.stderr
        assert json.loads(next(replayed.glob("qtop_json_*.json")).read_text()) == state
        replay_frame = next(replayed.glob("qtop_fullview_*.out")).read_text()
        assert "3=2+1+0 jobs" in replay_frame and "omits 4 shared/excess CPU assignments" in replay_frame


def test_user_id_ranking_travels_with_anonymized_samples(tmp_path):
    """A capture taken with a non-default ranking must re-render identically on a host using the default."""
    source = ROOT / "tests/plugins/slurm_samples/basic"
    capture_home = tmp_path / "capture_home"
    (capture_home / ".local/qtop").mkdir(parents=True)
    (capture_home / ".local/qtop/qtopconf.yaml").write_text("user_id_ranking:\n  - R+Q\n  - name_asc\n")
    output = tmp_path / "out"

    def screen(result):
        assert result.returncode == 0, result.stderr
        start = result.stdout.index("Worker Nodes occupancy")
        return re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d|\S*qtop\S*\.(log|tar)\S*", "", result.stdout[start:])

    captured = screen(run_cli(capture_home, "-b", "slurm", "-s", str(source), "-L", "-A", "-e", "-c", "OFF", "-F", "-o", "savepath=" + str(output)))
    archive = next(output.glob("qtop_sample_anonymous*.tar"))
    reloaded = screen(run_cli(tmp_path / "default_home", "--load-sample", str(archive), "-c", "OFF", "-F"))
    (capture_home / ".local/qtop/qtopconf.yaml").write_text("user_id_ranking:\n  - R+Q\n  - name_desc\n")
    other_order = screen(run_cli(capture_home, "-b", "slurm", "-s", str(source), "-L", "-A", "-e", "-c", "OFF", "-F", "-o", "savepath=" + str(tmp_path / "out2")))

    assert reloaded == captured
    assert other_order != captured


@pytest.mark.parametrize("parent_present", [False, True])
@pytest.mark.parametrize("parent_id", ["private-parent", "private-parent[private-label]"])
def test_beta1_parent_references_anonymize_and_replay(tmp_path, parent_present, parent_id):
    from tests.test_cluster_state import observation

    state = observation()
    state.update(schema_version=3, schema_revision="beta1")
    child = state["jobs"][0]
    child["parent_qid"] = "slurm:cluster-a:" + parent_id
    if parent_present:
        state["jobs"].append(dict(child, id=parent_id, qid=child["parent_qid"]))
        state["jobs"][1].pop("parent_qid")
    masked, mappings = sample.anonymize_state(state)
    assert not any(secret in json.dumps(masked) for secret in ("private", "cluster-a", "alice"))
    prefix = "slurm:%s:" % masked["source"]["cluster_id"]
    assert masked["jobs"][0]["parent_qid"] == prefix + mappings["job"][parent_id]
    if parent_present:
        assert masked["jobs"][0]["parent_qid"] == masked["jobs"][1]["qid"]
    assert len(masked["jobs"]) == len(state["jobs"])
    assert validate_cluster_state(masked) is masked
    assert sample.anonymize_state(state)[0] == masked
    archive = tmp_path / "beta1.tar"
    with tarfile.open(str(archive), "w") as saved:
        sample.add_json(saved, sample.SNAPSHOT_NAME, {"format_version": 1, "scheduler": "slurm", "state": masked, "config": {}, "options": {}})
    assert sample.load_snapshot(str(archive))["state"] == masked


@pytest.mark.parametrize(
    "scheduler, key, text",
    [
        pytest.param("slurm", "scontrol_file", "field" * 5000, id="slurm-missing-equals"),
        pytest.param("pbs", "pbsnodes_file", "node1\n     jobs = " + "1" * 20000, id="pbs-missing-core-job-separator"),
        pytest.param("oar", "oarnodes_s_file", "node1: " + " " * 20000 + "Alive extra", id="oar-extra-value"),
    ],
)
def test_masked_traces_reject_long_malformed_fields(scheduler, key, text):
    from qtop_py.core_source_trace import TraceMasker
    from qtop_py.plugins.oar import OARBatchSystem
    from qtop_py.plugins.pbs import PBSBatchSystem
    from qtop_py.plugins.slurm import SlurmBatchSystem

    backend = {"oar": OARBatchSystem, "pbs": PBSBatchSystem, "slurm": SlurmBatchSystem}[scheduler]({}, {}, BackendOptions())
    with pytest.raises(ValueError):
        backend.mask_source_trace(key, text, TraceMasker({}))


def test_slurm_json_raw_and_anonymized_archives_replay_without_live_commands(tmp_path):
    source = ROOT / "tests/plugins/slurm_json_samples/v0.0.43"
    output = tmp_path / "raw-output"
    raw = run_cli(tmp_path / "raw-home", "-b", "slurm_json", "-s", str(source), "-L", "-E", "-O", "-o", "savepath=" + str(output))
    assert raw.returncode == 0, raw.stderr
    archive = next(output.glob("*.tar"))
    original = archive.read_bytes()
    replayed = tmp_path / "raw-replayed"
    replay = run_cli(tmp_path / "raw-replay-home", "-b", "slurm_json", "-s", str(archive), "-E", "-O", "-o", "savepath=" + str(replayed))
    assert replay.returncode == 0, replay.stderr
    assert archive.read_bytes() == original
    assert json.loads(next(output.glob("qtop_json*.json")).read_text()) == json.loads(next(replayed.glob("qtop_json*.json")).read_text())
    masked_output = tmp_path / "masked-output"
    masked = run_cli(
        tmp_path / "masked-home", "-b", "slurm_json", "-s", str(source), "-L", "-A", "-e", "--masked-traces", "--raw-companion", "-O", "-o", "savepath=" + str(masked_output)
    )
    assert masked.returncode == 0, masked.stderr
    safe_archive = next(masked_output.glob("qtop_sample_anonymous*.tar"))
    snapshot = sample.load_snapshot(str(safe_archive))
    assert snapshot["scheduler"] == "slurm_json"
    assert not any(word in json.dumps(snapshot["state"]) for word in ("alice", "bob", "node01", "a100"))
    with tarfile.open(str(safe_archive)) as contents:
        report = json.load(contents.extractfile("masked-traces/report.json"))
        assert report["included"] == []
        assert set(report["omitted"]) == {"jobs_json", "nodes_json", "partitions_json"}
    replay = run_cli(tmp_path / "masked-replay-home", "--load-sample", str(safe_archive))
    assert replay.returncode == 0, replay.stderr
    assert "alice" not in replay.stdout and "node01" not in replay.stdout


def test_clipped_queue_layout_survives_portable_capture_and_replay(tmp_path):
    source = ROOT / "tests/plugins/slurm_samples/cpu_allocations"
    output = tmp_path / "capture"
    captured = run_cli(
        tmp_path / "home", "-b", "slurm", "-s", str(source), "--no-wrap-queues", "-L", "-A", "-e", "-E", "-O", "-o", "term_size=[30,40]", "-o", "savepath=" + str(output)
    )
    assert captured.returncode == 0, captured.stderr
    archive = next(output.glob("*.tar"))
    saved = sample.load_snapshot(str(archive))
    assert saved["options"]["NO_WRAP_QUEUES"] is True
    assert len(saved["state"]["queues"]) > 1
    replay_output = tmp_path / "replay"
    replayed = run_cli(tmp_path / "replay_home", "--load-sample", str(archive), "-E", "-O", "-o", "savepath=" + str(replay_output))
    assert replayed.returncode == 0, replayed.stderr
    queue_lines = []
    for directory in (output, replay_output):
        frame = next(directory.glob("qtop_fullview_*.out")).read_text()
        line = next(line for line in frame.splitlines() if line.startswith("Queueing"))
        assert len(line) <= 40
        queue_lines.append(line)
        assert json.loads(next(directory.glob("qtop_json_*.json")).read_text())["queues"] == saved["state"]["queues"]
    assert queue_lines[0] == queue_lines[1]
