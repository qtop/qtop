## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for the Prometheus textfile output (--metrics-out, python -m qtop_py.metrics)."""

import json
import os
import re
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from qtop_py import metrics
from qtop_py.plugins.slurm import SlurmBatchSystem

ROOT = Path(__file__).resolve().parents[1]
# One sample line of the text exposition format 0.0.4: name, optional labels, value, and no timestamp.
SAMPLE_LINE = re.compile(r'[a-zA-Z_:][a-zA-Z0-9_:]*(\{[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\.)*"(,[a-zA-Z_][a-zA-Z0-9_]*="(?:[^"\\\n]|\\.)*")*\})? -?[0-9.e+-]+')


def gpu(count, indices=None, profile=None, gpu_type="a100", **extra):
    return dict({"type": gpu_type, "count": count, "device_indices": indices, "mig_profile": profile, "parent_gpu_uuid": None}, **extra)


STATE = {
    "jobs": [
        {"id": "101", "user": "alice", "state": "R", "queue": "gpu"},
        {"id": "ml/train-0", "user": "ml", "state": "R", "queue": "gpu"},
        {"id": "103", "user": 'o"dd\\name', "state": "PD", "queue": "gpu"},
    ],
    "nodes": [
        {
            "domainname": "gpu01",
            "np": 4,
            "state": "b",
            "qname": ["gpu"],
            "core_job_map": {0: "101", 1: "101"},
            "gpu_configured": [gpu(4, [0, 1, 2, 3]), gpu(2, None, "1g.10gb")],
            "gpu_used": [gpu(2, [0, 1])],
            "gpu_bindings": [gpu(2, [0, 1], job_id="101"), gpu(1, None, "1g.10gb", job_id="ml/train-0")],
        },
        {"domainname": "cpu01", "np": 8, "state": "d", "qname": ["cpu"], "core_job_map": {}},
    ],
    "queues": [{"name": "gpu", "limit": "--", "queued": 1, "running": 2, "state": "-"}],
}


def lines(text):
    return [line for line in text.splitlines() if not line.startswith("#")]


def test_every_line_is_valid_exposition_text_without_timestamps():
    text = metrics.render(STATE, now=1.5, users=True)
    assert text.endswith("\n")
    for line in lines(text):
        assert SAMPLE_LINE.fullmatch(line), line
    names = [line.split()[2] for line in text.splitlines() if line.startswith("# TYPE")]
    assert len(names) == len(set(names)) and set(names) <= set(metrics.METRICS)
    assert "qtop_last_collection_timestamp_seconds 1.5" in text


def test_labels_follow_dcgm_exporter_so_promql_joins_device_telemetry():
    text = metrics.render(STATE, SlurmBatchSystem, now=0)
    assert 'qtop_info{scheduler="slurm",version="%s"} 1' % metrics.__version__ in text
    assert 'qtop_accelerator_allocated{Hostname="gpu01",gpu="0",hpc_job="101",kind="gpu"} 1' in text
    assert 'qtop_accelerator_allocated{Hostname="gpu01",gpu="1",hpc_job="101",kind="gpu"} 1' in text
    assert 'qtop_job_accelerators{Hostname="gpu01",hpc_job="101",kind="gpu",type="a100"} 2' in text
    # A Kubernetes namespace/pod ID also gets dcgm-exporter's namespace and pod labels; a MIG slice has no device index.
    assert 'qtop_job_accelerators{Hostname="gpu01",hpc_job="ml/train-0",namespace="ml",pod="train-0",kind="gpu",type="a100",mig_profile="1g.10gb"} 1' in text
    assert "ml/train-0" not in "".join(line for line in lines(text) if line.startswith("qtop_accelerator_allocated"))
    assert 'qtop_node_accelerators{Hostname="gpu01",kind="gpu",type="a100",mig_profile="1g.10gb"} 2' in text
    assert 'qtop_node_accelerators_allocated{Hostname="gpu01",kind="gpu",type="a100"} 2' in text


def test_nodes_carry_the_node_state_bg_tiers_and_queues_their_job_counts():
    text = metrics.render(dict(STATE, source={"backend": "pbs", "cluster_id": "c"}), now=0)
    assert 'qtop_info{scheduler="pbs"' in text
    assert 'qtop_node_tier{Hostname="gpu01",tier="partial",state="b"} 1' in text
    assert 'qtop_node_tier{Hostname="cpu01",tier="unavailable",state="d"} 1' in text
    assert ['qtop_nodes{tier="%s"} %d' % pair for pair in zip(metrics.TIERS, (0, 1, 0, 0, 1))] == [line for line in lines(text) if line.startswith("qtop_nodes{")]
    assert 'qtop_node_cpus_allocated{Hostname="gpu01"} 2' in text and 'qtop_node_cpus{Hostname="cpu01"} 8' in text
    assert 'qtop_queue_jobs{queue="gpu",state="running"} 2' in text and 'qtop_queue_jobs{queue="gpu",state="queued"} 1' in text


def test_user_names_appear_only_when_asked_and_are_escaped():
    assert "alice" not in metrics.render(STATE, now=0) and "qtop_user_jobs" not in metrics.render(STATE, now=0)
    text = metrics.render(STATE, now=0, users=True)
    assert 'qtop_user_jobs{user="o\\"dd\\\\name",state="PD"} 1' in text
    assert 'qtop_accelerator_allocated{Hostname="gpu01",gpu="0",hpc_job="101",user="alice",kind="gpu"} 1' in text
    assert 'qtop_job_accelerators{Hostname="gpu01",hpc_job="101",user="alice",kind="gpu",type="a100"} 2' in text
    assert metrics.escape("a\nb") == "a\\nb"


def test_textfile_is_replaced_atomically_world_readable_and_never_through_a_symlink(tmp_path):
    target = tmp_path / "victim"
    target.write_text("keep")
    path = tmp_path / "qtop.prom"
    os.symlink(str(target), str(path))
    metrics.write_textfile("qtop_up 1\n", str(path))
    assert target.read_text() == "keep" and not path.is_symlink() and path.read_text() == "qtop_up 1\n"
    assert stat.S_IMODE(path.stat().st_mode) == 0o644
    assert sorted(p.name for p in tmp_path.iterdir()) == ["qtop.prom", "victim"]  # no .part file left


def test_a_textfile_that_cannot_be_put_in_place_leaves_no_part_behind(tmp_path, monkeypatch):
    def refuse(partial, path):
        assert os.path.dirname(partial) == str(tmp_path) and partial.endswith(".part")  # a rename is atomic only within one directory's filesystem
        raise OSError("refused")

    monkeypatch.setattr(metrics.os, "replace", refuse)
    with pytest.raises(OSError, match="refused"):
        metrics.write_textfile("qtop_up 1\n", str(tmp_path / "qtop.prom"))
    assert not list(tmp_path.iterdir())


def test_the_module_writes_a_file_and_names_users_only_when_asked(tmp_path, capsys):
    export, out = tmp_path / "export.json", tmp_path / "qtop.prom"
    export.write_text(json.dumps(dict(STATE, nodes=[])))
    assert metrics.main([str(export)]) == 0 and "alice" not in capsys.readouterr().out
    assert metrics.main([str(export), "--users", "-b", "slurm", "-o", str(out)]) == 0 and not capsys.readouterr().out
    assert 'qtop_user_jobs{user="alice",state="R"} 1' in out.read_text() and 'qtop_info{scheduler="slurm"' in out.read_text()


def test_metrics_out_writes_after_a_poll_and_the_module_converts_exports(tmp_path):
    env = dict(os.environ, HOME=str(tmp_path), PYTHONPATH=str(ROOT))
    env.pop("QTOP_SCHEDULER", None)
    sample = ROOT / "tests/plugins/slurm_samples/rack_draining"
    out = tmp_path / "out"
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(sample), "-O", "-E", "-o", "savepath=" + str(out), "--metrics-out", "qtop.prom"]
    result = subprocess.run(command, cwd=str(tmp_path), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert result.returncode == 0, result.stderr
    text = (tmp_path / "qtop.prom").read_text()  # relative to where qtop was started, not its working directory
    assert 'qtop_nodes{tier="unavailable"} 1' in text and 'qtop_info{scheduler="slurm"' in text
    export = next(out.glob("qtop_json_*.json"))
    converted = subprocess.run(
        [sys.executable, "-m", "qtop_py.metrics", str(export), "-b", "slurm"], cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True
    )
    assert converted.returncode == 0, converted.stderr
    strip = re.compile(r"^qtop_last_collection_timestamp_seconds .*$", re.M)
    assert strip.sub("", converted.stdout) == strip.sub("", text)
    assert json.loads(export.read_text())["nodes"]  # the export itself is unchanged by --metrics-out


def test_the_grafana_dashboard_queries_only_metrics_qtop_writes():
    dashboard = json.loads((ROOT / "docs/grafana/qtop-dcgm.json").read_text())
    expressions = [target["expr"] for panel in dashboard["panels"] for target in panel["targets"]]
    used = {name for expr in expressions for name in re.findall(r"\bqtop_[a-z_]+", expr)}
    assert used and used <= set(metrics.METRICS)
    assert any("DCGM_FI_DEV_GPU_UTIL" in expr and "on (Hostname, gpu)" in expr for expr in expressions)


def test_help_names_what_each_value_measures():
    """Scheduler CPUs may be threads, slots or OAR resources; allocations are not measured utilization."""
    help_text = dict((name, text) for name, (_, text) in metrics.METRICS.items())
    assert "core" not in help_text["qtop_node_cpus"] and "0 if not reported" in help_text["qtop_node_cpus"]
    assert "estimated" in help_text["qtop_node_cpus_allocated"] and "?" in help_text["qtop_node_cpus_allocated"]
    assert "allocated" in help_text["qtop_node_accelerators_allocated"] and "in use" not in help_text["qtop_node_accelerators_allocated"]
    assert "known index" in help_text["qtop_accelerator_allocated"]


@pytest.mark.parametrize("text", (None, "junk", "{}"))
def test_an_unreadable_export_is_named_without_a_traceback(text, tmp_path, capsys):
    export = tmp_path / "export.json"
    if text is not None:
        export.write_text(text, encoding="utf-8")
    with pytest.raises(SystemExit) as stopped:
        metrics.main([str(export)])
    assert stopped.value.code == 2 and "cannot read %s: " % export in capsys.readouterr().err


@pytest.mark.parametrize(
    ("backend", "counts", "expected"),
    (
        ("slurm", {}, True),
        ("slurm_json", {"all_partitions": 1}, True),
        ("slurm", {"rejected_squeue_rows": 2}, False),
        ("slurm", {"jobs_with_missing_nodes": 1}, False),
        ("pbs", {}, None),
        (None, {}, None),
    ),
)
def test_complete_tells_a_lost_record_from_one_nobody_counts(backend, counts, expected):
    state = dict(STATE, slurm_diagnostics=counts) if counts else STATE
    assert metrics.complete(state, metrics.find_backend(backend)) is expected
