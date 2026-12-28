## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""--capacity-check, --capex-check, --opex-check and --gpu-only."""

import re

import pytest
from support import ROOT, run_cli

from qtop_py import metrics
from qtop_py.checks import NOTHING_FREE, capacity, capex, opex, resource_use, summary
from qtop_py.plugins.slurm import SlurmBatchSystem

KUBERNETES = ["-b", "kubernetes", "-s", str(ROOT / "tests/plugins/kubernetes_samples/basic")]
FULL = ["-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/rack_draining")]


def node(state, cpus, jobs, gpus=0, used=0):
    record = {"domainname": "n", "np": str(cpus), "state": state, "core_job_map": {str(core): "1" for core in range(jobs)}}
    fields = (("gpu_configured", gpus), ("gpu_used", used))
    return dict(record, **{name: [{"type": "a100", "count": count}, {"type": "a100", "mig_profile": "1g", "count": 7}] for name, count in fields if gpus})


def cluster(*nodes, queued=2):
    return {"jobs": [], "nodes": list(nodes), "queues": [{"name": "q", "running": 1, "queued": queued}]}


def test_every_installed_cpu_and_accelerator_is_counted_once():
    state = cluster(node("-", 8, 2, 4, 1), node("j", 8, 8, 4, 1), node("d", 8, 0, 4, 0), node("d", 8, 3))
    assert resource_use(state, None) == {
        "CPUs": {"allocated": 13, "free": 6, "out of reach": 0, "unavailable": 13},
        "accelerators": {"allocated": 2, "free": 3, "out of reach": 3, "unavailable": 4},
    }
    assert opex(state, None)[0] == "CPUs: 19 in service, 68.4% ?, 31.6% idle\naccelerators: 8 in service, 25.0% ?, 75.0% idle"


def test_a_node_that_only_the_scheduler_mark_calls_unavailable_is_never_free():
    state = cluster(dict(node("-", 8, 0), slurm_node_state="IDLE+NOT_RESPONDING"))
    assert capacity(state, None)[1] == 0 and capacity(state, SlurmBatchSystem) == ("nothing free (CPUs): 0 of 8 CPUs free; 2 jobs waiting", NOTHING_FREE)
    assert "100.0% unavailable" in capex(state, SlurmBatchSystem)[0] and opex(state, SlurmBatchSystem)[0] == "CPUs: 0 in service, 0.0% idle"
    totals = summary(state, SlurmBatchSystem)
    assert (totals["nodes"]["unavailable"], totals["cpus"]["unavailable"]) == (1, 8)
    assert 'qtop_nodes{tier="unavailable"} 1' in metrics.render(state, SlurmBatchSystem)


def test_capacity_tells_what_is_missing_and_sets_the_exit_status():
    assert capacity(cluster(node("-", 8, 2, 4, 1)), None) == ("free: 6 of 8 CPUs free, 3 of 4 accelerators free; 2 jobs waiting", 0)
    assert capacity(cluster(node("-", 8, 2, 4, 4)), None) == ("nothing free (accelerators): 6 of 8 CPUs free, 0 of 4 accelerators free; 2 jobs waiting", NOTHING_FREE)
    assert capacity(cluster(), None) == ("unknown: no CPU counts reported; 2 jobs waiting", NOTHING_FREE)
    assert capex(cluster(), None) == ("no CPU counts reported", 0)


def test_the_web_summary_holds_totals_and_no_names():
    totals = summary(cluster(node("-", 8, 2, 4, 1), node("d", 8, 0)), None)
    updated = totals.pop("updated_utc")
    assert re.match(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$", updated)
    assert totals == {
        "nodes": {"free": 0, "partial": 1, "full": 0, "reserved": 0, "unavailable": 1},
        "jobs": {"running": 1, "queued": 2},
        "cpus": {"allocated": 2, "free": 6, "out_of_reach": 0, "unavailable": 8},
        "accelerators": {"allocated": 1, "free": 3, "out_of_reach": 0, "unavailable": 0},
    }


def test_opex_names_the_largest_queues_and_leaves_out_what_idles_on_down_nodes():
    down, up = node("d", 8, 1), node("-", 16, 9, 5, 4)
    up["core_job_map"] = {str(core): str(core) for core in range(9)}  # jobs 0 to 6 have queues q0 to q6, 7 and 8 are not listed
    up["gpu_bindings"] = [{"job_id": job_id, "type": "a100", "count": 1} for job_id in "008"] + [{"job_id": "0", "type": "a100", "mig_profile": "1g", "count": 5}]
    state = dict(cluster(down, up), jobs=[{"id": str(number), "user": "a", "state": "R", "queue": "q%d" % number} for number in range(7)])
    assert opex(state, None) == (
        "CPUs: 17 in service, 11.8% ?, 11.8% q1, 5.9% q0, 5.9% q2, 5.9% q3, 17.6% other queues, 41.2% idle\naccelerators: 5 in service, 40.0% ?, 40.0% q0, 20.0% idle",
        0,
    )
    assert opex(cluster(), None) == ("no CPU counts reported", 0)


@pytest.mark.parametrize(
    "args, status", (([*KUBERNETES, "--capacity-check"], 0), ([*KUBERNETES, "--capex-check"], 0), ([*KUBERNETES, "--opex-check"], 0), ([*FULL, "--capacity-check"], NOTHING_FREE))
)
def test_checks_print_only_their_answer_as_the_user_guide_shows(tmp_path, args, status):
    done = run_cli(tmp_path, "qtop_py.qtop", *args, "-o", "savepath=%s" % (tmp_path / "out"))
    assert done.returncode == status, done.stderr
    assert done.stdout.count("\n") == (1 if "--capacity-check" in args else 2)
    guide = (ROOT / "docs/documentation.md").read_text(encoding="utf-8")
    assert status or args[-1] + "\n" + done.stdout in guide


@pytest.mark.parametrize("flags", (["--capacity-check", "-w"], ["--capex-check", "-R", "1200"], ["--json", "--capex-check"], ["--opex-check", "--capex-check"]))
def test_a_check_is_one_answer(tmp_path, flags):
    assert run_cli(tmp_path, "qtop_py.qtop", *KUBERNETES, *flags).returncode == 2


@pytest.mark.parametrize("flags, shown", ((["--gpu-only"], 4), (["--filter", "accel:TPU,h100"], 2), (["--filter", "!accel:any"], 0), (["--gpu-only", "--filter", "node:mig"], 1)))
def test_gpu_only_and_accel_choose_nodes_by_their_accelerators(tmp_path, flags, shown):
    done = run_cli(tmp_path, "qtop_py.qtop", *KUBERNETES, *flags, "-c", "OFF", "-o", "savepath=%s" % (tmp_path / "out"))
    assert done.returncode == 0, done.stderr
    matrix = done.stdout.split("Worker Nodes occupancy", 1)[1].split("User accounts", 1)[0]
    assert len(re.findall(r"^ *(?:gpu|tpu)-\S+\|", matrix, re.M)) == shown
