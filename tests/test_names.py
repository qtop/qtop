## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""--name-map: --json and --metrics-out under other names, and tables that are refused."""

import json

import pytest
from support import ROOT, run_cli

from qtop_py import metrics, names
from qtop_py.core_errors import OperationalError
from qtop_py.schedulers.registry import discover_qtop_batch_systems

SCHEMA = str(ROOT / "schema/cluster-state.schema.json")
SAMPLE = ("-b", "slurm", "-s", str(ROOT / "tests/plugins/slurm_samples/h100nvl"))


def table(tmp_path, text):
    path = tmp_path / "names.yaml"
    path.write_text(text, encoding="utf-8")
    return str(path)


def test_json_and_metrics_take_the_shipped_names(tmp_path):
    shown = run_cli(tmp_path, "qtop_py.qtop", *(SAMPLE + ("--json", "--metrics-out", str(tmp_path / "q.prom"), "--name-map", "opentelemetry")))
    state = json.loads(shown.stdout)
    assert state["jobs"][0]["qtop.job.id"] == "401" and state["jobs"][0]["user.name"] == "alice"
    assert state["nodes"][0]["host.name"] == "h100nvl01" and "np" not in state["nodes"][0]
    text = (tmp_path / "q.prom").read_text(encoding="utf-8")
    assert '\nqtop_node_gpus{host_name="h100nvl01",kind="gpu",type="h100nvl"} 4\n' in text and "# TYPE qtop_node_gpus gauge" in text
    assert 'qtop_node_state="b"' in text and "Hostname=" not in text


def test_a_table_of_your_own_changes_only_what_it_lists(tmp_path):
    own = names.load(table(tmp_path, "job.id: 'slurm.job.id'\nqtop_node_tier.state: node_state\n"), SCHEMA)
    assert names.rename({"jobs": [{"id": "1", "user": "a"}], "nodes": [], "queues": []}, own) == {"jobs": [{"slurm.job.id": "1", "user": "a"}], "nodes": [], "queues": []}
    assert metrics.label_name("qtop_node_tier", "state", own) == "node_state" and metrics.label_name("qtop_user_jobs", "state", own) == "state"


@pytest.mark.parametrize(
    "text, message",
    (
        ("job.idd: x", "no key, metric or label 'job.idd'"),
        ("job.id: a b", "needs a name of letters"),
        ("job.id: user", "two names become user"),
        ("Hostname: a.b\nqueue: a_b", "two names become a_b"),
        ("- x", "Cannot read"),
        (None, "Cannot read"),
    ),
)
def test_a_wrong_table_is_refused(tmp_path, text, message):
    with pytest.raises(OperationalError, match=message):
        names.load(table(tmp_path, text) if text else str(tmp_path / "none"), SCHEMA)


def test_every_label_is_known_to_the_table():
    state = json.loads(run_cli(ROOT, "qtop_py.qtop", "-b", "demo72", "--json").stdout)
    found = {label for _, labels, _ in metrics.samples(state, discover_qtop_batch_systems()["demo72"], users=True) for label in labels}
    assert found == set(metrics.LABELS)
