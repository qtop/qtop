## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""qtop -b demo_arrays: two equal GPU job arrays, one of them a task short in squeue -r (SchedMD/slurm#253)."""

import json

import pytest

from qtop_py.core_api import BackendOptions
from qtop_py.core_cluster_state import validate_cluster_state
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins import demo_arrays


# The table of SchedMD/slurm#253: the tasks asked for, how many squeue -r lists and the last one of them.
@pytest.mark.parametrize(
    "tasks, listed, last",
    [(range(0, 31, 3), 10, 27), (range(0, 23, 2), 11, 20), (range(1, 14, 2), 6, 11), (range(5, 36, 5), 6, 30), (range(0, 13, 3), 5, 12), (range(11), 11, 10)],
)
def test_squeue_r_drops_the_end_of_a_stepped_range_only(tasks, listed, last):
    shown = demo_arrays.squeue_r(list(tasks))
    assert (len(shown), shown[-1]) == (listed, last)
    assert demo_arrays.squeue_r([]) == []


def test_the_scenes_last_four_seconds_and_show_alice_a_task_short_until_three_wait(monkeypatch):
    seen = []
    for second in range(5 * demo_arrays.PERIOD):
        monkeypatch.setattr(demo_arrays.time, "time", lambda now=second: demo_arrays.STARTED + now)
        backend = demo_arrays.DemoArraysBatchSystem({}, {}, BackendOptions())
        state = backend.get_cluster_state(BackendOptions())
        assert validate_cluster_state(json.loads(json.dumps(state))) is not None
        for node in state["nodes"]:  # at most one task of each user on a node, each with its own GPU
            assert len({job.split("_")[0] for job in node["core_job_map"].values()}) == len(set(node["core_job_map"].values())) == len(node["gpu_bindings"])
        counts = {user: tuple(sum(job[1:] == [user, kind] for job in backend.jobs) for kind in ("R", "PD")) for user in ("bob", "alice")}
        seen.append((counts["bob"], counts["alice"], backend.display_messages("placement", None, state["nodes"], {})))
        masked, _ = anonymize_state(state)
        assert "4102_" not in json.dumps(masked) and (backend.scene == 0 or not backend.display_messages("placement", None, masked["nodes"], {}))
    scenes = seen[:: demo_arrays.PERIOD]
    assert seen == [scene for scene in scenes for _ in range(demo_arrays.PERIOD)]
    assert [scene[:2] for scene in scenes] == [((0, 11), (0, 10)), ((4, 7), (4, 6)), ((4, 3), (4, 3)), ((3, 0), (3, 0)), ((0, 11), (0, 10))]
    assert [scene[2] for scene in scenes[:4]] == [["INFO: " + text] for text in demo_arrays.SCENES]
