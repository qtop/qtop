## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""qtop -b demo_arrays: two equal GPU job arrays, one of them a task short in squeue -r (SchedMD/slurm#253)."""

import json
from collections import Counter
from types import SimpleNamespace

import pytest

from qtop_py.core_api import BackendOptions
from qtop_py.core_cluster_state import validate_cluster_state
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins import demo_arrays
from qtop_py.user_details import MVU_resolve_user_details

BACKEND = demo_arrays.DemoArraysBatchSystem


# The table of SchedMD/slurm#253: the tasks asked for, how many squeue -r lists and the last one of them.
@pytest.mark.parametrize(
    "tasks, listed, last",
    [(range(0, 31, 3), 10, 27), (range(0, 23, 2), 11, 20), (range(1, 14, 2), 6, 11), (range(5, 36, 5), 6, 30), (range(0, 13, 3), 5, 12), (range(11), 11, 10)],
)
def test_squeue_r_drops_the_end_of_a_stepped_range_only(tasks, listed, last):
    shown = demo_arrays.squeue_r(list(tasks))
    assert (len(shown), shown[-1]) == (listed, last)
    assert demo_arrays.squeue_r([]) == []


def test_five_four_second_scenes_show_the_bug_up_to_five_trays_and_not_on_six(monkeypatch):
    seen = []
    for second in range(6 * demo_arrays.PERIOD):
        monkeypatch.setattr(demo_arrays.time, "time", lambda now=second: demo_arrays.STARTED + now)
        backend = BACKEND({}, {}, BackendOptions())
        state = backend.get_cluster_state(BackendOptions())
        assert validate_cluster_state(json.loads(json.dumps(state))) is not None
        for node in state["nodes"]:  # at most one task of each array on a tray
            arrays = Counter(job.split("_")[0] for job in set(node["core_job_map"].values()) if "_" in job)
            assert node["np"] == 144 and all(count == 1 for count in arrays.values())
        assert {job["user"] for job in backend.sim.jobs} == set(BACKEND.account_details)  # every row stays, so the display keeps its height
        assert {job["queue"] for job in backend.sim.jobs} <= set(BACKEND.queues)
        counts = [tuple(sum((job["user"], job["state"]) == (user, kind) for job in backend.sim.jobs) for kind in ("R", "PD")) for user in ("cmsprd", "atlasprd")]
        seen.append((counts, backend.display_messages("placement", None, state["nodes"], {})))
        masked, _ = anonymize_state(state)
        assert not backend.display_messages("placement", None, masked["nodes"], {})
    scenes = seen[:: demo_arrays.PERIOD]
    assert seen == [scene for scene in scenes for _ in range(demo_arrays.PERIOD)] and scenes[5] == scenes[0]
    assert [scene[0] for scene in scenes[:5]] == [[(0, 11), (0, 10)], [(4, 7), (4, 6)], [(5, 6), (5, 5)], [(6, 5), (6, 5)], [(5, 0), (5, 0)]]
    assert [scene[1] for scene in scenes[:5]] == [["INFO: " + text] for _, _, text in demo_arrays.SCENES]


def test_simulated_accounts_show_their_own_names_with_gecos_only():
    occupancy = SimpleNamespace(account_jobs_table=[])
    for asked in (True, False):
        model = SimpleNamespace(backend=BACKEND, config={}, args=SimpleNamespace(GET_GECOS=asked), display_overrides={})
        MVU_resolve_user_details(model, occupancy, force=True)
        assert model.user_details["names"] == (BACKEND.account_details if asked else {})
