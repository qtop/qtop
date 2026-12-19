## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Two GPU job arrays on an NVL72 rack that show Slurm's squeue -r bug (SchedMD/slurm#253): qtop -b demo_arrays -G.

cmsprd and atlasprd each submit 11 one-GPU tasks, and each runs one task per tray. squeue -r leaves out the last
waiting task of an evenly stepped array (more than 5 tasks spanning more than 10), so atlasprd, who steps by 3, is
one job short of cmsprd while the arrays span up to 5 trays, and no longer once they span 6. The other pool accounts
keep the rest of demo72's rack busy. The scenes last PERIOD seconds each, so that a presenter can explain them.
"""

import time
from typing import TYPE_CHECKING, List

from qtop_py.plugins.demo72 import CORES_PER_GPU, GPUS_PER_TRAY, Demo72BatchSystem, RackState

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import Config, Node

PERIOD: "Final" = 4  # seconds each scene lasts
# user, job ID, task IDs: GPU 0 of a tray serves the first array, GPU 1 the second.
ARRAYS: "Final" = (("cmsprd", "4101", range(11)), ("atlasprd", "4102", range(0, 31, 3)))
ARRAY_TRAYS: "Final" = 6
TRAINING_JOB: "Final" = "4001"
# tasks of each array that have finished, tasks that run (one per tray), and what to see
SCENES: "Final" = (
    (0, 0, "cmsprd (--array=0-10) and atlasprd (--array=0-30:3) have 11 tasks each, but squeue -r lists only 10 of atlasprd's: task 30 is missing."),
    (0, 4, "On 4 trays, 7 tasks of each array wait: squeue -r lists only 6 of atlasprd's."),
    (0, 5, "On 5 trays, 6 tasks wait, just enough for Slurm to write atlasprd's as the stepped range 15-30:3: task 30 is still missing."),
    (0, 6, "On 6 trays, 5 tasks wait, and Slurm lists them one by one: task 30 is back, so atlasprd has 11 jobs without submitting any."),
    (6, 5, "The last 5 tasks of each array run, task 30 among them: it was never lost, only left out of the list."),
)
STARTED: "Final" = time.time()  # the story starts with qtop, at its first scene


def squeue_r(waiting: List[int]) -> List[int]:
    """Return the waiting tasks squeue -r lists: Slurm up to 26.11.0 drops the end of a stepped range."""
    stepped = len(waiting) > 5 and waiting[-1] - waiting[0] > 10 and waiting[1] - waiting[0] > 1
    return waiting[:-1] if stepped else waiting


class ArraysScene(RackState):
    """One scene: the two arrays on the first trays, and jobs of the other pool accounts around them."""

    def __init__(self, scene: int) -> None:
        super().__init__()
        done, running, _ = SCENES[scene]
        for gpu, (user, array, tasks) in enumerate(ARRAYS):
            for tray, task in enumerate(tasks[done : done + running]):
                self._run("%s_%d" % (array, task), user, "gpu", [(tray, gpu)])
            for task in squeue_r(list(tasks[done + running :])):
                self.jobs.append({"id": "%s_%d" % (array, task), "user": user, "state": "PD", "queue": "gpu", "gpus": []})
        for tray in range(done + running, ARRAY_TRAYS):  # short jobs that hold the arrays' next trays
            self._run(str(4011 + tray), "ops001", "debug", [(tray, gpu) for gpu in range(len(ARRAYS))])
        self._run("4002", "alice023", "gpu-low", [(tray, gpu) for tray in range(ARRAY_TRAYS) for gpu in range(len(ARRAYS), GPUS_PER_TRAY)])
        self._run(TRAINING_JOB, "alicesgm", "gpu", [(tray, gpu) for tray in range(6, 14) for gpu in range(GPUS_PER_TRAY)])
        for job, user, queue, trays, cores in (("4003", "lhcbprd", "batch", (14, 15, 16), GPUS_PER_TRAY * CORES_PER_GPU), ("4004", "ops001", "transfer", (17,), CORES_PER_GPU)):
            self._run(job, user, queue, [])
            self.cpu_owner.update({(tray, core): job for tray in trays for core in range(cores)})


class DemoArraysBatchSystem(Demo72BatchSystem):
    """Simulated GPU job arrays as squeue -r reports them (-b demo_arrays), no scheduler needed."""

    default_commands = {
        "demo_arrays_file": "%(savepath)s/demo_arrays%(pid)s.txt, echo 'Job array demo here'",
    }
    signature_command = Demo72BatchSystem.signature_command  # restated: the registry reads a backend's own attributes
    state_abbreviations = Demo72BatchSystem.state_abbreviations
    queues = ("urgent", "interactive", "debug", "gpu", "batch", "transfer", "gpu-low", "batch-low")
    account_details = {
        "cmsprd": "CMS VO production pool account",
        "atlasprd": "ATLAS VO production pool account",
        "ops001": "OPS VO monitoring pool account",
        "lhcbprd": "LHCb VO production pool account",
        "alicesgm": "ALICE VO software manager",
        "alice023": "Alice VO pool account user",
    }

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, demo_arrays."""
        return "demo_arrays"

    def simulate(self) -> RackState:
        """Return the current scene."""
        return ArraysScene(int(time.time() - STARTED) // PERIOD % len(SCENES))

    @staticmethod
    def display_messages(section: str, snapshot: object, nodes: "List[Node]", config: "Config") -> List[str]:
        """Return what the scene shows, read off the nodes' jobs so that a replay says the same."""
        jobs = {job for node in nodes for job in node.get("core_job_map", {}).values()}
        if section != "placement" or TRAINING_JOB not in jobs:  # anonymized: no names to explain
            return []
        _, array, tasks = ARRAYS[0]
        running = [task for task in tasks if "%s_%d" % (array, task) in jobs]
        return ["INFO: " + text for done, count, text in SCENES if running == list(tasks[done : done + count])]
