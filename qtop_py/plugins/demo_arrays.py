## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Two GPU job arrays that show Slurm's squeue -r bug (SchedMD/slurm#253) without a scheduler: qtop -b demo_arrays.

alice and bob each submit 11 one-GPU tasks, and each runs one task per node. squeue -r leaves out the last
waiting task of an evenly stepped array (more than 5 tasks spanning more than 10), so alice, who steps by 3,
is one job short of bob until few enough of her tasks wait. The story restarts after its last scene, and each
scene lasts PERIOD seconds, so that a presenter can explain it.
"""

import time
from typing import TYPE_CHECKING, Any, Dict, List

from qtop_py.core_api import GenericBatchSystem
from qtop_py.plugins.slurm_extension import SLURM_EXTENSION

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import Config, GPUResource, JobsInfo, Node, Options, QueuesInfo

NODES: "Final" = 4
CORES_PER_GPU: "Final" = 8
PERIOD: "Final" = 4  # seconds each scene lasts
# user, job ID, task IDs: GPU 0 of every node serves the first array, GPU 1 the second.
ARRAYS: "Final" = (("bob", "4101", range(11)), ("alice", "4102", range(0, 31, 3)))
SCENES: "Final" = (
    "Both users have 11 tasks waiting, but squeue -r lists only 10 of alice's: task 30 is missing.",
    "Both run 4 tasks, so 7 should wait: squeue -r still leaves out alice's task 30.",
    "Only 3 tasks wait, too few for Slurm to write as a stepped range: alice's task 30 is back.",
    "The last 3 tasks run, task 30 among them: it was never lost, only left out of the list.",
)
STARTED: "Final" = time.time()  # the story starts with qtop, at its first scene


def squeue_r(waiting: List[int]) -> List[int]:
    """Return the waiting tasks squeue -r lists: Slurm up to 26.11.0 drops the end of a stepped range."""
    stepped = len(waiting) > 5 and waiting[-1] - waiting[0] > 10 and waiting[1] - waiting[0] > 1
    return waiting[:-1] if stepped else waiting


def _gpus(indices: List[int]) -> "GPUResource":
    return {"type": "gpu", "count": len(indices), "device_indices": indices, "mig_profile": None, "parent_gpu_uuid": None}


class DemoArraysBatchSystem(GenericBatchSystem):
    """Simulated GPU job arrays as squeue -r reports them (-b demo_arrays), no scheduler needed."""

    signature_command = "echo"
    default_commands = {
        "demo_arrays_file": "%(savepath)s/demo_arrays%(pid)s.txt, echo 'Job array demo here'",
    }
    state_abbreviations = {
        "R": "running_of_user",
        "PD": "queued_of_user",
    }
    extensions = SLURM_EXTENSION
    node_job_fields = SLURM_EXTENSION.node_job_fields
    is_simulated = True

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, demo_arrays."""
        return "demo_arrays"

    def __init__(self, scheduler_output_filenames: Dict[str, str], config: "Config", options: "Options") -> None:
        """Keep the trace names and configuration; set the current scene: wave 0 waits, waves 1 to 3 run."""
        self.scheduler_output_filenames = scheduler_output_filenames
        self.config = config
        self.scene = int(time.time() - STARTED) // PERIOD % len(SCENES)
        self.running: List[Dict[int, str]] = [{} for _ in range(NODES)]  # per node: GPU -> job ID
        self.jobs: List[List[str]] = []  # job ID, user, state
        for gpu, (user, array, tasks) in enumerate(ARRAYS):
            started = self.scene * NODES
            for node, task in enumerate(tasks[max(0, started - NODES) : started]):
                self.running[node][gpu] = "%s_%d" % (array, task)
                self.jobs.append([self.running[node][gpu], user, "R"])
            self.jobs += [["%s_%d" % (array, task), user, "PD"] for task in squeue_r(list(tasks[started:]))]

    def get_jobs_info(self) -> "JobsInfo":
        """Return the running and waiting tasks as four parallel lists."""
        return [job[0] for job in self.jobs], [job[1] for job in self.jobs], [job[2] for job in self.jobs], ["gpu"] * len(self.jobs)

    def get_queues_info(self) -> "QueuesInfo":
        """Return the running and queued totals and the record of the only partition."""
        running = sum(job[2] == "R" for job in self.jobs)
        waiting = len(self.jobs) - running
        return running, waiting, [{"queue_name": "gpu", "run": str(running), "queued": str(waiting), "state": "Q", "lm": "--"}]

    def get_worker_nodes(self, job_ids: List[str], job_queues: List[str], options: "Options") -> "List[Node]":
        """Return the nodes with their CPU map and Slurm GPU records: one GPU and its cores per task."""
        nodes = []
        for index, owners in enumerate(self.running):
            node: Dict[str, Any] = {
                "domainname": "gpu%02d" % (index + 1),
                "state": "b" if owners else "-",
                "np": len(ARRAYS) * CORES_PER_GPU,
                "core_job_map": {gpu * CORES_PER_GPU + core: job for gpu, job in owners.items() for core in range(CORES_PER_GPU)},
                "slurm_node_state": "allocated" if len(owners) == len(ARRAYS) else "mixed" if owners else "idle",
                "cpu_allocation_source": "scheduler",
                "gpu_configured": [_gpus(list(range(len(ARRAYS))))],
                "gpu_used": [_gpus(sorted(owners))],
                "gpu_bindings": [dict(_gpus([gpu]), job_id=job) for gpu, job in sorted(owners.items())],
            }
            nodes.append(node)
        return self.ensure_worker_nodes_have_qnames(nodes, job_ids, job_queues)

    @staticmethod
    def display_messages(section: str, snapshot: object, nodes: "List[Node]", config: "Config") -> List[str]:
        """Return what the scene shows, read off the first node's tasks so that a replay says the same."""
        job = next(iter(nodes[0].get("core_job_map", {}).values()), "") if nodes else ""
        if section != "placement" or (job and not job.startswith(ARRAYS[0][1] + "_")):  # anonymized: the scene is unknown
            return []
        return ["INFO: " + SCENES[int(job.split("_")[1]) // NODES + 1 if job else 0]]
