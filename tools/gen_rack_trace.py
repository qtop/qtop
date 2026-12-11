#!/usr/bin/env python3
##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2026 qtop contributors
##
## SPDX-License-Identifier: MIT
##

"""Synthesize Slurm traces of rack-scale GPU systems in the formats qtop's slurm backend reads.

The rack is modelled loosely on GB200 NVL72-class systems, for which no public Slurm trace exists;
this discrete-event simulation writes one:

* One rack is one Slurm topology/block of 18 nodes, each with 4 GPUs and two CPU sockets
  (144 cores); GPU g is bound to cores 36g..36g+35.
* Jobs of 4 GPUs or more take whole nodes (--exclusive) and ask for --segment=S, so each group of
  S nodes stays inside one rack's GPU interconnect domain; 1-2 GPU jobs share a node.
* The mix loosely follows public LLM-era GPU traces (Helios, Acme): most jobs are small and short,
  most GPU-hours go to multi-node training, and a chained campaign holds part of the rack.
* Priority FIFO scheduling with EASY-style backfill, array throttles, one GPU node failure and
  one maintenance drain.
* --partitions tiered uses common queue names (after HPCBIOS_05-05: urgent, interactive, debug,
  gpu, batch, transfer, gpu-low, batch-low) as PriorityTier levels: CPU-only batch and transfer
  jobs take host cores and can strand GPUs, higher tiers requeue gpu-low and batch-low jobs, and
  one urgent job arrives in the afternoon.

Output in --out: snapshots/<YYYYmmddTHHMMSS>/{squeue,sinfo,scontrol,topology}.txt every
--interval seconds, sacct.txt (-D: requeued runs too), events.log, utilization.csv,
topology.yaml and slurm.conf.snippet. The same arguments always write the same files.
"""

import argparse
import datetime
import heapq
import math
import os
import random
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, NamedTuple, Optional, Sequence, Set, Tuple

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

EPOCH: "Final" = datetime.datetime(1970, 1, 1)
NODE_PREFIX: "Final" = "gpu"
NODES_PER_RACK: "Final" = 18
GPUS_PER_NODE: "Final" = 4
CPUS_PER_NODE: "Final" = 144
CPUS_PER_GPU: "Final" = CPUS_PER_NODE // GPUS_PER_NODE
NODE_MEM_MB: "Final" = 884736  # 864 GiB usable of the tray's LPDDR5X
MEM_PER_GPU_MB: "Final" = NODE_MEM_MB // GPUS_PER_NODE
MEM_PER_CPU_MB: "Final" = NODE_MEM_MB // CPUS_PER_NODE
MIN_JOB_AGE: "Final" = 300  # Slurm MinJobAge: finished jobs stay visible to squeue --states=all
REQUEUE_DELAY: "Final" = 120  # a requeued job is held (BeginTime) this long before it is eligible again
TIME_LIMITS: "Final" = (1800, 3600, 2 * 3600, 4 * 3600, 8 * 3600, 12 * 3600, 24 * 3600, 48 * 3600)
FIRST_JOB_ID: "Final" = 481207
STATE_CODES: "Final" = {"COMPLETED": "CD", "FAILED": "F", "CANCELLED": "CA", "TIMEOUT": "TO", "NODE_FAIL": "NF"}
USERS: "Final" = ("alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi", "ivan", "oncall")
UIDS: "Final" = {name: 20001 + index for index, name in enumerate(USERS)}


class Partition(NamedTuple):
    """A Slurm partition: its PriorityTier, limits and whether higher tiers may requeue its jobs."""

    name: str
    tier: int
    max_time: int  # seconds
    max_nodes: int = 0  # 0 for no limit
    preemptable: bool = False
    default: bool = False
    note: str = ""
    preempts_below: int = 2  # its jobs may requeue running jobs of a lower tier below this one (if preemptable)


class JobClass(NamedTuple):
    """A kind of job: its share of submissions, size, runtime distribution and limit."""

    kind: str
    weight: float  # share of submissions
    gpus: int  # per job, or per array task
    nodes: int
    segment: int  # --segment, 0 for none
    median_h: float  # lognormal runtime
    sigma: float
    limit: int  # seconds
    part: str
    users: Tuple[str, ...]
    names: Tuple[str, ...]
    array: Tuple[int, int] = (0, 0)  # task count range, (0, 0) for no array
    throttle: int = 0  # --array=...%throttle
    timeout_bias: float = 0.0  # chance the job runs to its limit (checkpointed training)
    cpus: int = 0  # cores per node of a CPU-only job (gpus == 0); CPUS_PER_NODE takes whole nodes


SIMPLE_PARTITIONS: "Final" = (Partition("gpu", 1, 2 * 86400, default=True), Partition("debug", 1, 3600))
# Common queue names (after HPCBIOS_05-05), highest PriorityTier first, with its minimum maxima.
TIERED_PARTITIONS: "Final" = (
    Partition("urgent", 10, 4 * 3600, note="approved by the site; requeues gpu, batch and transfer jobs too", preempts_below=6),
    Partition("interactive", 8, 2 * 3600, max_nodes=4, note="interactive jobs"),
    Partition("debug", 8, 1800, note="time-limited debugging"),
    Partition("gpu", 5, 2 * 86400, default=True, note="projects needing GPUs"),
    Partition("batch", 5, 86400, max_nodes=NODES_PER_RACK // 2, note="generic, at most 50% of the nodes"),
    Partition("transfer", 5, 12 * 3600, note="data stage-in/stage-out"),
    Partition("gpu-low", 1, 2 * 86400, preemptable=True, note="best effort, requeued by higher tiers"),
    Partition("batch-low", 1, 86400, preemptable=True, note="best effort, requeued by higher tiers"),
)

CLASSES: "Final" = (
    JobClass("debug", 45, 1, 1, 0, 0.2, 0.9, 3600, "debug", ("frank", "grace", "heidi", "ivan"), ("interactive", "debug", "allreduce-test", "smoke")),
    JobClass("eval_array", 14, 1, 1, 0, 0.5, 0.5, 2 * 3600, "gpu", ("carol",), ("eval-mmlu", "eval-gsm8k", "eval-humaneval", "eval-sweep"), array=(8, 32), throttle=8),
    JobClass("dev2", 18, 2, 1, 0, 1.0, 0.9, 4 * 3600, "gpu", ("dave", "grace", "heidi"), ("vllm-serve", "dev", "profile", "sglang-bench")),
    JobClass("ft1", 22, 4, 1, 0, 3.0, 0.9, 12 * 3600, "gpu", ("bob", "dave", "grace"), ("sft-8b", "lora-70b", "dpo-8b")),
    JobClass("ft2", 10, 8, 2, 2, 4.0, 0.8, 12 * 3600, "gpu", ("bob", "erin"), ("sft-70b", "dpo-70b")),
    JobClass("rl4", 6, 16, 4, 4, 6.0, 0.7, 24 * 3600, "gpu", ("erin",), ("grpo-70b", "ppo-actor")),
    JobClass("train8", 3, 32, 8, 8, 10.0, 0.6, 48 * 3600, "gpu", ("alice", "erin"), ("moe-ablation", "train-30b")),
    JobClass("pretrain16", 1.2, 64, 16, 16, 30.0, 0.4, 24 * 3600, "gpu", ("alice",), ("pretrain-400b",), timeout_bias=0.6),
)
TIERED_CLASSES: "Final" = (
    JobClass("debug", 40, 1, 1, 0, 0.15, 0.9, 1800, "debug", ("frank", "grace", "heidi", "ivan"), ("debug", "allreduce-test", "smoke")),
    JobClass("interactive", 14, 2, 1, 0, 0.8, 0.8, 2 * 3600, "interactive", ("dave", "grace", "heidi"), ("bash", "jupyter", "vllm-serve", "profile")),
    JobClass("interactive_node", 5, 4, 1, 0, 1.0, 0.7, 2 * 3600, "interactive", ("dave", "frank"), ("bash", "gpu-profile")),
    JobClass("eval_array", 12, 1, 1, 0, 0.5, 0.5, 2 * 3600, "gpu-low", ("carol",), ("eval-mmlu", "eval-gsm8k", "eval-humaneval", "eval-sweep"), array=(8, 32), throttle=8),
    JobClass("scavenge", 6, 4, 1, 0, 2.0, 0.8, 12 * 3600, "gpu-low", ("heidi", "ivan"), ("hparam-sweep", "distill-1b")),
    JobClass("ft1", 18, 4, 1, 0, 3.0, 0.9, 12 * 3600, "gpu", ("bob", "dave", "grace"), ("sft-8b", "lora-70b", "dpo-8b")),
    JobClass("ft2", 9, 8, 2, 2, 4.0, 0.8, 12 * 3600, "gpu", ("bob", "erin"), ("sft-70b", "dpo-70b")),
    JobClass("rl4", 5, 16, 4, 4, 6.0, 0.7, 24 * 3600, "gpu", ("erin",), ("grpo-70b", "ppo-actor")),
    JobClass("train8", 2.5, 32, 8, 8, 10.0, 0.6, 48 * 3600, "gpu", ("alice", "erin"), ("moe-ablation", "train-30b")),
    JobClass("tokenize", 10, 0, 1, 0, 3.0, 0.6, 12 * 3600, "batch", ("bob", "erin"), ("tokenize", "shard-pack"), cpus=72),
    JobClass("dedup", 0, 0, 4, 0, 5.0, 0.5, 24 * 3600, "batch", ("erin",), ("minhash-dedup",), cpus=CPUS_PER_NODE),
    JobClass("eval_score", 6, 0, 1, 0, 1.0, 0.7, 4 * 3600, "batch-low", ("carol",), ("eval-score", "judge-agg"), cpus=36),
    JobClass("transfer", 14, 0, 1, 0, 0.5, 1.0, 6 * 3600, "transfer", ("alice", "erin"), ("ckpt-upload", "dataset-stage"), cpus=8),
)
URGENT_JOB: "Final" = JobClass("urgent", 0, 16, 4, 4, 1.5, 0.0, 4 * 3600, "urgent", ("oncall",), ("hotfix-eval",), cpus=0)
MULTI_RACK_CLASS: "Final" = JobClass("pretrain32", 1.0, 128, 32, 16, 30.0, 0.4, 24 * 3600, "gpu", ("alice",), ("pretrain-1t",), timeout_bias=0.6)
# A standing campaign: each link runs to its limit (checkpoint, TIMEOUT); the next waits with --dependency=afterany.
CAMPAIGN: "Final" = JobClass("campaign", 0, 32, 8, 8, 12.0, 0.0, 12 * 3600, "gpu", ("alice",), ("pretrain-70b",))
SCHEMES: "Final" = {"simple": (SIMPLE_PARTITIONS, CLASSES), "tiered": (TIERED_PARTITIONS, TIERED_CLASSES)}


def utc(epoch: float) -> datetime.datetime:
    """Return the naive UTC datetime of a POSIX time."""
    return EPOCH + datetime.timedelta(seconds=epoch)


def fmt_time(epoch: Optional[float]) -> str:
    """Return a Slurm timestamp, or Unknown."""
    return utc(epoch).strftime("%Y-%m-%dT%H:%M:%S") if epoch is not None else "Unknown"


def ranges(numbers: Iterable[int], fmt: str = "%d") -> str:
    """Return 1,2,3,5 as 1-3,5."""
    spans: List[List[int]] = []
    for number in sorted(numbers):
        if spans and number == spans[-1][1] + 1:
            spans[-1][1] = number
        else:
            spans.append([number, number])
    return ",".join(fmt % first if first == last else (fmt + "-" + fmt) % (first, last) for first, last in spans)


def hostlist(names: Iterable[str]) -> str:
    """Return gpu001,gpu002,gpu004 as gpu[001-002,004]."""
    numbers = [int(name[len(NODE_PREFIX) :]) for name in names]
    if not numbers:
        return ""
    if len(numbers) == 1:
        return NODE_PREFIX + "%03d" % numbers[0]
    return NODE_PREFIX + "[" + ranges(numbers, "%03d") + "]"


def slurm_duration(seconds: float) -> str:
    """Return seconds as Slurm's [D-]HH:MM:SS."""
    days, rest = divmod(int(seconds), 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    text = "%02d:%02d:%02d" % (hours, minutes, secs)
    return ("%d-%s" % (days, text)) if days else text


class Job(object):
    """One Slurm job or array task, from submission to its end."""

    def __init__(self, job_id: int, cls: JobClass, user: str, name: str, limit: int, submit: float, runtime: float, outcome: str) -> None:
        self.id = job_id
        self.kind: str = cls.kind
        self.part: str = cls.part
        self.gpus: int = cls.gpus
        self.cpus_per_node: int = cls.cpus if not cls.gpus else 0
        self.nodes: int = cls.nodes
        self.segment: int = cls.segment
        self.user = user
        self.name = name
        self.limit = limit
        self.submit = submit
        self.runtime = max(30.0, runtime)
        self.outcome = outcome
        self.priority = submit
        self.tier = 0
        self.begin = 0.0  # BeginTime of a requeued job
        self.array_id: Optional[int] = None
        self.task: Optional[int] = None
        self.throttle: Optional[int] = None
        self.dependency: Optional[int] = None
        self.start: Optional[float] = None
        self.end: Optional[float] = None
        self.state = "PENDING"
        self.alloc: Dict[str, List[int]] = {}  # node -> GPU indices
        self.cores: Dict[str, List[int]] = {}  # node -> core IDs
        self.runs: List[Tuple[float, float, str]] = []  # earlier runs: start, end, nodes (requeued)

    @property
    def label(self) -> str:
        """Return the squeue/sacct JobID: 123 or, for an array task, 123_4."""
        return "%d_%d" % (self.array_id, self.task) if self.array_id is not None else str(self.id)

    @property
    def cpus(self) -> int:
        """Return the job's CPU count."""
        return self.gpus * CPUS_PER_GPU if self.gpus else self.cpus_per_node * self.nodes

    @property
    def tres(self) -> str:
        """Return the job's TRES string."""
        if not self.gpus:
            return "cpu=%d,mem=%dG,node=%d,billing=%d" % (self.cpus, self.cpus * MEM_PER_CPU_MB // 1024, self.nodes, self.cpus)
        return "cpu=%d,mem=%dG,node=%d,billing=%d,gres/gpu=%d" % (self.cpus, self.gpus * MEM_PER_GPU_MB // 1024, self.nodes, self.cpus, self.gpus)

    @property
    def tres_per_node(self) -> str:
        """Return the job's per-node GPU request."""
        return "gres/gpu:%d" % min(self.gpus, GPUS_PER_NODE) if self.gpus else "N/A"

    def submit_line(self) -> str:
        """Return the sbatch command line that would have submitted this job."""
        parts = ["sbatch", "-p", self.part, "-J", self.name, "-t", slurm_duration(self.limit)]
        if self.gpus >= GPUS_PER_NODE:
            parts += ["-N%d" % self.nodes, "--exclusive", "--gres=gpu:4", "--ntasks-per-node=4", "--cpus-per-task=%d" % CPUS_PER_GPU]
            if self.segment and self.nodes > 1:
                parts.append("--segment=%d" % self.segment)
        elif self.gpus:
            parts += ["--gres=gpu:%d" % self.gpus, "--cpus-per-gpu=%d" % CPUS_PER_GPU, "--mem-per-gpu=%dG" % (MEM_PER_GPU_MB // 1024)]
        elif self.cpus_per_node == CPUS_PER_NODE:
            parts += ["-N%d" % self.nodes, "--exclusive"]
        else:
            parts += ["-c%d" % self.cpus_per_node, "--mem-per-cpu=%dM" % MEM_PER_CPU_MB]
        if self.array_id is not None:
            parts.append("--array=0-N%%%d" % (self.throttle or 0))
        if self.dependency:
            parts.append("--dependency=afterany:%d" % self.dependency)
        return " ".join(parts + ["%s.sbatch" % self.name])


def place(job: Job, free: Dict[str, int], free_cores: Dict[str, int], block_of: Dict[str, int]) -> Optional[Dict[str, int]]:
    """Return {node: GPU count, or core count for a CPU-only job} on the free maps, or None if job does not fit now."""
    if 0 < job.gpus < GPUS_PER_NODE:  # shared node: pack onto the busiest node that still fits
        candidates = [node for node, count in free.items() if count >= job.gpus and free_cores[node] >= job.gpus * CPUS_PER_GPU]
        if not candidates:
            return None
        node = min(candidates, key=lambda name: (free[name] == GPUS_PER_NODE, free[name], name))
        return {node: job.gpus}
    if not job.gpus and job.cpus_per_node < CPUS_PER_NODE:
        candidates = [node for node, count in free_cores.items() if count >= job.cpus_per_node]
        if not candidates:
            return None
        node = min(candidates, key=lambda name: (free_cores[name] == CPUS_PER_NODE, free_cores[name], name))
        return {node: job.cpus_per_node}
    idle_by_block: Dict[int, List[str]] = {}
    for node, count in sorted(free.items()):
        if count == GPUS_PER_NODE and free_cores[node] == CPUS_PER_NODE:
            idle_by_block.setdefault(block_of[node], []).append(node)
    segment = job.segment or job.nodes
    chosen: List[str] = []
    for _ in range(job.nodes // segment):
        fits = [block for block, idle in idle_by_block.items() if len(idle) >= segment]
        if not fits:
            return None
        block = min(fits, key=lambda index: (len(idle_by_block[index]), index))  # best fit keeps whole blocks free
        chosen.extend(idle_by_block[block][:segment])
        idle_by_block[block] = idle_by_block[block][segment:]
    return {node: (GPUS_PER_NODE if job.gpus else CPUS_PER_NODE) for node in chosen}


class Simulator(object):
    """Event-driven simulation of the rack(s), the workload and the scheduler."""

    def __init__(self, RACKS: int, START: float, HOURS: float, WARMUP: float, LOAD: float, SEED: int, PARTITIONS: str = "simple") -> None:
        self.rng = random.Random(SEED)
        self.racks = RACKS
        self.start_time = START
        self.load = LOAD
        self.t0 = START - WARMUP * 3600
        self.t_end = START + HOURS * 3600
        self.nodes = [NODE_PREFIX + "%03d" % number for number in range(1, RACKS * NODES_PER_RACK + 1)]
        self.block_of = {node: index // NODES_PER_RACK for index, node in enumerate(self.nodes)}
        self.used: Dict[str, Set[int]] = {node: set() for node in self.nodes}
        self.used_cores: Dict[str, Set[int]] = {node: set() for node in self.nodes}
        self.unavailable: Set[str] = set()  # failed or draining: takes no new work
        self.scheme = PARTITIONS
        partitions, classes = SCHEMES[PARTITIONS]
        self.partitions: Dict[str, Partition] = {partition.name: partition for partition in partitions}
        if RACKS >= 2:
            self.classes: List[JobClass] = list(classes) + [MULTI_RACK_CLASS]
            self.campaign = CAMPAIGN._replace(gpus=64 * (RACKS - 1), nodes=16 * (RACKS - 1), segment=16, names=("pretrain-400b",))
        else:  # a 16-node job would starve behind the campaign on one rack
            self.classes = [cls for cls in classes if cls.nodes < 16]
            self.campaign = CAMPAIGN
        self.events: List[Tuple[float, int, str, Any]] = []
        self.seq = 0
        self.jobs: List[Job] = []
        self.by_id: Dict[int, Job] = {}
        self.pending: List[Job] = []
        self.running: Dict[int, Job] = {}
        self.next_id = FIRST_JOB_ID
        self.outages: List[Dict[str, Any]] = []
        self.log: List[Tuple[float, str]] = []
        self.base_rate = 0.0

    def note(self, when: float, text: str) -> None:
        """Record a notable event for events.log."""
        self.log.append((when, text))

    def push(self, when: float, kind: str, payload: Any = None) -> None:
        """Queue an event."""
        self.seq += 1
        heapq.heappush(self.events, (when, self.seq, kind, payload))

    def free_gpus(self) -> Dict[str, int]:
        """Return the free GPUs of each node that takes work."""
        return {node: GPUS_PER_NODE - len(self.used[node]) for node in self.nodes if node not in self.unavailable}

    def free_cores(self) -> Dict[str, int]:
        """Return the free cores of each node that takes work."""
        return {node: CPUS_PER_NODE - len(self.used_cores[node]) for node in self.nodes if node not in self.unavailable}

    def mean_gpu_seconds(self) -> float:
        """Return the Monte Carlo GPU-seconds per submission that set the arrival rate; CPU jobs count 36 cores as a GPU."""
        sample_rng = random.Random(1)
        total_weight = sum(cls.weight for cls in self.classes)
        total = 0.0
        for cls in self.classes:
            samples = [min(cls.limit, sample_rng.lognormvariate(math.log(cls.median_h * 3600), cls.sigma)) for _ in range(2000)]
            tasks = sum(cls.array) / 2.0 if cls.array[1] else 1
            slots = cls.gpus or cls.nodes * cls.cpus / float(CPUS_PER_GPU)
            total += cls.weight / total_weight * slots * tasks * sum(samples) / len(samples)
        return total * 0.9  # failures and cancellations cut some runs short

    def arrival_rate(self, when: float) -> float:
        """Return submissions per second, peaking mid-afternoon and quieter at weekends."""
        moment = utc(when)
        hour = moment.hour + moment.minute / 60.0
        diurnal = 1.0 + 0.4 * math.cos((hour - 15.0) / 24.0 * 2 * math.pi)
        return self.base_rate * diurnal * (0.6 if moment.weekday() >= 5 else 1.0)

    def schedule_arrivals(self) -> None:
        """Queue the submissions of a non-homogeneous Poisson process, by thinning."""
        offered = self.load * len(self.nodes) * GPUS_PER_NODE - self.campaign.gpus
        self.base_rate = max(offered, 1.0) / self.mean_gpu_seconds()
        peak = self.base_rate * 1.4
        when = self.t0
        while True:
            when += self.rng.expovariate(peak)
            if when >= self.t_end:
                break
            if self.rng.random() < self.arrival_rate(when) / peak:
                self.push(when, "submit")

    def schedule_outages(self) -> None:
        """Queue one GPU node failure in the window, about one per node every 40 days, and a maintenance drain."""
        span = self.t_end - self.t0
        self.push(self.rng.uniform(self.start_time + 3600, self.t_end - 3600), "fail", self.rng.choice(self.nodes))
        for node in self.nodes:
            if self.rng.random() < span / 86400.0 / 40.0:
                self.push(self.rng.uniform(self.t0, self.t_end), "fail", node)
        self.push(self.rng.uniform(self.start_time, self.start_time + span / 3.0), "drain", self.rng.choice(self.nodes))

    def add(self, job: Job) -> None:
        """Enter a submitted job."""
        partition = self.partitions[job.part]
        job.tier = partition.tier
        if partition.max_nodes and job.nodes > partition.max_nodes:
            raise ValueError("%s asks for %d nodes, above %s MaxNodes=%d" % (job.name, job.nodes, job.part, partition.max_nodes))
        if job.limit > partition.max_time:
            raise ValueError("%s asks for %s, above %s MaxTime" % (job.name, slurm_duration(job.limit), job.part))
        self.jobs.append(job)
        self.by_id[job.id] = job
        self.pending.append(job)

    def submit(self, now: float) -> None:
        """Submit one job, or one job array, of a random class."""
        cls = self.rng.choices(self.classes, weights=[c.weight for c in self.classes])[0]
        user = self.rng.choice(cls.users)
        name = self.rng.choice(cls.names)
        limit = cls.limit
        if cls.kind in ("ft1", "ft2", "dev2"):  # users round their guesses to a standard limit
            limit = self.rng.choice([value for value in TIME_LIMITS if cls.median_h * 3600 * 1.5 <= value <= cls.limit] or [cls.limit])
        tasks = self.rng.randint(*cls.array) if cls.array[1] else 0
        array_id = None
        for index in range(max(1, tasks)):
            self.next_id += 1
            runtime = self.rng.lognormvariate(math.log(cls.median_h * 3600), cls.sigma)
            roll = self.rng.random()
            if self.rng.random() < cls.timeout_bias or runtime >= limit:
                outcome, runtime = "TIMEOUT", limit
            elif roll < 0.12:
                outcome, runtime = "FAILED", runtime * self.rng.uniform(0.01, 0.4)
            elif roll < 0.18:
                outcome, runtime = "CANCELLED", runtime * self.rng.uniform(0.05, 0.8)
            else:
                outcome = "COMPLETED"
            job = Job(self.next_id, cls, user, name, limit, now + index * 0.001, runtime, outcome)
            if tasks:
                array_id = job.id if array_id is None else array_id
                job.array_id, job.task, job.throttle = array_id, index, cls.throttle
            job.priority = now - (7200 if cls.nodes >= 8 else 0) - (1800 if cls.part == "debug" else 0)
            if outcome == "CANCELLED" and self.rng.random() < 0.25:  # gave up while still queued
                self.push(now + self.rng.uniform(600, 4 * 3600), "cancel", job)
            self.add(job)

    def submit_campaign_link(self, now: float, after: Optional[int] = None) -> None:
        """Submit the next link of the training campaign, depending on the previous one."""
        cls = self.campaign
        failed = self.rng.random() < 0.15  # collective hang or loss spike: restart from the last checkpoint
        self.next_id += 1
        runtime = self.rng.uniform(0.5, 8) * 3600 if failed else cls.limit
        job = Job(self.next_id, cls, cls.users[0], cls.names[0], cls.limit, now, runtime, "FAILED" if failed else "TIMEOUT")
        job.priority = self.t0 - 86400
        job.dependency = after
        self.add(job)

    def submit_urgent(self, now: float) -> None:
        """Submit the site-approved urgent job of the tiered scheme."""
        self.next_id += 1
        job = Job(self.next_id, URGENT_JOB, URGENT_JOB.users[0], URGENT_JOB.names[0], URGENT_JOB.limit, now, URGENT_JOB.median_h * 3600, "COMPLETED")
        self.add(job)
        self.note(now, "urgent: %s submits %s (%d nodes, --segment=%d) %d" % (job.user, job.name, job.nodes, job.segment, job.id))

    def submit_dedup(self, now: float) -> None:
        """Submit the tiered scheme's CPU-only whole-node batch job, whose nodes keep idle GPUs."""
        cls = next(cls for cls in self.classes if cls.kind == "dedup")
        self.next_id += 1
        job = Job(self.next_id, cls, cls.users[0], cls.names[0], cls.limit, now, 4.5 * 3600, "COMPLETED")
        job.priority = now
        self.add(job)
        self.note(now, "batch: %s submits %s, %d whole nodes of CPU cores and no GPUs %d" % (job.user, job.name, job.nodes, job.id))

    def start(self, job: Job, placement: Dict[str, int], now: float) -> None:
        """Start job on placement."""
        for node, count in placement.items():
            free_cores = sorted(set(range(CPUS_PER_NODE)) - self.used_cores[node])
            if job.gpus:
                indices = sorted(set(range(GPUS_PER_NODE)) - self.used[node])[:count]
                bound = [cpu for gpu in indices for cpu in range(CPUS_PER_GPU * gpu, CPUS_PER_GPU * (gpu + 1))]
                cores = bound if not set(bound) & self.used_cores[node] else free_cores[: count * CPUS_PER_GPU]
                self.used[node].update(indices)
                job.alloc[node] = indices
            else:  # CPU-only work fills the second socket first, so it strands GPU 3 before GPU 0
                cores = free_cores[-count:]
                job.alloc[node] = []
            self.used_cores[node].update(cores)
            job.cores[node] = sorted(cores)
        job.start, job.state = now, "RUNNING"
        self.pending.remove(job)
        self.running[job.id] = job
        self.push(now + job.runtime, "end", job)
        if job.kind == "campaign" and now < self.t_end:
            self.submit_campaign_link(now + 60, after=job.id)
        if job.kind in ("urgent", "dedup"):
            self.note(now, "%s: %d starts on %s" % (job.part, job.id, hostlist(job.alloc)))

    def release(self, job: Job) -> None:
        """Return a running job's GPUs and cores."""
        del self.running[job.id]
        for node, indices in job.alloc.items():
            self.used[node].difference_update(indices)
            self.used_cores[node].difference_update(job.cores.get(node, []))

    def finish(self, job: Job, now: float, state: str) -> None:
        """End a running job and drain any draining node it leaves empty."""
        if job.id not in self.running:
            return
        self.release(job)
        job.end, job.state = now, state
        for outage in self.outages:
            if outage["kind"] == "maint" and outage["drained_at"] is None and not self.used_cores[outage["node"]]:
                self.plan_repair(outage, now, self.rng.uniform(1.5, 3.0))
                self.note(now, "maintenance: %s drained, back at %s" % (outage["node"], fmt_time(outage["end"])[11:16]))

    def requeue(self, job: Job, now: float) -> None:
        """Preempt a running job (PreemptMode=REQUEUE): it returns to the queue, held until BeginTime."""
        self.release(job)
        job.runs.append((job.start or now, now, hostlist(job.alloc)))
        job.start, job.end, job.state, job.alloc, job.cores = None, None, "PENDING", {}, {}
        job.begin = now + REQUEUE_DELAY
        self.pending.append(job)
        self.push(job.begin, "eligible", job)

    def waiting(self, job: Job, now: float) -> Optional[str]:
        """Return why job cannot be considered at now (BeginTime, Dependency, JobArrayTaskLimit), or None."""
        if job.begin > now:
            return "BeginTime"
        dependency = self.by_id.get(job.dependency) if job.dependency else None
        if dependency is not None and (dependency.end is None or dependency.end > now):
            return "Dependency"
        if (
            job.throttle
            and sum(1 for other in self.jobs if other.array_id == job.array_id and other.start is not None and other.start <= now and (other.end is None or other.end > now))
            >= job.throttle
        ):
            return "JobArrayTaskLimit"
        return None

    def preempt_for(self, head: Job, now: float) -> Optional[Dict[str, int]]:
        """Requeue the fewest, most recently started lower-tier preemptable jobs that let head start; return its placement."""
        victims = sorted(
            (job for job in self.running.values() if job.tier < head.tier and (self.partitions[job.part].preemptable or job.tier < self.partitions[head.part].preempts_below)),
            key=lambda job: (-(job.start or 0.0), job.id),
        )
        free, free_cores = self.free_gpus(), self.free_cores()
        chosen: List[Job] = []
        for victim in victims:
            chosen.append(victim)
            for node, indices in victim.alloc.items():
                if node in free:
                    free[node] += len(indices)
                    free_cores[node] += len(victim.cores[node])
            placement = place(head, free, free_cores, self.block_of)
            if placement:
                for job in chosen:
                    self.requeue(job, now)
                labels = ["%s %s" % (job.part, job.label) for job in chosen]
                more = " +%d more" % (len(labels) - 4) if len(labels) > 4 else ""
                self.note(now, "preempt: %s %d requeues %s%s" % (head.part, head.id, ", ".join(labels[:4]), more))
                return place(head, self.free_gpus(), self.free_cores(), self.block_of)
        return None

    def schedule(self, now: float) -> None:
        """Start jobs in PriorityTier then priority order, backfilling behind the first job that does not fit."""
        self.pending.sort(key=lambda job: (-job.tier, job.priority, job.id))
        shadow = None
        for job in list(self.pending)[:500]:
            if self.waiting(job, now):
                continue
            placement = place(job, self.free_gpus(), self.free_cores(), self.block_of)
            if shadow is None:
                if not placement:
                    placement = self.preempt_for(job, now)
                if placement:
                    self.start(job, placement, now)
                else:
                    shadow = self.shadow_time(job)
            elif placement and now + job.limit <= shadow:  # backfill must not delay the head job
                self.start(job, placement, now)

    def shadow_time(self, head: Job) -> float:
        """Return when head fits if running jobs end at their time limits."""
        free, free_cores = self.free_gpus(), self.free_cores()
        for job in sorted(self.running.values(), key=lambda running: (running.start or 0.0) + running.limit):
            for node, indices in job.alloc.items():
                if node in free:
                    free[node] += len(indices)
                    free_cores[node] += len(job.cores[node])
            if place(head, free, free_cores, self.block_of):
                return (job.start or 0.0) + job.limit
        return float("inf")

    def plan_repair(self, outage: Dict[str, Any], now: float, hours: float) -> None:
        """Note that an outage's node is free of jobs, and bring it back after some hours."""
        outage["drained_at"], outage["end"] = now, now + hours * 3600
        self.push(outage["end"], "repair", outage)

    def take_down(self, now: float, kind: str, node: str) -> None:
        """Fail a node, which ends its jobs, or drain it, which waits for them."""
        self.unavailable.add(node)
        outage: Dict[str, Any] = dict(node=node, kind="gpufail" if kind == "fail" else "maint", start=now, end=None, drained_at=None)
        self.outages.append(outage)
        if kind == "fail":
            killed = [job for job in self.running.values() if node in job.alloc]
            for job in killed:
                self.finish(job, now, "NODE_FAIL")
            self.plan_repair(outage, now, self.rng.uniform(3, 10))
            self.note(now, "GPU failure on %s: drained, NODE_FAIL %s" % (node, ", ".join(job.label for job in killed) or "no jobs"))
            return
        self.note(now, "maintenance: draining %s (firmware update)" % node)
        if not self.used_cores[node]:
            self.plan_repair(outage, now, 2)

    def handle(self, now: float, kind: str, payload: Any) -> None:
        """Apply one event; one that changes nothing ("eligible") only lets run() schedule again."""
        arrivals = {"campaign": self.submit_campaign_link, "submit": self.submit, "urgent": self.submit_urgent, "dedup": self.submit_dedup}
        if kind in arrivals:
            arrivals[kind](now)
        elif kind == "end":
            if payload.end is None and payload.start is not None and abs(payload.start + payload.runtime - now) < 1e-6:
                self.finish(payload, now, payload.outcome)
        elif kind == "cancel":
            if payload in self.pending:
                self.pending.remove(payload)
                payload.state, payload.end = "CANCELLED", now
        elif kind in ("fail", "drain"):
            if payload not in self.unavailable:
                self.take_down(now, kind, payload)
        elif kind == "repair":
            self.unavailable.discard(payload["node"])
            self.note(now, "%s is back in service" % payload["node"])

    def run(self, snapshot: Optional[Callable[[float], None]] = None, INTERVAL: int = 300) -> None:
        """Simulate from the warm-up start to the end of the window, calling snapshot at each capture time."""
        self.schedule_arrivals()
        self.schedule_outages()
        self.push(self.t0 + self.rng.uniform(0, 6 * 3600), "campaign")
        if self.scheme == "tiered":
            self.push(self.start_time + self.rng.uniform(13.5, 15.5) * 3600, "urgent")
            self.push(self.start_time + self.rng.uniform(6.0, 9.0) * 3600, "dedup")
        capture = snapshot or (lambda when: None)
        captures = [self.start_time + index * INTERVAL for index in range(int((self.t_end - self.start_time) // INTERVAL) + 1)]
        while self.events:
            now, _, kind, payload = heapq.heappop(self.events)
            while captures and captures[0] < now:
                capture(captures.pop(0))
            if now > self.t_end:
                break
            self.handle(now, kind, payload)
            self.schedule(now)
        for when in captures:
            capture(when)

    def node_state(self, node: str, now: float, busy: Set[int]) -> str:
        """Return the sinfo StateCompact of node at now, from its busy cores."""
        outage = next((o for o in self.outages if o["node"] == node and o["start"] <= now and (o["end"] is None or o["end"] > now)), None)
        if outage:
            return "drng" if outage["kind"] == "maint" and busy else "drain"
        if not busy:
            return "idle"
        return "alloc" if len(busy) == CPUS_PER_NODE else "mix"


def squeue_state(job: Job, now: float) -> Optional[str]:
    """Return job's squeue --states=all code at now: PD, R, or a final state within MinJobAge."""
    if job.submit > now:
        return None
    if job.start is not None and job.start <= now and (job.end is None or job.end > now):
        return "R"
    if job.end is not None and job.end <= now:
        return STATE_CODES[job.state] if now - job.end < MIN_JOB_AGE else None
    return "PD"


def write_snapshot(sim: Simulator, now: float, directory: str) -> Tuple[int, int, int]:
    """Write the squeue, sinfo, scontrol and topology traces at now; return running, pending, busy GPUs."""
    os.makedirs(directory, exist_ok=True)
    rows = [(job, squeue_state(job, now)) for job in sim.jobs]
    rows = [(job, state) for job, state in rows if state]
    running = [job for job, state in rows if state == "R"]
    pending = sorted((job for job, state in rows if state == "PD"), key=lambda job: (-job.tier, job.priority, job.id))
    head = next((job for job in pending if not sim.waiting(job, now)), None)
    used: Dict[str, Set[int]] = {node: set() for node in sim.nodes}
    cores: Dict[str, Set[int]] = {node: set() for node in sim.nodes}
    for job in running:
        for node, indices in job.alloc.items():
            used[node].update(indices)
            cores[node].update(job.cores[node])

    lines = []
    for job, state in sorted(rows, key=lambda item: (item[1] != "R", item[0].id)):
        if state == "PD":
            where = "(%s)" % (sim.waiting(job, now) or ("Resources" if job is head else "Priority"))
        else:
            where = hostlist(job.alloc)
        array_fields = [str(job.array_id), str(job.task)] if job.array_id is not None else [str(job.id), "N/A"]
        lines.append("|".join([job.label, job.user, state or "", job.part, str(job.cpus), where, job.tres, job.tres_per_node, "N/A"] + array_fields))
    write_text(os.path.join(directory, "squeue.txt"), lines)

    sinfo = []
    for partition in sim.partitions.values():
        for node in sim.nodes:
            busy = used[node]
            gres_used = "gpu:%d(IDX:%s)" % (len(busy), ranges(busy)) if busy else "gpu:0(IDX:N/A)"
            fields = [node, partition.name + ("*" if partition.default else ""), sim.node_state(node, now, cores[node]), str(CPUS_PER_NODE), "gpu:4(S:0-1)", gres_used, "up"]
            sinfo.append("|".join(fields))
    write_text(os.path.join(directory, "sinfo.txt"), sinfo)

    write_text(os.path.join(directory, "scontrol.txt"), "\n\n".join(scontrol_record(job, now) for job in sorted(running, key=lambda job: job.id)).splitlines())
    write_text(os.path.join(directory, "topology.txt"), topology_lines(sim.racks))
    return len(running), len(pending), sum(len(busy) for busy in used.values())


def scontrol_record(job: Job, now: float) -> str:
    """Return job's scontrol --details show jobs record."""
    header = "JobId=%d" % job.id
    if job.array_id is not None:
        header += " ArrayJobId=%d ArrayTaskId=%d ArrayTaskThrottle=%d" % (job.array_id, job.task or 0, job.throttle or 0)
    start = job.start or now
    tasks, per_task = (job.gpus, CPUS_PER_GPU) if job.gpus else (job.nodes, job.cpus_per_node)
    lines = [
        header + " JobName=%s" % job.name,
        "   UserId=%s(%d) GroupId=ml(2000) MCS_label=N/A" % (job.user, UIDS[job.user]),
        "   JobState=RUNNING Reason=None Dependency=(null)",
        "   Requeue=1 Restarts=%d BatchFlag=1 Reboot=0 ExitCode=0:0" % len(job.runs) if job.runs else None,
        "   RunTime=%s TimeLimit=%s TimeMin=N/A" % (slurm_duration(now - start), slurm_duration(job.limit)),
        "   SubmitTime=%s EligibleTime=%s" % (fmt_time(job.submit), fmt_time(job.begin or job.submit)),
        "   StartTime=%s EndTime=%s Deadline=N/A" % (fmt_time(start), fmt_time(start + job.limit)),
        "   Partition=%s AllocNode:Sid=login01:%d" % (job.part, 10000 + job.id % 50000),
        "   NodeList=%s" % hostlist(job.alloc),
        "   NumNodes=%d NumCPUs=%d NumTasks=%d CPUs/Task=%d ReqB:S:C:T=0:0:*:*" % (job.nodes, job.cpus, tasks, per_task),
        "   ReqTRES=%s" % job.tres,
        "   AllocTRES=%s" % job.tres,
    ]
    if job.segment and job.nodes > 1:
        lines.append("   Segment=%d" % job.segment)
    groups: Dict[Tuple[Tuple[int, ...], Tuple[int, ...]], List[str]] = {}
    for node, indices in sorted(job.alloc.items()):
        groups.setdefault((tuple(indices), tuple(job.cores[node])), []).append(node)
    for (indices, cpus), nodes in groups.items():
        if job.gpus:
            gres = " GRES=gpu:%d(IDX:%s)" % (len(indices), ranges(indices))
            mem = len(indices) * MEM_PER_GPU_MB
        else:
            gres, mem = "", len(cpus) * MEM_PER_CPU_MB
        lines.append("     Nodes=%s CPU_IDs=%s Mem=%d%s" % (hostlist(nodes), ranges(cpus), mem, gres))
    lines.append("   TresPerNode=%s" % job.tres_per_node)
    return "\n".join(line for line in lines if line is not None)


def topology_lines(racks: int) -> List[str]:
    """Return scontrol show topology for one 18-node block per rack."""
    return [
        ("BlockName=rack%02d BlockIndex=%d Nodes=" + NODE_PREFIX + "[%03d-%03d] BlockSize=%d")
        % (block + 1, block, block * NODES_PER_RACK + 1, (block + 1) * NODES_PER_RACK, NODES_PER_RACK)
        for block in range(racks)
    ]


def write_text(path: str, lines: Sequence[str]) -> None:
    """Write lines, newline-terminated; nothing for no lines."""
    with open(path, "w", encoding="utf-8", newline="\n") as stream:
        stream.write("".join(line + "\n" for line in lines))


def sacct_lines(sim: Simulator) -> List[str]:
    """Return sacct -a -X -P -D for every job that overlaps the window; -D adds each requeued run."""
    lines = ["JobID|JobIDRaw|JobName|User|Account|Partition|State|ExitCode|Submit|Start|End|Elapsed|Timelimit|NNodes|NCPUS|AllocTRES|NodeList|SubmitLine"]
    for job in sorted(sim.jobs, key=lambda job: job.id):
        end = job.end if job.end is not None and job.end <= sim.t_end else None
        if job.submit > sim.t_end or (end is not None and end < sim.start_time):
            continue
        for run_start, run_end, nodes in job.runs:
            fields = [job.label, str(job.id), job.name, job.user, "llm", job.part, "PREEMPTED", "0:15", fmt_time(job.submit), fmt_time(run_start), fmt_time(run_end)]
            fields += [slurm_duration(run_end - run_start), slurm_duration(job.limit), str(job.nodes), str(job.cpus), job.tres, nodes, job.submit_line()]
            lines.append("|".join(fields))
        started = job.start is not None and job.start <= sim.t_end
        state = job.state if end is not None else ("RUNNING" if started else "PENDING")
        exit_code = {"FAILED": "1:0", "TIMEOUT": "0:15", "CANCELLED": "0:15"}.get(state, "0:0")
        if state == "CANCELLED":
            state = "CANCELLED by %d" % UIDS[job.user]
        elapsed = ((end if end is not None else sim.t_end) - (job.start or 0.0)) if started else 0
        fields = [job.label, str(job.id), job.name, job.user, "llm", job.part, state, exit_code, fmt_time(job.submit), fmt_time(job.start if started else None)]
        fields += [fmt_time(end), slurm_duration(elapsed), slurm_duration(job.limit), str(job.nodes), str(job.cpus)]
        fields += [job.tres if started else "", hostlist(job.alloc) if started else "None assigned", job.submit_line()]
        lines.append("|".join(fields))
    return lines


def config_files(racks: int, partitions: Iterable[Partition]) -> Dict[str, List[str]]:
    """Return the topology.yaml and slurm.conf lines this trace assumes."""
    topology = ["- topology: racks", "  cluster_default: true", "  block:", "    block_sizes:", "      - %d" % NODES_PER_RACK, "    blocks:"]
    for block in range(racks):
        topology += ["      - block: rack%02d" % (block + 1), ("        nodes: " + NODE_PREFIX + "[%03d-%03d]") % (block * NODES_PER_RACK + 1, (block + 1) * NODES_PER_RACK)]
    last = racks * NODES_PER_RACK
    slurm_conf = [
        "SwitchType=switch/nvidia_imex",
        "TopologyPlugin=topology/block",
        "GresTypes=gpu",
        "SelectType=select/cons_tres",
        "SelectTypeParameters=CR_Core_Memory",
        "SchedulerType=sched/backfill",
        "PriorityType=priority/multifactor",
        "PreemptType=preempt/partition_prio",
        "PreemptMode=REQUEUE",
        "MinJobAge=%d" % MIN_JOB_AGE,
        ("NodeName=" + NODE_PREFIX + "[001-%03d] Sockets=2 CoresPerSocket=72 ThreadsPerCore=1 RealMemory=%d Gres=gpu:4") % (last, NODE_MEM_MB),
    ]
    for partition in partitions:
        line = ("PartitionName=%s Nodes=" + NODE_PREFIX + "[001-%03d] PriorityTier=%d MaxTime=%s") % (partition.name, last, partition.tier, slurm_duration(partition.max_time))
        line += " MaxNodes=%d" % (partition.max_nodes * racks) if partition.max_nodes else ""
        line += " PreemptMode=%s" % ("REQUEUE" if partition.preemptable else "OFF")
        line += " Default=YES" if partition.default else ""
        slurm_conf.append(line + " State=UP" + ("  # " + partition.note if partition.note else ""))
    return {"topology.yaml": topology, "slurm.conf.snippet": slurm_conf}


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Return the command-line options."""
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    parser.add_argument("--racks", type=int, default=1, dest="RACKS", help="racks (18-node topology blocks)")
    parser.add_argument("--hours", type=float, default=24, dest="HOURS", help="length of the visible window")
    parser.add_argument("--warmup", type=float, default=36, dest="WARMUP", help="hours simulated before the window, so long jobs are mid-flight")
    parser.add_argument("--interval", type=int, default=300, dest="INTERVAL", help="seconds between snapshots")
    parser.add_argument("--load", type=float, default=1.1, dest="LOAD", help="offered GPU load relative to capacity; above 1 keeps a queue")
    parser.add_argument("--start", default="2026-11-23T00:00:00", dest="START", help="UTC start of the window")
    parser.add_argument("--seed", type=int, default=2026, dest="SEED")
    parser.add_argument("--partitions", choices=sorted(SCHEMES), default="simple", dest="PARTITIONS", help="gpu and debug, or tiered common queue names")
    parser.add_argument("--out", default="rack-trace", dest="OUT", help="output directory")
    options = parser.parse_args(argv)
    if options.RACKS < 1 or options.INTERVAL < 1 or options.HOURS <= 2:
        parser.error("--racks and --interval must be positive and --hours above 2")
    return options


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Simulate, write the traces and print a one-line summary."""
    options = parse_args(argv)
    START = (datetime.datetime.strptime(options.START, "%Y-%m-%dT%H:%M:%S") - EPOCH).total_seconds()
    sim = Simulator(options.RACKS, START, options.HOURS, options.WARMUP, options.LOAD, options.SEED, options.PARTITIONS)
    os.makedirs(options.OUT, exist_ok=True)
    for name, lines in config_files(options.RACKS, sim.partitions.values()).items():
        write_text(os.path.join(options.OUT, name), lines)
    total_gpus = len(sim.nodes) * GPUS_PER_NODE
    utilization = ["snapshot,running_jobs,pending_jobs,busy_gpus,gpu_util"]
    busy_total = [0]

    def capture(now: float) -> None:
        stamp = utc(now).strftime("%Y%m%dT%H%M%S")
        running, pending, busy = write_snapshot(sim, now, os.path.join(options.OUT, "snapshots", stamp))
        utilization.append("%s,%d,%d,%d,%.3f" % (stamp, running, pending, busy, busy / float(total_gpus)))
        busy_total[0] += busy

    sim.run(capture, options.INTERVAL)
    sacct = sacct_lines(sim)
    write_text(os.path.join(options.OUT, "sacct.txt"), sacct)
    write_text(os.path.join(options.OUT, "utilization.csv"), utilization)
    write_text(os.path.join(options.OUT, "events.log"), ["%s %s" % (fmt_time(when), text) for when, text in sim.log if sim.start_time <= when <= sim.t_end])
    snapshots = len(utilization) - 1
    print(
        "%d racks, %d GPUs, %d snapshots, %d jobs, mean GPU utilization %.1f%%"
        % (options.RACKS, total_gpus, snapshots, len(sacct) - 1, 100.0 * busy_total[0] / (snapshots * total_gpus))
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
