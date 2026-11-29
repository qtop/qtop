# Synthetic Slurm JSON fixtures

These MIT-licensed examples are authored for qtop, not captured from a cluster.
They model data_parser/v0.0.40, v0.0.43, v0.0.44, v0.0.45 and v0.0.46
response shapes. Versions 41 and 42 exercise the shared v43 allocation shape.
Core/socket layouts and CPU_IDs conversion were checked against SchedMD Slurm parser sources at tags
slurm-24-05-0-1, slurm-24-11-0-1, slurm-25-05-0-1, slurm-25-11-0-1 and
slurm-26-05-0-1 under src/plugins/data_parser/. The newer allocation field
names are stable across those supported versions.

Each family contains two running heterogeneous components, a pending array
task with multiple eligible partitions, uneven allocations, two-thread cores,
GPU/MIG index metadata, a drained node and an empty inactive partition.
Slurm JSON node CPU IDs are checked against corresponding legacy CPU_IDs in
the tests. The conversion follows src/scontrol/info_job.c: each allocated
core j expands to CPU IDs j * threads + k, using node thread counts.
Fields unrelated to this backend are deliberately omitted.

## Version 44-46 source review

Reviewed against SchedMD tag `slurm-26-11-0-1` (Slurm 26.11.0), commit
`7a94f2a5580b4e0f5e99b8228db53cd6763302e1`:
https://github.com/SchedMD/slurm/tree/7a94f2a5580b4e0f5e99b8228db53cd6763302e1/src/plugins/data_parser

The first review used the 26.11.0rc1 tag; up to 26.11.0 the data parser changed
only in v0.0.46: a new node field `hres` (HRES layers), which qtop ignores, and
how request input is parsed, which does not affect dumped responses. The v0.0.46
fixtures with `hres` added to every node yield the same cluster state.

For each version, `parsers.c` defines `NODE`, `JOB_INFO`, `PARTITION_INFO`,
`JOB_RES`, `JOB_RES_NODE`, `JOB_RES_SOCKET`, `JOB_RES_CORE` and the custom
`_dump_node_res` / `JOB_INFO_GRES_DETAIL` dumpers. The consumed field paths
and types agree across these versions:

- Job/array/heterogeneous IDs retain their UINT32/UINT32_NO_VAL forms.
- Job CPU requests use UINT32_NO_VAL; allocation CPU counts remain integers.
- Allocation nodes remain under `job_resources.nodes.allocation`, with
  per-node `cpus.count`, socket/core indices and core-status flags.
- `UNALLOCATED` and `ALLOCATED, IN_USE` retain explicit core bitmap meaning.
- Node CPU/socket/core/thread counts, GRES strings, per-node job GRES details,
  partition memberships and `partition.state` retain their existing shapes.

The v44-46 fixtures include unset/set integer wrappers, all socket/core rows
(including unallocated cores), per-node memory, uneven CPU allocation and
GPU/MIG bindings. These independent on-disk responses use the same cluster
scenario so normalized output can be compared directly. They are hand-built
schema subsets, not full response-schema conformance or real RPC evidence.
Version 46 is also checked against a real Slurm 26.11.0 capture, below.
The shared contract tests cover malformed/mixed versions, missing allocation
information, overlap, SMT estimates, arrays, anonymization and replay.

## Captured from Slurm 26.11.0 (v0.0.46_slurm_26_11_special)

Unlike the synthetic families, this one is real `scontrol --json show partitions`,
`nodes` and `jobs` output from Slurm 26.11.0 built from source
(`slurm-26.11.0.tar.bz2`) in a Rocky Linux 9 container: one slurmctld and one slurmd per
node, `SlurmdParameters=config_overrides` so four 8-CPU nodes (1 socket, 4 cores, 2
threads), a 16-CPU node with four typed GPUs and a node that never registers fit on
one host. `CR_Core` allocates whole cores, so `job_resources.cpus` is 1 for a one-task
job while its node allocation and top-level `cpus` are 2. Jobs: throttled, stepped,
single-task and held arrays; heterogeneous jobs across partitions, running and
pending; typed, untyped and unsatisfiable GPU requests; held, dependent, begin-time,
exclusive, multi-node, overcommitted and suspended jobs; a job named `a|b c=d`; a
drained node and a partition pending in three partitions. Job 16 started on the
CPUs of suspended job 28 (both report CPU_IDs 4-5 on n04): Slurm lends a suspended
job's CPUs, and sinfo does not count them as allocated. Node x01 never registers
(`UNKNOWN+NOT_RESPONDING`, sinfo `unk*`).

Record keys qtop does not read were removed (a key stays when removing it changes
qtop's cluster state) and each record is on one line, so the files are a subset of
the response. `squeue --json --states=all` returned the same job records, so this set
also stands for `--slurm-json-squeue`. The matching text traces are
`tests/plugins/slurm_samples/slurm_26_11_special`; its `scontrol.txt` keeps only the
lines qtop reads (the `JobId=` header, `UserId`, `JobState`, `Partition`, `NodeList`,
`NumNodes` and per-node `Nodes=` lines), with the same cluster state as the full output. Slurm's own `squeue -r` lists 3,333
rows for `--array=0-9999:3` (tasks 0-9996) and omits the last task, while `scontrol`
and the JSON report `0-9999:3`; the held array here, `0-30:3`, shows the same in both
samples (job `29_30` is in the JSON only).

