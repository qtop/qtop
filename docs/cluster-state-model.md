# Cluster state model

`ClusterState` is the plain-data boundary between scheduler backends and the
rest of qtop. Its contract:

> Plugins produce normalized observations; qtop derives views; FinOps adapters
> derive usage and cost records.

A `ClusterState` describes what one backend reported about one cluster at one
poll. It is not a history, a usage record or a bill. Anything derived from it,
such as the terminal views or future cost records, belongs outside it.

## Schema versions

| Version | Shape | Produced by |
|---|---|---|
| 1 | `{"jobs", "nodes", "queues"}` plus optional `*_diagnostics` | every current plugin, and existing snapshots and archives |
| 2 | version 1 plus `"schema_version": 2` and `"source": {"backend", "cluster_id"}` | backends that know their cluster's identity (opt-in) |
| 3 beta1 | version 2 plus `"schema_version": 3, "schema_revision": "beta1"` and optional workload `parent_qid` | experimental imported observations only |

A state without `schema_version` is version 1, and `"schema_version": 1` means
the same. `validate_cluster_state()` in
[core_cluster_state.py](../qtop_py/core_cluster_state.py) rejects unsupported versions and beta revisions, a
`source` in version 1, and version 2 fields (`qid`, `kind`) in a version 1
state, so a record's meaning never depends on guessing. Snapshot archives keep
`format_version: 1`, because the archive layout is unchanged. The state inside
an archive carries its own version, so old archives replay unchanged.

The version 2 envelope is opt-in. A version 2 state requires `source`; `qid`
and job `kind` remain optional:

```python
ClusterState = {
    "schema_version": 2,
    "source": {"backend": "slurm", "cluster_id": "cluster-a"},
    "jobs": [{"id": "42", ..., "qid": "slurm:cluster-a:42", "kind": "job"}],
    "nodes": [{"domainname": "node001", ..., "qid": "slurm:cluster-a:node001"}],
    "queues": [...],
}
```

- `source.backend` names the plugin, and the operator chooses `source.cluster_id`.
  Both are nonempty text without `:`.
- `qid` on jobs, nodes and queues must equal `"<backend>:<cluster_id>:<native-id>"`,
  where the native ID is the job's `id`, the node's `domainname` or the queue's
  `name`. It is unique within its relation, so qids from different backends or
  clusters cannot collide when observations are combined. A job, a node and a
  queue may share a native ID.
  `qid` stands for *qualified ID*: the backend's own job ID or node name,
  qualified by its source. It is deliberately not called `uid`, which in qtop
  means a Unix user ID, and it promises no more persistence than the backend
  identifier inside it (see [Identity lifetime](#identity-lifetime)).
- `kind` on jobs is one of `job`, `pod`, `vm` or `task`. Nodes have no kind.
- Existing fields are unchanged: `id`, `domainname`, `core_job_map`, the GPU and
  MIG descriptors, and the CPU allocation source. Views keep using them, and
  `qid` is never needed to render.

Anonymization ([core_sample.py](../qtop_py/core_sample.py)) keeps the backend, masks
`cluster_id`, and rebuilds each `qid` from the backend, the masked cluster ID
and the record's already-masked `id`, `domainname` or queue `name`. Queues,
like jobs and nodes, are rebuilt from known fields only, so an unknown field
that might hold a name is dropped. A masked qid therefore
still matches the masked job IDs in `core_job_map` and the other references.
`kind` is kept. Original identifiers never reach an archive.

### Compatibility across releases

A newer qtop reads states that older releases wrote; an older qtop may not read
newer ones. Version 1 is not versioned further, so a state's fields, not a number,
show which release wrote it. Releases that changed what version 1 states carry:

| Release | Change | Newer qtop reading older states | Older qtop reading newer states |
|---|---|---|---|
| 0.9.20261127 | `slurm_gpu_configured`, `slurm_gpu_used` and `slurm_gpu_bindings` became the neutral `gpu_configured`, `gpu_used` and `gpu_bindings`; `cpu_allocation_source` value `slurm` became `scheduler`; Flux adds `flux_diagnostics` | Renamed on load | Rejected (`cpu_allocation_source must be slurm, estimated or none`; unknown `flux_diagnostics`) |
| 0.9.20261226 | `--json` adds `qtop_version` and the `tier` of each node; `-E` exports, recordings and support snapshots do not carry them | Nothing to do | Saved `--json` output is rejected (unknown `qtop_version`); the others load as before |
| 0.9.20270101 | Jobs carry their `name`; `--json` adds `cluster_name`, which `-E` exports, recordings and support snapshots do not carry | Nothing to do | Saved `--json` output is rejected (unknown `cluster_name`, `qtop_version`); the others load as before |

A support snapshot (`-L`) opens in the release that wrote it or a newer one. From
0.9.20261127, `--load-sample` reads tolerantly: what a newer release adds that this
one does not know (a `<name>_diagnostics` block or counter, a placement source) is
ignored with one warning instead of failing. If it still does not load, qtop
suggests `--best-effort` (`salvage_cluster_state()`), which keeps each record valid
on its own and reports what it dropped. Live collection stays strict, so a
backend's own mistakes still fail. Tools that read `-E` exports name the new fields
after upgrading.

### Compatibility rules

1. **Classify each change.** Additive: a new optional job or node field that older
   readers ignore. Breaking for older readers: a rename, a removed field, a new
   value in a closed set (such as `cpu_allocation_source`), a new top-level key, or
   a stricter check.
2. **Read old, write new.** Keep an upgrade-on-read for every rename
   (`schedulers/resources.py` `upgrade_node()`), at least until 1.0, and test it
   with a state as the older release wrote it.
3. **Be strict with scheduler input, tolerant with qtop's own saved states**
   (`validate_cluster_state(..., tolerant=True)`), so older releases lose detail
   instead of failing on what newer ones add; when even that fails, offer
   `--best-effort` (`salvage_cluster_state()`), which keeps what is readable.
4. **Neutral by default.** A field that more than one scheduler could fill gets an
   unprefixed name defined in core; a backend prefix marks facts only one
   scheduler has.
5. **Change the contract in one PR:** `schema/cluster-state.cue` and its JSON
   Schema mirror `schema/cluster-state.schema.json`,
   `tests/schema_cases.json`, the Python validator, this file's compatibility
   table, and a CHANGELOG line that says what older qtop does with the new states.
6. **Check both directions:** `make dev-state-compat` collects every committed sample
   here and in the last release (a temporary git worktree) and validates each side's
   states with the other's code. Newer must always read older; older may fail to
   read newer only when the table above has a row for this release, or with
   `--allow-forward-break`. CI runs it on every PR (`make ci-state-compat`); a
   `state-compat: skipped (<reason>)` note in the PR or a commit skips it.
7. **Before 1.0**, breaking changes are allowed under rules 5 and 6. **From 1.0**,
   version 1 field names and values are frozen; breaking changes take a new
   `schema_version` (or a schema 3 beta).

## Logical relations

These are logical relations, not tables. Each row says where the relation lives
today.

| Relation | Purpose | Current representation |
|---|---|---|
| observation | schema, backend, cluster identity | the version 2 envelope (`schema_version`, `source`) |
| workload | identity, state, ownership | `jobs` (`id`, `qid`, `kind`, `user`, `state`) |
| resource | nodes, GPUs, MIG, capacity, hierarchy | `nodes` (`np`, neutral `gpu_*` descriptors, `qid`) |
| resource_request | requested resources and constraints | future optional extension; today only backend text such as `slurm_tres_per_node` |
| allocation | actual assignments, exact or estimated | `core_job_map`, `gpu_bindings`, `cpu_allocation_source`; predictions are a separate future relation |
| scheduling_domain | queues, partitions and analogous domains | `queues`, and `queue` on jobs, `qname` on nodes |

**Scheduling domains** preserve backend-defined meanings: Slurm partitions,
PBS queues, SGE cluster queues and queue instances (`queue@host`), and OAR
queues. Future Flux scheduler scopes, Kubernetes namespaces and OpenStack
projects must retain their distinct semantics; a namespace or project is not
automatically a queue or an execution container. SGE queue instances must keep
their host-specific identities, and SGE slots are not necessarily CPU cores.
A Slurm partition's limits, a PBS queue's limits and a Kubernetes quota mean
different things, and a job may belong to several domains at once.
The `queues` key stays for compatibility. Each domain's meaning comes from its
backend, so nothing in qtop may compare domains across backends beyond their
name and job counts.

## Identity lifetime

A `qid` is only as durable as the backend identifier it wraps. qtop adds a
namespace, never persistence:

- **Slurm and PBS job IDs** are unique within one cluster, until the counter
  wraps or the controller's state is reset. They are not stable across
  clusters, and a reused ID is a new job.
- **Slurm array and heterogeneous components** are identified by `id` (`101_3`,
  `101+1`), exactly as today.
- **Node names** stay stable while the node stays configured. A renamed or
  reinstalled host is, as far as qtop can tell, the same or a different node.
- **Kubernetes pod UIDs and OpenStack server UUIDs**, when such plugins exist,
  are unique by design, so their qids inherit that guarantee.

A backend that cannot name its cluster or its records stably omits `source`
and `qid` and stays at version 1. A consumer must not treat equal qids in two
observations as the same entity beyond what the backend guarantees.

## Requests, allocations, utilization, consumption and cost

- **Request:** what a workload asked for (CPUs, GPUs, memory, constraints).
  It is not modelled yet; backend text such as `slurm_tres_per_node` is carried
  verbatim.
- **Capacity:** what a node offers in the backend's own unit (`np`: logical
  CPUs, slots, allocatable CPUs or OAR resources; `gpu_configured`).
- **Allocation:** what the scheduler assigned. Today that is
  per-CPU (`core_job_map`) and per-accelerator (`gpu_used`, `gpu_bindings`).
  `cpu_allocation_source` says whether the placement is exact (`scheduler`:
  Slurm `CPU_IDs`, single-owner Flux nodes) or `estimated` (qtop laid out
  counts: LSF, HTCondor, SGE, Kubernetes requests, Slurm without `CPU_IDs`).
  Allocation granularity is the finest unit the backend reports. The `gpu_*`
  fields hold every accelerator kind (`kind`: gpu, tpu, npu); their names are
  kept for compatibility.
- **Utilization:** how busy the allocated resources actually were, measured
  on the node (for example DCGM). qtop does not observe it.
- **Consumption and cost:** resource quantity over time (for example
  `ConsumedQuantity` in `ConsumedUnit` such as CPU-hours) and its price, as
  FOCUS defines them. They need intervals and live in FinOps adapters, not in
  an observation. FOCUS "allocated" columns (split cost allocation) share
  costs among consumers; they are not scheduler allocations.

## OpenTelemetry names

qtop writes no OpenTelemetry data, and its keys and metrics keep their names unless you
ask for others. This table gives the matching OpenTelemetry names, for `--name-map` below
or for a collector that renames them. Names under `qtop.` are a
proposal; the others are in the
[OpenTelemetry semantic conventions 1.46.0](https://github.com/open-telemetry/semantic-conventions/tree/v1.46.0),
which come first where they fit.

| OpenTelemetry name | `qtop --json` | `--metrics-out` |
|---|---|---|
| `qtop.scheduler.name` | - | `scheduler` of `qtop_info` |
| `qtop.cluster.id` | `source.cluster_id`, from schema 2 | - |
| `qtop.cluster.name` | `cluster_name`, where the scheduler says it | - |
| `qtop.queue.name` | `queue.name`, `job.queue` | `queue` |
| `host.name`; on Kubernetes `k8s.node.name` | `node.domainname` | `Hostname` |
| `qtop.node.state` | `node.state`, in the scheduler's letters | `state` of `qtop_node_tier` |
| `qtop.node.tier` | `node.tier`, the same words for every scheduler | `tier` |
| `qtop.node.cpus`; on Kubernetes `k8s.node.cpu.allocatable` | `node.np` | `qtop_node_cpus` |
| `qtop.node.gpus` | sum of `count` in `node.gpu_configured` | `qtop_node_accelerators` |
| `qtop.job.id` | `job.id` | `hpc_job` |
| `qtop.job.name` | `job.name`, where the scheduler gives it whole | - |
| `k8s.namespace.name`, `k8s.pod.name` | `job.id`, as `namespace/pod` | `namespace`, `pod` |
| `user.name` | `job.user`; on Kubernetes the namespace | `user`, only with `--metrics-users` |
| `qtop.job.state` | `job.accounting_state`, else `job.state` | `state` of `qtop_queue_jobs` |
| `qtop.job.request.*` | not as numbers; Slurm's own text in `job.slurm_tres_per_node` and `job.slurm_tres_per_task` | - |

- **Not collected:** the cluster's site, the scheduler's version, a queue's
  type, priority and time limit, a node's memory.
- **`hw.gpu.*` does not fit:** those metrics measure a GPU (utilization, memory, errors);
  qtop reports what the scheduler allocated. Its GPU labels follow `dcgm-exporter`,
  so that [the two can be joined](documentation.md#prometheus-metrics).
- **Job IDs and user names** make many series and identify people: qtop puts job IDs
  only on accelerator metrics, and user names only where asked.

### Names of your own: `--name-map`

```sh
qtop --json --name-map opentelemetry                       # the table above
qtop -O --metrics-out qtop.prom --name-map my-names.yaml   # your own
```

A table is a file with one name a line, qtop's on the left:

```yaml
job.id: slurm.job.id               # a key of --json, as record.key
Hostname: host.name                # a label of --metrics-out
qtop_node_cpus: site_cores         # a metric
qtop_node_tier.state: node_state   # a label of this metric only
```

Start from a copy of [schema/names-opentelemetry.yaml](../schema/names-opentelemetry.yaml).
What it does not list keeps its name. qtop refuses a name it does not know on the left,
and two that would become the same.

- In `--metrics-out` a dot becomes `_` (`host_name`), as is usual for Prometheus.
- Lists inside a record, such as `gpu_configured`, keep their keys.
- `-E`, `--record` and support snapshots keep qtop's names, so that qtop can read them
  back. `--schema` describes those names, not the renamed ones.
- A renamed `Hostname`, `gpu` or `hpc_job` no longer joins `dcgm-exporter`'s metrics, nor
  fits the dashboard in `docs/grafana`.

### What each scheduler calls it

| Scheduler | Node | `qtop.node.cpus` counts | `qtop.queue.name` | Job state: running, waiting |
|---|---|---|---|---|
| Slurm | `NodeName` | `CPUs` | partition; the first, if a job names several | `R`, `PD` |
| PBS, Torque | node of `pbsnodes` | `np`, else `resources_available.ncpus`, else `pcpus` | queue | `R`, `Q` |
| SGE | `hostname` | `num_proc` | queue (`qname`) | `r`, `qw` |
| OAR | host of `oarnodes` | its resources | queue | `R`, `W` |
| LSF | `HOST_NAME` | slots (`MAX`) | queue | `RUN`, `PEND` |
| HTCondor | `Machine` | `TotalSlotCpus`, else `Cpus` | `AcctGroup` | `R`, `I` |
| Flux | host of `flux resource R` | cores | queue | `R`, `S` |
| Kubernetes | node | allocatable `cpu`, rounded up | Kueue queue | `R`, `Q` (a `Pending` pod with no node) |

Slurm and Kubernetes jobs also have `accounting_state`: `running`, `queued` or `other`.

### Example and samples

[contrib/otel/collector.yaml](../contrib/otel/collector.yaml) has the OpenTelemetry
Collector read `--metrics-out`, through node_exporter, and `--json`, as a file, and
rename both, dots included. It expects qtop's own names, so without `--name-map`. A metric and the log record of a job, as the collector shows them:

```text
Name: qtop.node.cpus    host.name: h100nvl01    Value: 64
Name: qtop_queue_jobs   qtop.queue.name: gpu    qtop.job.state: running    Value: 4

LogRecord  qtop.job.id: 401    user.name: alice    qtop.queue.name: gpu    qtop.job.state: running
```

There is no sample trace: a job's span needs its start and end, and qtop has only
`job.submit_time`. A trace of qtop's own collection would say nothing about the jobs.

## Extending the schema

[Issue #593](https://github.com/qtop/qtop/issues/593) proposes typed sparse
relations (requests, allocations, topology, capacity pools, predictions). The
current schema is ready for them without carrying any of them:

- **The top level is closed.** `validate_cluster_state()` accepts only the
  relations, the known `*_diagnostics` and the envelope keys of the state's
  version (`SCHEMA_KEYS` in [core_cluster_state.py](../qtop_py/core_cluster_state.py)),
  and names any other key in its error. An older qtop therefore rejects a
  newer observation instead of silently showing part of it. A new top-level
  collection is one new `SCHEMA_KEYS` row, that is a new `schema_version`, plus
  its own validation; versions 1 and 2 keep their meaning.
- **Records are open but unvalidated.** Unknown record fields pass validation
  and are dropped by anonymization, which rebuilds jobs, nodes and queues from
  known fields. A new field that holds an identifier or a name must land with
  its validation and its masking in the same change (issue #593, invariant E12).
- **References use typed qids.** Every job, node and queue can already carry a
  validated qid. A future reference must also identify its entity relation,
  either through a type-specific field such as `workload_qid` or an explicit
  entity type. The same qid text may identify a job, a node and a queue in one
  observation; bare qid text is not a globally unique reference. References
  are scoped to an observation and inherit the backend's identity lifetime.
- **Absent is not empty.** A backend omits what it did not observe; it never
  emits empty collections or maps for completeness.
- **Predictions stay apart.** `core_job_map` holds actual or estimated
  assignments only (`cpu_allocation_source`), never predicted ones.

### Future extension contracts

The following contracts follow the
[compatibility guidance for issue #593](https://github.com/qtop/qtop/issues/593#issuecomment-6793829851).
They describe future capabilities beyond the minimal workload containment
implemented in [experimental schema 3 beta1](#experimental-schema-3-beta1).
Further implementation requires backend evidence, a consumer, validation,
anonymization and replay tests.
Existing `jobs`, `nodes`, `queues` and CPU/GPU maps remain authoritative for
current renderers. Plugin paths, discovery and entry points stay unchanged.

**Relationships remain distinct.** A future relation must declare its kind
and typed endpoints, preserving its backend meaning and provenance:

| Relationship | Meaning and safeguard |
|---|---|
| Workload containment | True execution nesting; a proposed `parent_qid` is only a convenience for this relation. Parent edges must be acyclic within the workload containment relation. |
| Controller ownership | For example, Kubernetes Deployment to ReplicaSet to Pod; ownership does not imply execution containment or resource allocation. |
| Resource containment | For example, GPU to node to tray to rack; validate cycles separately from workload containment. |
| Delegation | A parent reservation or nested Flux instance makes resources available to children; child consumption must not be added again to the parent's reserved capacity. |
| Domain or group membership | Administrative or scheduling scope, possibly many-to-many; membership does not imply physical containment. |
| Fabric membership and connectivity | Independent, potentially overlapping fabrics; membership alone promises no link, reachability, bandwidth or scheduling permission. |
| Workload dependency | A prerequisite and its backend condition; a predecessor absent from this observation is not necessarily invalid or completed. |
| Allocation | A workload's actual assignment to resources, with exact or estimated provenance; it is separate from requests, delegation and predicted placement. |

Each implemented relation must define how unresolved endpoints are handled.
Do not invent missing entities, infer connectivity from a host group, or use
controller ownership or project membership as a workload parent.

**Quantities carry units and semantics.** An identifiable GPU is a resource;
its HBM capacity is a quantity. A future quantity must identify its subject,
dimension, value, unit and source, and distinguish physical capacity,
allocatable capacity, request, limit, reservation, allocation, measured
utilization and administrative quota. Preserve source units or document an
explicit conversion before comparing or aggregating values. Missing,
unsupported or unknown information stays absent; a measured zero or observed
empty set is a distinct fact. Do not create objects per core, byte or other
quantity unit.

**Shared capacity is not additive by default.** Future capacity pools may
overlap or constrain several resources at once, such as fabric bandwidth,
rack power, storage throughput or licences. Record membership separately from
the pool's limit, unit and policy. Aggregation must account for overlapping
pools and nested reservations without double-counting. Pool membership alone
does not establish available capacity or a bandwidth guarantee; path,
direction and contention semantics need backend evidence before use.

**Attributes and policy stay sparse and namespaced.** Future metadata uses
collision-safe names such as `backend:key` or `site:key`; unknown attributes
must not become generic scheduling policy. Preserve native best-effort and
preemption semantics. Unsupported attributes are omitted, with no mandatory
empty dictionary per job or node. This documents a naming convention, not an
accepted `attributes` or `extensions` field or a policy language.

**Predictions require their own contract.** Before adding predicted starts or
placements, define scheduler-sourced versus estimated provenance and freshness.
Predictions never populate actual occupancy maps. Time-series accounting,
FinOps intervals, constraint evaluation and scheduling solvers stay outside
the display path.

**Implementation needs evidence.** Preserve schema-1 replay, schema-2 round
trips, Python 3.6 support and current CLI/watch rendering. New identifiers and
relations need anonymized referential-integrity tests; containment needs cycle
and missing-parent cases; dependencies need absent predecessors; overlapping
fabrics and pools need tests against false connectivity and double-counting.
Measure time and memory before and after on representative 100, 1,000 and
10,000-node fixtures, including observations without the extension. Do not
build graphs, indexes or empty extension objects unconditionally. A documented
contract alone establishes neither an adapter nor operational NVL72 support.

Open decisions, left to issue #593 on purpose:

- The shape and version/revision of future collections, including whether a
  future branch admits an `extensions` namespace. Schema 1/2 and schema 3
  beta1 remain closed to new top-level collections; preserve their meanings.
- Whether `kind` stays a closed list (`JOB_KINDS`) or allows namespaced kinds.
- Resource containment and other relation shapes, topology vocabulary,
  canonical units and conversions, and prediction provenance/freshness.
  Workload `parent_qid` is already defined by schema 3 beta1 below; it does
  not represent controller ownership, resource containment or delegation.

## Experimental schema 3 beta1

Opt in with `"schema_version": 3, "schema_revision": "beta1"` and schema-2
`source`. Jobs alone gain optional `parent_qid` for true workload containment;
it requires the child's `qid` and a nonempty parent ID in the same namespace.
Cycles are rejected; an absent parent is allowed and is not synthesized.
Schemas 1 and 2 reject this reserved field. Anonymization rebuilds the reference
using the job-ID mapping and masked cluster ID, including for absent parents.
No backend emits beta1 automatically; legacy maps still drive rendering.
Future betas may require migration; unsupported revisions and collections fail.

## Legacy view projection

The current validator requires CPU capacity (`np`, a nonnegative integer in the backend's
unit; text, which some backends give and exports before 0.9.20261226 hold, becomes a number), `core_job_map`
and legacy job/node/domain fields. Adding `pod`, `vm` or `task` as a job kind
does not itself implement a backend or general resource accounting. Current
built-in plugins still emit schema 1; schema-2 production needs an agreed
cluster identity configuration.

A backend reporting quantities or unknown placement needs an explicit display
projection/capability contract before using the CPU grid. Preserve requests,
limits and allocations separately, and show unavailable detail without
inventing core assignments or treating missing data as measured zero.
The generic quantity and projection contracts remain future work.

## Deferred on purpose

- Generic `resource_requests` and `allocations` collections. The future
  contract: each record references a workload `qid` and a resource `qid` from
  the same observation, with a quantity and the backend's unit, plus an exact or
  estimated flag. The existing per-node maps stay the fast path for views.
- Plugins emitting version 2. That needs a configured `cluster_id`, which is a
  new configuration key to agree first.
- Timestamps, usage intervals, FOCUS fields, billing, event history, databases
  and resource graphs or hierarchies beyond today's GPU and MIG descriptors.

## Developer compatibility check

With Go 1.26+ installed (CUE library pinned in `tools/schema-compat/go.mod`), compare two self-contained CUE files that each define
`#ClusterState` (override with `SCHEMA_DEFINITION` for another definition):

```console
make dev-schema-compat BASE_SCHEMA=schema/cluster-state.cue PROPOSED_SCHEMA=/path/to/proposed.cue
make dev-schema-compat-test
```

Preserve the baseline from a reviewed commit before editing; comparing an
edited file to itself proves nothing. The proposed supported-version union
must subsume the baseline; retaining old
version branches permits a new version without changing old observations.
The checker uses CUE's pinned Go library, normalizes required constraints for
concrete JSON data, and checks nested record openness explicitly. Defaults do
not hide allowed alternatives. Checks beyond 64 nesting levels or comparisons
CUE cannot establish fail conservatively. Compilation, missing files
and missing definitions also fail. Dependencies download on first use.
The checked-in schema is a structural contract, not Python-validator parity:
QID equality/uniqueness, cycles, numeric-string bounds and scheduler extensions
still require Python tests. This optional developer tool adds no qtop runtime
dependency. Run directly without Make using `go -C tools/schema-compat run
-mod=readonly . -base /absolute/baseline.cue -proposed /absolute/proposed.cue`.

The shared tests/schema_cases.json corpus runs through both the Python validator
and the CUE contract tests in schema-ci. Each case declares structural (CUE)
and semantic (Python) validity separately: QID equality remains Python-owned.
Add version acceptance and rejection examples there when extending the schema.
