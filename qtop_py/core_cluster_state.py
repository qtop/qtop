## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##

"""Small, scheduler-neutral data transformations for cluster snapshots."""

import copy
import logging
import re
from typing import TYPE_CHECKING, Dict, List, Optional, Sequence, Set, Tuple, cast

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import ClusterState, Job, Node, Queue, RawQueue

from qtop_py.core_errors import SchedulerInputError
from qtop_py.core_safety import MAX_CORES_PER_NODE
from qtop_py.schedulers import details, resources
from qtop_py.schedulers.metadata import extensions, validate_diagnostics, validate_record_extensions

logger = logging.getLogger(__name__)

CLUSTER_STATE_KEYS: "Final" = ("jobs", "nodes", "queues")
# Schema 1 is the bare jobs/nodes/queues state, with no envelope. Schema 2 adds the
# observation envelope, an optional qid on jobs, nodes and queues, and job kind (docs/cluster-state-model.md).
ENVELOPE_KEYS: "Final" = ("schema_version", "source")
WRITER_KEY: "Final" = "qtop_version"  # which qtop printed the state: only in --json, allowed in every schema version
CLUSTER_KEY: "Final" = "cluster_name"  # what the scheduler calls the cluster, allowed in every schema version
# The top level is closed: every key is a relation, a scheduler's diagnostics or one of these envelope keys
# of the state's schema version. A new top-level collection (issue #593) is a new row here, i.e. a new
# schema version, so an older reader rejects it instead of silently dropping data it cannot see.
SCHEMA_KEYS: "Final" = {
    1: frozenset(("schema_version", WRITER_KEY, CLUSTER_KEY)),
    2: frozenset(ENVELOPE_KEYS + (WRITER_KEY, CLUSTER_KEY)),
    3: frozenset(ENVELOPE_KEYS + ("schema_revision", WRITER_KEY, CLUSTER_KEY)),
}
JOB_KINDS: "Final" = ("job", "pod", "vm", "task")
NATIVE_IDS: "Final" = {"jobs": "id", "nodes": "domainname", "queues": "name"}  # the native ID inside each relation's qid


def build_cluster_state(
    job_ids: Sequence[str],
    users: Sequence[str],
    job_states: Sequence[str],
    job_queues: Sequence[str],
    nodes: "Sequence[Node]",
    queues: "Sequence[RawQueue]",
) -> "ClusterState":
    """Return the deliberately boring public representation of a cluster."""
    if len({len(values) for values in (job_ids, users, job_states, job_queues)}) != 1:
        raise SchedulerInputError("job IDs, users, states and queues must have equal lengths")
    jobs: List[Job] = [
        {
            "id": re.sub(r"\[\]$", "", job_id),
            "user": user,
            "state": state,
            "queue": queue,
        }
        for job_id, user, state, queue in zip(job_ids, users, job_states, job_queues)
    ]
    normalized_queues: List[Queue] = [
        {
            "name": queue["queue_name"],
            "limit": str(queue["lm"]),
            "queued": int(queue["queued"]),
            "running": int(queue["run"]),
            "state": queue["state"],
        }
        for queue in queues
    ]
    # Nodes are handed over, not copied: every consumer copies at its own boundary
    # (Snapshot.from_cluster_state, sample.anonymize_state), so a copy here was a second one.
    return {
        "jobs": jobs,
        "nodes": list(nodes),
        "queues": normalized_queues,
    }


def _record(value: object, label: str) -> Dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in cast(Dict[object, object], value)):
        raise TypeError("%s must be an object with string keys" % label)
    return cast(Dict[str, object], value)


_CORE_KEY_TYPES = frozenset((int, str))
_TEXT_TYPE = frozenset((str,))
_CORE_INT_TYPE = frozenset((int,))
_CORE_TEXT = re.compile(r"0|[1-9][0-9]*")  # str(int) of a core, as mvu_query reads it


def _core_job_map_types_valid(cores: Dict[object, object]) -> bool:
    """Check every core is an int or str and every job a str."""
    # Fast path: exact int/str types are a subset of what the isinstance() check
    # accepts; anything else (bool, str subclasses, wrong types) takes that check.
    if _CORE_KEY_TYPES.issuperset(map(type, cores)) and _TEXT_TYPE.issuperset(map(type, cores.values())):
        return True
    return all(isinstance(core, (str, int)) and isinstance(job, str) for core, job in cores.items())


def _check_core_positions(name: object, np: int, cores: Dict[object, object]) -> None:
    """Raise SchedulerInputError unless every core is 0..np-1, as an int or its decimal text, and listed once."""
    if not cores:
        return
    if _CORE_INT_TYPE.issuperset(map(type, cores)):  # fast path: distinct int keys need only a range check
        if min(cast(Dict[int, object], cores)) >= 0 and max(cast(Dict[int, object], cores)) < np:
            return
    seen: Set[int] = set()
    for core in cores:
        position = core if type(core) is int else int(core) if isinstance(core, str) and _CORE_TEXT.fullmatch(core) else -1
        if not 0 <= position < np or position in seen:
            raise SchedulerInputError("node %s lists core %r, outside its %d cores or repeated" % (name, core, np))
        seen.add(position)


def _schema_version(data: Dict[str, object]) -> int:
    """Return the schema version, 1 when absent, after checking the top-level keys it allows."""
    version = data.get("schema_version", 1)
    if type(version) is not int or version not in SCHEMA_KEYS:
        raise SchedulerInputError("unsupported cluster state schema_version %r" % (version,))
    for key in (WRITER_KEY, CLUSTER_KEY):
        if not isinstance(data.get(key, ""), str):
            raise TypeError("cluster state %s must be text" % key)
    if version == 1 and "source" in data:
        raise SchedulerInputError("cluster state source requires schema_version 2")
    if version == 3 and data.get("schema_revision") != "beta1":
        raise SchedulerInputError("schema_version 3 requires schema_revision beta1")
    keys = set(data)
    unknown = keys - extensions().diagnostics.keys() - SCHEMA_KEYS[version] - set(CLUSTER_STATE_KEYS)
    if unknown or not keys.issuperset(CLUSTER_STATE_KEYS):
        raise SchedulerInputError(
            "cluster state keys must be jobs, nodes, queues with optional scheduler diagnostics%s"
            % ("; unknown in schema_version %d: %s" % (version, ", ".join(sorted(unknown))) if unknown else "")
        )
    return version


def _qid_prefix(data: Dict[str, object], version: int) -> Optional[str]:
    """Check the source; return the qid namespace "backend:cluster_id:", or None for schema 1."""
    if version == 1:
        return None
    source = _record(data.get("source"), "cluster state source")
    if set(source) != {"backend", "cluster_id"} or not all(isinstance(value, str) and value and ":" not in value for value in source.values()):
        raise SchedulerInputError("cluster state source requires nonempty backend and cluster_id text without ':'")
    return "%s:%s:" % (source["backend"], source["cluster_id"])


def _validate_identity(key: str, record: Dict[str, object], qid_prefix: Optional[str], qids: Set[str]) -> None:
    if qid_prefix is None:
        raise SchedulerInputError("%s qid and kind require schema_version 2" % key)
    if "qid" in record:
        qid = record["qid"]
        native = NATIVE_IDS[key]
        if not isinstance(qid, str) or qid != qid_prefix + cast(str, record[native]):
            raise SchedulerInputError("%s qid must be %s<%s>" % (key, qid_prefix, native))
        if qid in qids:
            raise SchedulerInputError("%s qid %r is not unique among %s" % (key, qid, key))
        qids.add(qid)
    if "kind" in record and (key != "jobs" or record["kind"] not in JOB_KINDS):
        raise SchedulerInputError("job kind must be one of %s; nodes have no kind" % ", ".join(JOB_KINDS))


def _validate_parent_reference(key: str, record: Dict[str, object], version: int, prefix: Optional[str]) -> None:
    if version != 3 or key != "jobs":
        raise SchedulerInputError("parent_qid requires a schema_version 3 beta1 workload")
    parent = record["parent_qid"]
    if "qid" not in record or not isinstance(parent, str) or not parent.startswith(prefix or "") or parent == prefix:
        raise SchedulerInputError("parent_qid requires a workload qid and a nonempty parent in the same source namespace")


def _validate_workload_parents(jobs: List[Dict[str, object]]) -> None:
    """Reject containment cycles while allowing parents absent from this observation."""
    parents = {cast(str, job["qid"]): cast(str, job["parent_qid"]) for job in jobs if "parent_qid" in job}
    visited: Set[str] = set()
    for qid in parents:
        path: Set[str] = set()
        while qid in parents and qid not in visited:
            if qid in path:
                raise SchedulerInputError("workload parent_qid containment cycle")
            path.add(qid)
            qid = parents[qid]
        visited.update(path)


def _validate_node(record: Dict[str, object]) -> None:
    """Check a node's core count, queues and core map; upgrade and check its neutral resource fields."""
    resources.upgrade_node(record)  # pre-neutral names in older exports and snapshots
    resources.validate_node(record)
    np = record.get("np")
    if isinstance(np, bool) or not isinstance(np, (str, int)):
        raise SchedulerInputError("node np must be a nonnegative integer or integer string")
    if int(np) < 0:
        raise SchedulerInputError("node np must be nonnegative")
    if int(np) > MAX_CORES_PER_NODE:
        raise SchedulerInputError("node np must not exceed %d cores" % MAX_CORES_PER_NODE)
    record["np"] = int(np)  # some backends, and exports from before 0.9.20261226, have it as text
    qnames, cores = record.get("qname"), record.get("core_job_map")
    if not isinstance(qnames, list) or any(queue is not None and not isinstance(queue, str) for queue in cast(List[object], qnames)):
        raise TypeError("node qname must be a list of strings or nulls")
    if not isinstance(cores, dict) or not _core_job_map_types_valid(cast(Dict[object, object], cores)):
        raise TypeError("node core_job_map must map integer/string cores to string job IDs")
    _check_core_positions(record.get("domainname"), int(np), cast(Dict[object, object], cores))


def tolerate_newer_state(data: Dict[str, object]) -> None:
    """Drop or neutralize, in place and with one warning, what a newer qtop may write that this one does not know.

    Unknown <name>_diagnostics blocks and counters are dropped, and an unknown CPU placement source
    reads as none. Only for states qtop saved itself (support snapshots), never for live collection.
    """
    known = extensions().diagnostics
    ignored: List[str] = []
    for key in sorted(data):
        block = data[key]
        if key.endswith("_diagnostics") and key not in known:
            ignored.append(key)
            del data[key]
        elif key in known and isinstance(block, dict):
            for counter in sorted(set(cast(Dict[str, object], block)) - set(known[key][1])):
                ignored.append("%s.%s" % (key, counter))
                del cast(Dict[str, object], block)[counter]
    for node in cast(List[object], data.get("nodes") if isinstance(data.get("nodes"), list) else []):
        if isinstance(node, dict):
            record = cast(Dict[str, object], node)
            resources.upgrade_node(record)
            source = record.get("cpu_allocation_source")
            if isinstance(source, str) and source not in resources.CPU_ALLOCATION_SOURCES:
                ignored.append("cpu_allocation_source %s" % source)
                record["cpu_allocation_source"] = "none"
    if ignored:
        logger.warning("State written by a newer qtop: ignoring %s; upgrade qtop to see them.", ", ".join(sorted(set(ignored))))


def _validate_entry(key: str, fields: Sequence[str], entry: object, version: int, qid_prefix: Optional[str], qids: Set[str]) -> None:
    """Validate one jobs, nodes or queues record; qids are those seen in its relation."""
    record = _record(entry, key)
    if any(not isinstance(record.get(field), str) for field in fields):
        raise TypeError("%s record requires text fields: %s" % (key, ", ".join(fields)))
    if "parent_qid" in record:
        _validate_parent_reference(key, record, version, qid_prefix)
    if key == "nodes":
        _validate_node(record)
    validate_record_extensions(key, record)
    details.validate(record, key)
    if "qid" in record or "kind" in record:
        _validate_identity(key, record, qid_prefix, qids)
    if key == "jobs" and "accounting_state" in record and record["accounting_state"] not in ("running", "queued", "other"):
        raise SchedulerInputError("job accounting_state must be running, queued or other")
    if key == "queues":
        for field in ("running", "queued"):
            count = record.get(field)
            if type(count) is not int or count < 0:
                raise SchedulerInputError("queue %s must be a nonnegative integer" % field)


def validate_cluster_state(cluster_state: object, tolerant: bool = False) -> "ClusterState":
    """Validate imported records before claiming the static snapshot contract.

    Node fields written before they were scheduler-neutral (slurm_gpu_*, placement source slurm)
    are renamed in place, so old exports and snapshots load as current ones. tolerant, for states
    qtop saved itself, first drops what a newer qtop may have added (tolerate_newer_state).
    """
    data = _record(cluster_state, "cluster state")
    if tolerant:
        tolerate_newer_state(data)
    version = _schema_version(data)
    validate_diagnostics(data)
    qid_prefix = _qid_prefix(data, version)
    qids: Dict[str, Set[str]] = {key: set() for key in CLUSTER_STATE_KEYS}  # a qid is unique within its relation
    for key, fields in (("jobs", ("id", "user", "state", "queue")), ("nodes", ("domainname", "state")), ("queues", ("name", "limit", "state"))):
        entries = data[key]
        if not isinstance(entries, list):
            raise TypeError("cluster state %s must be a list" % key)
        for entry in cast(List[object], entries):
            _validate_entry(key, fields, entry, version, qid_prefix, qids[key])
    jobs = cast(List[Dict[str, object]], data["jobs"])
    if version == 3:
        _validate_workload_parents(jobs)
    if any("accounting_state" in job for job in jobs) and not all("accounting_state" in job for job in jobs):
        raise SchedulerInputError("job accounting_state must be present for all jobs or none")
    return cast("ClusterState", data)


def _salvage_records(key: str, entries: object, envelope: Dict[str, object], dropped: List[str]) -> List[object]:
    """Return the records of one relation that are valid on their own, noting the others in dropped."""
    kept: List[object] = []
    for index, record in enumerate(cast(List[object], entries) if isinstance(entries, list) else []):
        trial: Dict[str, object] = dict(envelope, jobs=[], nodes=[], queues=[])
        trial[key] = [record]
        try:
            validate_cluster_state(trial)
            kept.append(record)
        except (TypeError, ValueError) as error:
            dropped.append("%s[%d] (%s)" % (key, index, error))
    if not isinstance(entries, list):
        dropped.append("%s (not a list)" % key)
    return kept


def _unique_by_qid(records: List[Dict[str, object]]) -> List[Dict[str, object]]:
    """Return records without those whose qid was seen before."""
    seen: Set[object] = set()
    unique: List[Dict[str, object]] = []
    for record in records:
        if record.get("qid") is None or record["qid"] not in seen:
            seen.add(record.get("qid"))
            unique.append(record)
    return unique


def salvage_cluster_state(cluster_state: object) -> "Tuple[ClusterState, List[str]]":
    """Best effort: keep each record and diagnostics block that is valid on its own; return the state and what was dropped.

    For a saved state that validate_cluster_state(tolerant=True) rejects, e.g. a damaged file or one
    from a much newer qtop: something to look at instead of nothing. Rules across records (mixed
    accounting_state, duplicate qids, workload parents) are dropped last, if they still fail. The
    envelope (schema_version, source) must be valid, or nothing can be read and the error stands.
    """
    data = copy.deepcopy(_record(cluster_state, "cluster state"))
    tolerate_newer_state(data)
    dropped: List[str] = []
    known = extensions().diagnostics
    for key in sorted(set(data) - set(CLUSTER_STATE_KEYS) - SCHEMA_KEYS[3]):
        try:
            if key not in known:
                raise SchedulerInputError("unknown key")
            validate_diagnostics({key: data[key]})
        except (TypeError, ValueError) as error:
            dropped.append("%s (%s)" % (key, error))
            del data[key]
    envelope = {key: value for key, value in data.items() if key in SCHEMA_KEYS[3]}
    for key in CLUSTER_STATE_KEYS:
        data[key] = _salvage_records(key, data.get(key), envelope, dropped)
    try:
        return validate_cluster_state(data), dropped
    except (TypeError, ValueError) as error:  # a rule across records
        dropped.append("cross-record checks (%s): accounting_state, parent_qid and duplicate qids dropped" % error)
    for job in cast(List[Dict[str, object]], data["jobs"]):
        job.pop("accounting_state", None)
        job.pop("parent_qid", None)
    for key in CLUSTER_STATE_KEYS:
        data[key] = _unique_by_qid(cast(List[Dict[str, object]], data[key]))
    return validate_cluster_state(data), dropped


def cluster_state_totals(cluster_state: object) -> Dict[str, int]:
    """Derive summary values instead of storing duplicated mutable counters."""
    return validated_cluster_state_totals(validate_cluster_state(cluster_state))


def validated_cluster_state_totals(state: "ClusterState") -> Dict[str, int]:
    """Totals for a state the caller has already passed through validate_cluster_state()."""
    if state["jobs"] and all("accounting_state" in job for job in state["jobs"]):
        return {
            "running_jobs": len({job["id"] for job in state["jobs"] if job.get("accounting_state") == "running"}),
            "queued_jobs": len({job["id"] for job in state["jobs"] if job.get("accounting_state") == "queued"}),
        }
    return {
        "running_jobs": sum(queue["running"] for queue in state["queues"]),
        "queued_jobs": sum(queue["queued"] for queue in state["queues"]),
    }
