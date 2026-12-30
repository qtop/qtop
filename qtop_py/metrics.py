## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Prometheus text exposition of a cluster state, written as a file: no listener, no daemon.

qtop --metrics-out FILE writes this after each poll, typically into node_exporter's textfile
collector directory, so the existing node_exporter serves it to Prometheus. The same text is
available offline from an -E export with python -m qtop_py.metrics EXPORT.json.

Label names follow NVIDIA dcgm-exporter, so qtop's scheduler view joins DCGM's device telemetry
in PromQL without relabelling: Hostname (the node), gpu (the device index), hpc_job (the job, as
dcgm-exporter's HPC job mapping names it) and, for Kubernetes pods, namespace and pod.
"""

import argparse
import json
import os
import re
import sys
import tempfile
import time
from collections import Counter, OrderedDict
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

from qtop_py import __version__
from qtop_py.mvu import MVU_node_availability
from qtop_py.schedulers.gpu import resource_kind

if TYPE_CHECKING:
    from typing import Final

TIERS: "Final" = ("free", "partial", "full", "reserved", "unavailable")
# name -> (type, help); the order is the order of the exposition.
METRICS: "Final" = OrderedDict(
    [
        ("qtop_info", ("gauge", "Always 1; labels name the scheduler backend and qtop version.")),
        ("qtop_last_collection_timestamp_seconds", ("gauge", "Unix time at which qtop wrote this cluster state.")),
        ("qtop_nodes", ("gauge", "Nodes per availability tier (the tiers of --node-state-bg).")),
        ("qtop_node_tier", ("gauge", "Always 1; the node's availability tier and scheduler state letters.")),
        ("qtop_node_cpus", ("gauge", "Scheduler CPUs on the node: logical CPUs, or slots or resources where the backend counts those; 0 if not reported.")),
        ("qtop_node_cpus_allocated", ("gauge", "CPUs held by jobs in qtop's CPU map of the node, including estimated placement and unknown owners (?).")),
        ("qtop_node_accelerators", ("gauge", "Accelerators configured on the node, by kind, type and MIG profile.")),
        ("qtop_node_accelerators_allocated", ("gauge", "Accelerators allocated to jobs on the node (allocation, not measured utilization).")),
        ("qtop_job_accelerators", ("gauge", "Accelerators bound to a job on a node; join DCGM metrics on (Hostname, hpc_job).")),
        ("qtop_accelerator_allocated", ("gauge", "Always 1 for each whole device with a known index bound to a job; join DCGM metrics on (Hostname, gpu).")),
        ("qtop_queue_jobs", ("gauge", "Running and queued jobs per queue, partition or accounting group, as the backend's queue totals count them.")),
        ("qtop_user_jobs", ("gauge", "Jobs per user and scheduler state letter (only with --metrics-users).")),
    ]
)
LABELS: "Final" = ("Hostname", "gpu", "hpc_job", "kind", "mig_profile", "namespace", "pod", "queue", "scheduler", "state", "tier", "type", "user", "version")
Sample = Tuple[str, "OrderedDict[str, str]", float]


def escape(value: object) -> str:
    """Escape a label value for the text exposition format: backslash, double quote and newline."""
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def labels(**pairs: object) -> "OrderedDict[str, str]":
    """Return labels in a stable order; None becomes "", which Prometheus treats as an absent label."""
    return OrderedDict((name, "" if value is None else str(value)) for name, value in pairs.items())


def prometheus_name(name: str) -> str:
    """Return name as Prometheus takes it: other characters, such as a dot, become _."""
    return re.sub(r"[^A-Za-z0-9_:]", "_", name)


def label_name(metric: str, label: str, names: Mapping[str, str]) -> str:
    """Return the name of a metric's label under a --name-map table; a label name takes no colon."""
    return prometheus_name(names.get("%s.%s" % (metric, label), names.get(label, label))).replace(":", "_")


def _number(value: float) -> str:
    return str(int(value)) if float(value).is_integer() else repr(float(value))


def _job_labels(job_id: str) -> Dict[str, str]:
    """hpc_job for every job; namespace and pod too for a Kubernetes namespace/pod ID, as dcgm-exporter labels pods."""
    namespace, slash, pod = job_id.partition("/")
    return {"hpc_job": job_id, "namespace": namespace if slash else "", "pod": pod if slash else ""}


def _resource_labels(resource: Mapping[str, Any]) -> Dict[str, Any]:
    return {"kind": resource_kind(resource), "type": resource.get("type"), "mig_profile": resource.get("mig_profile")}


def _resource_counts(resources: Iterable[Mapping[str, Any]]) -> "Counter[Tuple[Tuple[str, Any], ...]]":
    counts: "Counter[Tuple[Tuple[str, Any], ...]]" = Counter()
    for resource in resources:
        counts[tuple(_resource_labels(resource).items())] += resource["count"]
    return counts


def find_backend(name: Optional[str]) -> Any:
    """Return the backend class called name (slurm-json means slurm_json), or None."""
    from qtop_py.schedulers.registry import backend_name, discover_qtop_batch_systems

    backends = discover_qtop_batch_systems() if name else {}
    return backends.get(backend_name(str(name), backends))


def node_tier(node: Mapping[str, Any], backend: Any = None) -> str:
    """Return the node's availability tier, one of TIERS, with the backend's flag mark (Slurm's drain, maintenance etc.) if known."""
    marker = backend.node_state_marker(node) if backend is not None else ""
    return MVU_node_availability(node, marker)


def complete(state: Mapping[str, Any], backend: Any = None) -> Optional[bool]:
    """Return whether the backend read every record of the state; None if it does not count the ones it loses."""
    counters = getattr(backend, "incomplete_counters", None)
    if counters is None:
        return None
    return not any(counts.get(name) for key, counts in state.items() if key.endswith("_diagnostics") for name in counters)


def samples(state: Mapping[str, Any], backend: Any = None, users: bool = False, now: Optional[float] = None) -> List[Sample]:
    """Return the samples of a cluster state as (metric, labels, value), in exposition order."""
    scheduler = backend.get_mnemonic() if backend is not None else str((state.get("source") or {}).get("backend", ""))
    owners = {job["id"]: job["user"] for job in state["jobs"]}
    out: List[Sample] = [
        ("qtop_info", labels(scheduler=scheduler, version=__version__), 1),
        ("qtop_last_collection_timestamp_seconds", labels(), time.time() if now is None else now),
    ]
    tiers = OrderedDict((tier, 0) for tier in TIERS)
    per_node: List[Sample] = []
    for node in state["nodes"]:
        host = node["domainname"]
        tier = node_tier(node, backend)
        tiers[tier] += 1
        per_node.append(("qtop_node_tier", labels(Hostname=host, tier=tier, state=node.get("state", "")), 1))
        per_node.append(("qtop_node_cpus", labels(Hostname=host), node.get("np", 0)))
        per_node.append(("qtop_node_cpus_allocated", labels(Hostname=host), len(node.get("core_job_map", {}))))
        for metric, field in (("qtop_node_accelerators", "gpu_configured"), ("qtop_node_accelerators_allocated", "gpu_used")):
            for key, count in _resource_counts(node.get(field) or []).items():
                per_node.append((metric, labels(Hostname=host, **dict(key)), count))
        for binding in node.get("gpu_bindings") or []:
            job = _job_labels(binding["job_id"])
            owner = owners.get(binding["job_id"]) if users else None
            per_node.append(("qtop_job_accelerators", labels(Hostname=host, **job, user=owner, **_resource_labels(binding)), binding["count"]))
            if binding.get("mig_profile") is None:
                for index in binding.get("device_indices") or []:
                    per_node.append(("qtop_accelerator_allocated", labels(Hostname=host, gpu=index, **job, user=owner, kind=resource_kind(binding)), 1))
    out.extend(("qtop_nodes", labels(tier=tier), count) for tier, count in tiers.items())
    out.extend(per_node)
    for queue in state["queues"]:
        out.append(("qtop_queue_jobs", labels(queue=queue["name"], state="running"), queue["running"]))
        out.append(("qtop_queue_jobs", labels(queue=queue["name"], state="queued"), queue["queued"]))
    if users:
        per_user = Counter((job["user"], job["state"]) for job in state["jobs"])
        out.extend(("qtop_user_jobs", labels(user=user, state=job_state), count) for (user, job_state), count in sorted(per_user.items()))
    return out


def render(state: Mapping[str, Any], backend: Any = None, users: bool = False, now: Optional[float] = None, names: Optional[Mapping[str, str]] = None) -> str:
    """Return the Prometheus text exposition (format 0.0.4, as node_exporter's textfile collector reads it).

    User names appear only with users=True; job IDs appear only on accelerator series, as hpc_job.
    No sample carries a timestamp: the textfile collector rejects them. names is a --name-map table.
    """
    names = names or {}
    grouped: "OrderedDict[str, List[Sample]]" = OrderedDict((name, []) for name in METRICS)
    for sample in samples(state, backend, users, now):
        grouped[sample[0]].append(sample)
    lines: List[str] = []
    for name, metric_samples in grouped.items():
        if not metric_samples:
            continue
        kind, text = METRICS[name]
        shown = prometheus_name(names.get(name, name))
        lines += ["# HELP %s %s" % (shown, text), "# TYPE %s %s" % (shown, kind)]
        for _, pairs, value in metric_samples:
            label_text = ",".join('%s="%s"' % (label_name(name, label, names), escape(value_text)) for label, value_text in pairs.items() if value_text != "")
            lines.append("%s%s %s" % (shown, "{%s}" % label_text if label_text else "", _number(value)))
    return "\n".join(lines) + "\n"


def write_textfile(text: str, path: str) -> None:
    """Write text to path atomically, readable by node_exporter: a temporary file in the same directory, renamed into place.

    The collector never reads a partial file, and os.replace replaces a symlink at path instead of following it.
    """
    directory = os.path.dirname(os.path.abspath(path))
    handle, partial = tempfile.mkstemp(prefix=".qtop-metrics-", suffix=".prom.part", dir=directory)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            if os.name == "posix":
                os.fchmod(stream.fileno(), 0o644)
            stream.write(text)
        os.replace(partial, path)
    except BaseException:
        if os.path.exists(partial):
            os.unlink(partial)
        raise


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Print the metrics of an -E export: python -m qtop_py.metrics EXPORT.json [-b SCHEDULER] [--users] [-o FILE]."""
    parser = argparse.ArgumentParser(prog="python -m qtop_py.metrics", description="Prometheus metrics of a qtop -E cluster-state export")
    parser.add_argument("export", help="a qtop_json_*.json file written by qtop -E")
    parser.add_argument("-b", "--batch-system", "--batchSystem", dest="scheduler", help="the backend that wrote it, for its node flag marks (e.g. Slurm drain)")
    parser.add_argument("--users", action="store_true", help="add per-user job counts and user labels")
    parser.add_argument("-o", "--output", help="write the textfile atomically to this path instead of stdout")
    args = parser.parse_args(argv)
    from qtop_py.core_cluster_state import validate_cluster_state
    from qtop_py.schedulers.registry import backend_name, discover_qtop_batch_systems

    backends = discover_qtop_batch_systems()
    args.scheduler = args.scheduler and backend_name(args.scheduler, backends)
    if args.scheduler is not None and args.scheduler not in backends:
        parser.error("unknown scheduler %r; choose from %s" % (args.scheduler, ", ".join(sorted(backends))))
    try:
        with open(args.export, encoding="utf-8") as stream:
            state = validate_cluster_state(json.load(stream))
    except (OSError, ValueError) as error:  # not there, not JSON, or not an export
        return parser.error("cannot read %s: %s" % (args.export, getattr(error, "strerror", None) or error))
    text = render(state, backends.get(args.scheduler) if args.scheduler else None, users=args.users)
    if args.output:
        write_textfile(text, args.output)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
