## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""One-line answers instead of the screen: --capacity-check, --capex-check and --opex-check; totals for the web view.

Is anything free now, what do the installed machines do, and which queues hold the ones in service?
All count CPUs and accelerators of the whole cluster, whatever the view filters. They repeat the
scheduler's account: allocated does not mean used.
"""

import time
from collections import Counter, OrderedDict
from typing import TYPE_CHECKING, Any, Dict, Mapping, Tuple

from qtop_py.metrics import TIERS, node_tier

if TYPE_CHECKING:
    from typing import Final

NOTHING_FREE: "Final" = 3  # exit status of --capacity-check; 1 and 2 are qtop's own failures and usage errors
IDLE_KINDS: "Final" = {"free": "free", "partial": "free", "full": "out of reach", "reserved": "out of reach", "unavailable": "unavailable"}
TOP_QUEUES: "Final" = 5  # named by --opex-check; the rest are added up
KINDS: "Final" = ("allocated", "free", "out of reach", "unavailable")


def resource_use(state: Mapping[str, Any], backend: Any) -> "Dict[str, Dict[str, int]]":
    """Return {CPUs or accelerators: {kind: count}}: what jobs hold, and where the rest is.

    Out of reach: on nodes that are reserved or have no free CPU. MIG slices are left out, as their devices are counted.
    """
    use: Dict[str, Dict[str, int]] = OrderedDict((name, OrderedDict.fromkeys(KINDS, 0)) for name in ("CPUs", "accelerators"))
    for node in state["nodes"]:
        gpus = [sum(item["count"] for item in node.get(field) or [] if item.get("mig_profile") is None) for field in ("gpu_configured", "gpu_used")]
        for name, installed, held in (("CPUs", int(node.get("np") or 0), len(node.get("core_job_map") or {})), ("accelerators", gpus[0], gpus[1])):
            use[name]["allocated"] += min(held, installed)
            use[name][IDLE_KINDS[node_tier(node, backend)]] += max(0, installed - held)
    return OrderedDict((name, counts) for name, counts in use.items() if sum(counts.values()))


def capacity(state: Mapping[str, Any], backend: Any) -> Tuple[str, int]:
    """Return the --capacity-check line and exit status: 0 if CPUs, and accelerators where there are any, are free."""
    use = resource_use(state, backend)
    waiting = sum(queue["queued"] for queue in state["queues"])
    counts = ", ".join("%d of %d %s free" % (kinds["free"], sum(kinds.values()), name) for name, kinds in use.items()) or "no CPU counts reported"
    full = [name for name, kinds in use.items() if not kinds["free"]]
    return "%s: %s; %d jobs waiting" % ("nothing free (%s)" % ", ".join(full) if full else "free" if use else "unknown", counts, waiting), NOTHING_FREE if full or not use else 0


def capex(state: Mapping[str, Any], backend: Any) -> Tuple[str, int]:
    """Return the --capex-check lines, the share of the installed CPUs and accelerators of each kind, and exit status 0."""
    lines = []
    for name, kinds in resource_use(state, backend).items():
        installed = sum(kinds.values())
        lines.append("%s: %d installed, %s" % (name, installed, ", ".join("%.1f%% %s" % (100.0 * count / installed, kind) for kind, count in kinds.items())))
    return "\n".join(lines) or "no CPU counts reported", 0


def held_by_queue(state: Mapping[str, Any]) -> "Dict[str, Counter[str]]":
    """Return {CPUs or accelerators: {queue: count held by its jobs}}; ? holds what no listed job accounts for."""
    queues = {job["id"]: job["queue"] for job in state["jobs"]}
    held: "Dict[str, Counter[str]]" = {"CPUs": Counter(), "accelerators": Counter()}
    for node in state["nodes"]:
        held["CPUs"].update(queues.get(job_id, "?") for job_id in (node.get("core_job_map") or {}).values())
        bound = [binding for binding in node.get("gpu_bindings") or [] if binding.get("mig_profile") is None]
        for binding in bound:
            held["accelerators"][queues.get(binding["job_id"], "?")] += binding["count"]
        used = sum(item["count"] for item in node.get("gpu_used") or [] if item.get("mig_profile") is None)
        held["accelerators"]["?"] += max(0, used - sum(binding["count"] for binding in bound))
    return held


def opex(state: Mapping[str, Any], backend: Any) -> Tuple[str, int]:
    """Return the --opex-check lines, which queues hold what is in service, and what is idle there, and exit status 0."""
    lines = []
    held = held_by_queue(state)
    for name, kinds in resource_use(state, backend).items():
        idle = kinds["free"] + kinds["out of reach"]
        in_service = kinds["allocated"] + idle
        ranked = sorted(((queue, count) for queue, count in held[name].items() if count), key=lambda item: (-item[1], item[0]))
        others = sum(count for _, count in ranked[TOP_QUEUES:])
        shares = ranked[:TOP_QUEUES] + ([("other queues", others)] if others else []) + [("idle", idle)]
        lines.append("%s: %d in service, %s" % (name, in_service, ", ".join("%.1f%% %s" % (100.0 * count / max(1, in_service), who) for who, count in shares)))
    return "\n".join(lines) or "no CPU counts reported", 0


def summary(state: Mapping[str, Any], backend: Any) -> Dict[str, Any]:
    """Return the totals that the web view serves as summary.json; they name no user, job, node or queue."""
    tiers = Counter(node_tier(node, backend) for node in state["nodes"])
    return {
        "updated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "nodes": {tier: tiers[tier] for tier in TIERS},
        "jobs": {kind: sum(queue[kind] for queue in state["queues"]) for kind in ("running", "queued")},
        **{name.lower(): {kind.replace(" ", "_"): count for kind, count in kinds.items()} for name, kinds in resource_use(state, backend).items()},
    }


CHECKS: "Final" = {"capacity": capacity, "capex": capex, "opex": opex}
