## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Experimental hardware map: hwloc-style lines that place nodes in racks, blocks or other groups.

Each line is a Slurm-style hostlist followed by levels from the top down, in the notation of hwloc's
synthetic topologies (lstopo --input "pack:2 core:8"), extended above the node:

    gb200-[001-144]  rack:2 block:4 node:18 gpu:4
    h100nvl[01-08]   rack:2 node:4 nvlink:2 gpu:2

Levels before node group the nodes, in hostlist order, and their counts multiply to the hostlist's
size; node:N is the number of nodes in each innermost group. Levels after node split each node's
devices in index order, the last one naming their kind (gpu, tpu or npu). Groups are numbered per
level across the file (rack0, rack1, ...); a line without group levels is one group named by its
hostlist. The map describes, it does not measure: qtop infers no connectivity from it, and device
indices are the scheduler's (Slurm GRES indices), not CUDA or NVML IDs.
"""

import functools
import os
import re
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Mapping, Sequence, Set, Tuple

from qtop_py.core_errors import SchedulerInputError
from qtop_py.core_hostlist import HostlistParser
from qtop_py.mvu import MVU_node_availability
from qtop_py.schedulers.gpu import ACCELERATOR_KINDS, device_status, node_devices

if TYPE_CHECKING:
    from typing import Final

LEVEL: "Final" = re.compile(r"([a-z][a-z0-9_]{0,31}):([1-9][0-9]{0,5})")
MAX_MAP_BYTES: "Final" = 1 << 20
TIER_ORDER: "Final" = ("free", "partial", "full", "reserved", "unavailable")

## A parsed map: groups in file order, each {"hosts": [...], "devices": [(level, count), ...]}.
HardwareMap = Dict[str, Dict[str, Any]]


def _product(counts: Sequence[int]) -> int:
    result = 1
    for count in counts:
        result *= count
    return result


def parse(text: str, source: str = "hardware map") -> HardwareMap:
    """Return the groups a hardware map describes; raise ValueError naming the line of any error."""
    groups: HardwareMap = OrderedDict()
    numbering: Dict[str, int] = {}
    seen: Set[str] = set()
    for number, raw in enumerate(text.splitlines(), 1):
        content = raw.split("#", 1)[0].strip()
        if not content:
            continue
        where = "%s line %d" % (source, number)
        fields = content.split()
        if len(fields) < 2:
            raise ValueError("%s: expected a hostlist and levels, e.g. h100nvl[01-08] rack:2 node:4 gpu:4" % where)
        try:
            hosts = HostlistParser.expand_nodelist(fields[0])
        except SchedulerInputError as error:
            raise ValueError("%s: %s" % (where, error)) from None
        levels = []
        for token in fields[1:]:
            match = LEVEL.fullmatch(token)
            if not match:
                raise ValueError("%s: %r is not level:count, e.g. rack:2" % (where, token))
            levels.append((match.group(1), int(match.group(2))))
        names = [name for name, _ in levels]
        if names.count("node") != 1 or len(set(names)) != len(names):
            raise ValueError("%s: expected exactly one node level and distinct level names" % where)
        split = names.index("node")
        group_levels, per_group, devices = levels[:split], levels[split][1], levels[split + 1 :]
        if devices and devices[-1][0] not in ACCELERATOR_KINDS:
            raise ValueError("%s: the last level after node names the devices: %s" % (where, ", ".join(ACCELERATOR_KINDS)))
        counts = [count for _, count in group_levels]
        if _product(counts) * per_group != len(hosts):
            raise ValueError("%s: %s describes %d nodes; %s has %d" % (where, " ".join(fields[1:]), _product(counts) * per_group, fields[0], len(hosts)))
        repeated = seen.intersection(hosts)
        if repeated:
            raise ValueError("%s: %s is already in an earlier line" % (where, sorted(repeated)[0]))
        seen.update(hosts)
        for index in range(len(hosts) // per_group):
            path = [fields[0]] if not group_levels else []
            for depth, (name, _) in enumerate(group_levels):
                path.append("%s%d" % (name, numbering.get(name, 0) + index // _product(counts[depth + 1 :])))
            groups["/".join(path)] = {"hosts": hosts[index * per_group : (index + 1) * per_group], "devices": devices}
        for depth, (name, _) in enumerate(group_levels):
            numbering[name] = numbering.get(name, 0) + _product(counts[: depth + 1])
    if not groups:
        raise ValueError("%s: no lines" % source)
    return groups


@functools.lru_cache(maxsize=4)
def _load(path: str, _mtime_ns: int, _size: int) -> HardwareMap:
    with open(path, "rb") as stream:
        data = stream.read(MAX_MAP_BYTES + 1)
    if len(data) > MAX_MAP_BYTES:
        raise ValueError("%s: larger than %d bytes" % (path, MAX_MAP_BYTES))
    return parse(data.decode("utf-8", errors="replace"), path)


def load(path: str) -> HardwareMap:
    """Return the parsed map in path, re-read only when the file changes; raise ValueError if it is unusable."""
    path = os.path.abspath(os.path.expanduser(path))
    try:
        status = os.stat(path)
    except OSError as error:
        raise ValueError("experimental_hardware_map: cannot read %s: %s" % (path, error.strerror)) from None
    return _load(path, status.st_mtime_ns, status.st_size)


def _node_jobs(node: Mapping[str, Any]) -> Set[str]:
    return set(node.get("core_job_map", {}).values()) | {binding["job_id"] for binding in node.get("gpu_bindings") or [] if binding.get("job_id")}


def _devices(group: Mapping[str, Any], members: Sequence[Mapping[str, Any]], usable: Sequence[bool]) -> Tuple[List[str], List[str]]:
    """Idle devices of the group's kind, and idle units of each level above them; and count mismatches."""
    if not group["devices"]:
        return [], []
    kind = group["devices"][-1][0]
    per_node = _product([count for _, count in group["devices"]])
    statuses, mismatched = [], 0
    for member, ok in zip(members, usable):
        indices = sorted(node_devices(member, kind))
        mismatched += len(indices) != per_node
        statuses.append([device_status(member, kind, index) == "idle" and ok for index in indices])
    parts = ["%s %d/%d idle" % (kind, sum(sum(states) for states in statuses), sum(len(states) for states in statuses))]
    for depth, (name, _) in enumerate(group["devices"][:-1]):
        size = _product([c for _, c in group["devices"][depth + 1 :]])
        units = [all(states[start : start + size]) for states in statuses for start in range(0, len(states) - size + 1, size)]
        parts.append("%s %d/%d idle" % (name, sum(units), len(units)))
    warnings = ["%d nodes report other than %d %s" % (mismatched, per_node, kind)] if mismatched else []
    return parts, warnings


def notes(nodes: Sequence[Mapping[str, Any]], path: str, marker: Callable[[Mapping[str, Any]], str]) -> List[str]:
    """One INFO line per group of the map in path: node tiers, idle devices and jobs across groups."""
    try:
        groups = load(path)
    except ValueError as error:
        return ["WARNING: Hardware map not shown: %s" % error]
    by_name: Dict[str, Mapping[str, Any]] = {}
    for node in nodes:
        name = str(node.get("domainname", ""))
        by_name.setdefault(name, node)
        by_name.setdefault(name.split(".", 1)[0], node)
    job_groups: Dict[str, Set[str]] = {}
    members_of: Dict[str, List[Mapping[str, Any]]] = OrderedDict()
    for name, group in groups.items():
        members_of[name] = [by_name[host] for host in group["hosts"] if host in by_name]
        for member in members_of[name]:
            for job_id in _node_jobs(member):
                job_groups.setdefault(job_id, set()).add(name)
    lines = ["INFO: Hardware map (experimental_hardware_map):"]
    for name, group in groups.items():
        members = members_of[name]
        tiers = [MVU_node_availability(member, marker(member)) for member in members]
        counts = ["%d %s" % (tiers.count(tier), tier) for tier in TIER_ORDER if tier in tiers]
        missing = len(group["hosts"]) - len(members)
        if missing:
            counts.append("%d not reported" % missing)
        devices, warnings = _devices(group, members, [tier != "unavailable" for tier in tiers])
        jobs = {job_id for member in members for job_id in _node_jobs(member)}
        spanning = sorted((job_id for job_id in jobs if len(job_groups[job_id]) > 1), key=lambda job_id: (len(job_id), job_id))
        parts = ["%d nodes (%s)" % (len(group["hosts"]), ", ".join(counts))] + devices
        if spanning:
            parts.append("jobs across groups: " + " ".join(spanning))
        lines.append("INFO: %s: %s" % (name, ", ".join(parts)))
        lines.extend("WARNING: %s: %s, as the map says" % (name, warning) for warning in warnings)
    return lines
