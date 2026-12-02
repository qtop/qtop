## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Experimental hardware map: lines that place nodes in groups and describe their devices.

Each line names nodes, then key=value fields:

    h100nvl[01-08]                                rack=4 gpu=0-3 link=0-1,2-3 numa=0-1,2-3
    re:^gke-tpu-(?P<pool>[a-z0-9-]+)-[0-9a-f]{8}  tpu=0-3

- The nodes are a hostlist, or re:<regex> searched in each node name, for names an autoscaler makes.
- <name>=<N> groups a hostlist's nodes in runs of N, in hostlist order: rack=4 makes rack0, rack1, ...
  Further ones nest (rack=72 block=18). A regex line is grouped by its named captures instead.
- gpu=, tpu= or npu= lists the node's devices by the scheduler's index (Slurm GRES).
- link= and numa= split those devices into sets, one per comma: devices joined by a GPU link (NVLink,
  AMD Infinity Fabric, Intel Xe Link), and devices close to each NUMA node, as nvidia-smi topo -m
  (NV#, NUMA Affinity), amd-smi topology and hwloc report them.

Each field is meant to be filled from one such source later, so that the map can be derived instead of
written. The map describes, it does not measure: qtop infers no connectivity from it.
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

FIELD: "Final" = re.compile(r"([a-z][a-z0-9_]{0,31})=(\S+)")
INDICES: "Final" = re.compile(r"[0-9]{1,4}(?:-[0-9]{1,4})?(?:\+[0-9]{1,4}(?:-[0-9]{1,4})?)*")
GROUP_SIZE: "Final" = re.compile(r"[1-9][0-9]{0,5}")
## Device sets, each a field of nvidia-smi topo -m, amd-smi or hwloc: GPU link peers, NUMA locality.
DEVICE_SETS: "Final" = ("link", "numa")
MAX_MAP_BYTES: "Final" = 1 << 20
MAX_PATTERN: "Final" = 512
TIER_ORDER: "Final" = ("free", "partial", "full", "reserved", "unavailable")

## One map line: {"nodes": text, "hosts": [...] or None, "regex": pattern or None, "groups": [(name, size)],
## "kind": device kind or None, "devices": [indices], "sets": [(name, [[indices], ...])]}
MapLine = Dict[str, Any]


def _indices(text: str) -> List[int]:
    """Expand 0-3 or 0+2+5-7 (also 0-1 as one set item); raise ValueError on anything else."""
    if not INDICES.fullmatch(text):
        raise ValueError("%r is not a device index list such as 0-3" % text)
    result: List[int] = []
    for part in text.split("+"):
        first, _, last = part.partition("-")
        span = list(range(int(first), int(last or first) + 1))
        if not span or len(span) > 1024:
            raise ValueError("%r is not an ascending range" % part)
        result.extend(span)
    if len(set(result)) != len(result):
        raise ValueError("%r repeats a device" % text)
    return result


def _line(fields: List[str], where: str) -> MapLine:
    line: MapLine = {"nodes": fields[0], "hosts": None, "regex": None, "groups": [], "kind": None, "devices": [], "sets": []}
    _nodes(line, where)
    seen: Set[str] = set()
    for token in fields[1:]:
        match = FIELD.fullmatch(token)
        if not match:
            raise ValueError("%s: %r is not key=value, e.g. rack=4 or gpu=0-3" % (where, token))
        if match.group(1) in seen:
            raise ValueError("%s: %s is given twice" % (where, match.group(1)))
        seen.add(match.group(1))
        _field(line, match.group(1), match.group(2), where)
    _check(line, where)
    return line


def _nodes(line: MapLine, where: str) -> None:
    """Set the line's hosts (a hostlist) or regex (re:<regex>)."""
    nodes = line["nodes"]
    if nodes.startswith("re:"):
        if len(nodes) > MAX_PATTERN + 3:
            raise ValueError("%s: the regular expression is longer than %d characters" % (where, MAX_PATTERN))
        try:
            line["regex"] = re.compile(nodes[3:])
        except re.error as error:
            raise ValueError("%s: %s" % (where, error)) from None
        return
    try:
        line["hosts"] = HostlistParser.expand_nodelist(nodes)
    except SchedulerInputError as error:
        raise ValueError("%s: %s" % (where, error)) from None
    if not line["hosts"]:  # the parser logs and drops a malformed hostlist
        raise ValueError("%s: %r is not a hostlist such as h100nvl[01-08]; for a pattern, write re:<regex>" % (where, nodes))


def _field(line: MapLine, key: str, value: str, where: str) -> None:
    """Add one key=value: devices, device sets, or a group of N nodes."""
    if key in ACCELERATOR_KINDS:
        if line["kind"]:
            raise ValueError("%s: one device kind per line (%s and %s)" % (where, line["kind"], key))
        line["kind"], line["devices"] = key, _checked(_indices, value, where)
    elif key in DEVICE_SETS:
        line["sets"].append((key, [_checked(_indices, item, where) for item in value.split(",")]))
    elif GROUP_SIZE.fullmatch(value):
        if line["regex"] is not None:
            raise ValueError("%s: %s=%s groups nodes in hostlist order; a re: line is grouped by its named captures" % (where, key, value))
        line["groups"].append((key, int(value)))
    else:
        raise ValueError("%s: %s=%s: expected <group>=<nodes per group>, %s=<indices> or %s=<sets>" % (where, key, value, "/".join(ACCELERATOR_KINDS), "/".join(DEVICE_SETS)))


def _check(line: MapLine, where: str) -> None:
    """Device sets split the line's devices; group sizes divide the hostlist and each other."""
    for name, sets in line["sets"]:
        used = [index for item in sets for index in item]
        if not line["kind"] or not set(used) <= set(line["devices"]) or len(set(used)) != len(used):
            raise ValueError("%s: %s sets must split the line's devices without repeats" % (where, name))
    sizes = [size for _, size in line["groups"]]
    for outer, inner in zip(sizes, sizes[1:]):
        if outer % inner:
            raise ValueError("%s: groups of %d nodes do not split into groups of %d" % (where, outer, inner))
    if line["hosts"] is not None and sizes and len(line["hosts"]) % sizes[0]:
        raise ValueError("%s: %d hosts do not split into groups of %d" % (where, len(line["hosts"]), sizes[0]))


def _checked(parse: Callable[[str], List[int]], text: str, where: str) -> List[int]:
    try:
        return parse(text)
    except ValueError as error:
        raise ValueError("%s: %s" % (where, error)) from None


def parse(text: str, source: str = "hardware map") -> List[MapLine]:
    """Return the lines of a hardware map; raise ValueError naming the line of any error."""
    lines: List[MapLine] = []
    seen: Set[str] = set()
    for number, raw in enumerate(text.splitlines(), 1):
        content = _strip_comment(raw)
        if not content or content.startswith("#"):
            continue
        where = "%s line %d" % (source, number)
        fields = content.split()
        line = _line(fields, where)
        repeated = seen.intersection(line["hosts"] or ())
        if repeated:
            raise ValueError("%s: %s is already in an earlier line" % (where, sorted(repeated)[0]))
        seen.update(line["hosts"] or ())
        lines.append(line)
    if not lines:
        raise ValueError("%s: no lines" % source)
    return lines


def _strip_comment(raw: str) -> str:
    """A comment starts at a # that begins the line or follows whitespace, so a regex may hold #."""
    return re.split(r"\s#", raw, maxsplit=1)[0].strip()


@functools.lru_cache(maxsize=4)
def _load(path: str, _mtime_ns: int, _size: int) -> List[MapLine]:
    with open(path, "rb") as stream:
        data = stream.read(MAX_MAP_BYTES + 1)
    if len(data) > MAX_MAP_BYTES:
        raise ValueError("%s: larger than %d bytes" % (path, MAX_MAP_BYTES))
    return parse(data.decode("utf-8", errors="replace"), path)


def load(path: str) -> List[MapLine]:
    """Return the parsed map in path, re-read only when the file changes; raise ValueError if it is unusable."""
    path = os.path.abspath(os.path.expanduser(path))
    try:
        status = os.stat(path)
    except OSError as error:
        raise ValueError("experimental_hardware_map: cannot read %s: %s" % (path, error.strerror)) from None
    return _load(path, status.st_mtime_ns, status.st_size)


def groups(lines: Sequence[MapLine], names: Sequence[str]) -> "OrderedDict[str, Tuple[MapLine, List[str]]]":
    """Return each group's line and hosts: hostlist lines as listed, re: lines by their named captures.

    A node in a hostlist line is not matched again by a re: line; among re: lines the first match wins.
    """
    result: "OrderedDict[str, Tuple[MapLine, List[str]]]" = OrderedDict()
    listed = {host for line in lines for host in line["hosts"] or ()}
    offsets: Dict[str, int] = {}  # rack0 of a second line follows the racks of the first
    for line in lines:
        if line["hosts"] is None:
            continue
        hosts = line["hosts"]
        step = line["groups"][-1][1] if line["groups"] else len(hosts)
        for start in range(0, len(hosts), step):
            path = ["%s%d" % (name, offsets.get(name, 0) + start // size) for name, size in line["groups"]] or [line["nodes"]]
            result["/".join(path)] = (line, hosts[start : start + step])
        for name, size in line["groups"]:
            offsets[name] = offsets.get(name, 0) + len(hosts) // size
    for name in names:
        if name in listed or name.split(".", 1)[0] in listed:
            continue
        for line in lines:
            match = line["regex"].search(name) if line["regex"] is not None else None
            if match:
                captured = ["%s=%s" % item for item in sorted(match.groupdict().items()) if item[1] is not None]
                result.setdefault("/".join(captured) or line["nodes"], (line, []))[1].append(name)
                break
    return result


def _node_jobs(node: Mapping[str, Any]) -> Set[str]:
    return set(node.get("core_job_map", {}).values()) | {binding["job_id"] for binding in node.get("gpu_bindings") or [] if binding.get("job_id")}


def _devices(line: MapLine, members: Sequence[Mapping[str, Any]], usable: Sequence[bool]) -> Tuple[List[str], List[str]]:
    """Idle devices, idle device sets, and nodes whose devices differ from the line's."""
    if not line["kind"]:
        return [], []
    kind, expected = line["kind"], sorted(line["devices"])
    idle: List[Dict[int, bool]] = []
    mismatched = 0
    for member, ok in zip(members, usable):
        indices = sorted(node_devices(member, kind))
        mismatched += indices != expected
        idle.append({index: ok and device_status(member, kind, index) == "idle" for index in indices})
    parts = ["%s %d/%d idle" % (kind, sum(sum(states.values()) for states in idle), sum(len(states) for states in idle))]
    for name, sets in line["sets"]:
        units = [all(states.get(index, False) for index in item) for states in idle for item in sets]
        parts.append("%s %d/%d idle" % (name, sum(units), len(units)))
    warnings = ["%d nodes report %s other than %s" % (mismatched, kind, _ranges(expected))] if mismatched else []
    return parts, warnings


def _ranges(indices: Sequence[int]) -> str:
    return "+".join("%d-%d" % (run[0], run[-1]) if len(run) > 1 else str(run[0]) for run in _runs(indices))


def _runs(indices: Sequence[int]) -> List[List[int]]:
    runs: List[List[int]] = []
    for index in indices:
        if runs and index == runs[-1][-1] + 1:
            runs[-1].append(index)
        else:
            runs.append([index])
    return runs


def notes(nodes: Sequence[Mapping[str, Any]], path: str, marker: Callable[[Mapping[str, Any]], str]) -> List[str]:
    """One INFO line per group of the map in path: node tiers, idle devices and device sets, jobs across groups."""
    try:
        lines = load(path)
    except ValueError as error:
        return ["WARNING: Hardware map not shown: %s" % error]
    by_name: Dict[str, Mapping[str, Any]] = {}
    for node in nodes:
        name = str(node.get("domainname", ""))
        by_name.setdefault(name, node)
        by_name.setdefault(name.split(".", 1)[0], node)
    grouped = groups(lines, [str(node.get("domainname", "")) for node in nodes])
    members_of = OrderedDict((name, [by_name[host] for host in hosts if host in by_name]) for name, (_, hosts) in grouped.items())
    job_groups: Dict[str, Set[str]] = {}
    for name, members in members_of.items():
        for member in members:
            for job_id in _node_jobs(member):
                job_groups.setdefault(job_id, set()).add(name)
    result = ["INFO: Hardware map (experimental_hardware_map):"]
    for name, (line, hosts) in grouped.items():
        members = members_of[name]
        tiers = [MVU_node_availability(member, marker(member)) for member in members]
        counts = ["%d %s" % (tiers.count(tier), tier) for tier in TIER_ORDER if tier in tiers]
        if len(hosts) > len(members):
            counts.append("%d not reported" % (len(hosts) - len(members)))
        devices, warnings = _devices(line, members, [tier != "unavailable" for tier in tiers])
        jobs = {job_id for member in members for job_id in _node_jobs(member)}
        spanning = sorted((job_id for job_id in jobs if len(job_groups[job_id]) > 1), key=lambda job_id: (len(job_id), job_id))
        parts = ["%d nodes (%s)" % (len(hosts), ", ".join(counts))] + devices
        if spanning:
            parts.append("jobs across groups: " + " ".join(spanning))
        result.append("INFO: %s: %s" % (name, ", ".join(parts)))
        result.extend("WARNING: %s: %s, as the map says" % (name, warning) for warning in warnings)
    return result
