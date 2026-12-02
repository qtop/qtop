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
  (NV#, NUMA Affinity), amd-smi topology and hwloc report them; card= holds the devices of one package,
  nic= those of each network card, and x-<name>= any other sets, carried as they are.
- core= lists the node's cores by the scheduler's index; numa.core= (any set field.core=) splits them.
- A set field takes /N for runs of N in index order (link=/2), and link=@rack joins all devices of a group's
  nodes, as in an 18-node NVL72 rack (rack=18 link=@rack).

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

FIELD: "Final" = re.compile(r"((?:x-)?[a-z][a-z0-9_]{0,31})(\.core)?=(\S+)")
INDICES: "Final" = re.compile(r"[0-9]{1,4}(?:-[0-9]{1,4})?(?:\+[0-9]{1,4}(?:-[0-9]{1,4})?)*")
GROUP_SIZE: "Final" = re.compile(r"[1-9][0-9]{0,5}")
## Device sets, each a field of nvidia-smi topo -m, amd-smi or hwloc: GPU link peers, NUMA locality,
## the package holding several devices (MI250X dies, GPU Max tiles), the nearest network card.
DEVICE_SETS: "Final" = ("link", "numa", "card", "nic")
MAX_MAP_BYTES: "Final" = 1 << 20
MAX_PATTERN: "Final" = 512
TIER_ORDER: "Final" = ("free", "partial", "full", "reserved", "unavailable")

## One map line: {"nodes": text, "hosts": [...] or None, "regex": pattern or None, "groups": [(name, size)],
## "kind": device kind or None, "devices" and "cores": [indices], "sets" and "core_sets": [(name, [[indices], ...])]
## over devices and cores, and "spans": [(set name, group name)] for sets that join a group's nodes}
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
    line: MapLine = {"nodes": fields[0], "hosts": None, "regex": None, "groups": [], "kind": None, "devices": [], "cores": [], "sets": [], "core_sets": [], "spans": [], "raw": []}
    _nodes(line, where)
    seen: Set[str] = set()
    for token in fields[1:]:
        match = FIELD.fullmatch(token)
        if not match:
            raise ValueError("%s: %r is not key=value, e.g. rack=4 or gpu=0-3" % (where, token))
        key = match.group(1) + (match.group(2) or "")
        if key in seen:
            raise ValueError("%s: %s is given twice" % (where, key))
        seen.add(key)
        _field(line, match.group(1), bool(match.group(2)), match.group(3), where)
    _sets(line, where)
    _check(line, where)
    del line["raw"]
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


def _field(line: MapLine, key: str, of_cores: bool, value: str, where: str) -> None:
    """Add one key=value: devices, cores, device or core sets, or a group of N nodes."""
    if of_cores and not (key in DEVICE_SETS or key.startswith("x-")):
        raise ValueError("%s: %s.core=: only %s and x-<name> sets apply to cores" % (where, key, "/".join(DEVICE_SETS)))
    if key in DEVICE_SETS or key.startswith("x-"):
        line["raw"].append((key, of_cores, value))  # expanded once the line's devices and cores are known
    elif key == "core":
        line["cores"] = _checked(_indices, value, where)
    elif key in ACCELERATOR_KINDS:
        if line["kind"]:
            raise ValueError("%s: one device kind per line (%s and %s)" % (where, line["kind"], key))
        line["kind"], line["devices"] = key, _checked(_indices, value, where)
    elif GROUP_SIZE.fullmatch(value):
        if line["regex"] is not None:
            raise ValueError("%s: %s=%s groups nodes in hostlist order; a re: line is grouped by its named captures" % (where, key, value))
        line["groups"].append((key, int(value)))
    else:
        raise ValueError(
            "%s: %s=%s: expected <group>=<nodes per group>, core= or %s=<indices>, or %s=<sets>" % (where, key, value, "/".join(ACCELERATOR_KINDS), "/".join(DEVICE_SETS))
        )


def _sets(line: MapLine, where: str) -> None:
    """Expand each set field: 0-1,2-3 as written, /N as runs of N in index order, @group as a group's nodes."""
    group_names = [name for name, _ in line["groups"]]
    for key, of_cores, value in line["raw"]:
        leaves = line["cores"] if of_cores else line["devices"]
        if value.startswith("@"):
            if of_cores or value[1:] not in group_names:
                raise ValueError("%s: %s=%s: @ names a group of this line, e.g. rack=18 %s=@rack" % (where, key, value, key))
            line["spans"].append((key, value[1:]))
        elif value.startswith("/"):
            size = int(value[1:]) if GROUP_SIZE.fullmatch(value[1:]) else 0
            if not size or not leaves or len(leaves) % size:
                raise ValueError("%s: %s=%s: /N splits the line's %s into runs of N" % (where, key, value, "cores" if of_cores else "devices"))
            ordered = sorted(leaves)
            line["core_sets" if of_cores else "sets"].append((key + ".core" * of_cores, [ordered[at : at + size] for at in range(0, len(ordered), size)]))
        else:
            line["core_sets" if of_cores else "sets"].append((key + ".core" * of_cores, [_checked(_indices, item, where) for item in value.split(",")]))


def _check(line: MapLine, where: str) -> None:
    """Device sets split the line's devices; group sizes divide the hostlist and each other."""
    for leaves, label, named in ((line["devices"], "devices", line["sets"]), (line["cores"], "cores", line["core_sets"])):
        for name, sets in named:
            used = [index for item in sets for index in item]
            if not leaves or not set(used) <= set(leaves) or len(set(used)) != len(used):
                raise ValueError("%s: %s sets must split the line's %s without repeats" % (where, name, label))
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
    """Idle devices, cores and their sets (coarse sets first), and nodes whose devices or cores differ from the line's."""
    parts: List[str] = []
    warnings: List[str] = []
    for kind, expected, named in ((line["kind"], sorted(line["devices"]), line["sets"]), ("core", sorted(line["cores"]), line["core_sets"])):
        if not kind or not expected:
            continue
        idle: List[Dict[int, bool]] = []
        mismatched = 0
        for member, ok in zip(members, usable):
            if kind == "core":
                busy = {int(core) for core in member.get("core_job_map", {}) if str(core).isdigit()}
                indices = list(range(int(member.get("np") or 0)))
                idle.append({index: ok and index not in busy for index in indices})
            else:
                indices = sorted(node_devices(member, kind))
                idle.append({index: ok and device_status(member, kind, index) == "idle" for index in indices})
            mismatched += indices != expected
        parts.append("%s %d/%d idle" % (kind, sum(sum(states.values()) for states in idle), sum(len(states) for states in idle)))
        for name, sets in sorted(named, key=lambda named_sets: len(named_sets[1])):
            units = [all(states.get(index, False) for index in item) for states in idle for item in sets]
            parts.append("%s %d/%d idle" % (name, sum(units), len(units)))
        if mismatched:
            warnings.append("%d nodes report %s other than %s" % (mismatched, kind, _ranges(expected)))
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


def _domains(line: MapLine, group: str) -> List[Tuple[str, str]]:
    """The domain of each spanning set (link=@rack) that a group's path, e.g. rack1/block3, lies in."""
    path = group.split("/")
    names = [name for name, _ in line["groups"]]
    return [(span, "/".join(path[: names.index(over) + 1])) for span, over in line["spans"]]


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
    job_domains: Dict[Tuple[str, str], Set[str]] = {}
    for name, members in members_of.items():
        for member in members:
            for job_id in _node_jobs(member):
                job_groups.setdefault(job_id, set()).add(name)
                for span, domain in _domains(grouped[name][0], name):
                    job_domains.setdefault((span, job_id), set()).add(domain)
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
        for span, domain in _domains(line, name):
            split = sorted((job_id for job_id in jobs if len(job_domains[(span, job_id)]) > 1), key=lambda job_id: (len(job_id), job_id))
            across = ", jobs across %s domains: %s" % (span, " ".join(split)) if split and domain != name else ""
            parts.append("%s domain %s%s" % (span, domain, across))
        result.append("INFO: %s: %s" % (name, ", ".join(parts)))
        result.extend("WARNING: %s: %s, as the map says" % (name, warning) for warning in warnings)
    return result
