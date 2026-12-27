## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""A read-only Model Context Protocol server for qtop over stdio: no port, no daemon.

An AI assistant (Claude Code, Claude Desktop, any MCP client) starts it as a child process:

    python -m qtop_py.mcp -- -b slurm            # live: runs qtop -b slurm -E per refresh
    python -m qtop_py.mcp --state export.json    # offline: an -E export, or a qtop_state_*.json.gz of --record

and exchanges newline-delimited JSON-RPC 2.0 over stdin and stdout. It lives as long as the
assistant's session. Collection runs qtop itself in a subprocess, with the arguments fixed when the
server starts: what a tool call sends selects and filters records, and never reaches a command line.
Pass -A after -- to mask user, job and node names before they reach a model; a masked name keeps
its meaning until the server stops.

Standard library only, so it runs wherever qtop does (the MCP Python SDK needs Python 3.10).
"""

import argparse
import glob
import gzip
import json
import logging
import os
import re
import subprocess  # nosec B404 - argv list of this interpreter running qtop, never a shell
import sys
import tempfile
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from zlib import error as ZlibError

from qtop_py import __version__
from qtop_py import core_safety as safety
from qtop_py.core_sample import anonymize_state
from qtop_py.metrics import TIERS, node_tier
from qtop_py.replay import STATE_LIMIT, UTC_FORMAT, utc_text
from qtop_py.schedulers.gpu import resource_kind

if TYPE_CHECKING:
    from typing import Final

PROTOCOL_VERSIONS: "Final" = ("2025-06-18", "2025-03-26", "2024-11-05")  # newest first; the client's is kept if listed
MAX_MESSAGE_BYTES: "Final" = 1 << 20
MAX_LIMIT: "Final" = 1000
TEXT_PATTERN: "Final" = re.compile(r"[^\x00-\x1f\x7f]{1,256}")
INSTRUCTIONS: "Final" = (
    "Read-only view of an HPC or Kubernetes cluster, as qtop collects it from the scheduler. "
    "Start with cluster_summary; list_nodes and list_jobs filter; job_status explains one job. "
    "collected_at says when the scheduler answered; null means unknown, so do not call that data current. "
    "Everything here is the scheduler's own account, not an independent measurement. Queue positions are the scheduler's listing order, not priorities."
)


class ToolError(Exception):
    """A tool call qtop cannot answer: reported to the model as an isError result, not a protocol error."""


# --- the cluster state --------------------------------------------------------------------------


class StateSource(object):
    """The latest cluster state: from a fixed export, or by running qtop -E, cached for max_age seconds."""

    def __init__(self, qtop_args: Sequence[str] = (), state_file: Optional[str] = None, max_age: float = 30.0, timeout: float = 120.0) -> None:
        # -A is applied here, not by each qtop run, whose placeholders start over: a job would change its masked ID when another one ends.
        self.qtop_args = [arg for arg in qtop_args if arg not in ("-A", "--anonymize")]
        self.masks: Optional[Dict[str, Dict[str, str]]] = {} if len(self.qtop_args) < len(qtop_args) else None
        self.state_file = state_file
        self.max_age = max_age
        self.timeout = timeout
        self._cached: Optional[Tuple[float, Dict[str, Any], Dict[str, Any]]] = None

    def scheduler(self, state: Mapping[str, Any]) -> Optional[str]:
        """The backend named by -b/--batchSystem, or by a schema 2 state's source."""
        for index, arg in enumerate(self.qtop_args):
            if arg in ("-b", "--batchSystem") and index + 1 < len(self.qtop_args):
                return self.qtop_args[index + 1]
            if arg.startswith("--batchSystem="):
                return arg.split("=", 1)[1]
        source = state.get("source")
        return str(source["backend"]) if isinstance(source, dict) and source.get("backend") else None

    def get(self) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Return (when the state was collected, validated state)."""
        now = time.time()
        if self._cached is None or now - self._cached[0] >= self.max_age:
            when, state = self._read_saved(self.state_file) if self.state_file else ({"collected_at": utc_text(now)}, self._collect())
            self._cached = (now, when, state)
        return self._cached[1:]

    def _collect(self) -> Dict[str, Any]:
        with tempfile.TemporaryDirectory(prefix="qtop-mcp-") as savepath:
            command = [sys.executable, "-m", "qtop_py.qtop"] + self.qtop_args + ["-E", "-O", "-c", "OFF", "-o", "savepath=" + savepath]
            try:
                result = subprocess.run(  # nosec B603 # nosemgrep - fixed argv: this interpreter, qtop, server-start arguments
                    command, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, universal_newlines=True, timeout=self.timeout
                )
            except subprocess.TimeoutExpired as error:
                raise ToolError("qtop did not finish within %d s" % self.timeout) from error
            if result.returncode != 0:
                last = [line for line in result.stderr.splitlines() if line.strip()][-1:] or ["exit status %d" % result.returncode]
                raise ToolError("qtop failed: %s" % last[0][:500])
            exports = sorted(glob.glob(os.path.join(savepath, "qtop_json_*.json")))
            if not exports:
                raise ToolError("qtop wrote no export")
            state = self._read_file(exports[-1])
        try:
            return state if self.masks is None else dict(anonymize_state(state, self.masks)[0])
        except (ValueError, TypeError, KeyError) as error:
            raise ToolError("cannot mask the cluster state") from error  # the cause may hold a name

    def _read_saved(self, path: str) -> Tuple[Dict[str, Any], Dict[str, Any]]:
        """Read --state FILE with the time it records; an -E export records none, so only the file's own time is known."""
        try:
            if not path.endswith(".gz"):
                return OrderedDict([("collected_at", None), ("file_modified_at", utc_text(os.path.getmtime(path)))]), self._read_file(path)
            with gzip.open(path, "rb") as stream:
                saved = safety.load_json(stream, limit=STATE_LIMIT)
            began = saved.get("observed_utc", [None])[0]  # absent if the state came from saved traces
            if began is not None:
                time.strptime(began, UTC_FORMAT)
            return {"collected_at": began}, self._valid(saved["state"])
        except (OSError, EOFError, ZlibError, ValueError, TypeError, KeyError, IndexError, AttributeError) as error:
            raise ToolError("cannot read the cluster state: %s" % error) from error

    @staticmethod
    def _valid(state: Any) -> Dict[str, Any]:
        from qtop_py.core_cluster_state import validate_cluster_state

        return dict(validate_cluster_state(state, tolerant=True))

    def _read_file(self, path: str) -> Dict[str, Any]:
        try:
            with open(path, encoding="utf-8") as stream:
                return self._valid(json.load(stream))
        except (OSError, ValueError, TypeError, KeyError) as error:
            raise ToolError("cannot read the cluster state: %s" % error) from error


# --- views of one state -------------------------------------------------------------------------


def _backend(name: Optional[str]) -> Any:
    if not name:
        return None
    from qtop_py.schedulers.registry import backend_name, discover_qtop_batch_systems

    backends = discover_qtop_batch_systems()
    return backends.get(backend_name(name, backends))


def _accelerators(resources: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    views: List[Dict[str, Any]] = []
    for resource in resources:
        fields: Tuple[Tuple[str, Any], ...] = (
            ("kind", resource_kind(resource)),
            ("type", resource.get("type")),
            ("mig_profile", resource.get("mig_profile")),
            ("count", resource["count"]),
        )
        views.append(OrderedDict((key, value) for key, value in fields if value is not None))
    return views


def _node_jobs(node: Mapping[str, Any]) -> List[str]:
    return list(OrderedDict.fromkeys(list(node.get("core_job_map", {}).values()) + [b["job_id"] for b in node.get("gpu_bindings") or []]))


def node_view(node: Mapping[str, Any], backend: Any) -> Dict[str, Any]:
    """Return what list_nodes shows of one node."""
    return OrderedDict(
        [
            ("name", node["domainname"]),
            ("state", node.get("state", "")),
            ("tier", node_tier(node, backend)),
            ("queues", list(node.get("qname") or [])),
            ("cpus", int(node.get("np", 0))),
            ("cpus_allocated", len(node.get("core_job_map", {}))),
            ("accelerators", _accelerators(node.get("gpu_configured") or [])),
            ("accelerators_allocated", _accelerators(node.get("gpu_used") or [])),
            ("jobs", _node_jobs(node)),
        ]
    )


def _placements(state: Mapping[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    """Map each job ID to [{node, cpus, accelerators}] from the core maps and accelerator bindings."""
    placements: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for node in state["nodes"]:
        for job_id in node.get("core_job_map", {}).values():
            entry = placements.setdefault(job_id, OrderedDict()).setdefault(node["domainname"], OrderedDict([("node", node["domainname"]), ("cpus", 0)]))
            entry["cpus"] += 1
        for binding in node.get("gpu_bindings") or []:
            entry = placements.setdefault(binding["job_id"], OrderedDict()).setdefault(node["domainname"], OrderedDict([("node", node["domainname"]), ("cpus", 0)]))
            entry.setdefault("accelerators", []).extend(_accelerators([binding]))
            if binding.get("device_indices") is not None:
                entry.setdefault("device_indices", []).extend(binding["device_indices"])
    return {job_id: list(nodes.values()) for job_id, nodes in placements.items()}


def cluster_summary(state: Mapping[str, Any], backend: Any, arguments: Mapping[str, Any]) -> Dict[str, Any]:
    """Return node tiers, CPU and accelerator allocation, and job and queue totals."""
    tiers = OrderedDict((tier, 0) for tier in TIERS)
    accelerators: Dict[str, Dict[str, int]] = OrderedDict()
    for node in state["nodes"]:
        tiers[node_tier(node, backend)] += 1
        for field, key in (("gpu_configured", "total"), ("gpu_used", "allocated")):
            for resource in node.get(field) or []:
                if resource.get("mig_profile") is None:
                    accelerators.setdefault(resource_kind(resource), OrderedDict([("total", 0), ("allocated", 0)]))[key] += resource["count"]
    return OrderedDict(
        [
            ("nodes", OrderedDict([("total", len(state["nodes"]))] + list(tiers.items()))),
            ("cpus", OrderedDict([("total", sum(int(n.get("np", 0)) for n in state["nodes"])), ("allocated", sum(len(n.get("core_job_map", {})) for n in state["nodes"]))])),
            ("accelerators", accelerators),
            ("jobs", OrderedDict([("total", len(state["jobs"])), ("running", sum(q["running"] for q in state["queues"])), ("queued", sum(q["queued"] for q in state["queues"]))])),
            ("queues", [OrderedDict((k, q[k]) for k in ("name", "running", "queued", "state", "limit")) for q in state["queues"]]),
        ]
    )


def list_nodes(state: Mapping[str, Any], backend: Any, arguments: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the nodes of one tier, queue or name prefix, up to limit."""
    tier, prefix, queue = arguments.get("tier"), arguments.get("name_prefix", ""), arguments.get("queue")
    matches = [
        view
        for view in (node_view(node, backend) for node in state["nodes"] if node["domainname"].startswith(prefix))
        if (tier is None or view["tier"] == tier) and (queue is None or queue in view["queues"])
    ]
    limit = arguments.get("limit", 100)
    return OrderedDict([("matched", len(matches)), ("nodes", matches[:limit]), ("truncated", len(matches) > limit)])


def list_jobs(state: Mapping[str, Any], backend: Any, arguments: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the jobs of one user, queue or state, up to limit."""
    placements = _placements(state)
    matches = [
        OrderedDict([("id", job["id"]), ("user", job["user"]), ("state", job["state"]), ("queue", job["queue"]), ("nodes", [p["node"] for p in placements.get(job["id"], [])])])
        for job in state["jobs"]
        if all(arguments.get(field) in (None, job[field]) for field in ("user", "queue", "state"))
    ]
    limit = arguments.get("limit", 100)
    return OrderedDict([("matched", len(matches)), ("jobs", matches[:limit]), ("truncated", len(matches) > limit)])


def job_status(state: Mapping[str, Any], backend: Any, arguments: Mapping[str, Any]) -> Dict[str, Any]:
    """Return one job with its placement, or, while it waits, its listed position in its queue."""
    job_id = arguments["job_id"]
    jobs = [job for job in state["jobs"] if job["id"] == job_id]
    if not jobs:
        raise ToolError("no job %s in the current cluster state (finished, or never seen by this scheduler query)" % job_id)
    job = jobs[0]
    placements = _placements(state)
    result: Dict[str, Any] = OrderedDict([("job", job), ("placement", placements.get(job_id, []))])
    if not result["placement"]:
        waiting = [other["id"] for other in state["jobs"] if other["queue"] == job["queue"] and other["id"] not in placements]
        free = [node["domainname"] for node in state["nodes"] if job["queue"] in (node.get("qname") or []) and node_tier(node, backend) in ("free", "partial")]
        result["waiting"] = OrderedDict(
            [
                ("listed_position", waiting.index(job_id) + 1),
                ("listed_waiting_in_queue", len(waiting)),
                ("queue_nodes_with_free_cpus", len(free)),
                ("note", "listed_position is the scheduler's listing order among unplaced jobs in this queue, not its priority order"),
            ]
        )
    return result


# --- the tool table -----------------------------------------------------------------------------

_LIMIT = {"type": "integer", "minimum": 1, "maximum": MAX_LIMIT, "description": "Most records to return (default 100)."}
_TEXT = {"type": "string", "minLength": 1, "maxLength": 256}
TOOLS: "Final[OrderedDict[str, Tuple[str, Dict[str, Dict[str, Any]], Callable[[Mapping[str, Any], Any, Mapping[str, Any]], Dict[str, Any]]]]]" = OrderedDict(
    [
        (
            "cluster_summary",
            ("Node counts by availability tier (free, partial, full, reserved, unavailable), CPU and accelerator allocation, job and queue totals.", {}, cluster_summary),
        ),
        (
            "list_nodes",
            (
                "Nodes with state, tier, cores, accelerators and job IDs; optionally only one tier, queue or name prefix.",
                {"tier": {"type": "string", "enum": list(TIERS)}, "queue": _TEXT, "name_prefix": _TEXT, "limit": _LIMIT},
                list_nodes,
            ),
        ),
        (
            "list_jobs",
            (
                "Jobs with user, state, queue and nodes; optionally only one user, queue or scheduler state code.",
                {"user": _TEXT, "queue": _TEXT, "state": _TEXT, "limit": _LIMIT},
                list_jobs,
            ),
        ),
        (
            "job_status",
            (
                "One job: its record, the nodes, cores and accelerator devices it holds, or, while it waits, its listed position in its queue.",
                {"job_id": _TEXT},
                job_status,
            ),
        ),
    ]
)
REQUIRED: "Final" = {"job_status": ["job_id"]}


def tool_definitions() -> List[Dict[str, Any]]:
    """Return the tools/list entries."""
    return [
        OrderedDict(
            [
                ("name", name),
                ("description", description),
                ("inputSchema", {"type": "object", "properties": properties, "required": REQUIRED.get(name, []), "additionalProperties": False}),
                ("annotations", {"readOnlyHint": True, "openWorldHint": False}),
            ]
        )
        for name, (description, properties, _) in TOOLS.items()
    ]


def check_arguments(name: str, arguments: object) -> Dict[str, Any]:
    """Validate tool arguments against the tool's schema: an allow list of names, types and bounds."""
    if not isinstance(arguments, dict):
        raise ToolError("arguments must be an object")
    properties = TOOLS[name][1]
    unknown = sorted(set(arguments) - set(properties))
    if unknown:
        raise ToolError("unknown arguments: %s" % ", ".join(unknown))
    missing = [field for field in REQUIRED.get(name, []) if field not in arguments]
    if missing:
        raise ToolError("missing arguments: %s" % ", ".join(missing))
    for field, value in arguments.items():
        schema = properties[field]
        if schema["type"] == "integer":
            if type(value) is not int or not schema["minimum"] <= value <= schema["maximum"]:
                raise ToolError("%s must be an integer from %d to %d" % (field, schema["minimum"], schema["maximum"]))
        elif not isinstance(value, str) or not TEXT_PATTERN.fullmatch(value) or ("enum" in schema and value not in schema["enum"]):
            raise ToolError("%s must be %s" % (field, "one of " + ", ".join(schema["enum"]) if "enum" in schema else "1-256 printable characters"))
    return dict(arguments)


# --- JSON-RPC over stdio ------------------------------------------------------------------------


class Server(object):
    """Answer MCP requests: initialize, ping, tools/list and tools/call."""

    def __init__(self, source: StateSource) -> None:
        self.source = source
        self.methods: Dict[str, Callable[[Mapping[str, Any]], Any]] = {
            "initialize": self.initialize,
            "ping": lambda params: {},
            "tools/list": lambda params: {"tools": tool_definitions()},
            "tools/call": self.call_tool,
        }

    @staticmethod
    def initialize(params: Mapping[str, Any]) -> Dict[str, Any]:
        """Answer initialize: the client's protocol version if supported, else the newest."""
        requested = params.get("protocolVersion")
        return {
            "protocolVersion": requested if requested in PROTOCOL_VERSIONS else PROTOCOL_VERSIONS[0],
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "qtop", "title": "qtop cluster view", "version": __version__},
            "instructions": INSTRUCTIONS,
        }

    def call_tool(self, params: Mapping[str, Any]) -> Dict[str, Any]:
        """Answer tools/call; argument and collection problems are isError results."""
        name = params.get("name")
        if name not in TOOLS:
            raise LookupError("unknown tool: %s" % str(name)[:100])
        try:
            arguments = check_arguments(str(name), params.get("arguments", {}))
            when, state = self.source.get()
            result = TOOLS[str(name)][2](state, _backend(self.source.scheduler(state)), arguments)
            result = OrderedDict(list(when.items()) + [("max_age_seconds", self.source.max_age)] + list(result.items()))
        except ToolError as error:
            return {"content": [{"type": "text", "text": str(error)}], "isError": True}
        return {"content": [{"type": "text", "text": json.dumps(result, indent=1)}], "structuredContent": result, "isError": False}

    def handle(self, line: bytes) -> Optional[Dict[str, Any]]:
        """Return the response to one message, or None for a notification."""
        if len(line) > MAX_MESSAGE_BYTES:
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "message larger than %d bytes" % MAX_MESSAGE_BYTES}}
        try:
            message = json.loads(line.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "parse error"}}
        if not isinstance(message, dict) or message.get("jsonrpc") != "2.0" or not isinstance(message.get("method", ""), str):
            return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "invalid request (batches are not supported)"}}
        if "method" not in message:
            return None  # a response to a request this server never sends
        request_id = message.get("id")
        is_request = "id" in message
        method = self.methods.get(message["method"])
        params = message.get("params") or {}
        if not is_request:
            return None  # notifications/initialized, cancellations: nothing to answer
        if method is None:
            return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32601, "message": "method not found: %s" % message["method"][:100]}}
        if not isinstance(params, dict):
            return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": "params must be an object"}}
        try:
            return {"jsonrpc": "2.0", "id": request_id, "result": method(params)}
        except LookupError as error:
            return {"jsonrpc": "2.0", "id": request_id, "error": {"code": -32602, "message": str(error)}}

    def serve(self, reader: Any, writer: Any) -> None:
        """Answer each line of reader on writer until end of input."""
        while True:
            line = reader.readline(MAX_MESSAGE_BYTES + 1)
            if not line:
                return
            if len(line) > MAX_MESSAGE_BYTES:  # skip the rest of an oversized line
                while line and not line.endswith(b"\n"):
                    line = reader.readline(MAX_MESSAGE_BYTES)
                line = b"x" * (MAX_MESSAGE_BYTES + 1)
            if not line.strip():
                continue
            response = self.handle(line)
            if response is not None:
                writer.write(json.dumps(response, separators=(",", ":")).encode("utf-8") + b"\n")
                writer.flush()


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Run the server: python -m qtop_py.mcp [--state FILE] [--max-age SECS] [--timeout SECS] [-- QTOP-ARGS...]."""
    argv = list(sys.argv[1:] if argv is None else argv)
    qtop_args: List[str] = []
    if "--" in argv:
        split = argv.index("--")
        argv, qtop_args = argv[:split], argv[split + 1 :]
    parser = argparse.ArgumentParser(prog="python -m qtop_py.mcp", description="Read-only MCP server for qtop over stdio (arguments after -- go to qtop)")
    parser.add_argument("--state", help="serve this -E export or --record state instead of running qtop")
    parser.add_argument("--max-age", type=float, default=30.0, help="seconds a collected state is reused (default 30)")
    parser.add_argument("--timeout", type=float, default=120.0, help="seconds one qtop run may take (default 120)")
    args = parser.parse_args(argv)
    if args.state and qtop_args:
        parser.error("--state and qtop arguments are exclusive")
    logging.basicConfig(stream=sys.stderr, level=logging.WARNING)  # stdout carries only protocol messages
    Server(StateSource(qtop_args, args.state, args.max_age, args.timeout)).serve(sys.stdin.buffer, sys.stdout.buffer)
    return 0


if __name__ == "__main__":
    sys.exit(main())
