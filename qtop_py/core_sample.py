## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Portable support snapshots; never extract or execute archive contents."""

import copy
import datetime
import io
import json
import platform
import re
import tarfile
from typing import TYPE_CHECKING, Callable, Dict, List, Optional, Sequence, Tuple, cast, overload

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import ClusterState, Config, IdentifierMaps, Job, Options, SampleSnapshot, Source

from qtop_py import core_safety as safety
from qtop_py.core_cluster_state import salvage_cluster_state, validate_cluster_state
from qtop_py.schedulers import details, resources
from qtop_py.schedulers.metadata import job_identity, mask_job_extensions, mask_node_extensions

SNAPSHOT_NAME: "Final" = "qtop-snapshot.json"
DISPLAY_OPTIONS: "Final" = (
    "ANONYMIZE",
    "BLINDREMAP",
    "CLASSIC",
    "COLOR",
    "FORCE_NAMES",
    "GET_GECOS",
    "SHOW_GROUPS",
    "EXPAND_QUEUES",
    "NO_WRAP_QUEUES",
    "LESS",
    "NOMASKING",
    "STRICTCHECK",
    "sect_1_off",
    "sect_2_off",
    "sect_3_off",
    "SHOW_ACCOUNT_TOTALS",
    "SHOW_QUEUE_NODES",
)


class _IdentifierMasker:
    """Replace identifiers with stable placeholders, per kind."""

    def __init__(self, jobs: "Sequence[Job]", mappings: "Optional[IdentifierMaps]" = None) -> None:
        self.mappings: "IdentifierMaps" = {} if mappings is None else mappings
        for kind in ("user", "node", "queue", "job", "cluster", "block"):
            self.mappings.setdefault(kind, {})
        self._structured_jobs = {job["id"]: job for job in jobs if job_identity(job) is not None}

    @overload
    def __call__(self, value: str, kind: str) -> str:
        pass

    @overload
    def __call__(self, value: None, kind: str) -> None:
        pass

    def __call__(self, value: Optional[str], kind: str) -> Optional[str]:
        """Return the placeholder for value of this kind."""
        if value is None:
            return None
        value = str(value)
        mapping = self.mappings[kind]
        if value not in mapping:
            index = len(mapping)
            mapping[value] = str(100000 + index) if kind == "job" else "%s_anon_%s_%s" % (kind[0], {"node": "wn", "queue": "q"}.get(kind, kind), index)
        return mapping[value]

    def job_id(self, value: str) -> str:
        """Return the placeholder for a job ID, keeping its array or component suffix."""
        identity = self._structured_jobs.get(str(value))
        if identity is not None:
            parent, child, separator = cast("Tuple[str, str, str]", job_identity(identity))
            masked = self(str(identity.get(parent, "")), "job") + separator + str(identity.get(child, ""))
            self.mappings["job"][str(value)] = masked
            return masked
        # Bracketed array tasks share the base ID in the jobs collection.
        match = re.match(r"^(.*?)(\[[0-9,:%-]+\])?$", str(value))
        if match is None:
            raise ValueError("Invalid job ID")
        return self(match.group(1), "job") + (match.group(2) or "")


def anonymize_state(state: object, mappings: "Optional[IdentifierMaps]" = None) -> "Tuple[ClusterState, IdentifierMaps]":
    """Mask public identifiers consistently, including job/core references; the mappings of an earlier call keep its placeholders."""
    state = copy.deepcopy(validate_cluster_state(state))
    mask = _IdentifierMasker(state["jobs"], mappings)
    job_id = mask.job_id
    original_jobs = state["jobs"]
    state["jobs"] = [{"id": job_id(job["id"]), "user": mask(job["user"], "user"), "state": job["state"], "queue": mask(job["queue"], "queue")} for job in original_jobs]
    for original_job, job in zip(original_jobs, state["jobs"]):
        if "accounting_state" in original_job:
            job["accounting_state"] = original_job["accounting_state"]
        cast("Dict[str, object]", job).update(details.mask(original_job))
        mask_job_extensions(original_job, job, mask)
    original_queues = state["queues"]  # rebuilt from known fields, like jobs and nodes: extra fields may hold names
    state["queues"] = [
        {"name": mask(queue["name"], "queue"), "limit": queue["limit"], "queued": queue["queued"], "running": queue["running"], "state": queue["state"]}
        for queue in original_queues
    ]
    original_nodes = state["nodes"]
    state["nodes"] = [
        {
            "domainname": mask(node["domainname"], "node"),
            "state": node["state"],
            "np": node["np"],
            "qname": [mask(queue, "queue") for queue in node["qname"]],
            "core_job_map": {str(core): job_id(job) for core, job in node["core_job_map"].items()},
        }
        for node in state["nodes"]
    ]
    for original, node in zip(original_nodes, state["nodes"]):
        resources.mask_node(original, cast("Dict[str, object]", node), job_id)
        cast("Dict[str, object]", node).update(details.mask(original))
        mask_node_extensions(original, node, job_id, mask)
    if "cluster_name" in state:
        state["cluster_name"] = mask(state["cluster_name"], "cluster")
    if "source" in state:  # schema 2: qids are rebuilt from the masked cluster ID and masked native IDs
        _mask_qids(state, state["source"], (original_jobs, original_nodes, original_queues), mask, job_id)
    return state, mask.mappings


def _mask_qids(state: "ClusterState", source: "Source", originals: Tuple[object, object, object], mask: Callable[[str, str], str], job_id: Callable[[str], str]) -> None:
    """Mask the schema 2 cluster ID and rebuild each record's qid (and a job's parent_qid) from masked IDs."""
    original_prefix = "%s:%s:" % (source["backend"], source["cluster_id"])
    source["cluster_id"] = mask(source["cluster_id"], "cluster")
    prefix = "%s:%s:" % (source["backend"], source["cluster_id"])
    for native, original_records, records in zip(("id", "domainname", "name"), originals, (state["jobs"], state["nodes"], state["queues"])):
        for original_record, record in zip(cast("List[Dict[str, str]]", original_records), cast("List[Dict[str, str]]", records)):
            if "qid" in original_record:
                record["qid"] = prefix + record[native]
            if "kind" in original_record:
                record["kind"] = original_record["kind"]
            if native == "id" and "parent_qid" in original_record:
                record["parent_qid"] = prefix + job_id(original_record["parent_qid"][len(original_prefix) :])


def sanitize_config(config: "Config", mappings: "IdentifierMaps") -> "Tuple[Config, List[str]]":
    """Remove local commands/paths and translate identifier-bearing rules."""
    config = copy.deepcopy(config)
    omitted = (
        "savepath",
        "schedulers",
        "signature_commands",
        "extract_info",
        "remapping",
        "experimental_gpu_pairs",
        "experimental_hardware_map",
        "experimental_queue_nodes",
        "experimental_web_host",
        "experimental_web_port",
        "experimental_web_public",
        "user_accounts_header",
    )
    config.pop("user_accounts_header", None)  # free text may name the site; the default note is used instead
    config.pop("experimental_web_host", None)
    config.pop("experimental_web_port", None)
    config.pop("experimental_web_public", None)
    config.pop("experimental_queue_nodes", None)
    config.pop("experimental_gpu_pairs", None)
    config.pop("experimental_hardware_map", None)  # a local path; the map names hosts
    config.update(
        savepath="/tmp/qtop_results_$USER",  # nosec B108 - neutral default for the anonymized config, never opened here
        schedulers={},
        signature_commands={},
        extract_info=None,
        remapping=[],
    )
    # Control strings (state codes, sort names, colors) must not be rewritten
    # merely because they happen to equal a user/queue name.
    original = copy.deepcopy(config)
    # Resolve regexes against the actual names, rather than exposing their patterns.
    for key, kind in (("user_color_mappings", "user"), ("queue_color_mappings", "queue")):
        config[key] = [
            {"^%s$" % re.escape(alias): color}
            for rule in cast(List[Dict[str, str]], original.get(key) or [])
            for pattern, color in rule.items()
            for name, alias in mappings[kind].items()
            if re.search(pattern, name)
        ]
    for key in ("filtering", "highlight"):
        rules: List[Dict[str, List[str]]] = []
        for rule in cast(List[Dict[str, List[str]]], original.get(key) or []):
            translated: Dict[str, List[str]] = {}
            for action, patterns in rule.items():
                rule_kind: Optional[str] = "node" if "name_patterns" in action else "user" if "user_pat" in action else "queue" if "queue" in action else None
                if rule_kind:
                    matches = [alias for name, alias in mappings[rule_kind].items() if any(re.search(pattern, name) for pattern in patterns)]
                    translated[action] = matches if "queue" in action else ["^%s$" % re.escape(alias) for alias in matches]
                else:
                    translated[action] = patterns
            rules.append(translated)
        config[key] = rules
    return config, list(omitted)


def add_json(archive: tarfile.TarFile, name: str, value: object) -> None:
    """Add value to the archive as a private (0600) JSON member called name."""
    data = (json.dumps(value, indent=2) + "\n").encode("utf-8")
    member = tarfile.TarInfo(name)
    member.size = len(data)
    member.mode = 0o600
    archive.addfile(member, io.BytesIO(data))


def save_snapshot(
    archive: tarfile.TarFile,
    state: "ClusterState",
    config: "Config",
    options: "Options",
    scheduler: str,
    version: str,
    omitted: List[str],
) -> None:
    """Write the cluster state, options and environment as the archive's replayable snapshot, for older releases too: without cluster_name."""
    add_json(
        archive,
        SNAPSHOT_NAME,
        {
            "format_version": 1,
            "captured_at_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "python_version": platform.python_version(),
            "qtop_version": version,
            "scheduler": scheduler,
            "state": {key: value for key, value in state.items() if key != "cluster_name"},
            "config": config,
            "options": {key: getattr(options, key) if key == "COLOR" else bool(getattr(options, key)) for key in DISPLAY_OPTIONS if hasattr(options, key)},
            "omitted_config": omitted,
            "reproduce": "qtop --load-sample ARCHIVE.tar",
            "scope": "Parsed state and presentation; raw scheduler parsing is not replayed.",
        },
    )
    # Original logs can contain arbitrary malformed input or old session data.
    add_json(archive, "capture-log.json", {"status": "snapshot collected", "raw_log_omitted": True})


def _read_state(state: object, best_effort: bool, dropped: "Optional[List[str]]") -> "ClusterState":
    """Validate a saved state tolerantly (it may come from a newer qtop), or salvage what is readable."""
    if not best_effort:
        return validate_cluster_state(state, tolerant=True)
    readable, lost = salvage_cluster_state(state)
    if dropped is not None:
        dropped.extend(lost)
    return readable


def _read_snapshot_member(path: str) -> object:
    """Return the decoded JSON of the archive's one snapshot member, checking member count, type and size."""
    payload = missing = object()
    with safety.snapshot_archive(path) as archive:
        for index, member in enumerate(archive):
            if index >= safety.MAX_ARCHIVE_MEMBERS:
                raise safety.ResourceLimitError("snapshot archive exceeds member limit")
            if member.name != SNAPSHOT_NAME:
                continue
            if payload is not missing:
                raise ValueError("duplicate snapshot member")
            if not member.isfile() or member.size > 64 * 1024 * 1024:
                raise ValueError("snapshot must be a regular file smaller than 64 MiB")
            stream = archive.extractfile(member)
            if stream is None:
                raise ValueError("snapshot data is missing")
            with stream:
                payload = safety.load_json(stream, limit=64 * 1024 * 1024)
    if payload is missing:
        raise KeyError("snapshot data is missing")
    return payload


def load_snapshot(path: str, best_effort: bool = False, dropped: "Optional[List[str]]" = None) -> "SampleSnapshot":
    """Read and validate the snapshot from a support archive, within the archive member limit.

    The state is read tolerantly (it may come from a newer qtop). best_effort also keeps whatever
    records are valid on their own and appends what it drops to dropped (salvage_cluster_state).
    """
    payload = _read_snapshot_member(path)
    if not isinstance(payload, dict):
        raise TypeError("snapshot must be an object")
    snapshot = cast("Config", payload)
    if type(snapshot.get("format_version")) is not int or snapshot["format_version"] != 1:
        raise ValueError("unsupported snapshot format version")
    if not isinstance(snapshot.get("scheduler"), str):
        raise TypeError("snapshot scheduler must be a string")
    snapshot["state"] = _read_state(snapshot["state"], best_effort, dropped)
    if not isinstance(snapshot["config"], dict) or not isinstance(snapshot["options"], dict):
        raise ValueError("invalid snapshot configuration/options")
    for name, value in cast(Dict[str, object], snapshot["options"]).items():
        if name == "COLOR":
            if value not in ("ON", "OFF", "AUTO"):
                raise ValueError("snapshot COLOR must be ON, OFF or AUTO")
        elif name in DISPLAY_OPTIONS:
            if value is not None and not isinstance(value, bool):
                raise TypeError("snapshot option %s must be boolean" % name)
            snapshot["options"][name] = bool(value)
    config = cast("Config", snapshot["config"])
    config.pop("experimental_web_host", None)
    config.pop("experimental_web_port", None)
    config.pop("experimental_web_public", None)
    config["extract_info"] = None
    snapshot["options"]["GET_GECOS"] = False
    snapshot["options"]["SHOW_GROUPS"] = False
    return cast("SampleSnapshot", snapshot)
