## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""OAR backend: parses oarnodes and oarstat output."""

import logging
import os
import re
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Set, Tuple

from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_api import FileEmptyError, GenericBatchSystem, SchedulerInputError, check_empty_file, open_input
from qtop_py.schedulers.details import details, pick
from qtop_py.schedulers.extensions import ExtensionSpec
from qtop_py.schedulers.tabular import TabularStatExtractor

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_api import TraceMasker
    from qtop_py.core_state_types import Config, JobsInfo, Node, Options, QueuesInfo

logger = logging.getLogger(__name__)

DEFAULT_NODE_STATE_MAPPING: "Final" = {"Alive": "-", "Dead": "d", "Suspected": "s", "Mixed": "%", "Unknown": "?"}
MAINTENANCE: "Final" = frozenset(("maintenance: on", "maintenance: 'on'", 'maintenance: "on"'))  # how oarnodes -Y may print it


def _resource_id(value: Any) -> int:
    """Return an oarnodes resource ID as an integer, or raise SchedulerInputError naming it."""
    try:
        return int(value)
    except (TypeError, ValueError):
        raise SchedulerInputError("Invalid OAR resource ID %r" % (value,)) from None


class OarStatExtractor(TabularStatExtractor):
    """Parse oarstat and oarnodes output."""

    def __init__(self, config: "Config", options: "Options") -> None:
        super().__init__(config, options)
        self.user_q_search = (
            r"^(?P<job_id>[0-9]+)\s+"
            r"(?:(?P<name>\S+(?:\s+\S+)*?)\s+)?"  # words, not ".*?": a long run of spaces took cubic time
            r"(?P<user>[0-9A-Za-z_.-]+)\s+"
            r"(?P<submitted>\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2})\s+"
            r"(?P<job_state>[A-Za-z])\s+"
            r"(?P<queue>\S+)"
        )

    def extract_qstat(self, orig_file: str) -> List[Any]:
        """Parse oarstat output into job records; an empty file yields none."""
        all_values: List[Any] = list()
        try:
            check_empty_file(orig_file)
        except FileEmptyError:
            logger.info("File %s is empty: no jobs, an idle cluster.", orig_file)
            return all_values
        with open_input(orig_file, "r", encoding="utf-8", errors="replace", options=self.options) as fin:
            logger.debug("File state before OarStatExtractor.extract_qstat: %(fin)s", {"fin": fin})
            _ = fin.readline()  # header
            fin.readline()  # dashes
            re_match_positions = ("job_id", "user", "job_state", "queue")
            pattern = self.user_q_search
            for line in fin:
                if not line.strip():
                    continue
                try:
                    qstat_values = self._process_qstat_line(pattern, line, re_match_positions)
                except AttributeError as error:
                    raise SchedulerInputError("Cannot parse OAR job row: %s" % line.strip()) from error
                all_values.append(qstat_values)

        return all_values


# OAR's extension fields (oar_*) in a cluster state; metadata collects them through OARBatchSystem.extensions.
OAR_EXTENSION: "Final" = ExtensionSpec(
    "OAR",
    diagnostics=("oar_diagnostics", ("missing_resources", "extra_resources", "unlisted_jobs", "shared_resources")),
    node_job_fields=("oar_job_ids",),
)


class OARBatchSystem(GenericBatchSystem):
    """OAR backend."""

    signature_command = "oarnodes"
    default_commands = {
        "oarnodes_s_file": "%(savepath)s/oarnodes_s_Y%(pid)s.txt, oarnodes -s -Y",
        "oarnodes_y_file": "%(savepath)s/oarnodes_Y%(pid)s.txt, oarnodes -Y",
        "oarstat_file": "%(savepath)s/oarstat%(pid)s.txt, oarstat",
    }
    # OAR's own names: W Waiting/toAckReservation, L toLaunch/Launching, H Hold, R Running,
    # T Terminated, E Error/toError, F Finishing, S Suspended/Resuming.
    state_abbreviations = {
        "E": "Error",
        "F": "Finishing",
        "S": "cancelled_of_user",
        "H": "Hold",
        "L": "waiting_of_user",
        "W": "queued_of_user",
        "R": "running_of_user",
        "T": "exiting_of_user",
    }

    extensions = OAR_EXTENSION
    node_job_fields = OAR_EXTENSION.node_job_fields

    @staticmethod
    def display_messages(section: str, snapshot: object, nodes: "List[Node]", config: "Config") -> List[str]:
        """Report OAR allocation notes (missing resources, unknown jobs, shared slots) under the snapshot."""
        notes = getattr(snapshot, "_diagnostics", {}).get("oar_diagnostics", {})
        if section == "snapshot" and any(notes.values()):
            return [
                "WARNING: OAR allocation notes: %s resources lack details; %s resources absent from node states; "
                "%s job IDs absent from oarstat; %s shared resource slots (? marks unknown ownership)."
                % tuple(notes.get(key, 0) for key in ("missing_resources", "extra_resources", "unlisted_jobs", "shared_resources"))
            ]
        return []

    def _mask_oarstat_row(self, index: int, line: str, mask: "TraceMasker") -> str:
        """Return one masked oarstat line: a fixed two-line header, blank lines as they are, job rows masked."""
        if index < 2:
            return "Job id Name User Submission Date S Queue" if index == 0 else "---"
        match = re.fullmatch(self.oar_stat_maker.user_q_search + r"\s*", line)
        if not match:
            if not line.strip():
                return line
            raise SchedulerInputError("unsupported job row")
        return "%s %s %s 0000-00-00 00:00:00 %s %s" % (
            mask(match["job_id"], "job"),
            mask(match["name"] or "job"),
            mask(match["user"], "user"),
            mask.public(match["job_state"], "[RWHLFTES]"),
            mask(match["queue"], "queue"),
        )

    @staticmethod
    def _mask_passive_row(line: str) -> Optional[str]:
        """Return a blank, separator or comment row as it may be shown, or None for a row with content."""
        if not line.strip() or line.strip() in ("---", "..."):
            return line
        return "# redacted" if line.lstrip().startswith("#") else None

    def _mask_oarnodes_s_row(self, line: str, mask: "TraceMasker") -> str:
        indent = line[: len(line) - len(line.lstrip())]
        name, separator, value = line[len(indent) :].partition(":")
        if not separator or not name or len(value.split()) > 1:
            raise SchedulerInputError("unsupported node row")
        if not indent:
            return mask(name, "node") + ":"
        return indent + mask.public(name, r"[0-9]+") + ": " + mask.public(value.strip(), "Alive|Dead|Suspected|Mixed|Unknown")

    def _mask_oarnodes_y_row(self, line: str, mask: "TraceMasker", jobs_list: bool) -> Tuple[str, bool]:
        """Return a masked oarnodes -Y row and whether job IDs may follow, one per row; jobs_list says whether they may here."""
        if re.fullmatch(r"[0-9]+:\s*", line):
            return line, False
        indent = line[: len(line) - len(line.lstrip())]
        if line.strip().startswith("jobs:"):
            value = line.strip().split(":", 1)[1].strip()
            # The IDs alone: value may end in a comment, which may hold names.
            return indent + "jobs: " + ", ".join(mask(job, "job") for job in self._parse_job_ids(value)), not value
        if jobs_list and re.fullmatch(r"\s+- [0-9]+\s*", line):
            return re.sub(r"[0-9]+", lambda match: mask(match.group(), "job"), line), True
        # Non-job resource attributes are not consumed by qtop.
        if ":" not in line:
            raise SchedulerInputError("unsupported resource row")
        name, value = line.strip().split(":", 1)
        return indent + mask(name, "field") + ": " + mask(value.strip()), False

    def mask_source_trace(self, key: str, text: str, mask: "TraceMasker") -> Tuple[str, str]:
        """Return the masked name and text of an oarstat or oarnodes trace."""
        names = {"oarstat_file": "oarstat.txt", "oarnodes_s_file": "oarnodes_s_Y.txt", "oarnodes_y_file": "oarnodes_Y.txt"}
        if key not in names:
            raise SchedulerInputError("unsupported trace")
        rows = []
        jobs_list = False
        for index, line in enumerate(text.splitlines()):
            if key == "oarstat_file":
                rows.append(self._mask_oarstat_row(index, line, mask))
                continue
            row = self._mask_passive_row(line)
            if row is None:
                if key == "oarnodes_s_file":
                    row = self._mask_oarnodes_s_row(line, mask)
                else:
                    row, jobs_list = self._mask_oarnodes_y_row(line, mask, jobs_list)
            rows.append(row)
        return names[key], "\n".join(rows) + "\n"

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, oar."""
        return "oar"

    def __init__(self, scheduler_output_filenames: Dict[str, str], config: "Config", options: "Options") -> None:
        # "" (falsy, like the former None) when a trace is not configured; reading it then fails as an OSError.
        self.oarnodes_s_file = scheduler_output_filenames.get("oarnodes_s_file", "")
        self.oarnodes_y_file = scheduler_output_filenames.get("oarnodes_y_file", "")
        self.oarstat_file = scheduler_output_filenames.get("oarstat_file", "")

        self.config = config
        self.options = options
        self.oar_stat_maker = OarStatExtractor(self.config, self.options)

    def get_worker_nodes(self, job_ids: List[str], job_queues: List[str], options: "Options") -> "List[Node]":
        """Return the nodes with their resource states and jobs from oarnodes."""
        nodes_resids = self._read_oarnodes_s_yaml(self.oarnodes_s_file)
        resids_jobs = self._read_oarnodes_y_textyaml(self.oarnodes_y_file)

        known_jobs = set(job_ids)
        listed_resources = {_resource_id(resid) for resources in nodes_resids.values() for resid, _ in resources}
        unlisted_jobs = {job for jobs in resids_jobs.values() for job in jobs} - known_jobs
        self.diagnostics = {
            "missing_resources": len(listed_resources - set(resids_jobs)),
            "extra_resources": len(set(resids_jobs) - listed_resources),
            "unlisted_jobs": len(unlisted_jobs),
            "shared_resources": sum(len(jobs) > 1 for jobs in resids_jobs.values()),
        }
        self.diagnostics = {key: count for key, count in self.diagnostics.items() if count}

        nodes_jobs: Dict[str, Any] = {}
        for node in nodes_resids:
            resids_state_lot = nodes_resids[node]
            for resid, state in resids_state_lot:
                nodes_jobs.setdefault(node, []).append((resids_jobs.get(_resource_id(resid), ["?"]), state))

        worker_nodes = list()
        node_state_mapping = dict(DEFAULT_NODE_STATE_MAPPING)
        node_state_mapping.update(self.config.get("oar_node_state_mappings", {}))
        for node in nodes_jobs:
            d: Dict[str, Any] = OrderedDict()
            d["domainname"] = node
            nr_of_jobs = len(nodes_jobs[node])
            d["np"] = nr_of_jobs
            d["core_job_map"] = {idx: next((job for job in jobs if job in known_jobs), jobs[0]) for idx, (jobs, _) in enumerate(nodes_jobs[node]) if jobs}
            d["oar_job_ids"] = list(OrderedDict.fromkeys(job for jobs, _ in nodes_jobs[node] for job in jobs if job != "?"))
            d["state"] = self._calculate_oar_state(nodes_jobs[node], node_state_mapping)
            if any(_resource_id(resid) in self._in_maintenance for resid, _ in nodes_resids[node]):
                d.update(details("maintenance"))
            worker_nodes.append(d)

        logger.info("worker_nodes contains %s entries", len(worker_nodes))
        return self.ensure_worker_nodes_have_qnames(worker_nodes, job_ids, job_queues)

    def get_jobs_info(self) -> "JobsInfo":
        """Return job IDs, users, states and queues from oarstat."""
        qstats = self._get_jobs()
        self.job_details = {str(qstat["JobId"]): pick(qstat) for qstat in qstats}
        records = [(str(qstat["JobId"]), qstat["UnixAccount"], qstat["S"], qstat["Queue"]) for qstat in qstats]
        job_ids, usernames, job_states, queue_names = map(list, zip(*records)) if records else ([], [], [], [])

        logger.debug(
            "job_ids, usernames, job_states, queue_names lengths: %(job_ids)s, %(usernames)s, %(job_states)s, %(queue_names)s",
            {"job_ids": len(job_ids), "usernames": len(usernames), "job_states": len(job_states), "queue_names": len(queue_names)},
        )
        return job_ids, usernames, job_states, queue_names

    def get_queues_info(self) -> "QueuesInfo":
        """Derive job counts from oarstat; resource slots are not job counts."""
        queues: Dict[str, Any] = OrderedDict()
        for job in self._get_jobs():
            queue = queues.setdefault(job["Queue"], {"queue_name": job["Queue"], "run": 0, "queued": 0, "lm": "--", "state": "?"})
            queue["run"] += job["S"] == "R"
            queue["queued"] += job["S"] == "W"
        return sum(queue["run"] for queue in queues.values()), sum(queue["queued"] for queue in queues.values()), list(queues.values())

    def _get_jobs(self) -> Any:
        if not hasattr(self, "_jobs"):
            self._jobs = self.oar_stat_maker.extract_qstat(self.oarstat_file)
        return self._jobs

    def _read_oarnodes_s_yaml(self, fn_s: str) -> Dict[str, Any]:
        if not os.path.isfile(fn_s):
            raise FileNotFoundError("OAR node input is not a regular file: %s" % fn_s)
        logger.debug("File %s exists: %s", fn_s, os.path.isfile(fn_s))
        if os.stat(fn_s).st_size == 0:
            raise SchedulerInputError("OAR node input is empty: %s" % fn_s)
        data = yaml_parser.safe_load(fn_s, DEF_INDENT=4, options=self.options)
        return {node: resid_state.items() for node, resid_state in data.items()}

    def _read_oarnodes_y_textyaml(self, fn: str) -> Dict[int, Any]:
        """Stream relevant YAML fields; blanks do not terminate resource records."""
        resources: Dict[int, Any] = {}
        self._in_maintenance: Set[int] = set()
        resid = None
        jobs_list = False
        with open_input(fn, encoding="utf-8", errors="replace", options=self.options) as stream:
            for line in stream:
                text = line.strip()
                if not text or text.startswith("#") or text in ("---", "..."):
                    continue
                header = re.fullmatch(r"([0-9]+):", line.rstrip())
                if header:
                    resid = int(header.group(1))
                    if resid in resources:
                        raise SchedulerInputError("Duplicate OAR resource ID %s" % resid)
                    resources[resid] = []
                    jobs_list = False
                elif resid is not None and text.startswith("jobs:"):
                    value = text.split(":", 1)[1].strip()
                    resources[resid] = self._parse_job_ids(value)
                    jobs_list = not value
                elif resid is not None and text in MAINTENANCE:
                    self._in_maintenance.add(resid)
                    jobs_list = False
                elif resid is not None and jobs_list and text.startswith("- "):
                    resources[resid].extend(self._parse_job_ids(text[2:]))
                else:
                    jobs_list = False
        return resources

    @staticmethod
    def _parse_job_ids(value: Any) -> List[str]:
        value = yaml_parser.literal_or_original(value)
        if value is None or value in ("", "~", "null"):
            return []
        tokens = value if isinstance(value, (list, tuple)) else str(value).split(",")
        jobs = [str(token).strip() for token in tokens]
        if any(not re.fullmatch(r"[0-9]+", job) for job in jobs):
            raise SchedulerInputError("Invalid OAR resource job IDs")
        return list(OrderedDict.fromkeys(jobs))

    @staticmethod
    def _calculate_oar_state(jobid_state_lot: Any, node_state_mapping: Mapping[str, str]) -> str:
        """Return alive, dead or suspected if all of a node's resources agree, otherwise mixed."""
        states = {job_state_tpl[1] for job_state_tpl in jobid_state_lot}
        if not states:
            return node_state_mapping["Unknown"]
        state = states.pop() if len(states) == 1 else "Mixed"
        return node_state_mapping.get(state, node_state_mapping["Unknown"])
