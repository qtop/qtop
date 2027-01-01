## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""LSF backend: parses bhosts -w, bqueues -w and delimited bjobs -o output."""

import logging
import re
import time
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Tuple

from qtop_py.core_api import GenericBatchSystem, SchedulerInputError, open_input
from qtop_py.schedulers.details import details, job_name, now, pick, utc_seconds
from qtop_py.schedulers.resources import mark_estimated_placement

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_api import TraceMasker
    from qtop_py.core_state_types import Config, JobsInfo, Node, Options, QueuesInfo

logger = logging.getLogger(__name__)

## bhosts STATUS to qtop node symbols: '-' usable, 'j' full, 'b' busy, 'o' closed by an
## administrator or policy (counted off), 'd' down or unreachable, '?' anything else.
HOST_STATES: "Final" = {
    "ok": "-",
    "closed_full": "j",
    "closed_excl": "j",
    "closed_cu_excl": "j",
    "closed_busy": "b",
    "closed_adm": "o",
    "closed_lock": "o",
    "closed_wind": "o",
    "closed_ego": "o",
    "closed_rc": "o",
    "closed_lim": "d",
    "unavail": "d",
    "unreach": "d",
    "unlicensed": "d",
}
BJOBS_COLUMNS: "Final" = ("JOBID", "STAT", "USER", "QUEUE", "EXEC_HOST")
NO_JOBS: "Final" = ("No unfinished job found", "No job found")
EXEC_SLOT = re.compile(r"(?:([0-9]+)\*)?([^\s:*]+)")
JOB_COLUMN_KINDS: "Final" = {"JOBID": "job", "USER": "user", "QUEUE": "queue"}
## The columns whose names a masked trace may show; any other is masked, as it may be no header at all.
TRACE_COLUMNS: "Final" = frozenset(
    ("JOBINDEX", "SUBMIT_TIME", "PEND_REASON", "JOB_NAME")
    + BJOBS_COLUMNS
    + ("HOST_NAME", "STATUS", "JL/U", "MAX", "NJOBS", "RUN", "SSUSP", "USUSP", "RSV")  # bhosts -w
    + ("QUEUE_NAME", "PRIO", "JL/P", "JL/H", "PEND", "SUSP")  # bqueues -w, besides those above
)
TRACE_NAMES: "Final" = {"bhosts_file": "bhosts.txt", "bqueues_file": "bqueues.txt", "bjobs_file": "bjobs.txt"}


def submit_seconds(text: str) -> Optional[int]:
    """Return a SUBMIT_TIME such as "Nov 23 01:02" as UTC seconds; bjobs leaves the year out, so it is the latest one before the traces were saved."""
    saved = now()
    if not re.match(r"[A-Z][a-z]{2} ", text.strip()):
        return None
    for year in range(time.gmtime(saved + 86400).tm_year, 0, -1)[:5]:  # Feb 29 needs a leap year
        seconds = utc_seconds("%s %d" % (text.strip(), year), "%b %d %H:%M %Y", "%b %d %H:%M:%S %Y")
        if seconds and seconds <= saved + 86400:
            return seconds
    return None


def parse_exec_host(value: str) -> "OrderedDict[str, int]":
    """Return slots per host from an EXEC_HOST value: '4*hostA:2*hostB' and 'hostA:hostA' both count."""
    slots: "OrderedDict[str, int]" = OrderedDict()
    value = value.strip()
    if value in ("", "-"):
        return slots
    for token in value.split(":"):
        match = EXEC_SLOT.fullmatch(token)
        if not match:
            raise SchedulerInputError("Cannot parse LSF EXEC_HOST: %s" % value)
        slots[match.group(2)] = slots.get(match.group(2), 0) + int(match.group(1) or 1)
    return slots


class LSFBatchSystem(GenericBatchSystem):
    """LSF backend."""

    signature_command = "bhosts"
    experimental = True
    default_commands = {
        # Hosts and queues as wide whitespace tables; jobs with a named, '|'-delimited header.
        "bhosts_file": "%(savepath)s/bhosts%(pid)s.txt, bhosts -w",
        "bqueues_file": "%(savepath)s/bqueues%(pid)s.txt, bqueues -w",
        "bjobs_file": "%(savepath)s/bjobs%(pid)s.txt, bjobs -u all -o \"jobid jobindex stat user queue exec_host submit_time delimiter='|'\"",
    }
    state_abbreviations = {
        "RUN": "running_of_user",
        "PEND": "queued_of_user",
        "PSUSP": "hold_of_user",
        "USUSP": "suspended_of_user",
        "SSUSP": "suspended_of_user",
        "PROV": "configuring_of_user",
        "WAIT": "waiting_of_user",
        "DONE": "finished_of_user",
        "EXIT": "failed_of_user",
        "ZOMBI": "exiting_of_user",
        "UNKWN": "unknown_of_user",
    }

    blocked_queue_note = " (queue Closed or Inact)"

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, lsf."""
        return "lsf"

    @staticmethod
    def queue_is_blocked(state: object) -> bool:
        """Return True for a Closed or inactive queue (bqueues STATUS Closed:* or *:Inact)."""
        status = str(state).lower()
        return status.startswith("closed") or status.endswith(":inact")

    def __init__(self, scheduler_output_filenames: Dict[str, str], config: "Config", options: "Options") -> None:
        self.bhosts_file = scheduler_output_filenames.get("bhosts_file", "")
        self.bqueues_file = scheduler_output_filenames.get("bqueues_file", "")
        self.bjobs_file = scheduler_output_filenames.get("bjobs_file", "")
        self.config = config
        self.options = options

    def get_jobs_info(self) -> "JobsInfo":
        """Return job IDs (array elements as id[index]), users, LSF states and queues from bjobs."""
        jobs = self._jobs()
        self.job_details = {job["id"]: pick(job) for job in jobs}
        return [job["id"] for job in jobs], [job["user"] for job in jobs], [job["state"] for job in jobs], [job["queue"] for job in jobs]

    def get_queues_info(self) -> "QueuesInfo":
        """Return per-queue running and pending job counts from bjobs, with status and MAX from bqueues.

        bqueues NJOBS/PEND/RUN count job slots, not jobs, so they are not used as job counts.
        """
        queues: Dict[str, Any] = OrderedDict()
        for row in self._table(self.bqueues_file, "QUEUE_NAME"):
            limit, name = row.get("MAX", "-"), row["QUEUE_NAME"]
            queues[name] = {"queue_name": name, "run": 0, "queued": 0, "lm": limit if limit != "-" else "--", "state": row["STATUS"]}
        for job in self._jobs():
            queue = queues.setdefault(job["queue"], {"queue_name": job["queue"], "run": 0, "queued": 0, "lm": "--", "state": "?"})
            queue["run"] += job["state"] == "RUN"
            queue["queued"] += job["state"] == "PEND"
        return sum(queue["run"] for queue in queues.values()), sum(queue["queued"] for queue in queues.values()), list(queues.values())

    def get_worker_nodes(self, job_ids: List[str], job_queues: List[str], options: "Options") -> "List[Node]":
        """Return hosts from bhosts, filling each one's slots with the jobs bjobs places there, in bjobs order."""
        nodes: Dict[str, Dict[str, Any]] = OrderedDict()
        for row in self._table(self.bhosts_file, "HOST_NAME"):
            maximum, name = row.get("MAX", "-"), row["HOST_NAME"]
            node: Dict[str, Any] = OrderedDict()
            node["domainname"] = name
            node["np"] = int(maximum) if maximum.isdigit() else 0
            node["core_job_map"] = {}
            node["state"] = HOST_STATES.get(row["STATUS"].lower(), "?")
            nodes[name] = node
        for job in self._jobs():
            for host, count in job["slots"].items():
                node = nodes.setdefault(host, OrderedDict([("domainname", host), ("np", 0), ("core_job_map", {}), ("state", "?")]))
                first = len(node["core_job_map"])
                node["core_job_map"].update((first + slot, job["id"]) for slot in range(count))
        for node in nodes.values():
            node["np"] = max(node["np"], len(node["core_job_map"]))  # MAX '-' or an oversubscribed host
        mark_estimated_placement(list(nodes.values()))  # bjobs names hosts and slot counts, not CPU IDs
        logger.info("worker_nodes contains %s entries", len(nodes))
        return self.ensure_worker_nodes_have_qnames(list(nodes.values()), job_ids, job_queues)

    @staticmethod
    def _mask_job_field(column: str, value: str, mask: "TraceMasker") -> str:
        if column == "JOBINDEX":
            return mask.public(value, "[0-9]+")
        if column == "STAT":
            return mask.public(value, "[A-Z]+")
        if column == "EXEC_HOST":
            return ":".join("%s*%s" % (count, mask(host, "node")) for host, count in parse_exec_host(value).items()) or "-"
        return mask(value, JOB_COLUMN_KINDS.get(column, "text"))

    @staticmethod
    def _mask_table_row(key: str, fields: List[str], mask: "TraceMasker") -> str:
        """Return a masked bhosts or bqueues row: its name masked, its status and counts checked."""
        status, kind, states = (1, "node", r"ok|closed_\w+|unavail|unreach|unlicensed") if key == "bhosts_file" else (2, "queue", r"(?:Open|Closed):(?:Active|Inact)")
        rest = [mask.public(field, states if index == status else r"[0-9]+|-") for index, field in enumerate(fields[1:], 1)]
        return " ".join([mask(fields[0], kind)] + rest)

    def mask_source_trace(self, key: str, text: str, mask: "TraceMasker") -> Tuple[str, str]:
        """Return the masked name and text of a bhosts, bqueues or bjobs trace; text it does not know is masked."""
        if key not in TRACE_NAMES:
            raise SchedulerInputError("unsupported trace")
        separator = "|" if key == "bjobs_file" else None  # None: any run of spaces
        header: List[str] = []
        rows = []
        for line in text.splitlines():
            no_jobs = next((message for message in NO_JOBS if line.strip().startswith(message)), None)
            if no_jobs or not line.strip():
                rows.append(no_jobs or "")  # the message alone: names may follow it
                continue
            fields = line.strip().split(separator, len(header) - 1 if separator and header else -1)
            if not header:
                header = fields
                rows.append((separator or " ").join(name if name in TRACE_COLUMNS else mask(name, "field") for name in header))
                continue
            if len(fields) != len(header):
                raise SchedulerInputError("unsupported row")
            if key == "bjobs_file":
                rows.append("|".join(self._mask_job_field(column, field, mask) for column, field in zip(header, fields)))
            else:
                rows.append(self._mask_table_row(key, fields, mask))
        return TRACE_NAMES[key], "\n".join(rows) + "\n"

    def _jobs(self) -> List[Dict[str, Any]]:
        if not hasattr(self, "_parsed_jobs"):
            self._parsed_jobs = self._read_bjobs(self.bjobs_file)
        return self._parsed_jobs

    def _read_bjobs(self, path: str) -> List[Dict[str, Any]]:
        """Parse bjobs -o "... delimiter='|'" output, whose header names the columns."""
        jobs: List[Dict[str, Any]] = []
        with open_input(path, "r", encoding="utf-8", errors="replace", options=self.options) as stream:
            lines = [line.rstrip("\n") for line in stream if line.strip()]
        if not lines or lines[0].strip().startswith(NO_JOBS):
            return jobs
        header = lines[0].strip().split("|")
        missing = [column for column in BJOBS_COLUMNS if column not in header]
        if missing:
            raise SchedulerInputError("bjobs output lacks columns %s; use the -o format in qtopconf.yaml" % ", ".join(missing))
        for line in lines[1:]:
            fields = line.strip().split("|", len(header) - 1)  # PEND_REASON or JOB_NAME, if asked for, comes last and is free text
            if len(fields) != len(header):
                raise SchedulerInputError("Cannot parse LSF job row: %s" % line.strip())
            row = dict(zip(header, fields))
            index = row.get("JOBINDEX", "0")
            if not re.fullmatch(r"[0-9]+", row["JOBID"]) or not re.fullmatch(r"[0-9]+", index):
                raise SchedulerInputError("Invalid LSF job ID: %s" % line.strip())
            slots = parse_exec_host(row["EXEC_HOST"])
            jobs.append(
                {
                    **job_name(row.get("JOB_NAME")),
                    **details(row.get("PEND_REASON"), submit_time=submit_seconds(row.get("SUBMIT_TIME", ""))),
                    "id": row["JOBID"] if index == "0" else "%s[%s]" % (row["JOBID"], index),
                    "user": row["USER"],
                    "state": row["STAT"],
                    "queue": row["QUEUE"],
                    "slots": OrderedDict((host, count) for host, count in slots.items()),
                }
            )
        return jobs

    def _table(self, path: str, first_column: str) -> List[Dict[str, str]]:
        """Parse a whitespace-aligned bhosts/bqueues table by its header names."""
        with open_input(path, "r", encoding="utf-8", errors="replace", options=self.options) as stream:
            lines = [line.split() for line in stream if line.strip()]
        if not lines or lines[0][0] != first_column:
            raise SchedulerInputError("LSF table %s does not start with a %s header" % (path, first_column))
        rows = []
        for fields in lines[1:]:
            if len(fields) != len(lines[0]):
                raise SchedulerInputError("Cannot parse LSF row in %s: %s" % (path, " ".join(fields)))
            rows.append(dict(zip(lines[0], fields)))
        return rows
