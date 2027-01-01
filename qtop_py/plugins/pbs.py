##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
## Copyright (c) 2026 Jacob Hatchett
##
## SPDX-License-Identifier: MIT
##
"""PBS/Torque and PBS Pro backend: parses pbsnodes, qstat and qstat -q output."""

try:
    import ujson as json
except ImportError:
    import json
import itertools
import logging
import re
from typing import TYPE_CHECKING, Any, Dict, Iterable, Iterator, List, Mapping, Optional, Sequence, TextIO, Tuple, Union, cast

from qtop_py.core_api import FileEmptyError, GenericBatchSystem, SchedulerInputError, check_empty_file, open_input, resolve_job_id
from qtop_py.core_safety import load_json
from qtop_py.schedulers.details import details, job_name, node_load, pick, utc_seconds
from qtop_py.schedulers.tabular import TabularStatExtractor

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_api import TraceMasker
    from qtop_py.core_state_types import Config, JobsInfo, Node, Options, QueuesInfo

logger = logging.getLogger(__name__)

# NQS request states mapped onto PBS single-letter job states.
NQS_REQUEST_STATES: "Final" = {
    "EXITING": "E",
    "HELD": "H",
    "QUEUED": "Q",
    "RUNNING": "R",
    "SUSPENDED": "S",
    "TRANSITING": "T",
    "WAITING": "W",
}


class PBSStatExtractor(TabularStatExtractor):
    """Parse qstat and qstat -q output, tabular or JSON."""

    def __init__(self, config: "Config", options: "Options") -> None:
        super().__init__(config, options)
        self.server = ""  # what qstat calls the PBS server, set while reading the queues
        self.user_q_search = (
            r"^(?P<host_name>(?P<job_id>[0-9\[\]-]+)\.(?P<domain>[\w.*-]+))\s+"
            r"(?:(?P<name>\S+(?:\s+\S+)*?)\s+)?"  # words, not ".+?": a long run of spaces took cubic time
            r"(?P<user>[A-Za-z0-9._*-]+)\s+"
            r"(?P<time>\d+:\d*(?::\d*)?\*?|0)\s+"
            r"(?P<state>[A-Za-z])\s+"
            r"(?P<queue_name>[\w.-]+)(?=\s|$)"
        )

        self.user_q_search_prior = (
            r"^\s{0,2}"
            r"(?P<job_id>\d+)\s+"
            r"(?:[0-9]\.[0-9]+)\s+"
            r"(?:[\w.-]+)\s+"
            r"(?P<user>[\w.-]+)\s+"
            r"(?P<state>[A-Za-z]+)\s+"
            r"(?:\d{2}/\d{2}/\d{2,4}|0)\s+"
            r"(?:\d+:\d+:\d*|0)\s+"
            r"(?:(?P<queue_name>[\w.-]+@[\w.-]+)\s+)?"  # blank for pending (qw) jobs
            r"(?:\d+)(?=\s|$)"
        )

        # Legacy NQS-style qstat: "<queue>;  type=BATCH; ..." headers precede their request rows.
        self.nqs_queue_header = r"^(?P<queue_name>[\w.-]+);\s+type=\w+;"
        self.nqs_request = r"^\d+:\s+(?P<name>\S+)\s+(?P<job_id>\d+)\s+(?P<user>[\w.-]+)\s+(?P<state>[A-Z]+)$"

    def extract_qstat(self, orig_file: str) -> List[Dict[str, Any]]:
        """Parse qstat output into job records of this form.

        [{"JobId": "1234", "name": "My Job", "Queue": "workq", "UnixAccount": "user1", "S": "Q"}]
        """
        try:
            check_empty_file(orig_file)
        except FileEmptyError:
            logger.info("File %s is empty: no jobs, an idle cluster.", orig_file)
            all_qstat_values = []
        else:
            try:
                with open_input(orig_file, encoding="utf-8", errors="replace", options=self.options) as f:
                    _ = load_json(f)
            except json.JSONDecodeError:
                with open_input(orig_file, encoding="utf-8", errors="replace", options=self.options) as f:
                    first = f.readline()
                    jobs = qstat_full_jobs(itertools.chain([first], f)) if first.startswith("Job Id:") else None
                if jobs is not None:
                    logger.info("Extracting qstat -f output")
                    all_qstat_values = self._job_records(jobs)
                else:
                    logger.info("Extracting qstat output using regex")
                    all_qstat_values = self._extract_qstat_regex(orig_file)
            else:
                logger.info("Extracting qstat output using json")
                all_qstat_values = self._extract_qstat_json(orig_file)

        return all_qstat_values

    def _extract_qstat_regex(self, qstat_file: str) -> List[Dict[str, Any]]:
        all_qstat_values = list()
        with open_input(qstat_file, "r", encoding="utf-8", errors="replace", options=self.options) as fin:
            re_match_positions = ("job_id", "user", "state", "queue_name")  # was: (1, 5, 7, 8), (1, 4, 5, 8)

            pattern = None
            nqs_queue = None
            for line in fin:
                if not line.strip():
                    continue

                if pattern in (None, self.nqs_request):
                    header = re.match(self.nqs_queue_header, line.strip())
                    if header:
                        pattern, nqs_queue = self.nqs_request, header.group("queue_name")
                        continue

                if pattern == self.nqs_request:
                    qstat_values = self._process_nqs_request_line(line, nqs_queue)
                    if qstat_values:
                        all_qstat_values.append(qstat_values)
                    continue

                for candidate in (self.user_q_search, self.user_q_search_prior) if pattern is None else (pattern,):
                    try:
                        qstat_values = self._process_qstat_line(candidate, line, re_match_positions)
                    except AttributeError:
                        continue
                    pattern = candidate
                    all_qstat_values.append(self._default_pending_queue(qstat_values))
                    break

        return all_qstat_values

    @staticmethod
    def _default_pending_queue(qstat_values: Dict[str, str]) -> Dict[str, str]:
        """SGE-style -prior output leaves the queue blank for pending jobs; label them as the SGE plugin does."""
        if not qstat_values["Queue"]:
            qstat_values["Queue"] = "Pending"
        return qstat_values

    def _process_nqs_request_line(self, line: str, queue_name: Optional[str]) -> Optional[Dict[str, Any]]:
        """Parse one NQS request row; summary ("1 run; 0 wait;") and column-header lines yield None."""
        m = re.match(self.nqs_request, line.strip())
        if m is None:
            if re.match(r"^\d+:", line.strip()):
                logger.warning("Line: %s not properly parsed as an NQS request. Skipping.", line.strip())
            return None
        state = NQS_REQUEST_STATES.get(m.group("state"))
        if state is None:
            logger.warning("Unknown NQS request state %s in line: %s. Skipping.", m.group("state"), line.strip())
            return None
        return {"JobId": m.group("job_id"), "UnixAccount": m.group("user"), "S": state, "Queue": queue_name}

    def _extract_qstat_json(self, qstat_file: str) -> List[Dict[str, Any]]:
        with open_input(qstat_file, "r", encoding="utf-8", errors="replace", options=self.options) as fin:
            data = load_json(fin)
        # PBS Pro leaves "Jobs" out when there are none; other JSON without it is an error.
        return self._job_records(data.get("Jobs", {}) if "pbs_version" in data else data["Jobs"])

    @staticmethod
    def _job_records(jobs: Mapping[str, Mapping[str, str]]) -> List[Dict[str, Any]]:
        """Turn {job id: {Job_Owner, Job_Name, job_state, queue}}, from JSON or qstat -f, into job records.

        With -t, PBS Pro lists an array (state B) and each of its tasks, finished ones (X) too: only tasks still to end count.
        """
        arrays = {_array_id(job_id) for job_id in jobs if not job_id.split(".")[0].endswith("[]")}
        return [
            dict(
                {"JobId": job_id.split(".")[0], "Queue": job["queue"], "UnixAccount": job["Job_Owner"].split("@")[0], "S": job["job_state"]},
                **job_name(job["Job_Name"]),
                # A running job's comment says when and where it started, not why it waits.
                **details(job.get("comment") if job["job_state"] in "HQSTW" else None, submit_time=utc_seconds(job.get("ctime"), "%a %b %d %H:%M:%S %Y")),
            )
            for job_id, job in jobs.items()
            if job["job_state"] != "X" and not (job["job_state"] == "B" and _array_id(job_id) in arrays)
        ]

    def extract_qstatq(self, orig_file: str) -> List[Dict[str, Any]]:
        """Parse qstat -q output into queue records of this form.

        [{"queue_name": "workq", "run": "63", "queued": "4", "lm": "", "state": "E"}]
        """
        try:
            check_empty_file(orig_file)
        except FileEmptyError:
            logger.error("File %s seems to be empty.", orig_file)
            all_qstatq_values = []
        else:
            try:
                with open_input(orig_file, encoding="utf-8", errors="replace", options=self.options) as f:
                    _ = load_json(f)
            except json.JSONDecodeError:
                logger.info("Extracting qstat_q output using regex")
                all_qstatq_values = self._extract_qstatq_regex(orig_file)
            else:
                logger.info("Extracting qstat_q output using json")
                all_qstatq_values = self._extract_qstatq_json(orig_file)

        return all_qstatq_values

    def _extract_qstatq_regex(self, qstatq_file: str) -> List[Dict[str, Any]]:
        queue_search = (
            r"^(?P<queue_name>[\w.-]+)\s+"
            r"(?:--|[0-9]+[mgtkp]b[a-z]*)\s+"
            r"(?:--|\d+:\d+(?::\d*)?:?)\s+"
            r"(?:--|\d+:(?:\d{2,}|\d+:\d+):?)\s+(?:--|\d+)\s+"
            r"(?P<run>\d+)\s+"
            r"(?P<queued>\d+)\s+"
            r"(?P<lm>--|\d+)\s+"
            r"(?P<state>[DE]\s+[RS])"
        )
        run_qd_search = r"^\s*(?P<tot_run>\d+)\s+(?P<tot_queued>\d+)"  # this picks up the last line contents

        all_qstatq_values = list()
        total_running_jobs: Union[int, str] = 0  # str once read from the totals line
        total_queued_jobs: Union[int, str] = 0
        with open_input(qstatq_file, "r", encoding="utf-8", errors="replace", options=self.options) as fin:
            fin.readline()
            self.server = fin.readline().partition("server:")[2].strip()
            fin.readline()
            fin.readline()  # .strip()  # the headers line should later define the keys in temp_dict, should they be different
            fin.readline()
            for line in fin:
                line = line.strip()
                m = re.search(queue_search, line)
                n = re.search(run_qd_search, line)
                if m is not None:
                    queue_name = m.group("queue_name")
                    run, queued, lm, state = m.group("run"), m.group("queued"), m.group("lm"), m.group("state")
                    all_qstatq_values.append({"queue_name": queue_name, "run": run, "queued": queued, "lm": lm, "state": state})
                elif n is not None:
                    total_running_jobs, total_queued_jobs = n.group("tot_run"), n.group("tot_queued")
            all_qstatq_values.append({"Total_running": total_running_jobs, "Total_queued": total_queued_jobs})

        return all_qstatq_values

    def _extract_qstatq_json(self, qstatq_file: str) -> List[Dict[str, Any]]:
        all_qstatq_values = list()
        with open_input(qstatq_file, "r", encoding="utf-8", errors="replace", options=self.options) as fin:
            data = load_json(fin)
            queues = data["Queue"]
            self.server = str(data.get("pbs_server") or "")
            for queue_name, queue in queues.items():
                qstatq_values = dict()
                qstatq_values["queue_name"] = queue_name
                try:
                    pairs = [token.split(":", 1) for token in queue["state_count"].split()]
                    counts = dict(pairs)
                    run, queued = counts["Running"], counts["Queued"]
                    if len(counts) != len(pairs) or not all(re.fullmatch(r"[0-9]+", count) for count in (run, queued)):
                        raise SchedulerInputError("invalid or duplicate job counts")
                except (KeyError, ValueError, TypeError, AttributeError) as error:
                    raise SchedulerInputError("Invalid PBS state_count for queue %s" % queue_name) from error
                qstatq_values["run"], qstatq_values["queued"] = run, queued
                qstatq_values["lm"] = str(queue.get("max_run", queue.get("max_running", "--")))
                qstatq_values["state"] = "E" if str(queue["enabled"]).lower() == "true" else "D"
                if "started" in queue:
                    qstatq_values["state"] += " R" if str(queue["started"]).lower() == "true" else " S"
                all_qstatq_values.append(qstatq_values)
            total_running_jobs = sum(int(item["run"]) for item in all_qstatq_values)
            total_queued_jobs = sum(int(item["queued"]) for item in all_qstatq_values)
            all_qstatq_values.append({"Total_running": total_running_jobs, "Total_queued": total_queued_jobs})
        return all_qstatq_values


def _array_id(job_id: str) -> str:
    """Return the array's number for an array or one of its tasks (6[].pbs, 6[1].pbs), else the job's ID, bracket-free."""
    return job_id.split(".")[0].split("[")[0]


QSTAT_FULL_FIELDS = ("Job_Name", "Job_Owner", "job_state", "queue")
QSTAT_DETAIL_FIELDS = ("ctime", "comment")  # optional


def qstat_full_jobs(lines: Iterable[str]) -> Dict[str, Dict[str, str]]:
    """Read qstat -f text into {job id: fields}, as PBS Pro's JSON has them; unlike Torque's table, user names are whole."""
    jobs: Dict[str, Dict[str, str]] = {}
    job: Dict[str, str] = {}
    name = ""
    for line in lines:
        if line.startswith("Job Id:"):
            job = jobs.setdefault(line.split(":", 1)[1].strip(), {})
        elif line.startswith("\t"):  # a tab continues the previous value
            if name == "comment":
                job[name] += line.strip("\t\n")
        elif " = " in line:
            name, value = line.strip().split(" = ", 1)
            if name in QSTAT_FULL_FIELDS + QSTAT_DETAIL_FIELDS:
                job[name] = value
    if any(not set(QSTAT_FULL_FIELDS) <= set(fields) for fields in jobs.values()):
        raise SchedulerInputError("qstat -f job without %s" % ", ".join(QSTAT_FULL_FIELDS))
    return jobs


class PBSBatchSystem(GenericBatchSystem):
    """PBS/Torque and PBS Pro backend."""

    signature_command = "pbsnodes"
    default_commands = {
        "pbsnodes_file": "%(savepath)s/pbsnodes_a%(pid)s.txt, pbsnodes -a",
        "qstatq_file": "%(savepath)s/qstat_q%(pid)s.txt, qstat -Q -f -F json",
        "qstat_file": "%(savepath)s/qstat%(pid)s.txt, qstat -t -f -F json",
    }
    # Torque's qstat has no -F; its -f text has whole user names (its table cuts them at 15 characters),
    # -t lists each array task, and the oldest versions lack -t.
    fallback_commands = {"qstat -Q -f -F json": "qstat -q", "qstat -t -f -F json": "qstat -f -t", "qstat -f -t": "qstat -f"}
    state_abbreviations = {
        "Q": "queued_of_user",
        "R": "running_of_user",
        "C": "cancelled_of_user",
        "E": "exiting_of_user",
        "W": "waiting_of_user",
        "H": "held_of_user",
        "B": "begun_of_user",
        "F": "finished_of_user",
        "M": "moved_of_user",
        "S": "suspended_of_user",
        "T": "transiting_of_user",
        "U": "suspended_useractive_of_user",
        "X": "expired_of_user",
    }

    classic_report_name = "PBS"
    classic_job_count_source = "reported by qstat - q"
    classic_account_note = "  ('all' also includes those in C and W states, as reported by qstat)"

    @staticmethod
    def _mask_json_trace(key: str, text: str, mask: "TraceMasker") -> Tuple[str, str]:
        """Mask JSON job or queue traces, keeping only known fields."""
        data = json.loads(text)
        container = "Jobs" if key == "qstat_file" else "Queue"
        records = {}
        labels = {"Job_Owner", "Job_Name", "job_state", "queue", "state_count", "enabled", "started", "max_run", "max_running"}
        for name, record in data.get(container, {}).items():
            result = mask.structured(record, labels)
            if container == "Jobs":
                result["Job_Owner"] = mask(record["Job_Owner"].split("@")[0], "user") + "@" + mask(record["Job_Owner"].split("@")[-1], "node")
                result["queue"] = mask(record["queue"], "queue")
                result["job_state"] = mask.public(record["job_state"], "[A-Z]")
                name = mask(name.split(".")[0], "job") + ".server"
            else:
                for field in ("state_count", "enabled", "started", "max_run", "max_running"):
                    if field in record:
                        value = record[field]
                        if isinstance(value, str):
                            value = mask.public(value, r"(?:(?:Transit|Queued|Held|Waiting|Running|Exiting|Begun):[0-9]+(?![0-9])\s*|[0-9]+(?![0-9])|[Tt]rue|[Ff]alse|--)+")
                        elif not isinstance(value, (bool, int, float)):
                            raise SchedulerInputError("unsupported queue scalar")
                        result[field] = value
                name = mask(name, "queue")
            records[name] = result
        return ("qstat.txt" if container == "Jobs" else "qstat_q.txt"), json.dumps({container: records}, indent=2) + "\n"

    @staticmethod
    def _mask_pbsnodes_attribute(line: str, mask: "TraceMasker") -> str:
        """Return one masked "name = value" pbsnodes line: counts, states and job lists checked, other fields masked."""
        name, value = [item.strip() for item in line.split("=", 1)]
        if name in ("np", "pcpus", "resources_available.ncpus", "gpus"):
            value = mask.public(value, r"[0-9]+")
        elif name == "state":
            value = mask.public(
                value,
                r"(?:free|busy|down|offline|unknown|job-busy|job-exclusive|reserve|time-shared)"
                r"(?:,(?:free|busy|down|offline|unknown|job-busy|job-exclusive|reserve|time-shared))*",
            )
        elif name == "jobs":
            # Sonar regex finding: linear here, since the lookbehind only lets a match start at the beginning of a run; see docs/sonar-review.md
            value = re.sub(r"(?<![0-9,\-])([0-9,\-]+)/([0-9\[\]-]+)(?:\.[\w.*-]+)?", lambda match: match[1] + "/" + mask(match[2], "job") + ".server", value)
            value = mask.public(value, r"(?:[0-9,\-]+/[0-9\[\]\-]+\.server(?:,(?![0-9,\-]))?\s*)*")
        else:
            name, value = mask(name, "field"), mask(value)
        return "     " + name + " = " + value

    def _mask_qstat_row(self, index: int, line: str, mask: "TraceMasker") -> str:
        if index < 2:
            return "Job id Name User Time Use S Queue" if index == 0 else "---"
        match = re.fullmatch(self.qstat_maker.user_q_search + r"\s*", line)
        if not match:
            raise SchedulerInputError("unsupported job row")
        return "%s.server %s %s %s %s %s" % (
            mask(match["job_id"], "job"),
            mask(match["name"] or "job"),
            mask(match["user"], "user"),
            mask.public(match["time"], r"[0-9:*]+"),
            mask.public(match["state"], "[A-Z]"),
            mask(match["queue_name"], "queue"),
        )

    @staticmethod
    def _mask_qstatq_row(index: int, line: str, mask: "TraceMasker") -> str:
        if index < 5:
            return "server: server" if index == 1 else ""
        fields = line.split()
        if len(fields) == 10:
            fields[0] = mask(fields[0], "queue")
            fields[1:8] = [mask.public(field, r"(?:--|[0-9:]+|[0-9]+[mgtkp]b[a-z]*)") for field in fields[1:8]]
            fields[8] = mask.public(fields[8], "D|E")
            fields[9] = mask.public(fields[9], "R|S")
            return " ".join(fields)
        return line if re.fullmatch(r"\s*[0-9]+\s+[0-9]+\s*", line) else mask.words(line)

    def _mask_pbsnodes_row(self, _index: int, line: str, mask: "TraceMasker") -> str:
        if not line[0].isspace():
            return mask(line.strip(), "node")
        if "=" not in line:
            raise SchedulerInputError("unsupported continuation")
        return self._mask_pbsnodes_attribute(line, mask)

    def mask_source_trace(self, key: str, text: str, mask: "TraceMasker") -> Tuple[str, str]:
        """Return the masked name and text of a pbsnodes, qstat or qstat -q trace."""
        if key in ("qstat_file", "qstatq_file") and text.lstrip().startswith("{"):
            return self._mask_json_trace(key, text, mask)
        if key == "qstat_file" and text.startswith("Job Id:"):  # qstat -f: masked like, and saved as, JSON
            return self._mask_json_trace(key, json.dumps({"Jobs": qstat_full_jobs(text.splitlines())}), mask)
        traces = {
            "qstat_file": ("qstat.txt", self._mask_qstat_row),
            "qstatq_file": ("qstat_q.txt", self._mask_qstatq_row),
            "pbsnodes_file": ("pbsnodes_a.txt", self._mask_pbsnodes_row),
        }
        if key not in traces:
            raise SchedulerInputError("unsupported trace")
        name, mask_row = traces[key]
        rows = [mask_row(index, line, mask) if line.strip() else line for index, line in enumerate(text.splitlines())]
        return name, "\n".join(rows) + "\n"

    @staticmethod
    def get_mnemonic() -> str:
        """Return the scheduler name, pbs."""
        return "pbs"

    def __init__(self, scheduler_output_filenames: Dict[str, str], config: "Config", options: "Options") -> None:
        # "" (falsy, like the former None) when a trace is not configured; reading it then fails as an OSError.
        self.pbsnodes_file = scheduler_output_filenames.get("pbsnodes_file", "")
        self.qstat_file = scheduler_output_filenames.get("qstat_file", "")
        self.qstatq_file = scheduler_output_filenames.get("qstatq_file", "")

        self.config = config
        self.options = options
        self.qstat_maker = PBSStatExtractor(self.config, self.options)

    def get_worker_nodes(self, job_ids: List[str], job_queues: List[str], options: "Options") -> "List[Node]":
        """Return the nodes from pbsnodes; an empty file yields none."""
        try:
            check_empty_file(self.pbsnodes_file)
        except FileEmptyError:
            logger.warning("File %s is empty: no nodes.", self.pbsnodes_file)
            return []

        raw_blocks = self._read_all_blocks(self.pbsnodes_file)
        known_ids = set(job_ids)
        all_pbs_values = []
        for block in raw_blocks:
            pbs_values = dict()
            pbs_values["domainname"] = block["domainname"]

            nextchar = block["state"][0]
            state = {"f": "-", "<": "v"}.get(nextchar, nextchar)  # <various>: the host's vnodes differ

            pbs_values["state"] = state

            # Torque's np, or the CPUs PBS Pro may allocate: a site can offer more or fewer than the physical pcpus; default is 0
            pbs_values["np"] = block.get("np") or block.get("resources_available.ncpus") or block.get("pcpus", 0)

            # Torque: what the node's own daemon reported last, e.g. "rectime=1344559320,jobs=,loadave=0.04,ncpus=8"
            report = dict(re.findall(r"(?:^|,)(rectime|loadave)=([0-9.]*)", block.get("status", "")))
            pbs_values.update(node_load(report.get("loadave"), report.get("rectime")))

            raw_gpus = block.get("gpus", 0)
            try:
                gpus = int(raw_gpus)
                if gpus < 0:
                    raise SchedulerInputError("abnormal GPU count")
            except (TypeError, ValueError):
                logger.warning("Ignoring invalid PBS GPU count %r on node %s", raw_gpus, pbs_values["domainname"])
            else:
                if gpus > 0:
                    pbs_values["gpus"] = raw_gpus

            try:  # this should turn up more often, hence the try/except.
                _ = block["jobs"]
            except KeyError:
                pbs_values["core_job_map"] = dict()  # change of behaviour: all entries should contain the key even if no value
            else:
                # The second alternative skips a run without "/" in one step, not once per digit.
                jobs = [job for job in re.findall(r"([0-9][0-9a-zA-Z\[\],.-]*/[^,]+)|[0-9][0-9a-zA-Z\[\],.-]*", block["jobs"]) if job]
                cores = [(core, resolve_job_id(job, known_ids)) for job, core in self._get_jobs_cores(jobs)]
                pbs_values["core_job_map"] = dict(cores) if "np" in block else self._place_vnode_cores(cores, str(pbs_values["np"]))
            finally:
                all_pbs_values.append(pbs_values)

        return self.ensure_worker_nodes_have_qnames(all_pbs_values, job_ids, job_queues)

    def get_jobs_info(self) -> "JobsInfo":
        """Return job IDs, users, states and queues from qstat (shared with OAR and SGE)."""
        job_ids, usernames, job_states, queue_names = [], [], [], []

        qstats = self.qstat_maker.extract_qstat(self.qstat_file)
        self.job_details = {re.sub(r"\[\]$", "", str(qstat["JobId"])): pick(qstat) for qstat in qstats}
        for qstat in qstats:
            job_ids.append(re.sub(r"\[\]$", "", str(qstat["JobId"])))
            usernames.append(qstat["UnixAccount"])
            job_states.append(qstat["S"])
            queue_names.append(qstat["Queue"])

        logger.debug(
            "job_ids, usernames, job_states, queue_names lengths: %(job_ids)s, %(usernames)s, %(job_states)s, %(queue_names)s",
            {"job_ids": len(job_ids), "usernames": len(usernames), "job_states": len(job_states), "queue_names": len(queue_names)},
        )
        return job_ids, usernames, job_states, queue_names

    def get_queues_info(self) -> "QueuesInfo":
        """Return the running and queued totals and per-queue records from qstat -q."""
        qstatqs_total = self.qstat_maker.extract_qstatq(self.qstatq_file)
        self.cluster_name = self.qstat_maker.server
        qstatq_list = qstatqs_total[:-1]
        for _total in qstatqs_total[-1:]:  # this is at most one item
            total_running_jobs, total_queued_jobs = _total["Total_running"], _total["Total_queued"]
            break
        else:
            total_running_jobs, total_queued_jobs = 0, 0

        # every row but the totals line is a queue record
        return cast("QueuesInfo", (int(total_running_jobs), int(total_queued_jobs), qstatq_list))

    @staticmethod
    def _get_jobs_cores(jobs: List[str]) -> Iterator[Tuple[str, str]]:  # block['jobs']
        """Yield (core, job) pairs from a node's job list, in Torque or PBS Pro form.

        Torque:  '0/10102182.f-batch01.grid.sinica.edu.tw, 1/10102106.f-batch01.grid.sinica.edu.tw'
        PBS Pro: '2257887.cluster-pbs5/0, 2257887.cluster-pbs5/1, 2257887.cluster-pbs5/2'
        """
        for core_job in jobs:
            part1, part2 = core_job.strip().split("/")
            if re.search(r"^\d[\d,-]*$", part1):  # Torque job id
                core, job = part1, part2
            elif re.match(r"[\w.-]+", part1):  # PBS Pro job id
                job, core = part1, part2
            else:
                raise SchedulerInputError("Invalid PBS allocation %r" % core_job)

            job = re.sub(r"\[\]$", "", job.strip().split("/")[0].split(".")[0])
            if ("," in core) or ("-" in core):  # job id with subjobs
                for subcore, subjob in PBSBatchSystem.get_corejob_from_range(core, job):
                    # Core identifiers stay as strings, matching the non-range branch.
                    yield subjob, subcore
            else:  # job id without subjobs
                yield job, core

    @staticmethod
    def _place_vnode_cores(cores: Sequence[Tuple[str, str]], cpus: str) -> Dict[str, str]:
        """Return PBS Pro's {core: job}, moving a core that is taken or beyond the CPU count to the first free one.

        pbsnodes -a joins a host's vnodes, each counting its CPUs from 0, so their numbers repeat. A job without
        CPUs is listed as using CPU 0; if that leaves more entries than CPUs, the last ones are not drawn.
        """
        if not all(re.fullmatch(r"[0-9]+", number) for number in [cpus] + [core for core, _ in cores]):
            raise SchedulerInputError("Invalid PBS core or CPU count")
        np = int(cpus)
        placed: Dict[str, str] = {}
        displaced = []
        for core, job in cores:
            if core in placed or int(core) >= np:
                displaced.append(job)
            else:
                placed[core] = job
        free = (str(core) for core in range(np) if str(core) not in placed)
        placed.update(list(zip(free, displaced)))
        return placed

    def _read_all_blocks(self, orig_file: str) -> List[Dict[str, Any]]:
        """Reads pbsnodes txt file block by block."""
        with open_input(orig_file, mode="r", encoding="utf-8", errors="replace", options=self.options) as fin:
            result = []
            reading = True
            while reading:
                wn_block = self._read_block(fin)
                if wn_block:
                    result.append(wn_block)
                else:
                    reading = False
        return result

    @staticmethod
    def _read_block(fin: TextIO) -> Optional[Dict[str, Any]]:
        for line in fin:
            domain_name = line.strip()
            if domain_name:
                break
        else:
            return None

        block = {"domainname": domain_name}
        previous_key = None
        reading = True
        while reading:
            line = fin.readline()
            if not line.strip():
                reading = False
            else:
                key_value = line.split(" = ", 1)
                if len(key_value) == 2:
                    key, value = key_value
                    block[key.strip()] = value.strip()
                    previous_key = key.strip()
                elif previous_key == "jobs" and line[0].isspace():
                    block["jobs"] += " " + line.strip()
        return block

    @staticmethod
    def get_corejob_from_range(core_selections: str, job: str) -> Iterator[Tuple[str, str]]:
        """Yield (core, job) pairs for a core selection such as '0-3,8'."""
        _cores: List[Iterable[str]] = list()
        subselections = core_selections.split(",")
        for subselection in subselections:
            if "-" in subselection:
                range_ = list(map(int, subselection.split("-")))
                range_[-1] += 1
                _cores.extend([map(str, range(*range_))])
            else:
                _cores.append([subselection])
        all_cores = list(itertools.chain.from_iterable(_cores))
        for core in all_cores:
            yield core, job
