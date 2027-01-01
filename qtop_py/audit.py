## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Audit report from recorded cluster states: who held which accelerators, and does Slurm's accounting agree?

qtop -w and qtop --record save each poll's whole cluster state with the UTC window in which the
scheduler answered. python -m qtop_py.audit adds those samples up offline, names each input by its
SHA-256 and compares the running jobs with sacct's records for the same moments. It runs no commands.
"""

import argparse
import calendar
import csv
import glob
import gzip
import hashlib
import io
import json
import os
import re
import shlex
import sys
import time
from bisect import bisect_left, bisect_right
from collections import Counter, OrderedDict, defaultdict
from typing import TYPE_CHECKING, Any, Dict, FrozenSet, Iterable, List, Mapping, NamedTuple, Optional, Sequence, Set, Tuple
from zlib import error as ZlibError

from qtop_py import __version__
from qtop_py import core_safety as safety
from qtop_py.core_cluster_state import validate_cluster_state
from qtop_py.core_hostlist import HostlistParser
from qtop_py.replay import STATE_LIMIT, UTC_FORMAT, utc_text
from qtop_py.schedulers.gpu import resource_kind

if TYPE_CHECKING:
    from typing import Final

SACCT_FIELDS: "Final" = ("JobID", "User", "Partition", "State", "Start", "End", "AllocTRES", "NodeList")
USAGE_FIELDS: "Final" = ("user", "queue", "kind", "type", "mig_profile", "max_held", "device_hours")
REPORT_VERSION: "Final" = 1  # raised when a field changes meaning or goes away; new fields may appear without it
RESOURCE_STATES: "Final" = ("requested", "allocated", "observed", "consumed", "accounted", "billed")
UNKNOWN: "Final" = "?"  # devices in use whose job the scheduler did not name

SampledJob = NamedTuple("SampledJob", [("user", str), ("queue", str), ("state", str), ("nodes", FrozenSet[str]), ("gpus", Optional[int]), ("models", str)])
Sample = NamedTuple(
    "Sample",
    [
        ("path", str),
        ("sha256", str),
        ("scheduler", str),
        ("anonymized", bool),
        ("start", int),
        ("end", int),
        ("jobs", Dict[str, SampledJob]),
        ("nodes", FrozenSet[str]),
        ("held", Any),
        ("diagnostics", Dict[str, Any]),
    ],
)
Record = NamedTuple(
    "Record",
    [
        ("user", str),
        ("queue", str),
        ("state", str),
        ("start", int),
        ("end", Optional[int]),
        ("gpus", Optional[int]),
        ("has_tres", bool),
        ("models", str),
        ("nodes", FrozenSet[str]),
    ],
)


def _utc(text: str, layout: str = UTC_FORMAT) -> int:
    return calendar.timegm(time.strptime(text, layout))


def _models(counts: Mapping[str, int], total: Optional[int]) -> str:
    """Return "a100 x4, h100 x1", or "" unless the model of every one of total GPUs is known."""
    return ", ".join("%s x%d" % (model.lower(), count) for model, count in sorted(counts.items()) if count) if "" not in counts and sum(counts.values()) == total else ""


def _tres_counts(tres: str) -> List[Tuple[str, str]]:
    return re.findall(r"(?:^|,)gres/gpu(?::([^=,]+))?=([0-9]+)", tres)


def tres_models(tres: str) -> str:
    """Return the GPU models of a Slurm TRES list, or "" if it does not name them all."""
    return _models({kind: int(count) for kind, count in _tres_counts(tres) if kind}, tres_gpus(tres))


def tres_gpus(tres: str) -> Optional[int]:
    """Return the GPU count of a Slurm TRES list, its total or the sum of its types; None if it names no GPU."""
    counts = _tres_counts(tres)
    totals = [int(count) for kind, count in counts if not kind]
    return totals[0] if totals else sum(int(count) for _, count in counts) if counts else None


def _sampled_jobs(state: Mapping[str, Any]) -> Dict[str, SampledJob]:
    nodes: Dict[str, Set[str]] = defaultdict(set)
    gpus: "Counter[str]" = Counter()
    models: Dict[str, "Counter[str]"] = defaultdict(Counter)
    for node in state["nodes"]:
        bindings = node.get("gpu_bindings") or []
        for job_id in set(node.get("slurm_job_ids") or []) | set(node["core_job_map"].values()) | {binding["job_id"] for binding in bindings}:
            nodes[job_id].add(node["domainname"])
        gpus.update(Counter({binding["job_id"]: 0 for binding in bindings}))
        for binding in bindings:
            count = binding["count"] if resource_kind(binding) == "gpu" else 0
            gpus[binding["job_id"]] += count
            # a MIG slice goes by its profile in some records and by its GPU in others: its model counts as unknown
            models[binding["job_id"]]["" if count and binding.get("mig_profile") else binding.get("type") or ""] += count
    return {
        job["id"]: SampledJob(
            job["user"],
            job["queue"],
            job["state"],
            frozenset(nodes[job["id"]]),
            gpus[job["id"]] if job["id"] in gpus else tres_gpus(job.get("slurm_tres_alloc") or ""),
            _models(+models[job["id"]], gpus[job["id"]]) if job["id"] in gpus else tres_models(job.get("slurm_tres_alloc") or ""),
        )
        for job in state["jobs"]
    }


def _held(state: Mapping[str, Any], jobs: Mapping[str, SampledJob]) -> "Counter[Tuple[str, ...]]":
    """Count the devices held, by (user, queue, kind, type, MIG profile); in use without a known job is user ?."""
    held: "Counter[Tuple[str, ...]]" = Counter()
    for node in state["nodes"]:
        unnamed: "Counter[Tuple[str, str]]" = Counter()
        for used in node.get("gpu_used") or []:
            unnamed[resource_kind(used), used.get("mig_profile") or ""] += used["count"]
        for binding in node.get("gpu_bindings") or []:
            kind, profile = resource_kind(binding), binding.get("mig_profile") or ""
            job = jobs.get(binding["job_id"])
            held[(job.user if job else UNKNOWN, job.queue if job else UNKNOWN, kind, binding.get("type") or "", profile)] += binding["count"]
            unnamed[kind, profile] -= binding["count"]
        for (kind, profile), count in unnamed.items():
            if count > 0:
                held[(UNKNOWN, UNKNOWN, kind, "", profile)] += count
    return held


def load_sample(path: str) -> Sample:
    """Read one recorded state; raise ValueError if it is unreadable or says no time of a live collection."""
    try:
        with open(path, "rb") as raw:
            content = raw.read(STATE_LIMIT + 1)
        if len(content) > STATE_LIMIT:
            raise ValueError("file too large")
        with gzip.GzipFile(fileobj=io.BytesIO(content)) as stream:
            saved = safety.load_json(stream, limit=STATE_LIMIT)
        if "observed_utc" not in saved:
            raise ValueError("no time reference: not a live collection, or recorded before 0.9.20261215")
        start, end = (_utc(text) for text in saved["observed_utc"])
        if end < start:
            raise ValueError("its time window ends before it starts")
        state = validate_cluster_state(saved["state"], tolerant=True)
        scheduler, anonymized = str(saved["scheduler"]), bool(saved.get("anonymized"))
    except (OSError, EOFError, ZlibError, ValueError, TypeError, KeyError) as error:
        raise ValueError("%s: %s" % (path, error)) from error
    jobs = _sampled_jobs(state)
    names = frozenset(node["domainname"] for node in state["nodes"])
    diagnostics = {key: value for key, value in state.items() if key.endswith("_diagnostics")}
    return Sample(path, hashlib.sha256(content).hexdigest(), scheduler, anonymized, start, end, jobs, names, _held(state, jobs), diagnostics)


def usage(samples: Sequence[Sample], MAX_GAP: int) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """Return device-hours per holder and the gaps left out; each sample counts until the next one starts."""
    seconds: "Counter[Tuple[str, ...]]" = Counter()
    most: "Counter[Tuple[str, ...]]" = Counter()
    gaps = []
    for sample, following in zip(samples, list(samples[1:]) + [None]):
        most |= sample.held
        lasts = following.start - sample.start if following else 0
        if following and lasts > MAX_GAP:
            gaps.append({"from": utc_text(sample.end), "to": utc_text(following.start), "seconds": following.start - sample.end})
            continue
        for holder, count in sample.held.items():
            seconds[holder] += count * lasts
    return [dict(zip(USAGE_FIELDS, holder + (most[holder], round(seconds[holder] / 3600.0, 3)))) for holder in sorted(most)], gaps


def sacct_command(samples: Sequence[Sample], TOLERANCE: int) -> str:
    """Return the shell command that asks Slurm's accounting about the sampled time, in UTC."""
    since, until = (time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(moment)) for moment in (samples[0].start - TOLERANCE, samples[-1].end + TOLERANCE))
    argv = ["sacct", "--allusers", "--allocations", "--duplicates", "--array", "--parsable2", "--noconvert", "-S", since, "-E", until, "-o", ",".join(SACCT_FIELDS)]
    return "TZ=UTC SLURM_TIME_FORMAT=standard " + " ".join(shlex.quote(argument) for argument in argv)


def _record(row: Mapping[str, str]) -> Optional[Record]:
    if row["Start"] in ("", "None", "Unknown"):
        return None  # never started
    start = _utc(row["Start"], "%Y-%m-%dT%H:%M:%S")
    end = None if row["End"] in ("", "None", "Unknown") else _utc(row["End"], "%Y-%m-%dT%H:%M:%S")
    nodes = "" if row["NodeList"] == "None assigned" else row["NodeList"]
    return Record(
        row["User"],
        row["Partition"],
        row["State"],
        start,
        end,
        tres_gpus(row["AllocTRES"]),
        bool(row["AllocTRES"]),
        tres_models(row["AllocTRES"]),
        frozenset(HostlistParser.expand_nodelist(nodes)),
    )


def read_sacct(text: str) -> "OrderedDict[str, List[Record]]":
    """Return sacct's started allocations by job ID; a requeued job has several."""
    lines = [line.split("|") for line in text.splitlines() if line.strip()]
    if not lines or tuple(lines[0]) != SACCT_FIELDS:
        raise ValueError("sacct output must start with the header %s; run the command --sacct-command prints" % "|".join(SACCT_FIELDS))
    records: "OrderedDict[str, List[Record]]" = OrderedDict()
    for number, line in enumerate(lines[1:], 2):
        if len(line) != len(SACCT_FIELDS):
            raise ValueError("sacct output, record %d: expected %d fields, found %d" % (number, len(SACCT_FIELDS), len(line)))
        row = dict(zip(SACCT_FIELDS, line))
        record = _record(row)
        if record is not None:
            records.setdefault(row["JobID"], []).append(record)
    return records


def _differences(job: SampledJob, record: Record, known: FrozenSet[str], tracks_gpus: bool) -> Iterable[Tuple[str, Any, Any]]:
    """Yield (what, sampled, accounted) for each fact on which a sampled job and its record disagree."""
    if job.user != record.user:
        yield "user", job.user, record.user
    if job.queue != record.queue:
        yield "partition", job.queue, record.queue
    if job.nodes and job.nodes != record.nodes & known:
        yield "nodes", " ".join(sorted(job.nodes - record.nodes)), " ".join(sorted((record.nodes & known) - job.nodes))
    accounted = 0 if record.gpus is None and record.has_tres else record.gpus  # Slurm leaves out what it gave none of
    if tracks_gpus and (job.gpus or 0) != (accounted or 0):
        yield "gpus", job.gpus, accounted
    elif tracks_gpus and job.models and record.models and job.models != record.models:
        yield "gpu models", job.models, record.models


def _check_sampled(sample: Sample, records: Mapping[str, List[Record]], TOLERANCE: int, tracks_gpus: bool) -> Iterable[Tuple[str, str, Any, Any]]:
    """Yield (job, what, sampled, accounted) for the running jobs of a sample that accounting does not confirm."""
    for job_id, job in sample.jobs.items():
        if job.state != "R":  # a completing or suspended job may already be closed in accounting
            continue
        known = records.get(job_id)
        if not known:
            yield job_id, "not in sacct", "running", None
            continue
        current = [record for record in known if record.start <= sample.end + TOLERANCE and (record.end is None or record.end >= sample.start - TOLERANCE)]
        if not current:
            yield job_id, "sacct says not running", "running", "%s, %s to %s" % (known[-1].state, utc_text(known[-1].start), utc_text(known[-1].end or 0))
            continue
        for what, sampled, accounted in _differences(job, current[-1], sample.nodes, tracks_gpus):
            yield job_id, what, sampled, accounted


def cross_check(samples: Sequence[Sample], records: Mapping[str, List[Record]], TOLERANCE: int) -> List[Dict[str, Any]]:
    """Compare samples with sacct both ways; return one finding per job and disagreement, with when it was seen."""
    tracks_gpus = any(record.gpus is not None for known in records.values() for record in known)
    seen: "OrderedDict[Tuple[Any, ...], List[Sample]]" = OrderedDict()
    for sample in samples:
        for finding in _check_sampled(sample, records, TOLERANCE, tracks_gpus):
            seen.setdefault(finding, []).append(sample)
    starts = [sample.start for sample in samples]
    for job_id, known in records.items():
        for record in known:  # the samples taken wholly while accounting says the job ran
            until = float("inf") if record.end is None else record.end - TOLERANCE
            for sample in samples[bisect_right(starts, record.start + TOLERANCE) : bisect_left(starts, until)]:
                if job_id not in sample.jobs and sample.end < until:
                    seen.setdefault((job_id, "not in sample", None, record.state), []).append(sample)
    return [
        {"job": job_id, "problem": what, "sampled": sampled, "sacct": accounted, "samples": len(when), "first": utc_text(when[0].start), "last": utc_text(when[-1].end)}
        for (job_id, what, sampled, accounted), when in seen.items()
    ]


def _mask_users(rows: List[Dict[str, Any]], findings: List[Dict[str, Any]]) -> None:
    """Replace user names by user1, user2, ... consistently through the report."""
    disputed = [(finding, key) for finding in findings if finding["problem"] == "user" for key in ("sampled", "sacct")]
    names = sorted(({row["user"] for row in rows} | {finding[key] for finding, key in disputed}) - {UNKNOWN})
    masked = {name: "user%d" % number for number, name in enumerate(names, 1)}
    for row in rows:
        row["user"] = masked.get(row["user"], UNKNOWN)
    for finding, key in disputed:
        finding[key] = masked.get(finding[key], UNKNOWN)


def _load_samples(paths: Iterable[str]) -> Tuple[List[Sample], List[str]]:
    samples, skipped = [], []
    for path in paths:
        for name in sorted(glob.glob(os.path.join(glob.escape(path), "qtop_state_*.json.gz"))) if os.path.isdir(path) else [path]:
            try:
                samples.append(load_sample(name))
            except ValueError as error:
                skipped.append(str(error))
    if not samples:
        raise ValueError("no usable samples%s; record some with qtop --record or qtop -w" % "".join("; " + reason for reason in skipped[:3]))
    if len({sample.scheduler for sample in samples}) > 1:
        raise ValueError("samples of several schedulers: %s; audit one at a time" % ", ".join(sorted({sample.scheduler for sample in samples})))
    return sorted(samples, key=lambda sample: (sample.start, sample.end)), skipped


def _require_slurm(samples: Sequence[Sample]) -> None:
    if not samples[0].scheduler.startswith("slurm"):
        raise ValueError("sacct is Slurm's; these samples are from %s" % samples[0].scheduler)


def _is_compared(finding: Mapping[str, Any]) -> bool:
    return finding["problem"] != "gpus" or None not in (finding["sampled"], finding["sacct"])


def _sacct_section(path: str, samples: Sequence[Sample], TOLERANCE: int) -> Dict[str, Any]:
    _require_slurm(samples)
    if any(sample.anonymized for sample in samples):
        raise ValueError("samples recorded with -A cannot be compared with sacct: their job, user and node names are masked")
    with open(path, "rb") as stream:
        content = stream.read()
    records = read_sacct(content.decode("utf-8", "replace"))
    found = cross_check(samples, records, TOLERANCE)
    return {
        "file": path,
        "sha256": hashlib.sha256(content).hexdigest(),
        "command": sacct_command(samples, TOLERANCE),
        "tolerance_seconds": TOLERANCE,
        "started_jobs": len(records),
        "running_jobs_checked": len({job_id for sample in samples for job_id, job in sample.jobs.items() if job.state == "R"}),
        "findings": [finding for finding in found if _is_compared(finding)],
        "not_compared": [finding for finding in found if not _is_compared(finding)],
    }


def _evidence(accounting: Optional[Mapping[str, Any]]) -> Dict[str, Any]:
    """Name the source of each resource state in the report, and the states nothing in it speaks for."""
    sources = OrderedDict([("allocated", "scheduler")] + ([("accounted", "accounting")] if accounting else []))
    return OrderedDict(
        [
            ("sources", sources),
            ("not_observed", [state for state in RESOURCE_STATES if state not in sources]),
            ("independently_verified", False),  # sacct repeats what Slurm's controller said, so agreement proves nothing about the hardware
        ]
    )


def _reconciliation(report: Mapping[str, Any]) -> Dict[str, Dict[str, str]]:
    """Return a verdict and its reason for each question; agreement within one origin is never "verified"."""
    accounting = report["sacct"]
    lost = [name for name in ("gaps", "skipped") if report[name]] + ["diagnostics"] * any("diagnostics" in sample for sample in report["samples"])
    if not accounting:
        verdict, reason = "unverified", "no accounting was given"
    elif accounting["findings"]:
        verdict, reason = "discrepancy", "accounting disagrees with the samples; see findings"
    elif lost or accounting["not_compared"]:
        verdict, reason = "partial", "no disagreement, but not all could be compared: " + ", ".join(lost + ["not_compared"] * bool(accounting["not_compared"]))
    else:
        verdict, reason = "unverified", "accounting agrees, but it has the same origin as the samples: the scheduler"
    unseen = {"verdict": "unverified", "reason": "nothing in this report was measured on the nodes"}
    return OrderedDict([("delivery", unseen), ("utilisation", dict(unseen)), ("accounting", {"verdict": verdict, "reason": reason})])


def evidence_id(report: Mapping[str, Any]) -> str:
    """Return the SHA-256 of the report as canonical JSON, without what changes when the files move or qtop is updated."""
    content = {key: value for key, value in report.items() if key not in ("qtop_version", "evidence_id")}
    content["samples"] = [{key: value for key, value in sample.items() if key != "file"} for sample in report["samples"]]
    content["skipped"] = len(report["skipped"])
    content["sacct"] = report["sacct"] and {key: value for key, value in report["sacct"].items() if key != "file"}
    return hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")).hexdigest()


def _sample_entry(sample: Sample) -> Dict[str, Any]:
    entry: Dict[str, Any] = {"file": sample.path, "sha256": sample.sha256, "from": utc_text(sample.start), "to": utc_text(sample.end)}
    return dict(entry, diagnostics=sample.diagnostics) if sample.diagnostics else entry


def _report(samples: Sequence[Sample], skipped: List[str], SACCT: Optional[str], MAX_GAP: int, TOLERANCE: int, NAME_USERS: bool) -> Dict[str, Any]:
    rows, gaps = usage(samples, MAX_GAP)
    accounting = _sacct_section(SACCT, samples, TOLERANCE) if SACCT else None
    if not NAME_USERS:
        _mask_users(rows, accounting["findings"] if accounting else [])
    made: "OrderedDict[str, Any]" = OrderedDict(report_version=REPORT_VERSION, qtop_version=__version__, scheduler=samples[0].scheduler)
    made["from"], made["to"] = utc_text(samples[0].start), utc_text(samples[-1].end)
    made["evidence"] = _evidence(accounting)
    made["usage"], made["gaps"], made["sacct"], made["skipped"] = rows, gaps, accounting, skipped
    made["samples"] = [_sample_entry(sample) for sample in samples]
    made["max_gap_seconds"] = MAX_GAP
    made["reconciliation"] = _reconciliation(made)
    made["evidence_id"] = evidence_id(made)
    return made


def report(PATHS: Iterable[str], SACCT: Optional[str] = None, MAX_GAP: int = 600, TOLERANCE: int = 5, NAME_USERS: bool = False) -> Dict[str, Any]:
    """Return the audit report the command prints, for these samples or directories; raise ValueError if they cannot support one."""
    return _report(*_load_samples(PATHS), SACCT=SACCT, MAX_GAP=MAX_GAP, TOLERANCE=TOLERANCE, NAME_USERS=NAME_USERS)


def _parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m qtop_py.audit",
        description="Accelerator use from recorded qtop states, checked against sacct",
        epilog="Exit status: 0, 1 if sacct disagrees, 2 on an error.",
    )
    parser.add_argument("samples", nargs="+", help="qtop_state_*.json.gz files, or directories holding them (qtop --record, qtop -w)")
    parser.add_argument("--sacct", metavar="FILE", help="compare the samples with this output of the --sacct-command command")
    parser.add_argument("--sacct-command", action="store_true", help="print the sacct command for the sampled time, and stop")
    parser.add_argument("--csv", action="store_true", help="print the usage table as CSV instead of the whole report as JSON")
    parser.add_argument("--users", action="store_true", help="name the users (default: user1, user2, ...)")
    parser.add_argument("--max-gap", type=int, default=600, metavar="SECONDS", help="samples further apart leave a gap that counts no device-hours (default: %(default)s)")
    parser.add_argument("--tolerance", type=int, default=5, metavar="SECONDS", help="clock difference allowed between the samples and sacct (default: %(default)s)")
    args = parser.parse_args(argv)
    if args.csv and args.sacct:
        parser.error("--csv prints only the usage table; use it without --sacct")
    return args


def _run(args: argparse.Namespace) -> int:
    samples, skipped = _load_samples(args.samples)
    for reason in skipped:
        sys.stderr.write("qtop audit: skipped %s\n" % safety.visible_text(reason))
    if args.sacct_command:
        _require_slurm(samples)
        sys.stdout.write(sacct_command(samples, args.tolerance) + "\n")
        return 0
    made = _report(samples, skipped, args.sacct, args.max_gap, args.tolerance, args.users)
    if args.csv:
        table = csv.DictWriter(sys.stdout, USAGE_FIELDS, lineterminator="\n")
        table.writeheader()
        table.writerows(made["usage"])
        return 0
    sys.stdout.write(json.dumps(made, indent=1) + "\n")
    return 1 if made["sacct"] and made["sacct"]["findings"] else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Print the audit report of recorded states; return 1 if sacct disagrees with them, 2 on an error."""
    try:
        return _run(_parse_args(argv))
    except (OSError, ValueError) as error:
        sys.stderr.write("qtop audit: error: %s\n" % safety.visible_text(str(error)))
        return 2


if __name__ == "__main__":
    sys.exit(main())
