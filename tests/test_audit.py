## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The audit report: timed samples, device-hours, and the check of Slurm's accounting against them."""

import hashlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py import audit, core_api
from qtop_py.replay import observed_utc, record_state, utc_text
from qtop_py.schedulers.registry import discover_qtop_batch_systems
from qtop_py.snapshot import Snapshot

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = json.loads((ROOT / "schema/audit-report.schema.json").read_text(encoding="utf-8"))
NOON = 1797940800  # 2026-12-22T12:00:00Z
HEADER = "|".join(audit.SACCT_FIELDS)
# What sacct says of the nvl72 sample's three running jobs when it agrees with the sample.
AGREES = (
    "301|alice|gpu|RUNNING|2026-12-22T09:00:00|Unknown|cpu=576,gres/gpu=32|nvl[015-022]",
    "302|bob|gpu|COMPLETED|2026-12-22T09:00:00|2026-12-22T15:00:00|cpu=720,gres/gpu:gb200=40|nvl[001-010]",
    "303|carol|gpu|RUNNING|2026-12-22T09:00:00|Unknown|cpu=72,gres/gpu=4|nvl[023-024]",
    "304|dave|gpu|PENDING|Unknown|Unknown||None assigned",
)
UNKNOWN_GPUS = AGREES[0].replace("cpu=576,gres/gpu=32", "")


@pytest.fixture(scope="module")
def nvl72():
    traces = ROOT / "tests/plugins/slurm_samples/nvl72"
    return core_api.collect_state(discover_qtop_batch_systems()["slurm"], str(traces), core_api.BackendOptions(SOURCEDIR=str(traces)))


def _record(directory, state, start=NOON, seconds=2, scheduler="slurm", **reference):
    reference.setdefault("observed_utc", [utc_text(start), utc_text(start + seconds)])
    resources = SimpleNamespace(observation=None, recorded=None)
    before = set(directory.iterdir())
    record_state(resources, Snapshot.from_cluster_state(state), scheduler, str(directory), "20261222T120000", reference)
    return (set(directory.iterdir()) - before).pop()


def _report(capsys, *arguments):
    status = audit.main([str(argument) for argument in arguments])
    return status, json.loads(capsys.readouterr().out)


def _check(tmp_path, capsys, records, *arguments):
    (tmp_path / "sacct.txt").write_text("\n".join((HEADER,) + tuple(records)) + "\n")
    status, report = _report(capsys, tmp_path, "--sacct", tmp_path / "sacct.txt", "--users", *arguments)
    return status, {(found["job"], found["problem"]): (found["sampled"], found["sacct"]) for found in report["sacct"]["findings"]}


def test_a_live_run_records_its_utc_time_and_an_offline_one_does_not(tmp_path):
    before = int(time.time())
    command = [sys.executable, str(ROOT / "qtop"), "-O", "--record", "-o", "savepath=%s" % tmp_path]
    subprocess.run(command + ["-b", "demo"], check=True, cwd=str(ROOT))
    (live,) = tmp_path.glob("qtop_state_*.json.gz")
    sample = audit.load_sample(str(live))
    assert before <= sample.start <= sample.end <= time.time() + 1 and not sample.anonymized
    live.unlink()
    subprocess.run(command + ["-b", "slurm", "-s", "tests/plugins/slurm_samples/basic"], check=True, cwd=str(ROOT))
    (offline,) = tmp_path.glob("qtop_state_*.json.gz")
    with pytest.raises(ValueError, match="no time reference"):
        audit.load_sample(str(offline))


def test_the_time_window_is_the_polls_not_the_redraws():
    clock = time.monotonic()
    start, end = observed_utc(SimpleNamespace(started=clock - 100, completed=clock - 98), began=0)
    assert abs(audit._utc(start) - (time.time() - 100)) < 2 and 2 <= audit._utc(end) - audit._utc(start) <= 3


def test_device_hours_count_from_sample_to_sample_and_leave_gaps_out(tmp_path, capsys, nvl72):
    paths = [_record(tmp_path, nvl72, start=NOON + offset) for offset in (0, 360, 7200, 7560)]
    status, report = _report(capsys, tmp_path, "--users")
    held = {row["user"]: (row["max_held"], row["device_hours"]) for row in report["usage"]}
    assert status == 0 and (held["alice"], held["bob"], held["carol"]) == ((32, 6.4), (40, 8.0), (4, 0.8))
    assert report["gaps"] == [{"from": "2026-12-22T12:06:02Z", "to": "2026-12-22T14:00:00Z", "seconds": 6838}]
    assert _report(capsys, tmp_path, "--max-gap", "9000")[1]["gaps"] == []
    assert {(entry["file"], entry["sha256"]) for entry in report["samples"]} == {(str(path), hashlib.sha256(path.read_bytes()).hexdigest()) for path in paths}


def test_users_are_masked_unless_asked_for(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    assert audit.main([str(tmp_path), "--csv"]) == 0
    text = capsys.readouterr().out
    assert text.startswith(",".join(audit.USAGE_FIELDS) + "\nuser1,gpu,gpu,gb200,,32,0.0\n") and "alice" not in text


def test_a_disagreement_about_the_user_is_masked_too(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    (tmp_path / "sacct.txt").write_text("\n".join((HEADER, AGREES[0].replace("alice", "mallory")) + AGREES[1:]))
    (found,) = _report(capsys, tmp_path, "--sacct", tmp_path / "sacct.txt")[1]["sacct"]["findings"]
    assert (found["problem"], found["sampled"], found["sacct"]) == ("user", "user1", "user4")  # alice, bob, carol, mallory


@pytest.mark.parametrize("tres, gpus", (("", None), ("N/A", None), ("cpu=8", 0), ("gres/gpu=4,gres/gpu:a=3,gres/gpu:b=1", 4), ("cpu=8,gres/gpu:a=3,gres/gpu:b=2", 5)))
def test_the_gpus_of_a_job_come_from_its_devices_and_else_from_its_tres(tres, gpus):
    assert audit.tres_gpus(tres) == gpus
    node = {"domainname": "n1", "core_job_map": {"0": "1"}, "slurm_job_ids": ["2"], "gpu_bindings": [{"job_id": "3", "count": 2}, {"job_id": "3", "kind": "npu", "count": 4}]}
    jobs = [{"id": number, "user": "a", "queue": "q", "state": "R", "slurm_tres_alloc": tres} for number in "1234"]
    sampled = audit._sampled_jobs({"nodes": [node], "jobs": jobs})
    assert [(sorted(job.nodes), job.gpus) for job in sampled.values()] == [(["n1"], gpus), (["n1"], gpus), (["n1"], 2), ([], gpus)]


def test_the_models_of_a_job_are_known_only_if_each_gpu_has_one():
    assert [audit.tres_models(tres) for tres in ("cpu=8", "gres/gpu=4", "gres/gpu=4,gres/gpu:b=1,gres/gpu:a=3", "gres/gpu=4,gres/gpu:a=3")] == ["", "", "a x3, b x1", ""]
    gpu = {"type": "a100", "count": 2, "mig_profile": None}
    bindings = [dict(gpu, job_id="1"), dict(gpu, job_id="1", type="h100"), dict(gpu, job_id="1", type=None, kind="npu")]
    bindings += [dict(gpu, job_id="2"), dict(gpu, job_id="2", type=None), dict(gpu, job_id="3"), dict(gpu, job_id="3", mig_profile="1g.10gb")]
    jobs = [{"id": number, "user": "a", "queue": "q", "state": "R"} for number in "123"]
    sampled = audit._sampled_jobs({"nodes": [{"domainname": "n1", "core_job_map": {}, "gpu_bindings": bindings}], "jobs": jobs})
    assert [(job.gpus, job.models) for job in sampled.values()] == [(4, "a100 x2, h100 x2"), (4, ""), (4, "")]


def test_devices_in_use_without_a_known_job_are_reported():
    gpu = {"type": "a100", "count": 3, "mig_profile": None}
    node = {"gpu_used": [gpu, gpu], "gpu_bindings": [dict(gpu, count=1, job_id="1"), dict(gpu, count=2, job_id="gone")]}
    job = audit.SampledJob("alice", "batch", "R", frozenset(["n1"]), 1, "")
    held = {("alice", "batch", "gpu", "a100", ""): 2, ("?", "?", "gpu", "a100", ""): 4, ("?", "?", "gpu", "", ""): 6}
    assert audit._held({"nodes": [node, node]}, {"1": job}) == held


def test_sacct_that_agrees_has_no_findings(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    assert _check(tmp_path, capsys, AGREES) == (0, {})


@pytest.mark.parametrize(
    "number, record, finding",
    (
        (0, None, ("not in sacct", "running", None)),
        (0, AGREES[0].replace("alice", "mallory"), ("user", "alice", "mallory")),
        (0, AGREES[0].replace("|gpu|", "|debug|"), ("partition", "gpu", "debug")),
        (0, AGREES[0].replace("=32", "=8"), ("gpus", 32, 8)),
        (0, AGREES[0].replace("=32", "=32,gres/gpu:h100=32"), ("gpu models", "gb200 x32", "h100 x32")),
        (0, AGREES[0].replace("=32", "=32,gres/gpu:GB200=32"), None),
        (0, AGREES[0].replace("=32", "=32,gres/gpu:h100=30"), None),  # two of them unnamed
        (0, AGREES[0].replace("015-022", "015-021,001"), ("nodes", "nvl022", "nvl001")),
        (0, AGREES[0].replace("Unknown", "2026-12-22T11:00:00"), ("sacct says not running", "running", "RUNNING, 2026-12-22T09:00:00Z to 2026-12-22T11:00:00Z")),
        (0, AGREES[0].replace("Unknown", "2026-12-22T11:59:57"), None),  # within the tolerance
    ),
)
def test_each_disagreement_with_sacct_is_named(tmp_path, capsys, nvl72, number, record, finding):
    _record(tmp_path, nvl72)
    records = [line for line in AGREES[:number] + (record,) + AGREES[number + 1 :] if line]
    assert _check(tmp_path, capsys, records) == ((1, {("301", finding[0]): finding[1:]}) if finding else (0, {}))


def test_every_disagreeing_job_is_reported(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    ended = [line.replace("Unknown", "2026-12-22T11:00:00").replace("15:00", "11:00") for line in AGREES[:3]]
    assert {job for job, _ in _check(tmp_path, capsys, ended)[1]} == {"301", "302", "303"}
    assert _check(tmp_path, capsys, ()) == (1, {(job, "not in sacct"): ("running", None) for job in ("301", "302", "303")})


def test_single_files_are_accepted_and_the_most_held_is_kept(tmp_path, capsys, nvl72):
    path = _record(tmp_path, nvl72)
    idle = [dict(node, gpu_used=[], gpu_bindings=[], core_job_map={}) for node in nvl72["nodes"]]
    later = _record(tmp_path, dict(nvl72, nodes=idle), start=NOON + 360)
    status, report = _report(capsys, path, later, "--users")
    assert status == 0 and {row["user"]: row["max_held"] for row in report["usage"]} == {"alice": 32, "bob": 40, "carol": 4}


def test_a_job_only_sacct_calls_running_is_found_and_counted_per_sample(tmp_path, capsys, nvl72):
    for offset in (0, 60, 120):
        _record(tmp_path, nvl72, start=NOON + offset)
    runaway = "299|erin|gpu|RUNNING|2026-12-22T12:00:30|Unknown|gres/gpu=4|nvl011"
    closed = "298|erin|gpu|COMPLETED|2026-12-22T12:01:01|2026-12-22T12:01:59|gres/gpu=4|nvl011"
    (tmp_path / "sacct.txt").write_text("\n".join((HEADER,) + AGREES + (runaway, closed)))
    status, report = _report(capsys, tmp_path, "--sacct", tmp_path / "sacct.txt")
    (found,) = report["sacct"]["findings"]
    assert status == 1 and (found["job"], found["problem"], found["samples"], found["first"]) == ("299", "not in sample", 2, "2026-12-22T12:01:00Z")


def test_a_requeued_job_matches_the_run_that_was_sampled(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    earlier = AGREES[0].replace("Unknown", "2026-12-22T09:30:00").replace("RUNNING", "NODE_FAIL").replace("015-022", "001-008")
    assert _check(tmp_path, capsys, (earlier,) + AGREES) == (0, {})


def test_gpus_are_not_compared_when_accounting_does_not_track_them(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    assert _check(tmp_path, capsys, [line.replace(",gres/gpu=", ",x=").replace(",gres/gpu:gb200=", ",x=") for line in AGREES]) == (0, {})


def test_the_sacct_command_asks_for_the_sampled_time_in_utc(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    assert audit.main([str(tmp_path), "--sacct-command"]) == 0
    command = capsys.readouterr().out
    assert command.startswith("TZ=UTC SLURM_TIME_FORMAT=standard sacct --allusers ")
    assert " -S 2026-12-22T11:59:55 -E 2026-12-22T12:00:07 -o JobID,User," in command


def test_an_unusable_sample_is_named_and_the_others_still_count(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    (tmp_path / "qtop_state_bad.json.gz").write_bytes(b"not gzip")
    assert audit.main([str(tmp_path)]) == 0
    captured = capsys.readouterr()
    assert "qtop_state_bad.json.gz" in captured.err and len(json.loads(captured.out)["skipped"]) == 1


@pytest.mark.parametrize(
    "scheduler, reference, sacct, message",
    (
        ("pbs", {}, HEADER, "sacct is Slurm's"),
        ("slurm", {"anonymized": True}, HEADER, "recorded with -A"),
        ("slurm", {}, "JobID|User\n1|alice", "must start with the header"),
        ("slurm", {}, HEADER + "\n1|alice", "record 2: expected 8 fields"),
        ("slurm", {"observed_utc": ["2026-12-22T12:00:00Z", "2026-12-22T11:00:00Z"]}, HEADER, "ends before it starts"),
    ),
)
def test_input_that_cannot_support_a_verdict_is_refused(tmp_path, capsys, nvl72, scheduler, reference, sacct, message):
    _record(tmp_path, nvl72, scheduler=scheduler, **reference)
    (tmp_path / "sacct.txt").write_text(sacct)
    assert audit.main([str(tmp_path), "--sacct", str(tmp_path / "sacct.txt")]) == 2
    assert message in capsys.readouterr().err


def test_samples_of_several_schedulers_and_a_csv_with_sacct_are_refused(tmp_path, capsys, nvl72):
    for number, scheduler in enumerate(("slurm", "pbs")):
        _record(tmp_path, nvl72, start=NOON + number, scheduler=scheduler)
    assert audit.main([str(tmp_path)]) == 2 and "several schedulers: pbs, slurm" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        audit.main([str(tmp_path), "--csv", "--sacct", "sacct.txt"])


def test_agreement_with_sacct_is_never_called_verified(tmp_path, capsys, nvl72):
    _record(tmp_path, nvl72)
    assert _report(capsys, tmp_path)[1]["evidence"]["sources"] == {"allocated": "scheduler"}
    (tmp_path / "sacct.txt").write_text("\n".join((HEADER,) + AGREES))
    status, report = _report(capsys, tmp_path, "--sacct", tmp_path / "sacct.txt")
    assert status == 0 and report["evidence"] == {
        "sources": {"allocated": "scheduler", "accounted": "accounting"},
        "not_observed": ["requested", "observed", "consumed", "billed"],
        "independently_verified": False,
    }


def test_a_sample_with_unreadable_records_says_so(tmp_path, capsys, nvl72):
    counts = {"rejected_squeue_rows": 2}
    _record(tmp_path, dict(nvl72, slurm_diagnostics=counts))
    (entry,) = _report(capsys, tmp_path)[1]["samples"]
    assert entry["diagnostics"] == {"slurm_diagnostics": counts}


def test_the_same_inputs_give_the_same_bytes_from_the_command_and_from_python(tmp_path, nvl72):
    for offset in (0, 60):
        _record(tmp_path, nvl72, start=NOON + offset)
    sacct = tmp_path / "sacct.txt"
    sacct.write_text("\n".join((HEADER, AGREES[0].replace("015-022", "001-008")) + AGREES[1:]))
    command = [sys.executable, "-m", "qtop_py.audit", str(tmp_path), "--sacct", str(sacct)]
    printed = [subprocess.run(command, cwd=str(ROOT), env=dict(os.environ, PYTHONHASHSEED=seed), stdout=subprocess.PIPE).stdout for seed in ("1", "2")]
    assert printed[0] == printed[1] == (json.dumps(audit.report([str(tmp_path)], SACCT=str(sacct)), indent=1) + os.linesep).encode()


def test_the_report_matches_its_published_schema(tmp_path, nvl72):
    _record(tmp_path, dict(nvl72, slurm_diagnostics={"rejected_squeue_rows": 2}))
    (tmp_path / "sacct.txt").write_text("\n".join((HEADER, AGREES[0].replace("=32", "=8")) + AGREES[1:]))
    report = json.loads(json.dumps(audit.report([str(tmp_path)], SACCT=str(tmp_path / "sacct.txt"))))
    assert list(report) == list(SCHEMA["properties"]) == SCHEMA["required"] and report["report_version"] == SCHEMA["properties"]["report_version"]["const"]
    jsonschema = pytest.importorskip("jsonschema")  # optional: pip install jsonschema
    jsonschema.validate(report, SCHEMA, cls=jsonschema.Draft202012Validator)


@pytest.mark.parametrize(
    "records, lost, verdict",
    (
        (AGREES, {}, "unverified"),  # one origin: agreement proves nothing
        ((AGREES[0].replace("=32", "=8"),) + AGREES[1:], {}, "discrepancy"),
        ((AGREES[0].replace(",gres/gpu=32", ""),) + AGREES[1:], {}, "discrepancy"),  # Slurm leaves out a zero
        ((UNKNOWN_GPUS,) + AGREES[1:], {}, "partial"),  # unknown, not zero
        (AGREES, {"slurm_diagnostics": {"rejected_squeue_rows": 2}}, "partial"),
        (None, {}, "unverified"),
    ),
)
def test_each_question_has_a_verdict_and_none_is_verified(tmp_path, nvl72, records, lost, verdict):
    _record(tmp_path, dict(nvl72, **lost))
    if records:
        (tmp_path / "sacct.txt").write_text("\n".join((HEADER,) + records))
    report = json.loads(json.dumps(audit.report([str(tmp_path)], SACCT=str(tmp_path / "sacct.txt") if records else None)))
    assert {name: found["verdict"] for name, found in report["reconciliation"].items()} == {"delivery": "unverified", "utilisation": "unverified", "accounting": verdict}
    if records:
        left_out = [(32, None)] if UNKNOWN_GPUS in records else []
        assert [(found["sampled"], found["sacct"]) for found in report["sacct"]["not_compared"]] == left_out
    jsonschema = pytest.importorskip("jsonschema")
    validator = jsonschema.Draft202012Validator(SCHEMA)
    validator.validate(report)
    report["reconciliation"]["delivery"]["verdict"] = "verified"
    assert not validator.is_valid(report)


@pytest.mark.parametrize("tres, key, sampled", (("cpu=8", "findings", 0), ("", "not_compared", None)))
def test_a_sampled_job_without_gpus_has_none_but_without_resources_is_unknown(tmp_path, tres, key, sampled):
    job = {"id": "1", "user": "alice", "queue": "gpu", "state": "R", "slurm_tres_alloc": tres}
    _record(tmp_path, {"nodes": [], "queues": [], "jobs": [job]})
    (tmp_path / "sacct.txt").write_text(HEADER + "\n1|alice|gpu|RUNNING|2026-12-22T09:00:00|Unknown|cpu=8,gres/gpu=4|n1\n")
    found = audit.report([str(tmp_path)], SACCT=str(tmp_path / "sacct.txt"))["sacct"]
    assert [(entry["problem"], entry["sampled"], entry["sacct"]) for entry in found[key]] == [("gpus", sampled, 4)]
    assert len(found["findings"] + found["not_compared"]) == 1


@pytest.mark.parametrize("tres", ("cpu=8", "cpu=8,gres/gpu=0", ""))
def test_sacct_that_names_no_gpu_at_all_does_not_agree_with_sampled_gpus(tmp_path, tres):
    _record(tmp_path, {"nodes": [], "queues": [], "jobs": [{"id": "1", "user": "alice", "queue": "gpu", "state": "R", "slurm_tres_alloc": "cpu=8,gres/gpu=4"}]})
    (tmp_path / "sacct.txt").write_text(HEADER + "\n1|alice|gpu|RUNNING|2026-12-22T09:00:00|Unknown|%s|n1\n" % tres)
    report = audit.report([str(tmp_path)], SACCT=str(tmp_path / "sacct.txt"))
    assert report["sacct"]["findings"] == [] and report["reconciliation"]["accounting"]["verdict"] == "partial"
    assert [(entry["problem"], entry["sampled"], entry["sacct"]) for entry in report["sacct"]["not_compared"]] == [("gpus", 4, None)]


def test_the_evidence_id_survives_a_move_but_no_change(tmp_path, nvl72):
    for name in ("here", "there"):
        (tmp_path / name).mkdir()
    sample = _record(tmp_path / "here", nvl72)
    (tmp_path / "there" / sample.name).write_bytes(sample.read_bytes())
    here, there = (audit.report([str(tmp_path / name)]) for name in ("here", "there"))
    assert here["evidence_id"] == there["evidence_id"] == audit.evidence_id(json.loads(json.dumps(here)))
    assert audit.report([str(tmp_path / "here")], MAX_GAP=60)["evidence_id"] != here["evidence_id"]
    sample.write_bytes(sample.read_bytes() + b"\0")  # the same state in another file
    assert audit.report([str(tmp_path / "here")])["evidence_id"] != here["evidence_id"]
