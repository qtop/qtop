## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""What users call their jobs and the scheduler its cluster: in the state where reported whole, never with -A."""

import gzip
import json
import shutil
import tarfile

import pytest
from support import ROOT, run_cli

from qtop_py.core_api import BackendOptions, SchedulerInputError, TraceMasker, collect_state, validate_cluster_state
from qtop_py.core_sample import anonymize_state
from qtop_py.plugins import flux, lsf, pbs, sge, slurm, slurm_json

SAMPLES = ROOT / "tests/plugins"
PBS_JSON = {
    "pbsnodes_a.txt": "n1\n    state = free\n    np = 1\n\n",
    "qstat_q.txt": '{"pbs_server": "pbs1", "Queue": {"q": {"state_count": "Queued:1 Running:0", "enabled": "True"}}}',
    "qstat.txt": '{"pbs_version": "23", "Jobs": {"7.pbs1": {"Job_Name": "my run", "Job_Owner": "alice@h", "job_state": "Q", "queue": "q"}}}',
}


def collect(backend, directory, tmp_path):
    return collect_state(backend, str(tmp_path), BackendOptions(SOURCEDIR=str(directory)))


def names(state):
    return {job["id"]: job.get("name") for job in state["jobs"]}


def test_slurm_names_come_from_scontrol_for_array_tasks_components_and_any_text(tmp_path):
    source = tmp_path / "traces"
    shutil.copytree(str(SAMPLES / "slurm_samples/arrays_and_het"), str(source))
    scontrol = source / "scontrol.txt"
    scontrol.write_text(scontrol.read_text().replace("JobName=first\n", "JobName=a|b JobName=Nodes=x JobId=9\n"))
    found = names(collect(slurm.SlurmBatchSystem, source, tmp_path))
    assert (found["101_1"], found["101_2"], found["201+0"], found["201+1"]) == ("a|b JobName=Nodes=x JobId=9", "second", "first_component", "second_component")
    assert {found["101_%d" % task] for task in (3, 5, 7, 9)} == {"pending"}
    scontrol.unlink()
    assert set(names(collect(slurm.SlurmBatchSystem, source, tmp_path)).values()) == {None}


def test_slurm_json_names_its_jobs_and_its_cluster(tmp_path):
    source = tmp_path / "traces"
    shutil.copytree(str(SAMPLES / "slurm_json_samples/v0.0.45"), str(source))
    path = source / "slurm_jobs.json"
    data = json.loads(path.read_text())
    data["meta"]["slurm"] = {"cluster": "alps", "release": "26.11"}
    data["jobs"][0]["name"] = "train"
    path.write_text(json.dumps(data))
    state = collect(slurm_json.SlurmJSONBatchSystem, source, tmp_path)
    assert state["cluster_name"] == "alps" and "train" in names(state).values()
    for odd in (None, "x", {"cluster": None}):
        data["meta"]["slurm"] = odd
        path.write_text(json.dumps(data))
        assert "cluster_name" not in collect(slurm_json.SlurmJSONBatchSystem, source, tmp_path)


def test_pbs_names_its_jobs_and_its_server(tmp_path):
    for name, text in PBS_JSON.items():
        (tmp_path / name).write_text(text)
    state = collect(pbs.PBSBatchSystem, tmp_path, tmp_path)
    assert (state["cluster_name"], names(state)) == ("pbs1", {"7": "my run"})
    (tmp_path / "qstat_q.txt").write_text("\nserver: torque1\n\nQueue Memory CPU Walltime Node Run Que Lm State\n-----\nq -- -- -- -- 0 1 -- E R\n0 1\n")
    (tmp_path / "qstat.txt").write_text("Job id Name User Time Use S Queue\n---\n7.t a_shortened_na alice 0 Q q\n")
    state = collect(pbs.PBSBatchSystem, tmp_path, tmp_path)
    assert (state["cluster_name"], names(state)) == ("torque1", {"7": None})  # the table cuts names short


def test_flux_sge_and_lsf_name_their_jobs(tmp_path):
    assert "gpuwait" in names(collect(flux.FluxBatchSystem, SAMPLES / "flux_samples/gpu_shared", tmp_path)).values()
    state = collect(sge.SGEBatchSystem, ROOT / "qtop_py/contrib", tmp_path)
    assert all(names(state).values()) and "cluster_name" not in state
    (tmp_path / "bjobs.txt").write_text("JOBID|STAT|USER|QUEUE|EXEC_HOST|JOB_NAME\n1|PEND|alice|q|-|a|b\n")
    backend = lsf.LSFBatchSystem({"bjobs_file": str(tmp_path / "bjobs.txt")}, {}, BackendOptions())
    backend.get_jobs_info()
    assert backend.job_details == {"1": {"name": "a|b"}}
    _, masked = backend.mask_source_trace("bjobs_file", "JOBID|STAT|USER|QUEUE|EXEC_HOST|JOB_NAME\n1|PEND|alice|q|-|merger\n", TraceMasker({}))
    assert "merger" not in masked


def test_anonymized_states_carry_neither_name():
    job = {"id": "1", "user": "alice", "state": "R", "queue": "q", "name": "merger"}
    masked, _ = anonymize_state({"cluster_name": "alps", "jobs": [job], "nodes": [], "queues": []})
    assert "name" not in masked["jobs"][0] and masked["cluster_name"] == "c_anon_cluster_0"
    assert validate_cluster_state(masked) and "merger" not in json.dumps(masked) and "alps" not in json.dumps(masked)


@pytest.mark.parametrize("change, error", (({"cluster_name": 1}, TypeError), ({"jobs": [{"id": "1", "user": "a", "state": "R", "queue": "q", "name": ""}]}, SchedulerInputError)))
def test_malformed_names_are_refused(change, error):
    with pytest.raises(error, match="name"):
        validate_cluster_state(dict({"jobs": [], "nodes": [], "queues": []}, **change))


def test_only_json_output_names_the_cluster_so_older_releases_read_the_other_files(tmp_path):
    for name, text in PBS_JSON.items():
        (tmp_path / name).write_text(text)
    output = tmp_path / "output"
    made = run_cli(tmp_path, "qtop_py.qtop", "-b", "pbs", "-s", str(tmp_path), "--json", "-E", "--record", "-L", "-A", "-o", "savepath=" + str(output))
    assert made.returncode == 0, made.stderr
    assert json.loads(made.stdout)["cluster_name"] == "c_anon_cluster_0"
    with tarfile.open(str(next(output.glob("qtop_sample_*.tar")))) as archive:
        states = [json.load(archive.extractfile("qtop-snapshot.json"))["state"]]
    states.append(json.loads(next(output.glob("qtop_json_*.json")).read_text()))
    states.append(json.loads(gzip.decompress(next(output.glob("qtop_state_*.json.gz")).read_bytes()).decode())["state"])
    assert [(sorted(state), "name" in state["jobs"][0]) for state in states] == [(["jobs", "nodes", "queues"], False)] * 3
