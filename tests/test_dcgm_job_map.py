## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for contrib/slurm/dcgm-job-map, the Slurm prolog/epilog for dcgm-exporter's HPC job mapping."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "contrib/slurm/dcgm-job-map"
SHELL = os.environ.get("QTOP_TEST_SH", "sh")  # QTOP_TEST_SH=dash checks the Debian /bin/sh
pytestmark = pytest.mark.skipif(shutil.which(SHELL) is None or os.name != "posix", reason="needs a POSIX sh")


def run(mapping, mode=None, job="100", gpus="0,1", context=None, name=None, tmp_path=None, lock_tries=None):
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "DCGM_HPC_JOB_MAPPING_DIR": str(mapping)}
    for key, value in (("SLURM_JOB_ID", job), ("SLURM_JOB_GPUS", gpus), ("SLURM_SCRIPT_CONTEXT", context), ("DCGM_JOB_MAP_LOCK_TRIES", lock_tries)):
        if value is not None:
            env[key] = value
    script = SCRIPT
    if name is not None:  # the same script installed under another name, e.g. epilog.d/50-dcgm-epilog
        script = tmp_path / name
        shutil.copy(str(SCRIPT), str(script))
    result = subprocess.run([SHELL, str(script)] + ([mode] if mode else []), env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert result.returncode == 0, result.stderr  # a failing prolog would drain the node
    return result


def files(mapping):
    return {path.name: path.read_text().split() for path in sorted(mapping.iterdir()) if not path.name.startswith(".")}


def test_prolog_writes_one_file_per_gpu_and_epilog_removes_the_job(tmp_path):
    mapping = tmp_path / "map"
    run(mapping, "prolog", job="100", gpus="0,1")
    run(mapping, "prolog", job="101", gpus="1,2-3")  # a shared (sharded) GPU 1, and a range
    assert files(mapping) == {"0": ["100"], "1": ["100", "101"], "2": ["101"], "3": ["101"]}
    assert oct(mapping.stat().st_mode & 0o777) == "0o755" and oct((mapping / "1").stat().st_mode & 0o777) == "0o644"
    run(mapping, "epilog", job="100", gpus=None)  # the epilog does not need SLURM_JOB_GPUS
    assert files(mapping) == {"1": ["101"], "2": ["101"], "3": ["101"]}
    run(mapping, "epilog", job="101")
    assert files(mapping) == {} and sorted(os.listdir(str(mapping))) == []  # no lock or temporary file left


def test_prolog_is_idempotent_and_normalizes_gpu_ids(tmp_path):
    mapping = tmp_path / "map"
    run(mapping, "prolog", job="7", gpus="07,7")
    run(mapping, "prolog", job="7", gpus="7")
    assert files(mapping) == {"7": ["7"]}


@pytest.mark.parametrize(("context", "name", "expected"), (("prolog_slurmd", None, {"0": ["5"]}), ("epilog_slurmd", None, {}), (None, "50-dcgm-epilog", {})))
def test_mode_comes_from_slurm_script_context_or_the_file_name(tmp_path, context, name, expected):
    mapping = tmp_path / "map"
    run(mapping, "prolog", job="5", gpus="0")
    run(mapping, job="5", gpus="0", context=context, name=name, tmp_path=tmp_path)
    assert files(mapping) == expected


def test_epilog_keeps_mig_and_foreign_files_apart_from_the_job(tmp_path):
    mapping = tmp_path / "map"
    mapping.mkdir(mode=0o755)
    (mapping / "2.1").write_text("9\n5\n")
    (mapping / "notes.txt").write_text("5\n")
    run(mapping, "epilog", job="5")
    assert (mapping / "2.1").read_text() == "9\n" and (mapping / "notes.txt").read_text() == "5\n"


@pytest.mark.parametrize(("job", "gpus"), (("abc", "0"), ("1;rm", "0"), ("", "0"), ("100", "0;x"), ("100", "../0"), ("100", "3-1"), ("100", "0-5000"), ("100", "-1")))
def test_bad_input_writes_nothing_and_still_exits_zero(tmp_path, job, gpus):
    mapping = tmp_path / "map"
    run(mapping, "prolog", job=job, gpus=gpus)
    assert not mapping.exists() or files(mapping) == {}


def test_jobs_without_gpus_do_nothing(tmp_path):
    mapping = tmp_path / "map"
    run(mapping, "prolog", gpus="")
    assert not mapping.exists()


def test_unsafe_directories_are_refused(tmp_path):
    target = tmp_path / "real"
    target.mkdir()
    os.symlink(str(target), str(tmp_path / "link"))
    result = run(tmp_path / "link", "prolog")
    assert "symbolic link" in result.stderr or not list(target.iterdir())
    assert not list(target.iterdir())
    open_dir = tmp_path / "open"
    open_dir.mkdir()
    open_dir.chmod(0o777)
    run(open_dir, "prolog")
    assert not list(open_dir.iterdir())


def test_a_stale_lock_is_broken(tmp_path):
    mapping = tmp_path / "map"
    (mapping / ".lock").mkdir(parents=True)
    mapping.chmod(0o755)
    run(mapping, "prolog", job="3", gpus="0", lock_tries="2")  # waits ~0.4 s, not the default ~10 s, then breaks the lock
    assert files(mapping) == {"0": ["3"]} and not (mapping / ".lock").exists()


@pytest.mark.parametrize(("lock_tries", "used"), ((None, "50"), ("", "50"), ("0", "50"), ("-1", "50"), ("2x", "50"), ("$(echo 1)", "50"), ("7", "7")))
def test_lock_tries_takes_only_a_positive_number(lock_tries, used):
    lines = [line for line in SCRIPT.read_text().splitlines() if "LOCK_TRIES" in line and not line.startswith(("#", " "))]
    assert len(lines) == 2  # the assignment and its check, as the script runs them
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    if lock_tries is not None:
        env["DCGM_JOB_MAP_LOCK_TRIES"] = lock_tries
    result = subprocess.run([SHELL, "-c", "\n".join(lines + ['echo "$LOCK_TRIES"'])], env=env, stdout=subprocess.PIPE, universal_newlines=True)
    assert result.stdout.strip() == used
