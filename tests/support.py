## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Helpers shared by several test modules: sample-backed plugin backends, tar archives and run_cli."""

import io
import json
import os
import subprocess
import sys
import tarfile
import time
from pathlib import Path

from qtop_py.core_api import BackendOptions

ROOT = Path(__file__).resolve().parents[1]


def sample_backend(cls, sample, traces, tmp_path=None, **replaced):
    """Return cls over the sample trace files (key -> name in sample), with any replaced trace written to tmp_path.

    A replacement is text, or any other value JSON-encoded.
    """
    paths = {key: str(sample / name) for key, name in traces.items()}
    for key, value in replaced.items():
        if value is not None:
            path = tmp_path / key
            path.write_text(value if isinstance(value, str) else json.dumps(value))
            paths[key] = str(path)
    return cls(paths, {}, BackendOptions())


def nodes_by_name(backend):
    """Return the backend's worker nodes keyed by domain name."""
    job_ids, _users, _states, queues = backend.get_jobs_info()
    return {node["domainname"]: node for node in backend.get_worker_nodes(job_ids, queues, None)}


def write_tar(path, members, mode="w"):
    """Write (name, text or bytes) members to a tar archive at path, in order."""
    with tarfile.open(str(path), mode) as archive:
        for name, data in members:
            data = data.encode() if isinstance(data, str) else data
            member = tarfile.TarInfo(name)
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))


def run_cli(tmp_path, module, *args, extra_env=None):
    env = os.environ.copy()
    env["HOME"] = str(tmp_path)
    env.pop("QTOP_SCHEDULER", None)
    # Keep the best-effort log/savepath fallback inside the test directory.
    env["QTOP_FALLBACK_DIR"] = str(tmp_path / "fallback")
    (tmp_path / "fallback").mkdir(exist_ok=True)
    env.update(extra_env or {})
    env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")

    return subprocess.run(
        [sys.executable, "-m", module, *args],
        cwd=str(ROOT),
        env=env,
        universal_newlines=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=10,
    )


def wait_until(condition, timeout=5.0):
    """Poll condition() every 10 ms until it is true or timeout seconds pass; return its last value.

    For waits on another process, which no clock injection reaches; the timeout only bounds a failure.
    """
    deadline = time.monotonic() + timeout
    while True:
        value = condition()
        if value or time.monotonic() >= deadline:
            return value
        time.sleep(0.01)
