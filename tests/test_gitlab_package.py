## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""GitLab's registry upload: a release keeps its version, a trial build carries its commit, and a refused upload fails."""

import http.server
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "cicd/cd/gitlab_package.sh"
pytestmark = [pytest.mark.checkout, pytest.mark.skipif(not (shutil.which("bash") and shutil.which("curl")), reason="needs bash and curl")]


@pytest.fixture
def registry():
    """Yield a local stand-in for GitLab's API, with the uploads it received and the status it answers."""

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            server.uploads[self.path] = (self.headers["JOB-TOKEN"], body)
            self.send_response(server.status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            """Stay silent."""

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    server.uploads, server.status = {}, 201
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def upload(tmp_path, registry, branch, sdists=("pkg-1.2.tar.gz",)):
    """Run the script on branch in a folder holding the sdists; return the finished process."""
    (tmp_path / "dist").mkdir()
    for name in sdists:
        (tmp_path / "dist" / name).write_bytes(b"sdist")
    env = {
        "PATH": "/usr/bin:/bin:/usr/local/bin",
        "CI_API_V4_URL": "http://127.0.0.1:%d/api/v4" % registry.server_address[1],
        "CI_PROJECT_ID": "7",
        "CI_PROJECT_NAME": "pkg",
        "CI_DEFAULT_BRANCH": "develop",
        "CI_COMMIT_BRANCH": branch,
        "CI_COMMIT_SHORT_SHA": "abc12345",
        "CI_JOB_TOKEN": "t0ken",
    }
    command = ["bash", str(SCRIPT)] + ["dist/" + name for name in sdists]
    return subprocess.run(command, cwd=str(tmp_path), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)


@pytest.mark.parametrize("branch, version", [("main", "1.2"), ("develop", "1.2-abc12345")])
def test_the_version_tells_a_release_from_a_trial(tmp_path, registry, branch, version):
    done = upload(tmp_path, registry, branch)
    assert done.returncode == 0, done.stdout
    assert registry.uploads == {"/api/v4/projects/7/packages/generic/pkg/%s/pkg-1.2.tar.gz" % version: ("t0ken", b"sdist")}
    assert "t0ken" not in done.stdout


def test_a_refused_upload_fails_the_job(tmp_path, registry):
    registry.status = 403
    assert upload(tmp_path, registry, "main").returncode != 0


@pytest.mark.parametrize("sdists", [(), ("pkg-1.2.tar.gz", "pkg-1.3.tar.gz")])
def test_anything_but_one_sdist_is_refused(tmp_path, registry, sdists):
    done = upload(tmp_path, registry, "main", sdists)
    assert done.returncode == 1 and "expected one sdist" in done.stdout
    assert not registry.uploads
