## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make cd-release and cd-release-finish, with a local repository as the remote and stand-ins for gh and gpg."""

import os
import shutil
import subprocess  # nosec B404 - runs make on this repo, argv list
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TAG = "v0.9.20990101"
GH = """#!/bin/sh
echo "gh $*" >> "$STATE/calls"
case "$1 $2 $*" in
"run list"*"--commit"*) cat "$STATE/ci" ;;
"run list"*release-draft.yml*) cat "$STATE/draft-run" ;;
"run list"*release.yml*) echo 7 ;;
"run watch"*) exit "$(cat "$STATE/publishing")" ;;
"release view"*isDraft*) cat "$STATE/draft" ;;
"release view"*) echo "the draft's title" ;;
"release edit"*) echo false > "$STATE/draft" ;;
esac
"""
GPG = """#!/bin/sh
cat > /dev/null  # all of it, as gpg does: git takes a pipe closed early for a failure
case "$*" in
*--verify*) printf '\\n[GNUPG:] GOODSIG 0 t\\n'; exit 0 ;;
esac
printf '\n[GNUPG:] SIG_CREATED D 1 10 0\n' >&2
printf -- '-----BEGIN PGP SIGNATURE-----\\nx\\n-----END PGP SIGNATURE-----\\n'
"""

pytestmark = pytest.mark.skipif(not (shutil.which("make") and shutil.which("git")) or os.name == "nt", reason="needs make, git and sh")


class Release:
    """A remote with one release commit on develop, a clone to work in, and the state the gh stand-in reads."""

    def __init__(self, tmp_path):
        self.remote, self.state, bin_path = tmp_path / "remote", tmp_path / "state", tmp_path / "bin"
        for path in (self.remote / "qtop_py", self.state, bin_path):
            path.mkdir(parents=True)
        for name, text in (("gh", GH), ("gpg", GPG)):
            (bin_path / name).write_text(text)
            (bin_path / name).chmod(0o755)
        self.set(ci="CI: build: success", draft="true", publishing="0", **{"draft-run": "success"})
        config = {"user.name": "t", "user.email": "t@example.org", "gpg.program": str(bin_path / "gpg"), "gpg.format": "openpgp"}
        self.env = dict(os.environ, STATE=str(self.state), PATH="%s:%s" % (bin_path, os.environ["PATH"]), POLL_SECONDS="0", GIT_CONFIG_COUNT=str(len(config)))
        for index, (key, value) in enumerate(config.items()):
            self.env.update({"GIT_CONFIG_KEY_%d" % index: key, "GIT_CONFIG_VALUE_%d" % index: value})
        (self.remote / "qtop_py/__init__.py").write_text('__version__ = "%s"\n' % TAG[1:])
        for command in (["init", "-q"], ["checkout", "-q", "-b", "main"], ["commit", "-q", "--allow-empty", "-m", "old"], ["checkout", "-q", "-b", "develop"], ["add", "."]):
            self.git(*command)
        self.git("commit", "-q", "-m", "release")
        self.clone, self.mirror = tmp_path / "clone", tmp_path / "mirror"
        subprocess.run(["git", "init", "-q", "--bare", str(self.mirror)], check=True)  # nosec B603 B607
        subprocess.run(["git", "clone", "-q", str(self.remote), str(self.clone)], check=True)  # nosec B603 B607

    def set(self, **values):
        for name, value in values.items():
            (self.state / name).write_text(value + "\n")

    def git(self, *args):
        return subprocess.run(("git", "-C", str(self.remote)) + args, env=self.env, check=True, stdout=subprocess.PIPE, universal_newlines=True).stdout.strip()  # nosec B603

    def make(self, target, answer="", **variables):
        env = dict(self.env, GIT_DIR=str(self.clone / ".git"), RELEASE_REPO=str(self.remote), CICD_MIRROR=str(self.mirror), **variables)
        command = ["make", "-s", "--no-print-directory", target]
        done = subprocess.run(command, cwd=str(ROOT), env=env, input=answer, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, universal_newlines=True)  # nosec B603
        return done.returncode, done.stdout

    def published(self):
        calls = self.state / "calls"
        return calls.exists() and "gh release edit %s -R qtop/qtop --draft=false" % TAG in calls.read_text()

    def main_moved(self):
        return self.git("rev-parse", "main") == self.git("rev-parse", "develop")


@pytest.fixture
def release(tmp_path):
    return Release(tmp_path)


@pytest.mark.parametrize("ci", ("", "CI: build: success\nCI: coverage: in_progress", "CI: build: failure"), ids=("no-run", "running", "failed"))
def test_release_signs_nothing_until_ci_has_passed(release, ci):
    release.set(ci=ci)
    code, output = release.make("cd-release")
    assert code and "CI has not passed" in output and release.git("tag") == ""


def test_release_signs_and_pushes_the_tag_once(release):
    code, output = release.make("cd-release", CHECK="1")
    assert code == 0 and TAG + " on " in output and release.git("tag") == ""
    assert release.make("cd-release-sign")[0] == 0 and release.git("tag") == ""  # signs here only
    code, output = release.make("cd-release")  # pushes that very tag
    assert code == 0, output
    assert release.git("tag") == TAG and release.git("rev-parse", TAG + "^{commit}") == release.git("rev-parse", "develop")
    code, output = release.make("cd-release")
    assert code and "already on qtop/qtop" in output


def test_finish_publishes_only_on_yes_then_moves_main(release):
    assert "run make cd-release first" in release.make("cd-release-finish", "y\n")[1]
    assert release.make("cd-release")[0] == 0
    for answer in ("", "n\n"):
        code, output = release.make("cd-release-finish", answer)
        assert code and "nothing published" in output and not release.published() and not release.main_moved()
    code, output = release.make("cd-release-finish", "y\n")
    assert code == 0 and "the draft's title" in output and release.published() and release.main_moved(), output
    assert release.git("ls-remote", str(release.mirror), "refs/heads/main").split()[0] == release.git("rev-parse", "main")
    assert release.make("cd-release-finish")[0] == 0  # again: asks nothing, changes nothing
    shutil.rmtree(str(release.mirror))
    code, output = release.make("cd-release-finish")
    assert code == 0 and "WARNING: the release is out" in output


def test_finish_waits_for_the_release_run_and_leaves_main_when_publishing_fails(release):
    assert release.make("cd-release")[0] == 0
    release.set(**{"draft-run": "in_progress"})
    assert "not finished" in release.make("cd-release-finish", "y\n")[1] and not release.published()
    release.set(publishing="1", **{"draft-run": "failure"})
    code, output = release.make("cd-release-finish", "y\n")
    assert code and "WARNING: the release run FAILED" in output and "main stays" in output and not release.main_moved()
    release.set(publishing="0")  # after a rerun on the website
    assert release.make("cd-release-finish")[0] == 0 and release.main_moved()
