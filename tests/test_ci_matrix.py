## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import re
import shutil
import subprocess
from collections import Counter
from itertools import product
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from typing import Final

import yaml

pytestmark = pytest.mark.checkout
ROOT: "Final" = Path(__file__).resolve().parents[1]
MAKEFILE = "\n".join((ROOT / name).read_text(encoding="utf-8") for name in ("Makefile", "cicd/cicd.mk"))
FIELDS: "Final" = ("image", "family", "pkgs", "pybin", "target", "tier")
DEFAULTS: "Final" = {"pkgs": "-", "pybin": "python3", "target": "ci"}
TIERS: "Final" = ("core", "wide")  # GitHub: nightly-<tier>.yml; GitLab: job nightly-<tier>


def lane_counts(github, gitlab):
    """Return lane multisets per tier, retaining duplicate lanes."""
    gh = Counter(tuple(dict(DEFAULTS, tier=tier, **lane)[field] for field in FIELDS) for tier in TIERS for lane in github[tier]["jobs"]["lane"]["strategy"]["matrix"]["include"])
    gl = Counter()
    for tier in TIERS:
        for row in gitlab["nightly-" + tier]["parallel"]["matrix"]:
            values = dict(DEFAULTS, tier=tier, **{key.lower(): value for key, value in row.items()})
            axes = [value if isinstance(value, list) else [value] for value in (values[field] for field in FIELDS)]
            gl.update(product(*axes))
    return gh, gl


def read_matrices():
    """Read provider documents with the developer-only safe YAML loader."""

    def load(path):
        return yaml.safe_load((ROOT / path).read_text())

    return {tier: load(".github/workflows/nightly-%s.yml" % tier) for tier in TIERS}, load("cicd/ci/nightly-matrix.gitlab-ci.yml")


def test_committed_nightly_matrices_match():
    github, gitlab = lane_counts(*read_matrices())
    assert github and github == gitlab
    assert sum(1 for lane in github.elements() if lane[-1] == "core") == 8


def test_only_wide_lanes_may_fail_without_failing_their_run():
    github, gitlab = read_matrices()
    assert all("continue-on-error" not in job for workflow in github.values() for job in workflow["jobs"].values())
    assert gitlab["nightly-wide"]["allow_failure"] is True and "allow_failure" not in gitlab["nightly-core"]


def make_prerequisites(target):
    """Return the prerequisite targets of a double-colon Makefile rule."""
    for line in MAKEFILE.splitlines():
        if line.startswith(target + "::"):
            return line.split("::", 1)[1].split("##", 1)[0].split()
    raise AssertionError("Makefile has no %s:: rule" % target)


def make_variable(name):
    """Return the words of a simple Makefile variable assignment."""
    return re.search(r"^%s \??= (.*)$" % name, MAKEFILE, re.M).group(1).split()


def make_recipe(target):
    """Return the words of a double-colon Makefile rule's recipe lines."""
    lines = MAKEFILE.splitlines()
    start = next(index for index, line in enumerate(lines) if line.startswith(target + "::"))
    recipe = []
    for line in lines[start + 1 :]:
        if not line.startswith("\t"):
            break
        recipe += line.split()
    return recipe


def test_every_make_target_ci_calls_exists():
    files = [ROOT / ".gitlab-ci.yml", *(ROOT / ".github/workflows").glob("*.yml"), *(ROOT / "cicd").rglob("*.yml"), ROOT / "cicd/ci/scripts/matrix_lane.sh"]
    calls = [call for path in files for call in re.findall(r"^[ -]*(?:run: |retry )?make ([^|&;'\n]*)|^ *checks: '([^']*)", path.read_text(encoding="utf-8"), re.M)]
    called = {word for call in calls for word in re.sub(r'\S+="[^"]*"', "", " ".join(call)).split() if re.fullmatch(r"[a-z][a-z0-9-]*", word)}
    assert {"dev-live-schedulers", "ci-nightly", "dev-coverage-fuzz", "cd-verify-attestations"} <= called  # one of each form
    assert called - set(re.findall(r"^([a-z][a-z0-9-]*)::", MAKEFILE, re.M)) == set()


def test_ci_files_run_tools_through_make():
    files = [ROOT / ".gitlab-ci.yml", *(ROOT / ".github/workflows").glob("*.yml"), *(ROOT / "cicd").rglob("*.yml")]
    direct = [(path.name, line.strip()) for path in files for line in path.read_text(encoding="utf-8").splitlines() if re.search(r"^[^#]*python\S* +(-m +)?(tools|cicd)\b", line)]
    assert direct == [("build.yml", "- run: python tools/smoke_cli.py  # as make ci-smoke; native Windows has no make")]


def test_workflow_names_tell_ci_from_cd():
    names = {path.name: yaml.safe_load(path.read_text())["name"] for path in (ROOT / ".github/workflows").glob("*.yml")}
    assert all(name.startswith(("CI: ", "CD: ")) for name in names.values()), names
    # PyPI, TestPyPI and the signature checks know these files by name (docs/ci-structure.md#ci-and-cd-workflows).
    assert {path for path, name in names.items() if name.startswith("CD: ")} == {"attest.yml", "release-draft.yml", "release.yml"}


def test_every_job_has_a_time_limit():
    """A hung job would otherwise hold a runner for GitHub's six hours."""
    jobs = {(path.name, name): job for path in (ROOT / ".github/workflows").glob("*.yml") for name, job in yaml.safe_load(path.read_text())["jobs"].items()}
    assert not [key for key, job in jobs.items() if "uses" not in job and "timeout-minutes" not in job]  # a called workflow limits its own jobs


def test_scheduled_nightly_runs_test_develop():
    """GitHub schedules main, which only moves at releases; scheduled runs check out develop instead."""
    github, _ = read_matrices()
    checkouts = [step for workflow in github.values() for job in workflow["jobs"].values() for step in job["steps"] if step.get("uses", "").startswith("actions/checkout")]
    assert checkouts and all(step["with"]["ref"] == "${{ github.event_name == 'schedule' && 'develop' || '' }}" for step in checkouts)


def test_pull_requests_run_the_core_debian_lane_on_both_forges():
    """Most nightly failures came from lane conditions (root, distro toolchain); PRs now run one such lane."""
    github, _ = read_matrices()
    lane = next(lane for lane in github["core"]["jobs"]["lane"]["strategy"]["matrix"]["include"] if lane["image"] == "debian:bookworm")
    command = "bash cicd/ci/scripts/matrix_lane.sh %s %s %s %s" % tuple(dict(DEFAULTS, **lane)[field] for field in ("family", "pkgs", "pybin", "target"))
    jobs = yaml.safe_load((ROOT / ".github/workflows/build.yml").read_text())["jobs"]
    build = jobs["nightly-lane"]
    assert build["container"].startswith("debian:bookworm@sha256:") and command in [step.get("run") for step in build["steps"]]
    merge_request = yaml.safe_load((ROOT / "cicd/ci/test.gitlab-ci.yml").read_text())
    assert merge_request["schema-compat"]["image"] == jobs["schema-compat"]["container"]
    # GitLab may mirror main alone: each comparison works out its base the same way, never from a stale develop.
    bases = [[line for line in merge_request[job]["before_script"] if "CI_COMMIT_BEFORE_SHA" in line] for job in ("modern-python", "state-compat", "schema-compat")]
    assert len(bases[0]) == 1 and bases[0] == bases[1] == bases[2]
    gitlab = merge_request["nightly-lane"]
    assert gitlab["image"] == build["container"] and gitlab["script"] == [command]


def test_pull_request_lanes_do_not_retry_but_nightlies_do():
    """Nightly lanes retry flakes; the PR lanes on both forges must still fail on the first error."""
    build = yaml.safe_load((ROOT / ".github/workflows/build.yml").read_text())["jobs"]["nightly-lane"]
    lane_step = next(step for step in build["steps"] if "matrix_lane.sh" in step.get("run", ""))
    assert lane_step["env"]["LANE_RETRIES"] == "0"
    assert yaml.safe_load((ROOT / "cicd/ci/test.gitlab-ci.yml").read_text())["nightly-lane"]["variables"]["LANE_RETRIES"] == "0"
    assert 'LANE_RETRIES="${LANE_RETRIES:-2}"' in (ROOT / "cicd/ci/scripts/retry.sh").read_text()


def run_retry(script, **env):
    """Source cicd/ci/scripts/retry.sh with sleep stubbed out, then run script in bash."""
    stub = "sleep() { :; }; source cicd/ci/scripts/retry.sh; " + script
    return subprocess.run(["bash", "-c", stub], cwd=str(ROOT), env=dict(env, PATH="/usr/bin:/bin"), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)


@pytest.mark.skipif(shutil.which("bash") is None, reason="lane scripts need bash")
@pytest.mark.parametrize("failures, retries, succeeds", ((0, "2", True), (2, "2", True), (3, "2", False), (1, "0", False)))
def test_retry_reruns_failed_gates_with_a_dotted_wait(tmp_path, failures, retries, succeeds):
    counter = tmp_path / "attempts"
    flaky = "flaky() { n=$(( $(cat %s 2>/dev/null || echo 0) + 1 )); echo $n > %s; [ $n -gt %d ]; }; retry flaky" % (counter, counter, failures)
    result = run_retry(flaky, LANE_RETRIES=retries, LANE_RETRY_WAIT="12")
    attempts = min(failures + 1, int(retries) + 1)
    assert (result.returncode == 0) is succeeds
    assert int(counter.read_text()) == attempts
    waits = attempts - 1 if succeeds else int(retries)
    assert result.stdout == "..........\n..\n" * waits
    assert ("giving up after %d attempts" % attempts in result.stderr) is not succeeds


@pytest.mark.skipif(shutil.which("bash") is None, reason="lane scripts need bash")
def test_retry_keeps_the_exit_code_and_annotates_github_retries():
    result = run_retry("retry sh -c 'exit 7'", LANE_RETRIES="1", LANE_RETRY_WAIT="10", GITHUB_ACTIONS="true")
    assert result.returncode == 7
    assert result.stdout.count("::warning title=lane retry::") == 1 and ".........." in result.stdout


def test_both_forges_split_pre_pr_and_run_every_check_once():
    def workflow(name):
        return yaml.safe_load((ROOT / ".github/workflows" / name).read_text())

    lanes = workflow("build.yml")["jobs"]["modern-python"]["strategy"]["matrix"]["include"]
    build_checks = next(lane["checks"].split() for lane in lanes if lane["python-version"] == "3.12.3")
    coverage_runs = [step["run"] for step in workflow("coverage.yml")["jobs"]["coverage"]["steps"] if "run" in step]
    assert "make ci-coverage-xml PYTHON=python" in coverage_runs
    assert "coverage" in make_prerequisites("ci-coverage-xml")
    assert Counter(build_checks + ["coverage"]) == Counter(make_prerequisites("pre-pr"))
    gitlab = yaml.safe_load((ROOT / "cicd/ci/test.gitlab-ci.yml").read_text())
    assert gitlab["modern-python"]["script"] == ["make %s PYTHON=python" % " ".join(build_checks)]
    assert gitlab["coverage"]["script"] == ["make ci-coverage-xml PYTHON=python"]
    github_python = next(step["with"]["python-version"] for step in workflow("coverage.yml")["jobs"]["coverage"]["steps"] if "setup-python" in step.get("uses", ""))
    assert gitlab["coverage"]["image"] == "python:%s-bookworm" % github_python


@pytest.mark.parametrize("change", ("missing", "duplicate", "tier", "target"))
def test_nightly_matrix_drift_is_detected(change):
    github, gitlab = read_matrices()
    lanes = github["core"]["jobs"]["lane"]["strategy"]["matrix"]["include"]
    if change == "missing":
        lanes.pop()
    elif change == "duplicate":
        lanes.append(lanes[0].copy())
    elif change == "tier":
        github["wide"]["jobs"]["lane"]["strategy"]["matrix"]["include"].append(lanes.pop())
    else:
        lanes[0]["target"] = "compat-py36"
    gh, gl = lane_counts(github, gitlab)
    assert gh != gl


def test_attested_sbom_keeps_the_serial_number_attest_sbom_requires():
    """actions/attest rejects CycloneDX without serialNumber, which --output-reproducible omits."""
    assert "--output-reproducible" not in make_recipe("cd-sbom")
    assert "--output-format JSON" in " ".join(make_recipe("cd-sbom"))


def test_release_attests_the_published_distributions_and_their_sbom():
    workflow = yaml.safe_load((ROOT / ".github/workflows/release-draft.yml").read_text())
    jobs = workflow["jobs"]
    published = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())["jobs"]
    signer = yaml.safe_load((ROOT / ".github/workflows/attest.yml").read_text())["jobs"]
    steps = signer["attest"]["steps"]
    every_job = list(jobs.values()) + list(published.values()) + list(signer.values())
    positions = {step.get("id") or step.get("name") or step.get("run", "")[:40]: index for index, step in enumerate(steps)}
    attest = {step["uses"].split("@")[0]: step for step in steps if step.get("uses", "").startswith("actions/attest")}
    # Only build writes dist/ (with the build set alone); verify, which cannot sign, installs no CI tool either.
    assert [step["run"] for step in signer["build"]["steps"] if "make" in step.get("run", "")] == ["make cd-release-tag-check build PYTHON=python"]
    assert make_recipe("build-deps")[-4:] == ["--require-hashes", "--only-binary=:all:", "-r", "requirements-build.txt"]
    # verify first rebuilds the wheel, dated by the commit, before anything else can touch the tree.
    assert [step["run"] for step in signer["verify"]["steps"] if "make" in step.get("run", "")] == [
        "make cd-rebuild-check PYTHON=python",
        "make cd-release-check PYTHON=build/build-venv/bin/python",
        "make build-deps cd-sbom cd-sbom-build cd-release-cast PYTHON=python",
    ]
    assert '$(SOURCE_DATE_EPOCH),SOURCE_DATE_EPOCH="$(SOURCE_DATE_EPOCH)")' in make_recipe("build") and "cmp" in make_recipe("cd-rebuild-check")
    assert signer["build"]["permissions"] == signer["verify"]["permissions"] == {"contents": "read"}
    # SLSA Build L3: the reusable attest.yml, the verified signer, also builds, and takes nothing from its caller.
    # Its signing job signs only what build and verify hashed, and runs no project code: no checkout, make or pip.
    assert jobs["attest"]["uses"] == "./.github/workflows/attest.yml"
    assert not {"with", "secrets"} & set(jobs["attest"]) and signer["attest"]["needs"] == ["build", "verify"]
    assert {name for name, job in signer.items() if "id-token" in job["permissions"]} == {"attest"}
    makefile = MAKEFILE
    assert "ATTEST_SIGNER ?= $(CICD_REPO)/.github/workflows/attest.yml" in makefile
    # Consumers and the release reject self-hosted signers; the release also binds its own tag.
    assert "--deny-self-hosted-runners" in makefile.split("ATTEST_CHECKS = ", 1)[1].splitlines()[0]
    assert all("$(ATTEST_CHECKS)" in make_recipe(target) for target in ("cd-verify-attestations", "cd-verify-attestations-offline"))
    # The draft's files are verified like that before they are attached, by the job that attaches them.
    verified = next(step["run"] for step in jobs["release-assets"]["steps"] if "run" in step)
    for part in ("--deny-self-hosted-runners", '--source-ref "$GITHUB_REF"', '--signer-workflow "$GITHUB_REPOSITORY/.github/workflows/attest.yml"'):
        assert part in verified
    assert "https://slsa.dev/provenance/v1 https://cyclonedx.org/bom" in verified and "gh release" not in verified
    assert all("timeout-minutes" in job for job in every_job if "steps" in job)
    assert positions["Check the digests of the build and verify jobs"] < positions["provenance"] < positions["sbom-attestation"]
    assert not any("checkout" in step.get("uses", "") or re.search(r"\b(make|pip|python3?)\b", step.get("run", "")) for step in steps)
    assert set(attest) == {"actions/attest-build-provenance", "actions/attest"}
    assert all(step["with"]["subject-path"] == "dist/*" for step in attest.values())
    assert attest["actions/attest"]["with"]["sbom-path"] == "artifacts/sbom/qtop.cdx.json"
    assert "SBOM_DIR ?= artifacts/sbom" in MAKEFILE
    assert jobs["attest"]["permissions"] == signer["attest"]["permissions"] == {"contents": "read", "id-token": "write", "attestations": "write"}
    assert published["verify-published"]["needs"] == "publish" and published["verify-published"]["permissions"] == {}
    assert "--require-hashes -r pinned.txt" in published["verify-published"]["steps"][-1]["run"]  # Scorecard Pinned-Dependencies
    assert jobs["release-assets"]["permissions"] == {"contents": "write", "attestations": "read"}
    # The release recording is made in verify, where project code runs read-only; release-assets only attaches it.
    assert not any("make " in step.get("run", "") for step in jobs["release-assets"]["steps"])
    assert jobs["release-assets"]["needs"] == ["attest", "notes"]
    # A published release is immutable: its files join the draft, and publishing uploads those very files, once verified.
    assert workflow[True] == {"push": {"tags": ["v*"]}} and "--draft" in jobs["release-assets"]["steps"][-1]["run"]
    signed = next(step["run"] for step in published["signed-files"]["steps"] if "run" in step)
    assert signed.index("gh release download") < signed.index("make cd-verify-attestations") and 'ATTEST_SOURCE_REF="$GITHUB_REF"' in signed
    assert published["publish"]["needs"] == "signed-files" and published["publish"]["permissions"] == {"id-token": "write"}
    assert not any("gh release upload" in step.get("run", "") for job in published.values() for step in job["steps"])
    # The offline recipe reads the bundles under the names the release attaches them as.
    assets = next(step["run"] for step in steps if "artifacts/release-assets" in step.get("run", ""))
    offline = " ".join(make_recipe("cd-verify-attestations-offline")).replace("$(CICD_DIST)", "qtop")
    for name in ("qtop-provenance.intoto.jsonl", "qtop-sbom.intoto.jsonl"):
        assert name in assets and name in offline
    assert "qtop-release-evidence.json" in assets and "qtop.cdx.json" in assets and "ci.cdx.json" in assets
    for job in every_job:
        for step in job.get("steps", []):
            if "uses" in step:
                assert len(step["uses"].split("@")[1]) == 40, "pin %s to a commit SHA" % step["uses"]


def test_testpypi_rehearses_the_signed_files_and_holds_nothing_up():
    jobs = yaml.safe_load((ROOT / ".github/workflows/release-draft.yml").read_text())["jobs"]
    published = yaml.safe_load((ROOT / ".github/workflows/release.yml").read_text())["jobs"]
    rehearsal, upload = jobs["testpypi"]["steps"][-1], published["publish"]["steps"][-1]
    assert rehearsal["uses"] == upload["uses"] and rehearsal["with"]["repository-url"] == "https://test.pypi.org/legacy/"
    assert jobs["testpypi"]["needs"] == "attest" and jobs["testpypi"]["permissions"] == {"id-token": "write"}
    assert jobs["testpypi-install"]["permissions"] == {}
    assert [name for name, job in jobs.items() if "testpypi" in job.get("needs", [])] == ["testpypi-install"]


def test_release_signs_and_publishes_only_after_the_core_matrix_passes_on_its_tag():
    def workflow(name):
        return yaml.safe_load((ROOT / ".github/workflows" / name).read_text())

    jobs = workflow("release-draft.yml")["jobs"]
    assert jobs["core-matrix"]["uses"] == "./.github/workflows/nightly-core.yml"
    assert "workflow_call" in workflow("nightly-core.yml")[True]  # YAML 1.1 reads the key "on" as true
    assert jobs["core-matrix"]["permissions"] == {"contents": "read"}
    # attest.yml builds, inventories and signs: only once no matrix image is running.
    assert jobs["attest"]["needs"] == "core-matrix"
    assert "make ci-quick-fixture-soak PYTHON=python" in [step.get("run") for step in workflow("nightly-core.yml")["jobs"]["quick-fixture-soak"]["steps"]]
    # No condition may let a job run past a failed one, and no lane may fail quietly; the first one keeps forks out.
    others = list(workflow("release.yml")["jobs"].values()) + list(workflow("attest.yml")["jobs"].values())
    only_upstream = {jobs["core-matrix"].pop("if")}
    assert only_upstream == {"github.repository == 'qtop/qtop'"}
    assert not any("if" in job or "continue-on-error" in job for job in list(jobs.values()) + others)


def test_no_job_that_can_edit_a_release_runs_project_code():
    jobs = yaml.safe_load((ROOT / ".github/workflows/release-draft.yml").read_text())["jobs"]
    writers = [job for job in jobs.values() if job["permissions"].get("contents") == "write"]
    assert writers == [jobs["release-assets"]] and set(writers[0]["needs"]) == {"attest", "notes"}
    assert not any("checkout" in step.get("uses", "") or "make " in step.get("run", "") for step in writers[0]["steps"])
    assert jobs["notes"]["permissions"] == {"contents": "read", "pull-requests": "read"}


def test_nothing_in_cicd_names_the_project():
    """cicd/ can move to a repository of its own: the Makefile and .gitlab-ci.yml pass this project's names in."""
    paths = [path for path in (ROOT / "cicd").rglob("*") if path.is_file() and path.suffix != ".pyc"]
    lines = [(path.relative_to(ROOT).as_posix(), line) for path in paths for line in path.read_text(encoding="utf-8").splitlines()]
    header = re.compile(r"## (Copyright \(c\) \d{4} qtop contributors|qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop)")
    assert paths and [(path, line) for path, line in lines if "qtop" in line.lower() and not header.fullmatch(line)] == []
    assert "include cicd/cicd.mk" in MAKEFILE


def test_baseline_consumers_pin_one_immutable_build_on_both_forges():
    """GitHub and GitLab Python 3.6 jobs run the same BASELINE build by digest; no job follows a moving tag."""
    consumers = make_variable("BASELINE_CONSUMERS")
    refs = re.findall(r"ghcr\.io/qtop/qtop-baseline\S*", "".join((ROOT / path).read_text() for path in consumers))
    assert len(refs) == 3 and len(set(refs)) == 1, refs
    assert re.fullmatch(r"ghcr\.io/qtop/qtop-baseline:\d{8}-\d{4}@sha256:[0-9a-f]{64}", refs[0])
    assert {".github/workflows/build.yml", ".gitlab-ci.yml"} == set(consumers)
    gitlab = [yaml.safe_load((ROOT / "cicd/ci" / name).read_text()) for name in ("build.gitlab-ci.yml", "test.gitlab-ci.yml")]
    assert [job["image"]["name"] for jobs in gitlab for name, job in jobs.items() if name.startswith("almalinux-python36")] == ["$PY36_IMAGE"] * 2
    assert "imagetools" not in (ROOT / ".github/workflows/baseline-image.yml").read_text()
    pin = " ".join(make_recipe("ci-baseline-pin"))
    assert "gh attestation verify 'oci://$(BASELINE)'" in pin and "/.github/workflows/baseline-image.yml'" in pin


def test_live_scheduler_images_are_pinned_in_dockerfiles_that_dependabot_updates():
    """Each LIVE_DIR/<scheduler>.sh has a Dockerfile with a digest; the Makefile holds none."""
    (live,) = make_variable("LIVE_DIR")
    schedulers = {path.stem for path in (ROOT / live).glob("*.sh")} - {"run"}
    pins = {path.stem: path.read_text() for path in (ROOT / live).glob("*.Dockerfile")}
    assert set(pins) == schedulers
    assert all(re.search(r"^FROM \S+:\S+@sha256:[0-9a-f]{64}$", text, re.M) for text in pins.values())
    assert not re.search(r"sha256:[0-9a-f]{64}", MAKEFILE)
    assert schedulers and "/%s]" % live in (ROOT / ".github/dependabot.yml").read_text()


def test_dependabot_moves_all_pins_in_one_monthly_pull_request():
    config = yaml.safe_load((ROOT / ".github/dependabot.yml").read_text())
    (name, group), *others = config["multi-ecosystem-groups"].items()
    assert not others and group["schedule"] == {"interval": "monthly"} and group["target-branch"] == "develop"
    assert {(entry["multi-ecosystem-group"], entry["cooldown"]["default-days"]) for entry in config["updates"]} == {(name, 21)}


def test_readme_states_the_enforced_coverage_floors():
    floors = re.findall(r"^COVERAGE(?:_BRANCH)?_MIN \?= (\d+)$", MAKEFILE, re.M)
    assert "less than %s%% of statements or %s%% of branches" % tuple(floors) in (ROOT / "README.md").read_text(encoding="utf-8")


def test_gitlab_starts_pipelines_only_for_main_and_develop():
    """The mirror brings every branch and tag; one pipeline each would use up the month's free minutes at once."""
    rules = yaml.safe_load((ROOT / ".gitlab-ci.yml").read_text(encoding="utf-8"))["workflow"]["rules"]
    assert [rule["if"] for rule in rules] == ["$CI_PIPELINE_SOURCE =~ /^(schedule|web)$/", '$CI_COMMIT_BRANCH == "main" || $CI_COMMIT_BRANCH == "develop"']
