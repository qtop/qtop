# CI structure

qtop's GitLab pipeline follows the layout of
[pvgis](https://code.europa.eu/pvgis/pvgis/): a thin root `.gitlab-ci.yml`
holding only shared defaults (`image`, `variables`, `stages`) and one
`include: local:` line per concern, with the actual jobs living in
per-concern child files under `cicd/ci/`. CI-only helper scripts go to
`cicd/ci/scripts/`. GitLab-side templates (merge requests) live under `.gitlab/`,
mirroring `.github/`.

```
.gitlab-ci.yml              # root: defaults + stages + includes, no jobs
cicd/
  cicd.mk                   # build, SBOM, attestation, release and baseline targets, project-neutral
  ci/
    test.gitlab-ci.yml      # test concern: modern python + py3.6/rhel8 gate
    build.gitlab-ci.yml     # build concern: sdist/wheel, package registry
    scripts/                # CI-only helpers (never on the runtime path)
  cd/                       # release tools: version metadata, notes, tag audit, signing
.gitlab/
  merge_request_templates/  # mirrors .github/PULL_REQUEST_TEMPLATE.md
```

## The Makefile contract

Project-owned test, build, coverage, and reporting logic lives in Makefile
targets, `tools/`, or `cicd/ci/scripts/`, called by thin platform wrappers. Provider
setup, permissions, artifacts, and publishing stay in platform configuration.
CodeQL's initialization/analysis actions, Scorecard's restricted publishing
action and GitLab CLI entry point, the `dependency-audit` step's osv-scanner
action, and included GitLab security analyzers are explicit provider-native
exceptions. The targets any Python project could reuse live in `cicd/cicd.mk`,
which the Makefile includes after setting `CICD_PACKAGE`, `CICD_DIST`,
`CICD_REPO` and the baseline image. Scorecard's branch scan uses the shared
`make ci-scorecard-scan` target. These exceptions do not permit duplicating qtop's
own validation logic in YAML: `tests/test_ci_matrix.py` allows one direct call of a
script in `tools/`, the smoke test on native Windows, which has no `make`.
The weekly `CI: OSPS baseline` workflow is GitHub-only because its OSPS
Baseline controls read GitHub repository settings; it calls the shared
`make ci-osps-audit` target and is report-only (see
[OpenSSF readiness](OpenSSF/openssf-readiness.md#osps-baseline-audit)).
Codacy analyses `qtop_py/` and the CI configuration; `.codacy.yml` excludes
`tests/`, `tools/` and `cicd/cd/`, harnesses that run subprocesses and use fixture paths by
design and are covered by ruff, CodeQL and the gates above. Runtime findings left
by design carry `# nosec <rule> - reason` (and `nosemgrep` where Semgrep also
matches) at the line; Bandit reports none in `qtop_py/` (Bandit 1.9.4, since 0.9.20261129,
when `qtop_py/testing.py` stopped using `assert`). Two kinds of Codacy
finding stay by design and are marked in Codacy rather than changed:
`defusedxml` for the SGE parser, which rejects every DTD and keeps qtop free of
runtime dependencies, and `id-token: write` in `release.yml` and `scorecard.yml`,
an OIDC permission (PyPI trusted publishing, Scorecard publishing), not a
stored token. Its report that `AGENTS.md` cites a missing `CONTRIBUTING.md` is
wrong: the file is at the repository root.

`make pre-pr` combines coverage (including the full pytest/Hypothesis suite),
scheduler samples, deterministic and Atheris fuzzing, lint/format, and type
checks. It requires Linux x86-64 CPython 3.12 with `make ci-deps` installed and
runs pytest once. Both forges split it in two jobs that run side by side: `coverage`
runs `make ci-coverage-xml` on Python 3.15, whose `sys.monitoring` makes measuring
cheap, and `modern-python` runs the other `pre-pr` prerequisites on 3.12. On GitHub
`coverage` is a workflow of its own, so the `CI: coverage` badge reports only that gate.
`tests/test_ci_matrix.py` fails if either split drifts from `pre-pr`.
GitLab emits its Ruff code-quality report in `after_script`, including on
validation failures. `make ci` remains the portable shared test gate, run by the
nightly lanes; the coverage run is also the Python 3.15 suite.

| Concern | Makefile target | GitHub Actions | GitLab CI |
|---|---|---|---|
| Primary PR validation | the parts of `make pre-pr` | `.github/workflows/build.yml` (`modern-python`, all but coverage) | `cicd/ci/test.gitlab-ci.yml` (`modern-python`, likewise) |
| Coverage gate and Cobertura | `make ci-coverage-xml` | `.github/workflows/coverage.yml` | `cicd/ci/test.gitlab-ci.yml` (`coverage`) |
| Python 3.6 / RHEL8 floor | `make compat-py36` | `.github/workflows/build.yml` (`almalinux-python36`) | `cicd/ci/test.gitlab-ci.yml` (`almalinux-python36`) |
| Validated package build | `make ci-github-build` / `make ci-gitlab-build` | `.github/workflows/build.yml` (`build`) | `cicd/ci/build.gitlab-ci.yml` (`build`) |

Both build entry points use `make cd-validated-build`: build into `DIST_DIR`
(default `dist/`), then run `make cd-release-check` on exactly one sdist and one
wheel. Use a fresh directory; extra or stale distributions fail validation.
The checker installs the supplied wheel and a wheel rebuilt from the
supplied sdist in separate disposable environments, outside the checkout import
path. It checks version metadata, entry points, bundled defaults, help, demo and
committed PBS/OAR/SGE/Slurm samples, and reports unchanged input SHA-256 digests.
Rebuilding the sdist uses the current pinned backend without dependency downloads.
The original release files are never replaced by that rebuild.
`make cd-rebuild-check` builds the wheel and the sdist again from the commit and compares
the bytes: `SOURCE_DATE_EPOCH` defaults to the commit time. As setuptools records the
builder's name and the time of the build in the sdist, `make build` repacks it without them
(`cicd/cd/repack_sdist.py`). The release `verify` job runs the check on a second runner,
before any CI tool. To check a release from PyPI, put its wheel and sdist in a fresh
`DIST_DIR` and run the target in a clean checkout of its tag with umask 022 and the
release's Python (3.12.3; another zlib may compress differently). Tags before
v0.9.20261224 compare the wheel only, those before v0.9.20261211 nothing.
Then `make cd-sbom cd-sbom-build` writes CycloneDX SBOMs of the installed wheel and of
the build environment to `artifacts/sbom/`, kept as build artifacts; see
[supply-chain-sbom.md](OpenSSF/supply-chain-sbom.md).

The GitHub release workflow already calls `make ci-github-build`, so validation must
pass before its artifact upload and downstream PyPI publishing job. GitLab's build
job uses the same gate. This does not verify PyPI account configuration, successful
publication or every supported interpreter on the exact release files.

```sh
make cd-validated-build                    # build and validate dist/
make cd-release-check DIST_DIR=/path/to/dist # validate an existing pair; leave its files unchanged
```

When the coverage gate passes, it produces a Cobertura report. GitHub stores it as
a workflow artifact, while GitLab reads the percentage and report natively.
Neither path requires an external coverage service.

GitLab draws the coverage history under Analyze > Repository analytics, one value a day and
branch, and records it only when the whole pipeline passes. The page opens on the default
branch, `main`, which moves at releases; pick a sprint branch there to follow one.

### BASELINE image

BASELINE is `almalinux:8` with `make`, `findutils` and `python36` preinstalled
(`cicd/ci/baseline/Dockerfile`), so the Python 3.6 jobs `almalinux-python36` and
`almalinux-python36-install` run no `dnf` (about 25 s each) and a slow mirror can
break only the image rebuild, never a push. Both platforms run the same public
build, pinned as `ghcr.io/qtop/qtop-baseline:YYYYMMDD-HHMM@sha256:<digest>` in
`build.yml` and `.gitlab-ci.yml` (a test keeps the three in step); the digest
decides what runs, the date tag only names it. GitLab runs it as root, which owns
its checkout, and GitHub as the image's user 1001, the runner's own UID.

`.github/workflows/baseline-image.yml` builds a candidate weekly, on `develop`
changes to `cicd/ci/baseline/`, or by hand: `almalinux:8` (pinned by digest, bumped by
Dependabot) upgraded to the latest AlmaLinux 8 errata. `make ci-baseline-build
BASELINE=<name>:<tag>` is the same build anywhere (`DOCKER=podman` works too). Each candidate gets a new
date tag that is never moved and a provenance attestation
(`gh attestation verify oci://<tag@digest> -R qtop/qtop`). Before that,
`make ci-baseline-check` writes its RPM manifest (also a run artifact), diffs it
against the pinned build and fails on pending AlmaLinux security advisories; the
pinned build's own pending advisories are a warning. `make compat-py36` then runs
in the candidate, and the run summary prints the command that adopts it.

Adoption is a reviewed pull request, by hand: `make ci-baseline-pin
BASELINE=<tag@digest>` first verifies that `baseline-image.yml` attested that
digest on a GitHub-hosted runner (needs `gh`; `BASELINE_ATTESTED=no` only for
builds from before attestations), then rewrites all three references, and that pull request's CI
runs both Python 3.6 jobs on the candidate (GitLab's run when the branch is
mirrored there). Rollback is the same command with an earlier date tag and digest
from the package's versions, or reverting the bump commit; keep the versions
that recent releases pinned. No job follows a moving tag, so a candidate that is
never adopted changes nothing, and `make ci-baseline-check` re-derives the manifest
and advisories of any pinned digest at any time.

The nightly `almalinux:8` lanes still install `python36` with `dnf` on a fresh
image, so a Python 3.6 package change in AlmaLinux 8 shows up there even before
an adoption.

### CI and CD workflows

A GitHub workflow's `name` starts with `CI: ` or `CD: `; a test checks it. CD is what a release tag
or a published release starts and what changes something users receive: `attest.yml`,
`release-draft.yml` and `release.yml`. Everything else is CI, including the two workflows that
`release-draft.yml` calls to test the tag. Only the names carry the prefix. The CD file names are
identities: PyPI and TestPyPI trust `release.yml` and `release-draft.yml` by name, and
consumers verify `attest.yml` as the signer, so renaming or moving one breaks publishing or the
documented verification of releases.

### Build and release compartments

CI tools never share an interpreter with the build of `dist/`. `make build`
installs only `requirements-build.txt` (build, setuptools and their two
dependencies, hash-checked with `--require-hashes`) into a fresh
`build/build-venv`; `make ci-deps` installs the test, lint and type tools of
`requirements-ci.txt` separately, and the SBOM tool and zizmor have their own
venvs. `ci.cdx.json` inventories that build venv.

Pushing a release tag starts `release-draft.yml`. `core-matrix` (read-only) calls `nightly-core.yml`
on the tag: its 8 lanes, extended properties and quick soak take about 2 minutes, and a failure
there stops the release before anything is built. After the matrix, `attest` calls the reusable `attest.yml`, split into jobs by what each
may do:

- `build` (read-only) builds and records the `dist/` digests.
- `verify` (read-only) rebuilds the wheel, and runs `cd-release-check` and both SBOMs on the built
  distributions, without CI tools: the matrix has run the suite and `test-packaging` on the same
  commit, and the pull request the linters and fuzzers.
- `attest`, the only job that can sign, runs no pip, make or project code. It signs only files that
  match the digests of the two jobs before it.

Consumers verify `attest.yml` as the signer (`ATTEST_SIGNER`), so no step of its caller can produce a
valid attestation; [SLSA Build L3](OpenSSF/supply-chain-sbom.md#slsa-build-level-3) lists what this covers.
`notes` (read-only) writes the title and the release notes from the tagged CHANGELOG and the merged pull
request. `release-assets`, the only job that can edit a release, runs no project code: it verifies the
new attestations as a consumer would, creates the draft with the notes, unless there is one, and attaches the distributions, SBOMs, signature bundles and
recording. Published releases are immutable, so publish the draft only once it
lists those files: `release.yml` then downloads the distributions, verifies their attestations
against the tag and uploads them to PyPI, building nothing. A broken or hostile tool can therefore
fail a release, but cannot change or sign what ships; the SBOM it writes is still signed as written,
so the attestation vouches for its origin, not its accuracy.

After signing, `testpypi` uploads the same files to TestPyPI and `testpypi-install` installs
the wheel from there, pinned by hash: a rehearsal of `release.yml` to read before publishing the
draft. No other job waits for them, so a TestPyPI outage does not hold a release. TestPyPI needs a
trusted publisher once: project `qtop`, repository `qtop/qtop`, workflow `release-draft.yml`,
environment `testpypi`.

## CI tools

Every tool that CI and the release rely on, and the file that fixes its version.
"Floating" means the version current on the day of the run. Change this table
when adding or removing a tool; versions stay in the named files only.

The tools installed from PyPI also have a cutoff date, `CICD_AS_OF` in the `Makefile`:
pip and uv ignore every file uploaded after it. PyPI never lets a published file be
replaced, but a stolen account could add a new one to an old version; the date keeps it
out. Whoever moves a pin, in Dependabot's monthly pull request too, moves the date past
the new version's upload; otherwise the install fails with "No matching distribution".
Darnit has a date of its own (`OSPS_AS_OF`), and the build of `dist/` checks hashes instead.

| Purpose | Tools | Version fixed in |
|---|---|---|
| Tests | pytest, pytest-xdist, coverage, Hypothesis, Atheris | `requirements-ci.txt` |
| Lint, types, spelling | ruff, ty, mypy, Pyright, codespell | `requirements-ci.txt` |
| Package build | build, setuptools, wheel, pip | `requirements-build.txt`, `requirements-ci.txt` |
| SBOM | cyclonedx-bom | `cicd/ci/requirements-sbom.txt` |
| Workflow audit | zizmor | `Makefile` (`OSPS_TOOLS`) |
| OSPS audit | Darnit | `Makefile` (`OSPS_TOOLS`); its dependencies by date (`OSPS_AS_OF`) |
| Licence report | pip-licenses | `Makefile`; its dependencies by date (`CICD_AS_OF`) |
| Schema check | Go, CUE | `tools/schema-compat/go.mod` |
| Workflow steps | checkout, setup-python, upload-artifact, download-artifact | commit in `.github/workflows/` |
| Security scans | CodeQL, OSV-Scanner, Scorecard | commit in `.github/workflows/`; Scorecard's image by digest |
| Signing and publishing | attest, attest-build-provenance, gh-action-pypi-publish | commit in `.github/workflows/` |
| Python 3.6 lane | AlmaLinux 8 baseline image | digest (see [BASELINE image](#baseline-image)) |
| Live schedulers | Slurm, Torque, Flux images | digest in `cicd-tests/live/`; the Slurm and Torque packages float |
| Nightly lanes, GitLab jobs | distribution, Python and PyPy images | tag only, so that the nightly lanes meet new packages |
| GitLab analyzers | Semgrep, KICS, secret detection | major version, by GitLab's templates |
| Runner tools | gh, jq, docker, git | the runner image, `ubuntu-24.04` |
| System packages | make, git and others from apt and dnf | floating |

Set up outside the repository's files: secret scanning with push protection,
GitHub code quality, the DCO check, SonarCloud and Codacy. Dependabot is set up in
`.github/dependabot.yml`. Used by hand only: uv, nox, pre-commit, podman,
asciinema, agg, GnuPG, the CodeQL CLI and jsonschema.

### Could a tool run on GitLab instead?

The question is what a tool could reach if it, or one of its dependencies, turned
hostile. "Protection" says whether running it on GitLab would limit that.
&#x1F7E2; yes, &#x1F7E1; partly, &#x1F534; no.

| Tool or job | What it can reach on GitHub | Could run on GitLab | Protection gained |
|---|---|---|---|
| Tests, lint, types, fuzzing | read-only token, pip cache | &#x1F7E2; does already | &#x1F7E1; small: only that cache is out of reach |
| Schema check, state compatibility | read-only token | &#x1F7E2; does already | &#x1F7E1; small |
| Python 3.6 lane, one Debian lane | read-only token | &#x1F7E2; does already | &#x1F7E1; small |
| Package build and SBOM, on a pull request | read-only token; the files are not released | &#x1F7E2; does already | &#x1F7E2; as a second builder: its files can be compared with the release's |
| zizmor | read-only token | &#x1F7E2; about 8 lines | &#x1F7E1; small |
| OSV-Scanner | read-only token | &#x1F7E2; about 12 lines, from its image | &#x1F7E1; small |
| Nightly lanes, long Hypothesis run | read-only token | &#x1F7E1; set up, but too many minutes for the free plan | &#x1F7E1; small |
| Live schedulers | read-only token, Docker on the runner | &#x1F7E1; needs Docker-in-Docker, about 20 lines | &#x1F7E1; small: floating packages, but in containers |
| macOS, Windows and Arm smoke tests | read-only token | &#x1F7E1; Arm yes; the other two are beta there | &#x1F7E1; small |
| CodeQL | may write code-scanning alerts | &#x1F534; Semgrep is the counterpart, and runs there | &#x1F7E2; from Semgrep: another tool, so another opinion |
| Scorecard | may write alerts, signs its result | &#x1F7E1; the scan is set up but switched off; publishing the score is not possible | &#x1F7E1; needs a GitHub token stored on GitLab |
| Darnit (OSPS audit) | read-only token, some 60 dependencies | &#x1F534; it reads GitHub's settings | &#x1F534; worse: needs a GitHub token stored on GitLab |
| Baseline image build | may push the image and sign it | &#x1F7E1; would move the image to GitLab's registry | &#x1F7E1; moves the risk; the digest pin protects either way |
| Release build and signing | its output is the release; may sign | &#x1F534; the signature names GitHub's workflow | &#x1F534; loses the SLSA provenance that users verify |
| PyPI and TestPyPI upload | may publish qtop | &#x1F7E1; PyPI accepts GitLab as a publisher | &#x1F534; a second place that could publish |
| Release draft and notes | may write releases | &#x1F534; they are GitHub releases | &#x1F534; needs a write token stored on GitLab |

Why most of the last column is yellow: the check jobs are already isolated on
GitHub. Each gets a fresh machine, a read-only token and no stored secret, and
the release jobs use neither their files nor their pip cache. Both sites install
the same pinned versions, so a hostile release of a tool would mislead both; moving
it limits what it reaches, not what it reports.

What GitLab does add is a one-way copy: nothing on GitHub or PyPI reads from it, so
harm done there stays there. That holds only while GitLab stores no GitHub or
PyPI token. In return, its result is no check on the pull request, contributors'
pull requests do not start it, and the free plan has 400 minutes a month, about
25 runs of the present pipeline. So for now only pushes to `main` and `develop` start
one (`workflow:` in `.gitlab-ci.yml`); any other branch needs Run pipeline in the web UI.

So: keep the gates and the release on GitHub, and use GitLab as a second opinion
that holds no secrets.

### Packages in GitLab's registry

The job `publish-package` (`cicd/cd/gitlab_package.sh`) uploads the files that GitLab built
itself, wheel, sdist, SBOMs and `evidence.json`, under Deploy > Package registry:

| Branch | When | Version |
|---|---|---|
| `main` | by itself, once every other job passed | the release's, such as `0.9.20261224` |
| `develop` | when someone presses the job's play button | the same with the commit, such as `0.9.20261224-e37e260c` |

It uses the token GitLab gives each job, so nothing is stored. The registry is a second
copy for comparing and testing: PyPI and the GitHub release stay the places to install
from, as only their files carry attestations.

## Rendered screen diff

On every pull request, the `render-diff` job of `build.yml` runs `make ci-render-diff`: the sample gate renders
each committed fixture with the base commit and with the pull request, and the job summary
lists the screens that changed, with a colourless diff of each; the changed screens are a
workflow artifact. The pull request renders twice, so a time-seeded demo is reported as
unstable, not as changed. The job never fails. Locally it is the
same target; `FORTIFY_BASE_REF` names the branch to compare with, checked out in `build/base`.

To date a change, `render-timeline.yml` runs on the first of each month (or by hand, with a
start date): it renders the same screens with each release since the first of the previous
month, the release before it and `develop`, and lists the screens that changed at each step,
so the first step naming a screen is the release that changed it. Locally:
`make dev-render-timeline SINCE=2026-12-01` (default: the first of this month).

## Live schedulers

`live-schedulers.yml` runs weekly, by hand, and when a merge to `develop` touches
`qtop_py/plugins/`; `make cd-release` signs nothing while that run is open or failed. For a pull
request that changes a backend, start it by hand on the branch or run it locally. One job runs all three at once: `make dev-live-scheduler LIVE_SCHEDULER=slurm|torque|flux` starts a
stock container (Debian 13's Slurm 24.11, EPEL 9's Torque 6.1.3, the `fluxrm/flux-sched` image;
pinned by digest in `cicd-tests/live/<scheduler>.Dockerfile`, which Dependabot updates), and
`cicd-tests/live/<scheduler>.sh` submits jobs, a job array and, where the scheduler has users, two users
whose names share their first 15 characters. `tools/live_check.py` then compares qtop's exported
jobs, nodes and users with the scheduler's own commands and fails on any difference. Locally the
same target uses podman or docker; each run takes a minute or two. `LIVE_DIR` points the target at
another folder of such files.

## Performance budget

The next step of that job, `make ci-perf-budget`, does its work when a pull request touches `qtop` or
`qtop_py/`: `tools/perf_budget.py` writes a synthetic Slurm cluster (100,000 jobs on 10,000
nodes) and times one coloured `qtop -F` render with the merge base and with the pull request,
alternating five times on the same runner and keeping each side's fastest time. If the pull
request is more than 5% slower, a second measurement runs and both are in the job summary; the
job fails only when both exceed the budget, so one noisy run is visible but does not block. A
measurement takes about 17 s.

## Release preparation

On a branch whose first eight characters are a valid next-release date
(`YYYYMMDD`), preview changes before writing them:

```sh
make cd-release-prepare
make cd-release-prepare WRITE=1
```

The version keeps the first two numbers of the last one, so it is `0.9.YYYYMMDD` now.
`RELEASE_PREPARE_ARGS="--version 1.0.0"` names another, dated or `MAJOR.MINOR.PATCH`; after a
release without a date it is required. The version must advance;
existing tags and dirty release-file overwrites are rejected. The helper
synchronizes package metadata, the manpage, changelog and EasyBuild recipe
(`CICD_VERSION_FILES` in the Makefile).
`tests/test_prepare_release.py` covers preview/history preservation and invalid
inputs. Preparation neither commits nor tags nor publishes; exact artifact
validation and independent release approval remain separate requirements.

Tag the release `v<version>`. The EasyBuild recipe downloads the PyPI sdist, so its
checksum can be added (`eb --inject-checksums`) only after publication.
`release-draft.yml` and `release.yml` run `make cd-release-tag-check` first, so a tag that
differs from `qtop_py.__version__` fails before building or reaching PyPI. A second release
of the same date is `<version>.post1`: PyPI refuses other suffixes, such as `bis`.
This gate is temporary until the 1.0 namespace change. After publishing, the
`verify-published` job installs the release from PyPI and runs the README's job array demo
(`-b demo_slurm_arrays`), once with `-c OFF` and once with `-c ON`.

After the release pull request merges, the maintainer runs two commands in a terminal, logged in with `gh`:

1. `make cd-release` reads the version from qtop/qtop's `develop` and refuses unless every CI run of
   that push has passed. It signs `v<version>` there with the GPG key listed on their GitHub account,
   verifies it and pushes it, which starts `release-draft.yml`. `CHECK=1` only shows what it would
   sign; `COMMIT=<sha>` picks an earlier commit of `develop`. `make cd-release-sign` signs without pushing.
2. `make cd-release-finish`, once that run ends, shows the draft and asks before it publishes it. It
   then waits for `release.yml` and moves `main` to the release; if publishing fails, `main` stays.
   Last, it pushes `main` to GitLab over SSH (`CICD_MIRROR`; empty skips it): GitLab's own pull has stopped before.
   Publishing on the website first is fine, and so is running it again: finished steps are skipped.

No workflow moves `main`: its token cannot pass the branch's protection, and its push would start no CI.
Check a tag with `git tag -v`. Tags up to v0.9.20261215 are unsigned. `make cd-release-audit` reports CHANGELOG sections without a
tag, bare or lightweight tags and tags whose `__version__` differs, from local tags
(`git fetch --tags` first). It is non-blocking for now: `--strict` (via
`RELEASE_AUDIT_ARGS`) exits 1 on findings, and it is not part of `pre-pr` or CI.

## Nightly compatibility lanes

The nightly matrix runs as two separately reported tiers, mirrored lane for lane
on both forges. GitLab's copy and its Scorecard job are switched off since 2026-12-29
([#669](https://github.com/qtop/qtop/issues/669)): their `include` lines in `.gitlab-ci.yml`
are commented out, while their files stay in step with GitHub's.

| Tier | Where | Lanes | A failure means |
|---|---|---:|---|
| core | `nightly-core.yml`; GitLab job `nightly-core` | 8 | a qtop regression: fix it before the next release |
| wide | `nightly-wide.yml`; GitLab job `nightly-wide` (`allow_failure`) | 26 | possible distro, mirror or interpreter drift: look when convenient |

The core lanes take one lane per dimension that has caught regressions:
python.org CPython 3.12 and 3.15, Debian bookworm and Ubuntu 24.04 system
Python, Fedora 42, AlmaLinux 9 with Python 3.12, and the runtime floors
AlmaLinux 8 Python 3.6 and Rocky Linux 9 system Python 3.9 (`compat-py36`).
The extended property tests and the 90-second fixture soak run beside them.
Pull requests also run the core `debian:bookworm` lane (job `nightly-lane` in
`build.yml` and `cicd/ci/test.gitlab-ci.yml`): as root, with the distro's Python and
a checkout owned by another user, it meets the conditions behind most nightly
failures before merge. It needs a Linux container runtime, so on macOS rely on
the PR job rather than reproducing it locally. Its image and the `golang` image of
`schema-compat` are pinned by digest, the same on both platforms; Dependabot does not
update them, so refresh them by hand. The nightly lanes follow the tags on purpose.
The GitHub-only `workflow-audit` step runs `make ci-zizmor-venv`, the zizmor pin of
the weekly OSPS audit, so a workflow change is audited before it merges.
The 3.12 `modern-python` lane and the coverage job cache pip's downloads of the
`requirements-ci.txt` pins; they produce only test and coverage reports. The
`build` job, whose SBOM and release evidence feed reviews, installs uncached, as
zizmor's cache-poisoning audit asks; the release workflow never caches.

Scheduled runs test `develop`: GitHub schedules the default branch, `main`, which
only moves at releases, so the checkout switches to `develop`, and the GitLab
schedule targets `develop`. Manual runs test the ref they are started on. The
release workflow runs the core tier on the tag and stops if it fails; running
it on `main` before tagging finds a failure while the tag can still move. The
wide tier does not block a release: run it on `main` by hand before tagging.

All lanes use `cicd/ci/scripts/matrix_lane.sh` and the shared CI pins.
A failed lane gate (`ci-deps`, `ci-nightly`, `compat-py36`) is retried twice after a
one-minute wait that prints a dot a second, ten per line (`cicd/ci/scripts/retry.sh`;
`LANE_RETRIES`, `LANE_RETRY_WAIT`). Each retry is logged, and annotated on GitHub,
so a flake stays visible on a green run. The PR lanes set `LANE_RETRIES=0`.
Every lane that installs them runs Python 3.10+, so all get the patched
setuptools 84.2.1 and pytest 9.2.0. Python 3.10-3.11 also install wheel 0.48.0
so the installation check uses a backend that supports the project's PEP 639
license metadata, instead of inheriting an older distro backend. Distributions
whose system Python is 3.9 (RHEL 9 and its rebuilds, Amazon Linux 2023) run the
dependency-light `compat-py36` gate, as Python 3.6-3.8 do.

The build requirement in [pyproject.toml](../pyproject.toml) keeps setuptools
ranges for Python 3.6-3.9 users who build from source; CI never installs those
older releases, and Python 3.6 installs the wheel built on CPython 3.12.

The three PyPy lanes (wide tier) use `make compat-py36`, the existing
stdlib-only compatibility gate: syntax compilation, unittest regressions
(including XML DTD rejection and parser budgets) and all scheduler sample gates.
They do not install `requirements-ci.txt` or run the full pytest suite.
The full test, coverage, type-checking and fuzzing gates remain on CPython;
qtop itself has no required third-party runtime dependencies.

The earlier [PyPy failures](https://github.com/qtop/qtop/actions/runs/39755187632)
combined missing DTD callbacks in PyPy's ElementTree with unsupported developer
tooling (`librt`). The parser now registers its DTD rejection directly with
Expat when exposed by ElementTree; the dependency-free lane avoids importing
the CPython tooling stack.

## Adding a new concern

Extend an existing test table, tool configuration or Make prerequisite first.
A new scheduler usually needs contract cases and sample data, without another
script or workflow. Add a provider job only for a different interpreter,
privilege boundary or genuinely independent integration. Keep its entry point
in Make; document provider-owned analyzers and their requirements here.

The [consolidation inventory](verification-consolidation.md) records retained
entry points, Unicode detection boundaries and measured savings.

## Why this layout

- **Review isolation** -- security, matrix, coverage, and release changes stop
  competing for the same monolithic file; diffs stay per-concern.
- **GitLab linkage** ([#488](https://github.com/qtop/qtop/issues/488)) -- the
  same tracked configuration can validate upstream branch updates and
  qualifying external pull requests. Account-side setup and GitLab tier
  limitations are documented separately.
- **Precedent** -- the structure is proven on
  [code.europa.eu/pvgis/pvgis](https://code.europa.eu/pvgis/pvgis/), the
  reference named in #488.

## Scorecard branches

The publishing action supports only the repository's default branch. On that
branch, it updates the public OpenSSF API/badge and GitHub code scanning.
Pushes to `develop` and manual runs on other branches use `make ci-scorecard-scan`
with the exact triggering commit instead. These runs retain JSON and SARIF
artifacts and upload SARIF to code scanning without publishing to the public API.
Commit-specific scans run only checks supported by Scorecard at a named commit;
their results are not a full replacement for the default-branch score.

To reproduce a branch scan locally, export a read-only `GITHUB_AUTH_TOKEN` and
run `make ci-scorecard-scan` with Docker available. `SCORECARD_REPO` defaults to
`github.com/qtop/qtop`; `SCORECARD_COMMIT` defaults to `git rev-parse HEAD` and
must exist in that remote repository. Both values can be overridden in the
environment. The GitLab scheduled report scans the canonical default branch.


## Schema compatibility gate

Both providers run `make ci-schema` in a Go 1.26 Bookworm container, separately
from the Python gates. This runs the Go contract tests, then compares the
working contract with the contract at the merge base of `FORTIFY_BASE_REF`
(default `origin/develop`). Narrowing any supported schema version fails.
When that historical revision has no schema file, the gate reports the first
introduction explicitly; the committed-schema tests still run. To reproduce:

```sh
make ci-schema FORTIFY_BASE_REF=origin/develop
```

`make pre-pr` remains the Python gate; schema changes additionally require
`make ci-schema` and Go 1.26 or newer. CUE checks structural compatibility;
Python tests own referential integrity and scheduler-specific constraints.


## Terminal integration and soak evidence

`make test` includes real POSIX PTY tests for watch refreshes, single-key input,
window resize, capture/export, and restoring terminal attributes after `q`,
SIGINT, and SIGTERM. No scheduler service is required for these demo tests. They are skipped on
native Windows before importing the POSIX harness dependencies. Run the full
Linux suite through WSL on Windows. The GitHub-only `native-smoke` job runs
`tools/smoke_cli.py` on native Windows (no make there) and the same through `make ci-smoke` on ARM Linux; `nightly-wide.yml` does so on macOS; interactive keys are not covered.
`make dev-soak` runs the same harness for 60 seconds and writes revision, Python,
backend, scheduler version (with `--live`), cluster size, observed frame intervals, peak Linux RSS, output-file high water, and
capture counts to `artifacts/soak/report.json`, with an ANSI transcript beside it.
Default budgets are 256 MiB RSS, 1,000 files and 10 seconds between frames.
Reports and raw captures may contain identities; review before sharing.
GitHub, GitLab and each release tag also run `make ci-quick-fixture-soak`: 90 seconds on
the Slurm `basic` fixture with a 300-file budget. Watch mode leaves about 2 files per
frame in `savepath` until `auto_delete_old_output_files_after` (24h) prunes them,
so it peaks near 180 files; the report artifact records it.

```sh
make dev-soak SOAK_ARGS='--duration 300 --backend slurm --source tests/plugins/slurm_samples/basic'
# On an authorized scheduler host; this explicitly runs live scheduler commands:
make dev-soak SOAK_ARGS='--duration 3600 --backend slurm --live --report artifacts/soak/slurm.json'
```

`make dev-replay-soak` alternates a fresh watch with a full `-R` replay of what it
recorded, for `REPLAY_SOAK_SECONDS` (default 600). At the first failure it stops,
runs qtop exactly once for an anonymized sample (`qtop -L -A`), leaves the archive
in `artifacts/soak/` and exits 1. Share that archive, not the log, which may show
real names. Open it with `qtop --load-sample`:

```sh
make dev-replay-soak REPLAY_SOAK_SECONDS=28800 REPLAY_SOAK_ARGS='--cycle 300 --backend slurm --live'
```

Repeat on PBS, SGE and OAR hosts. Fixture and demo runs cannot certify live scheduler behavior.
Capture archives are checked for integrity; portable capture/replay semantics
remain covered by `tests/test_sample.py`. Live evidence remains open in ROADMAP.md.


## Coverage interpretation

The shared coverage targets measure branches as well as statements. Runtime
statement coverage has a 95% floor; branch coverage has a separate 93%
floor, so one metric cannot conceal a regression in the other. Coverage.py's
`TOTAL` combines statements and branches; the gate compares their unrounded
percentages separately. The JSON report
at `artifacts/coverage/details.json` retains per-file missing lines and branches.
Developer tooling is measured and printed separately, without an initial floor;
its uncovered paths must not dilute or inflate the runtime gates. Both providers
publish the runtime Cobertura report. Prioritize missing cleanup, capture and
collection branches rather than writing tests only to increase percentages.


## Fuzz input scope and corpus reuse

Atheris exercises direct bounded YAML configuration, SGE XML, PBS JSON, OAR
rows, Slurm rows and snapshot JSON documents, alongside the existing state/range
properties. Inputs are capped at 4 KiB per document. Known syntax/shape rejections
are allowed; unexpected exceptions and assertions fail the run. Reviewed seed
documents live as hex text under `tests/fuzz_corpus/`; `dev-coverage-fuzz` decodes
them without replacing locally discovered inputs. Preserve `artifacts/fuzz/`
between local runs. CI publishes that corpus for reproduction; it does not
silently trust arbitrary corpus artifacts from other revisions or contributors.


## Python 3.6 runtime contracts

`compat-py36` now runs `test_legacy_contracts.py` as well as the existing
parser/security compatibility checks. These stdlib-only contracts cover invalid
configuration timeouts, successful pipe draining, timeout kill/reap, and schema
v1/v2/v3 anonymization, archive import and JSON export. They run under pytest on
modern interpreters and unittest on the Python 3.6/PyPy lanes, without importing
pytest or modern analysis dependencies. This is a bounded contract suite, not a
claim that the entire modern pytest suite runs on Python 3.6. The exact 3.6/RHEL8
run evidence remains owned by its dedicated CI lane.


## Extended property testing

Both nightly workflows have a dedicated CPython 3.12 job calling
`make ci-nightly-properties`. It selects the existing 1,000-example Hypothesis
profile once per pipeline, rather than multiplying the cost across every distro
lane. Regular PR tests keep the deterministic 100-example profile. Failing
examples remain in the job output and `.hypothesis/` is retained as an artifact.
Locally run `make ci-nightly-properties`; no scheduler access is required.


## Branch coverage and container checkout setup

The shared targets default to `COVERAGE_CORE=ctrace`. Python 3.12 cannot
measure branches with coverage's sysmon core; its fallback warning would be
inherited by instrumented subprocesses and contaminate their stderr. GitHub
and GitLab therefore use the same branch-capable default, keeping exact-output
assertions intact. Explicit local core overrides remain available.

GitHub's `CI: coverage` job is the exception: it runs on CPython 3.15.3, GitHub's
only Python 3.15 suite run on pull requests, where the sysmon core measures branches, with
`COVERAGE_CORE=sysmon`. That cuts the
instrumented suite by about a quarter. The gate covers `qtop_py/` only, so the
Atheris tests skipped there (atheris is pinned to 3.12) do not affect it.

Schema container jobs trust only their provider's checkout directory before
running Git commands. This handles bind-mount ownership without disabling Git's
ownership check globally or trusting unrelated repositories.


## CI tool updates from PR #591

The compatible updates from #591 are included: setuptools 84.2.1, build 1.6.1,
coverage 7.16.2, importlib-metadata 9.0.1, iniconfig 2.3.1, pluggy 1.7.0,
pytest 9.2.0, Ruff 0.17.3, wheel 0.48.0 and zipp 4.1.2. Identical old/new
interpreter pins are consolidated; the Ruff hook matches the CI pin.

The proposed setuptools 84.2.1 requirement on Python 3.9 is deliberately not
adopted: that release requires Python 3.10+. Python 3.9 retains its compatible
`>=78.1.1,<83` backend range, and Python 3.6-3.8 retain `>=59.6,<60`.
The modern source-build floor is updated to 84.2.1 on Python 3.10+ only.


`make cd-release-check` emits `artifacts/release/evidence.json` only after both
installations and unchanged-input hash checks pass. It records version, source
revision (null outside Git), Python and exact artifact hashes/sizes. A previous
report is removed before validation; failed runs cannot reuse stale success.
This evidence supports independent review and does not authorize publication.
The revision is null for archive checkouts or when Git is unavailable;
the installation validator does not require Git.


Preview release-file changes with `make cd-release-prepare`. It derives `0.9.YYYYMMDD` from the
branch prefix, or takes `RELEASE_PREPARE_ARGS="--version <version>"`. `WRITE=1` applies
the reviewed plan only when release files are clean and no matching local tag
exists. It does not commit, tag, fetch checksums or publish. Run the release
gates and obtain independent review before those separate operations.

The ci-matrix-check target (included in lint and pre-pr) compares expanded
nightly lane multisets, including package/interpreter choices, Make target
and tier; it also checks that PRs run the core debian:bookworm lane. Matrix edits must update both provider files together.
PyYAML is pinned for developer validation only; qtop keeps its stdlib parser.

The GitHub build workflow retains the verified record in the separate
qtop-release-evidence artifact, and the release attaches it as
`qtop-release-evidence.json`. GitLab retains it with the build artifacts.

The same `verify` job runs `make cd-release-cast`, and the release also attaches
`qtop-<version>.cast`: an asciinema recording of that release playing the session of the README's
animation, `qtop -b demo_slurm_arrays -Gw`. Play it with `asciinema play` in a window of at least 166x56; as the scenes never
change and the clock is stopped, a diff of two releases' recordings shows what changed in qtop's output. It is not
signed or inventoried, and like the expected-states exports it can be collected in the
`qtop-artifacts` repository later.

Terminal probes also record a null revision when Git is missing or refuses the
checkout ownership. The PTY, capture and terminal-restoration checks still run;
nightly containers need no additional Git ownership exception for this metadata.

The Arch nightly container upgrades packages together with pacman -Syu in both
checkout bootstrap and the shared lane runner. Mixing a current package index
with an older base image can otherwise cause OpenSSL file conflicts.
