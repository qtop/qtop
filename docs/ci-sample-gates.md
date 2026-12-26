# CI sample gates

Issue #433 asks for one reviewable validation path that local runs, GitHub
Actions, and GitLab CI can share. The shared entry point is:

```bash
make ci
```

That target runs unit tests, the fast committed scheduler sample gate, and the
fortification checks. The GitLab PR lane uses `make pre-pr ci-coverage-xml`,
sharing this contract and running the full suite once under coverage. GitHub
runs the same checks, with the coverage run in `CI: coverage` and the rest of
`pre-pr` in `CI: build`; the coverage run is GitHub's Python 3.15 suite.

For the complete local pre-PR gate, install the pinned dependencies with
`make ci-deps` in a Linux x86-64 CPython 3.12 virtual environment, then run
`make pre-pr`. This adds coverage, type checking, and bounded Atheris fuzzing
to the shared checks while running pytest only once, under coverage.

Provider-specific aliases such as `make ci-github`, `make ci-gitlab`,
`make ci-github-build`, and `make ci-gitlab-build` deliberately resolve back to the
same Makefile targets. The YAML files stay thin and provider-facing while the
actual validation contract remains local and reviewable.

The GitHub Actions workflows pin third-party actions to full commit SHAs, pin
hosted runners to `ubuntu-24.04`, and set `permissions: contents: read`,
because the jobs only need repository read access plus artifact upload.

`.github/workflows/build.yml` carries the PR-facing modern Python, AlmaLinux 8,
and build lanes, plus manual `workflow_dispatch`. Coverage, type checks and
fuzzing share the primary Python job; separate pytest/coverage workflows are
unnecessary.

Python packages installed by CI, including transitive helper packages and ruff,
are pinned in `requirements-ci.txt`; both GitHub Actions and GitLab CI install
from that same file before calling the Makefile targets. `make build` depends
on `make ci-deps` and uses `python -m build --no-isolation` so the build backend
also comes from those pinned CI requirements instead of being resolved
dynamically during the build.

## CodeQL analysis

`.github/workflows/codeql.yml` runs Python analysis on pushes, pull requests,
a weekly schedule and manual dispatch. Initialization uses `build-mode: none`;
Python analysis does not require installing qtop or its CI dependencies.
The `security-and-quality` suite includes `security-extended`, so listing
both suites is unnecessary. Initialization and analysis use the same pinned
action version.

This workflow requires **Advanced setup** in each repository that runs it.
The original [failed run](https://github.com/qtop/qtop/actions/runs/37867825331)
initialized and analyzed successfully, but GitHub rejected the SARIF upload
because Default setup was enabled. Removing the query setting did not fix
that conflict; removing initialization then left analysis without a database.

When enabling this restored workflow, switch the repository from Default to
Advanced setup under **Settings > Code security > CodeQL analysis**. Disable
the Default setup configuration and use the committed `codeql.yml`; avoid
adding a second generated analysis workflow. Follow GitHub's
[Advanced setup instructions](https://docs.github.com/en/code-security/how-tos/find-and-fix-code-vulnerabilities/configure-code-scanning/configuring-advanced-setup-for-code-scanning).
Then run the workflow and verify that its results appear in code scanning.
Local `make pre-pr` runs Ruff, type checks and runtime gates, but not CodeQL.
Before reporting CodeQL success, inspect both the analysis job and the separate
CodeQL results check. Resource cleanup tests must cover setup failures as well
as successful runs.

Repository settings are separate from the committed YAML and apply separately
to upstream and forks. Weekly/manual triggers require the workflow on the
repository's default branch.

## Fast committed sample gate

The every-PR gate is:

```bash
make sample-gate SAMPLE_GATE_SCHEDULERS=pbs,sge,slurm,oar,demo SAMPLE_GATE_MAX_FAILURES=0
```

Sources:

- PBS, SGE, and OAR: `qtop_py/contrib`
- Slurm: every directory under `tests/plugins/slurm_samples`
- demo: generated locally by the demo backend

The PBS, SGE, and OAR cases intentionally reuse committed scheduler captures
from `qtop_py/contrib`. Slurm uses every committed sample directory under
`tests/plugins/slurm_samples`, and demo renders a generated cluster. All five
backends run through the shared Python gate, so local, GitHub, and GitLab
validation exercise the same command path.

The synthetic Slurm `partial_and_malformed` pair covers comma-separated host groups,
malformed host lists, missing node records, truncated or missing identity
fields, invalid CPU counts and unknown job/node states. Its expected totals
are three nodes, twelve cores, five assigned cores, four running jobs and one
pending job. A sixth job has an unknown state: it remains in account totals
without being classified as running or queued. These are fixture checks,
not evidence of live-cluster validation.

Slurm host lists accept plain hosts, comma-separated groups and multiple
numeric bracket ranges. Duplicate hosts are removed in encounter order.
Malformed lists are rejected as a whole with a logged warning; their jobs
remain visible without a node assignment. Expansions exceeding 100,000 entries
(including Cartesian products, before deduplication) are also rejected.
Parser regressions include a subprocess timeout so unmatched brackets cannot
hang the test suite. Empty snapshot pairs and snapshots containing only jobs
or only nodes are covered by unit tests.

Policy:

- `SAMPLE_GATE_MAX_FAILURES=0` is the default and means any failed scheduler
  case fails CI.
- Rendered qtop output, ANSI-stripped normalized output, colour-preserving SVG
  terminal views, stderr, command lines, a per-case `summary.json`, and the
  aggregate `summary.json` are written under `artifacts/sample-gate/`,
  including for non-zero and timeout failures.
- Every case proves the same semantic ANSI witnesses: gray section delimiters,
  the white accounting title, cyan summary label, red node label, green core
  label, blue job label, and red blocked-queue warning. Each witness must use
  its expected SGR parameters and a closing reset; missing, malformed,
  unsupported, unclosed, or wrongly mapped sequences fail the case. The JSON
  evidence records the expected and observed SGR mappings without requiring
  unstable full-output sequence counts from the generated demo backend.
- The fixed SGE case additionally proves natural qtop mappings for one user,
  one queue, and three node states. Because every matrix lane runs the full
  sample gate, every lane produces this mapping evidence. These are
  representative semantic witnesses, not a claim that every alias and
  foreground/background combination in `color_to_code` appears in the
  committed scheduler captures.
- `stdout.ans` preserves ANSI colour sequences for human review only after the
  output passes the SGR allowlist. Other terminal controls are never rendered;
  rejected controls are escaped in review artifacts. The SVG renderer carries
  allowlisted foreground, background, and bold state, XML-escapes text, and
  contains no terminal escapes. Run
  `make dev-backend-colour-artifacts` when the desired result is explicitly the
  five-backend coloured-output artifact set.
- Artifact copies replace the runner's repository, isolated qtop home, and
  Python executable paths with `<repo>`, `<qtop-home>`, and `<python>`.
  Validation still runs against the original output before this
  path-normalization step.
- Each qtop subprocess receives an isolated temporary `HOME` outside the
  artifact directory. It is removed after the case, including on failure or
  timeout, so qtop logs and other home files are never uploaded.
- CI uploads that artifact directory so reviewers can inspect the rendered
  output without rerunning locally.
- `qtop_py/contrib/func_tests.sh` delegates to this same sample gate, so the
  historical manual wrapper exercises the current CI path instead of carrying a
  separate drift-prone shell implementation.

The named local entry points are:

```bash
make backend-validation
make dev-backend-colour-artifacts
```

Both use the same implementation and fail on any backend regression. This
keeps validation logic out of provider-specific CI YAML.

## Clean reruns

`make all` runs six batches: CI dependencies, the `pre-pr` gate, the validation
suite, Python 3.6 compatibility, the CI entry points and packaging. Because it
includes `pre-pr`, it needs Linux x86-64 CPython 3.12 with the CI dependencies.
The optional archived PBS sample sweep is skipped with an explanatory message
when the external corpus is not present. To remove generated artifacts, caches,
and build output before repeating that path, use:

```bash
printf 'y\n' | make dev-rerun
```

The destructive `clean` target requires `confirm`, so an accidental
`make clean` does not silently remove local artifacts.

## Issue #483 trace and symbol contract

Issue #483 links a cluster trace for replay review. Decode or inspect any trace
data only in a temporary directory and do not commit decoded cluster data unless
it has been explicitly approved and anonymized.

For an anonymized exported qtop JSON trace, use:

```bash
make dev-trace-export-validation TRACE_JSON_B64=/path/to/qtop_json.json.b64 TRACE_FULLVIEW=/path/to/qtop_fullview.out
```

This target decodes `base64 -> gzip -> JSON`, rehydrates the exported qtop
document, renders it locally, checks the account-symbol contract in both plain
and colour-on output, checks that `--accounttotals` adds the totals row,
checks the combined colour/account-totals rendering, and writes generated
artifacts under `artifacts/trace-export/`, including
`rendered-color-accounttotals.ans` and an ANSI-stripped
`rendered-color-accounttotals.out`.

Expected output rules for this branch:

- section 3 must preserve the same user symbols that the worker-node occupancy
  matrix uses, even after the account table is sorted
- `_` remains reserved for unused/free cores and must never identify a user
- `#` remains reserved for non-existent node/core positions and must never
  identify a user
- `?` remains reserved for unknown node-state style output and help-facing
  conventions, so it is not used as the long-tail user marker here
- `*` is the bounded long-tail user marker for overflow or otherwise reserved
  user initials
- `*` is displayed without mapping it to one specific user's colour rule,
  because it represents a grouped tail rather than a single account
- the colour-on trace artifact must not render `_`, `#`, or `?` as user-account
  identifiers after ANSI sequences are stripped for review
- `--accounttotals` adds the account totals row (shown by default); it must not
  change the meaning of user symbols or alter prior sections

## Python 3.6 / AlmaLinux 8 gate

Clusters still running RHEL8-family userspace need a dependency-light check.
The CI job uses an `almalinux:8` container and runs:

```bash
make compat-py36 PYTHON=python3.6
```

That target compiles `qtop_py` and `tools`, exercises the archived PBS helper's
subprocess call with standard-library unittest, then runs the same fast sample
gate with artifacts under `artifacts/sample-gate-py36/`.

Both forges also run `make ci-legacy-install-check` on AlmaLinux 8, after the
build job: it installs the wheel built on CPython 3.12 into a fresh Python 3.6
venv with the interpreter's bundled pip, so no legacy build tools are pinned or
fetched (`tools/validate_installation.py --wheel-only`). `make dev-install-check` builds an
sdist and its wheel,
checks version metadata, packaged defaults and absence of runtime dependencies,
then installs into a fresh venv and exercises the CLI's version, help and demo.
It also runs as a packaging test on modern Python. `setup.py` supplies fallback
metadata for Python 3.6-3.8; modern builds continue to use `pyproject.toml`.

## Fortifications

`make fortifications` compares current tracked files with the merge base of
`HEAD` and `FORTIFY_BASE_REF` (default: `origin/develop`). This includes staged
and unstaged edits, so local fixes are checked before committing. In a clean
CI checkout it checks the committed branch changes. It rejects:

- control, bidi, or non-ASCII characters added in the diff
- generated-looking or binary-looking changed paths

Character failures report every affected `file:line:column`, the first offending
Unicode code point on that line, and escaped source text. Escaping prevents
control and bidi characters from affecting the diagnostic display.

The generated/binary path check is deliberately conservative because
`CONTRIBUTING.md` asks contributors not to store heavy artifacts in `qtop`.
`make fortifications` keeps the unique diff checks available without
installing Python packages. Its implementation lives in `repo_sanity.py`.
`make lint` also audits tracked text and runs Ruff after `make ci-deps`.
Ruff owns syntax, eval/exec, shell-execution and wildcard-import checks; a
small unsuppressible F403/S307 pass preserves the old AST policy even with
`noqa`. `make format-check` runs `ruff format --check --diff .` once before
checking whitespace against the same merge base, including pending tracked edits.

## Coverage roadmap

The Makefile exposes:

```bash
make coverage
```

That target runs `coverage.py` through the same `PYTHON` override used by the
other targets. It independently enforces runtime statement coverage through
`COVERAGE_MIN` (95%) and branch coverage through `COVERAGE_BRANCH_MIN` (93%).
Developer-tool coverage is printed separately without diluting those floors.
`make ci-coverage-xml` enforces both floors before emitting runtime Cobertura.
Coverage.py's combined TOTAL is not the gate; no runtime files or lines are
excluded to meet the floors. Direct runtime tests exercise scheduler collection,
terminal rendering, watch controls, and anonymized archive replay in the measured process.

Both coverage workflows run `make ci-coverage-xml` and publish its Cobertura
report. The AlmaLinux 8 / Python 3.6 lane stays dependency-light and continues
to run `make compat-py36`.

## Develop / CONTRIBUTING.md alignment

Rechecked on 2026-06-02 against `origin/develop` and the current
`CONTRIBUTING.md`: the PR targets `develop`, keeps generated screenshots and
logs as CI artifacts rather than repository files, uses DCO signed commits, and
documents the AI-assisted validation surface in the pull request body.

## Independent structure reference

The same Makefile-as-contract shape is used by other open source projects that
need local, GitHub, and GitLab runs to converge on the same commands. One small
example is `mattermost/mattermost-mattermod`, which has a project `Makefile`
plus both `.github/workflows/ci.yml` and `.gitlab-ci.yml` wired around shared
project commands:

- https://github.com/mattermost/mattermost-mattermod/blob/master/Makefile
- https://github.com/mattermost/mattermost-mattermod/blob/master/.github/workflows/ci.yml
- https://github.com/mattermost/mattermost-mattermod/blob/master/.gitlab-ci.yml

## Typed contracts and property tests

Python 3.12+ CI installs pinned mypy, Pyright and Hypothesis. `make type-check`
retains ty and runs mypy over all of `qtop_py` with its full `strict` set plus
`warn_unreachable`, each rule listed in `pyproject.toml`: every function is
annotated and every body is checked. Annotations stay valid on Python 3.6 (they
use `typing` names or quotes), which `make compat-py36` gates. Pyright keeps its
strict mode for the state, snapshot, serializer and viewport contract modules.
Configuration remains extensible, and static contracts do not replace validation
of scheduler/JSON input. Broader runtime typing can be added module by module.

`make dev-property-test` runs bounded Hypothesis checks for linked cluster state,
anonymization, snapshot round trips, Slurm hosts, PBS ranges, viewport navigation
and YAML normalization. The default `ci` profile uses 100 deterministic examples
per property. `HYPOTHESIS_PROFILE=nightly make dev-property-test` uses 1,000 examples;
The nightly profile retains examples in the ignored `.hypothesis` database;
the deterministic CI profile disables database reuse. Both profiles shrink
failures to small reproducible examples.

The new tools are development dependencies only. Property tests skip on older
interpreters; the existing Python 3.6 runtime/sample gate remains independent.
Quoted annotations and `TYPE_CHECKING` imports preserve that runtime floor.

## Coverage-guided parser fuzzing

The pinned analysis environment is CPython 3.12. On Linux x86-64 with that
interpreter, `make ci-deps dev-coverage-fuzz` installs the pinned
Atheris tool and reuses the deterministic runner's Slurm state/host-list and PBS
core-range checks with coverage-guided byte inputs. Both forges run this target
in their modern analysis lane; older runtimes and PyPy keep the deterministic
gate. Atheris is never selected by the CI requirements on PyPy.

The default run is limited to 5,000 inputs, 30 seconds, and 256-byte inputs.
`FUZZ_CASES`, `FUZZ_SEED` and `FUZZ_ARTIFACT_DIR` are configurable. Corpus entries
and crash inputs are retained under `artifacts/fuzz/` and uploaded by CI. Replay
an individual failure with `python -m tools.atheris_fuzz /path/to/crash-input`.
Assertions and unexpected exceptions fail the run. Atheris is a development-only
dependency; scheduler runtime imports and Python 3.6 support are unchanged.
Scorecard recognizes the Atheris integration after it reaches the scanned branch;
the published score is verified separately after that scan.
