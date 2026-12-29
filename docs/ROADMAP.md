# qtop Roadmap

qtop's immediate goal is a validated 1.0 release: dependable terminal
monitoring across supported schedulers, reproducible installation,
actionable failures and documented compatibility.

**Python 3.6 compatibility is a requirement for 1.0.** qtop must remain
usable on common Linux HPC systems with limited internet access, no administrator
privileges and minimal Python installations, including the widespread rhel8/py36 combination.

Last reviewed: 2026-12-29 (open items checked against the source, documentation and releases)

## How to Read This Roadmap

- **Now** identifies work needed to validate and deliver 1.0.
- **Next** identifies improvements to pursue after the release gates.
- **Later** identifies proposals that need an owner, evidence, or a design.
- `[x]` means the stated implementation or bounded check exists in the reviewed
  tree; `[ ]` means work or release evidence remains. A parent stays open until
  all its acceptance criteria are met.
- `[CI]` means a configured CI job calls a shared Makefile gate that fails when
  the stated check fails. It is scoped to that gate's inputs and interpreter lanes,
  not a claim that a particular run passed or that branch protection requires it.
- Optional local targets, report-only analyzers, nightly-wide lanes
  and external service activation do not count as enforced checks.
  See [the CI contract](ci-structure.md#the-makefile-contract).
  Release availability is recorded separately in the changelog.

Issues track implementation details. This roadmap tracks priorities,
dependencies and completion criteria. Update it when a milestone changes
or a release is prepared.

## Progress Checklist

- [x] [CI] Shared tests, scheduler fixtures, lint/format and deterministic fuzzing
  run through `make ci-github` / `make ci-gitlab`.
- [x] [CI] Python 3.6 syntax, samples and clean source-to-wheel installation have
  dedicated AlmaLinux 8 gates (`compat-py36`, `ci-legacy-install-check`).
- [x] [CI] Static contracts/types, bounded Atheris fuzzing and the configured
  coverage floor have dedicated modern-Python jobs.
- [x] [CI] Capture/replay, anonymous snapshots and representative CLI failures
  have regressions in `make test`.
- [ ] Collect compatibility and artifact evidence for the chosen 1.0 revision.
- [ ] Complete live scheduler soak testing and resolve release blockers.
- [ ] Finish release documentation, publication checks and the release decision.

## Now: Validate and Deliver 1.0

### Compatibility and Runtime Portability

- [ ] Validate Python 3.6 compatibility throughout the release path.
  - [x] [CI] Compile runtime/tooling syntax with Python 3.6 through `make compat-py36`; preserve this compatibility in new work.
  - [x] [CI] Implement the dependency-light AlmaLinux 8 / Python 3.6 lane on both CI providers.
  - [x] [CI] Exercise Python 3.6 installed version/help/demo and source scheduler fixtures through `ci-legacy-install-check` and `compat-py36`.
  - [x] [CI] Check package metadata, bundled defaults and the release wheel's installation on Python 3.6, with no legacy build tools (`ci-legacy-install-check`).
  - [x] [CI] Check the installed wheel has no runtime dependency declarations; legacy installation uses a separate pinned tool environment.
  - [ ] Record passing compatibility and installation evidence for the chosen 1.0 revision.

- [x] Document the supported environment matrix.
  - [x] Identify configured Linux/interpreter lanes in the [CI structure](ci-structure.md) and linked matrix workflows; passing-run evidence remains release-specific.
  - [x] Distinguish runtime compatibility from developer-tool requirements in [README.md](../README.md), [CONTRIBUTING.md](../CONTRIBUTING.md) and CI dependency markers.
  - [x] State native Windows/WSL scope and POSIX-only test limits in
    [local testing](local-testing.md); a GitHub job smoke-tests native Windows.
  - [x] Newer Python compatibility ([#546](https://github.com/qtop/qtop/issues/546)): CPython 3.15 runs the suite in
    the GitHub `CI: coverage` job, and the GitLab nightly matrix adds PyPy lanes.

### Scheduler Validation and Soak Testing

- [ ] Complete a documented soak-testing campaign.
  - [ ] Track reports in [#609](https://github.com/qtop/qtop/issues/609) to [#614](https://github.com/qtop/qtop/issues/614).
  - [x] `make dev-soak SOAK_ARGS='--backend slurm --live'` records qtop revision, scheduler version, Python version,
    cluster size, duration and resource use; it stops with the error at a failure.
  - [x] Add a bounded PTY watch/resize/capture harness with resource reports (`make dev-soak`) and terminal-restoration regressions.
  - [ ] Exercise sustained live watch mode, filtering and replay on each supported scheduler.
  - [ ] Observe memory use, refresh latency and temporary-file growth.
  - [ ] Triage findings and resolve release blockers before declaring 1.0 ready.

- [ ] Establish explicit validation coverage for SLURM, PBS, SGE and OAR.
  - [ ] Record live-test evidence separately from the implemented [fixture gates](ci-sample-gates.md).
  - [x] [CI] Run existing empty/malformed-input, array/task, parallel-job and state regressions through `make test`; expand coverage as new failures are found.
  - [x] [CI] Check committed fixture accounting and exports through backend tests, `tests/test_runtime.py` and `make backend-validation`.
  - [ ] Resolve or explicitly defer reproducible correctness bugs.
  - [x] [CI] Preserve queue-summary order/expansion in `tests/test_summary.py`.
  - [x] [CI] Queues keep the scheduler's input order and expand or collapse on request
    ([#560](https://github.com/qtop/qtop/issues/560)); `test_queueing_summary_preserves_order_and_expands`.

### Predictable Failures and Safe Capture

- [ ] Make expected operational failures actionable.
  - [x] [CI] Cover representative missing-command/input, invalid-config and malformed-XML failures in CLI/runtime regressions.
  - [x] [CI] Assert nonzero exits for the covered operational failures; review uncovered paths before release.
  - [ ] Review diagnostic completeness across all release-blocking failure paths.
  - [x] [CI] Exercise operational failure cleanup and stdout restoration in `tests/test_runtime.py` and `tests/test_cli.py`.
  - [x] Related QA work in [#484](https://github.com/qtop/qtop/issues/484) is closed.

- [x] Validate capture and anonymization behavior.
  - [x] [CI] Reproduce normalized state and rendering from support snapshots in `tests/test_sample.py`.
  - [x] [CI] Check anonymized snapshot job/node/queue links and configuration masking in `tests/test_sample.py`.
  - [x] [CI] Test snapshot archive creation/loading, invalid payloads and disabled imported lookup commands in `tests/test_sample.py`.
  - [x] Document masking scope and limitations in [the user guide](documentation.md) and [security guide](OpenSSF/secure-coding-pyscg.md).
  - [x] `-A` is no longer experimental and needs no `-e` since 0.9.20261111
    ([#548](https://github.com/qtop/qtop/issues/548)).

### Packaging and Release Delivery

- [ ] Validate release artifacts before publication.
  - [x] [CI] Build sdist/wheel artifacts; legacy installation checks version metadata against the source.
  - [x] [CI] Validate the exact sdist/wheel pair in clean environments through
    `make cd-release-check`, required by both CI build entry points.
  - [x] Retain passing artifact/compatibility evidence for the chosen release revision:
    `release-draft.yml` attaches the `cd-release-check` report (`qtop-release-evidence.json`) to each release.
  - [ ] Audit all release documentation/package contents beyond the bundled configuration and help checks.
  - [x] [CI] Run demo, CLI and committed scheduler samples from installations
    of the supplied wheel and a wheel rebuilt from the supplied sdist.
  - [x] [CI] Run `make ci-legacy-install-check` in the required AlmaLinux 8 / Python 3.6 jobs.
  - [x] Provide preview/write release preparation with dirty-file, version and
    tag checks in `cicd.cd.prepare_release` and `tests/test_prepare_release.py`;
    see [release preparation](ci-structure.md#release-preparation).

- [x] Publish a current, consistent release.
  - [x] Align the source version, Git tag, release notes and PyPI artifacts.
    - [x] [CI] `make cd-release-tag-check` stops `release-draft.yml` before building or
      publishing unless the release tag is `v<__version__>`. Temporary: remove
      or rework it with the 1.0 namespace change.
    - [x] [CI] `release-draft.yml` runs the core matrix (`nightly-core.yml`) on the release tag
      and signs or publishes nothing unless it passes.
  - [x] Summarize user-visible changes ([CHANGELOG.md](../CHANGELOG.md)) and
    [known limitations](documentation.md#known-limitations).
  - [x] [CI] Verify installation from the published package: `release.yml`'s `verify-published` job, first run with
    the release after 0.9.20261211.
  - [x] Update installation documentation once publication is confirmed.

### Hardware Map

- [ ] Settle the hardware map (`experimental_hardware_map`) for 1.0: derive its fields from
  `nvidia-smi topo -m`, hwloc and cgroup cpusets instead of writing them, add pinning
  fields (cgroup cpusets), and draw the groups in the matrix (reordered nodes, group lines).

### Documentation and Release Decision

- [ ] Validate the 1.0 user documentation.
  - [x] [CI] Run the quickstart's trace, capture and export commands and parse the README's (`tests/test_quickstart.py`).
  - [x] [CI] Check the user guide's examples: `tests/test_quickstart.py` parses its commands, runs those on committed
    traces and compares its export; replay times, limits and failures were tried by hand for 0.9.20261221.
  - [x] Document [what each scheduler needs](documentation.md#what-each-scheduler-needs) and the supported environments.
  - [x] Identify experimental features individually: [experimental features](documentation.md#experimental-features).
  - [x] Preserve historical release information ([CHANGELOG.md](../CHANGELOG.md)).
  - [x] Documentation refresh [#498](https://github.com/qtop/qtop/issues/498) and history reconciliation
    [#489](https://github.com/qtop/qtop/issues/489) are closed.

- [ ] Record the 1.0 release decision.
  - [ ] Link compatibility, artifact, scheduler and soak-test evidence.
  - [ ] Confirm no unresolved release-blocking failures remain.
  - [ ] List deferred issues and known limitations with their rationale.
  - [ ] Record the validated release revision.
  - [ ] Declare `Development Status :: 5 - Production/Stable` on PyPI; until then qtop declares no status.

## Next: Strengthen Data and Maintainability

- [ ] Define the machine-readable output contract.
  - [x] Document current `-E` structure and scope in [the user guide](documentation.md).
  - [x] Document current fields/types, identity and missing-value semantics in
    the [schema guide](cluster-state-model.md) and `core_state_types.py`.
  - [x] Define schema-version, beta revision and replay compatibility contracts
    with Python regressions and the shared Python/CUE fixture corpus.
  - [ ] Define concrete timestamps and generic quantities/units when a backend
    and consumer require them; current observations contain no usage history.
  - [ ] Reliable UTC times. PBS, SGE, OAR and LSF print dates without a zone, which qtop reads in the
    zone of its own host (`qtop_py/schedulers/details.py`): wrong for a trace saved in another zone and
    up to an hour off when clocks go back; LSF also leaves out the year. Options: save the zone with a
    trace, or ask for epoch seconds where the scheduler can give them, as `SLURM_TIME_FORMAT=%s` does.
  - [x] [CI] Check scheduler exports and normalized-state round trips in `tests/test_runtime.py` and `tests/test_cluster_state.py`.
  - [ ] Open a separate proposal if live streaming has a demonstrated use case.

- [ ] Make qtop's samples useful for audit and governance ([guide](audit.md)).
  - [x] Samples with a UTC time reference, a device-hours report with input hashes, and a check of `sacct`
    against them (`qtop_py/audit.py`, `tests/test_audit.py`).
  - [ ] Try the `sacct` check on a live Slurm cluster.
  - [ ] Record accounts, QOS and job times, once a site says which questions its auditors ask.

- [x] Separate parsing, normalized state and presentation incrementally.
  - [x] Extract normalized state, snapshot support and viewport helpers with focused interfaces ([architecture](architecture.md)).
  - [x] Separate explicit MVU model/update, snapshot queries and terminal presentation.
  - [x] Remove runtime-global dependencies from the new MVU path; runtime tests
    reject module-state mutation.
  - [x] Retire the public compatibility adapters and their global-context tests
    together (0.9.20261119); tests build explicit models via `tests/mvu_support.py`.
  - [x] [CI] Run backend rendering and runtime/capture regressions through the shared test and sample gates.
  - [x] [CI] Check extracted runtime/tooling syntax through `compat-py36`;
    Python 3.6 compatibility remains a requirement for future changes.
  - [x] Document incremental plugin/schema boundaries and retain the viewport
    in the UI layer; see
    [readiness](architecture.md#extension-boundaries-and-readiness).

- [ ] Expand scheduler regression coverage as bugs are resolved.
  - [x] [CI] Reject malformed PBS allocation prefixes, including a malformed
    row after a valid one, in `tests/plugins/test_pbs.py`.
  - [ ] Add a focused fixture for each further parsing or accounting failure.
  - [ ] Use synthetic or explicitly approved anonymized snapshots.
  - [ ] Document fixture provenance and expected behavior.
  - [x] Provide `dev-test-fast` and a one-command local gate run (`uvx nox`);
    [local testing](local-testing.md) keeps the full gate distinct.

## Later: Conditional Expansion

Open items here are proposals, not 1.0 release requirements.

- [x] Add repository-scoped [Security Insights](OpenSSF/security-insights.yml) and
  [OpenSSF preparation/evidence guidance](OpenSSF/openssf-readiness.md).
- [ ] Complete Best Practices/OSPS assessments and verify external repository
  settings against their evidence requirements. Best Practices stands at gold (2026-12-29);
  OSPS level 3 is open.
  - [x] Publish the Best Practices project 16179 reference and dynamic badge in
    README; [readiness guidance](OpenSSF/openssf-readiness.md) separates
    registration from assessment completion.
- [x] Add release SBOMs/provenance and evaluate Darnit, Minder or Gemara consumers
  when their evidence and permission requirements are defined.
  - [x] Generate, attest and attach release SBOMs and build provenance in
    `release-draft.yml`; see [supply-chain plan](OpenSSF/supply-chain-sbom.md).
  - [x] Evaluate Darnit, Minder or Gemara consumers: Darnit runs report-only
    (`make ci-osps-audit`); Privateer/Gemara and Minder are deferred with reasons in
    [OpenSSF readiness](OpenSSF/openssf-readiness.md#future-integrations).

- [ ] Add HTCondor support.
  - [x] Synthetic JSON ClassAd traces in `tests/plugins/htcondor_samples/basic`.
  - [ ] An owner and anonymized traces from a live pool (multiple schedds, GPUs).
  - [x] [CI] Parser, accounting and terminal smoke checks
    (`tests/plugins/test_htcondor.py`, conformance, sample gate).
- [ ] Add LSF support.
  - [ ] Requires an owner and representative synthetic or approved anonymized traces.
    - [x] Synthetic LSF 10.1 traces in `tests/plugins/lsf_samples/basic`.
    - [ ] An owner and anonymized traces from a live cluster.
  - [x] Define the supported command/output variants and normalized-state mapping
    (`bhosts -w`, `bqueues -w`, delimited `bjobs -o`; see docs/documentation.md).
  - [x] [CI] Include parser, accounting and terminal smoke checks
    (`tests/plugins/test_lsf.py`, conformance, masked-trace replay, sample gate).

- [ ] Add Flux support.
  - [x] Traces captured from a flux-core 0.91 test instance in `tests/plugins/flux_samples/basic`.
  - [x] GPUs and shared nodes: `tests/plugins/flux_samples/gpu_shared`, shown through the neutral `gpu_*` fields.
  - [ ] An owner and anonymized traces from a multi-user system instance.
  - [x] [CI] Parser, accounting and terminal smoke checks
    (`tests/plugins/test_flux.py`, conformance, sample gate).

- [ ] Provide EasyBuild packaging.
  - [x] Track a version-matched EasyBuild recipe under `docs/`, synchronized by
    `cicd.cd.prepare_release`; site deployment is not certified by this file.
  - [x] The recipe passes EasyBuild 5.4.2's contribution checks, and installs and runs on Python 3.13 and 3.14
    with stand-in compiler modules; a full toolchain build remains.
  - [ ] Requires a site use case and a maintainer able to validate deployment.
  - [ ] Verify configuration discovery and operation without administrator privileges.

- [x] Define an initial telemetry vocabulary and optional export integration
  ([#553](https://github.com/qtop/qtop/issues/553)).
  - [x] Name qtop's keys and metrics after OpenTelemetry's conventions
    ([table](cluster-state-model.md#opentelemetry-names)), with `--name-map` to use those or your own.
  - [x] Reuse the normalized state; user names stay out of the metrics unless `--metrics-users` asks.
  - [x] Keep it free of dependencies: a collector example is in `contrib/otel`.
  - [ ] Collect what has no source yet: job name, cluster name, requested resources, queue limits.

## Delivered Foundations

The following implementations are present; preserve them and collect evidence
for the chosen 1.0 release revision:

- [x] Python 3 migration and removal of Python 2 runtime support.
- [x] [CI] Slurm support with committed trace fixtures.
- [x] [CI] Shared Makefile entry points for local, GitHub and GitLab CI.
- [x] [CI] Fast committed SLURM, PBS, SGE and OAR sample gates.
- [x] [CI] A dependency-light AlmaLinux 8 / Python 3.6 compatibility lane.
- [x] Display support for clusters with more than 1,000 nodes.

### Implemented CI/CD Tooling

Checked items below mean the tooling or workflow is implemented in this
repository. They do not certify a particular run, release, or external
service activation. The release gates above still require evidence for the
chosen release revision.

#### Shared Local Validation and Artifacts

- [x] [CI] Shared Makefile validation entry points: `ci`, `ci-github`,
  `ci-gitlab` and the git-free `ci-nightly` path ([Makefile](../Makefile)).
- [x] [CI] Ruff lint and format checks through `make lint format-check`.
- [x] Local fix targets and a pre-commit Ruff hook ([.pre-commit-config.yaml](../.pre-commit-config.yaml)).
- [x] [CI] Modern-Python contracts and type checking with Mypy, Pyright and ty
  through `make type-check`.
- [x] [CI] Bounded coverage-guided parser fuzzing through `make dev-coverage-fuzz`.
- [x] [CI] Hypothesis property regressions included in the full pytest suite.
- [x] Pinned modern CI dependencies with a separate dependency-light legacy
  path ([requirements-ci.txt](../requirements-ci.txt)).
- [x] [CI] pytest suite execution through `make test`.
- [x] [CI] coverage.py terminal reporting and Cobertura XML through
  `make coverage` and `make ci-coverage-xml`.
- [x] [CI] Diff/source fortifications: generated-file review warnings, added-text
  checks in [repo_sanity.py](../tools/repo_sanity.py), with unsuppressible Ruff
  rules rejecting `eval()` and wildcard imports.
- [x] [CI] Tracked-text UTF-8, bidi, invisible-character and confusable-character
  audits with report artifacts through `make ci-repo-sanity` (both primary PR lanes;
  critical findings fail, warnings require `--strict`).
- [x] [CI] Seeded parser stress checks through `make dev-deterministic-fuzz`.
- [x] [CI] Committed PBS, SGE, Slurm, OAR and demo fixture gates through
  `make sample-gate` / `make backend-validation`.
- [x] ANSI-colour text and SVG backend review artifacts through
  `make dev-backend-colour-artifacts` / `make dev-render-backends`.
- [x] Exported JSON trace validation through `make dev-trace-export-validation`;
  requires a supplied `TRACE_JSON_B64` payload.
- [x] Larger archived PBS sample sweep through `make dev-test-pbs-samples`;
  requires the external sample corpus and skips when it is absent.
- [x] Slurm parser tests and committed-sample rendering through
  `make dev-test-slurm-samples`.
- [x] [CI] Python 3.6 syntax compilation and dependency-light scheduler sample
  validation through `make compat-py36`.
- [x] Independent GitHub Actions auditing and safe fixes through
  `make ci-zizmor` / `make dev-zizmor-fix`.

#### GitHub Actions

- [x] Branch/PR validation across configured modern Python versions,
  a separate AlmaLinux 8 / Python 3.6 gate, and integrated type/fuzz/coverage
  checks; package artifacts are validated independently ([build.yml](../.github/workflows/build.yml)).
- [x] Manual shared CI dispatch and Cobertura artifacts in the primary workflow
  ([build.yml](../.github/workflows/build.yml)).
- [x] Scheduled/manual distro and interpreter matrix in two runs, a blocking
  core and a wider drift watch, with retained validation artifacts
  ([nightly-core.yml](../.github/workflows/nightly-core.yml),
  [nightly-wide.yml](../.github/workflows/nightly-wide.yml)).
- [x] OpenSSF Scorecard analysis, SARIF artifacts/code-scanning uploads
  and public-result publication from `main`
  ([scorecard.yml](../.github/workflows/scorecard.yml)).
- [x] Commit-SHA-pinned actions, explicit workflow permissions and
  checkout without persisted credentials.
- [x] Published-release workflow that validates, builds distributions
  and publishes through the `pypi` environment using OIDC
  ([release.yml](../.github/workflows/release.yml)); successful delivery
  requires the corresponding PyPI trusted-publisher/environment setup.

#### GitLab CI

- [x] Modular test/coverage, build, security, nightly-matrix and Scorecard
  configuration with duplicate-push-pipeline suppression
  ([.gitlab-ci.yml](../.gitlab-ci.yml)).
- [x] Modern-Python validation and AlmaLinux 8 / Python 3.6 compatibility
  jobs using shared Makefile targets ([test configuration](../cicd/ci/test.gitlab-ci.yml)).
- [x] Source/wheel builds after validation, with retained distribution
  artifacts ([build configuration](../cicd/ci/build.gitlab-ci.yml)).
- [x] Cobertura coverage reports for merge-request presentation
  ([test/coverage configuration](../cicd/ci/test.gitlab-ci.yml)).
- [x] SAST, IaC SAST and Secret Detection template integration
  ([security configuration](../cicd/ci/security.gitlab-ci.yml)).
- [x] Dependency Scanning left out: it needs GitLab Ultimate; GitHub's
  `dependency-audit` checks the pins of `requirements-ci.txt`.
- [x] Ruff-derived GitLab Code Quality reports, pinned pip-licenses
  Markdown/JSON reports and repository-sanity report jobs.
- [x] Scheduled/manual compatibility matrix using `NIGHTLY_MATRIX=1`, off since 2026-12-29
  ([matrix configuration](../cicd/ci/nightly-matrix.gitlab-ci.yml)); a GitLab
  pipeline schedule must be configured separately.
- [x] Optional scheduled/manual Scorecard job using `SCORECARD=1`, off since 2026-12-29, with
  a digest-pinned image and JSON artifacts
  ([Scorecard configuration](../cicd/ci/scorecard.gitlab-ci.yml)); requires
  schedule/variable setup and the documented GitHub authentication token.

#### Compatibility Matrix and Packaging Helpers

- [x] Shared distro bootstrap/lane runner for both CI providers, including
  isolated environments for modern distro interpreters and private
  pytest temporary roots ([cicd/ci/scripts/matrix_lane.sh](../cicd/ci/scripts/matrix_lane.sh)).
- [x] Source and wheel builds through `build`, `ci-github-build`,
  `ci-gitlab-build` and `dist`, plus package-version reporting.
- [x] Generated-output cleanup and complete local rerun helpers;
  cleanup requires explicit confirmation. These helpers are local tooling,
  not enforced CI acceptance checks.

Bandit, standalone pip-audit/gitleaks/detect-secrets gates, DAST, container
scanning and GitLab Advanced SAST are not implemented as active gates in
the current pipeline. Historical local scanner baselines are documented
in [the security assessment](OpenSSF/secure-coding-pyscg.md).

See [CHANGELOG.md](../CHANGELOG.md) for historical changes and released versions.

## Contribution Constraints

Runtime dependencies must remain minimal. CI and developer-only dependencies
must remain pinned and isolated from the runtime path.

Changes intended for 1.0 must preserve Python 3.6 compatibility. Any future
change to the minimum Python version requires an explicit support-policy
decision and documentation.

Scheduler fixtures must be synthetic or explicitly approved and anonymized.
Contributions should identify the user-visible problem, relevant roadmap
item or issue and evidence that the change works.

### Slurm JSON backend

- [x] Versioned JSON input and explicit JSON selection; legacy Slurm default.
- [x] Independent 20-second collection, cancellation and stale-data display.
- [x] Shared Slurm identities, CPU/GPU metadata and portable anonymized replay.
- [x] [CI] JSON fixtures in sample, installation, parser and fuzz gates.
- [ ] Real-cluster RPC/version compatibility evidence; fixtures are synthetic.
- [ ] NVML/live GPU telemetry and physical MIG topology (deferred).
