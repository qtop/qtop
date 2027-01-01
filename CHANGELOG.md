# Changelog

Notable changes by version, newest first. See the
[roadmap](docs/ROADMAP.md#now-validate-and-deliver-10) for 1.0 release gates.

## 0.9.20270101

- Bugfix: a saved state with a wrong type in a Slurm resource field is refused, not a traceback
- Feature: saved traces carry the UTC offsets of their cluster, so `-s` gives right times anywhere
- Feature: `--json` names jobs, and the cluster where `Slurm` JSON or `PBS` says it; `-A` hides both
- Feature: the audit finds jobs whose `GPU` model differs between the samples and `sacct`
- Feature: the audit gives `reconciliation` verdicts, `not_compared` and a portable `evidence_id`
- Removed: the MCP server is now the package `qtop-mcp`; `python -m qtop_py.mcp` hands over to it
- Tests: rules over the whole schema, recorded `PBS` output and worked examples replace 48 tests
- Release: update version metadata to `0.9.20270101`

## 0.9.20261227

- Bugfix: broken PBS and OAR lines (long blanks, odd job lists) can no longer keep qtop busy
- Bugfix: a Slurm GPU entry lists 1024 devices at most, not 100000, so odd input needs less memory
- Bugfix: `qtop_py.mcp` no longer ends on a tool name that is not text or deeply nested JSON
- Docs: `SECURITY.md` says which reports of slow or failing reads count as vulnerabilities
- Feature: every round of `demo72` shows its eight accounts, so the list keeps its length in `-w`
- Feature: `qtop_py.metrics.complete()` says whether Slurm records were lost while reading
- Feature: `PBS` (Torque) and `SGE` nodes carry the `load` they reported, so idle ones stand out
- Feature: `OAR` nodes under maintenance carry that as their `reason`
- Release: update version metadata to `0.9.20261227`

## 0.9.20261226

- Bugfix: `workernodes_matrix` in `qtopconf.yaml` takes rows of your own; its example works (#28)
- Bugfix: `qtop --json` always gives `np` as a number; for Slurm, PBS and SGE it was text
- Bugfix: `qtop --json | head` and other cut-off output end quietly, not with "Broken pipe"
- Bugfix: `-R` without a time replays the last `replay_last`, as `qtopconf.yaml` says
- Bugfix: qtop warns about mistyped backends and commands under `schedulers:`
- Bugfix: `python -m qtop_py.mcp` and `qtop_py.metrics` take `--batch-system` like `qtop` itself
- CI: a push to a pull request starts three workflow runs, not five; live tests run after the merge
- CI: `make ci-render-diff`, `ci-perf-budget` and `ci-smoke` replace direct calls of `tools/`
- CI: `make ci-baseline-build` builds the AlmaLinux baseline image, on GitHub or a laptop
- Docs: `docs/cluster-state-model.md` maps the `--json` keys to OpenTelemetry names (#553)
- Docs: `contrib/otel/collector.yaml` gives metrics and jobs those names in a collector (#553)
- Docs: the security, testing and profiling reports give results of 2026-12-29
- Feature: `colors` in a row of `workernodes_matrix` colours its values by number or by text (#28)
- Feature: `--node-fields np,reason` shows any text or number field of the nodes before the core map
- Feature: `demo72` runs jobs of LHC and grid pool accounts, with their colours and `-G` names
- Feature: options have names like `--source-dir` and `--force-names`; the old ones still work
- Feature: `--name-map FILE` gives `--json` and `--metrics-out` names of your own (#553)
- Feature: `--json` gives `qtop_version` and the `tier` of each node, such as `free` or `full`
- Removed: `--demanding`, a second name of `--strict`
- Security: a Slurm GPU (`GRES`) string over 1024 characters is refused before it is parsed
- Tests: `tests/public_interface.txt` lists the options and `--json` keys that have to stay
- Tools: `contrib/demo-api` writes a static OpenAPI page to query the `demo72` cluster
- Tools: `make cd-release-prepare` can make a `1.0.0`; until now it took only dated versions
- Release: update version metadata to `0.9.20261226`

## 0.9.20261225

- Bugfix: `./qtop -B -e` from a source checkout starts the web view on macOS and Windows too
- CI: tools come only from files PyPI had by `CICD_AS_OF`, so none added later can get in
- CI: GitLab runs pipelines for `main` and `develop` only, for now, to save its free minutes
- CI: GitLab's nightly matrix and Scorecard are off for now, as GitHub runs both
- CI: only `main` publishes a release version to GitLab, whichever branch is the default there
- Docs: the threat model covers the experimental web view, the only part that opens a network port
- Refactor: `qtop_py/metrics.py` stops at an unreadable export in a way that `CodeQL` can follow
- Security: opening the experimental web view (`-B -e`) to a network warns that it has no login
- Release: update version metadata to `0.9.20261225`

## 0.9.20261224

- Bugfix: inline maps and list keys with spaces in a configuration file are refused, not misread
- CI: `make cd-release-finish` asks its question directly, without opening a pager first
- CI: a release draft is ready about 30 seconds sooner: shorter soak, signatures checked in parallel
- CI: `make cd-release-finish` also pushes `main` to GitLab, which stopped pulling it from GitHub
- CI: the source archive is reproducible too: rebuilding a commit gives the same bytes
- CI: GitLab measures coverage in a job of its own, on Python 3.15 and 4 CPUs, as GitHub does
- CI: GitLab shows coverage with two decimals, so that its history chart shows small changes
- CI: GitLab puts its builds in its package registry: releases by itself, other branches by hand
- Docs: list every CI tool and where its version is fixed in `docs/ci-structure.md`
- Docs: compare what each CI tool can reach on GitHub, and if GitLab would confine it better
- Docs: `skills/qtop-python-release` guides AI agents that change, check or release `qtop`
- Feature: the web view serves `/openapi.json`, which describes its paths for clients and AI agents
- Release: update version metadata to `0.9.20261224`

## 0.9.20261223

- Bugfix: a silent client no longer blocks the web view for everyone else
- Bugfix: a quoted key in a configuration file is read without its quotes
- CI: a release run has one job less: the signatures are verified by the job that fills the draft
- CI: GitLab compares with the previous push, not a stale `develop`; its lanes install `git`
- CI: GitLab no longer starts the dependency scan, which needs a paid plan; GitHub checks the pins
- CI: the quick soak is part of the core matrix, so a failed soak now stops a release
- Docs: December items here put versions, files, commits and software names in backticks
- Docs: the README GIF shows `qtop` `0.9.20261222`, recorded from the files of that release
- Feature: `qtop --schema` prints the JSON Schema of `--json`, which now explains every field
- Feature: `PBS` and `LSF` jobs carry `submit_time` and `reason`, `SGE` and `OAR` jobs `submit_time`
- Feature: a mistyped key in a configuration file gets a warning with the closest known key
- Feature: the web view serves the schema of `/api.json` at `/schema.json` and links to it
- Feature: the web view serves `/metrics` and `/summary.json`; `experimental_web_public` hides names
- Security: the web view answers only to `localhost` or an IP address while it is on loopback
- Release: update version metadata to `0.9.20261223`

## 0.9.20261222

- Bugfix: a name the MCP server masks with `-A` keeps its meaning when other jobs end
- Bugfix: `Slurm` JSON cut inside a string is read once, not again from each quote in it
- Bugfix: a malformed `filtering` or `highlight` rule is an error that names it
- Docs: the README GIF is the newer recording, which starts `demo_slurm_arrays`
- Feature: `qtop mcp` runs the command an installed package registers in `qtop.commands`
- Feature: `Slurm` jobs carry `submit_time` and `reason`, nodes `reason` and `reason_time`
- Feature: `qtop mcp --mcp-path PROGRAM` runs that program instead of the installed package
- Feature: `--gpu-only`, `--capacity-check` and `--capex-check` answer questions about GPUs and CPUs
- Feature: `--opex-check` prints which queues hold the CPUs and GPUs in service, and what idles
- Refactor: four unused arguments, attributes and helpers are gone
- Tests: the release tests also pass with `git 2.34`, the version in Ubuntu 22.04
- Release: update version metadata to `0.9.20261222`

## 0.9.20261221

- Bugfix: `-w 0` is refused, and a broken line in a configuration file is an error that names it
- Bugfix: watch mode takes single keys and finds the window size on Solaris too
- Bugfix: a wrong `-R` time, or a file `qtop_py.metrics` cannot read, no longer ends in a traceback
- Bugfix: the MCP server no longer passes off the time it read a `--state` file as `collected_at`
- Bugfix: the release recording ends with a pause, so that players no longer lose its last line
- CI: `make ci-deps` installs only listed, prebuilt packages, and each GitHub job has a time limit
- CI: digests pin the images of two PR jobs, and a date pins what `Darnit` pulls in
- CI: the smoke test also runs on ARM Linux, and every night on macOS
- Docs: an issue form for wrong numbers; PyPI links the source and lists Python 3.7 and 3.8
- Docs: the user guide matches `qtop` again, and a test runs its commands on the committed traces
- Docs: the `SonarQube` review adds the one new finding of the `5494be6` scan, to be accepted
- Feature: `--support-info` prints what a bug report needs: versions, system, schedulers and files
- Feature: `--json` prints the export to stdout, e.g. for `jq`; `-b slrum` suggests `slurm`
- Feature: the audit report has a version, a schema and the source of each fact; `audit.report()`
- Feature: `-R 10m` replays the last ten minutes
- Refactor: `tools/render_diff.py` no longer returns a status that was always 0
- Refactor: `tools/run_tests.py` `changed`, `commits` and `mutants` replaces three scripts
- Refactor: `tools/soak.py` `watch` and `replay` replaces two scripts; `watch` takes any backend
- Tests: `make lint` checks the spelling, and a test that hangs for two minutes prints where
- Release: update version metadata to `0.9.20261221`

## 0.9.20261220

- Bugfix: an odd `Flux` resource list no longer slows `qtop` down; also in the `PBS` sample check
- CI: baseline image `20261226-2024` replaces `20261224-2350`: same packages, user renamed to `ci`
- CI: the coverage job runs on Python 3.15.3
- CI: the weekly OSPS audit pins every part of `Darnit`; the newer ones leave 26 controls unjudged
- CI: the release recording plays the session of the README's animation, scene by scene
- Docs: `ROADMAP.md` moves to `docs/`; `QUICKSTART.md`, only a pointer to the one in `docs/`, is gone
- Docs: the OpenSSF documents and the threat model live in `docs/OpenSSF`; the old paths link to them
- Docs: the `SonarQube` review covers the 35 findings of the `f366b0d` scan and how to accept them
- Feature: scheduler names accept a hyphen for the underscore: `-b slurm-json` is `slurm_json`
- Refactor: the job array demo `demo_arrays` is now `demo_slurm_arrays`; the README GIF shows it
- Release: the release workflow writes the draft's title and notes, which a rerun leaves alone
- Release: `make cd-release` tags after CI, `make cd-release-finish` publishes and moves `main`
- Release: update version metadata to `0.9.20261220`

## 0.9.20261219

- CI: the release recording plays in full; `asciinema` on macOS showed only its first lines
- CI: the release recording takes 3 seconds, not 1, so that slow terminals show every line too
- CI: the release SBOM is attested with `actions/attest`, as `actions/attest-sbom` is deprecated
- Docs: the `SonarQube` review covers the 28 vulnerability findings of the 2026-12-26 scan
- Refactor: `ATTEST_REPO`, the `make` variable for the project's GitHub repository, is now `CICD_REPO`
- Refactor: CI files move from `ci/` to `cicd/ci/` and the release tools from `tools/` to `cicd/cd/`
- Refactor: build, SBOM, attestation, release and baseline targets move to a reusable `cicd/cicd.mk`
- Refactor: code in `cicd/` names no project; the `Makefile` and `.gitlab-ci.yml` pass in names and files
- Refactor: the live scheduler tests move to `cicd-tests/live`, which `LIVE_DIR` in the `Makefile` names
- Tools: `state-compat` refuses a base that starts with a dash, which `git` took for an option
- Tools: `make help` groups the targets; CI, release and helper ones now start with `ci-`, `cd-` or `dev-`
- Release: update version metadata to `0.9.20261219`

## 0.9.20261218

- CI: the AlmaLinux 8 baseline image `20261224-2350` updates `shadow-utils` and `sqlite-libs`
- CI: GitHub workflow names start with `CI:` or `CD:`, and a test keeps the release ones under `CD:`
- Docs: the SLSA Build L3 self-assessment cites SLSA v1.2 and the v* tag protection now in place
- Release: update version metadata to `0.9.20261218`

## 0.9.20261217

- CI: the baseline image builds from a newer AlmaLinux 8 image
- CI: a release no longer waits for the quick soak, which moves below its path in the run graph
- CI: `Dependabot` opens one PR a month, for pins at least 21 days old; security fixes come any time
- CI: a release no longer runs the test suite again after the core matrix, about a minute less
- Docs: the README introduces plugins as a generic mechanism
- Security: releases are built in the workflow that signs them, as SLSA Build L3 asks
- Release: `make release-sign` signs the release tag, from the version and commit on `develop`
- Release: update version metadata to `0.9.20261217`

## 0.9.20261216

- CI: a release tag also uploads its signed files to TestPyPI and installs `qtop` from there
- CI: `Dependabot` keeps the OS release of Docker images and groups their digest updates in one PR
- CI: pins: `OSV-Scanner 2.8.0`, `CodeQL action 4.39.7`, `CUE 0.18.1`, `cyclonedx-bom 9.0.2`, `PyYAML 6.0.5`
- Docs: when `PyPy` is faster than `CPython`, and why `PYTHONOPTIMIZE` does not help
- Release: update version metadata to `0.9.20261216`

## 0.9.20261215.post1

- CI: release files are signed and attached to the draft; publishing it uploads them to PyPI
- CI: the fixture soak takes 2 minutes, not 10, and a release runs it beside its other checks
- Tools: release helpers accept `0.9.YYYYMMDD.postN`, for a second release of the same date
- Release: release tags are signed; the release helper prints `git tag -s` instead of `git tag -a`
- Release: update version metadata to `0.9.20261215.post1`

## 0.9.20261215

- Bugfix: `OpenPBS` nodes show the CPUs `PBS` offers, not `pcpus`; offering more no longer stops `qtop`
- Bugfix: jobs on `OpenPBS` hosts with several vnodes no longer hide each other on the same core
- Bugfix: `OpenPBS` job arrays count each unfinished task for its user, not the array as one job
- CI: a release is signed and published only after the core nightly matrix passes on its own tag
- CI: the SBOM tool's dependencies, and `colorama` for `pytest` on Windows, are pinned by version
- CI: weekly, `qtop` runs against live `Slurm 24.11`, `Torque 6.1.3` and `Flux` and must match their counts
- CI: live scheduler image digests move from the `Makefile` to Dockerfiles that `Dependabot` updates
- CI: pull requests must render a 100k-job cluster within 5% of their base, confirmed by a rerun
- CI: 5 fewer checks per pull request; live schedulers, audits and base comparisons share jobs
- Docs: `profiling.md` shows where a 1008-node frame spends its time, measured with `line_profiler`
- Docs: on Windows, the README runs `qtop` with `uvx`, `pipx run` or `python -m qtop_py`, whatever the `PATH`
- Docs: the guide drops jokes and stale limits; the YAML rules, GPU view and SBOM status are current
- Docs: `security-insights.yml` has a project section; a `Gemara` baseline scan's result is recorded
- Feature: `--record` saves a sample with its UTC time; `qtop_py.audit` reports GPU use and checks `sacct`
- Performance: a 1008-node frame draws 20% faster; job cells are kept, equal colours grouped first
- Performance: 100k small jobs draw 5% faster; jobs of one user and queue share a coloured cell
- Refactor: the `Kubernetes` backend's CPU requests dict no longer reads as the HTTP library to `Bandit`
- Release: update version metadata to `0.9.20261215`

## 0.9.20261214

- CI: the release check installs from PyPI only the wheel its run built, pinned by hash
- CI: `make osps-audit` installs `Darnit` outside the checkout, whose files its binary controls scan
- CI: pull requests list the sample screens they change; a monthly run names the release of each
- CI: each release attaches `qtop-<version>.cast`, an `asciinema` recording of a fixed `Slurm` sample
- Docs: a threat model, and security policies stated where OSPS Baseline audits look for them
- Docs: Copilot custom agents for bug reproduction, new backends and release sprints
- Tests: `make expected-states` records each sample's export as counts and a digest, which tests check
- Tools: `make expected-states` saves each export as `<sha256>.json`, ready to share in `qtop-artifacts`
- Release: update version metadata to `0.9.20261214`

## 0.9.20261213

- Bugfix: an idle `Torque`, `Slurm` or `OAR` cluster, whose job list is empty, no longer logs an error
- Bugfix: on live `Torque`, `qtop` reads `qstat -f`, so user names longer than 15 characters stay whole
- Bugfix: user names longer than 18 characters widen the account column instead of shifting rows
- CI: after publishing, the PyPI release runs the README's job array demo with and without colour
- CI: `pylint`, as Codacy runs it, uses `ruff`'s 180-character line limit
- Refactor: the Windows log opens like the POSIX one, which clears 13 `CodeQL` file-not-closed alerts
- Refactor: per-user job counts come from one Counter and comprehensions, not zero-filled dict loops
- Refactor: config colour rules and remappings are normalized once, when the config loads
- Refactor: each worker node's label, job IDs and users are built once, as a new record per node
- Refactor: 18 loops that build a fresh list, dict, set or total become comprehensions
- Tools: `make test-pbs-samples` checks each capture's job and node counts against its own files
- Tools: `make check-commits` skips commits whose trees, checker and arguments passed before
- Release: update version metadata to `0.9.20261213`

## 0.9.20261212

- Bugfix: `make release-notes` no longer adds `', we have'` to the release title it suggests
- Bugfix: the demos run on Windows without `Git`'s `echo.exe` on `PATH`; the CI smoke test hides it now
- Bugfix: `-b pbs` works on live `Torque`, whose `qstat` has no JSON; checked on `6.1.3`
- Bugfix: an idle `PBS Pro`, whose JSON has no `Jobs`, no longer stops `qtop` with a `KeyError`
- CI: each release is installed from PyPI and runs the demo after publishing
- Docs: four finished pilot and evidence notes that nothing linked to are removed
- Docs: PyPI no longer labels `qtop` Beta; the roadmap sets the status with the 1.0 decision
- Docs: the README, metadata and man page headline only the established schedulers
- Docs: `LSF` is marked experimental, as it is not yet checked against a live cluster
- Docs: what each scheduler needs, known limitations, and a roadmap checked against the source
- Docs: the README states the coverage floors that CI enforces, 95% statements and 93% branches
- Docs: new issues link to the support page and the user guide
- Docs: a shorter description for PyPI and `CITATION.cff`: see your whole cluster in one terminal
- Removed: the wheel leaves out `contrib/`'s sample traces and recordings: 293 KB instead of 923 KB
- Removed: `contrib/gpu_rack_cast.py`; `make demo-gif` records `-b demo_arrays` instead
- Removed: the sdist leaves out images, recordings and unused references: 1.1 MB, not 1.6 MB
- Tests: the suite passes from the sdist; tests that need a full checkout are marked and skip there
- Tests: the quickstart's trace commands run, and the README's command lines parse
- Tests: warnings, unknown markers and unexpected passes fail the suite, as in `pytest` and `httpx`
- Tools: the `EasyBuild` recipe uses the PyPI sdist and passes `EasyBuild`'s contribution checks
- Tools: `make soak` reports the scheduler version (`--live`) and cluster size
- Tools: `make test-pbs-samples` looks in `../pbs-samples` by default; `PBS_SAMPLES_DIR` overrides it
- Release: update version metadata to `0.9.20261212`

## 0.9.20261211

- Bugfix: `-b slurm` counts the last task of stepped arrays, which `squeue -r` drops (`slurm#253`)
- CI: `BASELINE` `20261219-0127`, the first attested pin, clears the pending security advisories
- CI: the wheel is reproducible from its commit; each release rebuilds it and compares the bytes
- Docs: the README's demo GIF is one real, steady watch session of the job array demo
- Feature: worker nodes are labelled by name by default (`-F`); `--numbered-nodes` shows numbers
- Feature: `-b demo_arrays` shows `Slurm`'s `squeue -r` array bug (`slurm#253`) on an NVL72 rack, in 20 s
- Feature: `qtop` runs on native Windows (`python qtop`, console keys, own temp dir); CI smoke test
- Tools: `make agent-check` also runs `ty`, as CI does
- Release: update version metadata to `0.9.20261211`

## 0.9.20261210

- CI: `pytest-xdist 3.9.0` in CI
- CI: both forges pin one `BASELINE` digest; weekly candidates are attested, scanned, adopted by hand
- CI: release builds use only a hash-pinned build set; CI tools run in a job that cannot sign
- CI: release attestations are signed in the reusable `attest.yml`: GitHub's SLSA Build L3 route
- Security: attestation checks deny self-hosted runners and other tags; baseline-pin verifies too
- Tools: `make debug-info` prints the host, OS, tools and CI identity, never a token
- Release: update version metadata to `0.9.20261210`

## 0.9.20261209

- CI: the 3.12 lane and the coverage job cache `pip` downloads; build and release stay uncached
- CI: a newer push to a pull request cancels its older build, coverage and `CodeQL` runs
- CI: the coverage run is GitHub's only Python 3.15 suite; `build-qtop` no longer repeats it
- CI: Python 3.6 jobs run in the weekly-rebuilt `BASELINE` image, no `dnf`: ~25 s faster each
- CI: `workflow-audit` runs the pinned `zizmor` on each pull request, not only in the weekly OSPS audit
- CI: 3.12+ tool pins: `pip 26.3.1`, `ty 1.4.0`, `mypy 2.4.1`, `hypothesis 6.170.41` and their deps
- CI: `Go 1.27.5` for `schema-compat`, in its `go.mod` and in the GitHub and GitLab job images
- CI: `ruff 0.17.7` in CI and `pre-commit`; `github/codeql-action 4.39.6`
- CI: `CUE 0.18.0` for `schema-compat`; the schema spreads `#Data...` as strict embedding now requires
- Docs: README credits the Python 2 and Python 3 ports and what each author contributed
- Release: update version metadata to `0.9.20261209`

## 0.9.20261208

- CI: `schema-compat` uses `Go 1.26.12` and `x/net 0.64.0` (`GO-2026-7051`, `-7052`); `Dependabot` covers it
- CI: `dependency-audit` fails a pull request when a pinned CI tool or `Go` module has an OSV advisory
- Docs: `SECURITY.md` has policies for vulnerable dependencies and for secrets and credentials
- Release: update version metadata to `0.9.20261208`

## 0.9.20261207

- Bugfix: `LSF`, `HTCondor` and `SGE` mark CPU placement estimated: `qtop` lays out their slot counts
- Bugfix: metric HELP names scheduler CPUs, estimated placement and allocation, not cores or use
- Bugfix: the Summary's Free counts each node once, not once per state letter
- Docs: CPU units per backend, Summary Up and Free, capacity vs allocation vs consumption (FOCUS)
- Docs: `CITATION.cff` lets GitHub, Zenodo and research software indexes cite `qtop`
- Feature: `schema/cluster-state.schema.json` is the JSON Schema of `-E` exports, kept in step with `CUE`
- Feature: absolute `XDG_CONFIG_HOME` and `XDG_STATE_HOME` move `qtop`'s user config and log under them
- Feature: `bash` and `zsh` complete `qtop`'s options when the optional `argcomplete` package is installed
- Feature: `contrib/systemd` timer and service write `--metrics-out` for `node_exporter` every minute
- Feature: `NO_COLOR` turns colour off with `-c AUTO` unless `QTOP_COLOR` is set (`no-color.org`)
- Feature: `python -m qtop_py` runs `qtop`; `pip` and `pipx` installs also install the `qtop(1)` man page
- Refactor: `qtop.py` no longer imports `MVU_collect_snapshot`, unused since `0.9.20261205` (`CodeQL`)
- Tools: PyPI classifiers name the tested Python versions, Beta status and `Typing :: Typed`
- Release: update version metadata to `0.9.20261207`

## 0.9.20261206

- Docs: the README's demo GIF shows `qtop` on a simulated GPU rack with LHC pool accounts
- Feature: `-R` replays the whole cluster state: scroll, filter, pause (`c`) and step (`,` `.`); not with `-L`
- Tools: `make replay-demo`, `replay-last`, `replay-masked` and `replay-soak` try out `-R`
- Tools: `gpu_rack_cast.py` `--accounts lhc` records LHC pool accounts with GECOS names; `make demo-gif`
- Tools: fortifications pass a reviewed binary whose SHA-256 is pinned in `tools/repo_sanity.py`
- Release: update version metadata to `0.9.20261206`

## 0.9.20261205

- Bugfix: `--masked-traces` masks all unrecognized text in `LSF` and `OAR` traces; names were left in
- Bugfix: watch-mode notices of `h`, `l`, `0`, `$`, `g`, `G` and similar keys say Scrolling, not Going
- Bugfix: watch mode no longer ignores a Ctrl-C or SIGTERM that lands as a subprocess is cleaned up
- Docs: the guide and man page say that `h` and `l` scroll half a screen, not one
- Docs: CHANGELOG entries up to `0.9.20161130` follow the current style; later prefixes are unified
- Refactor: bring 41 functions and three tests with a `ruff` complexity above 10 down to 10 or less
- Removed: unused helpers, constants and `qtop.py`'s old aliases, such as `collect_snapshot`
- Tools: `ruff` rejects functions with a complexity above 10, down from 15, even with `noqa`
- Release: update version metadata to `0.9.20261205`

## 0.9.20261204

- Bugfix: `-T` no longer hides a bad `-o transpose_wn_matrices`, such as `false` or `no`, which counted true
- Docs: `AGENTS.md` notes YAML booleans and `zsh`; `tests/AGENTS.md` keeps helpers from starting with test
- Docs: older CHANGELOG items named Feature enhancement are now named Feature
- Feature: `-o` rejects keys `qtop` does not read and suggests the closest one
- Tests: `test_qtop.py` and `test_cli.py` are split by topic; `run_cli` moves to `support.py`
- Tests: `support.wait_until` replaces hand-written polling loops and a fixed 0.4 s sleep
- Tools: `make codeql` falls back to `gh codeql` and says how to install it
- Tools: `make check-commits` runs the pinned `ruff` and `pytest`, whatever `python3` has installed
- Tools: `make mutation-sample` lists mutants of a random core sample that no test catches
- Release: update version metadata to `0.9.20261204`

## 0.9.20261203

- Docs: `changelog-style.md` sets the closed list of commit and CHANGELOG prefixes, Release included
- Docs: `AGENTS.md`, `CONTRIBUTING.md` and `changelog-style.md` state rules as RFC 2119 MUST/SHOULD/MAY
- Docs: `AGENTS.md` lists invariants and their checks; `plugins/` and `tests/` get their own `AGENTS.md`
- Docs: `slurm.py`, `mvu_query.py` and `mvu_view.py` open with a map of their contents
- Docs: `changelog-style.md` sets when to split commits, release-sprint names and PR Summary bullets
- Feature: `--min-poll-interval` and `poll_min_interval` set the least seconds between scheduler queries
- Feature: `/etc/qtop.conf` can enforce `poll_min_interval`; redraws, keys and retries reuse results
- Tests: `test_agents_md.py` fails when an `AGENTS.md` names a missing path, `make` target or backend
- Tests: a Python 3.6 AST guard flags `:=`, PEP 585/604 annotations and 3.7+ imports and keywords
- Tests: `pytest` stops at once, naming the fix, when `ruff`, `PyYAML` or `packaging` is not installed
- Tests: the polling policy is checked against real `squeue` and `sinfo` processes found on `PATH`
- Tools: fortifications reject commit subjects without a listed prefix and name the right one
- Tools: `make agent-check` runs lint, format, type checks and tests with the pinned tools on any OS
- Tools: `make test-changed` runs the tests covering changed files; `make codeql` runs `CodeQL` locally
- Tools: non-ASCII and core-boundary failures say what to write instead
- Tools: `make check-commits` checks each branch commit on its own: `ruff`, format and its tests
- Release: `release_notes.py` (`make release-notes`) prints the GitHub release notes from the CHANGELOG
- Release: `release_notes.py` `--pr-summary` prints the CHANGELOG items as PR Summary bullets
- Release: update version metadata to `0.9.20261203`

## 0.9.20261202

- Bugfix: names are read only with `-G`, from the `getent_passwd.txt` cache or else once per user
- Bugfix: node remapping is logged at info level, no longer as a warning on every run
- CI: `CodeQL 4.39.5` (bundle `2.27.6`)
- Docs: `hardware-map-examples.md` gives a hardware map line for each of a range of architectures
- Docs: `hardware-map-examples-systems.md`, map lines for 100 large systems, AI-made, unvalidated
- Feature: `f` and `H` take one-line queries (`state:d !node:login`), shown in a status line; `Esc` clears
- Feature: `s` takes a sort query; `<` `>` change the main sort key, `I` reverses, `u` highlights a user ID
- Feature: `--filter`, `--highlight` and `--sort` start `qtop` with the same queries as `f`, `H` and `s`
- Feature: `Slurm` `topology/block` notes say link domains, like the hardware map's `link=@<group>`
- Tools: `repo_sanity.py` also checks untracked files, so a new file fails locally as it would in CI
- Release: update version metadata to `0.9.20261202`

## 0.9.20261201

- CI: `Ruff 0.17.6` (CI, `pre-commit`), `PyYAML 6.0.4`, `packaging 26.4`, `CodeQL 4.39.4`, `Scorecard 2.6.0`
- Feature: `kubernetes_cpu_accounting` shares cores among small pods; `kubernetes_ignore_pods` by regex
- Feature: `flux`, `htcondor` and `kubernetes` are marked experimental, also in `--list-backends`
- Feature: `experimental_hardware_map`: hostlist or regex lines group nodes, list devices; a note each
- Feature: the Summary line and the Totals row take the colour of the word Summary, not the default
- Feature: `--state-bg` is now `--node-state-bg`, and the bare flag means health, not availability
- Feature: `dcgm-job-map` reads `DCGM_JOB_MAP_LOCK_TRIES`; the stale-lock test now takes 0.5 s, not 11 s
- Feature: the hardware map names GPU links `link=`, not `nvlink=`, for NVLink, Infinity Fabric, Xe Link
- Feature: hardware map `core=`, `card=`, `nic=`, `x-<name>=`, `<set>.core=`, `/N` runs and `link=@rack` domains
- Release: update version metadata to `0.9.20261201`

## 0.9.20261130

- Bugfix: -T matrix lines no longer end in a stray ANSI reset after the uncoloured =Cpu0 label
- CI: nightly workflows run make nightly-soak, 10 min on a Slurm fixture with a 1,500-file budget
- Docs: docs/mcp.md answers MCP setup, SSH, privacy and troubleshooting questions with examples
- Feature: contrib/slurm/dcgm-job-map, a Slurm prolog/epilog that writes dcgm-exporter hpc_job files
- Feature: -b kubernetes reads kubectl nodes, pods and Kueue workloads; GPUs, MIG and TPUs
- Feature: python -m qtop_py.mcp is a read-only MCP server over stdio; tool input never reaches argv
- Feature: --metrics-out writes Prometheus textfile metrics, labelled as dcgm-exporter; no port
- Feature: --state-bg [availability|health] colours each node state background by its tier
- Tests: test_cli.py imports json once, closing CodeQL py/repeated-import alerts #108-#122
- Release: update version metadata to 0.9.20261130

## 0.9.20261129

- Bugfix: live scheduler output qtop cannot parse ends in one qtop: error line, not a traceback
- Bugfix: -b slurm names heterogeneous squeue rows H+O from scontrol, so none counts twice
- Bugfix: -b slurm_json reads Slurm 26.11 whole-core SMT allocations (job_resources.cpus < cores)
- Bugfix: -b slurm_json reads an array cancelled before any task split off, as its plain job ID
- Bugfix: Slurm partitions keep one order across refreshes and backends; sinfo -N's order varies
- Bugfix: a running Slurm job may take a suspended job's CPUs, as Slurm lends them; not an overlap
- Bugfix: a Slurm node not responding is state ?, never counted Up, in both Slurm backends
- Bugfix: Slurm node flags show one mark per flag in both backends; * shows ?, - (planned) p
- Bugfix: maintenance, rebooting and powered-off Slurm nodes get one state in both Slurm backends
- Bugfix: idle Slurm nodes sinfo names by a flag (MAINT, BOOT, PLND, CLOUD) read as JSON does
- Bugfix: qtop_py.testing's contract checks raise AssertionError, so they still run under python -O
- Bugfix: a watch -L stopped mid-write no longer renames a truncated support archive into place
- Bugfix: end-of-frame notes are headed qtop notes:, not Scheduler messages: (not from Slurm)
- Bugfix: qtopconf.yaml queue_color_mappings colour queues (whole-name regexes); they were ignored
- CI: the release SBOM tool installs wheels only; a dependency uploaded mid-release can't break it
- CI: ruff S101 rejects assert in qtop_py/, where python -O strips it (pyscg-0037)
- Docs: documentation.md notes Slurm's squeue -r array bug, which -b slurm inherits (slurm#253)
- Docs: qtop_py/contrib/slurm-pr253-squeue-array-step.cast records it and the fix, in asciinema
- Docs: documentation.md and qtopconf.yaml give a colour-blind summary_colours (magenta Q)
- Docs: the PySCG report rates 0.9.20261129: 0037 green again (43 green, 5 amber); dates Bandit
- Feature: Slurm 26.11's degraded flag (sinfo ?) shows g; an INFO line explains the marks on screen
- Feature: common queues (urgent, interactive, debug, gpu*, batch*, transfer) get built-in colours
- Refactor: ? means "qtop cannot vouch for this node" in every backend and no longer counts as Up
- Tests: real Slurm 26.11.0 text and JSON samples: arrays, het, GPU, held and suspended jobs
- Tests: test_testing.py runs check_backend under python -O and expects it to fail a broken backend
- Tests: Slurm samples rack_draining and rack_node_fail; the tool regenerates both byte for byte
- Tools: gen_rack_trace.py simulates rack-scale GPU systems as Slurm traces, same args, same files
- Tools: gen_rack_trace.py --partitions tiered: common queue names, preemption, CPU-only jobs
- Tools: qtop_py/contrib/gpu_rack_cast.py records qtop replaying a gen_rack_trace.py day, asciinema
- Release: update version metadata to 0.9.20261129

## 0.9.20261128

- Bugfix: concurrent -L captures of one archive name write separate .part files, not one torn one
- Bugfix: -R plays frames in time order and shows one qtop instance when several shared savepath
- Bugfix: a NameError while sorting nodes is raised, not reported as bad sorting input
- Bugfix: the EasyBuild recipe's sanity check imports qtop_py, the real package, not qtop
- Bugfix: the non-watch hint suggests qtop -s ... -w, not a qtop.py path that may not exist
- CI: a state-compat job checks states load across releases; a skip note in the PR bypasses it
- CI: make lint also runs ruff's preview B909: no loop mutates what it iterates (PySCG 0031)
- Refactor: registry.py's import of qtop_py/plugins modules says why it is no Codacy finding
- Docs: SUPPORT.md welcomes questions in friendlier words and names every backend
- Docs: documentation.md says how -R treats several instances and why trace names keep %(pid)s
- Docs: architecture.md lists the qtop.py bindings removed and where to import them from
- Docs: AGENTS.md 2.6 and rule 6 say CI now runs the state-compat check and honours a skip note
- Docs: secure-coding-pyscg.md traffic-lights v0.9.20261127 on all 50 PySCG rules: 43 green, 5 amber
- Docs: skills/qtop-cluster-status absorbs the state-compat skill and names every backend
- Feature: a live trace name without %(pid)s warns once: instances sharing savepath would clash
- Refactor: ruff's complexity limit drops from 19 to 15; 14 functions split into named helpers
- Refactor: qtop.py drops 21 helper bindings only qtop's tests used; import them from their modules
- Tests: both CI providers run make state-compat-ci, and its skip note is honoured
- Tests: state-compat's table test checks the 0.9.20261127 row, not whichever version is current
- Release: update version metadata to 0.9.20261128

## 0.9.20261127

- CI: scorecard.yml defaults to contents: read like the other workflows, not read-all (Sonar S8234)
- Docs: sonar-review.md records the e880da9 scan: scorecard permissions fixed, 12 findings as before
- Docs: documentation.md describes -b flux and the backend guide's steps; ROADMAP tracks Flux
- Docs: README, qtop.1, the EasyBuild recipe, keywords and docstrings name every backend, Flux too
- Docs: older qtop cannot load states from this release (gpu_*, scheduler); cluster-state-model.md
- Docs: qtop.1 lists every backend under -b again; a test keeps it equal to the registered ones
- Docs: cluster-state-model.md sets state compatibility rules; AGENTS.md and a skill apply them
- Feature: Flux backend (-b flux) reads flux jobs/resource/queue output; traces from flux-core 0.91
- Feature: qtop --list-backends prints each backend's commands, as a qtopconf.yaml layer to copy
- Feature: Flux GPUs show in the node matrix and accelerator_map; a sample has GPUs and shared nodes
- Feature: qtop_py.testing lets a backend in another package check qtop's contract on its traces
- Feature: --load-sample opens a newer qtop's snapshot, ignoring with a warning what it lacks
- Feature: --load-sample --best-effort shows the readable part of a snapshot that does not load
- Refactor: each sample directory holds its sample-gate.json case; no central table to edit
- Refactor: -b auto tries backends in qtopconf.yaml's detection_order; plugins carry no priority
- Refactor: qtopconf.yaml keeps no copy of backend commands; of the docs, only qtop.1 lists backends
- Refactor: backends type their own fields; the base class stores each one's diagnostics
- Refactor: node fields gpu_* and cpu_allocation_source are neutral; slurm_gpu_*/slurm still load
- Refactor: the CUE schema accepts flux_diagnostics beside the Slurm and OAR counters
- Tests: tests/plugins/test_flux.py, the plugin contract and the sample gate cover the Flux backend
- Tools: make state-compat checks states load between this checkout and the last release, both ways
- Release: update version metadata to 0.9.20261127

## 0.9.20261126

- Bugfix: bad scheduler command entries name their key; backend bugs no longer pass as config errors
- Bugfix: htcondor rejects CPU counts over 65536 instead of hanging; oar names a bad resource ID
- Bugfix: node cores outside 0..np-1 are rejected as bad input, not a display crash (PBS fuzzing)
- Removed: fileutils.safe_exit_with_file_close, which nothing called but its own test
- Docs: documentation.md and qtop.1 cover Slurm 26.11 serializer/xjson and --strict for slurm_json
- Feature: --strict replaces --demanding (kept as an alias) and also stops on non-strict Slurm JSON
- Feature: backends raise SchedulerInputError; other ValueErrors are reported as possible qtop bugs
- Feature: slurm_json reads xjson complex/json6 tokens (NaN, -NaN, \xNN), warning once per run
- Refactor: CLI options stay as parsed; REMAP is Cluster.remap, -A -L masks GECOS/groups on read
- Refactor: modules log via getLogger(__name__); ruff LOG015 now forbids logging.info() & co.
- Refactor: slurm_json keeps per-version allocation layouts in a table, not v0.0.40 conditionals
- Refactor: core_warnings.first_time() replaces the per-module warned-once sets; tests reset it
- Tests: slurm_json covers xjson-shaped responses, lenient vs --strict tokens and a CLI failure row
- Release: update version metadata to 0.9.20261126

## 0.9.20261125

- Bugfix: -E/web JSON exports land via a hidden .part rename; SIGINT never leaves an empty snapshot
- CI: nightly lanes retry failed gates twice after 60s of dots (ci/scripts/retry.sh); PR lanes don't
- Docs: README calls qtop an observability layer for HPC & AI clusters
- Docs: local-testing.md counts refreshed for 0.9.20261125: 2,639 pytest cases, 22 scheduler samples
- Refactor: Snapshot.save encodes with one json.dumps(); 1 MB PBS exports encode 6x faster
- Tests: CHANGELOG headings must be unique and newest first; latest items sorted by type
- Tests: viewport scrolls, CLI errors and foreign-owner checks are case tables; a duplicate is gone
- Tests: tests/support.py shares sample backends, nodes_by_name and tar writers across modules
- Tests: the in-process runtime fixture moves to conftest; conformance and 4 CLI tests use it
- Tools: prepare_release.py --write prints the annotated v-tag command for the merge commit
- Tools: make release-audit reports CHANGELOG/tag/version drift from local tags (non-blocking)
- Release: update version metadata to 0.9.20261125

## 0.9.20261124

- Bugfix: tools/prepare_release.py writes no ## Unreleased heading, as the changelog keeps none
- Bugfix: a MIG slice in use no longer turns the idle whole GPUs of its node into a gray ?
- CI: branch coverage floor rises from 91% to 93% (COVERAGE_BRANCH_MIN); 3.15.2 measures 93.04%
- CI: nox and zizmor are pinned where they start: uvx nox@2026.10.20 (needs_version), zizmor@1.32.0
- CI: the coverage job runs Python 3.15.2, like build.yml's newest lane (was 3.14.8)
- CI: nox runs Python 3.12.3, as CI's modern-python lanes do; QTOP_NOX_PYTHON overrides it
- Docs: local-testing.md says which GitHub/GitLab jobs run the suite, and on which Python
- Feature: Slurm notes count the GPUs/TPUs/NPUs in use shown ?, and say why their jobs are unknown
- Feature: MIG slices get matrix cells after the whole GPUs: the user of their job, or a gray %
- Feature: GPUs held by unseen jobs warn to run qtop --all, unless slurm_diagnostics says it ran
- Feature: accelerator_map lists the MIG slices a Slurm job holds, as mig4-5=103
- Feature: running GPU jobs missing from squeue are listed from scontrol details, with a note
- Feature: unreadable sinfo Gres/GresUsed: a WARNING names a node, its value and what to check
- Tests: CHANGELOG top heading, manpage date and EasyBuild recipe must agree with __version__
- Release: update version metadata to 0.9.20261124

## 0.9.20261123

- Bugfix: core_api.collect_state() reads SOURCEDIR traces in place, not from the workdir
- Docs: "Using qtop as a library" documents core_api, with qtop's collector as the reference caller
- Docs: visualisation-topics.md gathers the [VIS] ideas of #10, #11, #12, #34 and asks for use cases
- Feature: (experimental) Slurm NVLink domains (topology/block): free nodes, idle GPUs, jobs across
- Feature: Slurm tpu: and npu: GRES are kept beside gpu:, for any device count (kind field)
- Feature: GPUs/TPUs/NPUs are node-matrix cells with user IDs, before the cores (gpu_map, =Gpu0)
- Feature: accelerator_map: before/after adds job-ID lines per node to the matrix; off by default
- Feature: matrix_accelerators: gpu, tpu, npu, all or none picks the device kinds qtop displays
- Feature: with -T, dashed rules above and below the GPU/TPU/NPU lines set them apart, like the |s
- Feature: matrix CPU lines read =Cpu0.. and the Summary counts cpus: logical CPUs, not cores
- Feature: qtop -b demo72 simulates a GB200 NVL72 rack (18 trays x 4 GPUs) to try the GPU view
- Feature: core_api.collect() returns the state, backend object and traces; collection steps public
- Feature: experimental_nvlink_blocks: true shows Slurm topology block notes; -A masks block names
- Feature: optional Slurm topology_file trace (scontrol show topology); nodes keep slurm_block
- Refactor: optional traces may log their own warning; extension specs may mask node names
- Refactor: qtop's collector collects through core_api only; tests/test_core_api.py enforces it
- Release: update version metadata to 0.9.20261123

## 0.9.20261122

- Bugfix: SonarCloud findings on 1e01dac: SGE no-op self-assignments, uneven scheduler error lines
- Bugfix: -R mmddTHHMM parses with the current year, so 29 February works (and Python 3.15 agrees)
- Bugfix: Codacy: a YAML-parser expression statement; reasons recorded for the findings that stay
- Bugfix: a qtopconf.yaml layer setting one scheduler command no longer drops all the others
- Bugfix: watch mode no longer goes blank when 2 hides the node matrix while scrolled down
- CI: slow sdist/wheel install tests move to make test-packaging, run by the build jobs and nightly
- CI: nightly splits into a blocking 8-lane core run and a 26-lane wide run that may be flaky
- CI: PRs run the core debian:bookworm lane (root, distro Python), as nightly failures came from it
- CI: scheduled nightly runs test develop, not main, so a regression shows up the day after merge
- CI: nightly core runs python:3.12-bookworm and python:3.15-bookworm; 3.11 and 3.14 move to wide
- CI: uvx nox runs the local Make gates; tools/local_tests.py and test-local.ps1 are gone
- CI: the sample gate runs every registered backend by default (SAMPLE_GATE_SCHEDULERS=all)
- Docs: Slurm JSON v0.0.46 is checked against Slurm 26.11.0, not 26.11.0rc1; hres node field ignored
- Docs: the README calls the terminal interface fast, not extremely fast
- Docs: qtop.1 gets an OPTIONS entry for --slurm-summary; a test now requires one for every option
- Feature: the wheel ships py.typed (PEP 561), so type checkers read qtop's annotations
- Feature: plugins are self-standing: commands, states and registration live in the plugin module
- Feature: core_api.collect_state() collects a validated state with no CLI or config file
- Refactor: one core_process helper starts commands and checks timeouts; dead comments gone
- Refactor: --strict-parents is passed to fileutils, not set globally; no $HOME read at import
- Refactor: core modules log via getLogger(__name__), so a host app's logging is left alone
- Refactor: extension specs live with their plugins; metadata collects them from the registry
- Refactor: Slurm's --all, --slurm-summary and --slurm-json-squeue are declared by the plugin
- Refactor: SGE and OAR settings belong to their plugins; the no-op faster_xml_parsing is gone
- Refactor: plugins declare their commands' environment; Slurm's SLURM_BITSTR_LEN=0 moved there
- Refactor: complexity cap 20 -> 19: Slurm GPU details, Slurm notes and the / and : prompts split
- Tests: the concurrent-commands test checks overlap with a rendezvous, not a 1.5 s limit
- Tests: input_parsing, user_details and snapshot reach 100% coverage (regex, groups, legacy rows)
- Release: update version metadata to 0.9.20261122

## 0.9.20261121

- Bugfix: a root-owned symlinked /home (autofs/NFS) no longer fails with Not a directory (#615)
- Bugfix: a timed-out or cancelled command's forked child no longer escapes the kill (macOS)
- Bugfix: CodeQL unused RawQueue imports in the PBS, SGE and Slurm backends
- Bugfix: plain -A masks names like -w -A and -L -A (u_anon_user_0), not per backend (b_anon_user_0)
- CI: ruff self-assignment rules and tests/test_codeql_patterns.py catch CodeQL findings locally
- Feature: unusable savepath or log warns and falls back to /dev/shm; --strict-parents stops
- Refactor: scheduler core no longer imports app modules; a boundary test keeps it library-ready
- Refactor: top-level core modules are now qtop_py/core_*.py, e.g. core_serialiser; old paths gone
- Refactor: the command runner takes env, timeout and config name from its caller; boundary clean
- Refactor: backends import the shared interface from qtop_py/core_api.py; a test pins its surface
- Refactor: backends no longer read -A or -L; their options carry collection settings only
- Tests: nightly root lanes pass; straggler and #615 symlink tests no longer assume a non-root user
- Release: ab79cda SBOM fix; v0.9.20261119/20 retagged onto it, both on PyPI with attestations
- Release: update version metadata to 0.9.20261121

## 0.9.20261120

- Bugfix: the attested release SBOM keeps its CycloneDX serialNumber (v0.9.20261119/20 tags)
- Bugfix: Slurm array ranges are no longer cut (SLURM_BITSTR_LEN=0); a cut one skips its row (#606)
- CI: PR builds run make sbom and sbom-ci; releases verify attestations and attach SBOMs
- CI: Codacy scope and justified nosec markers; schema-compat targets Go 1.26.11
- CI: weekly report-only OSPS Baseline audit with pinned Darnit (make osps-audit)
- Docs: offline attestation check (make verify-attestations-offline); releases keep evidence
- Feature: HTCondor backend (-b htcondor) reading condor_status/condor_q JSON; synthetic traces
- Feature: LSF backend (-b lsf) reading bhosts, bqueues and bjobs; tested on synthetic traces
- Release: update version metadata to 0.9.20261120

## 0.9.20261119

- Bugfix: section 4 Totals counts distinct occupied nodes, not the sum of per-user node counts
- Bugfix: trace archives must be regular files; traces land via a private workspace descriptor
- Bugfix: --masked-traces and --raw-companion require -e, as their help text says
- Bugfix: -L archives are written as .part and renamed on close, so a SIGTERM leaves none empty
- Bugfix: sort-configuration errors reach the log as plain text, not escaped colour codes
- CI: the baseline image runs as unprivileged uid 1001, not root
- CI: coverage-qtop runs on Python 3.14 with the sysmon core, about 2.5x faster than ctrace
- CI: releases attest dist/* build provenance and a CycloneDX SBOM (make sbom)
- Docs: add @sfranky as maintainer and code owner (MAINTAINERS.md, CODEOWNERS)
- Docs: an "Experimental features" table lists each feature, how to enable it and its checks
- Feature: live frames validate the cluster state once, not twice (--demanding keeps both)
- Feature: Slurm squeue parsing is about 2x faster on large traces (per-trace caches, fast paths)
- Feature: --demanding turns on -S, --strict-parents and a second state validation together
- Feature: scheduler commands run concurrently, so a frame waits for the slowest, not their sum
- Feature: scheduler_command_timeout defaults to 180 seconds (was 120)
- Feature: writable parents of savepath and the log no longer stop qtop unless --strict-parents
- Refactor: per-backend extension specs; a conformance test checks every registered backend
- Refactor: snapshots complete when built; the view reads no clock or environment
- Refactor: lazy logging arguments (ruff G rules) and "Final" on module constants
- Removed: the deprecated qtop.py adapters (colorize, control_qtop, wrapper classes)
- Release: update version metadata to 0.9.20261119

## 0.9.20261118

- Bugfix: highlight (H) ignores unknown user IDs and bad patterns instead of crashing (#603)
- Bugfix: -R/--replay takes its start time and optional duration again (broken since 2023)
- Bugfix: vertical_separator_every_X_columns no longer crashes the worker-node matrix
- CI: restore coverage.yml as the only GitHub coverage run, so its badge shows the coverage gate
- CI: publishing stops unless the release tag is v<package version> (temporary until 1.0)
- Docs: README badges follow main; the outdated PyPI release note is gone
- Docs: sonar-review.md records the 2026-11-20 review; kept findings get a comment at their line
- Docs: skills/qtop-cluster-status/SKILL.md guides AI agents through snapshots, JSON and replay
- Feature: named node labels change colour per name group, at most 5 nodes at a time (#197)
- Feature: stack_jobs_per_node (S in watch mode) stacks each node's jobs from core 0 (#182)
- Feature: Q in watch mode gains a hidden layout that drops the Queueing line
- Refactor: Sonar cleanups without behaviour change (web page head, bash [[ ]], regexes)
- Tests: package and repo-sanity tests run on macOS
- Tests: items in the latest CHANGELOG section stay within 100 characters
- Tools: prepare_release stages the EasyBuild recipe rename with git mv
- Tools: repo-sanity rejects a --base-ref that git would read as an option (Sonar)
- Release: update version metadata to 0.9.20261118

## 0.9.20261117

- Bugfix: keep collection and extraction workspaces in configured savepath
- CI: remove unused private aliases and expose the collector type reference
- CI: make compatibility exports explicit to resolve unused-import warnings
- CI: make raw-mode exception propagation explicit for CodeQL
- CI: update Go schema dependencies and use Go 1.26 in both CI lanes
- Docs: clarify local-user disclosure risks of the loopback web view
- Feature: support Slurm JSON v0.0.46 with version-specific v44-46 fixtures
- Refactor: separate collection and frame I/O from CLI orchestration
- Refactor: move watch effects and menus into the UI layer
- Refactor: separate terminal handling and account enrichment from qtop
- Release: update version metadata to 0.9.20261117

## 0.9.20261116

- Bugfix: unify Slurm queued and Other counts across summary and accounts
- Bugfix: match queue names to their matrix colors
- Bugfix: paginate wrapped terminal rows without losing the top of the frame
- Bugfix: increase scheduler command timeout defaults to 120 seconds
- CI: make scheduler input closure explicit for CodeQL
- CI: avoid ambiguous exception nesting in the raw-mode regression test
- CI: check numbered section titles in sample gates
- CI: cover Slurm JSON samples, installations and parser fuzzing
- CI: increase Atheris verification timeouts to 120 seconds
- Docs: add a feature-request form asking about co-development availability
- Feature: show startup progress when scheduler sources open and close
- Feature: simplify the Keys legend by omitting the m shortcut
- Feature: add reverse palette rotation with P and 14 optional palettes
- Feature: prefer legacy Slurm during autodetection
- Feature: default to clipped queue summaries
- Feature: number the four display section titles
- Feature: simplify keys and align the watch legend
- Feature: match running and total counts to Summary backgrounds
- Feature: match queued counts to the Summary background
- Feature: add clipped queue summaries and Q layout rotation
- Feature: add reliable watch keys and vi navigation
- Feature: render account totals as an independent fourth section
- Feature: add Slurm summary collection on each display cycle
- Feature: add Slurm JSON collection with independent refresh and stale snapshots
- Refactor: centralize the configurable scheduler timeout default
- Release: update version metadata to 0.9.20261116

## 0.9.20261115

- Bugfix: reject PBS allocations with unrecognized prefixes
- Bugfix: harden scheduler trace paths and simplify reported code patterns
- CI: consolidate verification entry points and PR gates
- CI: enforce Ruff builtin naming, context management and exception checks
- CI: enforce stable Ruff correctness and security checks through Bugbear
- CI: harden report writes and simplify account-row parsing
- CI: exclude live test outputs from packaging snapshots
- Docs: refresh extension guidance and reconcile implementation checklists
- Release: update version metadata to 0.9.20261115

## 0.9.20261114

- CI: close terminal probe descriptors when setup fails
- CI: upgrade Arch containers fully before installing nightly dependencies
- CI: allow terminal probes without readable Git revision metadata
- CI: bump Ruff to 0.17.5 in CI and pre-commit
- CI: allow release installation validation without Git metadata
- CI: consolidate queue policy tests into named contract case tables
- CI: cover release failures and resolve tool type checks
- CI: enforce nightly matrix parity between providers
- CI: share versioned schema fixtures across Python and CUE
- CI: emit verified release artifact evidence
- CI: make validation defaults single-owned
- CI: isolate packaging builds per worker
- Bugfix: type and validate scheduler collection settings
- Bugfix: schedule legacy adapter retirement for 1.0
- Bugfix: extract pure runtime input parsing
- Bugfix: centralize YAML container transitions
- Release: prepare releases from finalized changelogs without Unreleased
- Release: add a dry-run release preparation command
- Release: update version metadata to 0.9.20261114

## 0.9.20261113

- CI: raise coverage floors to 95% statements and 91% branches
- CI: add a fast parser, model and UI test target
- CI: use branch-capable coverage and trust container checkout paths
- CI: adopt compatible tool updates from #591
- CI: make Linux and WSL test runs reproducible with retained reports
- CI: run extended property checks in both nightly pipelines
- CI: expand dependency-free legacy runtime contracts
- CI: broaden document fuzzing and versioned state properties
- CI: enforce independent branch and statement coverage floors
- CI: gate schema compatibility on both CI providers
- CI: normalize Go source line endings for CI
- Bugfix: acknowledge PTY keyboard input before testing resize
- Bugfix: reject scalar and nested-list conflicts in YAML input
- Bugfix: cover real terminal lifecycle and add bounded soak evidence
- Bugfix: synchronize scheduler timeout tests and verify child termination
- Feature: experimental schema 3 beta1 workload `parent_qid`, with cycle validation and consistent anonymization
- Release: update version metadata to 0.9.20261113

## 0.9.20261112

- Feature: cluster state schema 2, an optional observation envelope (backend, cluster ID) with namespaced job/node/queue qids and job kinds; schema 1 states and archives replay unchanged. Unknown top-level keys are rejected by name, per schema version, ready for the relations of issue #593.
- Performance: matrix highlight rules and the user-ID map are built once per frame, not per cell; Slurm parses each CPU_IDs list once per collection.
- CI: BASELINE proof of concept, run by hand: builds an AlmaLinux 8 + Python 3.6 image on GHCR and runs the 3.6 checks in it.
- Performance: cluster-state validation checks core maps and job-ID lists by exact type first, full isinstance() checks otherwise; about 33% faster on 2000 nodes.
- Performance: the core matrix fills core lines by position, without building a key per core; about 45% faster on 2000 nodes.
- Performance: snapshots make the raw and display-safe copies in one traversal; about 2x faster on a 2000-node trace.
- Performance: Slurm builds each node's core map with dict(enumerate()), about 2x faster for that step.
- Performance: watch mode re-parses qtopconf/palettes YAML layers only when a file changes; each frame gets its own copy.
- CI: AlmaLinux jobs use repo.almalinux.org directly, skip Extras and drop sources slower than 50 kB/s.
- Tools: make authors counts code lines per author with %, merging names sharing an email.
- Bugfix: a watch-mode terminal resize redraws instead of cycling the core lines (r).
- Bugfix: watch mode survives a terminal refusing cbreak, drops unread keys on exit; menus work without a terminal.
- Bugfix: watch mode restores the terminal on SIGTERM/SIGHUP and re-applies key input after fg (SIGCONT).
- Feature: watch mode redraws at once on a terminal resize (SIGWINCH), as watch(1) does.
- Performance: Slurm expands each job node list once per frame; malformed lists log once.
- Performance: matrix cores resolve their job once per frame, in one pass, not twice.
- Bugfix: SGE node queue letters keep their XML order instead of varying per run.
- Refactor: drop WNOccupancy._valid_corejobs, unused since the single core pass.
- CI: Dependabot bumps checkout 7.0.1, setup-python 7.1.0, CodeQL 4.39.2 and 5 more actions (#590).
- CI: build and the Python 3.6 install check no longer wait for the test jobs.
- CI: coverage runs on sys.monitoring (COVERAGE_CORE=sysmon), about 30% faster.
- CI: tests run on all CPUs with pytest-xdist where installed; test_web.py stays serial.
- CI: AlmaLinux jobs skip git and use one lean dnf transaction; GitHub ones time out after 10 minutes.
- Release: update version metadata to 0.9.20261112

## 0.9.20261111

- Tests: the viewport property test bounds scrolling by the one-row-shorter page of #121.
- Tests: the #121 paging test reads pages with Path.read_text(), without bare open() in an assert (CodeQL).
- Feature: in watch mode keys 1, 2, 3 show/hide sections 1-3 and 4 the accounts totals row, like -1 to -4.
- Feature: the demo watch keys line shows its keys in light blue (underlined with -c OFF) and lists 1,2,3,4.
- Feature: watch-mode key p cycles colour palettes from palettes.yaml: default, solarized-dark, gruvbox, okabe-ito, monochrome.
- Feature: anonymization (-A) is no longer experimental and works without -e (#548).
- Feature: the accounts totals row is on by default; -4 (--noaccounttotals) now hides it.
- Feature: the Summary shows Total=R+Q+Other on blue, green, orange (red without 256 colours) and yellow; -c OFF terminals get reverse video.
- Feature: `summary_colours` in qtopconf.yaml picks the Summary count colours.
- Feature: the accounts totals row paints its counts in the Summary colours, for side-by-side comparison.
- Feature: the expanded queue view (Q) aligns one queue per line as Total=R+Q+Other, in the Summary colours.
- Feature: the accounts table and its totals row add an O (Other) column by default, as the Summary does.
- Feature: a green-monitor palette, monochrome in phosphor-green tones; the first p press selects it.
- Feature: Slurm jobs on missing nodes or with invalid node lists suggest trying --all.
- Feature: the Slurm incomplete-snapshot warning gives a next step for each case: missing nodes, invalid node lists, rejected rows.
- CI: Python 3.6 installs the wheel built on 3.12 with its bundled pip; the vulnerable legacy build pins are gone.
- CI: wheel 0.46.2 (CVE-2026-24049 in 0.45.1).
- CI: drop the Python 3.9 (EOL) pytest lane and its unpatchable pins; RHEL 9-family 3.9 lanes run compat-py36.
- CI: Dependabot proposes monthly, grouped updates of GitHub Actions and CI pins; SUPPORT.md says where to get help.
- Docs: where to record accepted advisories (osv-scanner.toml) for Scorecard's Vulnerabilities check.
- Docs: why the PBS Summary (qstat -q) can differ from the accounts totals row (qstat) by a few jobs.
- Docs: PBS qstat -q's Que counts W and H jobs; an empty qstat -q falls back to the job list.
- Bugfix: the watch keys line shows for every scheduler, not only the demo, and stays when section 1 is hidden.
- Bugfix: watch-mode paging no longer skips a line between pages (#121).
- Bugfix: demo lists its queued jobs and counts only running ones as R, so its Summary and accounts totals agree.
- Bugfix: matrix columns follow node numbers, -m keeps early empty nodes as documented, and -T masks them too.
- Bugfix: SGE Summary R and Q classify jobs by their state, as the accounts table does; held jobs count as Other.
- Bugfix: the Summary no longer counts PBS W/H jobs twice (qstat -q queues them) and counts the job list when qstat -q is empty.
- Removed: the unused navigate_viewport, yaml_parser.load_all and assign_color_to_each_qname.
- Tools: make test-slurm-samples uses the sample gate, which also refuses unsafe artifact directories; validate_slurm_samples.py removed.
- Tests: drop a duplicate import re in test_mvu.py (CodeQL).
- Release: update version metadata to 0.9.20261111

## 0.9.20261110

- Bugfix: unconfigured PBS/OAR/SGE/Slurm traces fail as OSError, not TypeError.
- Bugfix: an unsupported worker node name raises a clear ValueError.
- Bugfix: with -c ON, the watch-mode menu numbers are coloured again.
- Feature: demo watch mode lists its keys, q quit first, in a yellow line (bold with -c OFF) above the job summary.
- Feature: `Summary  :` lines up with `Queueing :`; tests, sample gates and validate_trace_export follow.
- Bugfix: watch mode lists queues one per line when the summary is wider than the terminal, so section 1 stays visible.
- Deprecated: qtop.py's global-based legacy adapters now warn; see docs/architecture.md.
- Tests: revive a disabled YAML dash-key case; drop an obsolete user_sort lambda case.
- Refactor: drop commented-out code; split two overlong state regexes.
- Refactor: split the demo simulator's setup & Markov steps into methods (complexity 30 -> 7), renamed as LittleClusterSimulator
- Refactor: split repo_sanity's file scan into read, classify and scan steps (complexity 21 -> 11).
- Refactor: `main()` sets no module globals; run state is local and passed explicitly (a test guards it).
- Refactor: split `main()` into option, path, config, replay, web and frame helpers (complexity 27 -> 12).
- Refactor: validate_trace_export and the key-handling tests use the model API.
- Refactor: the fuzz and trace-export tools run as `python -m tools.X`; no sys.path hacks or E402 noqa.
- CI: CodeQL unused-import and wrapper-lambda warnings fixed (RawQueue, lxml, tarfile, Web).
- CI: ty allows the optional atheris import; the Atheris test has no E402.
- CI: Scorecard action v2.5.0; v2.4.3 pulls from the retired gcr.io and would fail.
- CI: ruff enforces pydocstyle (`D`, Google convention); every public module, class and function has a one-line docstring.
- CI: ruff caps cyclomatic complexity (C901) at today's maximum, now 20, to be lowered.
- CI: ruff also enforces pycodestyle W and eradicate (no commented-out code); Pylama config kept, commented out.
- CI: mypy checks all of `qtop_py`, untyped bodies included; contract modules stay strict.
- CI: all of `qtop_py` is annotated; mypy runs its full `strict` rule set package-wide cleanly. Bingo.
- Release: update version metadata to 0.9.20261110.

## 0.9.20261109

- Refactor: Document is now Snapshot (snapshot.py); Document stays as an alias for one release.
- Refactor: one snapshot copy, precompiled colours, fast escaping; up to 1.9x faster.
- Refactor: ~1.3x faster on large clusters; no quadratic core-matrix fill, fewer deep copies.
- Refactor: the sample-file TypedDict is `SampleSnapshot`; tests finish the Document -> Snapshot rename.
- Refactor: annotate the user-ranking, accounts-header and matrix-cell helpers.
- Feature: Memoize matrix cells and colours; lazy web imports; one structural copy
- Feature: `user_id_ranking` tunable; IDs default to all, R, name_desc, as in 2012 qtop.
- Feature: `user_accounts_header` tunable for the accounts-table note.
- Bugfix: user IDs and node queue initials no longer depend on Python's hash seed.
- Bugfix: type-check CI passes again; ty sees the per-frame matrix-cell cache.
- Docs: document `user_id_ranking` and `user_accounts_header`; credits link to GitHub contributors.
- CI: explicit allowlist two B108 false positives inline and two detect-secrets, explaining reasons.
- CI: pre-commit runs CI's ruff 0.17.1 check and format, plus detect-secrets; a test keeps the ruff pins equal.
- Release: update version metadata to 0.9.20261109.

## 0.9.20261108

- Tests: cover sample-filename branches (#507).
- Removed: the `qtop_py/cli.py` shim; use `python -m qtop_py.qtop`.
- Removed: dead `fileutils` helpers.
- Refactor: SonarQube-style cleanups; behaviour unchanged.
- Refactor: rename variables; retire `quintuplet` and `re_search` names.
- Refactor: mark module constants `Final` (PEP 591), Python 3.6-safe.
- Refactor: split config validation and trace masking into smaller functions.
- Refactor: lazy log formatting in `init_logging`.
- Docs: configurable values stay UPPERCASE, deliberately (not PEP 8).
- Docs: Python 3.6 build pins and login-free web view are deliberate.
- Docs: add a qtop(1) manpage, checked against `--help` by a test.
- Docs: add an EasyBuild easyconfig example.
- CI: `make all` runs six batches, including the pre-PR gate.
- Bugfix: (security) cap per-node cores at 65536; SGE ignores larger `num_proc`.
- Bugfix: (security) web view serves only `/`, `/index.html` and `api.json`.
- Bugfix: `-c OFF` no longer emits colour-reset sequences.
- Bugfix: (security) PySCG fixes; web view no longer loads jQuery.
- Bugfix: (security) PySCG fixes; private, repo-local sample-render outputs (CWE-377).
- Bugfix: (pbs) keep queueless pending jobs from `qstat -prior`.
- Feature: (pbs) parse legacy `-prior` and NQS qstat formats (#353).
- Feature: (sge) opt-in whole-node queues, `sge_whole_queues` (#295).
- Feature: tunable account-table and Summary state columns (#305).
- Release: update version metadata to 0.9.20261108.

## 0.9.20261102

- CI: remove the obsolete transpose global flagged by CodeQL.
- CI: make permission-repair tests reliable in root-run nightly containers.
- Docs: explain 4 eyes principle for reviews and more.
- Release: update version metadata to 0.9.20261102.

## 0.9.20261101

- Bugfix: PyPy, reject DTDs on PyPy and restore dependency-free PyPy smoke lanes.
- Bugfix: repair restrictive and permissive owned directory/log permissions.
- Release: update version metadata to 0.9.20261101.

## 0.9.20261031

- Bugfix: repair MVU regressions and address CodeQL import, call and file checks.
- Refactor: remove redundant MVU state and clarify variable names.
- Refactor: separate MVU state, snapshot queries and terminal presentation. Bingo.
- Refactor: clarify state-types and snapshot-document module names.
- Refactor: move legacy parser and display policy out of core.
- Feature: configure the experimental web address/port; default to loopback.
- Bugfix: validate exact release artifacts and create private, symlink-safe logs.
- Bugfix: escape untrusted display/log controls and bound input/command resources.
- Bugfix: group scheduler messages and label their severity INFO, WARNING etc.
- Release: update version metadata to 0.9.20261031.

## 0.9.20261026

- Docs: (README) add registered OpenSSF Best Practices badge
- Refactor: separate scheduler support from core and backend plugins.
- Refactor: split refresh/control paths, centralize cleanup and retain canonical state.
- Refactor: centralize configuration preparation and pass collection inputs explicitly.
- Bugfix: clarify export initialization, cleanup and failure tests for CodeQL.
- Bugfix: isolate scheduler policy, validate configuration and bound user lookups.

## 0.9.20261025

- CI: measure production-code coverage and require 90%.
- CI: bump Python compatibility lanes to 3.15.2.
- Bugfix: exit interrupted captures cleanly and preserve original stdout.
- Bugfix: retire stale callbacks, repair web paths and reap viewport processes.
- Bugfix: bound scheduler collection time and discard timed-out partial traces.
- Bugfix: handle replay times across month and year boundaries.
- Bugfix: remove GPU/Slurm import cycles and clarify type-only imports.
- Bugfix: (build) require patched setuptools on Python 3.10+.
- Bugfix: (tar) accept trace tarballs with deterministic capture-set selection in -s.
- Bugfix: (tar) log reproducible trace commands and restore archive paths at exit.
- Bugfix: (tar) add optional masked source traces and private raw companion captures.
- Bugfix: (tar) complete expanded support archives and capture effective configuration.
- Release: update version metadata to 0.9.20261025.

## 0.9.20261022

- Release: update version metadata.
- Docs: improve openssf readiness
- Bugfix: tmp dir on macos should stop complaining

## 0.9.20261020

- Bugfix: (pbs) mark stopped queues; parse JSON job counts by state name.
- Bugfix: (pbs) preserve wrapped allocations, array IDs and legacy job/queue records.
- Bugfix: (pbs) tolerate invalid optional GPU counts.
- Bugfix: (pbs) show queue idle/total node counts (#210).
- Bugfix: (oar) show job and queue summaries (#246).
- Bugfix: (oar) preserve unknown/shared allocations; tolerate YAML variants & job names.
- Bugfix: (oar) make StrictCheck count unique running jobs.
- Bugfix: (slurm) flag incomplete snapshots; keep unknown GPU usage explicit.
- Bugfix: (slurm) retain job states; add `--all` for hidden partitions.
- Feature: (slurm) experimental: show configured GPU pairs and job ownership.

## 0.9.20261018

- Bugfix: accept macOS system temporary-directory aliases safely.
- Tools: remove project-wide development-stage labels.
- Bugfix: show Slurm node-state suffix flags and preserve raw states in snapshots.
- Feature: track Slurm GPU device bindings and MIG profiles in JSON snapshots. Bingo.
- Bugfix: retain Slurm jobs on shared CPUs; fill uneven node capacity.
- Bugfix: count multi-partition Slurm jobs without phantom queues.
- Feature: mark blocked Slurm partitions in the queueing summary.
- Feature: preserve explicit Slurm array and component identity.
- Bugfix: expand Slurm array tasks; clarify heterogeneous-component accounting.
- Bugfix: parse complete Slurm task/component identities across field layouts.
- Feature: collect Slurm CPU allocation details by default; retain safe fallback.
- Feature: read optional Slurm CPU allocations; label estimated placement.
- Feature: capture Slurm TRES/GRES fields for future GPU support. Bingo.

## 0.9.20261017

- Refactor: clarify typing placeholders and expected directory exceptions for CodeQL.
- CI: fix older nightly build backends; suspend failing PyPy lanes with FIXMEs.
- CI: bump Python to 3.15.1 and modern pip to 26.2.2.
- CI: Make Makefile Great Again (MMGA)
- Bugfix: reject invalid date formats; make logging and output-size guards explicit.
- Bugfix: apply node filters without requiring blind remapping (#287).
- Bugfix: retain SGE queue membership for idle nodes.
- Bugfix: address CodeQL false positive feedback
- Bugfix: retain SGE queue-instance states and show blocking flags.
- Bugfix: account for allocated SGE slots in core occupancy (#289).
- Bugfix: preserve SGE task IDs and map job ownership by ID.
- Bugfix: skip missing or unavailable optional user-details commands (#98).
- Bugfix: align account columns with background and custom colors (#304).
- Bugfix: default missing coreline settings instead of raising KeyError (#290).
- Bugfix: accept PBS job-name punctuation and hyphenated usernames (#303).

## 0.9.20261016

- Bugfix: allow site-owned save-path ancestors; report unsafe parent paths, f.i. /tmp
- Bugfix: restore source installation on Python 3.6-3.8; test installed CLIs.
- Bugfix: keep archived PBS validation compatible with Python 3.6.
- CI: add complete local pre-PR gates; align contributor and agent guidance.
- CI: scan develop commits with Scorecard; keep default-branch publishing.
- CI: restrict Atheris installation to the supported CPython interpreter.
- CI: reuse parser fuzz checks with bounded Atheris inputs on both forges.
- CI: report fortification failures with file, line, column and escaped text; include staged and unstaged fixes in local diff checks.

## 0.9.20261014

- CI: restore initialized Python CodeQL analysis with security/quality queries; document the required switch from Default to Advanced setup.
- Security: create owner-verified private save directories; reject symlinks and unsafe shared paths, including command-line overrides.
- Security: isolate source-launcher imports while retaining Python 3.6 support.
- Bugfix: replace runtime asserts with explicit checks that survive `python -O`.
- Bugfix: validate required SGE XML text before use; retain optional defaults.
- Bugfix: restore configuration and interactive help in installed wheels.
- CI: refresh pinned build, coverage, lint, type and property-test tools; retain compatible versions for Python 3.9.
- CI: update legacy pytest to 8.4.2 and use patched pytest on Python 3.10+; pin Pygments for both modern and legacy test environments.

## 0.9.20261013

- Bugfix: reject malformed snapshot records, metadata and display options on import.
- Bugfix: reject mismatched job columns instead of silently dropping entries.
- Bugfix: preserve sibling keys and nested containers when normalizing YAML.
- Bugfix: fix queue anonymization for PBS JSON input.
- Tools: add typed core contracts and gradual mypy/Pyright checks alongside `ty`. Developer tools remain separate from the Python 3.6 runtime.
- Tests: add bounded Hypothesis checks for state round trips, anonymization, host ranges, YAML normalization and viewport behavior.
- Tests: expand scheduler, rendering, watch-control and archive-replay tests. Require at least 85% overall coverage in local and CI coverage targets.
- Tests: rename the Slurm fixture `incomplete` to `partial_and_malformed`.
- CI: replace four retired nightly lanes with Ubuntu 26.10 on both CI platforms. GitHub and GitLab now define the same 35 lanes.
- Docs: adopt the CNCF Code of Conduct and link it from contributor guidance.

## 0.9.20261012

- Tests: cover direct scheduler runtimes, rendering, watch controls and archive replay; enforce at least 85% TOTAL coverage in local and CI coverage targets.
- Docs: align CLI, keys, configuration and scheduler examples with code; document exports, support archives and anonymization.
- Docs: add an editable architecture diagram and source map based on the GitDiagram proposal in #571; link it from the README and guide.
- Bugfix: sort section 3 by the configured user ID alphabet, including first-letter IDs, with overflow users last.
- Bugfix: order users sharing an ID by username ascending, preserving the previous color mapping for shared first-letter IDs.
- Bugfix: include nested Python package sources in `-LL` archives from checkouts and installed layouts.
- Bugfix: add portable anonymized state/config replay via `--load-sample`; omit raw traces, logs, local paths and account/owner identities.
- Bugfix: make Slurm commands in qtopconf.yaml shell-copyable; honor quoting and legacy doubled-percent format codes.
- Bugfix: report input, filesystem and configuration failures with exit 1; keep log details and `--debug` tracebacks.
- Bugfix: require explicitly selected configuration files to exist and report invalid `-o KEY=VALUE` settings.
- Bugfix: check scheduler exit status, allow stderr warnings on success and discard failed captures while preserving the previous snapshot.
- Bugfix: expand comma-separated Slurm host groups and reject malformed or oversized host lists without hanging or crashing.
- Bugfix: skip incomplete Slurm identity rows, clamp invalid CPU counts and retain unknown job states in accounting totals.
- Tests: add synthetic incomplete Slurm snapshots and regressions for host lists, unknown states, empty inputs and missing nodes.

## 0.9.20261010

- Security: reject SGE XML DTDs before entity expansion, without new runtime dependencies; test UTF-8 and UTF-16 input.
- Docs: add SPDX notices and fixture/asset sidecars; package attribution and MIT license text; document attribution conventions.
- Docs: define verifiable 1.0 release gates, retain Python 3.6 compatibility and inventory CI/CD tooling.

## 0.9.20261007

- Tools: drop the redundant `setup.py`; `pyproject.toml` is now the sole package configuration.
- Security: remove persisted checkout credentials from all workflows and add standalone `make zizmor` audit/fix targets.
- CI: update modern Python lanes to pytest 9.1.1 while retaining the Python 3.9 compatibility pin.
- CI: add required CodeQL SAST and `ty` type-check jobs with concise diagnostics.
- Security: add a reproducible parser stress harness and prepare tokenless PyPI Trusted Publishing.
- Security: link private vulnerability reporting directly from the security policy.
- Refactor: simplify accumulators, fix parser narrowing and counters, emit valid HTTP output and scope archive ownership.

## 0.9.20261005

- Bugfix: preserve Slurm partition order from `sinfo`, label the summary "Queueing" and add collapsed/expanded views, fixing #560.
- Bugfix: tolerate concurrent removal of stale output files, fixing #308.
- Feature: accept a scheduler output file for `-s` by using its parent directory, fixing #291.
- Feature: add opt-in primary Unix group display with `--show-groups`, addressing #299.
- CI: test Python 3.9 and stable 3.15, restore legacy lanes, retry stale APT metadata and add PyPy 3.11 v8.0.0 (#546).

## 0.9.20261001

- Bugfix: improve the contrast of the simulated-data notice in demo mode.
- Bugfix: fix account coloring when the UID is numeric.
- Bugfix: prioritize Slurm during automatic scheduler detection, fixing #552.
- Feature: require `-e`/`--experimental` when enabling the web interface with `-B`/`--web`, fixing #550.
- Docs: modernize the README, interactive help and changelog formatting.
- Docs: convert the roadmap and changelog to Markdown.
- Docs: refresh README Python support and CI badge wording.
- Docs: update the quickstart command examples to use the `qtop` wrapper.
- Docs: clarify why qtop keeps runtime dependencies minimal on early or bare HPC clusters.
- Tools: add Makefile aliases for lint and format fix workflows.
- Refactor: address #549 and the remaining actionable CodeQL maintainability findings.
- Refactor: address the actionable findings from the CodeQL scan in #549.
- Security: document private vulnerability reporting contacts and guidance.

## 0.9.20260610

- Feature: add general-purpose Slurm scheduler support. Bingo.
- Feature: add develop-aligned sample gates; Merged PR #444.
- Feature: Completion of ci/cd baseline, with ground-truth validation.

## 0.9.20260515

- Docs: update CONTRIBUTING.md for AI-assisted PRs
- Bugfix: typecasting in qtop_py/plugins/pbs.py
- Bugfix: several bugs in relation to historic PBS samples input processing
- Feature: introduce logic for regression & golden output PBS tests

## 0.9.20241027

- Feature: codebase improved via deepsource: pass #1, imports fixed

## 0.9.20241013

- Docs: get paraphernalia files in shape for release

## 0.9.20240422

- Feature: codebase improved via ruff: pass #1

## 0.9.20231110

- Removed: support for Python 2, fixes #108
- Feature: Migrate to Python 3, fixes #108
- Feature: Use argparse instead of optparse, fixes #311
- Feature: Migrate to pyproject.toml, fixes #313
- Feature: Add CI Pipeline, fixes #313
- Feature: Use JSON output for PBS Plugin, fixes #315
- Bugfix: Fix parsing of CPU cores in PBS plugin, fixes #312
- Bugfix: Add full width output for piping into less, fixes #316

## 0.9.20161222

- Bugfix: hotfix for `tar_out` issue #283, #284

## 0.9.20161221

- Feature: Need for speed: compression of ansi codes #279
- Feature: report version #276
- Feature: some more fixes on help page, visible with `?` #273
- Bugfix: fix for Anonymisation feature temporarily unavailable until completely implemented (use `--experimental`) #170
- Bugfix: fix for stacktrace while collecting anonymized sample (which by then worked fine otherwise) #280, #281
- Bugfix: fix for when in filtered view, summary now reflects filtered jobs/cores #276
- Bugfix: fix for `svc.*` no longer with Cyan color #278
- Bugfix: fix-anonymize-SGE-and-optimisations #276
- Bugfix: fix broken coloring #276

## 0.9.20161216

- Feature: key `H`: highlight users and queues by string or regex #272
- Feature: add -`rr` option: filter out unused core lines #270, #271
- Feature: harmonize output filenames for window/full view and JSON exports #269
- Bugfix: -r Option to remove empty core lines now works as advertised #267
- Bugfix: fix for more arcane pbs node names in pbsnodes #266
- Bugfix: fix for PBS plugin fails when jobs use non-consecutive CPUs #265
- Bugfix: fix for adding `-G` flag under demo resulted in a crash, when `getent` was missing #262

## 0.9.20161207

- Feature: online help available with `?` ; #257
- Feature: unhardwire `__version__`, make it visible across code; #259
- Feature: Remove `WORKDIR` from banner, it was no longer serving a purpose; #243
- Bugfix: missing `core_job_map`, when not remapping; #253
- Bugfix: unhardwire `/tmp`, make the choice of intermediate directory liberal; #254, #255
- Bugfix: under linux watch mode, fix watch issues of various types; #206, #248, #256
- Bugfix: jobid consistency of input files in OAR - handle gracefully and report in debug log; #258

## 0.9.20161130

- Bugfix: avoid /tmp getting crowded with temporary files
- Bugfix: grepping and pipelining qtop's output (1st attempt to treat #206)
- Bugfix: PBS (jobid arrays, node states etc)
- Bugfix: SGE (job states added, all jobs now visible, userid is correct)
- Bugfix: OAR (nodes per user are also visible)
- Docs: convert documentation files to `.rst` format
- Feature: Summary in the 1st section now shows `Total:, Up:, Free:` nodes
- Feature: add a nodes column per user in the 3rd section where user info is presented
- Feature: add `-R` to replay last frames; recording is automatic!
- Feature: add `--version`, in case anyone wondered about it
- Feature: bail out if python version is \<2.5
- Feature: create timestamped intermediate files, to improve ability to look back
- Tools: add setup.py, `pip install --user qtop` should work
- Tools: supply `qtop` launcher script, for better system integration

## 0.8.9

- Bugfix: small bugfixes
- Docs: a good first amount of documentation
- Feature: add watch mode `-w`
- Feature: watch mode key `s`: node sorting with custom presets/user-inserted RegEx sorts
- Feature: watch mode key `f`: node filtering
- Feature: watch mode key `t`: matrix transposition
- Feature: watch mode key `F`: toggle full nodename display/numbering
- Feature: watch mode key `m`: toggle coloring code (user-id based/queue name-based)
- Feature: color queue info; three queues with the same initials can be colored distinctly

## 0.8.8

- Feature: create a shiny new demo out of a demo mini-grid scheduler (!)

## 0.8.7

- Bugfix: long-standing bug that in some cases misreported the queues of jobs in a node
- Bugfix: restore deprecated document file deletion
- Feature: queuename display for OAR and PBS (SGE already there!)
- Feature: overspill (aka oversubscribe/overcommitment) for SGE systems
- Feature: strict checking cmdline var (compares reported nr. of jobs against displayed/found jobs)
- Feature: id column is now more readable (put in brackets)
- Refactor: huge refactoring of the codebase

## 0.8.6

- Bugfix: several bugfixes
- Feature: support python 2.6 for early RHEL6/Centos6/ScientificLinux6 distros
- Feature: add tarball creation for better user reporting
- Refactor: add Viewport class

## 0.8.5

- Bugfix: minor bugfixes
- Feature: initial support for data anonymisation

## 0.8.4

- Bugfix: numerous bug fixes and enhancements
- Feature: simple pager replaces watch (full color functionality, works on older RHEL6 systems)
- Feature: complete GECOS field by a less "intruding" command

## 0.8.3

- Bugfix: numerous bug fixes and enhancements
- Feature: the worker node occupancy table can now be viewed horizontally (transposed)
- Feature: custom conf files creatable by users
- Feature: filter/select nodes by name/regex

## 0.8.2

- Bugfix: numerous bug fixes and enhancements
- Feature: select which of the three qtop parts to display
- Feature: implement GECOS field
- Feature: states can be assigned more than one lines
- Feature: new node line displays the queue the job belongs to
- Feature: (trivial) auto-detection of batch-system

## 0.8.1

- Refactor: replace the PyYAML dependency with a custom YAML parser

## 0.8.0

- Feature: wrap together support for `PBS`, `OAR`, `SGE`

## 0.7.3

- Feature: support `OAR`

## 0.7.2

- Feature: introduce support for `SGE`

## 0.7.1

- Feature: finalise support for `PBS`

## 0.7

- Feature: input files now use YAML for dumping and loading

## 0.6.7

- Feature: created YAML files now have the pid appended to the filename
- Refactor: move PBS functions, which create the respective YAML files, to a dedicated module
- Refactor: remove `state_dict['highest_core_busy']`, which seemed useless and unused
- Refactor: move `read_qstatq_yaml` out of `qstatq2yaml` into its own function, for consistency
- Refactor: change `qstatq_list` from list of tuples to list of dictionaries
- Refactor: move `offline_down_nodes` from `pbs.pbsnodes2yaml` to `read_pbsnodes_yaml`

## 0.6.6

- Refactor: get rid of all global variables (experimental)

## 0.6.5

- Feature: `PBS` now supported

## 0.6.4

- Bugfix: lines that don't contain *any* actual core are now not printed in the matrices

## 0.6.3

- Feature: optionally stop vertical separators every `n` positions for a set number of repetitions
- Feature: additional vertical separator in the beginning

## 0.6.2

- Bugfix: WN matrix width bug ironed out

## 0.6.1

- Feature: custom-cut matrices horizontally, too, via the `-o` switch

## 0.5.2

- Feature: custom-cut matrices vertically, not horizontally, with width set by the user

## 0.5.1

- Feature: if more than 20% of the WNs are empty, perform a blind remap
- Refactor: code cleanup

## 0.5.0

- Bugfix: major rewrite of matrices calculation fixed
- Feature: true blind remapping
- Feature: exotic cases of very high numbering schemes now handled
- Feature: more qstat entries successfully parsed
- Feature: cases with many Unix accounts, `>62`, now handled

## 0.4.1

- Bugfix: understand additional probable names for `pbsnodes`, `qstat` and `qstat-q` data files

## 0.4.0

- Bugfix: correct colorless switch to have an ON/OFF option, default ON
- Bugfix: `qstat_q` didn't recognize some faulty cpu time entries
- Bugfix: descriptions are now in white, as before
- Feature: queues in the job accounting summary section are now coloured

## 0.3.0

- Bugfix: issue with single named WN
- Bugfix: better regex pattern and algorithm for catching complicated numbered WN domain names
- Feature: command-line arguments, mostly empty for now
- Feature: non-numbered WNs can now be displayed instead of numbered WN IDs
- Feature: implement colorless switch `-c`

## 0.2.9

- Bugfix: WN ID numbers display, where tens were problematic for larger numbers
- Feature: handle cases of non-numbered WNs, for example fruit names
- Feature: parse more complex domain names with more than one dash

## 0.2.8

- Bugfix: colour implementation for all of the tables

## 0.2.7

- Bugfix: exit when pbsnodes reports two jobs on the same core, with remapping to be added
- Bugfix: number of WNs `>1000` is now handled

## 0.2.6

- Bugfix: some names were not detected, with `%` and `=` characters missing from the regex
- Feature: rename to `qtop`; add configuration file `qtop.conf` and colormap file `qtop.colormap`

## 0.2.5

- Feature: add working cores in usage totals
- Feature: map now splits into two if terminal width is smaller than the Worker Node number

## 0.2.4

- Refactor: implement some stuff from PEP8
- Refactor: un-hardwire the file paths
- Refactor: code around `cpu_core_dict` functionality, responsible for drawing the map

## 0.2.3

- Bugfix: `make_qstat` regex recognizes usernames like spec101u1 (number, number, letter)
- Bugfix: handle non-uniform setups
- Bugfix: R + Q / all display of E status

## 0.2.2

- Feature: masking/clipping, when nodes start from e.g. wn101 and empty columns 1-100 are omitted

## 0.2.1

- Feature: show hashes when a node has fewer cores than the maximum np declared by a WN

## 0.2.0

- Bugfix: Unix accounts are now correctly ordered

## 0.1.9

- Bugfix: all CPU lines displaying correctly

## 0.1.8

- Feature: implement Unix account id assignment to CPU0/CPU1

## 0.1.7

- Feature: `ReadQstatQ` function writes in YAML format using PyYAML
- Feature: output up to Node state

## 0.1.6

- Bugfix: `ReadPbsNodes` function writes in YAML format using PyYAML

## 0.1.5

- Bugfix: save to 3 separate files: `QSTAT_ORIG_FILE`, `QSTATQ_ORIG_FILE`, `PBSNODES_ORIG_FILE`

## 0.1.4

- Bugfix: some "wiremelting" concerning the save directory

## 0.1.3

- Bugfix: tabs-to-spaces; formatting should be correct now
- Feature: save each state in a separate file in a results folder

## 0.1.2

- Feature: read qtop-input.out files from each job and display the status of each job

## 0.1.1

- Refactor: change implementation in `get_state()`

## 0.1.0

- Feature: initial reader for a `pbsnodes -a` output file gathers the results in a single line
