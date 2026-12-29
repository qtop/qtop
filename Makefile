## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT

.DEFAULT_GOAL := help

PYTHON ?= python3
PYTEST_XDIST_AUTO_NUM_WORKERS ?= 4
export PYTEST_XDIST_AUTO_NUM_WORKERS
COVERAGE_CORE ?= ctrace
export COVERAGE_CORE
PYTEST_ARGS ?= --durations=20 --durations-min=0.1
PYTEST_REPORT_DIR ?= artifacts/tests
# Build-and-install tests are slow (about a minute); test-packaging runs them, in the build jobs and nightly lanes.
PYTEST_MARKERS ?= not packaging
# Tests run on every CPU when pytest-xdist is installed (requirements-ci.txt); test_web.py forks a worker, so it runs alone.
PYTEST_WORKERS = $(shell $(PYTHON) -c "import xdist" >/dev/null 2>&1 && echo "-n auto --ignore=tests/test_web.py")
PIP ?= $(PYTHON) -m pip
DIST_DIR ?= dist
UVX ?= uvx
GO ?= go
BASE_SCHEMA ?= schema/cluster-state.cue
PROPOSED_SCHEMA ?=
SCHEMA_DEFINITION ?= \#ClusterState
# The zizmor of OSPS_TOOLS; tests/test_ci_requirements.py keeps the two equal.
ZIZMOR ?= $(UVX) --quiet --exclude-newer $(CICD_AS_OF) zizmor@1.32.0
ZIZMOR_FLAGS ?= -qq --offline --no-progress --color never --render-links never --show-audit-urls never
# all: every backend the registry finds; or a comma-separated list such as pbs,slurm
SAMPLE_GATE_SCHEDULERS ?= all
AUTHORS_PATHS ?= qtop_py
SAMPLE_GATE_MAX_FAILURES ?= 0
SAMPLE_GATE_ARTIFACT_DIR ?= artifacts/sample-gate
# A qtop-artifacts checkout's expected-states/ works too: exports are named by content, so versions share it.
EXPECTED_STATES_DIR ?= artifacts/expected-states
BACKEND_COLOUR_ARTIFACT_DIR ?= artifacts/backend-colour
TRACE_JSON_B64 ?=
TRACE_FULLVIEW ?=
TRACE_ARTIFACT_DIR ?= artifacts/trace-export
PBS_SAMPLES_DIR ?= ../pbs-samples
PBS_SAMPLE_LIMIT ?= 447
PBS_OUTPUT_DIR ?= artifacts/pbs-rendered
SLURM_SAMPLES_DIR ?= tests/plugins/slurm_samples
SLURM_OUTPUT_DIR ?= artifacts/slurm-rendered
FUZZ_SEED ?= 488
FUZZ_CASES ?= 5000
FUZZ_ARTIFACT_DIR ?= artifacts/fuzz
ATHERIS_ARGS ?=
QUICK_SOAK_ARGS ?= --duration 90 --max-files 300 --backend slurm --source tests/plugins/slurm_samples/basic
REPLAY_BACKEND ?= demo72
REPLAY_SECONDS ?= 600
REPLAY_ARGS ?=
REPLAY_SOAK_SECONDS ?= 600
REPLAY_SOAK_ARGS ?=
FORTIFY_BASE_REF ?= origin/develop
# The checkout that a change is compared with: the merge base of FORTIFY_BASE_REF.
BASE_CHECKOUT ?= build/base
PERF_BUDGET ?= 5
COVERAGE_XML ?= artifacts/coverage/coverage.xml
COVERAGE_MIN ?= 95
COVERAGE_BRANCH_MIN ?= 93
COVERAGE_JSON ?= artifacts/coverage/details.json
REPO_SANITY_DIR ?= artifacts/repo-sanity
CODE_QUALITY_JSON ?= artifacts/code-quality/gl-code-quality-report.json
LICENSE_DIR ?= artifacts/license
# What cicd/cicd.mk needs to know about this project; the include comes right after, so any other
# setting of that file can be overridden here or on the command line.
CICD_PACKAGE = qtop_py
CICD_DIST = qtop
CICD_VERSION_FILES = qtop_py/__init__.py docs/qtop.1 docs/qtop-{version}-GCCcore-14.3.0.eb
CICD_FIRST_RELEASE = 0.9.20161130
# The GitHub repository releases come from: whose signatures count, whose develop is signed.
# Releases up to 0.9.20261209 were signed by release.yml itself: pass ATTEST_SIGNER=$(CICD_REPO)/.github/workflows/release.yml.
CICD_REPO ?= qtop/qtop
# GitLab's own pull from GitHub has stopped before: cd-release-finish pushes main there too, with the maintainer's own key.
CICD_MIRROR ?= git@gitlab.com:qtop/qtop.git
# BASELINE (cicd/ci/baseline): one tag@digest shared by the GitHub and GitLab Python 3.6 jobs, bumped by hand.
BASELINE_IMAGE = ghcr.io/qtop/qtop-baseline
BASELINE_CONSUMERS = .github/workflows/build.yml .gitlab-ci.yml
include cicd/cicd.mk
OSPS_DIR ?= artifacts/osps
# Outside the checkout: Darnit's binary-artifact controls (OSPS-QA-05) scan every file in it, ignored ones too.
OSPS_VENV ?= $(or $(RUNNER_TEMP),$(TMPDIR),/tmp)/qtop-osps-venv
ZIZMOR_VENV ?= build/zizmor-venv
# Darnit's own parts too: 0.2.0 leaves 26 controls to an LLM instead of judging them.
OSPS_TOOLS ?= darnit-mcp==0.1.1 darnit-core==0.1.1 darnit-baseline==0.1.1 darnit-gittuf==0.1.1 darnit-reproducibility==0.1.1 zizmor==1.32.0
# Darnit pulls in some 60 more packages: only files PyPI had by this day count, so its tree stays put. Move it with OSPS_TOOLS.
OSPS_AS_OF ?= 2026-12-06T00:00:00Z
# The other CI tools come only from files PyPI had by this day, so a file added later to a pinned version stays out.
# Move it in the change that moves a pin, or pip finds no matching version. An older pip lacks the option: CICD_PIP goes first.
CICD_AS_OF ?= 2026-12-17T00:00:00Z
CICD_PIP := $(shell grep -o '^pip==[0-9.]*' requirements-ci.txt)
# agent-check: the pinned requirements-ci.txt tools on any OS with uv, cached, no venv and no uv.lock;
# pyright[nodejs] bundles node (same pinned pyright), where nodeenv cannot download one.
# check-commits runs the pinned ruff and pytest, whatever python3 has installed
CHECK_COMMITS_PYTHON ?= $(AGENT_PYTHON)
AGENT_PYTHON ?= uv run -q --no-project --exclude-newer $(CICD_AS_OF) --python 3.12 --with-requirements requirements-ci.txt --with "pyright[nodejs]" python
CODEQL ?= codeql
CODEQL_DIR ?= build/codeql

# Prefixes: ci- is what CI calls or maintains, cd- what a release needs, dev- a local helper; the rest are everyday targets.
help:: ## Show this help
	@for group in 'Everyday:' 'Local helpers:dev-' 'CI:ci-' 'Release:cd-'; do \
		printf '\n%s\n' "$${group%%:*}"; \
		grep -hE '^[a-z0-9-]+::.*## ' $(MAKEFILE_LIST) | sort | awk -v prefix="$${group#*:}" 'BEGIN {FS = "::.*## "} \
			{own = match($$1, /^(ci|cd|dev)-/) ? substr($$1, 1, RLENGTH) : ""} \
			own == prefix {printf "  \033[36m%-30s\033[0m %s\n", $$1, $$2}'; \
	done

all:: ## Run full verification and packaging without repeating tests or samples
all:: ci-deps pre-pr dev-trace-export-validation dev-test-pbs-samples compat-py36 packaging

dev-validation-suite:: ## Validate scheduler samples, rendered output and trace export
dev-validation-suite:: backend-validation dev-backend-colour-artifacts dev-render-backends dev-trace-export-validation dev-test-pbs-samples dev-test-slurm-samples

ci-entrypoints:: ## Run the shared, GitHub and GitLab CI entry points
ci-entrypoints:: ci ci-github ci-gitlab

packaging:: ## Build and validate release artifacts, then print the version
packaging:: build ci-github-build ci-gitlab-build dist version

dev-rerun:: clean all ## Clean generated files, then rerun the complete local validation path

clean:: confirm ## Remove generated validation, build and Python cache output
	rm -rf artifacts build dist .coverage .pytest_cache .ruff_cache qtop.egg-info
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	find . -type f \( -name '*.pyc' -o -name '*.pyo' \) -delete

ci-deps:: ## Install pinned CI Python dependencies
	$(PIP) install --only-binary=:all: --no-deps "$(CICD_PIP)"
	$(PIP) install --only-binary=:all: --no-deps --uploaded-prior-to "$(CICD_AS_OF)" -r requirements-ci.txt  # no package runs its own setup code, and none comes unlisted
	$(PIP) check

test:: ## Run the Python test suite
	@mkdir -p "$(PYTEST_REPORT_DIR)"
	$(PYTHON) -m pytest $(PYTEST_WORKERS) $(PYTEST_ARGS) -m "$(PYTEST_MARKERS)" --junitxml="$(PYTEST_REPORT_DIR)/main.xml"
	$(if $(PYTEST_WORKERS),$(PYTHON) -m pytest tests/test_web.py $(PYTEST_ARGS) --junitxml="$(PYTEST_REPORT_DIR)/web.xml")

test-packaging:: ## Build, install and validate the sdist/wheel in pytest (the cases test and coverage skip)
	@mkdir -p "$(PYTEST_REPORT_DIR)"
	$(PYTHON) -m pytest $(PYTEST_WORKERS) $(PYTEST_ARGS) -m packaging tests/test_packaging.py --junitxml="$(PYTEST_REPORT_DIR)/packaging.xml"

dev-test-fast:: ## Run parser/model/UI checks; pre-pr remains the full gate
	@mkdir -p "$(PYTEST_REPORT_DIR)"
	$(PYTHON) -m pytest $(PYTEST_WORKERS) $(PYTEST_ARGS) \
		tests/plugins tests/ui tests/test_mvu.py tests/test_cluster_state.py \
		tests/test_configuration.py tests/test_yaml_parser.py \
		--junitxml="$(PYTEST_REPORT_DIR)/fast.xml"

agent-check:: ## Inner loop on any OS with uv: lint, format, mypy/Pyright/ty and tests with the pinned tools
	$(MAKE) --no-print-directory lint format-check type-check test PYTHON="$(AGENT_PYTHON)"

dev-test-changed:: ## Run only the tests that cover files changed since FORTIFY_BASE_REF (fast for focused changes; not a gate)
	@tests="$$($(PYTHON) tools/run_tests.py changed --base-ref "$(FORTIFY_BASE_REF)")"; \
	if [ -z "$$tests" ]; then echo "dev-test-changed: no tests map to the changed files"; \
	else $(PYTHON) -m pytest -q $(PYTEST_WORKERS) $$tests; fi

check-commits:: ## Check each commit since FORTIFY_BASE_REF on its own: ruff, format and its covering tests
	$(PYTHON) tools/run_tests.py commits --base-ref "$(FORTIFY_BASE_REF)" --python "$(CHECK_COMMITS_PYTHON)" --pytest-args "$(PYTEST_WORKERS)"

dev-mutation-sample:: ## List mutants of a random sample of core tokens that no test catches; MUTATION_ARGS="--count 20 --seed N"
	$(PYTHON) tools/run_tests.py mutants --python "$(CHECK_COMMITS_PYTHON)" --pytest-args "$(PYTEST_WORKERS)" $(MUTATION_ARGS)

dev-codeql:: ## Run the CI CodeQL suite (security-and-quality) locally with the codeql CLI or gh codeql
	@codeql="$(CODEQL)"; if ! command -v $(CODEQL) >/dev/null 2>&1; then \
		if gh codeql version >/dev/null 2>&1; then codeql="gh codeql"; else \
		echo "dev-codeql: CLI not found, skipped; CI runs it (.github/workflows/codeql.yml). Install: gh extension install github/gh-codeql"; exit 0; fi; fi; \
	set -e; mkdir -p $(CODEQL_DIR); \
	$$codeql database create $(CODEQL_DIR)/db --language=python --source-root=. --overwrite --quiet; \
	$$codeql database analyze $(CODEQL_DIR)/db codeql/python-queries:codeql-suites/python-security-and-quality.qls \
		--download --format=csv --output=$(CODEQL_DIR)/results.csv --quiet; \
	if [ -s $(CODEQL_DIR)/results.csv ]; then cat $(CODEQL_DIR)/results.csv; exit 1; fi; echo "dev-codeql: no alerts"

coverage:: ## Run tests with coverage.py and print a terminal report
	@mkdir -p "$(PYTEST_REPORT_DIR)"
	$(PYTHON) -m coverage erase
	$(PYTHON) -m coverage run -m pytest $(PYTEST_WORKERS) $(PYTEST_ARGS) -m "$(PYTEST_MARKERS)" --junitxml="$(PYTEST_REPORT_DIR)/main.xml"
	$(if $(PYTEST_WORKERS),$(PYTHON) -m coverage run -m pytest tests/test_web.py $(PYTEST_ARGS) --junitxml="$(PYTEST_REPORT_DIR)/web.xml")
	$(PYTHON) -m coverage combine
	@mkdir -p $(dir $(COVERAGE_JSON))
	$(PYTHON) -m coverage json -o "$(COVERAGE_JSON)"
	$(PYTHON) -m coverage report --include='tools/*,cicd/*'
	$(PYTHON) -m coverage report --include='qtop_py/*'
	$(PYTHON) tools/check_coverage.py "$(COVERAGE_JSON)" --statements $(COVERAGE_MIN) --branches $(COVERAGE_BRANCH_MIN)

ci-coverage-xml:: coverage ## Write runtime Cobertura XML after the shared coverage gate
	@mkdir -p $(dir $(COVERAGE_XML))
	$(PYTHON) -m coverage xml --include='qtop_py/*' -o "$(COVERAGE_XML)"
	@echo "wrote $(COVERAGE_XML)"

dev-base-checkout:: ## Check out the merge base of FORTIFY_BASE_REF in BASE_CHECKOUT, to compare a change with
	@set -eu; base=$$(git merge-base "$(FORTIFY_BASE_REF)" HEAD); \
	if [ -e "$(BASE_CHECKOUT)/.git" ]; then git -C "$(BASE_CHECKOUT)" checkout -q --detach "$$base"; \
	else git worktree add -f --detach "$(BASE_CHECKOUT)" "$$base"; fi

ci-render-diff:: dev-base-checkout ## Which sample screens changed since FORTIFY_BASE_REF; a report, never fails on a change
	$(PYTHON) tools/render_diff.py --base "$(BASE_CHECKOUT)"

ci-perf-budget:: dev-base-checkout ## Fail when a large render is PERF_BUDGET percent slower than at FORTIFY_BASE_REF, twice
	@if git diff --quiet "$(FORTIFY_BASE_REF)...HEAD" -- qtop qtop_py tools/perf_budget.py; then \
		echo "perf-budget: skipped, no qtop code changed"; \
	else $(PYTHON) tools/perf_budget.py --base "$(BASE_CHECKOUT)" --budget $(PERF_BUDGET); fi

ci-smoke:: ## Run the launcher, samples, archives and one watch frame, as CI does on macOS and ARM
	$(PYTHON) tools/smoke_cli.py

dev-render-timeline:: ## Which sample screens changed at each release since SINCE (YYYY-MM-DD, default: first of this month)
	$(PYTHON) tools/render_diff.py --since "$(or $(SINCE),$(shell date +%Y-%m-01))"

dev-expected-states:: ## Record each committed sample's exported counts and digest; full exports go to EXPECTED_STATES_DIR as <sha256>.json
	$(PYTHON) tools/expected_states.py --export-dir "$(EXPECTED_STATES_DIR)"

sample-gate:: ## Run fast committed PBS/SGE/Slurm/OAR/demo qtop sample gates
	$(PYTHON) tools/validate_scheduler_samples.py --schedulers $(SAMPLE_GATE_SCHEDULERS) --max-failures $(SAMPLE_GATE_MAX_FAILURES) --artifact-dir $(SAMPLE_GATE_ARTIFACT_DIR)

backend-validation:: sample-gate ## Validate PBS/SGE/Slurm/OAR/demo through the shared local-first path

dev-backend-colour-artifacts:: ## Render ANSI-colour text and SVG review artifacts for every backend
	$(PYTHON) tools/validate_scheduler_samples.py --schedulers $(SAMPLE_GATE_SCHEDULERS) --max-failures $(SAMPLE_GATE_MAX_FAILURES) --artifact-dir $(BACKEND_COLOUR_ARTIFACT_DIR)

dev-render-backends:: dev-backend-colour-artifacts ## Alias for dev-backend-colour-artifacts

dev-trace-export-validation:: ## Validate an exported qtop JSON trace when TRACE_JSON_B64 is provided
	@if [ -n "$(TRACE_JSON_B64)" ]; then \
		args="--artifact-dir $(TRACE_ARTIFACT_DIR)"; \
		if [ -n "$(TRACE_FULLVIEW)" ]; then args="$$args --fullview $(TRACE_FULLVIEW)"; fi; \
		$(PYTHON) -m tools.validate_trace_export "$(TRACE_JSON_B64)" $$args; \
	else \
		echo "Skipping exported trace validation: TRACE_JSON_B64 not set"; \
	fi

LIVE_SCHEDULER ?= slurm
# One <scheduler>.sh and <scheduler>.Dockerfile per scheduler, and the run.sh that starts them.
LIVE_DIR ?= cicd-tests/live
CONTAINER ?= $(shell command -v podman || command -v docker)

dev-live-scheduler:: ## Run qtop against a live LIVE_SCHEDULER (slurm, torque or flux) in a container; compare jobs, nodes, users
	CONTAINER="$(CONTAINER)" bash "$(LIVE_DIR)/run.sh" "$(LIVE_SCHEDULER)"

dev-live-schedulers:: live-slurm live-torque live-flux ## Run qtop against all three live schedulers; add -j3 to run them at once

live-slurm live-torque live-flux:
	CONTAINER="$(CONTAINER)" bash "$(LIVE_DIR)/run.sh" "$(@:live-%=%)"

dev-test-pbs-samples:: ## Render archived PBS samples and check their job and node counts, when the external corpus is available
	@if [ -d "$(PBS_SAMPLES_DIR)" ]; then \
		$(PYTHON) tools/validate_pbs_samples.py $(PBS_SAMPLES_DIR) --limit $(PBS_SAMPLE_LIMIT) --output $(PBS_OUTPUT_DIR); \
	else \
		echo "Skipping archived PBS sample sweep: $(PBS_SAMPLES_DIR) not found"; \
	fi

dev-test-slurm-samples:: ## Run Slurm parser tests and render committed Slurm samples
	$(PYTHON) -m pytest tests/plugins/test_slurm.py
	$(PYTHON) tools/validate_scheduler_samples.py --schedulers slurm --slurm-samples-dir $(SLURM_SAMPLES_DIR) --max-failures 0 --artifact-dir $(SLURM_OUTPUT_DIR)

dev-deterministic-fuzz:: ## Reproducibly stress parser primitives with a fixed seed
	$(PYTHON) -m tools.deterministic_fuzz --seed $(FUZZ_SEED) --cases $(FUZZ_CASES)

dev-coverage-fuzz:: ## Run bounded Atheris fuzzing (Linux CPython 3.12 CI dependencies)
	$(PYTHON) -m tools.atheris_fuzz --seed-corpus -runs=$(FUZZ_CASES) -seed=$(FUZZ_SEED) -max_total_time=120 -max_len=256 -timeout=10 -artifact_prefix="$(FUZZ_ARTIFACT_DIR)/" $(ATHERIS_ARGS) "$(FUZZ_ARTIFACT_DIR)/corpus"

fortifications:: ## Check added diff text and generated/binary paths
	$(PYTHON) -m tools.repo_sanity --base-ref "$(FORTIFY_BASE_REF)"

ci-repo-sanity:: ## Audit tracked UTF-8 text for bidi/invisible/confusable characters (qtop/qtop#488)
	$(PYTHON) -m tools.repo_sanity --report-dir $(REPO_SANITY_DIR)

ci-code-quality:: ## Emit GitLab Code Quality JSON from ruff (upstream CodeClimate template is deprecated)
	@mkdir -p $(dir $(CODE_QUALITY_JSON))
	$(PYTHON) -m ruff check --output-format gitlab --exit-zero . > $(CODE_QUALITY_JSON)
	@echo "wrote $(CODE_QUALITY_JSON)"

ci-license-report:: ## Report licenses of the pinned CI dependency set (pip-licenses, pinned in-job)
	$(PIP) install --uploaded-prior-to "$(CICD_AS_OF)" pip-licenses==5.0.0
	@mkdir -p $(LICENSE_DIR)
	$(PYTHON) -m piplicenses --format=markdown --with-urls > $(LICENSE_DIR)/ci-dependencies.md
	$(PYTHON) -m piplicenses --format=json > $(LICENSE_DIR)/ci-dependencies.json
	@echo "wrote $(LICENSE_DIR)"

# Report-only OSPS Baseline audit; darnit's remediation tools are never called. It reads repository
# settings for the checked-out branch through gh/GITHUB_TOKEN, so run it on the default branch.
# Needs Python 3.11+ on Linux x86-64/aarch64, macOS arm64 or Windows (darnit's wheels).
# The raw audit holds command evidence (e.g. the caller's GitHub profile) and stays in build/.
ci-osps-audit:: ## Report-only OSPS Baseline audit with pinned Darnit (needs gh auth or GITHUB_TOKEN)
	$(PYTHON) -m venv "$(OSPS_VENV)"
	"$(OSPS_VENV)/bin/python" -m pip install --disable-pip-version-check -q "$(CICD_PIP)"
	"$(OSPS_VENV)/bin/python" -m pip install --disable-pip-version-check -q --uploaded-prior-to "$(OSPS_AS_OF)" $(OSPS_TOOLS)
	@mkdir -p build
	PATH="$(abspath $(OSPS_VENV))/bin:$$PATH" "$(OSPS_VENV)/bin/darnit" audit --no-fail -o json . > build/osps-darnit.json
	$(PYTHON) tools/osps_report.py build/osps-darnit.json --output-dir "$(OSPS_DIR)"

dev-type-contracts:: ## Check core contracts with mypy and Pyright (Python 3.12+ tooling)
	$(PYTHON) -m mypy
	$(PYTHON) -m pyright

dev-property-test:: ## Run bounded Hypothesis properties (HYPOTHESIS_PROFILE=nightly for longer runs)
	@mkdir -p "$(PYTEST_REPORT_DIR)"
	$(PYTHON) -m pytest tests/test_properties.py $(PYTEST_ARGS) --junitxml="$(PYTEST_REPORT_DIR)/properties.xml"

# ty reads the environment the pins are in: under uv run that is not the one sys.executable names.
type-check:: dev-type-contracts ## Check core contracts and production/tooling with ty
	$(PYTHON) -m ty check --python "$$($(PYTHON) -c 'import pathlib, setuptools; print(pathlib.Path(setuptools.__file__).parents[4])')"

dev-ruff-check:: ## Run ruff against the source tree
	$(PYTHON) -m ruff check .
	$(PYTHON) -m ruff check --select F403,S307 --ignore-noqa .
	$(PYTHON) -m ruff check --isolated --select C901 --config 'lint.mccabe.max-complexity=10' --ignore-noqa .  # whatever pyproject.toml or a noqa says
	$(PYTHON) -m ruff check --preview --select B909 .  # preview-only rule; PySCG pyscg-0031

dev-spelling:: ## Check the spelling of tracked text; tests and sample traces quote real output, so they are left out
	git ls-files | grep -vE '^(tests|qtop_py/contrib)/|\.(svg|gif|cast)$$' | xargs $(PYTHON) -m codespell_lib

lint:: dev-ruff-check dev-spelling fortifications ci-repo-sanity ## Run dependency-light source and diff health checks

dev-lint-fix:: ## Auto-fix ruff lint issues where possible
	$(PYTHON) -m ruff check --fix .

format-check:: ## Check ruff formatting and branch diff whitespace
	$(PYTHON) -m ruff format --check --diff .
	git diff --check "$$(git merge-base "$(FORTIFY_BASE_REF)" HEAD)" --

dev-format-fix:: ## Auto-format Python files with ruff
	$(PYTHON) -m ruff format .

dev-normalize-crlf:: ## Convert tracked text files to LF using /tmp, preserving file permissions (requires Bash)
	bash -o pipefail -c 'git grep -Ilz "" | while IFS= read -r -d "" file; do tmp=$$(mktemp /tmp/qtop-crlf.XXXXXX) || exit 1; sed "s/\r$$//" -- "$$file" > "$$tmp" && cat "$$tmp" > "$$file" || { rm -f -- "$$tmp"; exit 1; }; rm -f -- "$$tmp" || exit 1; done'

ci-zizmor:: ## Audit GitHub Actions workflows with zizmor, run through uv
	@$(ZIZMOR) $(ZIZMOR_FLAGS) .github/

# CI runners have no uv: the zizmor pin of OSPS_TOOLS, wheels only, in its own venv.
ci-zizmor-venv:: ## As ci-zizmor without uv, in a venv: what GitHub's CI runs
	$(PYTHON) -m venv "$(ZIZMOR_VENV)"
	"$(ZIZMOR_VENV)/bin/python" -m pip install --disable-pip-version-check -q "$(CICD_PIP)"
	"$(ZIZMOR_VENV)/bin/python" -m pip install --disable-pip-version-check -q --only-binary=:all: --uploaded-prior-to "$(CICD_AS_OF)" $(filter zizmor==%,$(OSPS_TOOLS))
	@"$(ZIZMOR_VENV)/bin/zizmor" $(ZIZMOR_FLAGS) .github/

dev-zizmor-fix:: ## Apply zizmor's safe workflow fixes independently
	@$(ZIZMOR) $(ZIZMOR_FLAGS) --fix=safe .github/

ci-legacy-install-check:: ## Install the wheel built by a modern Python (make build) on Python 3.6-3.8, with no build tools
	$(PYTHON) -c "import sys; sys.exit(0 if (3, 6) <= sys.version_info[:2] < (3, 9) else 'ci-legacy-install-check requires Python 3.6-3.8')"
	$(PYTHON) tools/validate_installation.py --artifacts-dir "$(DIST_DIR)" --wheel-only

dev-install-check:: ## Build from an sdist and test a clean installation on this interpreter
	$(PYTHON) tools/validate_installation.py

cd-release-cast:: ## Record artifacts/release/qtop-<version>.cast: this checkout playing the README demo, for asciinema play
	$(PYTHON) tools/release_cast.py --output-dir artifacts/release

cd-release-check:: ## Validate the exact prebuilt sdist/wheel pair without replacing dist files
	$(PYTHON) tools/validate_installation.py --artifacts-dir "$(DIST_DIR)" --report artifacts/release/evidence.json

cd-validated-build:: build ## Build once, validate those exact release artifacts and inventory them
	$(MAKE) cd-rebuild-check cd-release-check cd-sbom cd-sbom-build


compat-py36:: ## Run dependency-light Python 3.6 compatibility checks
	find qtop_py tools cicd -name '*.py' -print | xargs $(PYTHON) -m py_compile
	$(PYTHON) -m unittest discover -s tests -p test_legacy_helpers.py
	$(PYTHON) -m unittest discover -s tests -p test_legacy_contracts.py
	$(PYTHON) tools/validate_scheduler_samples.py --schedulers $(SAMPLE_GATE_SCHEDULERS) --max-failures $(SAMPLE_GATE_MAX_FAILURES) --artifact-dir $(SAMPLE_GATE_ARTIFACT_DIR)-py36

ci:: test backend-validation dev-deterministic-fuzz lint format-check ## Run the shared local/CI validation path

# Coverage runs the full pytest suite, including the Hypothesis properties.
pre-pr:: lint format-check type-check coverage backend-validation dev-deterministic-fuzz dev-coverage-fuzz ## Run complete local PR gates (Linux x86-64, CPython 3.12)

ci-github:: ci ## GitHub Actions entry point for test validation

ci-gitlab:: ci ## GitLab CI entry point for test validation

ci-nightly:: test test-packaging backend-validation ## Git-free validation path for nightly matrix lanes (interpreter compatibility, qtop/qtop#488)

ci-github-build:: ci-deps cd-validated-build test-packaging ## GitHub Actions entry point for validated package builds

ci-gitlab-build:: ci-deps cd-validated-build test-packaging ## GitLab CI entry point for validated package builds

dist:: build ## Alias for build, matching common release target names

dev-authors-lines:: ## List authors by attributed Python lines, highest count first
	@git ls-files -z -- '*.py' | xargs -0 -n1 git blame --line-porcelain -- \
		| grep '^author ' | sed 's/^author //' | sort | uniq -c | sort -nr

dev-authors:: ## Lines and % per author of non-blank, non-comment Python code (AUTHORS_PATHS="qtop_py tests tools")
	@$(PYTHON) tools/loc_authors.py $(AUTHORS_PATHS)

version:: ## Print the package version
	$(PYTHON) -c "import qtop_py; print(qtop_py.__version__)"

# Ask for human confirmation before release-like tasks.
confirm::
	@echo "Are you sure? [y/N]" && read ans && [ $${ans:-N} = y ]

ci-scorecard-scan:: ## Scan an exact GitHub commit with Scorecard (requires Docker and GITHUB_AUTH_TOKEN)
	SCORECARD_REPO="$${SCORECARD_REPO:-github.com/$(CICD_REPO)}" sh cicd/ci/scripts/scorecard-scan.sh

dev-state-compat:: ## Check cluster states load across this checkout and the last release, both ways (STATE_COMPAT_BASE=tag)
	$(PYTHON) tools/state_compat.py $(if $(STATE_COMPAT_BASE),--base "$(STATE_COMPAT_BASE)")

ci-state-compat:: ## CI: run state-compat unless the PR text or a commit says "state-compat: skipped (<reason>)"
	@set -eu; note='state-compat: skipped ('; \
	if printf '%s\n' "$${STATE_COMPAT_NOTE:-}" | grep -qF "$$note" || \
		git log --format=%B "$$(git merge-base "$(FORTIFY_BASE_REF)" HEAD)..HEAD" | grep -qF "$$note"; then \
		echo "state-compat: skipped, as the PR or one of its commits says"; \
	else \
		$(MAKE) dev-state-compat; \
	fi

dev-schema-compat:: ## Check proposed CUE schema accepts all baseline values (optional Go tooling)
	$(if $(strip $(PROPOSED_SCHEMA)),,$(error Set PROPOSED_SCHEMA to the candidate CUE file))
	$(GO) -C tools/schema-compat run -mod=readonly . -base "$(abspath $(BASE_SCHEMA))" -proposed "$(abspath $(PROPOSED_SCHEMA))" -definition '$(SCHEMA_DEFINITION)'

dev-schema-compat-test:: ## Test CUE schema compatibility tooling
	$(GO) -C tools/schema-compat test -mod=readonly ./...


ci-schema:: dev-schema-compat-test ## Test schema tooling and compare with the target branch contract
	@set -eu; base=$$(git merge-base "$(FORTIFY_BASE_REF)" HEAD); \
	if git cat-file -e "$$base:schema/cluster-state.cue" 2>/dev/null; then \
		baseline=$$(mktemp); trap 'rm -f -- "$$baseline"' EXIT HUP INT TERM; \
		git show "$$base:schema/cluster-state.cue" > "$$baseline"; \
		$(MAKE) dev-schema-compat BASE_SCHEMA="$$baseline" PROPOSED_SCHEMA=schema/cluster-state.cue; \
	else \
		echo "ci-schema: baseline $$base has no contract; validating first introduction through dev-schema-compat-test"; \
	fi


dev-soak:: ## Exercise real watch terminal, capture and refresh budgets (SOAK_ARGS for live clusters)
	$(PYTHON) tools/soak.py watch $(SOAK_ARGS)

ci-quick-fixture-soak:: ## Run soak for 90 seconds on the Slurm basic fixture (savepath keeps ~2 files per frame)
	$(PYTHON) tools/soak.py watch $(QUICK_SOAK_ARGS)


replay-demo:: ## Watch a simulated cluster until q, then replay what was recorded (REPLAY_BACKEND=demo72)
	@dir="$$(mktemp -d)" && trap 'rm -rf "$$dir"' EXIT && begin="$$(date +%s)" && start="$$(date +%Y%m%dT%H%M%S)" && sleep 1 && \
	$(PYTHON) -m qtop_py.qtop -b $(REPLAY_BACKEND) -w 2 -o savepath="$$dir" $(REPLAY_ARGS) && \
	$(PYTHON) -m qtop_py.qtop -R "$$start" "$$(( $$(date +%s) - begin + 1 ))s" -o savepath="$$dir" $(REPLAY_ARGS)

replay-last:: ## Replay the last REPLAY_SECONDS=600 that your own watch-mode qtop recorded
	@start="$$($(PYTHON) -c 'import sys, time; print(time.strftime("%Y%m%dT%H%M%S", time.localtime(time.time() - int(sys.argv[1]))))' $(REPLAY_SECONDS))" && \
	$(PYTHON) -m qtop_py.qtop -R "$$start" $(REPLAY_SECONDS)s $(REPLAY_ARGS)

replay-masked:: ## As replay-last, with users, nodes and jobs masked on screen, to show others
	@$(MAKE) --no-print-directory replay-last REPLAY_ARGS="-A $(REPLAY_ARGS)"

dev-replay-soak:: ## Watch and replay over and over for REPLAY_SOAK_SECONDS=600; a failure captures one anonymized sample
	$(PYTHON) tools/soak.py replay --duration $(REPLAY_SOAK_SECONDS) $(REPLAY_SOAK_ARGS)

# One real watch session, started by the one command it shows; taller than a frame, so that nothing scrolls.
dev-demo-gif:: ## Re-record the README's demo GIF: the job array demo in watch mode (needs asciinema 3 and agg)
	@mkdir -p artifacts/demo && \
	printf '%s\n' 'printf "$$ ./qtop -b demo_slurm_arrays -Gw\n"; sleep 1.5; (sleep 20; printf q) | ./qtop -b demo_slurm_arrays -Gw' > artifacts/demo/session.sh && \
	TERM=xterm-256color XDG_STATE_HOME=/tmp asciinema rec --headless --overwrite --quiet --window-size 166x56 --command "bash artifacts/demo/session.sh" artifacts/demo/qtop_demo.cast && \
	agg --theme asciinema --bold-is-bright --font-size 12 --last-frame-duration 1 artifacts/demo/qtop_demo.cast qtop_py/contrib/qtop_demo.gif

ci-nightly-properties:: ## Run the extended 1,000-example Hypothesis profile
	HYPOTHESIS_PROFILE=nightly $(MAKE) dev-property-test

ci-matrix-check:: ## Verify equivalent expanded nightly lanes on both providers
	$(PYTHON) -m pytest tests/test_ci_matrix.py $(PYTEST_ARGS)
