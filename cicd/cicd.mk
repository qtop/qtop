## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
##
## Build, SBOM, attestation, release and baseline-image targets. The code in this folder names no project,
## so that it can move to a repository of its own. Include this from the project's Makefile after setting
## CICD_PACKAGE (the importable package with __version__), CICD_DIST (its name on PyPI), CICD_VERSION_FILES
## (the files that hold the version, the package's first; {version} stands for it in a name),
## CICD_FIRST_RELEASE (older versions have no tag), CICD_REPO (<owner>/<repo>), BASELINE_IMAGE and
## BASELINE_CONSUMERS (the files that pin it), CICD_PIP (the pinned pip==<version>) and CICD_AS_OF (tools
## are installed only from files PyPI had by then). CICD_MIRROR, a Git URL, is optional: main is pushed there too.

CICD_DIR := $(patsubst %/,%,$(dir $(lastword $(MAKEFILE_LIST))))
SBOM_DIR ?= artifacts/sbom
SBOM_VENV ?= build/sbom-venv
SBOM_TOOL_VENV ?= build/sbom-tool
BUILD_VENV ?= build/build-venv
# The timestamps in the wheel and the sdist are the commit's, so a rebuild is byte-identical; empty (build time) outside git.
SOURCE_DATE_EPOCH ?= $(shell git log -1 --format=%ct 2>/dev/null)
ATTEST_SIGNER ?= $(CICD_REPO)/.github/workflows/attest.yml
# ATTEST_SOURCE_REF=refs/tags/v<version> also binds each attestation to its release tag.
ATTEST_SOURCE_REF ?=
ATTEST_CHECKS = --repo "$(CICD_REPO)" --signer-workflow "$(ATTEST_SIGNER)" --deny-self-hosted-runners $(if $(ATTEST_SOURCE_REF),--source-ref "$(ATTEST_SOURCE_REF)")

# Only the hash-checked build set, in a fresh venv: no CI tool shares the interpreter that writes dist/.
build-deps::
	$(PYTHON) -m venv --clear "$(BUILD_VENV)"
	"$(BUILD_VENV)/bin/python" -m pip install --disable-pip-version-check -q --require-hashes --only-binary=:all: -r requirements-build.txt

build:: build-deps ## Build source and wheel distributions with only the hash-pinned build set (Python 3.12+)
	$(if $(SOURCE_DATE_EPOCH),SOURCE_DATE_EPOCH="$(SOURCE_DATE_EPOCH)") "$(BUILD_VENV)/bin/python" -m build --no-isolation --outdir "$(DIST_DIR)"
	$(if $(SOURCE_DATE_EPOCH),VERSION="$$($(PYTHON) -c 'from $(CICD_PACKAGE) import __version__; print(__version__)')"; \
	"$(BUILD_VENV)/bin/python" $(CICD_DIR)/cd/repack_sdist.py "$(DIST_DIR)/$(CICD_DIST)-$$VERSION.tar.gz" "$(SOURCE_DATE_EPOCH)")

cd-rebuild-check:: ## Rebuild the DIST_DIR wheel and sdist from this commit and fail unless they are byte-identical
	$(MAKE) build DIST_DIR=build/rebuild
	for file in "$(DIST_DIR)"/*.whl "$(DIST_DIR)"/*.tar.gz; do cmp "$$file" "build/rebuild/$${file##*/}" || exit 1; done
	@echo "cd-rebuild-check: the wheel and the sdist are reproducible"

# The generator lives in its own venv, so neither scanned environment lists it.
# Wheels only: a dependency's sdist is never compiled here. lxml 6.2.1 once reached PyPI as an sdist minutes
# before its wheels, mid-release; pip then tried to build it and failed. Dependencies are pinned too, so an upload cannot change the set.
cd-sbom-tool::
	$(PYTHON) -m venv "$(SBOM_TOOL_VENV)"
	"$(SBOM_TOOL_VENV)/bin/python" -m pip install --disable-pip-version-check -q "$(CICD_PIP)"
	"$(SBOM_TOOL_VENV)/bin/python" -m pip install --disable-pip-version-check -q --only-binary=:all: --uploaded-prior-to "$(CICD_AS_OF)" --no-deps -r $(CICD_DIR)/ci/requirements-sbom.txt

# The release SBOM inventories the built wheel installed alone, as users get it.
# --no-index with --find-links keeps local paths out and yields the pkg:pypi purl.
# Not --output-reproducible: actions/attest accepts CycloneDX only with a serialNumber.
cd-sbom:: cd-sbom-tool ## Write a CycloneDX SBOM of the wheel in DIST_DIR (run build first)
	$(PYTHON) -m venv --clear "$(SBOM_VENV)"
	VERSION="$$($(PYTHON) -c 'from $(CICD_PACKAGE) import __version__; print(__version__)')"; \
	"$(SBOM_VENV)/bin/python" -m pip install --disable-pip-version-check --no-index --find-links "$(DIST_DIR)" "$(CICD_DIST)==$$VERSION"
	"$(SBOM_VENV)/bin/python" -m pip uninstall --disable-pip-version-check -y pip
	@mkdir -p $(SBOM_DIR)
	"$(SBOM_TOOL_VENV)/bin/python" -m cyclonedx_py environment --mc-type application \
		--output-format JSON --output-file "$(SBOM_DIR)/$(CICD_DIST).cdx.json" "$(SBOM_VENV)/bin/python"
	@echo "wrote $(SBOM_DIR)/$(CICD_DIST).cdx.json"

cd-sbom-build:: cd-sbom-tool ## Write a CycloneDX SBOM of the build environment (run build or build-deps first)
	@mkdir -p $(SBOM_DIR)
	"$(SBOM_TOOL_VENV)/bin/python" -m cyclonedx_py environment --output-reproducible --output-format JSON \
		--output-file "$(SBOM_DIR)/ci.cdx.json" "$(BUILD_VENV)/bin/python"
	@echo "wrote $(SBOM_DIR)/ci.cdx.json"

# Consumers run this on downloaded release files; release.yml runs it before the upload to PyPI.
cd-verify-attestations:: ## Verify GitHub provenance and SBOM attestations of each DIST_DIR wheel/sdist (needs gh)
	for artifact in "$(DIST_DIR)"/*.whl "$(DIST_DIR)"/*.tar.gz; do \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) || exit 1; \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--predicate-type https://cyclonedx.org/bom > /dev/null || exit 1; \
	done

# Air-gapped sites: DIST_DIR holds the release files, both .intoto.jsonl bundles and trusted_root.jsonl.
cd-verify-attestations-offline:: ## Verify DIST_DIR wheel/sdist against release bundles and a saved trusted root, offline
	for artifact in "$(DIST_DIR)"/*.whl "$(DIST_DIR)"/*.tar.gz; do \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--bundle "$(DIST_DIR)/$(CICD_DIST)-provenance.intoto.jsonl" --custom-trusted-root "$(DIST_DIR)/trusted_root.jsonl" || exit 1; \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--bundle "$(DIST_DIR)/$(CICD_DIST)-sbom.intoto.jsonl" --custom-trusted-root "$(DIST_DIR)/trusted_root.jsonl" \
			--predicate-type https://cyclonedx.org/bom > /dev/null || exit 1; \
	done

# A release tag must be v<__version__>.
# RELEASE_TAG comes from the environment.
cd-release-tag-check:: ## Fail unless RELEASE_TAG is v<package version>
	@test -n "$$RELEASE_TAG" || { echo "RELEASE_TAG is not set"; exit 1; }
	@VERSION="$$($(PYTHON) -c 'from $(CICD_PACKAGE) import __version__; print(__version__)')"; \
	test "$$RELEASE_TAG" = "v$$VERSION" || { \
		echo "Release tag $$RELEASE_TAG does not match package version $$VERSION"; exit 1; }; \
	echo "Release tag $$RELEASE_TAG matches $(CICD_DIST) $$VERSION"

# Non-blocking for now: reports CHANGELOG/tag drift from local tags (git fetch --tags first); not in pre-pr or CI.
cd-release-prepare:: ## Preview the version files and CHANGELOG of the branch's YYYYMMDD; WRITE=1 edits them, never commits
	$(PYTHON) $(CICD_DIR)/cd/prepare_release.py $(if $(WRITE),--write) $(RELEASE_PREPARE_ARGS) $(CICD_VERSION_FILES)

cd-release-audit:: ## Report CHANGELOG headings, tags and tagged versions that disagree
	$(PYTHON) $(CICD_DIR)/cd/release_audit.py --package "$(CICD_PACKAGE)" --since "$(CICD_FIRST_RELEASE)" $(RELEASE_AUDIT_ARGS)

# Run it in a terminal, after the release PR merges: GPG asks for the passphrase there.
RELEASE_REPO ?= https://github.com/$(CICD_REPO).git
RELEASE_ENV = CHECK="$(CHECK)" COMMIT="$(COMMIT)" REPO="$(CICD_REPO)" RELEASE_REPO="$(RELEASE_REPO)" PACKAGE="$(CICD_PACKAGE)" DIST="$(CICD_DIST)"
cd-release-sign:: ## Sign v<version> on CICD_REPO's develop, as a new local tag (CHECK=1 only shows it, COMMIT=<sha> picks another)
	@$(RELEASE_ENV) sh $(CICD_DIR)/cd/release_sign.sh

cd-release:: ## As cd-release-sign, but only once CI has passed there, and push the tag: that starts the release run
	@PUSH=1 $(RELEASE_ENV) sh $(CICD_DIR)/cd/release_sign.sh

cd-release-finish:: ## Publish the draft after asking, wait for PyPI, then move main to it, on CICD_MIRROR too (TAG=<tag> picks another)
	@TAG="$(TAG)" MIRROR="$(CICD_MIRROR)" $(RELEASE_ENV) sh $(CICD_DIR)/cd/release_finish.sh

# Read-only; RELEASE_NOTES_ARGS e.g. --pr 632 --theme "Query filters" (gh reads the PR titles).
cd-release-notes:: ## Print the GitHub release notes of the latest CHANGELOG version
	$(PYTHON) $(CICD_DIR)/cd/release_notes.py --repo "$(CICD_REPO)" $(RELEASE_NOTES_ARGS)

BASELINE_SOURCE ?= https://github.com/$(CICD_REPO)
BASELINE_RE = $(subst .,\.,$(BASELINE_IMAGE))
BASELINE_PINNED = $(shell grep -ho '$(BASELINE_RE)[^ ]*' $(BASELINE_CONSUMERS) | sort -u)
DOCKER ?= docker
# ci-baseline-pin adopts only a build that baseline-image.yml attested; BASELINE_ATTESTED=no for older, unattested builds.
BASELINE_ATTESTED ?= yes

ci-baseline-pin:: ## Pin all BASELINE consumers to BASELINE=<BASELINE_IMAGE>:YYYYMMDD-HHMM@sha256:<digest>
	@echo '$(BASELINE)' | grep -Eqx '$(BASELINE_RE):[0-9]{8}-[0-9]{4}@sha256:[0-9a-f]{64}' || { echo 'BASELINE= needs a tag@digest from a baseline-image run' >&2; exit 2; }
	test '$(BASELINE_ATTESTED)' = no || gh attestation verify 'oci://$(BASELINE)' --repo '$(CICD_REPO)' --deny-self-hosted-runners \
		--signer-workflow '$(CICD_REPO)/.github/workflows/baseline-image.yml' > /dev/null
	for f in $(BASELINE_CONSUMERS); do sed 's|$(BASELINE_RE)[^ ]*|$(BASELINE)|' "$$f" > "$$f.tmp" && mv "$$f.tmp" "$$f" || exit 1; done

ci-baseline-build:: ## Build the baseline image as BASELINE=<name>:<tag>; labels name BASELINE_SOURCE and the commit
	@test -n '$(BASELINE)' || { echo 'BASELINE=<name>:<tag> names the image to build' >&2; exit 2; }
	$(DOCKER) build --pull -t '$(BASELINE)' \
		--label "org.opencontainers.image.source=$(BASELINE_SOURCE)" \
		--label "org.opencontainers.image.revision=$$(git rev-parse HEAD)" \
		--label "org.opencontainers.image.created=$$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
		--label "org.opencontainers.image.base.name=$$(sed -n 's/^FROM //p' $(CICD_DIR)/ci/baseline/Dockerfile)" \
		$(CICD_DIR)/ci/baseline

# Writes the image's RPM manifest (NEVRA) to build/baseline-rpms.txt, diffs it against the pinned image,
# and fails on AlmaLinux security advisories still pending in it. The digest is immutable, so this re-derives any record.
ci-baseline-check:: ## RPM manifest, changes and pending security advisories of BASELINE= (default: the pinned image)
	@mkdir -p build
	$(DOCKER) run --rm $(or $(BASELINE),$(BASELINE_PINNED)) rpm -qa --qf '%{NEVRA}\n' | sort > build/baseline-rpms.txt
	@test -s build/baseline-rpms.txt && echo "$$(wc -l < build/baseline-rpms.txt) RPMs: build/baseline-rpms.txt"
	-@test -z '$(BASELINE)' || $(DOCKER) run --rm $(BASELINE_PINNED) rpm -qa --qf '%{NEVRA}\n' | sort | diff - build/baseline-rpms.txt
	$(DOCKER) run --rm --user 0 $(or $(BASELINE),$(BASELINE_PINNED)) dnf -q --disablerepo='extras*' updateinfo list --security > build/baseline-advisories.txt
	@cat build/baseline-advisories.txt; test ! -s build/baseline-advisories.txt

# Never fails and prints only allowlisted variables, so no token reaches a CI log.
ci-debug-info:: ## Print the job's host, OS, tools and CI identity, to diagnose runner problems
	-@date -u +'%Y-%m-%dT%H:%M:%SZ'; uname -a; echo "uid $$(id -u) gid $$(id -g)"
	-@sed -n 's/^PRETTY_NAME=//p' /etc/os-release 2>/dev/null || true
	-@for tool in "$(PYTHON)" make git docker podman; do printf '%s: ' "$$tool"; \
		if command -v $$tool > /dev/null 2>&1; then $$tool --version 2>&1 | head -1; else echo missing; fi; done
	-@nproc 2>/dev/null; df -h . 2>/dev/null | tail -1; free -h 2>/dev/null | sed -n 2p
	-@env | grep -E '^(GITHUB_(EVENT_NAME|REF|SHA|RUN_ID|RUN_ATTEMPT|WORKFLOW|JOB)|RUNNER_(OS|ARCH|NAME|ENVIRONMENT)|ImageOS|ImageVersion|CI_(JOB_(ID|NAME|IMAGE)|PIPELINE_SOURCE|COMMIT_SHA|COMMIT_REF_NAME|RUNNER_(DESCRIPTION|EXECUTABLE_ARCH)))=' | sort
