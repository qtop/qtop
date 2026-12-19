## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
##
## ci-kit: reusable CI targets for a Python project driven by make (see ci-kit/README.md).
## Include it from the project Makefile after setting KIT_PACKAGE, KIT_DIST and ATTEST_REPO;
## PYTHON and DIST_DIR come from the project, with the defaults below.

PYTHON ?= python3
DIST_DIR ?= dist
KIT_PACKAGE ?= $(error set KIT_PACKAGE=<importable package with __version__>)
KIT_DIST ?= $(error set KIT_DIST=<distribution name on PyPI>)
KIT_BUILD_REQUIREMENTS ?= requirements-build.txt

SBOM_DIR ?= artifacts/sbom
SBOM_VENV ?= build/sbom-venv
SBOM_TOOL_VENV ?= build/sbom-tool
BUILD_VENV ?= build/build-venv
ATTEST_REPO ?= $(error set ATTEST_REPO=<owner>/<repo>)
ATTEST_SIGNER ?= $(ATTEST_REPO)/.github/workflows/attest.yml
# ATTEST_SOURCE_REF=refs/tags/v<version> also binds each attestation to its release tag.
ATTEST_SOURCE_REF ?=
ATTEST_CHECKS = --repo "$(ATTEST_REPO)" --signer-workflow "$(ATTEST_SIGNER)" --deny-self-hosted-runners $(if $(ATTEST_SOURCE_REF),--source-ref "$(ATTEST_SOURCE_REF)")
CYCLONEDX_BOM ?= cyclonedx-bom==9.0.0

# Only the hash-checked build set, in a fresh venv: no CI tool shares the interpreter that writes dist/.
build-deps::
	$(PYTHON) -m venv --clear "$(BUILD_VENV)"
	"$(BUILD_VENV)/bin/python" -m pip install --disable-pip-version-check -q --require-hashes --only-binary=:all: -r $(KIT_BUILD_REQUIREMENTS)

build:: build-deps ## Build source and wheel distributions with only the hash-pinned build set (Python 3.12+)
	"$(BUILD_VENV)/bin/python" -m build --no-isolation --outdir "$(DIST_DIR)"

# The generator lives in its own venv, so neither scanned environment lists it.
# Wheels only: a dependency's sdist is never compiled here. lxml 6.2.1 once reached PyPI as an sdist minutes
# before its wheels, mid-release; pip then tried to build it and failed. Now it takes the newest wheel.
sbom-tool::
	$(PYTHON) -m venv "$(SBOM_TOOL_VENV)"
	"$(SBOM_TOOL_VENV)/bin/python" -m pip install --disable-pip-version-check -q --only-binary=:all: $(CYCLONEDX_BOM)

# The release SBOM inventories the built wheel installed alone, as users get it.
# --no-index with --find-links keeps local paths out and yields the pkg:pypi purl.
# Not --output-reproducible: actions/attest-sbom accepts CycloneDX only with a serialNumber.
sbom:: sbom-tool ## Write a CycloneDX SBOM of the wheel in DIST_DIR (run build first)
	$(PYTHON) -m venv --clear "$(SBOM_VENV)"
	VERSION="$$($(PYTHON) -c 'from $(KIT_PACKAGE) import __version__; print(__version__)')"; \
	"$(SBOM_VENV)/bin/python" -m pip install --disable-pip-version-check --no-index --find-links "$(DIST_DIR)" "$(KIT_DIST)==$$VERSION"
	"$(SBOM_VENV)/bin/python" -m pip uninstall --disable-pip-version-check -y pip
	@mkdir -p $(SBOM_DIR)
	"$(SBOM_TOOL_VENV)/bin/python" -m cyclonedx_py environment --mc-type application \
		--output-format JSON --output-file "$(SBOM_DIR)/$(KIT_DIST).cdx.json" "$(SBOM_VENV)/bin/python"
	@echo "wrote $(SBOM_DIR)/$(KIT_DIST).cdx.json"

sbom-ci:: sbom-tool ## Write a CycloneDX SBOM of the build environment (run build or build-deps first)
	@mkdir -p $(SBOM_DIR)
	"$(SBOM_TOOL_VENV)/bin/python" -m cyclonedx_py environment --output-reproducible --output-format JSON \
		--output-file "$(SBOM_DIR)/ci.cdx.json" "$(BUILD_VENV)/bin/python"
	@echo "wrote $(SBOM_DIR)/ci.cdx.json"

# Consumers run this on downloaded release files; the release workflow runs it right after attesting.
verify-attestations:: ## Verify GitHub provenance and SBOM attestations of each DIST_DIR wheel/sdist (needs gh)
	for artifact in "$(DIST_DIR)"/*.whl "$(DIST_DIR)"/*.tar.gz; do \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) || exit 1; \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--predicate-type https://cyclonedx.org/bom > /dev/null || exit 1; \
	done

# Air-gapped sites: DIST_DIR holds the release files, both .intoto.jsonl bundles and trusted_root.jsonl.
verify-attestations-offline:: ## Verify DIST_DIR wheel/sdist against release bundles and a saved trusted root, offline
	for artifact in "$(DIST_DIR)"/*.whl "$(DIST_DIR)"/*.tar.gz; do \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--bundle "$(DIST_DIR)/$(KIT_DIST)-provenance.intoto.jsonl" --custom-trusted-root "$(DIST_DIR)/trusted_root.jsonl" || exit 1; \
		gh attestation verify "$$artifact" $(ATTEST_CHECKS) \
			--bundle "$(DIST_DIR)/$(KIT_DIST)-sbom.intoto.jsonl" --custom-trusted-root "$(DIST_DIR)/trusted_root.jsonl" \
			--predicate-type https://cyclonedx.org/bom > /dev/null || exit 1; \
	done

# A release tag must be v<__version__>; RELEASE_TAG comes from the environment.
release-tag-check:: ## Fail unless RELEASE_TAG is v<package version>
	@test -n "$$RELEASE_TAG" || { echo "RELEASE_TAG is not set"; exit 1; }
	@VERSION="$$($(PYTHON) -c 'from $(KIT_PACKAGE) import __version__; print(__version__)')"; \
	test "$$RELEASE_TAG" = "v$$VERSION" || { \
		echo "Release tag $$RELEASE_TAG does not match package version $$VERSION"; exit 1; }; \
	echo "Release tag $$RELEASE_TAG matches $(KIT_DIST) $$VERSION"

# BASELINE: one prebuilt CI image, pinned as tag@digest in every BASELINE_CONSUMERS file, bumped by hand.
BASELINE_IMAGE ?=
BASELINE_CONSUMERS ?=
BASELINE_RE = $(subst .,\.,$(BASELINE_IMAGE))
BASELINE_PINNED = $(shell grep -ho '$(BASELINE_RE)[^ ]*' $(BASELINE_CONSUMERS) | sort -u)
DOCKER ?= docker
# baseline-pin adopts only a build that BASELINE_SIGNER attested; BASELINE_ATTESTED=no for older, unattested builds.
BASELINE_ATTESTED ?= yes
BASELINE_SIGNER ?= $(ATTEST_REPO)/.github/workflows/baseline-image.yml

baseline-pin:: ## Pin all BASELINE_CONSUMERS to BASELINE=<BASELINE_IMAGE>:YYYYMMDD-HHMM@sha256:<digest>
	@echo '$(BASELINE)' | grep -Eqx '$(BASELINE_RE):[0-9]{8}-[0-9]{4}@sha256:[0-9a-f]{64}' || { echo 'BASELINE= needs a tag@digest from a baseline-image run' >&2; exit 2; }
	test '$(BASELINE_ATTESTED)' = no || gh attestation verify 'oci://$(BASELINE)' --repo '$(ATTEST_REPO)' --deny-self-hosted-runners \
		--signer-workflow '$(BASELINE_SIGNER)' > /dev/null
	for f in $(BASELINE_CONSUMERS); do sed 's|$(BASELINE_RE)[^ ]*|$(BASELINE)|' "$$f" > "$$f.tmp" && mv "$$f.tmp" "$$f" || exit 1; done

# Writes the image's RPM manifest (NEVRA) to build/baseline-rpms.txt, diffs it against the pinned image,
# and fails on AlmaLinux security advisories still pending in it. The digest is immutable, so this re-derives any record.
baseline-check:: ## RPM manifest, changes and pending security advisories of BASELINE= (default: the pinned image)
	@mkdir -p build
	$(DOCKER) run --rm $(or $(BASELINE),$(BASELINE_PINNED)) rpm -qa --qf '%{NEVRA}\n' | sort > build/baseline-rpms.txt
	@test -s build/baseline-rpms.txt && echo "$$(wc -l < build/baseline-rpms.txt) RPMs: build/baseline-rpms.txt"
	-@test -z '$(BASELINE)' || $(DOCKER) run --rm $(BASELINE_PINNED) rpm -qa --qf '%{NEVRA}\n' | sort | diff - build/baseline-rpms.txt
	$(DOCKER) run --rm --user 0 $(or $(BASELINE),$(BASELINE_PINNED)) dnf -q --disablerepo='extras*' updateinfo list --security > build/baseline-advisories.txt
	@cat build/baseline-advisories.txt; test ! -s build/baseline-advisories.txt

# Never fails and prints only allowlisted variables, so no token reaches a CI log.
debug-info:: ## Print the job's host, OS, tools and CI identity, to diagnose runner problems
	-@date -u +'%Y-%m-%dT%H:%M:%SZ'; uname -a; echo "uid $$(id -u) gid $$(id -g)"
	-@sed -n 's/^PRETTY_NAME=//p' /etc/os-release 2>/dev/null || true
	-@for tool in "$(PYTHON)" make git docker podman; do printf '%s: ' "$$tool"; \
		if command -v $$tool > /dev/null 2>&1; then $$tool --version 2>&1 | head -1; else echo missing; fi; done
	-@nproc 2>/dev/null; df -h . 2>/dev/null | tail -1; free -h 2>/dev/null | sed -n 2p
	-@env | grep -E '^(GITHUB_(EVENT_NAME|REF|SHA|RUN_ID|RUN_ATTEMPT|WORKFLOW|JOB)|RUNNER_(OS|ARCH|NAME|ENVIRONMENT)|ImageOS|ImageVersion|CI_(JOB_(ID|NAME|IMAGE)|PIPELINE_SOURCE|COMMIT_SHA|COMMIT_REF_NAME|RUNNER_(DESCRIPTION|EXECUTABLE_ARCH)))=' | sort
