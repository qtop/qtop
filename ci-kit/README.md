# ci-kit

Reusable CI building blocks for a Python project whose CI calls `make`. qtop is
the first consumer; nothing in `ci-kit/` names qtop, so the directory can move to
its own repository unchanged (see "Extraction" below).

## Use

Set the project values, then include the fragment from the project `Makefile`:

```make
KIT_PACKAGE = mypkg            # importable package that defines __version__
KIT_DIST = mypkg               # distribution name (wheel, sdist, PyPI)
ATTEST_REPO ?= owner/repo      # GitHub repository whose workflows sign releases
BASELINE_IMAGE = ghcr.io/owner/repo-baseline      # optional prebuilt CI image
BASELINE_CONSUMERS = .github/workflows/build.yml  # files that pin it
include ci-kit/kit.mk
```

`PYTHON` (default `python3`) and `DIST_DIR` (default `dist`) come from the
project when it sets them. `make help` lists the kit's targets with the
project's own.

| Target | What it does |
|---|---|
| `build` | Builds sdist and wheel in a fresh venv holding only the hash-pinned `KIT_BUILD_REQUIREMENTS` (default `requirements-build.txt`) |
| `sbom`, `sbom-ci` | CycloneDX SBOMs of the wheel installed alone, and of the build venv; the generator runs from its own venv |
| `verify-attestations`, `verify-attestations-offline` | Checks GitHub provenance and SBOM attestations of `DIST_DIR`: signer `ATTEST_SIGNER`, GitHub-hosted runners only, and `ATTEST_SOURCE_REF` when set |
| `release-tag-check` | Fails unless `RELEASE_TAG` is `v<KIT_PACKAGE.__version__>` |
| `baseline-pin`, `baseline-check` | Adopts a prebuilt CI image by `tag@digest` in every `BASELINE_CONSUMERS` file after verifying its attestation; reports its RPMs and pending security advisories |
| `debug-info` | Prints host, OS, tool versions and allowlisted CI variables; never fails, never prints a token |

`scripts/matrix_lane.sh FAMILY PKGS PYBIN TARGET` runs one distro x interpreter
lane in a bare container (apt, dnf, zypper, pacman), with a venv where the distro
forbids pip, and calls make with retries (`scripts/retry.sh`). `TARGET=ci` runs
`LANE_CI_TARGETS` (default `ci-deps nightly-ci`), `TARGET=compat-py36` runs
`LANE_LEGACY_TARGETS` (default `compat-py36`). GitHub and GitLab matrices call it
the same way.

## Design rules

- POSIX `sh` and GNU make 3.81 (the macOS default); no Python beyond the
  project's `PYTHON`, so the kit runs in minimal CI images.
- Every tool runs from a venv of its own, pinned; nothing is installed into the
  interpreter that builds the release.
- Defaults that would be wrong for another project are `$(error ...)`, not
  qtop's values.

## Extraction

1. **Repository.** `git subtree split --prefix=ci-kit` keeps this history; the
   new repository tags releases, and projects vendor it with `git subtree` or
   pin it as a submodule at a tag.
2. **GitHub reusable workflows.** `.github/workflows/attest.yml` already takes
   the distribution name and the build's digests as inputs and names no project,
   so it moves to the kit repository's `.github/workflows/` as is; callers pin it
   by commit SHA, and their Makefile must include `kit.mk` (it runs
   `make verify-attestations`). Signing then happens in a repository the caller
   cannot edit, the slsa-github-generator arrangement; consumers verify
   `--signer-workflow <kit-owner>/ci-kit/.github/workflows/attest.yml`. The
   `build` and `verify` jobs can follow with inputs for the Python version and
   verify targets; keep the PyPI `publish` job in the caller, whose workflow
   file is the trusted publisher PyPI checks.
3. **GitLab CI/CD components.** The same jobs as `templates/*.yml` with
   `spec: inputs:`, included with `include: component:` and a version.
4. **Generic Python tools.** `tools/release_notes.py`, `tools/changelog.py`,
   `tools/check_commits.py` and `tools/changed_tests.py` name qtop only through
   the package path or repository slug, but qtop-specific tools import
   `changelog.py`; they move as one package (an importable name such as
   `ci_kit`) once those become arguments.
