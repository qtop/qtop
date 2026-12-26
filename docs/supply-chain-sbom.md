# SBOMs and verifiable supply-chain artifacts

Repository configuration reviewed on 2026-11-02. This checklist records
implemented tooling separately from proposed work; it does not verify external
service settings.

## Progress checklist

- [x] Version-pin direct CI requirements in `requirements-ci.txt` and commit-pin
  actions in `.github/workflows/`.
- [x] Provide `make ci-license-report` and a GitLab job publishing its reports.
  This is a license inventory, not an SBOM or provenance attestation.
- [x] Prepare tokenless PyPI Trusted Publishing in
  `.github/workflows/release.yml`.
- [ ] Confirm the maintainer-managed `pypi` environment, trusted publisher and
  successful publication. Workflow configuration alone does not establish these.
- [x] Generate the release-package SBOM (`make cd-sbom`, CycloneDX JSON) and attest
  it to the release distributions in `.github/workflows/attest.yml`.
- [x] Generate a separately scoped CI/build-environment SBOM (`make cd-sbom-build`).
- [x] Run both SBOM targets on every PR build (GitHub and GitLab) and attach the
  SBOMs and attestation bundles to each GitHub release.
- [x] Configure GitHub build provenance for `dist/*` and document consumer
  verification (Phase 3).
- [x] Confirm attestations on the first published release: v0.9.20261120
  published provenance and SBOM attestations and attached both SBOMs and bundles.
- [ ] Produce SBOMit inputs: per-step in-toto attestations and a signed policy
  (see "SBOMit readiness" below).
- [ ] Hash-lock the complete CI toolchain (Phase 3).

The 2026-10-06 Scorecard snapshot is historical evidence, not current publication
or signing status. Recheck Packaging and Signed-Releases after release changes.

## Phase 1 -- inventory and SBOMs

qtop declares no required third-party runtime packages; `ujson` is an optional
accelerator. A package SBOM does not automatically inventory the Python
interpreter, operating system or optional packages installed at an HPC site.
Keep these inventories separate:

| Inventory | Scope |
|---|---|
| Release package | qtop installed from the exact built wheel in a clean environment |
| Build and CI | Packages actually installed in the build or validation environment |
| Deployment | Interpreter, system libraries and optional packages at the installation site |

The smallest implementation is a shared optional Makefile target, called by both
forges, that generates and validates CycloneDX JSON and uploads it alongside
`dist/`. Keep the generator pinned in a separate modern-Python tooling environment;
it must not become a qtop runtime dependency or pollute the environment scanned.

[CycloneDX Python](https://cyclonedx-bom-tool.readthedocs.io/en/latest/usage.html)
accepts environments and dependency manifests, not wheel/sdist files directly.
After installing the built wheel into a clean environment, the scan command is:

```sh
# Run from the separate environment containing the pinned generator.
cyclonedx-py environment /path/to/release-venv/bin/python \
  --output-format JSON --output-file artifacts/sbom/release.cdx.json
cyclonedx-py environment /path/to/ci-venv/bin/python \
  --output-format JSON --output-file artifacts/sbom/ci.cdx.json
```

`make cd-sbom` implements the release-package row: after `make build`, it installs
the wheel from `DIST_DIR` alone into `build/sbom-venv` (`--no-index
--find-links`, so no local paths enter the SBOM and the component gets its
`pkg:pypi` purl), removes the bootstrap `pip`, and writes the validated
CycloneDX 1.6 file `artifacts/sbom/qtop.cdx.json` with the pinned
`cyclonedx-bom` (`cicd/ci/requirements-sbom.txt`). It is not `--output-reproducible`:
`actions/attest` accepts CycloneDX only with the `serialNumber` that option
omits, as the failed first v0.9.20261119 release run showed. The generator version is recorded in
the SBOM metadata; the wheel digest is bound by the attestation subject. This
installed-wheel scan does not inventory every file in the sdist. `make cd-sbom-build` implements the build row: it scans the hash-pinned build venv
that `make build` writes `dist/` with (`build/build-venv`) into
`artifacts/sbom/ci.cdx.json`; CI tools are not in it. Both targets run the generator
from its own `build/sbom-tool` venv, so neither inventory lists it. `make
cd-validated-build` (behind `ci-github-build` and `ci-gitlab-build`) runs both after
`cd-release-check`, so every PR build exercises them and keeps them as artifacts
(`qtop-sbom` on GitHub, `artifacts/sbom/` on GitLab). The deployment row stays
with each site.

Publish the inventories with CI build artifacts and, for releases, with the exact
release distributions. GitLab's native dependency-scanning reports are an
alternative subject to project eligibility; they do not replace release-package
inventory. Add SPDX only if a consumer needs it, rather than maintaining two
formats immediately.

## Phase 2 -- provenance and publication

1. **GitHub provenance:** use the current
   [artifact-attestation integration](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations)
   with an action pinned to a reviewed commit, binding provenance to the exact
   `dist/*` files. This requires `contents: read`, `id-token: write` and
   `attestations: write` in the generating job. The `attest` job of the
   reusable `.github/workflows/attest.yml` runs
   `actions/attest-build-provenance` and `actions/attest` (for the SBOM) over `dist/*`,
   commit-pinned, once the digests match those its `build` and `verify`
   jobs recorded (docs/ci-structure.md). Both produce in-toto
   statements signed through Sigstore with the workflow's OIDC identity.
   `make cd-verify-attestations` then checks both, as a consumer would, before
   PyPI publishing. A separate `release-assets` job, the only one with
   `contents: write`, attaches the distributions, `qtop.cdx.json`, `ci.cdx.json`,
   `qtop-provenance.intoto.jsonl`, `qtop-sbom.intoto.jsonl` and the
   `cd-release-check` report `qtop-release-evidence.json` to the draft release;
   `release.yml` verifies the attestations again before the upload to PyPI.
2. **GitLab provenance:** enable
   [runner artifact provenance metadata](https://docs.gitlab.com/ci/runners/configure_runners/#artifact-provenance-metadata)
   with `RUNNER_GENERATE_ARTIFACTS_METADATA: "true"`. Its JSON statement is
   provenance metadata; the flag alone does not establish cryptographic signing
   or equivalence to GitHub's signed attestations.
3. **PyPI:** confirm the prepared Trusted Publishing workflow works with the
   maintainer-managed publisher/environment settings. Publishing authentication
   and consumer verification of distributions are separate controls.
4. **Additional signing:** consider keyless blob signing only if consumers need
   a verification path beyond the chosen attestations. Avoid introducing two
   signing systems before documenting one working verification recipe.

See [OpenSSF readiness](openssf-readiness.md) for related metadata and assessments.

## SLSA Build Level 3

Releases after 0.9.20261216 are built to meet [SLSA v1.2 Build L3](https://slsa.dev/spec/v1.2/build-requirements),
by the route GitHub documents: a reusable workflow that builds and signs. This is a self-assessment, not a
certification.

| Requirement | How |
|---|---|
| Provenance exists, is authentic and distributed | Sigstore-signed provenance for each wheel and sdist, on GitHub and attached to the release |
| Hosted, isolated build | GitHub-hosted runners, a new one per job; `--deny-self-hosted-runners` when verifying; no build cache |
| Unforgeable provenance | only `attest.yml`'s `attest` job can sign; it runs no project code and accepts only the digests of `build` |

It covers how the files are built, not the source: who may tag, review and merge is set on GitHub, and no level
of the Source track that SLSA v1.2 adds is claimed.
Earlier releases were signed too, but built outside the signing workflow.

## Phase 3 -- consumption and enforcement

- [x] Test this verification recipe against the first attested release
  (v0.9.20261120: the wheel and sdist downloaded from PyPI pass
  `make cd-verify-attestations`):

  ```sh
  gh attestation verify qtop-<version>-py3-none-any.whl --repo qtop/qtop \
    --signer-workflow qtop/qtop/.github/workflows/attest.yml \
    --deny-self-hosted-runners --source-ref refs/tags/v<version>
  gh attestation verify qtop-<version>-py3-none-any.whl --repo qtop/qtop \
    --predicate-type https://cyclonedx.org/bom --format json \
    --jq '.[].verificationResult.statement.predicate'
  ```

  Releases up to 0.9.20261209 were signed by `release.yml` itself: verify them
  with `--signer-workflow qtop/qtop/.github/workflows/release.yml` (in make,
  `ATTEST_SIGNER=qtop/qtop/.github/workflows/release.yml`).

  The first checks build provenance; the second checks and prints the attested
  SBOM, also attached to the release as `qtop.cdx.json`. With the release files
  in a directory, `make cd-verify-attestations DIST_DIR=<dir>` runs both checks for
  each file, rejecting signatures made on self-hosted runners; add
  `ATTEST_SOURCE_REF=refs/tags/v<version>` to also require the release tag, as
  the release workflow does on `dist/` right after attesting.
- [x] Document [offline verification](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/verify-attestations-offline).
  On a connected machine, download the release's `qtop-*.whl`/`.tar.gz` and the
  two `.intoto.jsonl` bundles into one directory, and save the Sigstore trusted
  root next to them:

  ```sh
  gh attestation trusted-root > trusted_root.jsonl
  ```

  Transfer the directory, then verify both attestations with no network access:

  ```sh
  make cd-verify-attestations-offline DIST_DIR=<dir>
  ```

  The target runs `gh attestation verify --bundle <dir>/qtop-*.intoto.jsonl
  --custom-trusted-root <dir>/trusted_root.jsonl` with the same repository and
  signer-workflow checks as the online recipe. Refresh the trusted root when
  Sigstore rotates keys; an old one rejects newer releases.
- [ ] Add platform-appropriate hash locks for all CI dependencies, including the
  separately pinned license-report and SBOM helpers and their transitive
  dependencies, and enforce them with `pip install --require-hashes`.
  Deferred on 2026-12-23: listing every PyPI file of each pin worked on all platforms
  tried, but added about 1200 lines of hashes to review. The build set, which makes
  what ships, is already locked (`requirements-build.txt`), and the CI and SBOM tools
  are pinned by version, dependencies included. When resuming:
  - find a form that keeps the hashes out of the hand-edited files, such as a
    generated lock file, that Dependabot can still update;
  - `uv pip compile --universal --generate-hashes` covers every platform in one file;
  - test the PyPy and wide nightly lanes, which were not tried.
- [ ] Compare SBOMs in reviews once generation is stable. Document expected
  differences between build tooling and shipped package inventories.

## SBOMit readiness

[SBOMit](https://sbomit.dev/) derives SBOMs from in-toto attestations of the
build; its specification is a 0.1.0 draft without conformance levels. The
release SBOM and attestations above are inputs it can use. Still missing:

- per-step attestations (checkout, dependency install, tests, build, SBOM), e.g.
  `witness run --step <name>` with keyless signing through the GitHub OIDC token;
- an in-toto layout (Witness policy) naming each step's allowed signer, signed by
  a maintainer- or KMS-held key: choosing that key is a maintainer decision;
- hash-locked CI requirements, so recorded materials are exact (Phase 3).

No container/registry inventory, new runtime dependencies or checked-in signing
keys are required by this plan. SBOMs describe inventory; they do not certify
that a release is vulnerability-free.
