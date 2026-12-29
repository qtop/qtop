# OpenSSF readiness

Progress checklist and badge references updated 2026-12-29. Keep security metadata and evidence small, public and
reusable across assessment tools; keep integrations outside qtop's runtime.

## Progress checklist

- [x] Add repository-scoped [Security Insights](security-insights.yml)
  using the released v2.2.0 schema and source-backed policy/evidence links.
- [x] Register qtop as [Best Practices project 16179](https://www.bestpractices.dev/projects/16179)
  and publish its dynamic README badge alongside Scorecard.
- [x] [CI] Maintain test, coverage, fixture, type and fuzz gates through the
  [shared contract](../ci-structure.md#the-makefile-contract).
- [x] Add the project-level Security Insights section, which names the maintainers of
  [MAINTAINERS.md](../../MAINTAINERS.md) as administrators (2026-12-23).
- [ ] Add pinned schema validation to the shared CI contract if this metadata
  becomes a required gate. Local validation is not marked `[CI]`.
- [x] Complete the Best Practices assessment: gold, all three levels
  at 100% (last changed 2026-11-03). It is a self-assessment.
- [ ] Complete an OSPS Baseline assessment and resolve or document gaps.
  - [x] Run a pinned, report-only Darnit audit (`make ci-osps-audit`, weekly
    `CI: OSPS baseline` workflow); see [OSPS Baseline audit](#osps-baseline-audit).
  - [x] Review its findings and record the outcome (2026-12-21, below).
  - [ ] Verify and record the seven controls Darnit leaves to manual checks.
  - [ ] Finish the baseline part of the Best Practices project: levels 1 and 2 are at 100%,
    level 3 at 71%.
- [x] Produce release SBOMs/provenance and document consumer verification.
  - [x] Configure SBOM generation, build provenance and SBOM attestations in
    the release workflow, with online and offline verification recipes; see
    [supply-chain plan](supply-chain-sbom.md).
  - [x] Confirm them on the first published release (v0.9.20261120).
- [x] Evaluate policy tooling against a chosen baseline and scoped permissions;
  see [Future integrations](#future-integrations).

## Security Insights

The [specification](https://security-insights.openssf.org/) discovers lowercase
`security-insights.yml` or `.yaml` at the root or forge directory. Use one
canonical file: it is in this folder, and the root links to it. The OpenSSF library and
scanner read it through GitHub's API, which follows the link; a raw download of the link
returns only its path, so the file's own `url` names this folder. Update its review dates
and evidence when practices change.
It names the administrators listed in [MAINTAINERS.md](../../MAINTAINERS.md); change
both together. Its rejection of
automated change requests follows [CONTRIBUTING.md](../../CONTRIBUTING.md);
human-reviewed AI-assisted contributions remain allowed.

Validate with [CUE](https://cuelang.org/docs/install/) and the
[released schema](https://github.com/ossf/security-insights/blob/v2.2.0/spec/schema.cue):

```sh
qtop_si_schema_dir=$(mktemp -d)
curl -fsSL https://raw.githubusercontent.com/ossf/security-insights/v2.2.0/spec/schema.cue \
  -o "$qtop_si_schema_dir/schema.cue"
cue vet -d '#SecurityInsights' "$qtop_si_schema_dir/schema.cue" docs/OpenSSF/security-insights.yml
```

Run from the repository root. Successful validation prints nothing. CUE is an
optional maintainer tool, not a qtop dependency. Schema validity checks structure;
maintainers must still verify the declarations. Do not use the evolving upstream
`main` schema as an implicit replacement for the declared release.

## Best Practices badge

The [badge application](https://www.bestpractices.dev/en) is a separate
registration/self-assessment service, not a GitHub Action to install. qtop is
registered as [project 16179](https://www.bestpractices.dev/projects/16179), and
the README uses its service-provided dynamic badge. On 2026-12-29 the
assessment stands at gold.

Use these starting points when reviewing the answers to the
[criteria](https://www.bestpractices.dev/en/criteria/0):

| Evidence area | Repository evidence |
|---|---|
| Purpose, install and usage | [README](../../README.md), [Quickstart](../quickstart.md), [user guide](../documentation.md) |
| License and contribution process | [LICENSE](../../LICENSE), [CONTRIBUTING](../../CONTRIBUTING.md), [Code of Conduct](../../CODE_OF_CONDUCT.md) |
| Vulnerability reporting | [SECURITY.md](../../SECURITY.md); confirm the private reporting channel works |
| Automated quality/security checks | [CI contract](../ci-structure.md), [security review](secure-coding-pyscg.md); retain revision-specific run evidence |
| Release and supply-chain gaps | [Roadmap](../ROADMAP.md), [supply-chain plan](supply-chain-sbom.md) |

The README badge points to the registered project:

```markdown
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/16179/badge)](https://www.bestpractices.dev/projects/16179)
```

The service badge reports actual progress; do not hard-code a passing status.

## OSPS Baseline audit

`make ci-osps-audit` installs pinned Darnit (`OSPS_TOOLS`, with zizmor for its
workflow checks) into a venv outside the checkout (`OSPS_VENV`), with their dependencies
as PyPI had them on `OSPS_AS_OF`, and runs `darnit audit --no-fail -o
json` on the checkout. Remediation is never invoked. The raw audit stays in
`build/` because its evidence includes command output such as the caller's
GitHub profile; `tools/osps_report.py` writes only each control's ID, level,
status and details to `artifacts/osps/osps-baseline.{json,md}`. The weekly
`CI: OSPS baseline` workflow runs it on the default branch with a read-only
workflow token and posts the Markdown to the job summary. It is not a gate.

Run it on the default branch: branch-protection controls inspect the
checked-out branch, so a feature branch reports them as failing. Darnit needs
Python 3.11+ and its tree-sitter wheels (Linux x86-64/aarch64, macOS arm64,
Windows). It warns that its plugins "failed verification but will be loaded
anyway": plugin signatures are not checked, which is acceptable only because
the audit reads and reports.

First local run (2026-11-20, Darnit 0.1.1, OSPS v2026.02.19, feature branch):
66 controls, 49 pass, 13 fail, 4 warn. Level 1 had no failures beyond the
branch-protection controls, which need a default-branch run to judge, and two
controls that need manual verification. The level 2-3 failures are document
patterns Darnit could not find, such as a threat model (OSPS-SA-03.02) and
dependency/SBOM and vulnerability-handling statements. Each needs review
before treating it as a gap, since qtop may document it under another name.

Review of the weekly run on `main` (2026-12-21, at 0e9fe1b): 66 controls, 48 pass, 11 fail,
7 warn. OSPS-QA-05.01 and QA-05.02 found the `.so` files of the audit's own venv, which sat
inside the checkout and is now outside it. Seven controls looked for policies that qtop
states in other words or other files; SECURITY.md and CONTRIBUTING.md now state them where
Darnit looks, and OSPS-SA-03.02 has [threat-model.md](threat-model.md). OSPS-VM-05.02
remains a false negative: it recognises only a few scanners by name, while the
`dependency-audit` step runs OSV-Scanner and Dependabot is configured in
`.github/dependabot.yml`, outside the workflows it searches. The seven warnings
(multi-factor authentication, branch protection and similar repository settings) need a
maintainer to check them by hand.

The weekly run of 2026-12-28 on `main`: 58 pass, 1 fail, 7 warn. A run on the sprint branch a
day later shows OSPS-VM-05.02 as the failure left once the branch-protection controls and the
`.so` files of local virtual environments are set aside: the false negative above.

## Future integrations

| Option | Next bounded step |
|---|---|
| [OSPS Baseline / ORBIT](https://github.com/ossf/wg-orbit) | Map requirements to existing evidence, complete a self-assessment, then choose automation. ORBIT coordinates resources; it is not a scanner to install. |
| [Gemara](https://gemara.openssf.org/) | A CUE data model, not a scanner. Author documents only when a consumer requires them. Its OSPS evaluator, [Privateer](https://privateerproj.com/) with `pvtr-github-repo`, was run by hand on 2026-12-23 (pvtr 0.27.3, plugin 0.34.2, baseline 2026-02, level 1, on `main`): 19 of 24 requirements pass, 3 fail and 2 need review. Two failures (OSPS-DO-01.01, QA-04.01) were the project section then missing from `security-insights.yml`; the other three depend on settings its read-only token could not see. It reads the token from `PVTR_VARS_TOKEN`, and reports success even when GitHub refuses the token, so check that it wrote results. Consider a report-only job once its level 2 and 3 checks are finished; at level 1 it mostly repeats Darnit. |
| [Darnit](https://github.com/darnitdevorg/darnit) | Adopted report-only; see [OSPS Baseline audit](#osps-baseline-audit). Remediation stays disabled: it writes files and PRs and can change branch protection. |
| [Minder](https://mindersec.dev/) | Not adopted: it needs enrolling the repository in a hosted (Custcodian) or self-hosted service with repository access, a maintainer decision. It does not map to OSPS Baseline and overlaps Scorecard, Dependabot and CodeQL. |
| SLSA provenance | Adopted: releases are built and signed for [SLSA v1.2 Build L3](supply-chain-sbom.md#slsa-build-level-3), self-assessed. A ruleset protects `v*` tags (admins can bypass it), and the `pypi` environment accepts only them. Next: assess the Source track. |
| Harness or another CI platform | If adopted, reuse Makefile gates and specify the build identity, evidence retention and consumer verification contract before adding provider configuration. |
