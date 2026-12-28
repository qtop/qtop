---
name: qtop-python-release
description: >
  Safely develop, verify, build and release qtop using its
  existing Nox and Make CI/CD contracts. Use for Python
  packaging, CI changes, security hardening, compatibility
  testing, release preparation and failure diagnosis.
metadata:
  version: "0.1.0"
---

# qtop Python Release

## Governing rules

1. **Discover before acting.**
   Read the repository instructions, Makefile, noxfile.py,
   cicd/cicd.mk and relevant CI workflows. Discover existing
   targets with `make help`. Never invent commands.

2. **Maintain a single source of truth.**
   Treat executable CI/CD contracts as authoritative.
   Do not duplicate checks, dependency versions or release
   policies in agent instructions or provider-specific YAML.

3. **Preserve compatibility.**
   Respect the declared Python runtime support, scheduler
   interfaces, operating systems and serialized schemas.
   Modern tooling must not silently raise runtime requirements.

4. **Use controlled environments.**
   Use the repository's pinned Nox, uv, dependencies and
   container images. Do not introduce mutable references
   or unreviewed dependency upgrades.

5. **Verify incrementally.**
   Start with the smallest relevant existing gate.
   Escalate to affected integration, compatibility and
   full pre-PR gates according to change risk.

6. **Preserve security controls.**
   Consult docs/OpenSSF/secure-coding-pyscg.md and the
   applicable OSPS requirements. Map security-sensitive
   changes to relevant rules, tests and evidence.

7. **Never weaken a gate to obtain a pass.**
   Do not lower coverage thresholds, suppress findings,
   remove tests or bypass security checks without explicit
   approval and documented justification.

8. **Diagnose before retrying.**
   Classify failures as code, test, dependency, environment
   or infrastructure issues. Reproduce locally where
   possible. Retry only with a reasoned corrective action.

9. **Preserve release integrity.**
   Use existing cd-release-* targets. Retain signed tags,
   reproducible builds, SBOMs, attestations, artifact
   verification and Trusted Publishing.

10. **Respect authorization boundaries.**
    Preparation and local verification may proceed within
    the requested scope. Publishing, signing, pushing
    release tags, changing protections or granting
    privileges require explicit authorization.

11. **Record verifiable evidence.**
    Report the commit SHA, commands, tool versions,
    outcomes, skipped checks and artifact references.
    Distinguish PASS, FAIL, UNVERIFIED and NOT APPLICABLE.
    Never claim a check passed without execution evidence.

12. **Terminate on evidence.**
    Stop successfully when the applicable gates pass.
    Stop with a blocker when required evidence is missing,
    authorization is needed or the retry budget is exhausted.
    Report residual risks and the next actionable step.
