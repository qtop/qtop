# Security Policy

## Supported versions

Security fixes are made on `develop` and included in the next release. There
is no promised LTS maintenance, fixed support window or general backport commitment.
There is a directional intention for quarterly releases.

| Version or branch | Security maintenance |
|---|---|
| `develop` | Active fix line; this is development code, not a stable release. |
| Latest published release | Reports are accepted. Fixes normally ship in the next release from `develop`; a separate patch release is not promised. |
| Earlier releases and historical tags | No routine backports. Maintainers assess whether a report also affects the maintained line and may announce a specific exception. |

When a new release is published, it becomes the latest-release triage target;
the previous release reaches end of support and moves to the earlier-release
category, unless an explicit support exception is recorded here. An exception must identify the version or
branch, responsible maintainer and support end condition. Release records and
ownership handoffs follow [MAINTAINERS.md](MAINTAINERS.md).

Include the affected version or commit in every report. Reproduce against
`develop` when practical, but do not delay a private report because you cannot
test it. An unsupported release is not necessarily unaffected or safe.

## Reporting a vulnerability

Please do not open a public issue for a vulnerability that has not yet been
disclosed. Prefer GitHub's
[private vulnerability reporting form](https://github.com/qtop/qtop/security/advisories/new),
or report it privately via email to any maintainer; see [maintenance roles](MAINTAINERS.md).

Use `qtop security report` in the subject. Include the affected qtop version
or commit, scheduler family, operating system and Python version, a minimal
reproducer, the expected impact, and any suggested mitigation. Remove cluster
names, account names, scheduler output, credentials, and other sensitive data
unless they are essential to the report. Masking uses `-A`; its coverage
varies by backend. With `-L`, archives contain a portable
masked snapshot and omit raw logs and traces. Review custom configuration
text and sources included by `-LL` before sending them; see the
[anonymization scope](docs/documentation.md#anonymization-scope).

The maintainers will coordinate validation, remediation, release timing, and
credit with the reporter. If email is unsuitable, ask for an alternative
private channel without including vulnerability details in the initial public
request.

If the private reporting form is unavailable, use the email route. If the
primary contact is unavailable, contact Evangelos privately at the address
above. Include the date and channel of the previous attempt, without posting
vulnerability details publicly. This project does not promise a fixed
acknowledgement or remediation deadline.

### Slow or failing on unusual input

qtop reads the output of specific schedulers, which is predictable in normal use.
For a report that qtop is slow, hangs or runs out of memory, name the scheduler, its
version and the command that produced the input, or say that the input was made by hand.

- Input that a named scheduler version can produce: handled as a vulnerability.
- Input made by hand only: handled as an ordinary bug, which may be reported publicly.
  It is fixed when the fix does not measurably slow down normal input.

Input that runs code, writes files or reveals masked names is always a vulnerability,
however it was made. When unsure, report privately.

## Vulnerable dependencies

qtop has no runtime dependencies. This policy covers what builds and tests it:
the CI tools in `requirements-ci.txt` and the Go modules of
`tools/schema-compat`. The `dependency-audit` CI step checks them on every pull
request against [OSV](https://osv.dev), which also lists known malicious packages.

- Any advisory, whatever its severity, fails the job. Update or remove the
  dependency; remove a malicious package at once.
- If an advisory cannot be fixed yet or does not affect qtop, record its ID in
  an `osv-scanner.toml` beside the affected file, with a `reason` and an
  `ignoreUntil` date. An independent maintainer reviews it like any other change.
- Do not merge a change or publish a release while the job fails on its commit.

VEX (vulnerability exploitability exchange) policy: qtop publishes no separate VEX
documents. When an advisory does not affect qtop, the `reason` recorded beside its
ID in `osv-scanner.toml` is that statement, reviewed like any other change.

## Secrets and credentials management

- Never commit secrets. GitHub push protection blocks known token formats, and
  the optional pre-commit hook runs `detect-secrets`.
- Prefer credentials that expire by themselves: CI uses the per-job
  `GITHUB_TOKEN`, and PyPI releases use Trusted Publishing (OIDC), so neither
  needs a stored password or token.
- If a stored secret is unavoidable, keep it in the CI provider's secret store,
  with the least access and an expiry date, limited to the jobs that need it.
- Only maintainers who hold the matching service role may manage secrets.
  Rotate them when a holder leaves that role and at least once a year.
- Revoke an exposed secret first, then investigate and report it privately as
  described above. Removing it from Git history is not enough.

## Security review before a release

Every pull request, including the release one, passes CodeQL, zizmor's workflow
audit and the `dependency-audit` step before it merges. Before publishing, a
maintainer also reviews open code-scanning alerts, and the
[threat model](docs/OpenSSF/threat-model.md) when a change adds an input, an output or a
way to run code.

## Verifying a release

Each release's wheel and sdist carry provenance and SBOM attestations signed with
the identity of qtop's release workflow. To verify a downloaded release:

```sh
gh attestation verify qtop-<version>-py3-none-any.whl --repo qtop/qtop \
  --signer-workflow qtop/qtop/.github/workflows/attest.yml \
  --deny-self-hosted-runners --source-ref refs/tags/v<version>
```

[supply-chain-sbom.md](docs/OpenSSF/supply-chain-sbom.md) explains what each check covers.
