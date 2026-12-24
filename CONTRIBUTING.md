Please follow our [Code of Conduct](CODE_OF_CONDUCT.md) when participating in the qtop community.

The key words "MUST", "MUST NOT", "SHOULD", "SHOULD NOT" and "MAY" in this document are to be
interpreted as described in BCP 14 ([RFC 2119](https://www.rfc-editor.org/rfc/rfc2119),
[RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)) when, and only when, they appear in all
capitals. [AGENTS.md](AGENTS.md) and [docs/changelog-style.md](docs/changelog-style.md) use them too.

Review routing, maintainer responsibilities, release coordination and
escalation are documented in [MAINTAINERS.md](MAINTAINERS.md). Each change
MUST have an independent maintainer's approval before merge; authors MUST NOT
approve their own work. Releases MUST have independent approval of the revision
and artifacts before publication. See the
[four-eyes principle](MAINTAINERS.md#four-eyes-principle). Undisclosed
vulnerabilities MUST be reported through [SECURITY.md](SECURITY.md), not public issues.

## Pull request templates

Ordinary submissions SHOULD use the [default PR template](.github/PULL_REQUEST_TEMPLATE.md).
Bounty or challenge submissions MUST copy the
[bounty PR template](.github/PULL_REQUEST_TEMPLATE_BOUNTY.md) into the PR
description, linking the assigned issue and supplying actual validation evidence.

## AI-assisted contributions

AI tools are welcome when used constructively to improve software quality,
documentation, testing, portability, maintainability or user experience.

However:

- Contributors remain fully responsible for all submitted code.
- Contributors MUST understand and be able to explain the submitted changes.
- Contributors MUST validate correctness with appropriate testing.
- Mass-generated or low-understanding submissions MAY be rejected.
- Autonomous bot-driven pull requests are not accepted.

If AI assistance materially contributed to a change, the pull request description MUST disclose it
briefly, naming the model and its version.

## General Conventions

Please follow these contribution conventions:
- AI disclosure MUST name the model version, not just the product name
- PRs MUST branch from and target `develop`
- commit subjects and `CHANGELOG.md` items MUST start with one prefix from a closed list (`Bugfix:`, `Feature:`, `Docs:`, ...), each mapped to a Conventional Commits [4] type; when to split commits by prefix, release-sprint branch and title names and the PR Summary bullets are in [commit and changelog style](docs/changelog-style.md)
- commits MUST NOT carry AI `Co-Authored-By:` trailers; AI help is disclosed in the PR description
- runtime dependencies SHOULD be avoided whenever possible: qtop is often run in
  protoclusters or early HPC environments before extra packages,
  internet access, or administrator-managed Python stacks are available.
  CI and developer-only dependencies MUST stay pinned and isolated from
  the runtime path. Version updates SHOULD wait for
  Dependabot's monthly pull request, except for security fixes; they are checked
  against OSV in CI; see [vulnerable dependencies](SECURITY.md#vulnerable-dependencies)
- PRs SHOULD provide at least one screenshot proving good conformance on python3.6/rhel8 because several clusters still use that
- For source code contributions either a Developer Certificate of Origin (DCO) [1] [2] or a Contributor License Agreement (CLA) [3] may be acceptable. DCO is enforced across the qtop project: every commit MUST be signed off (`git commit -s`)
- A good bug report SHOULD be actionable, concise and detailed, allowing developers to reproduce the issue immediately
- New features and fixes SHOULD either open a new issue or leave a comment on a relevant case that is already open
- Artifacts SHOULD NOT be stored in the main `qtop` repo, to keep it light; use the repo `qtop-artifacts` instead.
- Naming: configurable values and constants MUST be UPPERCASE wherever they appear, including the parameters and locals that carry them (e.g. `SAMPLE_FILENAME`, `QTOPPATH`, `DEF_INDENT`). This deliberately departs from PEP 8 at function scope, as in GNU make or Django/Flask settings, where uppercase marks user-configurable values; they MUST NOT be lowercased. Other locals and parameters use snake_case, classes CapWords. True module constants are annotated `Final` (PEP 591) in the Python 3.6-safe form used in `qtop_py/constants.py`.

For a reproducible Linux/WSL environment, see [local testing](docs/local-testing.md).

Before opening a pull request, contributors MUST run the tests and the shared release gates:

```console
make ci-deps  # once, in a Linux x86-64 CPython 3.12 virtual environment
pre-commit install  # optional, once: ruff check/format and detect-secrets on every commit
make pre-pr
```

The pre-commit hooks pin the same ruff as CI, so a commit they accept passes CI's
lint and format checks. A reported secret that is not one is allowlisted on its
line with `# pragma: allowlist secret` and a short reason.

`make pre-pr` runs the full suite once under coverage, scheduler samples,
lint/format checks, all type checkers, deterministic fuzzing and bounded Atheris
fuzzing. It enforces the configured `COVERAGE_MIN` floor. On other platforms,
run `make ci type-check coverage` and report Atheris as deferred to the Linux
x86-64 CPython 3.12 CI lane. Python 3.6 compatibility stays a separate gate.

Both fuzzers default to seed 488 and 5,000 cases. Report the seed and case count
from any failure so maintainers can reproduce it exactly.

## Proof of humanity

You MUST be ready at any time to show your PR's correct
functionality, be able to explain how it works and demo in live mode a run of
qtop with colored output that has no issues of correctness (read: ansi codes
rendered correctly, output is not garbled etc).

Due to many incoming PRs, it is needed to extend the effort to deal with the advent of bots; part of this is yours.
You give a greater chance of closer and faster attention to your PRs by showing some real humane effort:
- Add (ORCID) in your PR subject iff your github profile is linked to your ORCID profile
- Add (SCHOLAR) in your PR subject iff you have a verifiable google scholar profile
- Add (LI) in your PR subject iff you have a VERIFIABLE Linkedin profile which is shared under github
- Add (SDP) iff you have a Student Developer Pack - if you are eligible and don't have this, now is the time!
- Add (PRO) iff you have a github pro account
- Add (human) iff you'd accept any challenge for PoH, including a live video call / >1 proof channels etc. No sending of personal data/documents though, that's a no-go zone. No bits of hard feelings :)

You may contribute in the following ways:
* Write code
* Review pull requests
* Maintain and improve a qtop repo and/or documentation
* Help with outreach and onboard new contributors by assisting them directly
* Write and/or lead collaborations proposals, including grants or other fundraising or help with community efforts

[1] https://wiki.linuxfoundation.org/dco

[2] https://developercertificate.org/

[3] https://en.wikipedia.org/wiki/Contributor_License_Agreement

[4] https://www.conventionalcommits.org/en/v1.0.0/
