# Secure Coding Guide for Python (PySCG) alignment

Reviewed against the working tree on 2026-11-14. This document maps
implemented controls and remaining gaps to the OpenSSF
[Secure Coding Guide for Python](https://github.com/ossf/python-secure-coding-guide).
It replaces the original proposal for #488; it is not a certification or a
fresh vulnerability scan. Source references use files and function names
instead of line numbers that drift as fixes land.

## Progress checklist

`[x]` records an implemented control; `[ ]` records remaining work.
`[CI]` marks only the bounded assertion enforced by a configured CI gate,
not a completed security audit, a particular green run or required branch protection.
The [CI contract](../ci-structure.md#the-makefile-contract) identifies the jobs and targets.

- [x] [CI] Reject scheduler XML DTDs and missing required XML fields;
  `tests/plugins/test_sge.py` runs in `make test` ([details](#1-scheduler-xml)).
- [x] [CI] Cover command failures and temporary-file cleanup with CLI/runtime
  regressions in `make test` ([details](#2-commands-return-values-and-cleanup)).
- [x] [CI] Validate imported records and preserve runtime checks under
  `python -O`; security/cluster-state tests run in `make test`
  ([details](#3-deserialization-and-runtime-validation)).
- [x] [CI] Test bounded parser expansion through backend/property regressions,
  deterministic fuzzing and the dedicated Atheris gate.
- [x] [CI] Test snapshot replay, identifier masking and disabled imported
  lookup commands in `make test` ([details](#4-support-archives-replay-and-privacy)).
- [x] [CI] Test private POSIX save/log directories, safe log opens and isolated launcher imports
  in `make test` ([details](#5-private-output-and-import-paths)).
- [x] Document non-cryptographic randomness and masking scope
  ([details](#6-randomness)); this is a source review, not a cryptographic CI proof.
- [x] [CI] Enforce diff/source fortifications in shared CI and tracked-text
  critical findings in both primary PR lanes
  ([details](#7-source-text-and-terminal-data)).
- [x] [CI] Reject mutating a collection while looping over it (`pyscg-0031`): `make lint`
  runs ruff's preview rule B909 in its own pass.
- [x] [CI] Keep `assert` out of `qtop_py/` (`pyscg-0037`): ruff S101 in `make lint`;
  `tests/` and `tools/` keep theirs.
- [x] [CI] Run lint/format, type checks, coverage-floor, fixture and fuzz gates
  in their configured jobs ([validation](#validation-and-dependency-maintenance)).
- [x] [CI] Bound XML/JSON/YAML inputs, snapshot archive scanning and command
  output; adversarial regressions run in `make test` (`tests/test_input_safety.py`).
- [ ] Review broader process-wide memory/CPU budgets beyond these input limits.
- [x] Replace predictable render-tool output defaults with repo-local private
  directories; [details](#remaining-work) identify the tools and checks.
- [x] [CI] Escape terminal identifiers and log controls; preserve original exports.
- [x] [CI] Default the experimental web listener to loopback and validate
  configurable host/port settings (`tests/test_web.py`, CLI/config regressions).
- [x] [CI] Restrict web assets to the page and API endpoints in
  `tests/test_web.py`; arbitrary files and subdirectories return 404.
- [ ] Review remaining web-server isolation and remote access controls beyond
  the documented loopback default and asset allowlist.
- [x] Refresh standalone scanner, dependency and Scorecard results (2026-12-29,
  [results](#scanner-results-2026-12-29)).
- [ ] Rate the modules added since 0.9.20261129 against the 50 rules, and verify external
  repository settings ([remaining work](#remaining-work)).
- [x] Add source-backed [Security Insights](security-insights.yml) and
  [OpenSSF readiness guidance](openssf-readiness.md); full Best Practices and
  Baseline assessments remain open.

## Traffic-light report (0.9.20261129)

Source review of `qtop_py/` for release 0.9.20261129 against the 50 rules of the
Secure Coding Guide for Python at ossf/python-secure-coding-guide b740b57
(2026-11-17), made on 2026-11-29. Its first edition rated tag v0.9.20261127
(e80d9c8), where 0037 was amber: `qtop_py/testing.py` checked with `assert`. The
legacy grid scripts in `qtop_py/inputs/` and
`qtop_py/contrib/` are out of scope. Like the rest of this document, it is a source
review, not a scanner run.

- :green_circle: GREEN: the control is in place, with the test or CI gate named where there is one.
- :yellow_circle: AMBER: in place with a documented limit.
- :red_circle: RED: a gap.
- :white_circle: N/A: qtop does not use the construct.

Totals: :green_circle: 43 GREEN, :yellow_circle: 5 AMBER, :red_circle: 0 RED, :white_circle: 2 N/A.

| Rule | Title | Status | Evidence or limit |
|---|---|---|---|
| 0040 | Process isolation for trust zones | :yellow_circle: AMBER | commands run with the operator's privileges; the web view shares the process (Remaining work) |
| 0041 | Externalize configuration and secrets | :green_circle: GREEN | qtopconf.yaml, -o KEY=VALUE and the environment; qtop holds no secrets |
| 0042 | Operator precedence | :green_circle: GREEN | fixed in 24c5770; tests/test_pyscg_hardening.py |
| 0055 | Access on the server side | :yellow_circle: AMBER | the web view has no login by design; loopback default (Remaining work) |
| 0043 | Explicit locale | :green_circle: GREEN | fixed in 24c5770; text I/O names its encoding |
| 0044 | Canonicalize before validating | :green_circle: GREEN | private_save_directory resolves aliases and root-owned links before ownership checks |
| 0045 | Consistent encoding | :green_circle: GREEN | fixed in 24c5770; stderr decoding replaces invalid bytes |
| 0001 | Numeric precision | :green_circle: GREEN | counts are ints; floats only for timeouts, checked with isfinite |
| 0002 | Fixed-width overflow | :green_circle: GREEN | Python ints; explicit bounds (HTCondor CPU cap, host and GPU expansion limits) |
| 0003 | Arithmetic over bitwise | :green_circle: GREEN | bitwise operators only combine os.O_* and stat flags |
| 0004 | Integer loop counters | :green_circle: GREEN | no float loop counters |
| 0005 | Rounding in conversions | :green_circle: GREEN | reviewed: // on nonnegative ints, an explicit ceil, int() of indent width and time; no implicit rounding of input |
| 0006 | Comparator for numbers | :green_circle: GREEN | no float equality; ruff F632 rejects `is` with literals |
| 0007 | Decimal from strings | :white_circle: N/A | no decimal module |
| 0047 | Allow lists over deny lists | :green_circle: GREEN | web asset allowlist; snapshots keep only approved fields and options |
| 0008 | Format string injection | :green_circle: GREEN | no format_map or format(**) on input; lazy logging (ruff G001-G004) |
| 0009 | OS command injection | :green_circle: GREEN | shlex-split argv, never a shell; ruff S602/S604 (section 2) |
| 0010 | SQL injection | :white_circle: N/A | no database |
| 0011 | Type confusion | :green_circle: GREEN | validate_cluster_state; mypy, pyright and ty in make type-check |
| 0012 | Archives | :green_circle: GREEN | load_snapshot reads one member without extraction, with size and count caps (section 4) |
| 0013 | Search paths | :green_circle: GREEN | the launcher runs python -I; python -m keeps normal imports (section 5) |
| 0023 | Deserialization | :green_circle: GREEN | ast.literal_eval in the YAML parser; JSON size and depth checks (section 3) |
| 0014 | Specific exception types | :green_circle: GREEN | SchedulerInputError and OperationalError; ruff BLE |
| 0015 | Handle error conditions | :green_circle: GREEN | nonzero exits raise OperationalError |
| 0016 | Propagate exceptions, keep context | :green_circle: GREEN | fixed in 24c5770; chains go to the log file handler |
| 0018 | Validate numbers beyond type | :green_circle: GREEN | nonnegative counts, finite timeouts, cores within 0..np-1 |
| 0028 | Exceptions in finally | :green_circle: GREEN | the one BLE exemption keeps cleanup from masking the primary error |
| 0052 | Cleanup on exceptions | :green_circle: GREEN | temporary traces removed in finally; partial captures never replace good ones |
| 0019 | Sensitive data in logs | :yellow_circle: AMBER | -L -A masks identifiers; ordinary logs keep them (section 4) |
| 0020 | Informative event logging | :green_circle: GREEN | module loggers; ruff LOG015 |
| 0021 | Developer tools in the product | :green_circle: GREEN | ruff T10 forbids debugger calls; tools/ is not packaged |
| 0022 | Neutralize data in logs | :green_circle: GREEN | SafeLogFormatter escapes controls; tests/test_input_safety.py |
| 0050 | Sanitize error output | :green_circle: GREEN | one escaped stderr line; a traceback only with debug |
| 0024 | Interruptible pool tasks | :green_circle: GREEN | a cancel event stops commands and kills their process groups |
| 0025 | Adequate resource pools | :green_circle: GREEN | one worker per trace file of the backend |
| 0026 | Deadlocks | :green_circle: GREEN | bounded readers drain stdout and stderr; every wait has a deadline |
| 0027 | Race conditions | :yellow_circle: AMBER | directory-relative no-follow opens; later path operations not proven race-free (section 5) |
| 0029 | Reused thread objects | :green_circle: GREEN | a new Thread per collection and per pipe reader |
| 0030 | Pool tasks fail loudly | :green_circle: GREEN | run_commands re-raises each future's exception |
| 0031 | Copies when modifying iterables | :green_circle: GREEN | [CI] make lint runs ruff's preview rule B909 in its own pass |
| 0032 | Redefining builtins | :green_circle: GREEN | fixed in 24c5770; ruff A |
| 0033 | Compare by value | :green_circle: GREEN | ruff F632 |
| 0034 | None checks | :green_circle: GREEN | required XML fields raise explicit parse errors (section 1) |
| 0035 | Complete resource cleanup | :green_circle: GREEN | context managers; ruff SIM115 |
| 0036 | Check return values | :green_circle: GREEN | command exit codes checked (section 2) |
| 0037 | Assertions in production | :green_circle: GREEN | [CI] ruff S101 rejects assert in qtop_py/; qtop_py/testing.py raises AssertionError, tested under python -O |
| 0051 | Release unused resources | :green_circle: GREEN | child processes reaped; files closed by context managers |
| 0053 | Current, non-deprecated functions | :yellow_circle: AMBER | no deprecated modules; Python 3.6-3.8 support keeps EOL interpreters and unpinned build tools |
| 0056 | Verify downloaded code | :green_circle: GREEN | qtop downloads nothing; CI actions pinned by commit SHA, tools pinned |
| 0038 | Sufficient randomness | :green_circle: GREEN | random only for demo data and fuzzing (section 6) |

## Scope and evidence

Scheduler output, saved traces and support archives are data, not instructions.
Live command configuration and the executable search path are operator-controlled
trust boundaries. qtop retains Python 3.6 compatibility and a dependency-light
runtime; modern analysis tools run separately.

### Scanner results, 2026-12-29

Run on the sources of 0.9.20261226 before its release, with Python 3.12:

| Tool | Scope | Result |
|---|---|---|
| Bandit 1.9.4 | `qtop_py/` | none; suppressions carry their reason at the line |
| Bandit 1.9.4 | `tools/` | 77 low, none higher: subprocess calls without a shell, `assert`, `random` in fuzzers |
| Semgrep 1.190.0, `p/python` and `p/security-audit` | `qtop_py/`, `tools/` | 1, false: the XML import of `tools/deterministic_fuzz.py`, which builds test input |
| pip-audit | `requirements-ci.txt`, Python 3.12 | no known vulnerability |
| detect-secrets 1.5.0 | the repository | 28, all false: digests of sample states and text of tests |
| [Scorecard](https://scorecard.dev/viewer/?uri=github.com/qtop/qtop) | `main` at 9ffc79a (0.9.20261225) | 9.9; only Branch-Protection is below 10, at 8 |
| SonarCloud | `main` at 5494be6 (0.9.20261220) | no open security or reliability issue; see [the review](../sonar-review.md#status-2026-12-29) |

In July 2026 it was 53 Bandit and four Semgrep findings, and Scorecard gave 8.1 on
2026-10-06. gitleaks was not run again. These results are for the commits named; rerun
the tools before claiming a clean scan of another one.

## Implemented controls and limits

### 1. Scheduler XML

[SGEStatExtractor.get_xml_tree and NoDTDTreeBuilder](../../qtop_py/plugins/sge.py)
reject every DTD declaration using a standard-library parser target, with an
explicit Expat DTD callback where exposed (including PyPy). This
replaces the earlier proposal to add optional `defusedxml`.
[Tests](../../tests/plugins/test_sge.py) cover internal/nested entities, external
DTDs/entities and multiple encodings, including UTF-16. Predefined XML entities
remain accepted. Required element/text lookups raise explicit parse errors
(PySCG `pyscg-0034`).

The `ParseError` import in `qtop.py` is error handling, not another XML parsing
entry point. Bandit suppressions explain the custom DTD rejection; they do not
establish parsing-time limits. The parser now rejects input above 256 MiB,
64 nesting levels or two million elements during parsing. These reduce
resource-exhaustion exposure (CWE-400) without claiming a process-wide memory
or CPU-time ceiling.

### 2. Commands, return values and cleanup

For PySCG `pyscg-0009`, `pyscg-0036` and `pyscg-0052`,
[execute_shell_batch_commands](../../qtop_py/qtop.py) passes `shlex.split()` argv
to `subprocess.Popen` without a shell. Startup/quoting failures and nonzero
exits raise `OperationalError`; stderr decoding replaces invalid bytes.
Output is collected in a temporary file and renamed only after success;
`finally` removes leftover temporary files. Discovery uses `shutil.which()`,
not external `/usr/bin/which`. Other runtime subprocesses also use argv lists.

This prevents shell syntax from being interpreted by a shell, but live commands,
optional account lookups and `PATH` must still be trusted: programs run with
the operator's privileges. Scheduler collection and account lookups have configurable deadlines (180 seconds
by default), 256 MiB stdout and 1 MiB stderr limits. The shared
[process helper](../../qtop_py/core_process.py) drains both binary pipes with bounded
readers, kills failed commands/process groups on POSIX and reaps clients.
Partial scheduler traces never replace the previous successful capture.

### 3. Deserialization and runtime validation

For PySCG `pyscg-0023`, the [limited YAML parser](../../qtop_py/core_yaml_parser.py)
uses `ast.literal_eval` for Python literals, not `eval` or object constructors.
It remains a limited YAML implementation. Input is capped at 256 MiB,
64 indentation levels and 1 MiB per line/literal. Literal parsing additionally
checks bracket depth and a 100,000-AST-node budget. JSON loading checks size,
64-level nesting and two million structural items before deserialization.
Shared limits live in [core_safety.py](../../qtop_py/core_safety.py). [validate_cluster_state](../../qtop_py/core_cluster_state.py) checks imported
record shapes, required text, nonnegative counts and supported resource metadata.
Runtime checks raise exceptions and survive `python -O` (`pyscg-0037`);
[security tests](../../tests/test_security.py) verify that boundary, ruff S101 rejects
any `assert` in `qtop_py/`, and the contract checks in `qtop_py/testing.py` raise
`AssertionError` themselves ([test under `python -O`](../../tests/test_testing.py)).

[Slurm host/task expansion](../../qtop_py/plugins/slurm.py) and
[GPU index parsing](../../qtop_py/schedulers/gpu.py) have explicit expansion bounds.
Those limits apply to specific operations, not every input or the whole process.
See [backend regressions](../../tests/plugins/) and
[property tests](../../tests/test_properties.py).

### 4. Support archives, replay and privacy

For PySCG `pyscg-0012`, [load_snapshot](../../qtop_py/core_sample.py) reads a named
JSON member without extracting archive files to disk. It requires a regular
member of at most 64 MiB and validates format, cluster state and known display
options. Imported account-lookup commands are disabled. Streaming archive scanning also caps members at 10,000 and decompressed tar
data at 1 GiB, including gzip/bzip2/xz inputs. Duplicate snapshot members are
rejected. These limits are not process-wide memory or parsing-time budgets.

For `pyscg-0019`, anonymous capture masks user/node/queue/job identifiers and
allocation references, drops unapproved job/node fields, and sanitizes local
commands, paths and identifier-bearing configuration rules. Original logs
are omitted in favor of a minimal capture log. See
[capture/replay tests](../../tests/test_sample.py).
This is support-data masking, not cryptographic unlinkability: topology,
counts, state and permitted configuration can still identify a site.
Ordinary logs and non-anonymous captures can contain original identifiers
and malformed input; review artifacts before sharing them.

### 5. Private output and import paths

[private_save_directory](../../qtop_py/fileutils.py) opens POSIX directory
components with `O_DIRECTORY` and `O_NOFOLLOW`. The final directory must belong
to the effective user and is automatically restricted to `0700`, including
existing group/other-writable directories. The owned `~/.local/qtop` tree is
also tightened when opening its configuration/log subdirectories.
On macOS, root-owned `/tmp` and `/var` aliases to `/private/tmp` and
`/private/var` are expanded before the same component checks. A root-owned
symlink in an ancestor directory that group and others cannot write (an autofs
or NFS `/home`, #615) is resolved and the walk restarts from `/` on its target,
at most 40 times; qtop-owned directories are never followed. If savepath or the
log still fails these checks, `with_fallback` retries the same walk on a private
`qtop_fallback_<uid>` under `/dev/shm`, the temp dir or `$QTOP_FALLBACK_DIR`,
and warns; `--strict-parents` disables that. Other symlinks
and writable non-sticky ancestors are rejected; sticky shared parents
and non-writable site-owned ancestors are allowed. Unsupported non-POSIX checks
fail explicitly. Temporary outputs use `mkstemp` or `NamedTemporaryFile`.
Log creation now uses the same directory validation and opens the leaf relative
to the held directory descriptor with append/no-follow/nonblocking flags. It rejects
non-regular, foreign-owned or multiply linked logs before writing, automatically
tightens accepted logs to `0600` and preserves append history. If restrictive
modes prevent opening an owned directory or log, a no-follow metadata check
precedes permission repair and retry; foreign entries and linked/special log
files are not repaired. A directory
replacement cannot redirect that open. `PrivateFileHandler` retains normal
`FileHandler` error-reporting behavior. This does not prove every other later
pathname operation is race-free.

For PySCG `pyscg-0013`, the [source launcher](../../qtop) runs Python with `-I`
and adds its own checkout to the import path, excluding caller working-directory,
`PYTHONPATH` and user-site imports. The checkout must itself be trusted.
Direct `python -m qtop_py.qtop` retains normal Python import behavior.
[Security regressions](../../tests/test_security.py) cover both boundaries.

### 6. Randomness

For PySCG `pyscg-0038`, `random` generates
[demo data](../../qtop_py/plugins/demo.py) and reproducible
[fuzz inputs](../../tools/deterministic_fuzz.py), not keys or tokens.
[Legacy masking](../../qtop_py/core_serialiser.py) and
[snapshot anonymization](../../qtop_py/core_sample.py) use mappings/counters, not random
secrets. New authentication or secrecy requirements would need a separate
design; changing the PRNG alone would not provide anonymity.

### 7. Source text and terminal data

Related PySCG guidance includes `pyscg-0043/0044/0045`.
`make fortifications`, implemented in
[repo_sanity.py](../../tools/repo_sanity.py), checks added diff lines for
non-ASCII/control characters. Generated/binary-looking paths require review.
Ruff rejects `eval()` and wildcard imports, including explicit `noqa` attempts
in the unsuppressible F403/S307 pass. A separate pass runs ruff's preview rule
B909, so a loop cannot mutate the collection it iterates (`pyscg-0031`) and no
other preview behaviour is switched on.
It does not enforce every rule in `AGENTS.md`.

[repo_sanity.py](../../tools/repo_sanity.py) audits Git-tracked UTF-8 text up to
5 MiB for bidi/invisible/control characters and confusable letters. It requires
`git ls-files`; there is no directory-walk fallback. Binary and oversized files
are excluded. Exact fixtures allow complete ANSI SGR sequences and specific
historical carriage returns, not arbitrary terminal controls. Critical findings
fail; warnings fail with `--strict`. The self-test and
[tests](../../tests/test_repo_sanity.py) verify these boundaries.

Runtime display adapters separately escape untrusted controls and backslashes
while retaining original canonical state for exports. qtop-generated ANSI colours
are preserved. The shared log formatter escapes controls in rendered records,
including exception text, to prevent forged lines (`pyscg-0022`).
[Adversarial regressions](../../tests/test_input_safety.py) cover both boundaries.

## Validation and dependency maintenance

Ruff additionally checks builtin shadowing, Bugbear correctness rules, archive
context management and selected dangerous execution calls. BLE checks retain
two documented line-specific exemptions: reader failures propagate after child
reaping, and cleanup failures must not mask a primary error. These are not
blanket exemptions or a claim that the full Bandit rule family is enabled.

Report helpers reject symlink components/destinations and replace reports
atomically, preserving existing hard-linked originals. CLI-selected roots
remain operator-controlled; these checks do not sandbox an LLM runner.
`tests/test_private_output.py` covers the report protections.

The [Makefile](../../Makefile) supplies the shared checks:

| Check | Command / scope |
|---|---|
| Lint and source/diff checks | `make lint format-check`; override `FORTIFY_BASE_REF` if necessary |
| Tracked text and detector proof | `make ci-repo-sanity`; `python3 tools/repo_sanity.py --selftest` |
| Tests, coverage and backend rendering | `make test coverage backend-validation` |
| Property checks | `make dev-property-test` (also part of the full pytest suite) |
| Deterministic fuzzing | `make dev-deterministic-fuzz`; defaults: seed 488, 5,000 cases |
| Coverage-guided fuzzing | `make dev-coverage-fuzz`; bounded Atheris adapter, Linux x86-64 CPython 3.12 |
| Static contracts and types | `make type-check`; Mypy, Pyright and ty |
| Python 3.6 compatibility | `make compat-py36 PYTHON=python3.6` in a suitable environment |
| Complete PR gate | `make pre-pr`; coverage, backend gates, fuzzers, lint/format and types |

[requirements-ci.txt](../../requirements-ci.txt) is the version source for pinned
build/test/analysis tools. Interpreter markers retain compatible older tools;
Python 3.6-3.9 use the dependency-light compatibility path. The
[matrix runner](../../cicd/ci/scripts/matrix_lane.sh) still gives pytest a random
mode-0700 parent and a child `--basetemp`, as defence in depth now that every
pytest lane runs the patched 9.x release.

Python 3.6-3.8 get no pinned build tools (PySCG-0053). The last pip, setuptools
and wheel releases for Python 3.6 (21.3.1, 59.6.0, 0.37.1) carry 13 known
advisories, each fixed only in releases that need a newer Python, and pinning
them made the repository's own dependency scan report them. So the sdist and
wheel are built once on CPython 3.12 with the current pins, and
`make ci-legacy-install-check` installs that exact wheel on Python 3.6-3.8 with the
interpreter's bundled pip, `--no-deps --no-index`, then runs the CLI and every
backend. The `python_version < '3.9'` build requirement in
[pyproject.toml](../../pyproject.toml) stays a range, for anyone building from
source on those interpreters. Revisit when the Python 3.6 floor is raised.

Scorecard's [Vulnerabilities check](https://github.com/ossf/scorecard/blob/main/docs/checks.md#vulnerabilities)
counts the OSV advisories of every pinned version, whatever its environment
marker; the legacy pins alone cost the whole check. Should a pin ever have to
stay vulnerable, record each accepted advisory in an `osv-scanner.toml`
(`[[IgnoredVulns]]` with `id`, `reason` and `ignoreUntil`) instead of hiding the
manifest, and verify that the next Scorecard run honours it.

Pins do not prove absence of vulnerabilities. Run
`pip-audit -r requirements-ci.txt` in the intended interpreter environment.
Bandit, Semgrep, gitleaks, detect-secrets and pip-audit are separate scanner
tools, not all installed or run by `make pre-pr`. Reproduce the original
source scan scopes with `bandit -r qtop_py tools` and
`semgrep scan --config p/python --config p/security-audit qtop_py tools`;
record rule versions and triage against the current implementation.

[GitHub workflows](../../.github/workflows/) and
[GitLab security configuration](../../cicd/ci/security.gitlab-ci.yml) configure provider
analyzers and secret scanning. Configuration does not establish successful
execution or enabled repository settings. See [CI structure](../ci-structure.md)
and [supply-chain controls](supply-chain-sbom.md); a Scorecard result is
not an audit of the settings.

## Remaining work

- [ ] Review process-wide resource budgets beyond the implemented input,
   nesting, archive and command-output limits.
- [x] Replace predictable render-tool output defaults in
   [validate_pbs_samples.py](../../tools/validate_pbs_samples.py),
   [validate_scheduler_samples.py](../../tools/validate_scheduler_samples.py) and their
   Makefile overrides (CWE-377): defaults are repo-local `artifacts/`, and
   [private_output.py](../../tools/private_output.py) refuses symlinked, foreign-owned
   or group/world-writable output directories and creates new ones as 0700.
- [x] The optional [web server](../../qtop_py/web.py) has no login, by design
   (PySCG-0055). It binds to `127.0.0.1:8080` by default and has no
   authentication or TLS. Loopback binding does not isolate local users.
   Enable the web view only when all local users may access the exported data;
   otherwise require authentication or stronger isolation. Any other bind
   address is an explicit `experimental_web_host` choice and belongs behind an
   authenticating reverse proxy; it is not a protected remote dashboard.
- [x] Keep the integrations listener-free. ``--metrics-out`` writes a file for
   node_exporter's textfile collector, and the MCP server
   ([qtop-mcp](https://github.com/qtop/qtop-mcp), a separate package) speaks over the stdio of the assistant that
   started it. Neither opens a socket, so PySCG-0040 and PySCG-0055 stay
   scoped to the web view. MCP tool arguments are checked against an allow
   list (PySCG-0047) and never reach a command line: collection reruns qtop
   with the arguments fixed at server start (PySCG-0009).
- [x] Limit static web assets. The server answers only `/`, `/index.html`,
   `api.json`, `schema.json`, `openapi.json`, `summary.json` and `metrics`; every other path, including
   symlinks and subdirectories under `web/`, returns 404, so a local `web/` folder exposes only its `index.html`.
- [ ] Rate the modules added since the traffic-light report, such as `audit.py`, `checks.py`,
   `commands.py`, `hwmap.py`, `names.py` and `replay.py`. The scanners above cover them; the
   review by rule does not.
- [ ] Verify private-reporting and account settings outside the source tree.
