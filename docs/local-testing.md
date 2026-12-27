# Local tests on Linux and Windows

The full suite targets Linux x86-64 CPython 3.12. Native Windows is not a
supported full-suite environment: POSIX permissions, process groups and PTYs
need Linux semantics. Windows developers run the same checks through WSL.
POSIX-specific tests skip on native Windows. The GitHub `native-smoke` job runs only
`python tools/smoke_cli.py` there, and on ARM Linux: the launcher, samples, archives and one watch frame. `nightly-wide.yml` runs it on macOS.
`tests/test_windows.py` runs the same cases on POSIX without the calls Windows lacks.

## First setup

Install WSL Ubuntu, then install its small OS toolchain:

```sh
sudo apt-get update
sudo apt-get install -y git make python3-venv golang-go nodejs
```

Go must be 1.26 or newer, or have Go's automatic toolchain download enabled.
Install [uv](https://docs.astral.sh/uv/) (or `pipx install nox==2026.10.20`). Use a
Linux-native clone inside WSL, not the Windows checkout under `/mnt/c`:
Windows mounts lack the POSIX permissions and timing the suite checks.

## Daily use

From the checkout:

```sh
uvx nox@2026.10.20
uvx nox@2026.10.20 -- dev-test-fast
```

nox is pinned in these commands and, as a minimum, by `nox.needs_version` in
[noxfile.py](../noxfile.py); Dependabot does not update them, so bump both together.

[noxfile.py](../noxfile.py) creates a Python 3.12.3 environment, as CI's modern-Python
lanes use (uv fetches it if it is missing; `QTOP_NOX_PYTHON=3.13 uvx nox@2026.10.20`
tries another interpreter), installs `requirements-ci.txt` and runs the
requested Make targets in one Make invocation; the default is `pre-pr` then
`ci-schema`. Later runs reuse the environment and re-check the pins; `-R` skips
that check, and `-N` rebuilds the environment. `dev-test-fast` runs a
parser/model/UI subset for iteration; it does not replace the full gate. Test
and coverage gates retain separate main/web JUnit reports under
`artifacts/tests/` and show the 20 slowest tests; override `PYTEST_ARGS`,
`PYTEST_REPORT_DIR` or `PYTEST_XDIST_AUTO_NUM_WORKERS` in the environment.
Make runs in the checkout itself, so do not edit sources during a run.

To run without nox, in any Python 3.12 environment with `requirements-ci.txt`:

```sh
make pre-pr ci-schema PYTHON=python
```

Python 3.6/RHEL8 verification remains a separate CI lane. See [CI
structure](ci-structure.md) for legacy contracts, coverage and soak tests.

## When tests run and how many

For the pinned Linux x86-64 Python 3.12 environment at 0.9.20261125, with the
full-run reports and collection checks reviewed on 2026-11-27:

| Target | Pytest cases per invocation | Coverage enforced |
|---|---:|---|
| `dev-test-fast` | 1,400 parser/model/UI cases | No |
| `test` or `ci` | 2,639: 2,635 parallel, then 4 web cases serially | No |
| `coverage`, `ci-coverage-xml` or `pre-pr` | Same 2,639 cases, once | 95% statements, 93% branches |
| `dev-property-test` | 23 cases, already included in the full suite | No |
| `test-packaging` | 7 build-and-install cases that `test` and `coverage` skip; build jobs and nightly lanes run them | No |
| `ci-nightly-properties` | Same 23 cases with the extended profile | No |

Counts describe this revision and installed optional tooling, not fixed quotas.
The observed pytest 9.2 JUnit summary counter also includes 61 unittest
subtests: `main.xml` reports 2,696 tests and contains 2,635 `<testcase>`
elements; `web.xml` adds four. The pytest total is therefore 2,639 cases, while the JUnit
summary counters add up to 2,700 outcomes. Do not treat those as extra collected
pytest cases.

Hypothesis uses up to 100 examples for each generated property normally and
1,000 in the nightly profile; examples are not extra pytest cases. `pre-pr`
also runs 22 scheduler samples and both 5,000-case fuzzers (seed 488), plus
lint and type checks. Those checks are separate from the pytest totals.

`nox` defaults to `pre-pr` followed by `ci-schema`: one full pytest run plus
the separate Go schema gate. Within one Make invocation, shared prerequisites
run once; for example,
`make pre-pr ci-coverage-xml` reuses the coverage run. `make ci coverage` runs the
suite twice because `test` and `coverage` are distinct targets.

On PRs targeting `main`/`develop` and pushes to `main`, `develop` or
`releases/**`, GitHub's build.yml runs the `pre-pr` gates other than pytest in its
Python 3.12.3 lane, and the separate coverage workflow runs the full suite once,
under coverage, on Python 3.15.3 (also on pushes to `main`/`develop`, or by manual
dispatch). GitLab's primary job runs the suite once on 3.12.3. Optional Atheris is not installed on 3.15. Historical 0.9.20261113 measurements were 1,491 cases
with one skipped module on 3.15 and 1,468 cases with two skipped optional
modules on 3.10. Those historical counts are not current-revision results.

Publishing a GitHub release runs one full Python 3.12 suite through
`ci-github`, followed by artifact build/install checks. The manual pytest
workflow also runs one full Python 3.12 suite when dispatched.

GitLab's modern-Python job runs the plain suite; its coverage job runs it again
for merge requests, external PRs, `develop` and the default branch. Nightly
matrices run a suite per supported interpreter/distro lane; the separate
extended-property job runs once per nightly pipeline. Legacy lanes use the
stdlib compatibility and scheduler-sample checks rather than the full suite.
Always use the emitted pytest/JUnit counts for the exact run being reviewed.


Make owns coverage floors and the default worker count. The runner forwards an
explicit `--workers` override only when requested; otherwise Make uses its
default or the environment. Standalone `tools.check_coverage` calls must supply
`--statements` and `--branches`, as the Make targets already do.
