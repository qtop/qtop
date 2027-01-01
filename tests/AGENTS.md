# AGENTS.md - tests

The top-level `AGENTS.md` applies here too; this file adds the test conventions. Key
words are as defined there (BCP 14).

## Running

```console
make dev-test-changed     # the tests that cover what changed since origin/develop
make agent-check      # everything, on any OS with uv
```

Tests run in parallel under pytest-xdist; `tests/test_web.py` forks a worker and runs
alone. A test MUST therefore write only under `tmp_path` and MUST NOT depend on order,
the network, the real scheduler commands or the user's `$HOME`.

## Where things are

- `tests/plugins/test_<mnemonic>.py` - one backend; its traces are in
  `tests/plugins/<mnemonic>_samples/<case>/`, with `sample-gate.json` holding the
  arguments and output markers the sample gate checks; `tests/plugins/expected-states.json`
  records what `qtop -E` must export from each (`make dev-expected-states` rewrites it).
- `tests/recorded/<mnemonic>.txt` - small cases in one file each: what the commands printed and the
  parts of the state expected from it. A new parsing case SHOULD go here, before a Python test.
- `tests/examples.txt` - worked examples of small text functions, run as a doctest; docstrings stay one line.
- `tests/test_state_rules.py` - rules for every field of the schema: its type is checked, and `-A`
  leaves no name in it. A new field needs no test of its own for either.
- `tests/support.py` - `sample_backend(cls, sample, traces, tmp_path)` builds a backend
  over committed traces; `nodes_by_name` and `write_tar` help around it.
- `tests/conftest.py` - `runtime(*args)` runs the CLI in-process with `HOME`, logs and
  configuration in `tmp_path`, much cheaper than a subprocess; an autouse fixture resets
  once-per-run warnings.
- `tests/test_properties.py` - Hypothesis profiles: `ci` (default) and `nightly`.
- A test that reads files the sdist leaves out (CI, agent guides, the release recipe) MUST be
  marked `@pytest.mark.checkout`: it is skipped there, so packagers can run the rest of the suite.

## Economy

- Fewer tests that cover more are preferred to many narrow ones. A new behaviour SHOULD
  extend an existing test, a `pytest.mark.parametrize` table or a shared fixture before it
  gets a test of its own; a test that only repeats what another already pins SHOULD NOT
  be added.
- A test SHOULD pin behaviour through the public path (a backend over a committed trace,
  `runtime(*args)`, a `make` target) rather than private helpers, so one test covers the
  whole chain and survives refactoring.
- `make dev-mutation-sample` lists mutants no test catches: a surviving one points at an
  assertion to add to an existing test, not at a new test file.
- When a failure seen in the session (a CI job, a reviewer's finding, a retry) could have
  been caught by a cheap targeted test or check, the agent SHOULD offer to add it, naming
  the failure it would have caught, where it would go and its size in lines of code. It
  MUST ask before adding it: the offer is not a licence to grow the suite.

## Conventions

- New tests SHOULD reuse committed traces and the fixtures above rather than add new
  files; a new trace MUST be anonymized and as small as the case allows.
- A live scheduler is faked by monkeypatching
  `qtop_py.core_process.execute_shell_batch_commands` to copy traces, as
  `tests/test_poll_policy.py` does; nothing MUST execute `squeue`, `qstat` and the like.
- Test names SHOULD read as the behaviour they pin
  (`test_a_cancelled_wait_raises_and_does_not_stamp`); a docstring is optional.
- Helpers in test modules and `tools/` MUST NOT start with `test`: pytest collects them
  as tests (`tests_for` did); name them by what they return (`covering_tests`).
- Tests SHOULD NOT sleep. Inject a clock (`clock=lambda: now[0]`) where the code takes
  one; a real wait MUST stay well under a second.
- Test files follow the source rules: ASCII only (`"\u2192"`, not the character),
  ruff-formatted, the copyright and SPDX header.
- A test MUST NOT be weakened, skipped or deleted to make a change pass; a
  `pytest.skip` MUST name the missing tool or platform.
