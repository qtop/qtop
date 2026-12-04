# AGENTS.md - tests

The top-level `AGENTS.md` applies here too; this file adds the test conventions. Key
words are as defined there (BCP 14).

## Running

```console
make test-changed     # the tests that cover what changed since origin/develop
make agent-check      # everything, on any OS with uv
```

Tests run in parallel under pytest-xdist; `tests/test_web.py` forks a worker and runs
alone. A test MUST therefore write only under `tmp_path` and MUST NOT depend on order,
the network, the real scheduler commands or the user's `$HOME`.

## Where things are

- `tests/plugins/test_<mnemonic>.py` - one backend; its traces are in
  `tests/plugins/<mnemonic>_samples/<case>/`, with `sample-gate.json` holding the
  arguments and output markers the sample gate checks.
- `tests/support.py` - `sample_backend(cls, sample, traces, tmp_path)` builds a backend
  over committed traces; `nodes_by_name` and `write_tar` help around it.
- `tests/conftest.py` - `runtime(*args)` runs the CLI in-process with `HOME`, logs and
  configuration in `tmp_path`, much cheaper than a subprocess; an autouse fixture resets
  once-per-run warnings.
- `tests/test_properties.py` - Hypothesis profiles: `ci` (default) and `nightly`.

## Conventions

- New tests SHOULD reuse committed traces and the fixtures above rather than add new
  files; a new trace MUST be anonymized and as small as the case allows.
- A live scheduler is faked by monkeypatching
  `qtop_py.core_process.execute_shell_batch_commands` to copy traces, as
  `tests/test_poll_policy.py` does; nothing MUST execute `squeue`, `qstat` and the like.
- Test names SHOULD read as the behaviour they pin
  (`test_a_cancelled_wait_raises_and_does_not_stamp`); a docstring is optional.
- Tests SHOULD NOT sleep. Inject a clock (`clock=lambda: now[0]`) where the code takes
  one; a real wait MUST stay well under a second.
- Test files follow the source rules: ASCII only (`"\u2192"`, not the character),
  ruff-formatted, the copyright and SPDX header.
- A test MUST NOT be weakened, skipped or deleted to make a change pass; a
  `pytest.skip` MUST name the missing tool or platform.
