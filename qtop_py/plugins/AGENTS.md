# AGENTS.md - scheduler backends

The top-level `AGENTS.md` applies here too; this file adds what a backend needs. Key
words are as defined there (BCP 14). The full guide is "Adding a scheduler backend" in
`docs/documentation.md`.

## Adding a backend

1. Create `qtop_py/plugins/<mnemonic>.py` with one `GenericBatchSystem` subclass. Import
   the interface from `qtop_py/core_api.py` and the state types from
   `qtop_py/core_state_types.py` under `TYPE_CHECKING`. `schedulers/registry.py` finds
   the class, so there is nothing to register.
2. Declare on the class: `default_commands` (trace key to `"output file, command"`),
   `signature_command`, `state_abbreviations` and `get_mnemonic()`. A new backend SHOULD
   start with `experimental = True`.
3. Implement `get_jobs_info`, `get_queues_info` and `get_worker_nodes`. They MUST return
   the neutral cluster state: nothing outside `plugins/` may branch on the scheduler name.
4. Fields beyond the neutral schema MUST be declared in one `ExtensionSpec`
   (`qtop_py/schedulers/extensions.py`), as `oar.py` does, so validation and `-A`
   masking cover them.
5. Commit sample traces in `tests/plugins/<mnemonic>_samples/<case>/`, each with a
   `sample-gate.json` (extra arguments and expected output markers) and its line in
   `tests/plugins/expected-states.json`, written by `make dev-expected-states`, and unit tests in
   `tests/plugins/test_<mnemonic>.py` built with `tests/support.py`'s `sample_backend`.
6. Add a `Feature:` CHANGELOG item and the backend to the repo map in `AGENTS.md`;
   `tests/test_agents_md.py` fails until it is there.

## Rules that bite

- Backends are core (`tests/test_core_boundary.py`): they MUST NOT print, exit, read the
  environment, `qtopconf.yaml` or `$HOME`, or log through the root logger. Settings
  arrive through `options` (`core_api.BackendOptions`) and the `config` argument.
- Scheduler output is untrusted data. A backend MUST raise
  `core_api.SchedulerInputError` naming what is wrong; a bare `ValueError` is reported
  as a possible qtop bug.
- A backend reports raw user and node names: `-A` anonymizes the built state, so it
  MUST NOT read `-A` or `-L` itself.
- `collection_interval` (seconds) makes the backend collect in the background poller;
  `is_simulated = True` exempts a demo backend from the polling policy. A capability
  fallback (`fallback_backend`, `capability_failure`) belongs to the same query.
- Backend switches come from `add_cli_options` and `check_cli_options`, read with
  `getattr(options, NAME, default)`, so the library path works without the CLI.

## Checks

```console
make dev-test-changed            # this backend's tests and those that import it
make sample-gate SAMPLE_GATE_SCHEDULERS=<mnemonic>
```

`tests/test_plugin_conformance.py` checks every registered backend: configuration,
extension fields, and export, anonymization and replay of each committed sample.
