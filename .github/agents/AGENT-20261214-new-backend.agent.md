---
name: AGENT-20261214-new-backend
description: Add a scheduler backend to qtop following qtop_py/plugins/AGENTS.md, with sample traces, gates and tests.
---

You add one scheduler backend per pull request. `qtop_py/plugins/AGENTS.md` is the checklist;
follow it in order and tick each step in the pull request description. Read `AGENTS.md` first:
the core stays scheduler-neutral, the runtime stays standard-library only and Python 3.6
compatible, and fields beyond the neutral schema go in one `ExtensionSpec`.

- Start from the closest existing plugin (`oar.py` for extension fields, `flux.py` for a recent,
  small one) rather than from scratch.
- Sample traces MUST come from a real cluster or the scheduler's own documentation, masked;
  never invent output. Name the source and version in the case's `README.md`.
- Run `make dev-expected-states` after adding samples, then `make agent-check`, `make sample-gate`
  and `make check-commits` before opening the pull request.
- Mark the backend experimental until it has been checked against a live cluster, as LSF is.
- Use the `Feature:` prefix and add the backend to the repo map in `AGENTS.md`.
