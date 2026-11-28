---
name: state-compat
description: Keep qtop's cluster-state contract compatible across releases. Use whenever a change adds, renames, removes or re-values a job, node, queue or top-level field of the cluster state, a *_diagnostics block or counter, an ExtensionSpec, schedulers/resources.py, core_cluster_state.py, core_state_types.py, core_sample.py anonymization, or schema/cluster-state.cue; and before opening or updating a PR that does. Skip only when the user says so.
---

# State compatibility follow-up

qtop writes cluster states into `-E` exports, the web JSON and `-L` support
snapshots, and reads them back with `--load-sample`, possibly in another release.
The rules are in `docs/cluster-state-model.md`, "Compatibility rules". This skill
carries out rules 5 and 6 for the change at hand, so they are not forgotten.

## When it applies

The change alters what a state holds or how it is validated: a field name or
value, a closed set of values (such as `cpu_allocation_source`), a top-level key,
a `<name>_diagnostics` block or counter, or a stricter check. Pure refactors that
write and accept exactly the same states do not need it; say so in one line.

## Override

The user may skip it or any step ("skip state-compat", "no compat table this
time"), for example for a throwaway branch or while iterating. Then do not run the
steps, and record the skip and its reason in the commit message or PR description
as `state-compat: skipped (<reason>)`, so reviewers see it. Ask before skipping on
your own judgment.

## Steps (rule 5: change the contract in one PR)

1. Classify the change: additive (older qtop ignores it) or breaking for older
   readers (rename, removal, new value in a closed set, new top-level key,
   stricter check).
2. For a rename or new value: keep an upgrade-on-read (`resources.upgrade_node()`
   or its equivalent) and add a test that loads a state as the older release
   wrote it.
3. Update together, in the same PR:
   - `schema/cluster-state.cue` (add optional fields; schema-compat in CI requires
     the new schema to accept everything the old one did, so prefer adding over
     loosening),
   - `tests/schema_cases.json` when versions or structure change,
   - the Python validator and its tests,
   - the "Compatibility across releases" table in `docs/cluster-state-model.md`
     (one row per release that breaks older readers: the change, what newer qtop
     does with older states, what older qtop does with newer ones),
   - a CHANGELOG line under the latest version saying what older qtop does with
     the new states.

## Steps (rule 6: check both directions)

4. Run `make state-compat` (or `python tools/state_compat.py --base <tag>`). It
   collects every committed sample here and in the last release, from a temporary
   git worktree, and validates each side's states with the other's code.
5. Read the result:
   - "v<version> (this checkout) reads <release>" must be all samples: newer always reads
     older. If not, add the missing upgrade-on-read; do not weaken validation.
   - "<release> reads v<version> (this checkout)" may fail only for a documented break: the
     table needs a row for this version. A break the user accepts without a row
     needs `--allow-forward-break` and the override note above.
6. Report the two lines (samples passed per direction) in your summary and, for a
   PR, in its Validation section.

CI runs step 4 on every PR too (the `state-compat` job, `make state-compat-ci`),
so a missed step fails the PR; it passes when the PR description or one of its
commits carries the `state-compat: skipped (<reason>)` note. Run it before
pushing anyway: the job only reports, it does not fix the table or the upgrade.
