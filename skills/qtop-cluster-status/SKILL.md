---
name: qtop-cluster-status
description: Inspect the live, saved or historical state of an HPC batch cluster (Slurm, PBS/Torque, SGE, OAR, LSF, HTCondor, Flux) or Kubernetes cluster with qtop. Use when someone asks how busy the cluster is, why jobs are pending, which nodes are down or idle, who is using which queue, or what the cluster looked like earlier. Also use when changing qtop itself in a way that alters the cluster state it writes or accepts (a job, node, queue or top-level field, a *_diagnostics block, schedulers/resources.py, core_cluster_state.py, core_state_types.py, core_sample.py anonymization, schema/cluster-state.cue), and before opening or updating a PR that does; skip that part only when the user says so.
---

# qtop cluster status

qtop ("queue-top") turns scheduler output into one compact text view: a job
accounting summary, a worker-node by core occupancy matrix, and a table of
user accounts. It does not change the cluster, but it runs the scheduler's
query commands and writes its outputs, exports and logs to `savepath`
(`/tmp/qtop_results_$USER` by default) and `~/.local/qtop/logs/qtop.log`.

## Take one snapshot

1. Find the command: `qtop --version`, or `./qtop --version` in a checkout.
2. Run qtop once. Never use `-w` (watch mode): it is interactive and does not
   return. For repeated looks, run it again.

   ```sh
   qtop -c OFF -F                     # readable text, auto-detected scheduler
   qtop -b slurm -c OFF -F            # explicit backend; qtop --list-backends names them
   qtop -b slurm -E -O -o savepath=DIR   # JSON export only, into DIR
   qtop -b demo -c OFF                # sanity check, no cluster needed
   ```

   - If a `qtop` MCP server is connected (`python -m qtop_py.mcp`), prefer its
     `cluster_summary`, `list_nodes`, `list_jobs` and `job_status` tools.
   - `-c OFF` keeps ANSI colour codes out of captured output.
   - `-F` shows full node names instead of numbers.
   - `qtop --schema` prints the JSON Schema of the exports: read it before writing a
     script against their fields (from 0.9.20261223).
   - `-E` writes `qtop_json_<timestamp>_<random>.json` into `savepath`; `-O`
     suppresses the screen. Redirecting stdout does not capture the JSON, so
     read the file. It holds `jobs`, `nodes` and `queues` lists.
   - `-G` adds real names via `getent passwd` for every user; it can be slow on
     large LDAP sites, so add it only when names are wanted.
3. Scheduler choice: `-b` wins, then `QTOP_SCHEDULER`, then `scheduler:` in
   qtopconf.yaml. `auto` (the default) takes the first backend whose command
   exists on the host. If the output looks empty or wrong, pass `-b`.
4. A non-zero exit status with a message on stderr means qtop could not
   collect or parse the data. Report that message; do not guess the state.

## Read the output

Summarise in plain language, starting with section 1. Quote raw lines only
when asked.

- **1. Job accounting summary.** `Summary : Total:3 Up:3 Free:2 Nodes | 4/16
  cores | 3=2+1+0 jobs (Total=R+Q+Other)`: nodes in total, up and free; used
  over total cores; jobs as running + queued + other. The `Queueing` line
  gives running + queued per queue or partition; `*` marks a blocked one.
- **2. Worker nodes occupancy.** By default each node is a row (`-T` turns
  nodes into columns). The `Node state` line has one letter per node from the
  scheduler's state, e.g. `b` busy, `-` free, `d` down. Core lines hold one
  user ID character per core: `_` is a free core, `#` a core that node does
  not have.
- **3. User accounts and pool mappings.** Maps each one-character ID to its
  Unix account, with jobs as total >= R + Q + O and the number of nodes used.
- For "why is my job pending": report down or offline nodes, free cores and
  the queue's backlog. qtop shows state, not the scheduler's own reason;
  suggest the scheduler's command (e.g. `squeue -j ID -o %r` on Slurm) for that.

## Without cluster access

- `qtop -b slurm -s DIR` reads saved scheduler output from a directory or tar
  archive instead of running commands. Expected file names per scheduler are
  in docs/documentation.md.
- `qtop --load-sample ARCHIVE` reproduces an anonymized support snapshot made
  with `qtop -L -A`. If it fails to load (damaged, or written by a much newer
  qtop), add `--best-effort` to see what can still be read; say which parts the
  warning reports as dropped.
- Add `-E -O` to either for JSON instead of text.

## Earlier states (instant replay)

In watch mode, qtop keeps each polled cluster state in `savepath` for 24 hours by default
(`auto_delete_old_output_files_after`). To see an earlier moment:

```sh
qtop -R 1823             # today (or yesterday) at 18:23, 2-minute window
qtop -R 1118T1823 1h     # 18 November, 18:23, 1-hour window
qtop -R 20261118T182300  # explicit date and time
```

Replay only exists for times when qtop ran in watch mode on this host with
this savepath, and prints exactly what was on screen then, filters and colour
codes included (`-c OFF` does not strip them). If qtop reports no recorded
instances, say it was not running then; do not reconstruct history.

## Configuration

- Personal settings go in `~/.local/qtop/qtopconf.yaml`, starting from the
  packaged `qtopconf.yaml`. `-o KEY=VALUE` overrides one setting for one run.
- The file uses a YAML subset read by qtop's own parser (docs/yaml-subset.md).
  Edit it as text; do not load and rewrite it with PyYAML.

## Pitfalls

- `-w` never returns in a non-interactive session.
- `--queue-nodes` is experimental: it needs `-e`, and on PBS and OAR also an
  `experimental_queue_nodes` mapping in qtopconf.yaml.
- Hosts may run Python 3.6 (e.g. AlmaLinux 8); do not assume a newer
  interpreter when scripting around qtop.

## Changing the cluster-state contract (qtop contributors)

qtop writes cluster states into `-E` exports, the web JSON and `-L` snapshots,
and reads them back with `--load-sample`, possibly in another release. The
rules are in `docs/cluster-state-model.md`, "Compatibility rules"; these steps
carry out rules 5 and 6 so they are not forgotten.

**When it applies:** the change alters what a state holds or how it is
validated: a field name or value, a closed set of values (such as
`cpu_allocation_source`), a top-level key, a `<name>_diagnostics` block or
counter, or a stricter check. Pure refactors that write and accept exactly the
same states do not need it; say so in one line.

**Override:** the user may skip it or any step ("skip state-compat", "no compat
table this time"), for example on a throwaway branch or while iterating. Then
record `state-compat: skipped (<reason>)` in the commit message or PR
description, so reviewers see it; the CI `state-compat` step honours that note.
Ask before skipping on your own judgment.

Rule 5, change the contract in one PR:

1. Classify the change: additive (older qtop ignores it) or breaking for older
   readers (rename, removal, new value in a closed set, new top-level key,
   stricter check).
2. For a rename or new value, keep an upgrade-on-read (`resources.upgrade_node()`
   or its equivalent) and add a test that loads a state as the older release
   wrote it.
3. Update together:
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

Rule 6, check both directions:

4. Run `make dev-state-compat` (or `python tools/state_compat.py --base <tag>`). It
   collects every committed sample here and in the last release, from a
   temporary git worktree, and validates each side's states with the other's
   code. CI runs the same check on every PR (`make ci-state-compat`); run it
   before pushing anyway, since the job only reports.
5. Read the result:
   - "v<version> (this checkout) reads <release>" must be all samples: newer
     always reads older. If not, add the missing upgrade-on-read; do not weaken
     validation.
   - "<release> reads v<version> (this checkout)" may fail only for a documented
     break: the table needs a row for this version. A break the user accepts
     without a row needs `--allow-forward-break` and the override note above.
6. Report the two lines (samples passed per direction) in your summary and, for
   a PR, in its Validation section.
