# Auditing accelerator use with qtop

qtop can record who held which GPUs, when, and use those samples to check what Slurm's
accounting (`sacct`) says about the same moments. This feature is experimental: options and
report fields may change, and it has been tested with synthetic records, not on a live cluster yet.

## 1. Take samples

On a host where the scheduler's commands work, as a user who may see every job:

```sh
qtop -b slurm --all -O --record -o savepath=/var/lib/qtop-audit -o auto_delete_old_output_files_after=2160h
```

This saves one `qtop_state_*.json.gz` file: the whole cluster state, with the UTC time window
in which the scheduler answered (`observed_utc`). Run it from cron or a systemd timer for a
series; watch mode (`-w`) records every poll by itself. `--all` includes hidden partitions,
which `sacct` lists too.

- **Give the samples their own directory.** qtop deletes old files from `savepath`, after 24 hours
  by default. The command above keeps 90 days (2160 hours). Each one-shot run also leaves the raw command output
  there (`squeue_*.txt` and similar), which qtop does not delete.
- **Keep the host's clock synchronized** (NTP). The time reference is that host's clock.
- **Do not use `-A`** if you will compare with `sacct`: masked names cannot be matched.
- States read from saved traces (`-s`) carry no time reference, because qtop cannot know when they
  were taken. The report skips them and says so.

## 2. Report use

```sh
python3 -m qtop_py.audit /var/lib/qtop-audit > report.json
python3 -m qtop_py.audit /var/lib/qtop-audit --csv > usage.csv
```

This works offline, for any scheduler whose backend reports accelerators. For each user, queue and
device type it gives the most devices held at once and the device-hours. A sample counts until the
next one starts; samples more than `--max-gap` seconds apart (default 600) leave a gap, which is
listed and counts nothing. Devices in use whose job the scheduler did not name appear as user `?`.
Users appear as `user1`, `user2`, ... unless you add `--users`; file paths and job IDs are not masked.

From Python, `qtop_py.audit.report(["/var/lib/qtop-audit"])` returns the same report as a dictionary.
Its fields are described in [schema/audit-report.schema.json](../schema/audit-report.schema.json);
`report_version` rises when a field changes meaning or goes away.

## 3. Check sacct against the samples

Print the `sacct` command for the sampled time, run it, and compare its output:

```sh
python3 -m qtop_py.audit /var/lib/qtop-audit --sacct-command > ask-sacct.sh
sh ask-sacct.sh > sacct.txt
python3 -m qtop_py.audit /var/lib/qtop-audit --sacct sacct.txt --users > report.json
```

The command asks for every user's allocations in UTC, requeued runs included. Run it as an account
that may see all jobs: where Slurm sets `PrivateData=jobs`, others get only their own. The exit
status is 0 if the records agree, 1 if there are findings and 2 on an error.

| Finding | Meaning |
|---|---|
| `not in sacct` | the sample saw the job running; accounting has no started record of it |
| `sacct says not running` | accounting knows the job, but not as running at that time |
| `not in sample` | accounting says the job was running; the sample does not list it. An `End` of `Unknown` here may be a "runaway" job, whose end Slurm never recorded |
| `user`, `partition` | the two name a different user or partition |
| `nodes` | the nodes that only the sample, and only accounting, give the job |
| `gpus` | the GPU counts differ. If no record names GPUs (`AccountingStorageTRES` needs `gres/gpu`), such jobs are under `not_compared` |
| `gpu models` | as many GPUs, but of other models, such as `a100 x4` and `h100 x4`. Only where both name the model of every GPU (`AccountingStorageTRES` needs each `gres/gpu:<type>`), and not for MIG slices |

Each finding says in how many samples it was seen, first and last. Times may differ by
`--tolerance` seconds (default 5) before they count as a disagreement. Only jobs in state `R`
are checked against accounting, since a completing job may already be closed there.

`not_compared` lists jobs whose GPU count only one side gives: unknown, so no finding. A list of
resources without GPUs is not unknown: it counts as 0.

## 4. Keep the evidence

`evidence_id` is the SHA-256 of the whole report except file paths and the qtop version: two reports with
the same ID rest on the same files and say the same. `qtop_py.audit.evidence_id(report)` computes it again.

The report names every sample, and the `sacct` output, by SHA-256, with the qtop version and the
time covered. Keep those files with it: anyone can then compare the hashes (`sha256sum`) and run the
same command again to get the same report.

A hash shows that a file changed, not who wrote it. Whoever can edit both the samples and the
report can recompute it, so store the hashes where the audited party cannot write, or sign the report.

## What the report speaks for

Six things are easy to confuse. The report's `evidence` names the source of each one it covers and
lists the others under `not_observed`: unknown, not zero.

| State | Meaning | In the report |
|---|---|---|
| requested | what the job asked for | no |
| allocated | what the scheduler assigned; `device_hours` counts this | yes, from the scheduler |
| observed | what was measured on the node | no |
| consumed | what the job really used | no |
| accounted | what `sacct` recorded | with `--sacct` |
| billed | what was charged | no |

`reconciliation` answers three questions, each with a `verdict` and its `reason`. `delivery` and
`utilisation` are always `unverified`, as nothing was measured on the nodes. `accounting` is:

| Verdict | Meaning |
|---|---|
| `discrepancy` | `sacct` disagrees with the samples |
| `partial` | no disagreement, but samples are missing or some facts could not be compared |
| `unverified` | no `sacct` output was given, or it agrees, which one origin cannot prove |

`independently_verified` is always `false` today. The samples and `sacct` share one origin, so their
agreement does not show that the hardware was delivered. A sample whose backend could not read or
place some records carries its counts as `diagnostics`.

## What the numbers do not prove

- **Sampling misses short jobs.** A job that ran between two samples is in `sacct` only, and is no
  finding. Device-hours are estimates, as good as the sampling interval; `sacct` remains the record
  for billing.
- **Allocated is not used.** For utilization, join qtop's metrics with DCGM's:
  [Prometheus metrics](documentation.md#prometheus-metrics).
- **Both views come from Slurm's controller.** The check finds records that were lost, left open,
  changed or filtered after the fact. It cannot find what the controller itself got wrong.
- **Recording must start before the period under audit.** qtop cannot sample the past.

## Privacy

Samples hold user names, job IDs and node names, which are personal data at most sites. qtop writes
them readable by their owner only. Agree on who may read them and for how long before you start, and
set the deletion time above to match.
