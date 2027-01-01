# qtop for AI assistants (MCP): questions and answers

`qtop mcp serve`, from the package [qtop-mcp](https://github.com/qtop/qtop-mcp), is a read-only [Model Context Protocol](https://modelcontextprotocol.io)
server. An AI assistant starts it as a child process and talks to it over stdin and stdout. It
opens no port, runs no daemon, and stops when the assistant's session ends.

Until 0.9.20261227 the server was part of qtop. Its command `python -m qtop_py.mcp` still works where
qtop-mcp is installed: it hands over, with `--state` as `--input` and `--max-age` as `--cache-ttl`.

This page answers the questions people ask when they set it up. The reference
table is in [documentation.md](documentation.md#ai-assistants-mcp).

- [Getting started](#getting-started)
- [Connecting assistants](#connecting-assistants)
- [Clusters and data sources](#clusters-and-data-sources)
- [The tools](#the-tools)
- [Asking questions](#asking-questions)
- [Privacy and security](#privacy-and-security)
- [Performance and load on the scheduler](#performance-and-load-on-the-scheduler)
- [Troubleshooting](#troubleshooting)
- [Design questions](#design-questions)

## Getting started

### What does it do?

It gives an assistant tools, above all `cluster_summary`, `list_nodes`, `list_jobs` and
`job_status`. Each tool answers from the cluster state that qtop collects, the same state
that `qtop -E` exports. The assistant can answer "how busy is the GPU partition?" or "why
hasn't my job started?" from live scheduler data, instead of guessing or asking you to paste
`squeue` output.

### What do I need?

- Python 3.8 or newer, with qtop and qtop-mcp in the same environment:
  `pip install qtop git+https://github.com/qtop/qtop-mcp`
- Access to the scheduler commands from wherever the server runs: `squeue`, `sinfo` and
  `scontrol` for Slurm, `kubectl` for Kubernetes, and so on. The server queries the scheduler
  with your own permissions.
- No MCP SDK. Both packages use only the standard library.

### How do I try it without a cluster?

Use the demo backend, which simulates a cluster:

```sh
qtop mcp serve -- -b demo
```

Or use a committed fixture from a checkout:

```sh
qtop mcp serve -- -b slurm -s tests/plugins/slurm_samples/rack_draining
qtop mcp serve -- -b kubernetes -s tests/plugins/kubernetes_samples/basic
```

The server then waits for JSON-RPC messages on stdin. To see it answer, see
[How do I test it by hand?](#how-do-i-test-it-by-hand)

### What is the `--` for?

Arguments before `--` belong to the server. Arguments after it go to qtop, unchanged, every
time the server collects:

```sh
qtop mcp serve --cache-ttl 60 --timeout 90 -- -b slurm -A
#                      |------- server -------|    |- qtop -|
```

| Server option | Default | Meaning |
| --- | --- | --- |
| `--input FILE` | | serve this `-E` export instead of running qtop |
| `--cache-ttl SECS` | 30 | reuse a collected state for this long |
| `--timeout SECS` | 120 | give up on one qtop run after this long |

Any qtop option that selects or masks data works after `--`. Examples: `-b`, `-s`, `-A`,
`-f` (configuration file), `-o key=value`, `--all` (Slurm: every partition) and
`--slurm-summary`. Display options make no difference, because only the export is read.

## Connecting assistants

### How do I add it to Claude Code?

```sh
claude mcp add qtop -- qtop mcp serve -- -b slurm
```

The first `--` ends `claude`'s own options; everything after it is the command to run. To
share the server with everyone working in a repository, add `--scope project`, which writes
`.mcp.json` in the project:

```json
{
  "mcpServers": {
    "qtop": {
      "command": "qtop",
      "args": ["mcp", "serve", "--", "-b", "slurm"]
    }
  }
}
```

Run `claude mcp list` to check that it connects.

### How do I add it to Claude Desktop or another MCP client?

Clients that start stdio servers take the same command and arguments. In Claude Desktop, edit
`claude_desktop_config.json`: on macOS it is in `~/Library/Application Support/Claude/`, and
on Windows in `%APPDATA%\Claude\`. Then restart the app.

```json
{
  "mcpServers": {
    "qtop": {
      "command": "/home/me/.venv/bin/qtop",
      "args": ["mcp", "serve", "--", "-b", "slurm"]
    }
  }
}
```

Desktop apps do not read your shell profile. Give the full path to `qtop`, and set
`PATH` in `env` if the scheduler commands live outside the default path.

### My assistant runs on my laptop, but the cluster is reachable only from a login node. Now what?

Run the server on the login node over SSH. MCP's stdio transport works through `ssh`, because
SSH carries stdin and stdout:

```sh
claude mcp add hpc -- ssh -T login.example.org qtop mcp serve -- -b slurm
```

```json
{
  "mcpServers": {
    "hpc": {
      "command": "ssh",
      "args": ["-T", "-o", "BatchMode=yes", "login.example.org",
               "qtop", "mcp", "serve", "--", "-b", "slurm"]
    }
  }
}
```

- Use key-based login (`BatchMode=yes` fails instead of prompting), or an existing
  `ControlMaster` connection. The assistant cannot type a password.
- `-T` disables the terminal, which would otherwise mangle the protocol stream.
- Nothing listens on the login node, and no port is forwarded. The server lives exactly as
  long as the SSH session.
- If the login node needs `module load python` first, wrap the command:
  `ssh -T login 'module load qtop && exec qtop mcp serve -- -b slurm'`.

### Can I connect several clusters at once?

Yes. Add one server per cluster under different names. The assistant sees each tool once per
server, for example `hpc-a` and `hpc-b`:

```sh
claude mcp add hpc-a -- ssh -T login-a.example.org qtop mcp serve -- -b slurm
claude mcp add hpc-b -- ssh -T login-b.example.org qtop mcp serve -- -b pbs
claude mcp add gpu-k8s -- qtop mcp serve -- -b kubernetes
```

For Kubernetes, the server uses kubectl's current context. To pin a cluster, set
`KUBECONFIG` in the server's `env`.

## Clusters and data sources

### Which schedulers work?

Every qtop backend: Slurm (text and JSON), PBS/Torque, SGE and OAR, and the experimental
ones that `qtop --list-backends` marks. With no `-b`, qtop detects the
scheduler, as it does on the command line.

### Can it answer from a saved state, with no scheduler access at all?

Yes. Serve an `-E` export:

```sh
qtop -b slurm -E -O -o savepath=/tmp/snap          # once, on the cluster
qtop mcp serve --input /tmp/snap/qtop_json_20261201T090000_ab12cd34.json
```

This suits a post-mortem ("what did the cluster look like during the outage?") or a support
case. To ask about someone else's cluster, have them send an anonymized support archive
(`qtop -L -A`). Load it with `qtop --load-sample ARCHIVE -E -O`, then serve the export.
An export does not say when it was collected, so `collected_at` is `null` and
`file_modified_at` gives the file's own time. To keep the real time, serve a state saved with
`--record` instead (`qtop_state_*.json.gz`).
With `--input`, the server reads the file again after `--cache-ttl` seconds, so you can replace
the file while the session runs.

### Does it see what the terminal view shows?

It sees what `-E` exports: every job, node and queue the backend reports. It does not apply
the display's filters, sorting or ID colouring. A node's `tier` uses the same rules as
`--node-state-bg`: free, partial, full, reserved or unavailable.

## The tools

### What tools are there, and what do they return?

These four are always there; `qtop-mcp tools` lists all, with their schemas.

| Tool | Arguments (all optional unless marked) | Returns |
| --- | --- | --- |
| `cluster_summary` | | nodes per tier, CPU and accelerator totals, job totals, queues |
| `list_nodes` | `tier`, `queue`, `name_prefix`, `limit` | per node: state, tier, queues, cores, accelerators, job IDs |
| `list_jobs` | `user`, `queue`, `state`, `limit` | per job: user, state, queue, nodes |
| `job_status` | `job_id` (required) | the job's record, then its placement or its place in the queue |

Every result starts with `collected_at` (UTC, or `null` if unknown) and `max_age_seconds`, so
the assistant can say how fresh its answer is. `limit` defaults to 100, at most 1000. `matched` and `truncated`
tell when there was more.

### What does `cluster_summary` look like?

Here is the response for the `rack_draining` Slurm fixture: 18 GPU nodes, one of them
drained.

```json
{
  "collected_at": "2026-12-01T09:00:00Z",
  "max_age_seconds": 30.0,
  "nodes": {"total": 18, "free": 0, "partial": 0, "full": 17, "reserved": 0, "unavailable": 1},
  "cpus": {"total": 2592, "allocated": 2592},
  "accelerators": {"gpu": {"total": 72, "allocated": 72}},
  "jobs": {"total": 11, "running": 3, "queued": 8},
  "queues": [
    {"name": "debug", "running": 0, "queued": 2, "state": "up", "limit": "--"},
    {"name": "gpu", "running": 3, "queued": 6, "state": "up", "limit": "--"}
  ]
}
```

### What does `list_nodes` return for `{"tier": "unavailable"}`?

```json
{
  "matched": 1,
  "nodes": [
    {
      "name": "gpu013", "state": "d", "tier": "unavailable", "queues": ["debug", "gpu"],
      "cpus": 144, "cpus_allocated": 144,
      "accelerators": [{"kind": "gpu", "count": 4}],
      "accelerators_allocated": [{"kind": "gpu", "count": 4}],
      "jobs": ["481310"]
    }
  ],
  "truncated": false
}
```

`state` is the scheduler's state letter, as qtop shows it in the matrix. `d` means down or
draining. The node still runs job 481310, so its cores stay allocated while it drains.

### What does `job_status` say about a waiting job?

```json
{
  "job": {
    "id": "481364", "user": "bob", "state": "PD", "queue": "gpu",
    "accounting_state": "queued",
    "slurm_tres_alloc": "cpu=144,mem=864G,node=1,billing=144,gres/gpu=4",
    "slurm_tres_per_node": "gres/gpu:4"
  },
  "placement": [],
  "waiting": {
    "listed_position": 2,
    "listed_waiting_in_queue": 6,
    "queue_nodes_with_free_cpus": 0,
    "note": "listed_position is the scheduler's listing order among unplaced jobs in this queue, not its priority order"
  }
}
```

The `job` record keeps the backend's own fields, here the Slurm TRES request. For a running
job, `placement` lists each node with its cores, accelerators and, where the scheduler
reports them, `device_indices`.

### Is `listed_position` the job's priority rank?

No. It is the order in which the scheduler listed the queue's unplaced jobs. On many Slurm
sites that is close to priority order, but nothing guarantees it, and backfill can start a
later job first. The note in the response says so, so a well-behaved assistant will not
claim "you are second in line". An explanation based on priorities and estimated start
times is planned as `qtop --why`.

### What happens when a tool call goes wrong?

Argument errors, a missing job and a failed collection come back as a normal result with
`"isError": true`, and the assistant reads the message:

```json
{"content": [{"type": "text", "text": "limit must be an integer from 1 to 1000"}], "isError": true}
{"content": [{"type": "text", "text": "no job 999 in the current cluster state (finished, or never seen by this scheduler query)"}], "isError": true}
{"content": [{"type": "text", "text": "qtop failed: qtop: Cannot execute scheduler command \"squeue ...\": No such file or directory. Check PATH or load the scheduler module."}], "isError": true}
```

Protocol mistakes get JSON-RPC errors: an unknown tool or method, a message that is not
JSON, a batch, or a message over 1 MiB.

## Asking questions

### What can I ask?

The assistant chooses the tools. Questions that work well:

| You ask | The assistant calls |
| --- | --- |
| "How busy is the cluster right now?" | `cluster_summary` |
| "Which nodes are down or draining, and what is still running on them?" | `list_nodes {"tier": "unavailable"}` |
| "Are there free GPUs in the gpu partition?" | `cluster_summary`, then `list_nodes {"queue": "gpu", "tier": "partial"}` |
| "Why hasn't job 481364 started?" | `job_status {"job_id": "481364"}`, often `cluster_summary` too |
| "Where is job 481318 running, and on which GPUs?" | `job_status {"job_id": "481318"}` |
| "What is alice running?" | `list_jobs {"user": "alice"}` |
| "How long is the debug queue?" | `list_jobs {"queue": "debug", "state": "PD"}` |
| "Which nodes in rack c3 are idle?" | `list_nodes {"name_prefix": "c3", "tier": "free"}` |
| "Compare cluster A and cluster B" | `cluster_summary` on each connected server |

### What does a typical exchange look like?

> **You:** My job 481364 has been pending for an hour. Should I move it to another partition?
>
> **Assistant:** *(calls `job_status`, then `cluster_summary`)* Job 481364 asks for one node
> with 4 GPUs in `gpu`. Every one of the 72 GPUs is allocated, and gpu013 is draining. Your
> job is listed second of 6 waiting jobs in `gpu`. That is listing order, not necessarily
> priority. `debug` has 2 jobs waiting and none running, and no partition has free GPUs, so
> moving the job is unlikely to help until something finishes.

The assistant phrases the answer itself. Every number in it comes from the tool results.

### Does the assistant know my scheduler's state codes?

It sees the backend's codes (`R`, `PD`, `CG` for Slurm; `Q`, `P`, `R`, `E` for Kubernetes
pods). Each job also carries `accounting_state` where the backend sets it: running, queued
or other. Most assistants read the codes correctly from context. To filter `list_jobs` by
state, they pass the scheduler's own code.

### Can it cancel, hold or resubmit jobs?

No. Every tool is read-only and declares `readOnlyHint`. The server runs qtop, and qtop only
runs the scheduler's query commands. No tool call can make it run anything else; see the
next section.

## Privacy and security

### What does the model see?

Everything the tools return: user names, job IDs, node names, queue names and, on Slurm,
resource requests. Add `-A` after `--` to mask user, job and node names before they leave
qtop:

```sh
claude mcp add qtop -- qtop mcp serve -- -b slurm -A
```

A masked name means the same user, job or node until the server stops, so the assistant can
still say "the user with the most running jobs" or ask again about one job. It cannot name
the user. After a restart the names are assigned anew. Write `-A` on its own, not joined to
other letters as in `-GA`: each collection would then number the names afresh. Without `-A`,
consider who can read your assistant's transcripts and what your site's policy allows.

### Can a prompt, or a malicious job name, make it run a command?

No.

- Collection always runs the same command line: the server's own Python running
  `-m qtop_py.qtop`, the arguments fixed when the server started, and
  `--record -O -c OFF -o savepath=<temporary dir>`.
  The process starts from an argument list, never through a shell.
- Tool arguments only filter records that were already collected. They are checked against
  each tool's schema: known names only, typed, 1-256 printable characters, `limit` from 1
  to 1000. They never reach a command line. The test suite checks this with arguments such
  as `$(id); -b pbs`.
- Text from the scheduler, such as a job name a user chose, reaches the model as data in
  JSON strings. Treat it as you would any user-supplied text in a prompt.

### Does it open a network port?

No. It reads stdin and writes stdout. Over SSH, the SSH session is the only connection. For
a dashboard that many people share, use [`--metrics-out`](documentation.md#prometheus-metrics)
with Prometheus instead.

### Whose permissions does it use?

Yours, or those of the account the assistant runs as: the same permissions as typing `qtop`
yourself. On Kubernetes, that means your kubeconfig and RBAC. A user who cannot list pods in
a namespace sees no pods from it.

## Performance and load on the scheduler

### How often does it query the scheduler?

At most once per `--cache-ttl` seconds (default 30), however many tool calls the assistant
makes. Each collection is one `qtop -E` run: on Slurm, the usual `sinfo`, `squeue` and
`scontrol` calls. A chatty assistant making 40 calls in a minute still triggers at most 2
collections. On large sites, raise the interval:

```sh
qtop mcp serve --cache-ttl 120 -- -b slurm
```

### Collection is slow on our big cluster. What can I do?

- Raise `--timeout` (default 120 s) if qtop itself needs longer.
- Use `--slurm-summary` after `--` to skip the per-job `scontrol` details. Placement then
  becomes estimated.
- Raise `--cache-ttl`, so that most questions reuse a recent state.
- Point several users at one shared export with `--input` and refresh it from cron. The
  scheduler then sees one query per interval for everyone.

## Troubleshooting

### How do I test it by hand?

Pipe messages in, one JSON object per line:

```sh
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"me","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"cluster_summary","arguments":{}}}' |
qtop mcp serve -- -b demo
```

Each answer is one line of JSON on stdout. Pipe it through `python3 -m json.tool --json-lines`
to read it. For an interactive view, the MCP Inspector starts the server for you:
`npx @modelcontextprotocol/inspector qtop mcp serve -- -b demo`.

### The client says the server failed to start or disconnected.

1. Run the exact command from the client's configuration in a terminal. If it exits at once
   with an error, the client sees the same thing.
2. `no installed package provides this command`: install qtop-mcp into the environment of this
   `qtop`, or give the full path to the `qtop` that has it.
3. On SSH: try `ssh -T -o BatchMode=yes HOST true`. Anything that prompts, or prints a
   banner on stdout from `.bashrc`, breaks the protocol. Keep login scripts quiet for
   non-interactive shells.

### Every tool returns `qtop failed: ...`

The message is the last line qtop printed on stderr. Run qtop with the same arguments to see
all of it:

```sh
qtop -b slurm -E -O -c OFF        # the arguments after -- in your configuration
```

Typical causes: the scheduler command is not on the server's `PATH` (desktop apps start with
a minimal `PATH`), the wrong `-b`, or no permission to query.

### The answers are out of date.

Look at `collected_at`. Results are reused for `--cache-ttl` seconds; lower it if you need
fresher data. With `--input`, the file itself may be old: `collected_at` is then the time it
was recorded, or `null` for an `-E` export.

### Where are the logs?

The server writes warnings to stderr. Most clients keep that in a log (Claude Code:
`claude --debug`). qtop's own log stays where it always is, `~/.local/qtop/logs/qtop.log`.
Nothing but protocol messages ever goes to stdout.

## Design questions

### Why stdio and not HTTP?

- An HTTP server would need a port, authentication, TLS and a service to run. Each of those
  is a new attack surface (PySCG-0040 and PySCG-0055 in
  [secure-coding-pyscg.md](OpenSSF/secure-coding-pyscg.md)).
- With stdio, the assistant owns the process, and it disappears with the session.
- Remote access works through SSH, which every HPC site already runs and secures.

### Why not the official MCP Python SDK?

It needs Python 3.10 or newer, and qtop-mcp supports 3.8 because many login nodes still run old
system interpreters. The protocol subset the server needs is small: initialize, ping,
tools/list and tools/call, as line-delimited JSON-RPC 2.0. The standard library covers it.
Protocol versions 2024-11-05 to 2026-07-28 are accepted. A client that asks for
another version is offered the newest.

### Why does collection run qtop in a subprocess instead of in the server?

- It reuses everything the command line already does: configuration files, backend options,
  anonymization, timeouts and limits.
- Each collection starts from a clean process.
- A crash or hang in a scheduler command cannot take the server down. A slow run ends at
  `--timeout`.

### How does this relate to the `qtop-cluster-status` skill?

The skill ([skills/qtop-cluster-status](../skills/qtop-cluster-status/SKILL.md)) teaches an
assistant to run qtop through a shell. The MCP server gives the assistant structured tools
instead, so it needs no shell access. When both are present, the skill tells the assistant
to prefer the tools.

### What is planned?

- `qtop --why`: priorities and estimated start times. `job_status` will report them in place
  of the listing order.
- Kueue ClusterQueue quotas.
- Tools that answer from saved history.

Suggestions are welcome as GitHub issues.
