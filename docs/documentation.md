qtop guide
==========

-  [Introduction](#introduction)
-  [Architecture and source map](architecture.md)
-  [Quickstart](#quickstart)
-  [Demo case study](#demo-case-study)
-  [Bundled scheduler case studies](#bundled-scheduler-case-studies)
-  [Output walkthrough](#output-walkthrough)
-  [Watchmode](#watch-mode)
-  [Instant Replay](#instant-replay)
-  [Customisation](#customisation)
-  [Capture and JSON export](#capture-and-json-export)
-  [Command-line arguments](#command-line-arguments)
-  [Usage tips](#usage-tips)

Introduction
------------

### Background

qtop began as a bash script by @fgeorgatos and was rewritten from scratch in Python,
which made it extensible: each scheduler is a separate plugin that feeds the same
display. `qtop --list-backends` names the supported ones. Every change is tested against
sample scheduler output for each of them, on Python 3.6 and on current versions.

### Goals

qtop summarizes, textually and visually, the state of a Resource
Management System, along with relevant cluster information. It gathers
information from the Resource Management System and organises it in a
compact yet illustrative format for easy access. Expandability and
configurability were deemed very important and were taken into account
from the very early stages of designing qtop. What's more, it is
intended that the information gathered by qtop can be reused by other
developers or system administrators, either for other purposes or in
different visualisation formats/media. For this reason, qtop exports the
gathered information to a convenient JSON format. The project also goes
to great lengths to keep qtop dependency-free. That means, you don't
have to download or install anything extra; qtop works out of the box!

Quickstart
----------

The absolute simplest way to get qtop to display *anything* is by
invoking it in demo mode:

```sh
./qtop -b demo
```

When used, the ``-b`` switch must always be followed by one of the
supported batch systems; ``qtop --list-backends`` names them, with their commands.

That should create and destroy fictional jobs in fictional machines from
fictional users, and display all that in color. The data produced will
probably be more than a screenful, so most of it scrolls up and away. To
follow it, use:

```sh
./qtop -b demo -w
```

which keeps updating the screen with freshly made-up data, and also
keeps you at the beginning of it. This is called the [watch mode](#watch-mode). You'll notice that this time it's the end that
you cannot see, so now would be a good time to introduce
[keybindings](#keyboard-shortcuts) to move around.

Most of what you can see on screen is customisable **on-the-fly** by
editing a [configuration file](#customisation). Some modifications
can also be accomplished by using the aforementioned
[keybindings](#keyboard-shortcuts).

Demo case study
---------------

Use demo mode when you want to learn qtop's display without access to a
live PBS, SGE, OAR, or Slurm cluster. The demo backend generates fictional
worker nodes, jobs, queues, and users, so it is useful for checking the
layout and keyboard workflow before pointing qtop at production
scheduler data.

Start with a one-shot render:

```sh
./qtop -b demo
```

Then try the same input with common display switches:

```sh
./qtop -b demo -FT
```

This combines two useful view changes:

-  ``-F`` shows full worker node names instead of compact numbers.
-  ``-T`` transposes the worker-node matrix so nodes are rows instead
   of columns.

For a large demo view, let the output overflow horizontally and inspect
it with ``less``:

```sh
./qtop -b demo -l | less -RS
```

For an interactive session, use watch mode. The optional value after
``-w`` is the refresh interval in seconds:

```sh
./qtop -b demo -w 10
```

While in watch mode, the movement keys from [Keyboard shortcuts](#keyboard-shortcuts) let you move through the matrix,
transpose it, switch node ID display, apply filters, or quit.

### NVL72 demo

`-b demo72` simulates one GB200 NVL72 rack, a single NVLink domain: 18 compute
trays (`tray01`..`tray18`), each with 4 GPUs and 144 Grace cores, 36 per GPU.
A training job holds a run of whole trays, inference and debug jobs take 1, 2 or
4 GPUs of one tray, a tray may be down, a full-rack job waits, and one job's GPU
details are missing, so its GPUs show as `?`. The jobs change every 20 seconds, and belong to
LHC and grid pool accounts, whose names `-G` shows:

```sh
./qtop -b demo72 -FGw
./qtop -b demo72 -o accelerator_map=before
```

The trays carry the same Slurm GPU records as live Slurm data, so the
[GPU cells in the matrix](#accelerators-by-node-slurm), `-A`, exports and replay work
as they do on a real cluster.

### Job array demo

`-b demo_slurm_arrays` explains a Slurm bug that qtop found
([SchedMD/slurm#253](https://github.com/SchedMD/slurm/pull/253)) to an audience:

```sh
./qtop -b demo_slurm_arrays -Gw
```

On the NVL72 rack of `demo72`, two LHC pool accounts each submit 11 one-GPU tasks
and run one task per tray: `cmsprd` (`--array=0-10`) and `atlasprd`
(`--array=0-30:3`). `squeue -r` leaves out the last waiting task of an evenly
stepped array while more than 5 tasks wait:

| Trays the arrays span | Tasks waiting in each | `cmsprd` jobs | `atlasprd` jobs |
|---|---|---|---|
| none | 11 | 11 | 10 |
| 4 | 7 | 11 | 10 |
| 5 | 6 | 11 | 10 |
| 6 | 5 | 11 | 11 |
| 5, the last tasks | 0 | 5 | 5 |

The story starts with qtop. Each row is a scene of 4 seconds, 20 in all, and a note
below the display says what it shows. Jobs of the other pool accounts keep the rest
of the rack busy; `-G` shows the simulated accounts' GECOS names.

Bundled scheduler case studies
------------------------------

The ``qtop_py/contrib`` directory contains captured scheduler snapshots
for quick checks without access to a live cluster:

```sh
./qtop -s qtop_py/contrib -c ON -Fadvv -b sge
./qtop -s qtop_py/contrib -c ON -Frdvvv -b oar
./qtop -s qtop_py/contrib -c ON -raF -b pbs
```

Use ``-s`` for saved scheduler files and ``-b`` for the matching parser.

Output walkthrough
------------------

### The three qtop sections

The information that qtop conveys when run can be divided into three
sections:

#### Accounting Summary

-  number of nodes (Total:available (online):Free (non-exclusive))
-  number of cores (available/total)
-  number of jobs (running/queued)
-  queue names, along with running/queued jobs info for every queue

![Accounting Summary](images/accounting_summary.png)

*Accounting Summary*

If a queue is denoted as blocked in the Resource Management System, it
will be marked with an asterisk.

#### Worker Nodes Occupancy

The heart of qtop lies in this sector, which is essentially a matrix
(potentially wrapped at the end of the terminal, resulting in a series
of matrices), modular in nature. There are two ways to visualise the
matrix, one where the columns are worker nodes and the rows are the node
characteristics, and another where the matrix is transposed, i.e. the
**rows** are the worker nodes and the columns are their characteristics.
We'll be referring to the first form in our examples, which was also the
original form used in old qtop.

The default characteristics are the node state, the names of the queues
involved and the job per core allocation table.

This, however, is customisable: as long as there are characteristics of
interest existing in the Resource Management System input file, the User
should be able to describe the characteristic inside the config file and
have a new vector spawn inside the matrix.

One dimension is used to array the worker nodes and another to expand
the worker node characteristics (individual cores, node state,
associated queues etc). ![worker nodes occupancy](images/wn_occupancy.png)

The default elements displayed are:

Worker node ID (virtual or real node name)

![Worker Nodes ID](images/wnid.png)

*worker nodes ID*

The options here are either the real full name of the worker nodes, or a
numbering scheme. If the worker node numbering is atypical, e.g. from
``pc23`` there's a jump to ``pc-b-145``, the standard representation
scheme will represent such gaps with non-existent worker nodes, which
might not always be desirable. Hence, a remapping mechanism will be put
in place, giving consistent numbering starting from zero, to all nodes
belonging to the cluster.

Node state

![Node state](images/node_state.png)

*Node state*

The node state is denoted with the first letter of the state. For PBS,
for example:

-  **j**: job-exclusive
-  **b**: busy
-  **o**: offline
-  **d**: down
-  **v**: various, when the vnodes of one OpenPBS or PBS Pro host differ

The symbol "**-**" is used when the node is free.

#### Node state backgrounds

``--node-state-bg [SCHEME]`` colours the background of each node state cell by the
node's tier, in every backend. Two schemes colour the same five tiers:
``health`` (the default) keeps red for nodes that are down, and shows busy-full
nodes blue; ``availability`` reads as a traffic light of the room left for work,
so a full node is red.

| Tier | Node | `availability` | `health` |
|---|---|---|---|
| `free` | no core in use | green | green |
| `partial` | some cores in use, some free | orange | cyan |
| `full` | every core in use (or state `j` when the backend reports no cores) | red | blue |
| `reserved` | state `r`, or Slurm's PLANNED flag (`p`) | blue | magenta |
| `unavailable` | down, offline or unknown (`d`, `o`, `?`; SGE `u`, `E`, `s`, `S`, `D`, `C`), or a Slurm flag that takes it out of service: not responding, reboot, maintenance, powering up or down, powered off | gray | red |

```sh
qtop --node-state-bg            # health
qtop --node-state-bg availability
```

Degraded (`g`) and completing (`+`) Slurm nodes keep the tier of their cores.
Accelerators do not count: a node with idle cores and busy GPUs is `partial`.
The `availability` orange is a 256-colour code; on a 16-colour terminal
set `partial: BlackOnOrange`, which shows yellow. Each tier's colour can be
changed per scheme in ``qtopconf.yaml``; unset tiers keep the defaults:

```yaml
nodestate_backgrounds:
  availability:
    partial: BlackOnOrange
  health:
    unavailable: Red_LOnGrayBG
```

Queue names

![Queue name](images/queue_name.png)

*Queue name*

The queue names sector shows the initials of the queue names loaded with
jobs running on the specific worker node. The full names of the queues
show up earlier in the Accounting Summary, color-coded in the same way.
So if you have queues all starting with the same letter, e.g. grid3000M,
grid2000M, grid5000M, the colouring will help you see which is which.

Job allocation table

![Cores](images/cores.png)

*Cores*

The jobs are displayed via their owner, who is given a single-character
ID. The mapping is shown on the [User account information](#user-account-information) section. An underscore '\_'
denotes a free core. A hash symbol '#' means that the core in this
position does not exist on this worker node. If, for example, a
hundred-node cluster consists of 96 worker nodes of 32 cores and 4
worker nodes of 16 cores, the last 16 core position in those 4 worker
nodes will be substituted with the hash symbol.

#### User account information

![User accounts and pool mappings](images/user_accounts.png)

*user accounts*

-  ``id`` is a symbol denoting a unique unix account
-  the jobs of every user, with distinct mention for the running jobs
   vs. the total number of jobs (including the finished ones)
-  the name of the unix account
-  optional GECOS details (``-G``) and primary Unix group (``--show-groups``)

Rows follow the displayed ``id`` column: the configured ``possible_ids``
order normally, or alphabetical ID order with ``fill_with_user_firstletter``.
Rows sharing an ID use ascending username order, regardless of job counts.
Overflow rows marked ``*`` appear last, also ordered by username. Sorting the
table does not change user IDs or the color precedence of shared IDs.

``-4`` adds a totals row. qtop reads account details only when asked: without
``-G`` the GECOS column stays empty and no account data is looked up. With
``-G``, qtop runs ``extract_info.user_details_cache``
(``cat $HOME/.local/qtop/getent_passwd.txt``) when that file exists, and does
not ask the directory service at all. Otherwise it runs
``extract_info.user_details_realtime`` (``getent passwd``) for the users in the
table, once per user while qtop runs, so a refreshing qtop does not query the
directory on every frame. qtop never writes the cache; create or refresh it
with ``getent passwd > ~/.local/qtop/getent_passwd.txt``, or from a site-wide
export.
``--show-groups`` resolves each user's primary Unix group through the local
account database. Neither option requires a Grid pool-mapping command.

IDs are handed out in ``user_id_ranking`` order: with the default
``possible_ids``, ``0``-``9`` go to the top ten users. Count keys come first, each
ranking higher counts first: ``all`` (every job, any state), ``R+Q``, ``R``,
``Q``. The list must end with ``name_desc`` or ``name_asc``, so ties resolve the
same way on every refresh and every replay of a sample. The default
``[all, R, name_desc]`` breaks ties among equal totals by running jobs;
``[all, name_desc]`` reproduces the 2012 shell qtop exactly.

``user_accounts_header`` is the note printed after the table title, at most
200 characters on one line; ``{ranking}`` expands to the active
``user_id_ranking``. ``''`` prints no note, ``--classic`` shows the
scheduler's own note instead, and anonymized samples (``-L -A``) reset it to
the default, since free text may identify the site.

```yaml
user_id_ranking:
  - all
  - R
  - name_desc
user_accounts_header: '(ranked by {ranking})'
```

The state columns after ``jobs >=`` are tunable; the default is ``R + Q + O``
(O, other, counts the jobs in neither state, as in the Summary).
``accounts_states`` lists state keys from ``state_abbreviations``, in display
order; ``other_of_user`` counts jobs in none of the listed states, and an entry
may be a ``{state key: label}`` mapping when first-letter labels collide.
``summary_states`` does the same for the Summary line, shown as
``Total=R+Q+Other`` with blue, green, orange and yellow backgrounds (orange
needs a 256-colour terminal, ``TERM=*256color`` or ``COLORTERM`` set, and is red
elsewhere; with ``-c OFF`` on a terminal the counts are in reverse video). Unset, R
and Q are the scheduler-reported totals and Other counts the listed jobs in
neither state; set, every count comes from the job list instead, which may
differ slightly from the scheduler's own totals.

``summary_colours`` overrides those colours with colormap names, in the order
Total, R, Q, Other; a shorter list is reused in turn. Per-user Total, R and Q
counts and compact queue R/Q counts use the same backgrounds. The independent
Account totals section paints all its state counts like the Summary. The rest
of the Summary line and of the Totals row is in the cyan of the word Summary.
With red-green colour blindness, green R and orange or red Q are hard to tell
apart; ``BlackOnPink`` (magenta) for Q keeps them distinct on any terminal:

```yaml
summary_colours:
  - WhiteOnBlue
  - BlackOnGreen
  - BlackOnPink
  - BlackOnGold
```

On PBS the default Summary R and Q are ``qstat -q``'s queue totals, while the
accounts table counts ``qstat``'s job list, so the two can differ by a few jobs:
the commands run moments apart, and ``qstat -q`` also counts jobs the job list
may not show. The bundled PBS sample shows ``10955=7590+3365+0`` against a
totals row of ``10954``, ``7588`` R and ``3365`` Q. This is in the input, not
in qtop; set ``summary_states`` to count the job list on both sides.
``qstat -q``'s Que also counts W and H jobs, so Other is only the listed jobs
beyond R and Q; with an empty ``qstat -q`` the Summary counts the job list.

```yaml
accounts_states:
  - running_of_user
  - cancelled_of_user
  - queued_of_user
  - expired_of_user: X
  - other_of_user
summary_states:
  - running_of_user
  - queued_of_user
  - other_of_user
summary_colours:
  - BlackOnBlue
  - BlackOnGreen
  - WhiteOnRed
  - BlackOnGold
```

Slurm default job counts include held/requeued jobs (RD, RH, SE) in Q.
Configuring jobs (CF) already have allocated nodes and count as Other.
The summary and default account columns share normalized accounting; explicit
``accounts_states`` / ``summary_states`` retain the configured detailed states.

### Palettes

``palettes.yaml``, next to ``qtopconf.yaml``, defines the colour palettes; in
watch mode ``p`` cycles forward and ``P`` backward through its ``PALETTES``
list, starting with the first. There are 20 palettes; uncomment the extra
entries in that list to enable them.
The active list contains, in order, ``default``, ``green-monitor`` (monochrome in
phosphor-green tones), ``solarized-dark``, ``gruvbox``, ``okabe-ito``
(colour-blind safe) and ``monochrome`` (bold, underline and reverse). A palette
maps colormap colour names to ANSI SGR codes, digits and ``;`` only, and keeps
the default colour for any name it leaves out. A ``palettes.yaml`` in the system
directory or ``~/.local/qtop/`` reorders the list or changes palettes, colour by
colour. The palettes use 256-colour codes and leave the terminal background alone.

Startup prints a flushed dot to stderr when each scheduler source first opens
and closes (three sources produce six dots). Later refreshes stay quiet.

Watch mode
----------

The watch mode is a step-up from the original implementation, where the
user was able to run qtop with ``watch -d`` prepended, so as to be able
to watch an almost real-time evolution of the system monitored. Alas,
there was no way to retain qtop's coloring information with watch (not
in older versions of watch, anyway). An in-house implementation of watch
was hence inspired, and along with that came new features that original
watch doesn't provide, giving interactivity to the user, in an
ncurses-like fashion.

Watch mode supports:

-  navigation through a big matrix, as if more/less were used (more or
   less ;) with vim-like commands
-  matrix transposition (switch between rows<->columns)
-  node ID type switch (from proper full node name to bare numbering)
-  coloring code switch (user id coloring/queue coloring)
-  real-time filtering of nodes according to name substring or
   RegEx/node state/node number

### Keyboard shortcuts

#### Navigation

| shortcut | function |
| --- | --- |
| j / Space | scroll down one screen |
| k / Backspace | scroll up one screen |
| h / l | scroll left / right half a screen |
| g / K / Home | scroll to the first displayed line |
| G / J / End | scroll to the last page |
| 0 / $ | scroll to the left / right edge |
| R | reset the viewport |
| Up / Down arrows | scroll one displayed row |
| Left / Right arrows | scroll left / right half a screen |
| PageUp / PageDown | scroll one page |
| /text, Enter | search forward for literal text; wrap at the end |
| n / N | next / previous search match |
| :42, Enter | jump to displayed line 42 (one-based) |

#### View and session controls

| shortcut | function |
| --- | --- |
| f or \\ | filter worker nodes with a query (below) |
| F | switch full names / numbered node labels |
| H or * | highlight cores with a query (below) |
| Esc | clear the filter, then the highlight, then the sort |
| m | switch core coloring by user / queue |
| p / P | cycle palettes forward / backward in ``palettes.yaml`` |
| Q | cycle compact / expanded / clipped / hidden Queueing layouts |
| r | cycle all / real / used CPU lines |
| s | sort worker nodes with a query such as ``state,cores reverse`` (below) |
| < / > | change the main sort key |
| I | reverse the sort |
| u, then an ID | highlight the user with that ID in the account table; the same ID again turns it off |
| S | stack each node's jobs from its first core / show scheduler core placement (``stack_jobs_per_node``) |
| t | transpose the matrix |
| 1, 2, 3 | show / hide sections 1-3 (as ``-1``, ``-2``, ``-3``) |
| 4 | show / hide independent section 4, Account totals (as ``-4``) |

#### Filter and highlight queries

``f`` and ``H`` edit a one-line query on the bottom row, starting from the
active one: Enter applies it, an empty query clears it, Esc cancels. Terms are
separated by spaces and each is ``field:value,value``; a comma means any of the
values, a space means all terms. Under the header, a status line names the
active filter, sort and highlight.

| query | effect |
| --- | --- |
| ``state:d,o`` | keep nodes in state ``d`` or ``o`` (the state letters of the matrix) |
| ``node:^gpu`` or ``gpu`` | keep nodes whose short name matches the regex |
| ``accel:any``, ``accel:tpu`` or ``accel:a100`` | keep nodes with accelerators, of that kind (``gpu``, ``tpu``, ``npu``) or with that text in the type |
| ``num:1-8`` | keep the nodes at those positions |
| ``queue:short`` | keep nodes that serve the queue |
| ``!state:d !login`` | drop down nodes and nodes whose name matches ``login`` |
| ``user:alice,bob`` or ``alice`` | highlight the cores of users matching either regex |
| ``id:3`` | highlight the cores of the user with ID ``3`` in the account table |
| ``user:alice queue:gpu`` | highlight alice's cores in queue gpu |

A query sets the same rules as ``filtering:`` and ``highlight:`` in
``qtopconf.yaml``, and the prompt shows configured rules as a query.

``s`` takes sort keys in priority order, separated by commas: ``name``,
``number``, ``state``, ``cores``, ``occupancy``, ``letter`` and ``length``, plus
``reverse``. ``<`` and ``>`` replace the main key with the previous or next one
and keep the others; ``I`` reverses. A sort chosen this way numbers the nodes in
its order, as a filter does; the configured ``sorting:`` applies only when the
nodes are numbered that way anyway.

``--filter``, ``--highlight`` and ``--sort`` start qtop with the same queries,
for example ``qtop -w --filter 'state:d,o' --sort 'state,cores'``; a bad
query is a usage error. Esc clears them like interactive ones. ``--gpu-only`` is
short for ``--filter accel:any``, and adds to a ``--filter`` given with it.
| ? | toggle interactive help |
| q | quit qtop |

Searches include wrapped text and ignore ANSI colour sequences. An empty search
reuses the previous text. Escape cancels a prompt; Backspace edits and Ctrl-U
clears it. Addresses refer to displayed rows at the current terminal width.
Bare `1` toggles section 1 immediately; `G` goes to the bottom independently.
Queued keys are read on successive UI cycles;
synchronous scheduler collection/rendering still takes time within each cycle.

Instant Replay
--------------

In watch mode, qtop keeps the whole cluster state of each scheduler poll in
``/tmp/qtop_results_$USER`` (configurable in ``qtopconf.yaml``), so that users
can "replay" the state of their system from a particular point in time. By
default, the states are kept for the last 24 hours, but this is also configurable in
``qtopconf.yaml``.

To replay from a specific point in time, the User must invoke:

```sh
./qtop -R DATETIME [DURATION]
```

where ``DATETIME`` can be one of:

-  ``yyyymmddTHHMMSS``, e.g. ``20161118T182300`` (explicit form)
-  ``HHMM``, e.g. ``1823`` (current day is implied, or the previous day,
   depending)
-  ``mmddTHHMM``, e.g. ``1118T1823`` (current year is implied)
-  ``X<unit>``, e.g. ``10m``: that long ago; without a ``DURATION`` it plays up to now

Colons, slashes and dashes are also supported, so the User can type,
e.g. 18:23, or 11/18T18:23, instead.

A second value, ``DURATION``, is optional and denotes the desired length
of the playback. The notation for duration is ``X<unit>``, where unit
can either be ``h``, ``m``, ``s``. Example:

```sh
./qtop -R 1823 1h
```

Without a duration, a time of day plays ``2m`` and ``-R 10m`` the last ten minutes.
``-R`` alone plays the last ``replay_last`` (``2m``) of ``qtopconf.yaml``.

Replay draws each state anew, with the header showing when it was recorded, so
scrolling, searching, filters, highlights and sorting work as in watch mode,
whatever was on screen back then. Each state shows for 2 seconds; any key
restarts that time, and these keys control the playback:

| key | function |
| --- | --- |
| c | pause / continue |
| , and . | pause, and step to the previous / next state |

The states hold usernames and job IDs unmasked unless ``-A`` was used; ``-R -A``
masks them on screen. ``-R`` cannot be combined with ``-L``.

From a source checkout, try it with ``make replay-demo`` (watch a simulated
cluster until ``q``, then replay it) or ``make replay-last REPLAY_SECONDS=300``
(your own last 5 minutes; ``make replay-masked`` hides names).

States play in the order they were recorded. If several qtop instances
recorded into the same savepath in that window, replay shows the one with
the most states and says so in a warning.

Customisation
-------------

Customisation is achieved by means of editing a configuration file.
Modifying most of the keys available in the configuration file can
affect the behaviour of qtop in a live manner, if running in [watch mode](#watch-mode).

### The configuration file (qtopconf.yaml)

#### Configuration lookup and precedence

qtop applies settings in this order; later values replace earlier ones:

1. The bundled ``qtopconf.yaml`` in the source checkout or package.
2. ``/etc/qtop.conf``, when present (not on Windows, where any user may create ``C:\etc``).
3. ``$HOME/.local/qtop/qtopconf.yaml``, when present.
4. The file selected by ``-f FILE``. Relative names are searched in
   ``$HOME/.local/qtop`` first, then the directory where qtop was launched;
   an absolute path selects that file directly. A selected file must exist.
   In files 2 to 4, a line qtop cannot read is an error that names it; a key
   qtop does not read gets a warning that names the closest known key.
5. Repeated ``-o KEY=VALUE`` overrides, processed from left to right. A key
   qtop does not read is an error that names the closest known key.
   Dedicated CLI switches also apply their documented display behavior.

When ``XDG_CONFIG_HOME`` is an absolute path, ``$XDG_CONFIG_HOME/qtop`` takes
the place of ``$HOME/.local/qtop`` in steps 3 and 4; likewise an absolute
``XDG_STATE_HOME`` moves the log to ``$XDG_STATE_HOME/qtop/logs/qtop.log``.
Unset or relative values keep the ``$HOME/.local/qtop`` layout.

With the optional ``argcomplete`` package installed, bash and zsh complete
qtop's options after ``eval "$(register-python-argcomplete qtop)"``.

File overrides replace whole top-level values rather than recursively merging
nested mappings, with three exceptions: ``schedulers``, ``signature_commands``
and ``state_abbreviations`` merge per backend and, within one backend, per key.
Their defaults come from each backend in ``qtop_py/plugins/``; a layer sets only
what it changes, for example one command:

```yaml
schedulers:
  slurm:
    sinfo_file: %(savepath)s/sinfo%(pid)s.txt, sinfo -N -h -O 'NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0'
```

qtop warns about a backend or command name that it does not know.
Keep ``%(pid)s`` in the output file name: qtop instances that share a savepath
would otherwise overwrite each other's traces, and qtop warns once about such
an entry.

``-o`` accepts top-level keys, not dotted paths. Values are parsed as Python
literals where possible (for example ``True``, ``1``, or a list); other values
remain strings. It does not execute Python expressions. Use a configuration
file for nested settings and values normalized during configuration loading,
such as color mappings. For example:

```sh
./qtop -b demo -o rem_empty_corelines=1 -o auto_delete_old_output_files_after=48h
```

Scheduler selection has its own precedence: ``-b``, then ``QTOP_SCHEDULER``,
then the configured ``scheduler``. All three also accept a hyphen for the underscore
of a name: ``slurm-json`` selects ``slurm_json``. A selected value of ``auto`` triggers
command discovery at that point. ``QTOP_COLOR`` supplies the color preference
when ``-c AUTO`` is used; otherwise a non-empty ``NO_COLOR`` turns color off
(https://no-color.org). ``python -m qtop_py`` runs qtop like the ``qtop`` command,
and ``pip install qtop`` also installs the ``qtop(1)`` man page.

Use one setting for all qtop intermediate files, including background collection
and archive-extraction workspaces, rendered frames, traces, exports and captures:

```console
./qtop -w -o 'savepath=/dev/shm/qtop_$USER'
```

Or set ``savepath: /dev/shm/qtop_$USER`` in your configuration. If qtop cannot
create or verify that directory (for example a refused symlink or a foreign
owner), it prints a warning and, as a best effort, uses a private
``qtop_fallback_<uid>`` directory under ``/dev/shm``, else the system temporary
directory, or under ``$QTOP_FALLBACK_DIR`` when that is set. The persistent
diagnostic log remains under ``~/.local/qtop/logs/`` and falls back the same
way; if no log location works, qtop runs without a log file. The fallback goes
through the same private-directory checks; ``--strict-parents`` (or
``--strict``) stops with the original error instead. Input files remain where
supplied; this setting does not relocate the log or Python bytecode.

The ``savepath`` expands environment variables and is created with permissions
``0700`` (accessible only to its owner). This also applies to ``-o savepath=...``;
use an absolute path. On macOS, the standard root-owned `/tmp` and `/var`
aliases are expanded into `/private` before validation. A root-owned symlink
in a parent directory that others cannot write, such as an autofs or NFS
``/home -> /nfs/home``, is followed; qtop verifies ownership and rejects other
symlink components, and never follows one for a directory it owns. Existing directories owned by the current
user are automatically restricted to ``0700``, including group/other-writable
output directories and the ``~/.local/qtop`` configuration/log tree. Unrelated
writable parent directories require the sticky bit, as on ``/tmp``;
non-writable site-owned parents are allowed. qtop does not change ownership or
permissions on unrelated ancestors.

The source launcher uses Python isolated mode (``-I``), importing qtop from its
own checkout rather than the caller's directory or ``PYTHONPATH``. It remains
compatible with Python 3.6; optional packages installed only in the user site
are not loaded by this launcher. ``python qtop`` runs the same file without isolated mode,
for native Windows.

Windows has no POSIX owner or mode to check, so there a savepath under ``/tmp`` means the
user's own temporary directory, whose access list the output directory inherits; links are
refused, and ``--strict-parents`` adds nothing.

#### YAML Format

The configuration file uses a subset of YAML, which is easy to read and edit. qtop
reads it with its own small parser instead of PyYAML, so that it runs without extra
packages on hosts that have no internet access or administrator-managed Python stack.
Three rules differ from full YAML:

-  End a single-item list with a comma, e.g. ``['^wn-26',]``.
-  Indentation may drop by only one level at a time. To drop further, leave a
   blank line and start the next top-level key.
-  Anchors, aliases and tags are not supported.

The [parser contract](yaml-subset.md) has the details.

Merged configuration files and CLI overrides are checked before the output
directory is created and before scheduler collection.
Invalid common settings report the affected key (for example, `sorting.reverse`
or `term_size`). Backend-specific extension keys remain supported.

`scheduler_command_timeout` also bounds optional user-detail commands from
`extract_info`; it defaults to 180 seconds and must be positive and finite.
Set it in your `qtopconf.yaml`, or use `-o scheduler_command_timeout=240`.
Failed or timed-out lookups log a warning and leave the dashboard usable.
Quoted command arguments, including cache paths containing spaces, are preserved.

#### Polling policy

Many HPC centres ask users not to query the scheduler more often than, say, once
a minute. qtop follows such a policy with one setting, `poll_min_interval`
(seconds; 0, the default, means no floor), or ``--min-poll-interval SECS`` on the
command line, which wins over the configuration.

With a floor in force, a background poller runs the scheduler commands at most
once per interval. The `-w` refresh, key presses, scrolling and searching redraw
the last result at once, so the screen stays responsive; only the numbers
change less often. A failed query keeps the last good snapshot and is retried
at the next interval, not sooner. The start of each query is stamped in
`savepath`, so a qtop started right after another (for example in a shell
loop) waits for the rest of the interval and says so on stderr. The watch
status line shows `poll: every 60s`.

A site sets the default for everyone in the system layer, `/etc/qtop.conf`,
which uses the same YAML keys as `qtopconf.yaml`. The one-line example
`contrib/etc/qtop.conf` makes 30 seconds the default:

```yaml
poll_min_interval: 30
```

To make the interval a floor users cannot lower:

```yaml
poll_min_interval: 60
poll_min_interval_enforced: True
```

Without `poll_min_interval_enforced`, users may lower or raise the default.
With it, the system layer's value is a floor: a user `qtopconf.yaml`, `-f`,
`-o poll_min_interval=...` and ``--min-poll-interval`` can raise it but not
lower it. `poll_min_interval_enforced` has no effect outside the system layer.

Offline inputs never query the scheduler and ignore the policy: ``-s``,
``--load-sample``, scheduler trace archives, ``-R`` replay and the demo backends.

Enforcement limitations:

- The policy is advisory, applied by qtop to itself. A user can run the
  scheduler commands directly, use another tool, or run a modified qtop; the
  scheduler's own rate limiting (for Slurm, `SlurmctldParameters=rl_enable`)
  remains the authoritative control.
- The stamp is per `savepath`: two qtop processes of one user with different
  `savepath` settings, or different users, are not coordinated with each other.
- One query is one collection: the commands of a backend run together, and a
  one-time fallback (for example from `slurm_json` to `slurm`) belongs to the
  same query.
- The optional account lookups of ``-G`` (`getent`) are not scheduler queries
  and are not governed by the policy; they are already cached per run.
- Exports (``-E``, ``--metrics-out``) are written per frame from the last
  result, so their content changes only once per interval.

#### Scheduler configuration area

PBS node input tolerates blank separators and wrapped `jobs` attributes. Array
allocations retain exact task IDs when the job snapshot includes those tasks;
otherwise a reported parent may supply their user/queue association. Unknown
tasks retain their IDs. Array tasks count one by one, without finished ones or
the array itself.

On OpenPBS and PBS Pro a host's cores are the CPUs it offers
(`resources_available.ncpus`), which can differ from its physical `pcpus`. A host
with several vnodes is one row. `pbsnodes -a` repeats core numbers across its
vnodes, so qtop moves repeated ones to free positions: the count of cores in use
is right, but a position is not a physical core. A running job that asked for no
CPUs is drawn on one core.

Legacy job tables support underscore usernames and full
queue names; legacy queue tables accept numeric node limits.

SGE whole-node queues are opt-in. A running job in a queue matching
`sge_whole_queues` (exact names or `fnmatch` globs, matched before
anonymization) is drawn on every free core up to the node's `num_proc`; cores
held by other jobs are kept, and idle nodes stay idle. Unset or empty disables it:

```yaml
sge_whole_queues:
  - world
  - whole*
```

```yaml
savepath: /tmp/qtop_results_$USER
schedulers:
  pbs:
    pbsnodes_file: %(savepath)s/pbsnodes_a%(pid)s.txt, pbsnodes -a
    qstatq_file: %(savepath)s/qstat_q%(pid)s.txt, qstat -Q -f -F json
    qstat_file: %(savepath)s/qstat%(pid)s.txt, qstat -t -f -F json
  oar:
    oarnodes_s_file: %(savepath)s/oarnodes_s_Y%(pid)s.txt, oarnodes -s -Y
    oarnodes_y_file: %(savepath)s/oarnodes_Y%(pid)s.txt, oarnodes -Y
    oarstat_file: %(savepath)s/oarstat%(pid)s.txt, oarstat
  sge:
    sge_file: %(savepath)s/qstat%(pid)s.F.xml.stdout, qstat -F -xml -u '*'
  slurm:
    ## Copy the command after ', ' directly into a shell for debugging.
    squeue_file: %(savepath)s/squeue%(pid)s.txt, squeue -h -O 'JobID:0|,UserName:0|,StateCompact:0|,Partition:0|,NumCPUs:0|,NodeList:0|,tres-alloc:0|,tres-per-node:0|,tres-per-task:0|,ArrayJobID:0|,ArrayTaskID:0|,SubmitTime:0|,Reason:0'
    sinfo_file: %(savepath)s/sinfo%(pid)s.txt, sinfo -N -h -O 'NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0|,Gres:0|,GresUsed:0|,Available:0|,Timestamp:0|,Reason:0'
    scontrol_file: %(savepath)s/scontrol%(pid)s.txt, scontrol --details show jobs
    topology_file: %(savepath)s/topology%(pid)s.txt, scontrol show topology
  demo:
    demo_file: %(savepath)s/demo%(pid)s.txt, echo 'Demo here'
```

The Slurm commands after the filename separator can be copied directly into
a shell:

```sh
squeue --states=all -h -O 'JobID:0|,UserName:0|,StateCompact:0|,Partition:0|,NumCPUs:0|,NodeList:0|,tres-alloc:0|,tres-per-node:0|,tres-per-task:0|,ArrayJobID:0|,ArrayTaskID:0|,SubmitTime:0|,Reason:0'
sinfo -N -h -O 'NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0|,Gres:0|,GresUsed:0|,Available:0|,Timestamp:0|,Reason:0'
```

Quotes keep the pipe characters inside the format argument. qtop honors
shell-style argument quoting without invoking a shell. Existing custom
configurations using doubled ``%%`` format codes remain supported.

qtop runs scheduler commands with ``LC_ALL=C`` and ``SLURM_BITSTR_LEN=0``.
The latter stops Slurm cutting long pending array task ranges (such as
``453906_[2,6-14,21-26,...]``) at its default length; set it too when
copying the commands above. A saved trace whose array range was cut still
loads: that row is skipped and reported as a rejected job row, so the
pending tasks it held are missing from the counts (qtop/qtop#606).

Slurm's own `squeue -r` leaves out the last pending task of a job array whose
remaining task IDs are evenly spaced (more than 5 tasks spanning more than 10, such
as `--array=0-30:3`), in every release from 16.05 to 26.11.0 (SchedMD/slurm#253). So
`-b slurm` asks for grouped arrays, without `-r`, and expands them itself. Traces
saved with `-r` still load, but miss those tasks.
`qtop_py/contrib/slurm-pr253-squeue-array-step.cast` records the effect and the fix
(play it with `asciinema play`), and `./qtop -b demo_slurm_arrays -Gw` shows the effect
without a scheduler.

The bundled `squeue` command explicitly selects all states still retained by
the controller, including suspended jobs. This is not historical accounting;
recently finished jobs may also appear in user totals while Slurm retains them.
Custom `squeue` commands should include `--states=all` too.

By default, Slurm's partition visibility rules apply. Use `qtop -b slurm --all`
to include hidden and group-unavailable partitions, subject to Slurm permissions.
This adds `--all` to the existing `squeue`, `sinfo`, and `scontrol` queries, without
adding commands. It does not broaden an explicit partition/user filter in a custom
command. Other backends and saved-trace/sample replay are unaffected; replay can
only show the data captured. The existing `-a` option remains blind remapping.

If Slurm rows are rejected, or active jobs reference missing nodes or invalid
node lists, qtop displays `WARNING: Slurm snapshot incomplete` with counts and
an `INFO:` next step for each case: `--all` for missing nodes (they may be in
hidden partitions), a starting/completing job or a cut `NodeList` field for
invalid node lists, and the command formats in `qtopconf.yaml` for rejected rows.
The `qtop notes:` block at the end of each frame gathers them, even when display
sections are disabled. `INFO:` labels accounting and CPU-ID explanations;
`WARNING:` labels incomplete snapshots, estimated placement and omitted CPU
assignments. Valid jobs
and queues remain visible; unavailable node capacity is not invented. JSON and
support replay preserve optional `slurm_diagnostics` counters:
`rejected_squeue_rows`, `rejected_sinfo_rows`, `jobs_with_missing_nodes`, and
`jobs_with_invalid_nodelists`, `jobs_from_scontrol` (running jobs with accelerators
listed from `scontrol` because `squeue` missed them), and `all_partitions: 1` when live
collection used `--all` (replayed traces do not say). Clean snapshots collected without `--all` omit this field. Row counts refer
to input records, not an estimate of how many jobs or nodes those records hid.

Slurm accepts legacy six-column and resource-aware nine-column `squeue`
traces, plus the eleven-column identity-aware format above. `sinfo` accepts
four or six columns, or five/seven with partition availability appended.
The default `sinfo` command includes `Available` (`%a` in compact format).
The queueing line marks partitions in `down`, `drain`, or `inact`/`inactive`
state with `*`; `up` partitions remain unmarked. Partition availability is
separate from node health: a down node does not by itself block a partition.
Older traces without availability report queue state `?` and no blocking
marker. If rows disagree, blocking states take precedence over `up` or unknown.
The raw partition state is exported in each queue's `state` field and survives
capture/replay, including anonymized snapshots.

Slurm nodes also retain their original state in `slurm_node_state`: the compact
form with its suffix flag (`idle~`) from `sinfo`, the flag list (`IDLE+POWERED_DOWN`)
from JSON. A node with a flag shows the flag's mark in the node-state matrix
instead of its state letter, the same in both backends, and an `INFO: Node flags:`
line under the matrix names each mark on screen with its nodes:

| Slurm flag (`sinfo` / JSON) | Mark | Meaning |
|---|---|---|
| `*` / `NOT_RESPONDING` | `?` | not responding; the node's state is `?` |
| `^` / `REBOOT_ISSUED`, `@` / `REBOOT_REQUESTED` | `^`, `@` | reboot issued, pending |
| `$` / `MAINTENANCE` | `$` | maintenance reservation |
| `#` / `POWERING_UP`, `%` / `POWERING_DOWN` | `#`, `%` | powering up, down |
| `~` / `POWERED_DOWN`, `!` / `POWER_DOWN` | `~`, `!` | powered off, power down pending |
| `-` / `PLANNED` | `p` | planned by backfill for a higher-priority job |
| `?` / `DEGRADED` (Slurm 26.11) | `g` | some resources drained; the rest still schedulable |
| `+` / `COMPLETING` | `+` | jobs completing |

Two flags are remapped so no mark collides with qtop's own: `-` is qtop's free and
`?` its "cannot vouch for this node". A node in state `?` (not responding, or a state
qtop does not know) is never counted in `Up:`, in any backend.
The normalized `state` remains available for accounting and filtering; the raw
Slurm state survives JSON export and capture/replay, including anonymization.

The appended `ArrayJobID` and `ArrayTaskID` fields are
the primary array identity; missing fields fall back to the formatted job ID.
For ordinary jobs Slurm reports `ArrayTaskID=N/A`, so their numeric
`ArrayJobID` is not interpreted as array membership. Conflicting scalar
identities are rejected; complete explicit fields can recover a truncated
display ID. JSON preserves `slurm_array_job_id` / `slurm_array_task_id` and
`slurm_het_job_id` / `slurm_het_job_offset`, retaining canonical IDs for
compatibility. Anonymized snapshots mask parent IDs consistently while
preserving task/component indices and core references. `squeue -r` emits individual array tasks, avoiding
compressed or truncated array IDs. Complete grouped IDs in older traces are
expanded into individual tasks, including lists, stepped ranges and concurrency
limits. Expansion is limited to 100,000 grouped tasks per frame; malformed,
truncated or oversized groups produce an actionable error instead of a partial
count. Identical duplicate task rows are deduplicated; conflicting rows are
rejected. Slurm job counts use individual array tasks and heterogeneous
components. Components keep distinct IDs and allocations, even when they share
one heterogeneous submission; the summary states this accounting unit.
Pending jobs eligible for multiple partitions appear in each real partition,
with one unique job in global totals. Per-partition counts therefore need not
sum to the global total. JSON retains the eligible names in `slurm_partitions`
and the counting category in `accounting_state`. Compatible pending rows
repeated by `squeue -P` are merged.

The extra job columns preserve TRES allocation
(or requests for pending jobs), resources per node and resources per task;
node columns preserve configured GRES and GRES usage. These raw fields are
available in JSON; the matrix shows [GPU occupancy](#accelerators-by-node-slurm). Named
fields use width zero so long resource descriptions are not truncated.

GPU metadata is also normalized into the scheduler-neutral node fields
`gpu_configured`, `gpu_used`, and (when job detail records are available)
`gpu_bindings`, which any backend may fill (Flux does) and which exports before
0.9.20261127 named `slurm_gpu_*`; qtop renames those when it reads them. Each resource has `type`, `count`, `device_indices`,
`mig_profile`, and `parent_gpu_uuid`; bindings additionally have `job_id`.
Bindings come only from per-node `GRES=` records in `scontrol --details show jobs`,
never from requested TRES or aggregate node usage. Multiple jobs can retain
bindings to the same resource. These fields are exported and replayed without
adding GPU visualization.

For example, `gpu:h100_nvl:2(IDX:0,7)` binds two Slurm resources, while
`gpu:h100_1g.12gb:1(IDX:8)` identifies a MIG-profile resource. Indices are
node-local Slurm GRES indices, not CUDA ordinals, Linux device numbers, or
physical parent GPU indices. Counts may represent MIG instances rather than
whole cards. Recognizable profile names are retained; a null profile means
unknown, not proof that a resource is a whole GPU. Socket affinity is not
device identity. Missing indices remain null, and parent GPU UUIDs remain null:
the current scheduler traces do not supply a trustworthy MIG-to-parent mapping.
No eight-GPU topology is assumed by the parser. Malformed or inconsistent GPU
detail records do not create bindings. Missing detail records mean unknown
placement, not zero allocation. Anonymized snapshots retain indices, counts,
profiles and masked job references while removing resource type strings and UUIDs.

See [Slurm MIG management](https://slurm.schedmd.com/gres.html#MIG_Management).

Slurm also supports compact GPU-related fields: `squeue -o '%b'` reports
per-node TRES requests and `sinfo -o '%G'` reports configured GRES. They do not
replace all the allocation, per-task and GRES-usage fields collected above,
so qtop uses the named formats to retain that information.

The default configuration also collects scheduler CPU positions through
`scontrol_file`. Existing custom scheduler configurations can add that entry
from the example above. Comment it out to disable live detail collection.
Its command is:

```sh
scontrol --details show jobs
```

For offline input, save that output as `scontrol.txt` alongside `squeue.txt`
and `sinfo.txt`; qtop discovers it automatically. The file is optional.
Missing, failed, malformed or inconsistent details use the existing estimated
placement. Each node exports the scheduler-neutral `cpu_allocation_source` (`scheduler`,
`estimated`, or `none`; older exports say `slurm` for `scheduler`); a shared note in
the qtop notes block identifies estimates, for every backend that sets it. Valid detail records use
Slurm abstract CPU IDs, which are not Linux CPU IDs or task affinity masks.
Overlapping allocations also use estimates because the current core map can
represent only one job per CPU. Estimated placement fills available capacity
across uneven node sizes. Each node retains all active job IDs in
`slurm_job_ids`, including jobs sharing CPUs, so per-user node counts remain
complete. If assignments exceed matrix capacity, `slurm_unmapped_cpus` records
the omitted count once per affected job, and the legend reports it.
Capture commands close together to limit races.
Anonymized snapshots retain placement provenance but omit opaque TRES/GRES
strings; ordinary exports and raw trace archives preserve them.

See [Slurm CPU management](https://slurm.schedmd.com/cpu_management.html),
[squeue fields](https://slurm.schedmd.com/squeue.html) and
[sinfo fields](https://slurm.schedmd.com/sinfo.html).

There are two ways to run qtop, data-wise:

1. run it on a batch controller (Computing Element), or similar host,
   where qtop itself invokes the commands needed to gather the cluster
   information
2. run it wherever, after the cluster information has been stored locally
   for qtop to read

The second mode is handy for off-line debugging of qtop, running it in
GitHub Codespaces, or using bare Linux containers on a laptop while away
from the cluster.

In this area of the configuration file, two key elements are set for
each scheduler:

-  the needed shell commands to run on the Computing Element
-  the filepath where the cluster information is to be saved

So, let's say your nick is Mike and you are administering an OAR
cluster. If you just invoke:

```sh
./qtop -b oar
```

then qtop is going to invoke ``oarnodes -s -Y``, ``oarnodes -Y``,
``oarstat`` consecutively. OAR's header and queue summary count running (`R`)
and waiting (`W`) jobs from the same `oarstat` snapshot. Each job counts once,
regardless of how many resource slots it uses; other states remain in the user
job totals. Custom queue names are supported. Queue limits and availability
are reported as unknown because this snapshot does not supply them; only queues
present in the job snapshot can be listed. No extra
commands or `--strict-check` are required.

OAR resource parsing accepts quoted job IDs, comma-separated or YAML job lists,
and blank lines. Shared slots display one known owner; `oar_job_ids` retains all
owners for node membership, queue filtering, export, and replay. Allocated slots
whose owner is absent from `oarstat`, or whose resource details are missing,
display `?` rather than appearing free. A per-frame allocation note reports
inconsistent snapshots and shared slots; `oar_diagnostics` preserves these counts.
Resources absent from the node-state snapshot are reported, without inventing
hostnames or capacity. StrictCheck compares unique known running job IDs across
the unfiltered snapshot, not user symbols or occupied resource counts.

With process ID ``12345`` and ``USER=mike``,
its live captures are:

```text
/tmp/qtop_results_mike/oarnodes_s_Y_12345.txt
/tmp/qtop_results_mike/oarnodes_Y_12345.txt
/tmp/qtop_results_mike/oarstat_12345.txt
```

The ``%(pid)s`` filename placeholder becomes ``_<process ID>`` for live
collection and an empty string with ``-s``. The ``%(savepath)s`` placeholder
uses the selected working directory. Command strings honor shell-style
quoting but are executed without a shell: use shell redirection when manually
collecting traces, not inside the configured command.

If, instead, you invoke it as follows:

```sh
./qtop -b oar -s <path-to-cluster-information>
```

qtop will search for ``oarnodes_s_Y.txt``, ``oarnodes_Y.txt`` and
``oarstat.txt`` in ``<path-to-cluster-information>`` (retrieved by you,
earlier).

For Slurm, qtop expects saved ``squeue`` and ``sinfo`` command traces
matching the configured commands. For example:

```sh
./qtop -b slurm -s <path-to-slurm-command-traces>
```

qtop will search for ``squeue.txt`` and ``sinfo.txt`` in
``<path-to-slurm-command-traces>``.

Saved snapshots use these default filenames (custom configurations may change
them):

| Backend | Files expected with ``-s DIRECTORY`` |
| --- | --- |
| PBS | ``pbsnodes_a.txt``, ``qstat.txt``, ``qstat_q.txt`` |
| OAR | ``oarnodes_s_Y.txt``, ``oarnodes_Y.txt``, ``oarstat.txt`` |
| SGE | ``qstat.F.xml.stdout`` |
| Slurm | ``squeue.txt``, ``sinfo.txt`` |

For manual Slurm collection on a scheduler host:

```sh
qtop_trace_dir=$(mktemp -d)
SLURM_TIME_FORMAT=%s SLURM_BITSTR_LEN=0 squeue -h -O 'JobID:0|,UserName:0|,StateCompact:0|,Partition:0|,NumCPUs:0|,NodeList:0|,tres-alloc:0|,tres-per-node:0|,tres-per-task:0|,ArrayJobID:0|,ArrayTaskID:0|,SubmitTime:0|,Reason:0' > "$qtop_trace_dir/squeue.txt"
SLURM_TIME_FORMAT=%s sinfo -N -h -O 'NodeList:0|,Partition:0|,StateCompact:0|,CPUs:0|,Gres:0|,GresUsed:0|,Available:0|,Timestamp:0|,Reason:0' > "$qtop_trace_dir/sinfo.txt"
./qtop -b slurm -s "$qtop_trace_dir"
```

qtop also has a scheduler-type discovery system, meaning it will try to
guess which scheduler system is installed in your system. Each backend
declares the command that characterises it (``signature_command``), and
``detection_order`` in ``qtopconf.yaml`` says which to try first: Slurm
(``sinfo``), then Slurm JSON, PBS (``pbsnodes``), OAR, SGE, LSF, HTCondor and
Flux, so that the ``pbsnodes`` and ``qstat`` of Slurm's torque wrappers do not
mask an available ``sinfo``. Backends not listed are tried after the listed
ones. A configuration layer replaces the whole list, and overrides a signature
command per backend:

```yaml
---
    signature_commands:
      lsf: lsid
---
```

#### XML parsing

SGE XML uses the standard-library parser, which rejects DTD declarations.
No additional XML package is required. The former ``faster_xml_parsing`` setting
never switched the parser to ``lxml`` and has been removed; a configuration that
still sets it is accepted and the value ignored.

#### State abbreviations

Each backend declares its complete mapping as ``state_abbreviations`` in its
module under [qtop_py/plugins/](../qtop_py/plugins/); a configuration layer
overrides single states. For example, the Slurm mapping includes:

| Job state | Accounting category |
| --- | --- |
| ``R`` | ``running_of_user`` |
| ``PD`` | ``queued_of_user`` |
| ``RH`` | ``hold_of_user`` |

These categories feed user accounting. An unrecognized state remains in
user job totals without being classified as running or queued, and qtop
logs a warning. When changing a mapping, retain the other backend entries
because file overrides replace the complete top-level mapping.

#### Color mappings

```yaml
---
    user_color_mappings:  # order should be from more generic-->more specific
    # - \w+: Gray_D  # enabling this cancels all saved accounts in colormap.py
    # - [\d]+: Gray_D
    # - [A-Za-z]+0\d{2}: Red_L
    # - [A-Za-z]+15\d: Gray_D
    # - \w*lhc\w*: Cyan_L
    # - \w+00\d: Blue
    # - \w*cms\w*: Red_L
     - \w*cms048: Blue
     - \w*cms193: Gray_L
     - \w*atl\w+: Red
     - snielsen: Blue
     - ekalesaki: Cyan_L
     - zzhang: Red_L
     - mmravlak: Red_L
     - dbobbili: Cyan_L
     - patls021: Cyan_L

    queue_color_mappings:
      - gpu.*: Green_L
      - dteam\w+: Cyan_L

    nodestate_color_mappings:
     - au: BlackOnRed
     - d: Red_LOnGrayBG
---
```

Color mappings apply to three types of items:

-  user ids
-  queue name initials, in the queue name lines/columns
-  node state

Color mappings can be described using [regular expressions](https://docs.python.org/3/library/re.html). The standard
Python regular-expression module ``re`` is used for parsing. Order here
matters, so the expressions on the top of the list get overwritten by
expressions on the bottom.

A queue pattern must match the whole queue name: `gpu.*` colours `gpu` and
`gpu-low`, but not `my-gpu`. Queues no pattern matches keep the colours of the
`queue_to_color` table in `colormap.py`, matched by exact name: `urgent` red,
`interactive` cyan, `debug` purple, `gpu` green, `batch` blue and `transfer`
yellow, with `gpu-low` and `batch-low` in the same hue but not bold. Other queues
stay uncoloured. A rule overrides these defaults; a layer's list replaces the
previous layer's list. An invalid pattern or an unknown colour name is reported
as a configuration error.

Colors with backgrounds can also be used: for all the color combinations
available, check ``color_to_code`` dictionary in ``colormap.py``.

In there, you will also find a ton of ready-made colormaps
(``user_to_color_default`` dictionary), with a primary focus on
user ids found in Large Hadron Collider related clusters (WLCG grid).

Capture and JSON export
-----------------------

### JSON export

``-E`` writes one ``qtop_json_<YYYYmmddTHHMMSS>_<random>.json`` file per
snapshot in ``savepath`` (default ``/tmp/qtop_results_$USER``). The terminal
view remains on stdout; ``-O`` suppresses that view. Watch mode can produce
multiple JSON files.

``--json`` prints the same JSON to stdout instead of the terminal view, once. It adds three things that ``-E``
exports leave out, so that older releases still read those: ``qtop_version``, ``cluster_name`` and the ``tier`` of each node
(``free``, ``partial``, ``full``, ``reserved`` or ``unavailable``), which means the same for every scheduler:

```sh
./qtop -b slurm -s tests/plugins/slurm_samples/basic --json | python3 -m json.tool
```

``qtop --schema`` prints the JSON Schema of that output: every field with its type and meaning, for
scripts, code generators and AI agents. It asks no scheduler and needs no network. JSON Schema is also
the language of OpenAPI (FastAPI) and of MCP tools, so one description serves a web client, an MCP server
and an agent that writes its own code against `qtop --json`.

### Capacity, capex and opex checks

Three options print a short answer instead of the terminal view, once, for scripts and monitoring:

```console
$ qtop -b kubernetes -s tests/plugins/kubernetes_samples/basic --capacity-check
free: 104 of 324 CPUs free, 1 of 20 accelerators free; 3 jobs waiting
$ qtop -b kubernetes -s tests/plugins/kubernetes_samples/basic --capex-check
CPUs: 324 installed, 36.1% allocated, 32.1% free, 0.0% out of reach, 31.8% unavailable
accelerators: 20 installed, 55.0% allocated, 5.0% free, 0.0% out of reach, 40.0% unavailable
$ qtop -b kubernetes -s tests/plugins/kubernetes_samples/basic --opex-check
CPUs: 221 in service, 32.6% team-a, 18.6% default, 1.8% research, 47.1% idle
accelerators: 12 in service, 50.0% team-a, 41.7% default, 8.3% idle
```

``--capacity-check`` exits with 0 if CPUs, and accelerators where there are any, are free, 3 if not
or if no CPU counts are reported, and 1 or 2 if qtop itself failed. All count the whole cluster,
whatever the filters. ``free`` is on nodes that can take a job now, ``out of reach`` on nodes that
are reserved or have no CPU left, ``unavailable`` on nodes that are down or drained. ``allocated``
means given to a job, not used by it, and there are no prices: multiply by your own.

The last two complement each other:

| | ``--capex-check`` | ``--opex-check`` |
| --- | --- | --- |
| Question | does what we bought do its work? | who holds what we run, and how much of it idles? |
| 100% is | everything installed | what is in service: installed, minus what idles on down or drained nodes |
| Split by | condition | queue, the five largest by name; ``?`` is held by no listed job |

Both describe one moment. For hours over a period, use the [audit report](audit.md).

### Export the bundled fixture

From a source checkout, export the bundled synthetic Slurm fixture to a fresh
directory and inspect it:

```sh
qtop_export_dir=$(mktemp -d)
./qtop -b slurm -s tests/plugins/slurm_samples/basic -E -O -o "savepath=$qtop_export_dir"
python3 -m json.tool "$qtop_export_dir"/qtop_json_*.json
```

The export contains three top-level arrays:

| Field | Contents |
| --- | --- |
| ``jobs`` | Records with string ``id``, ``user``, ``state`` and ``queue`` fields. State codes are backend-specific. |
| ``nodes`` | Backend records such as ``domainname``, ``np``, ``state``, ``qname`` and ``core_job_map``. Extra fields and ``np`` types vary by backend. JSON core-map keys are strings. |
| ``queues`` | Records with ``name``, string ``limit``, integer ``queued`` and ``running`` counts, and ``state``. Unknown limits may be ``"--"``. |

[schema/cluster-state.schema.json](../schema/cluster-state.schema.json) is the
export's JSON Schema (draft 2020-12), the one ``qtop --schema`` prints, so tools outside qtop can check an export
before reading it; it mirrors the CUE contract
[schema/cluster-state.cue](../schema/cluster-state.cue):

```sh
check-jsonschema --schemafile schema/cluster-state.schema.json "$qtop_export_dir"/qtop_json_*.json
```

Exports carry no ``$schema`` key, so older qtop releases still read them.

Export happens before presentation filtering, ID assignment and colorization;
it does not represent the current filtered viewport. The current payload has
no schema-version or capture-timestamp field; the filename supplies a local
capture time. Empty collections are arrays. Keep backend-specific fields when
processing exports rather than assuming all backends have identical records.

A job may also carry its `name`, `submit_time` and `reason` (why it waits), a node `reason` (why it is out of use)
and `reason_time`. Times are seconds since 1970 in UTC. What each scheduler gives:

| Backend | `submit_time` | Job `reason` | Node `reason`, `reason_time` |
| --- | --- | --- | --- |
| `slurm`, `slurm_json` | yes | yes | yes |
| `pbs` (`qstat -f` or JSON) | yes | the comment of a waiting job | no |
| `sge` | waiting jobs only | no, as `qstat -xml` has none | no |
| `oar` | yes | no, as plain `oarstat` has none | `maintenance`, without a time |
| `lsf` | yes, to the minute; the year is worked out | add `pend_reason` before `delimiter` in `bjobs_file` (LSF 10.1) | no |

Job names come from `slurm` (its `scontrol` details, so not with `--slurm-summary`), `slurm_json`, `pbs`
(`qstat -f` or JSON), `sge` and `flux`, and from `lsf` if you add `job_name` before `delimiter` in
`bjobs_file`, instead of `pend_reason`: only the last column may hold any text. The tables of `qstat` and `oarstat`
cut names short, so qtop leaves those out. `cluster_name`, only in `--json`, is what the scheduler calls the cluster:
`slurm_json` and `pbs` (its server) say so; the `slurm` backend's commands do not.

A node of `pbs` (Torque) or `sge` may also carry `load`, the load average it reported itself; Torque adds
`load_time`, when it did. It is a second opinion beside the scheduler's: a load far below the busy cores
means that jobs hold them without using them. `--node-fields load` shows it on the screen.

PBS, SGE, OAR and LSF print dates without a time zone; qtop reads them in the zone of the host it
runs on. Archives of `-L` and `--raw-companion` carry `qtop-time-reference.json`: when they were saved, and
the host's offsets from UTC in the three years before. With it beside the traces, `-s` gives the same times
on a host in any zone. Without it, as in older archives, read the traces on a
host in the cluster's zone (or set `TZ`); `masked-traces/` hold no real dates. In the hour that repeats when clocks go back, a date
counts as after the change. `-A` keeps the times, and
a reason only if it is one word, such as `Priority`, as free text may hold names; it drops job names and masks
`cluster_name`.

The first record of each array in that export (`slurm_` fields are the backend's own):

```json
{
  "jobs": [
    {
      "id": "101",
      "user": "alice",
      "state": "R",
      "queue": "compute",
      "slurm_partitions": [
        "compute"
      ],
      "accounting_state": "running"
    }
  ],
  "nodes": [
    {
      "domainname": "node001",
      "np": 4,
      "state": "-",
      "qname": [
        "compute"
      ],
      "core_job_map": {
        "0": "101",
        "1": "101"
      },
      "slurm_node_state": "idle",
      "slurm_job_ids": [
        "101"
      ],
      "cpu_allocation_source": "estimated"
    }
  ],
  "queues": [
    {
      "name": "compute",
      "limit": "--",
      "queued": 0,
      "running": 2,
      "state": "?"
    }
  ]
}
```

### Prometheus metrics

``--metrics-out FILE`` writes the cluster state in the Prometheus text format
after each poll. qtop opens no port and runs no daemon: the file is written
under a temporary name and renamed into place (mode 0644), and an existing
exporter serves it. The usual reader is node_exporter's
[textfile collector](https://github.com/prometheus/node_exporter#textfile-collector):

```sh
# a systemd timer or cron job, once a minute, as an unprivileged user that can run the scheduler commands
qtop -b slurm -O --metrics-out /var/lib/node_exporter/textfile_collector/qtop.prom
```

``contrib/systemd/qtop-metrics.service`` and ``qtop-metrics.timer`` run that
command every minute as an unprivileged ``qtop`` account, with the log under
``/var/lib/qtop/logs``; adjust ``User=``, ``-b`` and the qtop path, then
``systemctl enable --now qtop-metrics.timer``. A failed poll leaves the old
file in place, so alert on ``time() - qtop_last_collection_timestamp_seconds``.

For a Pushgateway, push the same file:
``curl --data-binary @qtop.prom http://pushgateway:9091/metrics/job/qtop``.
An ``-E`` export converts offline, which is also how to test a dashboard
against a support snapshot or a replayed trace:

```sh
python3 -m qtop_py.metrics qtop_json_20261201T120000_x1y2.json -b slurm
```

| Metric | Labels | Value |
| --- | --- | --- |
| ``qtop_info`` | ``scheduler``, ``version`` | 1 |
| ``qtop_last_collection_timestamp_seconds`` | | Unix time of the poll |
| ``qtop_nodes`` | ``tier`` | nodes per [``--node-state-bg``](#node-state-backgrounds) tier: free, partial, full, reserved, unavailable |
| ``qtop_node_tier`` | ``Hostname``, ``tier``, ``state`` | 1 |
| ``qtop_node_cpus``, ``qtop_node_cpus_allocated`` | ``Hostname`` | scheduler CPUs (see below), and those held by jobs in qtop's CPU map |
| ``qtop_node_accelerators``, ``qtop_node_accelerators_allocated`` | ``Hostname``, ``kind``, ``type``, ``mig_profile`` | devices configured, and allocated to jobs |
| ``qtop_job_accelerators`` | ``Hostname``, ``hpc_job``, ``namespace``, ``pod``, ``user``, ``kind``, ``type``, ``mig_profile`` | devices bound to the job on the node |
| ``qtop_accelerator_allocated`` | ``Hostname``, ``gpu``, ``hpc_job``, ``namespace``, ``pod``, ``user``, ``kind`` | 1 per whole device index bound to a job |
| ``qtop_queue_jobs`` | ``queue``, ``state`` (running, queued) | jobs |
| ``qtop_user_jobs`` | ``user``, ``state`` | jobs; only with ``--metrics-users`` |

User names are left out unless ``--metrics-users`` is given; job IDs appear
only on accelerator series. With ``-A`` every name is masked first. Empty
labels are omitted, as Prometheus treats them as absent. The matching
OpenTelemetry names are in [a table](cluster-state-model.md#opentelemetry-names), and
[contrib/otel/collector.yaml](../contrib/otel/collector.yaml) applies them.
``--name-map FILE`` gives [names of your own](cluster-state-model.md#names-of-your-own---name-map).

**GPU telemetry.** The label names are those of NVIDIA
[dcgm-exporter](https://github.com/NVIDIA/dcgm-exporter), so scheduler
allocations join device telemetry without relabelling. Allocated GPUs that
have been idle for 30 minutes, by job:

```promql
qtop_accelerator_allocated
  * on (Hostname, gpu) group_left ()
    (max_over_time(DCGM_FI_DEV_GPU_UTIL[30m]) < 5)
```

- All values are capacities and allocations as the scheduler reports them,
  not measured utilization or consumption. ``qtop_node_cpus`` counts the
  backend's own unit: logical CPUs for Slurm (threads under SMT), PBS and
  SGE (``num_proc``); job slots for LSF; slot CPUs for HTCondor; allocatable
  CPUs for Kubernetes; and one per OAR resource, whatever the site's resource
  hierarchy makes it. 0 means the scheduler reported none.
  ``qtop_node_cpus_allocated`` includes placement qtop estimated and, for OAR,
  resources whose owner is unknown (``?``). Accelerators ``allocated`` come
  from Slurm ``GresUsed``, Flux allocations or, on Kubernetes, the sum of pod
  device requests. ``qtop_queue_jobs`` counts states as the backend's queue
  totals do (PBS ``queued`` includes ``W`` and ``H``).
- ``gpu`` is the scheduler's device index (Slurm's GRES ``IDX``). It matches
  dcgm-exporter's NVML index when ``gres.conf`` uses ``AutoDetect=nvml``;
  compare one node's ``scontrol show node -d`` with ``nvidia-smi -L`` before
  relying on it.
- Where the Slurm prolog writes dcgm-exporter's HPC job mapping, join on
  ``(Hostname, hpc_job)`` with ``qtop_job_accelerators`` instead. qtop ships
  that prolog: [contrib/slurm/dcgm-job-map](../contrib/slurm/dcgm-job-map),
  set up below.
- ``Hostname`` is the scheduler's node name. If dcgm-exporter reports fully
  qualified names, align them with ``label_replace``.
- Kubernetes pods (``-b kubernetes``) carry ``namespace`` and ``pod``, which
  dcgm-exporter adds to the GPUs of pods on Kubernetes; the device plugins do
  not report indices, so join ``qtop_job_accelerators`` on
  ``(Hostname, namespace, pod)``.

**Slurm prolog for dcgm-exporter's job mapping.** dcgm-exporter labels each
GPU's metrics with ``hpc_job`` when ``--hpc-job-mapping-dir`` (environment
``DCGM_HPC_JOB_MAPPING_DIR``) names a directory holding one file per GPU,
named by its GPU ID, with one job ID per line.
[contrib/slurm/dcgm-job-map](../contrib/slurm/dcgm-job-map) maintains it, as
both the prolog and the epilog:

```sh
install -m 0755 contrib/slurm/dcgm-job-map /etc/slurm/dcgm-job-map
# slurm.conf (on every GPU node; reconfigure afterwards):
#   Prolog=/etc/slurm/dcgm-job-map
#   Epilog=/etc/slurm/dcgm-job-map
# dcgm-exporter (a container mounts the same host path):
dcgm-exporter --hpc-job-mapping-dir /run/dcgm-exporter/job-mapping
```

- The prolog adds ``SLURM_JOB_ID`` to the file of each GPU in
  ``SLURM_JOB_GPUS``; the epilog removes the job from every file, so it does
  not need the GPU list. Shared GPUs (sharding) list several jobs, which
  dcgm-exporter reports as one series per job.
- The mode is the first argument, else Slurm's ``SLURM_SCRIPT_CONTEXT``, else
  ``epilog`` in the file name, so copies in ``prolog.d/`` and ``epilog.d/``
  work too. ``DCGM_HPC_JOB_MAPPING_DIR`` overrides the default
  ``/run/dcgm-exporter/job-mapping`` (tmpfs: emptied on reboot).
- A failing prolog drains the node, so the script logs problems to syslog
  (tag ``qtop-dcgm-job-map``) and always exits 0. It refuses a directory that
  is a symbolic link, writable by group or others, or not its own; writes each
  file under a temporary name and renames it; and serializes concurrent jobs
  with a lock that it breaks after about 10 seconds.
- MIG instances (``<gpu>.<instance>`` files) are not written: Slurm does not
  tell the prolog which GPU instance a job received.
- ``SLURM_JOB_GPUS`` holds Slurm's GRES indices, the same caveat as the
  ``gpu`` label above.

Allocated GPUs that have been idle for 30 minutes, by job, without device indices:

```promql
max by (Hostname, hpc_job) (max_over_time(DCGM_FI_DEV_GPU_UTIL{hpc_job!=""}[30m])) < 5
  and on (Hostname, hpc_job) qtop_job_accelerators
```

[docs/grafana/qtop-dcgm.json](grafana/qtop-dcgm.json) is a Grafana dashboard
with these panels: nodes by tier, CPU and GPU allocation, queue backlog, and
the idle-allocated GPU table.

### AI assistants (MCP)

Setup for each client, SSH to a login node, examples and troubleshooting:
[mcp.md](mcp.md), written as questions and answers.

``qtop mcp serve``, from the package [qtop-mcp](https://github.com/qtop/qtop-mcp), is a read-only
[Model Context Protocol](https://modelcontextprotocol.io) server over stdio.
``python -m qtop_py.mcp``, the server inside qtop until 0.9.20261227, hands over to it.
The assistant starts it as a child process and it exits with the session: it
opens no port and needs no daemon. Arguments after ``--`` go to qtop and are
fixed for the session; each refresh runs ``qtop ARGS --record -O`` in a subprocess,
at most once per ``--cache-ttl`` seconds (default 30). Tool calls only select
and filter records of the latest state; nothing a tool call sends reaches a
command line. Add ``-A`` to mask user, job and node names before they reach
a model.

```sh
claude mcp add qtop -- qtop mcp serve -- -b slurm -A    # Claude Code
qtop-mcp serve --input qtop_json_20261201T120000_x1y2.json  # a saved export, no scheduler access
```

Other clients take the same command in their server configuration, e.g.
``{"mcpServers": {"qtop": {"command": "qtop", "args": ["mcp", "serve", "--", "-b", "slurm"]}}}``.

| Tool | Arguments | Returns |
| --- | --- | --- |
| ``cluster_summary`` | | nodes per ``--node-state-bg`` tier, CPU and accelerator allocation, job and queue totals |
| ``list_nodes`` | ``tier``, ``queue``, ``name_prefix``, ``limit`` | state, tier, cores, accelerators and job IDs per node |
| ``list_jobs`` | ``user``, ``queue``, ``state``, ``limit`` | user, state, queue and nodes per job |
| ``job_status`` | ``job_id`` | the job, its nodes, cores and device indices, or, while it waits, its position in its queue's listing |

Every result carries ``collected_at`` (``null`` for an ``-E`` export, which
records no time) and ``max_age_seconds``. A waiting job's
position is the order in which the scheduler lists the queue's unplaced jobs,
not its priority. The server uses only the standard library and runs on
Python 3.8 or newer. Arguments are checked against each tool's
schema (names, types, 1-256 printable characters, ``limit`` 1-1000); protocol
messages over 1 MiB are refused.

``qtop mcp ARGS`` runs a separately installed package: qtop calls the
function registered as ``mcp`` in the ``qtop.commands`` entry-point group with
``ARGS`` and exits with the status it returns (Python 3.8+). If none is
installed, the command says so and exits with 2.
``qtop mcp --mcp-path PROGRAM ARGS`` runs that program instead, or that Python
file with qtop's own Python, for example to try another implementation. The path is
read from the command line only, never from a configuration file or the environment.

### Support archives

``-L`` writes ``qtop_sample_${USER}.tar`` in ``savepath`` by default. A normal
completed one-shot run includes the rendered ``qtop_fullview_*.out``,
``qtop.log``, scheduler trace files and the UTC offsets their dates need. ``-LL`` additionally includes the
bundled ``qtopconf.yaml``, effective configuration in ``qtop-effective-config.json``,
Python sources under ``qtop_py/``, help text, web assets, a launcher and license.
Source subdirectories such as ``plugins/`` and ``ui/`` are preserved.
The configuration JSON records user and command-line overrides for diagnosis;
it is not a ``--config`` file. Cluster-state JSON exports remain separate files.

Create an extended archive from the same synthetic fixture and list its
members before sharing:

```sh
qtop_capture_dir=$(mktemp -d)
./qtop -b slurm -s tests/plugins/slurm_samples/basic -LL -o "savepath=$qtop_capture_dir"
tar -tf "$qtop_capture_dir"/qtop_sample_*.tar
```

``overwrite_sample_file: True`` replaces the previous archive for the same
user. Setting it to ``False`` adds a ``_YYYYmmdd-HHMMSS`` timestamp. Missing or
unreadable archive members are logged and skipped, so inspect both the member
list and log if a capture appears incomplete.

### Read scheduler traces from a tarball

Pass a tarball directly to ``-s`` to replay native scheduler input:

```sh
./qtop -b slurm -s /path/to/capture.tar.gz
```

Plain, gzip, bzip2 and xz tar archives are supported. Members are grouped by
parent directory and shared capture suffix: ``squeue_123.txt``, ``sinfo_123.txt``
and ``scontrol_123.txt`` form one set. Required files must all be present;
Slurm's ``scontrol`` details and ``topology`` blocks are optional. qtop prefers sets with more configured
files, then the lexicographically last directory/suffix, independent of member
order. This ordering does not infer capture time. Duplicate members make a set
ambiguous and ineligible. ``-d`` logs the selected set and member names.

Only selected regular trace files are copied into a private temporary directory,
which is removed at exit. Links, devices and unsafe member paths are ignored;
archived configuration and sources are not loaded. Limits are 10,000 members,
1 GiB of uncompressed archive data, 256 MiB per trace and 512 MiB per selected set.
Raw companion input-key names and native files under ``masked-traces/`` are
accepted. An archive containing only normalized state needs ``--load-sample``.
Passing a plain output file to ``-s`` continues to use its parent directory.

### Anonymization scope

Use ``-A`` to mask identifiers. For example:

```sh
qtop_masked_dir=$(mktemp -d)
./qtop -b slurm -s tests/plugins/slurm_samples/basic -L -A -o "savepath=$qtop_masked_dir"
tar -tf "$qtop_masked_dir"/qtop_sample_*.tar
```

With ``-L -A``, the archive includes ``qtop-snapshot.json`` containing
anonymized parsed state, sanitized effective configuration, display options,
qtop/Python versions and a UTC capture timestamp. Users, nodes, queues and job
IDs receive consistent replacements (such as `u_anon_user_0`, `n_anon_wn_0`,
`q_anon_q_0`); core-to-job links remain intact. Plain ``-A``, with or without
``-w``, masks the displayed state the same way. The
archive uses the name ``qtop_sample_anonymous.tar`` (with a timestamp when
configured). It also includes the masked rendered screen and a short
``capture-log.json`` status record, rather than the original log.

Reproduce it directly, without extracting files or contacting a scheduler:

```sh
qtop --load-sample /path/to/qtop_sample_anonymous.tar
```

Add ``-E`` to export the reproduced state or ``-O`` to save its screen without
printing it. ``-o`` overrides remain available. Loading a snapshot ignores local
configuration and ``QTOP_SCHEDULER``; it cannot be combined with ``-b``, ``-s``,
``-f``, ``-L``, ``-A``, ``-w`` or ``-R``. Use the same qtop version for reliable
rendering. The displayed wall-clock timestamp can differ.

A snapshot from a newer qtop opens with a warning about what this version ignores.
If a snapshot still does not load (damaged, or from a much newer qtop), qtop says so
and suggests ``--best-effort``:

```sh
qtop --load-sample /path/to/qtop_sample_anonymous.tar --best-effort
```

It keeps each job, node, queue and diagnostics block that is valid on its own and
drops the rest, warning how many parts it dropped (the log lists them), so you see
part of the cluster instead of nothing. Counts then cover only what was kept.

This reproduces the **parsed state and presentation**, including counts and
job/core associations. It does not replay vendor output parsing. Raw scheduler
traces are excluded by default. Local commands, paths, account-detail lookups
and node-remapping rules are replaced or disabled; name-based color/filter rules
are translated to the replacement identifiers. ``omitted_config`` records the
configuration categories that were reset. ``-LL -A`` adds package sources but
omits the bundled configuration file.

For parser investigations, opt into one or both additional outputs:

```sh
./qtop -b slurm -L -A -e --masked-traces --raw-companion
```

``--raw-companion`` writes a separate ``qtop_raw_traces_*.tar`` in the private
save directory **before parsing**. It contains exact unmasked scheduler input
bytes, including malformed records, with members named by scheduler input key
(for example, ``squeue_file``), and the UTC offsets their dates need. The path is printed on stderr. This archive is
private evidence, separate from the anonymous archive; review it before sharing.
It does not include logs or configuration. It remains available if parsing fails.

``--masked-traces`` adds ``masked-traces/`` to the anonymous archive. Supported
formats include Slurm pipe-delimited jobs/nodes and key/value job details,
PBS JSON jobs/queues and tabular jobs/queues/node records, OAR tabular jobs and
resource YAML, and SGE XML without DTDs. Masking reuses snapshot identifiers,
redacts other data fields and may reformat records. Resource details, extension
fields and unknown values may be redacted; this is experimental debugging input,
not an exact copy or a guarantee of identical parser behavior.
Unsupported or malformed files are omitted entirely and listed by input key in
``masked-traces/report.json``; they are never copied through unmasked.
Extract supported files into a private directory to parse them with ``-b`` and
``-s``; ``--load-sample`` continues to use only the normalized snapshot.
Both options require ``-L -A -e`` and add no trace-processing work without opt-in.

Original traces and logs remain on disk. Sources added by ``-LL`` can still
contain information outside the identifier mapping, so review these before
sharing. Masking does not make the entire working directory safe to publish.

Command-line arguments
----------------------

The command shown in the README, ``./qtop``, is the project wrapper
script. Installed packages expose the same entry point as ``qtop``.
Run ``./qtop --help`` to see the authoritative option list for your
checkout.

### Input selection

-  ``-b SYSTEM`` selects the scheduler backend, e.g. ``slurm`` or ``demo``; ``qtop
   --list-backends`` prints every backend with its default commands.
-  ``-s DIRECTORY`` / ``--source-dir`` reads scheduler output files from
   ``DIRECTORY`` instead of running commands. Passing an existing output file
   selects its parent directory; qtop still needs all files for that backend.
-  ``--load-sample ARCHIVE`` reproduces a portable anonymized support snapshot;
   add ``--best-effort`` to see what can still be read from one that does not load.
-  ``-f FILE`` uses a custom qtop configuration file.
-  ``-o KEY=VALUE`` overrides a top-level option; repeat it for multiple values.

### Display controls

Section titles carry fixed numbers 1-4, even when other sections are hidden.

-  ``-1`` hides the accounting summary section.
-  ``-2`` hides the worker-node occupancy section.
-  ``-3`` hides the user accounts and pool mappings section.
-  ``-4`` / ``--no-account-totals`` hides section 4, Account totals, shown by
   default independently of section 3. ``--account-totals`` explicitly shows it.
-  ``-a`` / ``--blindremapping`` forces worker-node remapping.
-  ``-C`` / ``--classic`` selects the classic display style.
-  ``-F`` shows worker-node names, the default since 0.9.20261211;
   ``--numbered-nodes`` labels them with numbers instead.
-  ``-G`` resolves user details with ``getent passwd``.
-  ``--show-groups`` adds primary Unix groups to the account table.
-  ``--expand-queues`` displays one queue or partition per summary line.
   Each expanded line reads ``Total = R + Q + Other``, aligned and in the
   Summary colours; Other counts the queue's listed jobs beyond its R and Q.
-  ``--no-wrap-queues`` keeps the Queueing summary on one physical terminal row,
   clipping overflow to the detected width. This is the default; it is mutually
   exclusive with ``--expand-queues``. ``Q`` cycles compact, expanded, clipped and
   hidden layouts after startup; hidden drops the Queueing line and its legend. Clipping affects display only; normalized exports
   retain every queue. The blocked-queue legend stays on its own line in clipped
   mode, so it is visible even when queue names overflow.
-  ``-T`` transposes the worker-node matrix.
-  ``--node-state-bg [SCHEME]`` colours the background of each node state by its tier,
   with red for down nodes and blue for full ones (``health``, the default) or
   as a traffic light (``availability``); see [Node state backgrounds](#node-state-backgrounds).
-  ``--node-fields FIELD[,FIELD...]`` also shows these fields of each node before the core
   map, named as in ``--json``: ``--node-fields np,reason`` for the CPU count and why a node
   is out of use. A row for the same field in ``workernodes_matrix`` sets its own label,
   length and ``colors``. A field that no node has stays blank.
-  ``-l`` lets the matrix overflow horizontally, which is useful with
   ``less -RS``.
-  ``-m`` disables masking of early empty worker nodes.
-  ``-r`` removes rows made only of absent core markers.
-  ``-rr`` also removes rows made of free, unused cores.
-  ``-c MODE`` sets color mode to ``ON``, ``OFF``, or ``AUTO``.

### Run modes

-  ``-w [SECS]`` enables watch mode. It refreshes every ``SECS``
   seconds, or every 2 seconds when omitted.
-  ``--min-poll-interval SECS`` queries the scheduler at most once per ``SECS``
   seconds; see [Polling policy](#polling-policy).
-  ``-R DATETIME [DURATION]`` replays recorded cluster states; see [Instant Replay](#instant-replay).
-  ``--json`` prints the cluster data as JSON instead of the terminal view.
-  ``--capacity-check``, ``--capex-check`` and ``--opex-check`` print a short answer
   instead; see [Capacity, capex and opex checks](#capacity-capex-and-opex-checks).
-  ``-E`` writes gathered cluster data to a JSON file in ``savepath``; see
   [JSON export](#json-export). It does not write JSON to stdout.
-  ``--record`` saves the cluster state with its UTC time, as watch mode always
   does, for the [audit report](audit.md).
-  ``--metrics-out FILE`` writes Prometheus metrics after each poll; see
   [Prometheus metrics](#prometheus-metrics). ``--metrics-users`` adds user names.
-  ``-O`` saves output without printing the rendered view to stdout.
-  ``-B`` enables the experimental web interface at `127.0.0.1:8080` by
   default and requires ``-e``/``--experimental``. See the configuration below.

### Strict checks

By default qtop favours speed and tolerates common site setups. Three checks
can be made stricter, one at a time or all at once:

-  ``-S`` / ``--strict-check`` compares the scheduler's running-job total with
   the jobs qtop found and displayed.
-  ``--strict-parents`` stops qtop when a parent directory of ``savepath`` or of
   the log is writable by group or others without the sticky bit. Without it,
   such a parent (e.g. a group-writable ``/home`` or ``/gpfs/home``) is noted
   at ``-v`` and qtop continues; the directories qtop owns are always created or
   tightened to mode 0700 and never followed through symbolic links. It also
   disables the best-effort ``/dev/shm`` fallback for ``savepath`` and the log.
-  Live collection validates each cluster state once, in its collection
   thread. ``--strict`` validates it again when the snapshot is built.
-  ``-b slurm_json`` reads non-strict JSON (Slurm 26.11 ``serializer/xjson``
   with ``SerializerParameters=complex`` or ``json6``) with a warning;
   ``--strict`` stops instead. See the Slurm JSON backend below.

``--strict`` turns on all four. It costs about half a second per frame on a cluster of several thousand
nodes, mostly from the second validation.

### Experimental features

These features are optional and may change or be removed between releases;
`qtop --list-backends` marks the experimental backends. Each feature is listed with how
to turn it on; "checked" means qtop refuses to start without the stated options.

| Feature | Turn on with | Required, checked | Details |
| --- | --- | --- | --- |
| Web interface | `-B` | `-e` | [web configuration](#experimental-web-configuration); no login or TLS |
| Queue idle/total node counts | `--queue-nodes`; optional `experimental_queue_nodes` mapping | `-e` | [queue-node summary](#experimental-queue-node-summary) |
| Masked scheduler-format traces in a support archive | `--masked-traces` | `-L -A -e` | [support archives](#support-archives) |
| Separate private archive of unmasked inputs | `--raw-companion` | `-L -A -e` | [support archives](#support-archives) |
| Configured GPU pairs below the matrix (Slurm) | `experimental_gpu_pairs` in user `qtopconf.yaml` | none | [GPU pairs](#experimental-configured-gpu-pairs-slurm) |
| Topology blocks / NVLink domains (Slurm) | `experimental_nvlink_blocks: true` in user `qtopconf.yaml` | none | [Topology blocks](#experimental-topology-blocks-nvlink-domains-slurm) |
| Audit report and `sacct` check | `python -m qtop_py.audit` on samples from `--record` or `-w` | none | [Auditing](audit.md) |
| Hardware map: racks, blocks and device groups (any backend) | `experimental_hardware_map: FILE` in user `qtopconf.yaml`, or `-o` | none | [Hardware map](#experimental-hardware-map) |

`-A` is not experimental.

### Experimental web configuration

The web interface remains experimental and has no authentication or TLS. The
missing login is deliberate: `api.json` carries scheduler state that any local
user can already query with the workload manager's commands. Where the scheduler hides
jobs between users (`PrivateData` in Slurm), do not use it on a shared login node: every
user there can read the page. Only these paths are
served; any other returns 404:

| Path | Content | Names |
| --- | --- | --- |
| `/`, `/index.html` | the page | all |
| `/api.json` | the cluster state; it links to its schema (`Link: rel="describedby"`) | all |
| `/metrics` | the [Prometheus metrics](#prometheus-metrics), to scrape without a file | nodes, queues, jobs on accelerators; users with `--metrics-users` |
| `/summary.json` | how many nodes, jobs, CPUs and accelerators are free, allocated or unavailable | none |
| `/schema.json` | the JSON Schema of `/api.json` | none |
| `/openapi.json` | the [OpenAPI](https://www.openapis.org/) 3.1 description of these paths, for client generators and AI agents | none |

`experimental_web_public: true` serves only the last three, for a status page that others may
see. `-A` masks the names everywhere instead. A replay with `-R` publishes neither
`/metrics` nor `/summary.json`, as past states are not current totals. While the server
listens on `127.0.0.1` or `localhost`, it answers only requests addressed to `localhost`
or an IP address, so that a web site cannot read it through your browser under
its own name; a reverse proxy in front of it must send such a `Host` header.
Configure its IPv4 address or hostname and port in `qtopconf.yaml`:

```yaml
experimental_web_host: 127.0.0.1
experimental_web_port: 8080
experimental_web_public: False
```

[contrib/demo-api/demo_api.py](../contrib/demo-api/demo_api.py) writes the same answers for the simulated
`demo72` rack as static files, with a page to try the requests; its first lines say how to open it.

The port must be an integer from 1 to 65535. Set the host to `0.0.0.0` only
when intentionally exposing the interface on all IPv4 interfaces; unless
`experimental_web_public` is on, qtop then warns at startup that there is no login. These settings
are read when `-B -e` starts the server; restart qtop to change them. The address
is recorded in the log. Anonymous support snapshots omit these site settings. Imported snapshots also
discard them; any network exposure must be selected locally, for example with
`-o experimental_web_host=0.0.0.0`.

### Debugging and support

-  ``-v`` increases verbosity. Repeat it for more detail.
-  ``-d`` prints debug messages and operational-error tracebacks to stderr
   in addition to the log file.
-  ``-S`` strictly compares reported running jobs against jobs displayed
   by qtop.
-  ``-L`` creates a support archive; ``-LL`` also includes the bundled
   configuration and Python package sources.
-  ``-A`` masks identifiers where the backend supports it. Raw scheduler files
   are excluded from its support archive; see [anonymization scope](#anonymization-scope).
-  ``-e`` opts into experimental features (currently the web interface,
   ``--queue-nodes``, ``--masked-traces`` and ``--raw-companion``).
-  ``-V`` prints the qtop version; ``--support-info`` prints what a bug report
   needs: versions, system, schedulers found, configuration files and log.
-  ``-h`` shows command help.

### Known limitations

- **Now, not history:** qtop shows allocations at one moment, not CPU, memory or GPU use. `-R` replays
  only what watch mode recorded.
- **Estimated placement:** where a scheduler names CPU counts but not CPU IDs, qtop lays the jobs out
  itself, so a column is not necessarily that job's core.
- **Job arrays:** at most 1,000,000 waiting Slurm array tasks are expanded; beyond that qtop stops and
  asks for `squeue -r` output. Slurm traces saved with `squeue -r` may miss tasks (SchedMD/slurm#253).
- **HTCondor pools with several schedds** need `-global` in the configuration.
- **The web interface** has no login or TLS; keep it on `127.0.0.1`.
- **Native Windows** mostly serves the demos and saved traces, as few schedulers run there.
- **Anonymized captures** mask names but keep the cluster's size and shape; review them before sharing.

### Troubleshooting failures

On POSIX, qtop keeps its log directory private (`0700`) and opens logs as
user-owned regular files with mode `0600`. Existing logs, including group/other-
writable or read-only files, are repaired automatically and appended to without
truncation. Owned directories under `~/.local/qtop` are restored to `0700` even
when their existing modes prevent reading or traversing them.
Symlinks, hard links, special files and foreign-owned logs are refused.

Live scheduler commands have a 180-second timeout. Set `scheduler_command_timeout`
in your configuration or use `-o scheduler_command_timeout=240` for slower clients.
The value must be positive and finite. Timeouts terminate the client (and its
process group on POSIX), discard partial output and preserve the previous trace.
Required command failures exit with a diagnostic; optional-detail fallbacks remain
available. Each command is also limited to 256 MiB of stdout and 1 MiB of stderr.
Exceeding either limit kills the command and discards its partial output.

XML and JSON inputs are limited to 256 MiB, 64 nesting levels and two million
structural items (XML elements; JSON containers/separators). YAML input is limited
to 256 MiB with 64 indentation levels and 1 MiB lines/literals; Python literals
also have a 100,000-AST-node limit. Imported support snapshots retain their
64 MiB JSON member limit and additionally reject archives exceeding 10,000
members or 1 GiB of decompressed tar data. Duplicate snapshot members are rejected.
These are input budgets, not guarantees of a particular peak memory or CPU time.

Terminal displays escape untrusted control characters and literal backslashes;
qtop's own colours remain active. JSON exports and original trace captures retain
the original values. Log records escape embedded controls, including newlines,
so input cannot introduce additional log records.

Expected filesystem, configuration, scheduler-command and malformed-input
failures print a concise diagnostic to stderr and exit with status 1.
Argument syntax rejected by argparse uses status 2. Successful operations
use status 0. Unexpected programming errors still raise tracebacks.

Detailed operational-error tracebacks are saved in
``$HOME/.local/qtop/logs/qtop.log`` once logging has initialized. Add ``-d``
or ``--debug`` to also see them on stderr. If logging cannot start, the
console diagnostic identifies the failed filesystem path when available.

- Check ``-s`` and the selected scheduler when an input file is missing.
- Check directory permissions for the source, save directory and log path.
- A configuration file selected with ``-f`` must exist and contain usable
  configuration. Missing optional system or user configuration is allowed;
  unreadable optional files are reported.
- Supply ``-o`` overrides as ``KEY=VALUE``. Values may contain ``=``.
- If a scheduler command cannot start, check ``PATH`` or load its module.
  Nonzero command exits are failures; successful commands may issue warnings
  on stderr. Failed captures leave any previous snapshot intact.

Usage tips
----------

-  Start with ``./qtop -b demo`` when testing terminal size, color, or
   keyboard navigation. It avoids accidental scheduler calls.
-  On a live cluster, pass ``-b pbs``, ``-b sge``, ``-b oar``, or
   ``-b slurm`` when auto-detection is not enough.
-  Use ``-s`` when another process has already collected scheduler
   output files. This is helpful for debugging and for reproducing an
   issue away from the cluster login node.
-  Combine ``-l`` with ``less -RS`` when the worker-node matrix is wider
   than the terminal.
-  Use ``-L`` when preparing a bug report. Review the archive before
   sharing it, especially when scheduler output might include sensitive
   hostnames or account names.
## Experimental queue-node summary

Use `qtop -b slurm -e --queue-nodes` to add idle/total node counts per queue
(#210). Slurm and SGE use their reported queue memberships; PBS and OAR show
`?/?` unless you supply an administrator-verified mapping in user `qtopconf.yaml`:

```yaml
experimental_queue_nodes:
  old_nodes: node[001-022]
  new_nodes: node[023-033]
```

Mappings override reported membership for the specified queues. Node ranges
preserve padding; overlapping queue pools are allowed and duplicates are counted
once per queue. Missing mapped nodes produce `?/total`, not an invented idle
count. Invalid mappings produce a message without interrupting the dashboard.

Idle means an observed idle node with no recorded CPU/job or GPU allocation;
flagged Slurm idle states are excluded. These counts describe the unfiltered
collected snapshot, not whether a particular job can run: reservations, queue
policy and resource requirements still apply. Queue pools can overlap, so their
totals need not sum to the cluster total. The option adds no scheduler commands.

Sample replay retains the display option. Manual mappings are omitted from
anonymized samples to avoid exposing node patterns; PBS/OAR counts then remain
unknown. Native Slurm/SGE memberships survive anonymization and replay.

# Accelerators by node (Slurm)

GPUs are cores of another kind: in the worker-node matrix, each Slurm node with
GPUs, TPUs or NPUs gets one cell per device, ahead of its cores, holding the ID of
the user whose job has it, coloured as that job's cores are. With the default
transposed matrix, a `gpu_map` block precedes each node's `core_map`:

```text
===> 2. Worker Nodes occupancy <=== (wnid_lines/gpu_map/core_map/Node state/queue name)
01|7___|777777777777777777777777777777777777____...|b|i|
02|1111|111111111111111111111111111111111111111...|b|t|
09|????|_______________________________________...|d| |
```

Without `-T` transposition, the device lines (`=Gpu0`, `=Gpu1`, ..., `=Tpu0`,
`=Npu0`) come before the CPU lines (`=Cpu0`, ...), between two dashed rules, as the
`|` separators set off each section of the transposed matrix. `occupancy_column_order` can place
`gpu_map` elsewhere, as well as the rows a site adds: `workernodes_matrix` in `qtopconf.yaml`
has an example that shows each node's CPU count, coloured by its `colors`. `_` is an idle device; a gray `?` means Slurm
reports the device in use (or reports no usage, as for a down node) but not which
job holds it, as with `--slurm-summary`, which collects no per-job indices.
MIG slices follow a node's whole GPUs, one cell each: the user of the slice's job, or a
gray `%` for a slice no listed job holds. Slurm's `GresUsed` names whole GPUs idle
only with a whole-GPU entry: when it lists MIG slices alone, the whole GPUs stay `?`.
Where Slurm lists devices in use but qtop cannot name their jobs, a note counts them:
a `WARNING:` for nodes without `scontrol --details show jobs` allocation details; for
jobs absent from `squeue` or those details, a `WARNING:` to run `qtop --all`, which
shows hidden partitions, unless the snapshot was collected with it. Otherwise an `INFO:`
says that Slurm's `PrivateData=jobs` hides other users' jobs, and that jobs may start or
end between the commands, which run at the same time but return at different moments.

Jobs that start after `squeue` answered are in the later `scontrol --details show jobs`
answer only. qtop lists such a job from those details, so its GPUs, TPUs and NPUs show
its user instead of `?`, when all of these hold: it holds accelerators, its `JobState`
is active (running, completing, suspended), and its block names `UserId`, `JobState`,
`Partition`, `NumCPUs` and `NodeList`. It then counts like any job, in the matrix, the
accounts and the totals, and an `INFO:` note gives how many were added. Jobs without
accelerators keep `squeue`'s view, and a `squeue` command customized to filter users or
partitions is not broadened beyond the jobs that hold accelerators.

MIG slices held by a job are listed in the `accelerator_map` lines as `mig4-5=103`
after the node's whole GPUs; unheld slices appear only in the matrix, as `%`.
When `sinfo` reports a node's `Gres` or `GresUsed` that qtop cannot read, such as a
GPU count that disagrees with its indices, a `WARNING:` names one such node, its value
and the `sinfo` command to check it with; qtop.log lists every node.
Nodes with fewer devices are padded with `non_existent_node_symbol`, as for cores.
A device shared by several jobs shows the first job's user. `rem_empty_corelines`
drops unused device lines as it drops unused CPU lines.

The CPU lines are the scheduler's allocatable CPUs: logical CPUs, so hardware
threads when SMT is on (Slurm `CPUs`, PBS `np`), which is why they are labelled
`Cpu0`, `Cpu1`, ... and the Summary counts `cpus`, not cores. Configuration keys
keep their names (`core_map`, `core_coloring`, `rem_empty_corelines`).
Other backends fill the lines with their own unit: LSF job slots, HTCondor
slot CPUs, SGE slots on `num_proc` lines, Kubernetes allocatable CPUs and OAR
resources. Where the scheduler names counts but not CPU IDs (LSF, HTCondor,
SGE, Kubernetes, Slurm without `CPU_IDs`), qtop lays the jobs out itself and
the placement note says `estimated`. Device lines for accelerators without a
scheduler index are numbered by position, not by device ID.

In the Summary, `Up` counts nodes whose state is not only down (`d`), offline
(`o`) or unknown (`?`), and `Free` counts nodes whose first state letter is
the scheduler's free state (`-`): PBS `free`, Slurm `idle`, LSF `ok`, or any
HTCondor machine that is not off, so a `Free` node may already run jobs. The
`--node-state-bg` tier `free` (no CPU in use) is the stricter count.
`working/total cpus` divides CPUs held by jobs by all CPUs, including those of
unavailable nodes.

To leave some kinds out, or show CPUs only, list the kinds to show:

```yaml
matrix_accelerators: gpu   # all (the default), none, or some of gpu, tpu, npu
```

It applies to the matrix cells, the job-ID lines and the experimental block notes,
and works with `-o matrix_accelerators=none`. It changes the display only:
collection, exports, `-A` and replay keep every device.

Devices come from the node's Slurm GRES (`gpu:`, `tpu:` and `npu:` entries of any
type and count; `IDX:` indices when Slurm reports them, otherwise numbered from 0)
and their jobs from `scontrol show job -d` (`GRES=...(IDX:...)`). Indices are
Slurm GRES indices, not CUDA or physical IDs. MIG slices are left out. Exports,
`-A` and replay keep the devices; TPU and NPU records carry a `kind` field, and
records without one are GPUs.

For job IDs instead of users, add one line per node before or after the matrix:

```yaml
accelerator_map: before   # or after; false (the default) shows only the matrix cells
```

```text
INFO: Accelerators by node (job IDs, ? = unknown):
INFO: gpu003: gpu0-1=101 gpu2-6=idle gpu7=102
INFO: npu007: npu0-7=idle
```

Consecutive devices with the same jobs share a label, so 8 or 64 devices stay one
line. When the node matrix is hidden (`-2`), these lines join the qtop notes.

# Experimental topology blocks: NVLink domains (Slurm)

GB200/GB300 NVL72-class clusters describe each NVLink domain (rack) to Slurm as a
block of the `topology/block` plugin, in `topology.conf`
(`BlockName=nvl72_01 Nodes=nvl[001-018]`) or `topology.yaml` (`block:` / `blocks:`).
qtop reads them from `scontrol show topology`, collected as the optional
`topology_file` trace, and lists each block as a link domain below the
accelerator map, in the words of the [hardware map](#experimental-hardware-map)'s
`link=@<group>` domains:

```text
INFO: Link domains (Slurm topology/block, experimental_nvlink_blocks):
INFO: nvl72_01: 18 nodes (4 free, 14 busy), gpu 16/72 idle, jobs across link domains: 301
INFO: nvl72_02: 18 nodes (11 free, 6 busy), gpu 52/72 idle, jobs across link domains: 301
```

Free nodes are idle and run no jobs, as in the Summary's `Free`; busy nodes run
jobs; the rest are down, drained or reserved. Accelerators count as idle as in the
accelerator map, so unknown usage (`?`) is not idle. Jobs across link domains
run on nodes of more than one block, so their GPUs do not share one NVLink domain.

Only `BlockName=` records are used: `AggregatedBlock=` records (higher
`BlockSizes` levels) and `topology/tree` switches are not NVLink domains and are
ignored. Slurm does not document this output, so qtop follows Slurm's own
`topology/block` printer: one `BlockName=<name> BlockIndex=<n> Nodes=<hostlist>
BlockSize=<n>` line per block. A cluster without `topology/block`, a failed
command or a missing trace shows no blocks; failures are logged, not displayed.
`--slurm-summary` does not collect the trace. For offline input, save the output
as `topology.txt` alongside `squeue.txt` and `sinfo.txt`.

Each node in a block carries its name in `slurm_block`. Exports and replay keep
it; `-A` masks block names (`b_anon_block_0`, ...) in the state and in the
masked `topology.txt` trace, keeping the grouping.

The lines are experimental and hidden unless you enable them in your `qtopconf.yaml`
(or with `-o experimental_nvlink_blocks=true`):

```yaml
experimental_nvlink_blocks: true
```

The trace is collected either way, so support archives and replays carry the
blocks; enabling the lines later shows them for saved input too.

`tools/gen_rack_trace.py` simulates such a system, since no public Slurm trace
of one exists. Each rack is one block of 18 nodes with 4 GPUs each. Jobs request
`--segment`, a training campaign runs as a chain of dependent jobs, and there are
array throttles, one GPU node failure and one maintenance drain. The script
writes a capture every `--interval` seconds into `snapshots/<time>/`, plus
`sacct.txt`; the same arguments always give the same files. View a capture with
`qtop -b slurm -s <out>/snapshots/<time>`. The `rack_draining` and
`rack_node_fail` samples are two of its captures:

```console
python3 tools/gen_rack_trace.py --racks 1 --hours 24 --interval 300 --out rack-trace
```

`--partitions tiered` replaces the default `gpu` and `debug` partitions with
common queue names, ordered by `PriorityTier`: `urgent`, `interactive`, `debug`,
`gpu`, `batch`, `transfer`, `gpu-low` and `batch-low` (after the
[HPCBIOS_05-05](https://hpcbios.readthedocs.io/en/latest/HPCBIOS_05-05.html)
naming policy). Interactive jobs get at most 4 nodes and 2 hours, debug jobs 30
minutes, and batch jobs half the nodes and 24 hours. Higher tiers requeue running
`gpu-low` and `batch-low` jobs (`PreemptMode=REQUEUE`). One urgent job arrives in
the afternoon; it may also requeue `gpu`, `batch` and `transfer` jobs. CPU-only
`batch` and `transfer` jobs take host cores, so a node can be fully allocated
while its GPUs are idle. `events.log` lists the failures, drains and
preemptions, and `sacct.txt` has a `PREEMPTED` row for each requeued run.

`make dev-demo-gif` records `./qtop -b demo_slurm_arrays -Gw` in `artifacts/demo/` and turns it
into the README's demo GIF, `qtop_py/contrib/qtop_demo.gif`, with asciinema's `agg`.
Run it in an unpacked release (`git archive v<version>`), so that the GIF shows a version users can install.
The README links the GIF by the commit that added it, so a pull request and
each PyPI release show their own GIF: after committing a new one, point the
README's link at that commit.

# Experimental configured GPU pairs (Slurm)

Add this optional mapping to your user `qtopconf.yaml` to display job ownership
for administrator-verified GPU pairs below the worker-node matrices:

```yaml
experimental_gpu_pairs:
  gpu[001-009]: [[0, 1], [2, 3]]
```

Slurm hostlists preserve leading zeros; a single hostname also works. Each
node may occur only once and each GPU index may occur in only one pair per node.
Pairs are numbered from 1 in configuration order. For example,
`gpu003: pair1[gpu0=101, gpu1=101] pair2[gpu2=102, gpu3=103]` shows both
whole-pair and split ownership. Multiple job owners are separated by `/`.

Indices must match the node's Slurm GRES configuration. This feature does not
discover or verify NVLink connections, infer GPU placement from CPU IDs, or
map MIG instances to physical GPUs. Missing ownership is shown as `?`; `idle`
requires explicit node GPU usage data showing that index is unused.
Placeholders, empty GPU resource lists, and MIG-only usage cannot establish
idle physical GPUs. Explicit zero GPU usage can establish idle status. Collection
snapshots can race, so this is allocation information rather than live usage.
Malformed mappings produce a message instead of interrupting the matrix.

The feature reuses existing `sinfo` and detailed `scontrol` snapshots and adds
no scheduler commands. Omit the mapping to disable it. Anonymized samples omit
the mapping because its node patterns identify the installation.

# Experimental hardware map

A hardware map groups nodes (racks, blocks, autoscaled pools) and lists their
devices, for every backend, in a few lines. Each line names nodes, then
`key=value` fields; a `#` at the start of a line or after a space begins a comment:

```text
## nodes                                        fields
h100nvl[01-08]                                  rack=4 gpu=0-3 link=0-1,2-3 numa=0-1,2-3
gb200-[001-144]                                 rack=18 gpu=0-3 link=@rack numa=/2
frontier[00001-00016]                           gpu=0-7 card=/2 link=0-7 numa=/2 nic=/2
fugaku[0001-0384]                               rack=384 core=0-47 numa.core=/12
re:^gke-tpu-(?P<pool>[a-z0-9-]+)-[0-9a-f]{8}    tpu=0-3
login[1-2]
```

| Field | Meaning | Where it comes from |
| --- | --- | --- |
| nodes | a hostlist, or `re:<regex>` searched in each node name, for names an autoscaler makes | the scheduler's node names |
| `<group>=N` | runs of N nodes in hostlist order: `rack=4` makes `rack0`, `rack1`, ...; more nest (`rack=72 block=18`) | the site's racks; Slurm `topology.conf` |
| named captures | a `re:` line's groups, named by what they captured: `pool=v5p-a` | node naming, node pool labels |
| `gpu=`, `tpu=`, `npu=` | the node's devices by the scheduler's index: `0-3`, or `0+2+4-7` | Slurm GRES (`AutoDetect=nvml` follows `nvidia-smi -L`) |
| `link=` | devices joined by a GPU link (NVLink, Infinity Fabric, Xe Link), one set per comma: `0-1,2-3` | `nvidia-smi topo -m`: `NV#` between GPUs; `amd-smi topology`; `xpu-smi topology` |
| `numa=` | devices close to each NUMA node, one set per comma, in NUMA order | `nvidia-smi topo -m` "NUMA Affinity"; hwloc (`lstopo`) |
| `card=` | devices in one package: MI250X dies, Intel GPU Max tiles | `amd-smi`, `xpu-smi`; hwloc |
| `nic=` | devices served by each network card, in NIC order | `nvidia-smi topo -m` (`NIC#` columns); hwloc |
| `x-<name>=` | any other device sets, carried as they are, e.g. `x-mig=0,0,1,1`; a later qtop may adopt the name | the site |
| `core=` | the node's cores by the scheduler's index (Slurm's, not the OS CPU numbers): `0-71` | Slurm `CPUTot`; `lscpu` |
| `<set>.core=` | a set field over cores; the Nth set is the Nth set of the same field over devices: `numa=0-1,2-3 numa.core=0-35,36-71` | hwloc (`lstopo`), cgroup cpusets |

Any set field also takes `/N`, runs of N in index order (`link=/2` is
`0-1,2-3,...`), and `link=` takes `@<group>`: the devices of all nodes of that
group are joined, as in an NVL72 rack of 18 nodes (`rack=18 link=@rack`). Each
group's note then names its domain and the jobs split between domains, which
have lost the link between their parts. Sets are listed from coarse to fine; a
set field whose sets each lie within one set of another nests in it, as in
node, numa, link, card, gpu, and fields that do not nest are separate views.

- Group counts must divide the hostlist, and inner groups their outer ones.
  Groups are numbered per name across the file, so a second line's first rack
  follows the first line's racks. A line without groups is one group, named by
  its nodes.
- A node in a hostlist line is not matched by a `re:` line; among `re:` lines
  the first match wins. `re:` lines take no `<group>=N`, since an autoscaler's
  node order means nothing.
- Device sets must use the line's devices, and core sets its cores, each at most once.

[hardware-map-examples.md](hardware-map-examples.md) has one line for each of a range of
distinct architectures, from 8-GPU servers to NVL72 racks and CPU-only systems.

Each field is meant to come from one such source, so that a later qtop can
derive the map instead of having it written; pinning fields (cgroup cpusets)
are planned ([roadmap](ROADMAP.md#hardware-map)). Name the file in your `qtopconf.yaml`,
or with `-o`; qtop checks it before the first frame and refuses to start if a
line is wrong, naming the line:

```yaml
experimental_hardware_map: ~/.local/qtop/hardware-map.txt
```

qtop then adds one note per group, after the backend's notes: its nodes by tier
(free, partial, full, reserved, unavailable, as `--node-state-bg availability`
colours them, plus listed hosts the scheduler did not report), the idle devices
and idle device sets, and the jobs that run in more than one group. Devices on
unavailable nodes do not count as idle, and a set is idle only when all its
devices are. With the sample in `tests/plugins/slurm_samples/h100nvl/`, eight
servers with four H100 NVL each, `h100nvl07` drained and job 404 on both racks:

```console
$ ./qtop -b slurm -s tests/plugins/slurm_samples/h100nvl -F \
    -o experimental_hardware_map=tests/plugins/slurm_samples/h100nvl/hardware-map.txt
INFO: Hardware map (experimental_hardware_map):
INFO: rack0: 4 nodes (2 partial, 2 full), gpu 3/16 idle, link 1/8 idle, numa 1/8 idle, jobs across groups: 404
INFO: rack1: 4 nodes (2 free, 1 partial, 1 unavailable), gpu 10/16 idle, link 5/8 idle, numa 5/8 idle, jobs across groups: 404
```

A node whose devices differ from its line gets a `WARNING` line for its group.
The map describes; it does not measure. qtop infers no connectivity from it, and
device indices are the scheduler's, not CUDA or NVML IDs: check them once on a
node against `nvidia-smi topo -m`. The matrix keeps its order; drawing the
groups in it is planned. Anonymized samples omit the setting.

### What each scheduler needs

qtop runs the scheduler's own client commands as you, from any host where they work, and
needs no privileges. It sees only what they show you: sites that hide other users' jobs
(Slurm's `PrivateData`, PBS's `query_other_jobs`, Kubernetes RBAC) hide them from qtop too.

| Backend | Commands on `PATH` | Checked against |
| --- | --- | --- |
| `slurm` | `squeue`, `sinfo` | Slurm 26.11.0 live; text samples |
| `slurm_json` | `scontrol` with `--json` | Slurm 26.11.0 live; synthetic samples of other versions |
| `pbs` | `pbsnodes`, `qstat` | OpenPBS 23.06.06 (one host) and Torque 6.1.3 live; 447 captures from grid sites in 2012; PBS Pro samples |
| `sge` | `qstat` with `-xml` | samples from sites, versions not recorded |
| `oar` | `oarnodes`, `oarstat` | samples from sites, versions not recorded |
| `lsf` (experimental) | `bhosts`, `bqueues`, `bjobs` | synthetic samples of the documented LSF 10.1 formats |
| `htcondor` (experimental) | `condor_status`, `condor_q` | synthetic samples |
| `flux` (experimental) | `flux` | flux-core 0.91 test instances |
| `kubernetes` (experimental) | `kubectl` | synthetic samples |

`qtop --list-backends` prints the full commands. Torque's `qstat` has no `-F json`: when the
default command exits with a usage error, qtop reads `qstat -f -t` (or `qstat -f`, where `-t` is
missing too) and `qstat -q` instead. Unlike Torque's `qstat` table, which cuts user names at 15
characters, `qstat -f` has them whole. Commands you configure yourself are run as they are.

### Slurm JSON backend

`-b slurm_json` reads Slurm data-parser JSON instead of the legacy text formats.
Autodetection prefers the legacy `slurm` backend; JSON collection is selected
explicitly with `-b slurm_json`. Queries run sequentially as `scontrol --json show
partitions`, then `nodes`, then `jobs`. This ordering puts the typically smaller
responses first; it is not a measured RPC speed ranking.

```console
./qtop -b slurm_json -w
./qtop -b slurm_json --slurm-json-squeue --all -w
./qtop -b slurm_json -s tests/plugins/slurm_json_samples/v0.0.43 -F
```

The first collection also checks JSON capability, without an extra help/RPC
probe. Unsupported JSON, unknown parser versions and empty command output cause
one diagnostic and a switch to legacy Slurm. A valid `jobs: []` is an empty
cluster, not missing JSON support. Malformed allocation data and ordinary RPC
failures are errors, not reasons to silently downgrade. For clients whose
`scontrol` returns empty job JSON, `--slurm-json-squeue` substitutes
`squeue --json --states=all`. `--all` is passed only when requested, to every
live command; it never bypasses Slurm permissions.

In watch mode one background collector starts on a 20-second monotonic cadence,
independently of keypresses, redraws or the `-w` display interval. Slow collections
skip missed slots and never overlap. Each command uses
`scheduler_command_timeout` (180 seconds by default); shutdown cancels and reaps
in-flight clients. Failed refreshes retain the previous complete observation.
The qtop notes show its age since successful completion and the collection span.
Freshness/failed-refresh messages are transient UI information; exported state
keeps its existing schema. These responses **are not globally atomic**: a job can
change between the partition, node and job queries. The in-process publication
contains a complete, validated collection; exports use the existing unique-file
publication path. Collection-command, visibility or timeout changes restart the session.

Supported data-parser metadata versions are `v0.0.40` through `v0.0.46`.
Version 46 is checked against Slurm 26.11.0; see the fixture README for
source provenance and the limits of this synthetic validation.
The older `allocated_nodes`/socket dictionaries and newer
`nodes.allocation`/socket arrays are distinct adapters into existing Slurm
accounting, identity, host-list and GRES rules. Other versions are rejected;
offline malformed/unsupported traces never fall back to live commands.
Duplicate JSON keys, conflicting identities, missing or inconsistent per-node
allocations, invalid GPU indices and out-of-budget topology are rejected.
Overlapping or over-capacity CPU allocations cannot fit the existing single-job
CPU map and are rejected rather than silently dropping assignments.

Slurm 26.11 adds `serializer/xjson`, which a site selects with
`SerializerPlugins` in `slurm.conf`; `scontrol --json` then uses it with the same
data-parser schema, so `-b slurm_json` reads it unchanged: exponent floats,
`null` for non-finite numbers (read as unset) and U+FFFD for unsupported code
points. Its `SerializerParameters=complex` (bare `NaN`, `-NaN`, `Infinity`) and
`json6` (`\xNN` string escapes) output is not strict RFC 8259 JSON, so it is not
supported: qtop reads such tokens as unset numbers and escaped characters, with
one warning per response, and `--strict` stops with an error naming those
parameters instead.

Socket/core bitmaps are expanded to Slurm abstract CPU IDs using reported node
SMT topology and compared with per-node allocation counts. Exact full-core
allocations are labelled `slurm`; partial-SMT placement is labelled `estimated`
while retaining the per-node count and candidate core. Missing details use the
existing explicit estimation policy. Older JSON without per-node counts can be
ambiguous for partial-SMT allocations across several nodes; inconsistent totals
are rejected rather than inventing an uneven distribution. `CPU_IDs` are not
Linux task affinity. State flags remain intact in exports, while Slurm compact
flag precedence controls display/accounting (for example, COMPLETING overrides
RUNNING). Arrays, bounded pending-array groups, heterogeneous
components and multiple eligible partitions retain their existing identities.

GPU/MIG metadata preserves configured types, counts and reported GRES indices.
Indices are Slurm resource indices, **not physical GPU numbers**. MIG parent
UUIDs remain unknown; there is no NVML, live GPU telemetry or invented physical
MIG topology. Raw capture and archive replay work with the JSON traces. `-L -A`
provides the existing portable anonymized state/config replay. For
`--masked-traces`, JSON sources are conservatively listed as omitted because
unknown JSON fields may contain private identifiers; use the portable snapshot.
An explicitly requested `--raw-companion` remains private, unmasked data.

The small committed fixtures are synthetic schema examples, not real-cluster
captures. See [Slurm's client guide](https://slurm.schedmd.com/rest_clients.html)
and [schema release notes](https://slurm.schedmd.com/openapi_release_notes.html).
No real Slurm RPC performance or real-cluster validation is claimed.

### Slurm summary mode

`--slurm-summary` selects the legacy `slurm` backend and runs only the configured
`sinfo` and `squeue` commands, skipping `scontrol` allocation details:

```console
./qtop --slurm-summary -w
./qtop -b slurm --slurm-summary --all -w 1
```

Collection runs synchronously on every display cycle, as in the original text
backend. There is no 20-second collection timer or background collector in this
mode; the existing `-w` interval and time spent collecting/rendering govern the
cycle. Command timeouts still apply. Default autodetection prefers legacy
Slurm; explicit JSON selection retains its independent 20-second cadence.

Reported job states, node inventory and GPU counts/types remain available where
the configured summaries provide them. CPU positions and uneven per-node CPU
counts may be estimated; the matrix labels estimated placement. Per-job GPU
indices are unavailable, even if node-level allocated GRES indices are reported.
Summary mode also ignores optional allocation-detail traces during offline replay.
It cannot be combined with `--slurm-json-squeue` or an explicit non-Slurm backend.
As an explicit selection it overrides scheduler environment/configuration defaults.

### LSF backend (experimental)

The LSF, HTCondor, Flux and Kubernetes backends are experimental: they have fewer
production hours than the others, and `--list-backends` marks them.

`-b lsf` reads LSF output; autodetection selects it when `bhosts`
is on the `PATH`. Each frame runs three commands (see `qtopconf.yaml`):

```console
bhosts -w
bqueues -w
bjobs -u all -o "jobid jobindex stat user queue exec_host submit_time delimiter='|'"
./qtop -b lsf -s tests/plugins/lsf_samples/basic -F
```

- **Hosts** come from `bhosts -w`; `MAX` is the slot count (when it is `-` or
  exceeded, the slots in use). `ok` is shown as `-`, `closed_Full`/`closed_Excl`
  as `j`, `closed_Busy` as `b`, administrator or policy closures (`closed_Adm`,
  `closed_Lock`, `closed_Wind`, ...) as `o`, and `unavail`, `unreach` and
  `closed_LIM` as `d`; anything else is `?`.
- **Jobs** keep LSF states (`RUN`, `PEND`, `PSUSP`, `USUSP`, `SSUSP`, ...);
  array elements are `jobid[index]`. Each job fills its `EXEC_HOST` slots in
  bjobs order; `4*hostA:2*hostB` and repeated host names are both accepted, and
  suspended jobs keep their slots.
- **Queues** take status and `MAX` from `bqueues -w`; `Closed` or `Inact`
  queues are marked blocked. Running and pending counts come from bjobs, because
  bqueues counts slots, not jobs.

The backend is built from IBM's documented LSF 10.1 formats and synthetic
traces in `tests/plugins/lsf_samples/`; it has not yet been checked against a
live cluster. If `bjobs` reports "No unfinished job found" with a nonzero exit
status, the live collection fails; replaying a saved empty trace works.

### HTCondor backend (experimental)

`-b htcondor` reads HTCondor JSON ClassAds; autodetection selects it when
`condor_status` is on the `PATH`. Each frame runs (see `qtopconf.yaml`):

```console
condor_status -json -attributes Name,Machine,SlotType,PartitionableSlot,DynamicSlot,State,Activity,Cpus,TotalSlotCpus
condor_q -allusers -json -attributes ClusterId,ProcId,Owner,JobStatus,RemoteHost,RequestCpus,AcctGroup
./qtop -b htcondor -s tests/plugins/htcondor_samples/basic -F
```

- **Machines** group slots by `Machine`. Cores are each partitionable slot's
  `TotalSlotCpus` plus each static slot's `Cpus`; dynamic slots are carved from
  them. A machine whose slots are all `Drained` or in the `Owner` state is shown
  as off (`o`); otherwise `-`.
- **Jobs** are `ClusterId.ProcId`, with condor_q's state letters (`I`, `R`,
  `H`, `S`, `X`, `C`; transferring output is `E`). A job fills its slot's
  `Cpus` (or `RequestCpus`) on the machine named in `RemoteHost`.
- **Queues**: HTCondor has none, so accounting groups (`AcctGroup`) stand in;
  jobs without one are `default`. Running and idle counts come from condor_q.

`condor_q` asks the local schedd; for a pool with several, add `-global` in a
personal `qtopconf.yaml`. Masked source traces (`--masked-traces`) are not
offered for HTCondor and are listed as omitted; `-A` exports are anonymized.
The backend is built from documented JSON output and synthetic traces in
`tests/plugins/htcondor_samples/`; it has not yet been checked against a live pool.

### Flux backend (experimental)

`-b flux` reads a Flux instance through the `flux` command; autodetection
selects it last, when `flux` is on the `PATH` and no other scheduler is. (The
FluxCD Kubernetes tool is also called `flux`: pass `-b` explicitly there.) Each
frame runs (see `qtopconf.yaml`):

```console
flux jobs -A --json
flux resource R
flux resource list -no '{state} {rlist}'
flux resource status -no '{state} {nodelist}'
flux queue list -no '{queue} {enabled.ascii} {started.ascii}'
./qtop -b flux -s tests/plugins/flux_samples/basic -F
```

- **Nodes** are the instance's broker ranks, named and sized by `flux resource
  R`. `flux resource status` gives the state: `avail` is `-`, `draining`,
  `drained` and `exclude` are `o`, `torpid` is `s`, `housekeeping` is `b`, and
  any state marked `*` (broker offline) is down, `d`.
- **Jobs** are the active jobs of all users, by the f58 ID `flux jobs` prints, with
  the state letters `flux jobs` prints (`D`, `P`, `S`, `R`, `C`); a held job is
  `S`, as there.
- **Cores**: the allocated cores of each node come from `flux resource list`, and
  are exact. A job's own cores (its R) are readable only by its owner and the
  instance owner, so each running job takes its share of its nodes' allocated
  cores (`ncores` over `nnodes`). On a node that runs one job this is exact
  (`cpu_allocation_source: scheduler`); where jobs share a node, which job holds
  which core is estimated (`estimated`, with the shared placement note), and an
  allocated core with no listed job is `?`.
- **GPUs** come from `flux resource R` and the allocated line of `flux resource
  list` into the neutral `gpu_*` fields, so the node matrix and `accelerator_map`
  show them. A node's GPUs in use are bound to its job when it runs alone there;
  on a shared node their holder is `?`, as no job's GPU count is visible to users.
- **Queues** come from `flux queue list`; a stopped queue, or one paused by a
  stopped parent, is blocked (`*`). An instance without named queues has one
  anonymous queue, shown as `default`. That trace is optional: a flux-core too
  old for `{enabled.ascii}` still shows the queues its jobs name.

Masked source traces (`--masked-traces`) are not offered for Flux and are listed
as omitted; `-A` exports are anonymized. The samples in `tests/plugins/flux_samples/`
(`basic`, and `gpu_shared` with GPUs and shared nodes) were captured from flux-core
0.91 test instances; they have not yet been checked against a multi-user system
instance.

### Kubernetes backend (experimental)

`-b kubernetes` reads `kubectl get -o json` output, with the user's own
kubeconfig, context and RBAC; qtop installs nothing in the cluster.
Autodetection never selects it, since `kubectl` is installed on many machines
that are no cluster's client (CI runners, laptops); choose it with
`-b kubernetes`, `QTOP_SCHEDULER=kubernetes` or `scheduler: kubernetes` in
`qtopconf.yaml`. Each frame
runs three commands (see `default_commands` in
[kubernetes.py](../qtop_py/plugins/kubernetes.py)):

- `kubectl get nodes -o json`
- `kubectl get pods --all-namespaces -o json`, without Succeeded and Failed pods
- `kubectl get workloads.kueue.x-k8s.io --all-namespaces -o json`, optional:
  without Kueue (or the right to list its Workloads) qtop warns once and
  shows pods only

```sh
./qtop -b kubernetes -s tests/plugins/kubernetes_samples/basic -F
```

| qtop | Kubernetes |
| --- | --- |
| job | pod, as `namespace/pod`; a Kueue Workload not yet admitted, as `namespace/workload` |
| user | namespace |
| queue | Kueue LocalQueue (`kueue.x-k8s.io/queue-name` label, Workload `spec.queueName`), else `default` |
| cores | node `allocatable.cpu`, rounded up; pods fill them by CPU request, in pod order (estimated placement, see below) |
| accelerators | `nvidia.com/gpu`, `nvidia.com/mig-<profile>`, `amd.com/gpu`, `gpu.intel.com/i915`/`xe`, `google.com/tpu` |
| node state | `-` free, `b` busy, `o` cordoned, `d` not Ready |

Job states: `Q` waits for a node or for Kueue admission, `P` is bound to a
node and starting, `R` runs, `E` terminates, `U` is the Unknown phase. `P`,
`R` and `E` hold resources, so they count as running. A pod's CPU request is
the sum over its containers, or its largest init container if that is more;
a container with only a limit is requested at its limit, as Kubernetes
defaults it. Pods without a CPU request take no cores in the matrix.

Kubernetes requests CPU in thousandths of a core, so how pods fill a node's
whole-core cells is a choice; `qtopconf.yaml` sets it, with no command-line option:

- `kubernetes_cpu_accounting: shared` (the default) lays the requests of a
  node's pods end to end and fills that many cores, rounded up; each core is
  drawn as the pod with the largest share of it. Four pods of `250m` fill one
  core, and a node shows full when its requests reach its allocatable CPU, as
  the Kubernetes scheduler sees it. A pod that holds less than half of every
  core it touches may draw no cell, but it is still listed and counted as a job.
- `kubernetes_cpu_accounting: per_pod` gives each pod its own request rounded
  up to whole cores, as Slurm or PBS would allocate it. Small pods are then
  overstated, and a node can show more cores than it has.

`kubernetes_ignore_pods` leaves pods out of jobs, cores, accelerators,
`--metrics-out` and `-E` exports. Each entry is a Python regular expression,
searched in `<owner kind> <namespace>/<pod>`; the owner kind is the pod's
controller (`DaemonSet`, `ReplicaSet` for a Deployment, `Job`, `StatefulSet`,
`Node` for a static pod) or `Pod` if it has none. A Kueue Workload not yet
admitted is `Workload <namespace>/<workload>`. Quote an entry to keep a leading
or trailing space. Unset, every pod is shown:

```yaml
kubernetes_ignore_pods:
  - ^DaemonSet kube-system/            # DaemonSets of kube-system only
  - ^DaemonSet \S+/(node-exporter|dcgm-exporter)-
  - ^Node                              # static pods: kube-apiserver, etcd...
```

`^DaemonSet ` would leave out every DaemonSet pod. Kubernetes still reserves
the CPU that ignored pods request, so a node may refuse a pod that qtop shows
room for.

The GPU type is the NVIDIA GPU Feature Discovery label
`nvidia.com/gpu.product` (`amd.com/gpu.product-name` for AMD, and
`cloud.google.com/gke-tpu-accelerator` for TPUs). The device plugins do not say
which device a pod holds, so the matrix shows whole GPUs as `?` and counts them
per pod; [`--metrics-out`](#prometheus-metrics) joins dcgm-exporter's
per-device telemetry on `(Hostname, namespace, pod)` instead. Jobs Kueue has
admitted run as pods; its ClusterQueue quotas are not shown yet. The samples
in `tests/plugins/kubernetes_samples/` are synthetic and have not yet been
checked against a production cluster.

## Using qtop as a library

`qtop_py.core_api` is the public interface of qtop's scheduler core. It collects a
validated, scheduler-neutral cluster state with no command line, configuration file or
terminal, and it is the module callers should import from (types and two functions of
`qtop_py.metrics` aside, see below).
`tests/test_core_api.py` pins its names; changing them is an API change for the
CHANGELOG.

```python
import os
import tempfile

from qtop_py import core_api
from qtop_py.plugins.slurm import SlurmBatchSystem

with tempfile.TemporaryDirectory() as workdir:
    # Run the backend's own default commands (squeue, sinfo, ...) in the caller's environment.
    state = core_api.collect_state(SlurmBatchSystem, workdir, env=os.environ)
    print(len(state["jobs"]), "jobs on", len(state["nodes"]), "nodes")

    # Or read traces saved earlier, in place (the layout qtop -s DIR reads): nothing runs, no env needed.
    state = core_api.collect_state(SlurmBatchSystem, workdir, core_api.BackendOptions(SOURCEDIR="traces/"))
```

- `collect_state(backend, workdir, options=None, commands=None, config=None, timeout=...,
  cancel=None, env=None)` returns the validated state. `backend` is a backend class
  (any `GenericBatchSystem` subclass in `qtop_py.plugins.*`, e.g. `SlurmBatchSystem`, or
  your own). `workdir` must exist and receives the live traces; `SOURCEDIR` traces are read in place. `env` is required to run
  commands, so the core never reads the environment by itself.
- `collect(...)` takes the same arguments plus `files=` (trace paths by key, when the
  traces are already in hand) and returns a `Collection`: `.state`, `.system` (the backend
  object, e.g. for `TraceMasker`) and `.files`.
- `BackendOptions(SOURCEDIR=None, **switches)` carries a backend's own switches by the
  names its `add_cli_options()` gives them (for Slurm: `ALL_PARTITIONS`, `SLURM_SUMMARY`,
  `SLURM_JSON_SQUEUE`); a switch left out takes its default.
- `command_lines`, `command_env`, `run_commands` and `trace_files` are the steps
  `collect()` composes, for callers that store or ship traces apart from parsing them.
- `anonymize_state(state, mappings=None)` returns `(masked state, mappings)`, as `-A` masks it;
  pass the mappings back in to keep the placeholders of an earlier state.
- `qtop_py.metrics` offers `node_tier(node, backend)`, one of `TIERS`, the availability that
  `--node-state-bg` and the metrics show, and `find_backend(name)`, the backend class to give it.
  `complete(state, backend)` says whether every record was read: `True` or `False` for Slurm, `None`
  for a backend that does not count the records it loses (its class sets no `incomplete_counters`).
- Errors: `OperationalError` for failed commands and missing traces,
  `SchedulerInputError` (a `ValueError`) for unparsable input, and `ValueError` for a
  missing `env=`. qtop reports any other `ValueError` from a backend as unexpected, a
  possible qtop bug, and `-d` shows its traceback.
- The record types (`ClusterState`, `Node`, `Job`, ...) are for type checkers only, as
  qtop supports Python 3.6: import them from `qtop_py.core_state_types` under
  `if TYPE_CHECKING:`.

The core logs to `qtop_py.*` loggers and never configures logging, prints or exits.

**qtop is the reference caller.** `qtop_py/schedulers/collector.py`, the part of qtop
that collects for the CLI, the TUI, `-w` watch mode and support archives, takes all of
this from `core_api` alone: one-shot runs call `core_api.collect(..., files=...)` on the
traces they fetched (live, from `-s` or from a trace archive), and the watch-mode poller
calls it on each round. `tests/test_core_api.py` fails if the collector imports these
names from the core modules behind `core_api`, so qtop keeps using the interface it
offers. Read that module for a full-featured example: configured commands, timeouts,
cancellation, backend fallback and masking.

## Adding a scheduler backend

A backend is a `GenericBatchSystem` subclass in `qtop_py/plugins/`. It implements
`get_jobs_info`, `get_queues_info`, `get_worker_nodes` and `get_mnemonic`, and returns
the scheduler-neutral cluster state; query, display, export and replay never branch on
the scheduler. Optional hooks (`queue_is_blocked`, `node_state_marker`,
`display_messages`, `collection_command`, ...) have defaults in `core_serialiser.py`.

Import the shared interface from `qtop_py/core_api.py` (`GenericBatchSystem`,
`StatExtractor`, `open_input`, `check_empty_file`, `TraceMasker`, ...), and the state
types from `qtop_py/core_state_types.py` under `TYPE_CHECKING`; `tests/test_core_api.py`
pins the interface. A backend reports raw
names: `-A` masks the built state once, for every backend, so it never reads `-A`
or `-L`. Its options carry only collection settings (`core_api.BackendOptions`).
Raise `core_api.SchedulerInputError` with a message naming what is wrong when the
scheduler output cannot be read; a bare `ValueError` (say from `int()` on an unchecked
field) is reported as a possible qtop bug.

A backend is self-standing: its module declares, on the class, `default_commands`
(trace key to `"output file, command"`), the `signature_command` that `-b auto` looks
for and its `state_abbreviations`. Where `-b auto` tries it among the others is a site
choice, `detection_order` in `qtopconf.yaml`; an unlisted backend comes after the
listed ones. `schedulers/registry.py` finds every `GenericBatchSystem` subclass defined in a `qtop_py/plugins/` module, so
there is nothing to register; other packages add backends through the
`qtop.backends` entry-point group (Python 3.8+). Configuration layers override the
declared defaults per key, and matrix rows without a `systems:` list (the default
ones) already apply to it. Its own command-line switches come from the
`add_cli_options(parser)` and `check_cli_options(parser, args)` hooks, as Slurm's
`--all`, `--slurm-summary` and `--slurm-json-squeue` do; the backend reads them with
`getattr` and a default, and `core_api.BackendOptions(**options)` passes them without
the CLI; `qtop --list-backends` prints its declared commands. Then commit sample
traces in `tests/plugins/<mnemonic>_samples/<case>/`, each with a `sample-gate.json`
giving its extra arguments and expected output markers; the sample gate finds them,
runs every registered backend and fails without them. `make dev-expected-states` then
records, in `tests/plugins/expected-states.json`, what `qtop -E` exports from each case:
its job, node and queue counts and the SHA-256 of the export as canonical JSON (sorted
keys, no spaces). The conformance test compares every export with it, and another
implementation of qtop can check itself against the same file. When a change is meant to
alter what a backend reads, rerun it: it names the cases that changed and saves each full
export as `<sha256>.json` in `EXPECTED_STATES_DIR` (default `artifacts/expected-states/`),
the exact bytes the digest covers, so `sha256sum` checks it. Named by content, exports of
every version can share one directory, such as `expected-states/` in the `qtop-artifacts`
repository: `make dev-expected-states EXPECTED_STATES_DIR=../qtop-artifacts/expected-states`.

If its jobs or nodes carry fields beyond the neutral schema (array IDs, slot
counts, job lists on nodes), describe them in one `ExtensionSpec`
(`qtop_py/schedulers/extensions.py`) in the plugin module, as `oar.py` does, or next
to it when plugins share it, as `plugins/slurm_extension.py` does. Set the plugin's
`extensions` to it and take `node_job_fields` from it; `schedulers/metadata.py`
collects the specs of all registered backends. Validation, `-A` masking and the idle
test then cover those fields for every state, including replayed and `--load-sample`
ones. Parser counters the backend leaves in `self.diagnostics` (or returns from
`cluster_diagnostics()`) are stored under the spec's diagnostics key. Type the fields
next to the spec, as `SlurmJob` and `SlurmNode` subclass `Job` and `Node` in
`plugins/slurm_extension.py`; `core_state_types.py` holds only neutral ones.

`tests/test_plugin_conformance.py` runs for every registered backend. It fails
until the steps above are done, and it checks each committed sample through export,
validation, replay and `-A` (no user name may survive anonymization).

A backend in another package runs the same contract from `qtop_py.testing` on its
own traces: `check_backend(MyBatchSystem)` checks its declarations and extension
spec, and `check_sample(MyBatchSystem, trace_dir, workdir)` builds, validates,
replays and anonymizes a state, each raising `AssertionError` with what to fix.

Some node fields are scheduler-neutral, so any backend may fill them and qtop
validates, masks, counts and displays them alike (`schedulers/resources.py`):
`gpu_configured`, `gpu_used` and `gpu_bindings` (GPUs, TPUs and NPUs, shown in the
node matrix and by `accelerator_map`), and `cpu_allocation_source` (`scheduler`,
`estimated` or `none`, with a shared placement note).
