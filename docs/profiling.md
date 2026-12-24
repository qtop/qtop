# Profiling qtop

Where the time goes when qtop draws a large cluster, measured with
[line_profiler](https://github.com/pyutils/line_profiler) 5.1.0 on 2026-12-23 (0.9.20261215,
Python 3.12.6, macOS). Compare the ranking, not the seconds: they depend on the machine.

## Reproduce

The generator writes a synthetic Slurm trace: 56 racks, 1008 nodes, 145152 cores. It takes about 10 seconds.

```sh
python3 tools/gen_rack_trace.py --racks 56 --load 1.2 --warmup 12 --hours 3 --interval 10800 --out build/profile
python3 -m venv build/profile-venv
build/profile-venv/bin/pip install line_profiler==5.1.0
build/profile-venv/bin/kernprof -l -o build/qtop.lprof \
  -p qtop_py.mvu_query -p qtop_py.mvu -p qtop_py.ui.mvu_view -p qtop_py.core_safety \
  -m qtop_py.qtop -b slurm -s build/profile/snapshots/20261123T030000 -c ON > build/profile.out
build/profile-venv/bin/python -m line_profiler -rmt build/qtop.lprof
```

line_profiler is not a CI tool or a dependency; install it only to profile.

## Results

Without a profiler, one coloured frame, start-up included, takes 0.55 to 0.63 seconds. The same kind of
trace tiled to 2016 nodes and 290304 cores takes 1.8 to 1.9 seconds, so time grows roughly with the
number of cores.

Line profiling slows every line it counts, so the times below are longer than in a normal run. A
function's time includes the functions it calls; `raw_and_visible` calls itself, so its total (1.56 s)
counts nested levels more than once and is left out.

| Function | Time | Where it goes |
|---|---:|---|
| `color_cores_and_return_unused` (`mvu_query.py`) | 0.52 s | 44% looks up the job of each busy core, 134421 times |
| `join_prints` (`ui/mvu_view.py`) | 0.25 s | 82% is the call that compresses the coloured line, below |
| `MVU_compress_colored_line` (`mvu.py`) | 0.20 s | half splits the line into colour runs with a regex, half joins the runs again |
| `raw_and_visible` (`core_safety.py`) | - | copies the whole cluster state and escapes each string for display |

`cProfile`, which costs less per line, ranks `color_cores_and_return_unused` first and
`raw_and_visible` second among qtop's own functions.

## What was made faster

The results above led to two changes, made after them. On this trace a frame takes 20% less time
(median of 25 alternating runs: 0.33 to 0.27 seconds with a native Python 3.13), with the same output:

- A job's coloured cell is kept for the whole frame, so each further core of the job is one lookup (about
  5%). Jobs of one user and queue share the cell: one each would make 100,000 small jobs 6% slower.
- `join_prints` groups neighbouring cells of one colour before it writes the colour codes, so
  `MVU_compress_colored_line` has little left to remove (about 15%).

A cluster of 100,000 two-core jobs on 10,000 nodes takes 5% less time than before both changes.
With `-T`, which does not use `join_prints`, the gain is about 3%. A line whose neighbouring cells all
differ in colour takes about 19% longer to join than before (0.02 ms more for 180 cells).

## PyPy and PYTHONOPTIMIZE

CPython is the interpreter to use. Measured on 2026-12-24 with qtop 0.9.20261216, PyPy 8.0.0 (Python 3.11.16)
and CPython 3.11.17, on macOS with Slurm data:

- One frame takes PyPy 3.5 times as long with 1,000 jobs and 1.4 times with 40,000: loading the modules and
  compiling the busy code cost more than they save. With 100,000 jobs PyPy is 1.5 times faster.
- In watch mode on about 1,000 nodes, PyPy catches up after about 20 frames and is 14% ahead after 60.
- `PYTHONOPTIMIZE=1` or `2` makes no measurable difference on either: qtop has no `assert` to strip.
