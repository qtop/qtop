## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""The polling policy: a minimum interval between live scheduler queries, which a site may enforce."""

import os
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py import configuration, utils
from qtop_py import core_process as process_io
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.core_errors import OperationalError
from qtop_py.runtime import RunResources
from qtop_py.schedulers import collector, registry
from qtop_py.schedulers.collection import POLL_STAMP, CollectionPoller, PollGate

ROOT = Path(__file__).resolve().parents[1]
SLURM = ROOT / "tests/plugins/slurm_samples/cpu_allocations"
REAL_EXECUTE = process_io.execute_shell_batch_commands


def args_for(*argv):
    saved = sys.argv
    sys.argv = ["qtop", *argv]
    try:
        return utils.parse_qtop_cmdline_args()
    finally:
        sys.argv = saved


@pytest.mark.parametrize(
    ("config", "floor", "argv", "expected"),
    (
        ({}, 0, (), 0),
        ({"poll_min_interval": 30}, 0, (), 30),
        ({"poll_min_interval": 30}, 0, ("--min-poll-interval", "5"), 5),  # the CLI wins when nothing is enforced
        ({"poll_min_interval": 30}, 60, ("--min-poll-interval", "5"), 60),  # an enforced floor wins
        ({"poll_min_interval": 120}, 60, (), 120),  # above the floor is fine
    ),
)
def test_the_effective_interval_is_the_request_raised_to_any_enforced_floor(config, floor, argv, expected):
    args = args_for(*argv)
    args._site_poll_floor = floor
    assert configuration.poll_interval(config, args) == expected


@pytest.mark.parametrize("value", ("-1", "nan", "inf", "soon"))
def test_a_bad_interval_is_a_usage_error(value, capsys):
    with pytest.raises(SystemExit):
        args_for("--min-poll-interval", value)
    assert "--min-poll-interval" in capsys.readouterr().err


@pytest.mark.parametrize(("key", "value"), (("poll_min_interval", -5), ("poll_min_interval", "never"), ("poll_min_interval_enforced", "maybe")))
def test_bad_policy_settings_are_rejected_by_name(key, value):
    config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    config[key] = value
    with pytest.raises(ValueError, match=key):
        configuration.validate_config(config)


def load(tmp_path, system="", user="", argv=()):
    system_dir, user_dir = tmp_path / "etc", tmp_path / "home"
    for directory, name, text in ((system_dir, "qtop.conf", system), (user_dir, "qtopconf.yaml", user)):
        directory.mkdir(parents=True)
        if text:
            (directory / name).write_text(text + "savepath: %s\n" % (tmp_path / "save"))
    args = args_for(*argv)
    config, _, _ = configuration.load_yaml_config(args, str(ROOT), str(tmp_path), str(system_dir), str(user_dir))
    return configuration.poll_interval(config, args)


def test_only_the_system_layer_can_enforce_and_nothing_later_lowers_it(tmp_path):
    site = "poll_min_interval: 60\npoll_min_interval_enforced: True\n"
    lower = "poll_min_interval: 10\npoll_min_interval_enforced: False\n"
    assert load(tmp_path / "a", system=site, user=lower, argv=("--min-poll-interval", "1", "-o", "poll_min_interval=2")) == 60
    assert load(tmp_path / "b", system="poll_min_interval: 60\n", user=lower) == 10  # a site default, not enforced
    assert load(tmp_path / "c", user="poll_min_interval: 0\npoll_min_interval_enforced: True\n") == 0  # a user cannot enforce
    # nor reach the floor itself, from a layer or with -o
    assert load(tmp_path / "d", system=site, user="_site_poll_floor: 0\n", argv=("-o", "_site_poll_floor=0")) == 60


def test_the_example_site_file_makes_30_seconds_the_default(tmp_path):
    site = (ROOT / "contrib/etc/qtop.conf").read_text()
    assert len(site.splitlines()) == 1
    assert load(tmp_path, system=site) == 30
    assert load(tmp_path / "b", system=site, user="poll_min_interval: 0\n") == 0  # a default, not a floor


def test_the_gate_spaces_queries_and_remembers_the_last_one_across_runs(tmp_path):
    now, waits = [1000.0], []
    stamp = tmp_path / POLL_STAMP

    class Cancel:
        def wait(self, seconds):
            waits.append(seconds)
            now[0] += seconds
            return False

    gate = PollGate(60, str(stamp), clock=lambda: now[0], notify=waits.append)
    gate.wait(Cancel())
    assert waits == [] and float(stamp.read_text()) == 1000.0
    now[0] = 1015.0
    gate.wait(Cancel())
    assert waits == [45.0, 45.0]  # notified, then waited the rest of the interval
    restarted = PollGate(60, str(stamp), clock=lambda: now[0])  # a new qtop reads the stamp
    assert restarted.delay() == 60.0
    now[0] = 500.0  # the clock stepped back: wait at most one interval, never forever
    assert restarted.delay() == 60.0
    PollGate(0, str(stamp), clock=lambda: pytest.fail("no floor, no clock")).wait(Cancel())


def test_a_cancelled_wait_raises_and_does_not_stamp(tmp_path):
    gate = PollGate(60, str(tmp_path / POLL_STAMP))
    gate.last = time.time()
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(OperationalError, match="cancelled"):
        gate.wait(cancel)
    assert not (tmp_path / POLL_STAMP).exists()


def test_redraws_and_retries_through_the_poller_wait_for_the_gate():
    now, queries = [0.0], []

    class Clock:
        def __call__(self):
            return now[0]

    gate = PollGate(60, None, clock=Clock())

    def collect(directory, cancel):
        gate.wait(SimpleNamespace(wait=lambda seconds: pytest.fail("the poller's cadence already respects the gate")))
        queries.append(now[0])
        if len(queries) == 2:
            raise OperationalError("scheduler busy")
        return {}, None, None, {}

    poller = CollectionPoller(collect, 60, clock=Clock())
    for second in range(0, 200, 2):  # a -w 2 redraw every two seconds, and key presses in between
        now[0] = float(second)
        poller.refresh()
        poller.read()
    assert queries == [0.0, 60.0, 120.0, 180.0]  # the failure at 60 s is retried only at 120 s
    poller.close()


@pytest.fixture
def frame(tmp_path, monkeypatch):
    calls, real = [], process_io.execute_shell_batch_commands

    def execute(commands, filenames, key, savepath, **kwargs):
        if key not in ("squeue_file", "sinfo_file"):  # optional extras and the demo run as they would
            return real(commands, filenames, key, savepath, **kwargs)
        calls.append(key)
        Path(filenames[key]).write_text((SLURM / (key[:-5] + ".txt")).read_text())
        return filenames[key]

    monkeypatch.setattr(process_io, "execute_shell_batch_commands", execute)
    config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    config["savepath"] = str(tmp_path)
    resources = RunResources()
    monkeypatch.setattr(resources, "start_capture", lambda *args: None)

    def run(*argv):
        args = args_for(*argv)
        args.workdir = str(tmp_path)
        collected = collector._collect_frame(
            resources, args, config, {}, registry.discover_qtop_batch_systems(), str(tmp_path), SimpleNamespace(qtoppath=str(ROOT)), "sample%(datetime)s.tar"
        )
        return collected, args

    yield run, calls, resources
    resources.stop_collection()


def test_without_a_policy_every_frame_queries_as_before(frame):
    run, calls, resources = frame
    for _ in range(3):
        _, args = run("-b", "slurm", "-w", "1")
    assert len(calls) == 6 and resources.poller is None and args._poll_interval == 0


def test_with_a_policy_frames_and_keys_reuse_one_query(frame, tmp_path):
    run, calls, resources = frame
    for _ in range(5):  # the first frame, then redraws and key presses
        (snapshot, *_), args = run("-b", "slurm", "-w", "1", "--min-poll-interval", "60")
    assert sorted(calls) == ["sinfo_file", "squeue_file"]
    assert resources.poller is not None and args._poll_interval == 60
    assert (tmp_path / POLL_STAMP).exists()
    assert snapshot.to_cluster_state()["jobs"]


def test_a_new_run_right_after_another_waits_and_says_why(frame, tmp_path, capsys):
    run, calls, _resources = frame
    (tmp_path / POLL_STAMP).write_text("%.3f" % (time.time() - 59.8))
    started = time.time()
    run("-b", "slurm", "--min-poll-interval", "60")
    assert time.time() - started >= 0.1 and calls
    assert "polling policy: next scheduler query in" in capsys.readouterr().err


@pytest.mark.skipif(os.name != "posix", reason="fake scheduler commands are POSIX shell scripts")
@pytest.mark.parametrize(("policy", "launches"), (((), 3), (("--min-poll-interval", "60"), 1)))
def test_the_policy_limits_real_scheduler_processes(frame, tmp_path, monkeypatch, policy, launches):
    run, _calls, _resources = frame
    monkeypatch.setattr(process_io, "execute_shell_batch_commands", REAL_EXECUTE)  # real processes, from PATH
    log, bin_dir = tmp_path / "launches", tmp_path / "bin"
    bin_dir.mkdir()
    for name in ("squeue", "sinfo"):
        (bin_dir / name).write_text("#!/bin/sh\necho %s >> '%s'\ncat '%s'\n" % (name, log, SLURM / (name + ".txt")))
        (bin_dir / name).chmod(0o755)
    monkeypatch.setenv("PATH", str(bin_dir) + os.pathsep + os.environ.get("PATH", ""))
    for _ in range(3):  # three -w frames in a row
        (snapshot, *_), _args = run("-b", "slurm", "-w", "1", *policy)
    assert sorted(log.read_text().split()) == ["sinfo"] * launches + ["squeue"] * launches
    assert snapshot.to_cluster_state()["jobs"]


def test_offline_and_simulated_inputs_ignore_the_policy(frame, tmp_path):
    run, calls, resources = frame
    for name in ("squeue.txt", "sinfo.txt"):  # -s reads the traces where the frame works
        (tmp_path / name).write_text((SLURM / name).read_text())
    for argv in (("-b", "demo"), ("-b", "slurm", "-s", str(tmp_path))):
        _, args = run(*argv, "--min-poll-interval", "60")
        assert args._poll_interval == 0 and resources.poll_gate is None and not calls


@pytest.mark.parametrize(
    ("overrides", "poll", "watch", "expected"),
    (
        ({}, 0, 1, ""),
        ({}, 60, 1, "poll: every 60s"),  # nothing to clear, so no "(Esc clears)"
        ({"filtering": [{"include_node_states": ["d"]}]}, 60, 1, "filter: state:d  poll: every 60s  (Esc clears)"),
    ),
)
def test_the_status_line_names_the_poll_interval(overrides, poll, watch, expected):
    from qtop_py.ui.mvu_view import TextDisplay

    model = SimpleNamespace(display_overrides=overrides, MVU_colorize=lambda text, _colour: text)
    view = SimpleNamespace(MVU_model=model, config={}, args=SimpleNamespace(WATCH=watch, _poll_interval=poll))
    assert TextDisplay.view_state_line(view) == expected
