## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Recording whole cluster states in watch mode, and stepping through them with -R."""

import datetime
import gzip
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from qtop_py import fileutils, qtop, runtime
from qtop_py.core_errors import OperationalError
from qtop_py.mvu import TerminalInfo
from qtop_py.replay import Replay, record_state
from qtop_py.snapshot import Snapshot

START = "20261118T182300"


def _state(users=("alice",)):
    return {"jobs": [{"id": str(n), "user": user, "state": "Q", "queue": "batch"} for n, user in enumerate(users)], "nodes": [], "queues": []}


def _record(savepath, state, stamp="20261118T182310", resources=None):
    resources = resources or SimpleNamespace(observation=None, recorded=None)
    record_state(resources, Snapshot.from_cluster_state(state), "demo", str(savepath), stamp)
    return resources


def _replay(savepath):
    return Replay(runtime.pick_frames_to_replay(str(savepath), SimpleNamespace(REPLAY=[START, "1m"]), {})[0])


BACKENDS = {"demo": SimpleNamespace()}


def test_the_whole_recorded_state_comes_back(tmp_path):
    state = _state(("alice", "bob"))
    _record(tmp_path, state)
    (recorded,) = tmp_path.iterdir()
    assert recorded.stat().st_mode & 0o777 == 0o600  # it names users
    snapshot, backend = _replay(tmp_path).load(BACKENDS, anonymize=False)
    assert snapshot.to_cluster_state() == state and backend is BACKENDS["demo"]


def test_a_poll_is_recorded_once_however_often_it_is_redrawn(tmp_path):
    resources = SimpleNamespace(observation=object(), recorded=None)
    for _ in range(3):
        _record(tmp_path, _state(), resources=resources)
    assert len(list(tmp_path.iterdir())) == 1
    resources.observation = object()  # the next poll
    _record(tmp_path, _state(), resources=resources)
    assert len(list(tmp_path.iterdir())) == 2


def test_replay_masks_identifiers_under_anonymize(tmp_path):
    _record(tmp_path, _state(("alice",)))
    snapshot, _ = _replay(tmp_path).load(BACKENDS, anonymize=True)
    assert "alice" not in json.dumps(snapshot.to_cluster_state())


@pytest.mark.parametrize(
    "content",
    (b"not gzip", gzip.compress(b"{"), gzip.compress(b'{"scheduler": "gone", "state": {}}'), gzip.compress(b"[]"), gzip.compress(b"{}" * 50)[:20]),
    ids=("not-gzip", "bad-json", "unknown-scheduler", "not-an-object", "truncated"),  # gzip output holds the time, so xdist workers would disagree
)
def test_an_unreadable_state_is_one_line_error(tmp_path, content):
    (tmp_path / "qtop_state_20261118T182310_pid7_x.json.gz").write_bytes(content)
    with pytest.raises(OperationalError, match="Cannot replay .*qtop_state_"):
        _replay(tmp_path).load(BACKENDS, anonymize=False)


def test_keys_pause_and_step(tmp_path):
    replay = Replay(["a", "b", "c"])
    assert replay.key("\n") and replay.position == 1
    assert replay.key("j") and replay.position == 1  # any other key holds the frame
    assert replay.key("c") and replay.key("\n") and replay.position == 1
    assert "2/3 (paused)" in replay.notice()
    assert replay.key(",") and replay.key(",") and replay.position == 0
    assert all(replay.key(".") for _ in range(5)) and replay.position == 2
    assert replay.key("c") and not replay.key("\n")  # past the last state: over


def test_the_header_shows_the_recorded_time():
    terminal = Replay(["/x/qtop_state_20261118T182310_pid7_x.json.gz"]).at_recorded_time(TerminalInfo("now", True, True))
    assert terminal == TerminalInfo("2026-11-18 18:23:10", True, True)


def test_old_recorded_states_are_deleted(tmp_path):
    _record(tmp_path, _state())
    (recorded,) = tmp_path.iterdir()
    os.utime(str(recorded), (0, 0))
    fileutils.deprecate_old_output_files({"savepath": str(tmp_path), "auto_delete_old_output_files_after": "24h"})
    assert not list(tmp_path.iterdir())


def test_a_shown_page_is_not_kept(tmp_path, monkeypatch):
    page = tmp_path / "page.out"
    page.write_text("text")
    monkeypatch.setattr(qtop.subprocess, "call", lambda *args, **kwargs: Path(page).read_text())
    display = SimpleNamespace(show_part_view=lambda *args, **kwargs: str(page))
    qtop._show_page(display, None, "t", "frame", SimpleNamespace(v_start=0, v_term_size=9), None)
    assert not page.exists()


@pytest.mark.parametrize("when", (["0044", "5x"], ["1823", "99999999999h"], ["9999"], ["xyz"], ["9m9m"]))
def test_a_wrong_replay_time_is_explained_without_a_traceback(when, runtime, capsys):
    assert runtime("-R", *when)[0] == 1
    assert "qtop: Invalid -R %s" % " ".join(when) in capsys.readouterr().err


@pytest.mark.parametrize("when, minutes", ((["10m"], {1, 9}), (["10m", "5m"], {9}), ([""], {1})))
def test_a_time_ago_replays_up_to_now_or_for_the_given_duration(tmp_path, when, minutes):
    now = datetime.datetime.now()
    stamps = {ago: (now - datetime.timedelta(minutes=ago)).strftime(runtime.TIME_FORMAT) for ago in (1, 9, 11)}
    for stamp in stamps.values():
        _record(tmp_path, _state(), stamp)
    paths = runtime.pick_frames_to_replay(str(tmp_path), SimpleNamespace(REPLAY=list(when)), {"replay_last": "2m"})[0]
    assert {ago for ago, stamp in stamps.items() if any(stamp in path for path in paths)} == minutes
