## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Saved traces carry the UTC offsets of their cluster, so their dates read alike on a host in any zone."""

import calendar
import json
import os
import tarfile
import time

import pytest
from support import run_cli, write_tar

from qtop_py.core_api import BackendOptions, SchedulerInputError, collect_state
from qtop_py.plugins import lsf, oar
from qtop_py.schedulers import details

NEW_YORK = "EST5EDT,M3.2.0,M11.1.0"
SAVED = calendar.timegm((2026, 12, 30, 12, 0, 0))
OARSTAT = "Job id Name User Submission Date S Queue\n------ ---- ---- --- - ---\n1 j alice 2026-12-29 08:00:00 W q\n2 j alice 2026-07-01 08:00:00 W q\n"
TRACES = {"oarnodes_s_Y.txt": "---\nn1:\n    1: Alive\n", "oarnodes_Y.txt": "---\n1:\n    state: Alive\n", "oarstat.txt": OARSTAT}
UTC = [calendar.timegm((2026, 12, 29, 13, 0, 0)), calendar.timegm((2026, 7, 1, 12, 0, 0))]  # winter and summer time


@pytest.fixture
def zone(monkeypatch):
    """Move this host to another zone, and back afterwards."""
    if not hasattr(time, "tzset"):
        pytest.skip("the zone of a process cannot be changed here")

    def move(name):
        monkeypatch.setenv("TZ", name)
        time.tzset()

    yield move
    monkeypatch.undo()
    time.tzset()


@pytest.fixture
def traces(tmp_path, zone, monkeypatch):
    """OAR traces saved on a host in New York, with its time reference; the host then moves to Tokyo."""
    zone(NEW_YORK)
    with monkeypatch.context() as clock:
        clock.setattr(details.time, "time", lambda: SAVED)
        reference = details.time_reference(None)
    zone("JST-9")
    directory = tmp_path / "traces"
    directory.mkdir()
    for name, text in dict(TRACES, **{details.TIME_REFERENCE: json.dumps(reference)}).items():
        (directory / name).write_text(text)
    return directory


def submitted(directory, tmp_path):
    state = collect_state(oar.OARBatchSystem, str(tmp_path), BackendOptions(SOURCEDIR=str(directory)))
    return [job["submit_time"] for job in state["jobs"]]


def test_dates_are_read_in_the_zone_of_the_cluster_that_saved_them(traces, tmp_path):
    assert submitted(traces, tmp_path) == UTC
    (traces / details.TIME_REFERENCE).unlink()
    assert submitted(traces, tmp_path) == [calendar.timegm((2026, 12, 28, 23, 0, 0)), calendar.timegm((2026, 6, 30, 23, 0, 0))]  # without it: the zone of this host


def test_the_offsets_change_at_the_second_the_clocks_do(traces):
    offsets = json.loads((traces / details.TIME_REFERENCE).read_text())["utc_offsets"]
    assert offsets[-2:] == [[calendar.timegm((2026, 3, 8, 7, 0, 0)), -4 * 3600], [calendar.timegm((2026, 11, 1, 6, 0, 0)), -5 * 3600]]
    assert len(offsets) == 7
    with details.dates_of(str(traces)):
        for moment in range(SAVED - 365 * 86400, SAVED, 1799 * 60):
            wall = time.gmtime(moment + [offset for since, offset in offsets if since <= moment][-1])
            assert details.utc_seconds(time.strftime("%Y-%m-%d %H:%M:%S", wall), "%Y-%m-%d %H:%M:%S") == moment


def test_an_archive_keeps_and_hands_on_the_reference_of_its_source(traces, tmp_path):
    output = tmp_path / "output"
    for source in (traces, None):
        source = source or next(output.glob("qtop_sample_*.tar"))
        made = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", "-s", str(source), "-L", "-E", "-O", "-o", "savepath=" + str(output))
        assert made.returncode == 0, made.stderr
        newest = max(output.glob("qtop_json_*.json"), key=lambda path: path.stat().st_mtime_ns)
        assert [job["submit_time"] for job in json.loads(newest.read_text())["jobs"]] == UTC
    with tarfile.open(str(next(output.glob("qtop_sample_*.tar")))) as archive:
        assert json.load(archive.extractfile(details.TIME_REFERENCE)) == json.loads((traces / details.TIME_REFERENCE).read_text())


def test_the_private_companion_has_the_reference_and_the_anonymous_archive_has_not(traces, tmp_path):
    output = tmp_path / "output"
    made = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", "-s", str(traces), "-L", "-A", "-e", "--raw-companion", "-O", "-o", "savepath=" + str(output))
    assert made.returncode == 0, made.stderr
    for pattern, expected in (("qtop_raw_*.tar", True), ("qtop_sample_*.tar", False)):
        with tarfile.open(str(next(output.glob(pattern)))) as archive:
            assert (details.TIME_REFERENCE in archive.getnames()) is expected


def test_an_archive_uses_only_the_reference_beside_the_traces_it_picks(traces, tmp_path):
    members = [("a/" + name, text) for name, text in TRACES.items()] + [("b/" + details.TIME_REFERENCE, "broken")]
    write_tar(tmp_path / "input.tar", members)
    made = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", "-s", str(tmp_path / "input.tar"), "-O", "-o", "savepath=" + str(tmp_path / "output"))
    assert made.returncode == 0, made.stderr


@pytest.mark.parametrize(
    "text",
    ("", "[]", "{}", '{"captured": 0, "utc_offsets": [[0, 0]]}', '{"captured": 1, "utc_offsets": []}', '{"captured": 1, "utc_offsets": [[0, true]]}')
    + ('{"captured": 1, "utc_offsets": [[5, 0], [0, 0]]}', '{"captured": 1, "utc_offsets": [[0, 90000]]}', '{"captured": 1, "utc_offsets": [[1e400, 0]]}'),
)
def test_a_malformed_reference_is_refused_in_one_line(traces, tmp_path, text):
    (traces / details.TIME_REFERENCE).write_text(text)
    with pytest.raises(SchedulerInputError, match="qtop-time-reference.json is malformed"):
        submitted(traces, tmp_path)
    if not text:
        failed = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", "-s", str(traces), "-L", "-O", "-o", "savepath=" + str(tmp_path / "output"))
        assert failed.returncode == 1 and "qtop-time-reference.json is malformed" in failed.stderr and "Traceback" not in failed.stderr


def test_lsf_works_out_the_year_from_when_the_traces_were_saved(traces, monkeypatch):
    monkeypatch.setattr(details.time, "time", lambda: SAVED + 500 * 86400)
    with details.dates_of(str(traces)):
        assert lsf.submit_seconds("Dec 29 08:00") == UTC[0]
    assert time.gmtime(lsf.submit_seconds("Dec 29 08:00")).tm_year == 2027


def test_every_part_of_a_trace_set_is_read_in_one_zone_and_the_next_run_is_not_affected(traces):
    def interrupted_read():
        with details.dates_of(str(traces)):
            raise RuntimeError

    with pytest.raises(RuntimeError):
        interrupted_read()
    assert details.utc_seconds("2026-12-29 08:00:00", "%Y-%m-%d %H:%M:%S") == calendar.timegm((2026, 12, 28, 23, 0, 0))


@pytest.mark.skipif(os.name == "nt", reason="needs shell scripts as commands")
def test_a_live_capture_reads_alike_on_a_host_in_another_zone(tmp_path):
    commands = tmp_path / "bin"
    commands.mkdir()
    for name, body in (("oarnodes", '[ "$1" = -s ] && cat "$0.s" || cat "$0.all"\n'), ("oarstat", 'cat "$0.all"\n')):
        (commands / name).write_text("#!/bin/sh\n" + body)
        (commands / name).chmod(0o755)
    for name, trace in (("oarnodes.s", "oarnodes_s_Y.txt"), ("oarnodes.all", "oarnodes_Y.txt"), ("oarstat.all", "oarstat.txt")):
        (commands / name).write_text(TRACES[trace])
    found = []
    for zone_name, source in ((NEW_YORK, ()), ("JST-9", ("-s",))):
        output = tmp_path / ("replay" if source else "live")
        arguments = source and (source[0], str(next((tmp_path / "live").glob("qtop_sample_*.tar"))))
        environment = {"TZ": zone_name, "PATH": str(commands) + os.pathsep + os.environ["PATH"]}
        made = run_cli(tmp_path, "qtop_py.qtop", "-b", "oar", *arguments, "-L", "-E", "-O", "-o", "savepath=" + str(output), extra_env=environment)
        assert made.returncode == 0, made.stderr
        found.append([job["submit_time"] for job in json.loads(next(output.glob("qtop_json_*.json")).read_text())["jobs"]])
    assert found == [UTC, UTC]
