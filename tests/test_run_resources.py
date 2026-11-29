## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Run resource ownership, including failure and repeated refresh paths."""

import os
import sys
import tarfile
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from qtop_py import runtime


@pytest.mark.parametrize("failure", [None, ValueError, KeyboardInterrupt, SystemExit, GeneratorExit])
def test_frame_closes_only_owned_output_and_restores_cwd(tmp_path, failure):
    original, stderr = sys.stdout, sys.stderr
    directory = os.getcwd()
    streams = []
    paths = []
    web = Mock()

    def run():
        with runtime.RunResources() as resources:
            resources.web = web
            os.chdir(str(tmp_path))
            with resources.frame(str(tmp_path), "test") as path:
                paths.append(path)
                streams.append(sys.stdout)
                print("frame content")
                if failure:
                    raise failure("interrupted frame")

    if failure:
        with pytest.raises(failure, match="interrupted frame"):
            run()
    else:
        run()
    assert sys.stdout is original and not original.closed
    assert sys.stderr is stderr and not stderr.closed
    assert streams[0].closed
    assert os.getcwd() == directory
    assert Path(paths[0]).read_text() == "frame content\n"
    web.stop.assert_called_once_with()


def test_capture_is_complete_and_closed_before_next_refresh_overwrites_traces(tmp_path, capsys):
    trace = tmp_path / "trace.txt"
    log = tmp_path / "qtop.log"
    log.write_text("diagnostic log")
    archives = []
    with runtime.RunResources() as resources:
        resources.options = SimpleNamespace(SAMPLE=1, ANONYMIZE=False, raw_companion=False)
        resources.logfile = str(log)
        for number in (1, 2):
            trace.write_text("trace %s" % number)
            with resources.frame(str(tmp_path), str(number)):
                resources.start_capture(str(tmp_path), "capture-%s.tar" % number, {"trace": str(trace)}, {}, str(tmp_path))
                archives.append(resources.archive)
                print("frame %s" % number)
            assert archives[-1].closed
            assert resources.archive is None
    for number in (1, 2):
        with tarfile.open(str(tmp_path / ("capture-%s.tar" % number))) as archive:
            assert archive.extractfile("trace.txt").read() == ("trace %s" % number).encode()
            frame = next(name for name in archive.getnames() if name.startswith("qtop_fullview_"))
            assert archive.extractfile(frame).read() == ("frame %s\n" % number).encode()
            assert archive.extractfile("qtop.log").read() == b"diagnostic log"
    assert capsys.readouterr().err.splitlines() == ["Sample files saved in " + str(tmp_path / ("capture-%s.tar" % number)) for number in (1, 2)]


@pytest.mark.parametrize("cleanup_error", [RuntimeError, KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("primary_failure", [False, True])
@pytest.mark.parametrize("failed_cleanup", ["web", "archive"])
def test_cleanup_failures_do_not_skip_other_resources_or_hide_primary_error(tmp_path, caplog, primary_failure, failed_cleanup, cleanup_error):
    original = sys.stdout
    resources = runtime.RunResources()
    workspace = tempfile.TemporaryDirectory(dir=str(tmp_path))
    resources.options = SimpleNamespace(ANONYMIZE=True, source_workspace=workspace)
    web, archive = Mock(), Mock()
    resources.web, resources.archive = web, archive
    target = web.stop if failed_cleanup == "web" else archive.close
    target.side_effect = cleanup_error("cleanup failure")
    operation = Mock(side_effect=ValueError("primary failure") if primary_failure else None)
    expected = ValueError if primary_failure else cleanup_error
    with pytest.raises(expected, match="primary failure" if primary_failure else "cleanup failure"):
        with resources:
            os.chdir(workspace.name)
            operation()
    assert ("Cleanup failed" in caplog.text) == primary_failure
    assert sys.stdout is original and not original.closed
    assert os.getcwd() == resources.initial_cwd
    assert not os.path.exists(workspace.name)
    web.stop.assert_called_once_with()
    archive.close.assert_called_once_with()
    resources.__exit__(None, None, None)
    web.stop.assert_called_once_with()
    archive.close.assert_called_once_with()


def test_owner_discards_only_completed_intermediate_frames(tmp_path):
    with runtime.RunResources() as resources:
        with resources.frame(str(tmp_path), "intermediate") as intermediate:
            print("intermediate")
        resources.discard_frame()
        assert not os.path.exists(intermediate)
        resources.discard_frame()
        with resources.frame(str(tmp_path), "final") as final:
            print("final")
    assert Path(final).read_text() == "final\n"


@pytest.mark.parametrize("failure", [OSError, KeyboardInterrupt, SystemExit])
def test_frame_allocation_closes_descriptor_when_opening_stream_fails(tmp_path, monkeypatch, failure):
    handle, path = tempfile.mkstemp(dir=str(tmp_path))
    monkeypatch.setattr(runtime.fileutils, "get_new_temp_file", lambda *args, **kwargs: (handle, path))

    def fail(*args, **kwargs):
        raise failure("cannot open frame stream")

    monkeypatch.setattr(runtime.os, "fdopen", fail)
    with pytest.raises(failure, match="cannot open frame stream"):
        with runtime.RunResources() as resources:
            with resources.frame(str(tmp_path), "failed"):
                pytest.fail("Frame must not start")
    with pytest.raises(OSError):
        os.fstat(handle)


def test_successful_frame_propagates_cleanup_failure_inside_a_handled_exception(tmp_path):
    archive = Mock()
    archive.close.side_effect = RuntimeError("capture close failed")
    with pytest.raises(RuntimeError, match="capture close failed"):
        try:
            raise ValueError("already handled")
        except ValueError:
            with runtime.RunResources() as resources:
                resources.options = SimpleNamespace(ANONYMIZE=True)
                with resources.frame(str(tmp_path), "handled"):
                    resources.archive = archive
                    print("completed frame")
    archive.close.assert_called_once_with()


def _frames(savepath, names):
    for name in names:
        (savepath / name).write_text(name)


def test_replay_plays_frames_in_time_order_whatever_the_directory_order(tmp_path):
    _frames(tmp_path, ["qtop_partview_20261118T182330_pid7_c.out", "qtop_partview_20261118T182310_pid7_a.out", "qtop_partview_20261118T182320_pid7_b.out"])
    frames, _ = runtime.pick_frames_to_replay(str(tmp_path), SimpleNamespace(REPLAY=["20261118T182300", "1m"]), {})
    assert [Path(path).name[23:] for path in frames] == ["182310_pid7_a.out", "182320_pid7_b.out", "182330_pid7_c.out"]


def test_replay_shows_one_qtop_instance_when_several_recorded(tmp_path, caplog):
    ## the instance with most frames wins; frames from before 0.9.20261128 (no pid) count as one instance
    _frames(
        tmp_path,
        [
            "qtop_partview_20261118T182310_pid7_a.out",
            "qtop_partview_20261118T182312_pid9_a.out",
            "qtop_partview_20261118T182320_pid7_b.out",
            "qtop_partview_20261118T182325_x1.out",
        ],
    )
    frames, _ = runtime.pick_frames_to_replay(str(tmp_path), SimpleNamespace(REPLAY=["20261118T182300", "1m"]), {})
    assert [Path(path).name for path in frames] == ["qtop_partview_20261118T182310_pid7_a.out", "qtop_partview_20261118T182320_pid7_b.out"]
    assert "3 qtop instances recorded in this window; replaying the 2 frames of process 7" in caplog.text
