## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import contextlib
import os
import subprocess

import pytest


@pytest.mark.skipif(os.name != "posix", reason="PTY watch tests require POSIX; use WSL on Windows")
@pytest.mark.parametrize("shutdown", ("q", "SIGINT", "SIGTERM"))
def test_real_watch_keys_resize_capture_and_restore_terminal(tmp_path, shutdown):
    from tools.soak import probe

    report = probe(tmp_path, 2.2, shutdown=shutdown)
    assert report["frames"] >= 2
    assert report["terminal_restored"]
    assert report["snapshots"] and report["captures"] and report["cluster_nodes"]


def test_terminal_harness_rejects_native_windows_before_opening_pty(tmp_path, monkeypatch):
    from tools import soak

    monkeypatch.setattr(soak.os, "name", "nt")
    with pytest.raises(RuntimeError, match="Windows use WSL"):
        soak.probe(tmp_path, 2)


@pytest.mark.skipif(os.name != "posix", reason="PTY watch tests require POSIX; use WSL on Windows")
def test_probe_waits_for_keyboard_acknowledgement_before_sending_resize(tmp_path, monkeypatch):
    import signal

    from tools import soak

    observed = bytearray()
    read = soak.os.read
    kill = soak.os.kill
    resized = []

    def record_read(*args):
        chunk = read(*args)
        observed.extend(chunk)
        return chunk

    def check_resize(pid, signum):
        if signum == signal.SIGWINCH:
            assert b"Toggling full-name" in observed
            resized.append(pid)
        kill(pid, signum)

    write = soak.os.write

    def burst(fd, data):
        return write(fd, b"FF" if data == b"F" else data)

    monkeypatch.setattr(soak.os, "write", burst)
    monkeypatch.setattr(soak.os, "read", record_read)
    monkeypatch.setattr(soak.os, "kill", check_resize)
    soak.probe(tmp_path, 2)
    assert len(resized) == 1
    assert observed.count(b"Toggling full-name") >= 2


@pytest.mark.skipif(os.name != "posix", reason="PTY watch tests require POSIX; use WSL on Windows")
@pytest.mark.parametrize("failure", [FileNotFoundError("git"), subprocess.CalledProcessError(128, ["git", "rev-parse", "HEAD"])], ids=["missing-git", "unreadable-checkout"])
def test_probe_survives_unavailable_git_revision(tmp_path, monkeypatch, failure):
    from tools import soak

    def unavailable(*args, **kwargs):
        raise failure

    monkeypatch.setattr(soak.subprocess, "check_output", unavailable)
    report = soak.probe(tmp_path, 2)
    assert report["revision"] is None
    assert report["terminal_restored"]


@pytest.mark.skipif(os.name != "posix", reason="PTY watch tests require POSIX; use WSL on Windows")
@pytest.mark.parametrize("stage", ("home", "process"), ids=["mkdir-failure", "spawn-failure"])
def test_probe_closes_pty_when_setup_fails(tmp_path, monkeypatch, stage):
    import pty

    from tools import soak

    descriptors = []
    openpty = pty.openpty

    def record_openpty():
        pair = openpty()
        descriptors.extend(pair)
        return pair

    def fail_spawn(*args, **kwargs):
        raise OSError("spawn failed")

    monkeypatch.setattr(pty, "openpty", record_openpty)
    if stage == "home":
        (tmp_path / "home").mkdir()
    else:
        monkeypatch.setattr(soak.subprocess, "Popen", fail_spawn)
    try:
        with pytest.raises(FileExistsError if stage == "home" else OSError):
            soak.probe(tmp_path, 2)
        assert len(descriptors) == 2
        for descriptor in descriptors:
            with pytest.raises(OSError):
                os.fstat(descriptor)
    finally:
        for descriptor in descriptors:
            with contextlib.suppress(OSError):
                os.close(descriptor)
