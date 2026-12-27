## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""tools/soak.py replay (make dev-replay-soak): watch-and-replay cycles, and the one anonymized sample a failure leaves."""

import subprocess
import sys

import pytest

from qtop_py import core_sample
from tools import soak

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="needs a PTY")


def _main(monkeypatch, tmp_path, *flags):
    monkeypatch.setattr(sys, "argv", ["soak", "replay", "--samples", str(tmp_path / "soak")] + list(flags))
    return soak.main()


def test_a_healthy_soak_replays_what_it_watched_and_captures_nothing(monkeypatch, tmp_path, capsys):
    assert _main(monkeypatch, tmp_path, "--duration", "2") == 0
    assert "states replayed" in capsys.readouterr().out
    assert not (tmp_path / "soak").exists()


def test_a_failing_soak_runs_qtop_once_for_an_anonymized_sample(monkeypatch, tmp_path, capsys):
    runs, run = [], subprocess.run

    def fail(*_args):
        raise AssertionError("watch exited before shutdown")

    monkeypatch.setattr(soak, "probe", fail)
    monkeypatch.setattr(soak.subprocess, "run", lambda command, **kwargs: runs.append(command) or run(command, **kwargs))
    assert _main(monkeypatch, tmp_path, "--backend", "slurm", "--source", "tests/plugins/slurm_samples/basic") == 1
    assert len(runs) == 1 and {"-L", "-A"} <= set(runs[0])
    (sample,) = (tmp_path / "soak").iterdir()
    assert core_sample.load_snapshot(str(sample))["scheduler"] == "slurm"
    assert "watch exited before shutdown" in capsys.readouterr().err


def test_a_failed_capture_is_reported_and_not_retried(monkeypatch, tmp_path, capsys):
    def fail(*_args, **_kwargs):
        raise OSError("broken")

    monkeypatch.setattr(soak, "probe", fail)
    monkeypatch.setattr(soak.subprocess, "run", fail)
    assert _main(monkeypatch, tmp_path) == 1
    assert "The sample capture failed too: broken" in capsys.readouterr().err


def test_a_real_scheduler_needs_explicit_consent(monkeypatch, tmp_path):
    with pytest.raises(SystemExit) as stopped:
        _main(monkeypatch, tmp_path, "--backend", "slurm")
    assert stopped.value.code == 2


@pytest.mark.parametrize("flags", (["--duration", "1"], ["--backend", "slurm"]))
def test_watch_refuses_a_wrong_duration_and_an_unasked_scheduler(flags, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["soak", "watch"] + flags)
    monkeypatch.setattr(soak, "probe", None)
    with pytest.raises(SystemExit) as stopped:
        soak.main()
    assert stopped.value.code == 2
