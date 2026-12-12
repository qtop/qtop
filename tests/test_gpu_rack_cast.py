## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import datetime
import importlib.util
import json
import os
import re
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "qtop_py" / "contrib" / "gpu_rack_cast.py"
SPEC = importlib.util.spec_from_file_location("gpu_rack_cast", str(SCRIPT))
cast_script = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cast_script)


def read_cast(path):
    lines = path.read_text(encoding="utf-8").splitlines()
    return json.loads(lines[0]), [json.loads(line) for line in lines[1:]]


@pytest.fixture(scope="module")
def recorded(tmp_path_factory):
    """A 3-hour run of the default scheme: frames at 00:00-03:00; its first events come after 01:00."""
    root = tmp_path_factory.mktemp("cast")
    home = os.environ.get("HOME")
    os.environ["HOME"] = str(root)  # qtop's log stays out of the real home
    try:
        assert cast_script.main(["--partitions", "simple", "--hours", "3", "--interval", "3600", "--trace", str(root / "trace"), "--out", str(root / "demo.cast")]) == 0
    finally:
        if home is None:
            del os.environ["HOME"]
        else:
            os.environ["HOME"] = home
    return read_cast(root / "demo.cast")


def test_cast_has_one_qtop_frame_per_snapshot_with_events_and_simulated_time(recorded):
    header, events = recorded
    assert (header["version"], header["width"], header["height"]) == (2, cast_script.CAST_WIDTH, cast_script.CAST_HEIGHT)
    assert all(event[1] == "o" for event in events) and [event[0] for event in events] == sorted(event[0] for event in events)
    frames = [re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", event[2]) for event in events if "GPUs busy" in event[2]]
    assert len(frames) == 4
    assert "(no scheduler events yet)" in frames[0]
    first = next(index for index, frame in enumerate(frames) if "  >> " in frame)
    assert 0 < first < 3 and ("     last: " in frames[3] or "  >> " in frames[3])
    for frame in frames:
        assert "Worker Nodes occupancy" in frame and "qtop notes:" in frame and "(simulated)" in frame
    text = "".join(event[2] for event in events)
    assert datetime.date.today().isoformat() not in text
    assert "Log file created" not in text and "Please try it with watch" not in text and str(Path.home()) not in text
    assert "Warning" not in text and "Traceback" not in text  # qtop's stderr never reaches a frame
    raw = [event[2] for event in events if "GPUs busy" in event[2]][0]
    assert "\x1b[1;32mgpu\x1b[0;m" in raw  # gpu* partitions green, through queue_color_mappings


def test_play_uses_asciinema_or_says_how(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(cast_script, "generate", lambda trace, ARGS: "summary")
    monkeypatch.setattr(cast_script, "build", lambda trace, summary, ARGS: cast_script.Cast())
    out = str(tmp_path / "x.cast")
    monkeypatch.setattr(cast_script.shutil, "which", lambda name: None)
    assert cast_script.main(["--out", out, "--play"]) == 1
    assert "asciinema play " + out in capsys.readouterr().err
    calls = []
    monkeypatch.setattr(cast_script.shutil, "which", lambda name: "/opt/bin/" + name)
    monkeypatch.setattr(cast_script.subprocess, "call", lambda argv: calls.append(argv) or 7)
    assert cast_script.main(["--out", out, "--play"]) == 7
    assert calls == [["/opt/bin/asciinema", "play", out]]


def test_a_missing_or_unloadable_generator_stops_with_a_reason(tmp_path, monkeypatch):
    monkeypatch.setattr(cast_script, "GENERATOR", str(tmp_path / "gen_rack_trace.py"))
    with pytest.raises(SystemExit, match="needs a qtop source checkout"):
        cast_script.load_generator()
    (tmp_path / "gen_rack_trace.py").write_text("")
    monkeypatch.setattr(cast_script.importlib.util, "spec_from_file_location", lambda *args: None)
    with pytest.raises(SystemExit, match="cannot load"):
        cast_script.load_generator()


def test_lhc_accounts_rename_users_and_give_gecos_names(tmp_path):
    (tmp_path / "snapshots").mkdir()
    (tmp_path / "snapshots" / "squeue.txt").write_text("1|alice|R|gpu\n2|carol|PD|gpu\n3|malice|R|gpu\n", encoding="utf-8")
    passwd = cast_script.use_lhc_accounts(str(tmp_path))
    assert (tmp_path / "snapshots" / "squeue.txt").read_text(encoding="utf-8") == "1|atlasprd|R|gpu\n2|cmsprd|PD|gpu\n3|malice|R|gpu\n"
    rows = Path(passwd).read_text(encoding="utf-8").splitlines()
    assert len(rows) == len(cast_script.LHC_ACCOUNTS) and rows[0] == "atlasprd:x:20001:2000:ATLAS VO production pool account:/home/atlasprd:/bin/bash"
    conf = tmp_path / "conf.yaml"
    cast_script.write_conf(str(conf), passwd)
    assert "  - atlas.*: Red_L" in conf.read_text(encoding="utf-8") and "user_details_cache: cat " + passwd in conf.read_text(encoding="utf-8")
