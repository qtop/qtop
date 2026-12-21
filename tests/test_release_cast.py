## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make release-cast: one asciinema v2 frame of qtop rendering a fixed sample."""

import json

from qtop_py import __version__
from tools import release_cast


def test_the_recording_is_one_colour_frame_of_the_sample_named_by_version(tmp_path, capsys):
    assert release_cast.main(["--output-dir", str(tmp_path)]) == 0
    cast = tmp_path / ("qtop-%s.cast" % __version__)
    assert capsys.readouterr().out.strip() == str(cast)
    header, event = (json.loads(line) for line in cast.read_text(encoding="utf-8").splitlines())
    assert header["version"] == 2 and header["width"] == release_cast.COLUMNS and __version__ in header["title"]
    assert event[:2] == [0.0, "o"] and "\x1b[" in event[2] and "Job accounting summary" in event[2]
    assert "Log file created" not in event[2] and header["height"] >= event[2].count("\r\n")
