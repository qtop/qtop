## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make cd-release-cast: an asciinema v2 recording of qtop rendering a fixed sample."""

import json

from qtop_py import __version__
from tools import release_cast


def test_the_recording_draws_the_whole_sample_line_by_line_named_by_version(tmp_path, capsys):
    assert release_cast.main(["--output-dir", str(tmp_path)]) == 0
    cast = tmp_path / ("qtop-%s.cast" % __version__)
    assert capsys.readouterr().out.strip() == str(cast)
    header, *events = (json.loads(line) for line in cast.read_text(encoding="utf-8").splitlines())
    screen = "".join(text for _, _, text in events)
    assert header["version"] == 2 and header["width"] == release_cast.COLUMNS and __version__ in header["title"]
    assert "\x1b[" in screen and "Job accounting summary" in screen and "nvl036" in screen and "Account totals" in screen
    assert "Log file created" not in screen and header["height"] >= screen.count("\r\n")
    # asciinema on macOS drops what does not fit in the terminal's 1024-byte buffer, so no event may fill it.
    assert all(text.count("\r\n") == 1 and len(text.encode("utf-8")) < 1024 for _, _, text in events)
    assert [at for at, _, _ in events] == sorted({at for at, _, _ in events})
