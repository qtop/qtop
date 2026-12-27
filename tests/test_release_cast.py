## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make cd-release-cast: an asciinema v2 recording of the README demo's session."""

import json
import re

from qtop_py import __version__
from qtop_py.plugins.demo_slurm_arrays import PERIOD, SCENES
from tools import release_cast


def test_the_recording_plays_the_readme_session_scene_by_scene(tmp_path, capsys):
    assert release_cast.main(["--output-dir", str(tmp_path)]) == 0
    cast = tmp_path / ("qtop-%s.cast" % __version__)
    assert capsys.readouterr().out.strip() == str(cast)
    recorded = cast.read_text(encoding="utf-8")
    header, prompt, *events, goodbye, pause = (json.loads(line) for line in recorded.splitlines())
    assert header["version"] == 2 and (header["width"], header["height"]) == (166, 56) and __version__ in header["title"]
    makefile = (release_cast.ROOT / "Makefile").read_text(encoding="utf-8")
    assert "%s\\n" % release_cast.COMMAND in makefile and "--window-size 166x56" in makefile  # what dev-demo-gif records
    assert prompt == [0, "o", "$ %s\r\n" % release_cast.COMMAND] and "Exiting" in goodbye[2]
    assert pause == [goodbye[0] + 1, "o", ""]  # a player that stops at once can lose the goodbye

    scenes = [[text for at, _, text in events if 0 <= at - release_cast.START_SECONDS - scene * PERIOD < PERIOD] for scene in range(len(SCENES))]
    assert all(note in "".join(scene) for scene, (_, _, note) in zip(scenes, SCENES))
    assert "tray18" in "".join(scenes[0]) and "\x1b[1;" in scenes[0][1] and all(len(scene) < 20 for scene in scenes[1:])  # later ones redraw what changed
    assert [text.count(release_cast.CLEAR) for text in ("".join(scenes[0]), "".join(map("".join, scenes[1:])))] == [1, 0]
    assert "Log file created" not in recorded and all(int(row) <= header["height"] for row in re.findall(r"\[(\d+);1H", "".join(map("".join, scenes))))
    # asciinema on macOS drops what does not fit in the terminal's 1024-byte buffer, so no event may fill it.
    assert all(len(text.encode("utf-8")) < 1024 for _, _, text in events)
    assert [at for at, _, _ in events] == sorted({at for at, _, _ in events})
    assert release_cast.render(__version__) == recorded  # the same on every run
