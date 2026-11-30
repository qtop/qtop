## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import os
import subprocess
import sys
from pathlib import Path

import pytest

from qtop_py import configuration
from qtop_py.colormap import color_to_code, nodestate_background_default
from qtop_py.mvu import MVU_colorize_nodestate, MVU_node_availability, MVU_state_backgrounds

ROOT = Path(__file__).resolve().parents[1]


def node(state, cores=4, used=0):
    return {"state": state, "np": cores, "core_job_map": {str(core): "job" for core in range(used)}}


@pytest.mark.parametrize(
    ("worker_node", "marker", "tier"),
    (
        (node("-"), "", "free"),
        (node("-", used=2), "", "partial"),  # an idle state with jobs on it: the cores decide
        (node("b", used=3), "", "partial"),
        (node("b", used=4), "", "full"),
        (node("j", cores=0), "", "full"),  # no core count: the state letter decides
        (node("b", cores=0), "", "partial"),
        (node("-", cores=0), "", "free"),
        (node("r"), "", "reserved"),
        (node("-"), "p", "reserved"),  # Slurm PLANNED
        (node("d"), "", "unavailable"),
        (node("o", used=4), "", "unavailable"),
        (node("?"), "", "unavailable"),
        (node("au"), "", "unavailable"),  # SGE alarm + unknown
        (node("b", used=2), "$", "unavailable"),  # Slurm maintenance reservation
        (node("-"), "~", "unavailable"),  # Slurm powered off
        (node("b", used=2), "g", "partial"),  # degraded but still running work
        (node("b", used=2), "+", "partial"),  # jobs completing
    ),
)
def test_node_availability_tiers(worker_node, marker, tier):
    assert MVU_node_availability(worker_node, marker) == tier


def test_backgrounds_replace_the_state_colour_and_follow_the_flag_mark():
    nodes = [dict(node("b", used=4), name="a"), dict(node("b", used=1), name="b")]
    plain = MVU_colorize_nodestate(nodes, {"b": "Blue"})
    assert [cell.color for n in plain for cell in n["state"]] == ["Blue", "Blue"]
    shown = MVU_colorize_nodestate(nodes, {"b": "Blue"}, MVU_state_backgrounds(None), lambda n: "$" if n["name"] == "b" else "")
    assert [cell.color for n in shown for cell in n["state"]] == ["WhiteOnRed", "BlackOnGray"]
    assert nodes[0]["state"] == "b"  # the input nodes are not changed


def test_every_default_tier_colour_has_a_background():
    assert set(nodestate_background_default) == {"free", "partial", "full", "reserved", "unavailable"}
    assert all(len(color_to_code[colour].split(";")) >= 3 for colour in nodestate_background_default.values())


def test_qtopconf_overrides_single_tiers_and_bad_entries_are_configuration_errors():
    assert MVU_state_backgrounds({"nodestate_backgrounds": {"partial": "BlackOnOrange"}})["partial"] == "BlackOnOrange"
    assert MVU_state_backgrounds({"nodestate_backgrounds": {"partial": "BlackOnOrange"}})["free"] == "BlackOnGreen"
    configuration._validate_colors({"nodestate_backgrounds": {"full": "BlackOnPink"}})
    configuration._validate_colors({"nodestate_backgrounds": None})
    for bad in ({"busy": "WhiteOnRed"}, {"full": "red"}, ["full"]):
        with pytest.raises(ValueError, match="nodestate_backgrounds"):
            configuration._validate_colors({"nodestate_backgrounds": bad})


@pytest.mark.parametrize("state_bg", (False, True))
def test_state_bg_colours_the_matrix_state_cells(tmp_path, state_bg):
    env = dict(os.environ, HOME=str(tmp_path), COLUMNS="160")
    env.pop("QTOP_SCHEDULER", None)
    sample = ROOT / "tests/plugins/slurm_samples/rack_draining"
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(sample), "-F", "-c", "ON", "-o", "savepath=" + str(tmp_path / "out")]
    result = subprocess.run(
        command + (["--state-bg"] if state_bg else []),
        cwd=str(ROOT),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 0, result.stderr
    drained = "\x1b[%smd" % color_to_code["BlackOnGray"]
    full = "\x1b[%smb" % color_to_code["WhiteOnRed"]
    assert (drained in result.stdout and full in result.stdout) == state_bg
