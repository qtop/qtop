## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import os
import subprocess
import sys
from pathlib import Path

import pytest

from qtop_py import configuration
from qtop_py.colormap import NODE_STATE_BG_TIERS, color_to_code, nodestate_backgrounds_default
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
    shown = MVU_colorize_nodestate(nodes, {"b": "Blue"}, MVU_state_backgrounds(None, "availability"), lambda n: "$" if n["name"] == "b" else "")
    assert [cell.color for n in shown for cell in n["state"]] == ["WhiteOnRed", "BlackOnGray"]
    assert nodes[0]["state"] == "b"  # the input nodes are not changed


def test_every_scheme_gives_every_tier_its_own_background():
    assert list(nodestate_backgrounds_default) == ["health", "availability"]
    assert NODE_STATE_BG_TIERS == ("free", "partial", "full", "reserved", "unavailable")
    for tiers in nodestate_backgrounds_default.values():
        assert tuple(tiers) == NODE_STATE_BG_TIERS and len(set(tiers.values())) == len(tiers)
        assert all(len(color_to_code[colour].split(";")) >= 3 for colour in tiers.values())


def test_health_scheme_shows_down_red_and_busy_full_blue():
    health = MVU_state_backgrounds(None, "health")
    assert (health["unavailable"], health["full"], health["free"]) == ("WhiteOnRed", "WhiteOnBlue", "BlackOnGreen")
    assert MVU_state_backgrounds(None)["full"] == "WhiteOnBlue"  # health, the default: blue is full


def test_qtopconf_overrides_single_tiers_of_one_scheme_and_bad_entries_are_configuration_errors():
    config = {"nodestate_backgrounds": {"health": {"partial": "BlackOnGold"}}}
    assert MVU_state_backgrounds(config, "health")["partial"] == "BlackOnGold"
    assert MVU_state_backgrounds(config, "health")["free"] == "BlackOnGreen"
    assert MVU_state_backgrounds(config, "availability")["partial"] == "BlackOnOrange256"  # the other scheme keeps its colours
    configuration._validate_colors(config)
    configuration._validate_colors({"nodestate_backgrounds": None})
    configuration._validate_colors({"nodestate_backgrounds": {"availability": None}})
    for bad in ({"full": "WhiteOnRed"}, {"health": {"busy": "WhiteOnRed"}}, {"health": {"full": "red"}}, {"health": ["full"]}, ["health"]):
        with pytest.raises(ValueError, match="nodestate_backgrounds"):
            configuration._validate_colors({"nodestate_backgrounds": bad})


@pytest.mark.parametrize(
    ("option", "drained", "full"),
    (
        ([], None, None),
        (["--node-state-bg"], "WhiteOnRed", "WhiteOnBlue"),
        (["--node-state-bg", "availability"], "BlackOnGray", "WhiteOnRed"),
        (["--node-state-bg", "health"], "WhiteOnRed", "WhiteOnBlue"),
    ),
)
def test_node_state_bg_colours_the_matrix_state_cells(tmp_path, option, drained, full):
    env = dict(os.environ, HOME=str(tmp_path), COLUMNS="160")
    env.pop("QTOP_SCHEDULER", None)
    sample = ROOT / "tests/plugins/slurm_samples/rack_draining"
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(sample), "-F", "-c", "ON", "-o", "savepath=" + str(tmp_path / "out")]
    result = subprocess.run(
        command + option,
        cwd=str(ROOT),
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 0, result.stderr
    if not option:
        assert "\x1b[%smd" % color_to_code["BlackOnGray"] not in result.stdout
        return
    assert "\x1b[%smd" % color_to_code[drained] in result.stdout  # the drained node
    assert "\x1b[%smb" % color_to_code[full] in result.stdout  # the busy-full nodes


def test_an_unknown_scheme_is_rejected(tmp_path):
    result = subprocess.run(
        [sys.executable, "-m", "qtop_py.qtop", "--node-state-bg", "rainbow"],
        cwd=str(ROOT),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 2 and "invalid choice: 'rainbow'" in result.stderr
