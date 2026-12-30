## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""workernodes_matrix: a site's own row, as the example in qtopconf.yaml shows it (issue 28)."""

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
from support import run_cli

from qtop_py import configuration, constants
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.mvu_query import value_color

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = "\n# - cpus:\n#     yaml_key: np  "


def matrix(tmp_path, key, *options):
    """Draw demo72 with the example row uncommented and showing key; return the lines of the matrix."""
    shipped = (ROOT / "qtopconf.yaml").read_text(encoding="utf-8")
    assert shipped.count(EXAMPLE) == 1
    before, _, after = shipped.partition(EXAMPLE)
    comment, _, after = after.partition("\n - node state:")
    config = before + EXAMPLE.replace("#", "").replace("np", key) + comment.replace("\n#", "\n") + "\n - node state:" + after
    (tmp_path / "site.yaml").write_text(config, encoding="utf-8")
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "demo72", "-F", "-f", str(tmp_path / "site.yaml"), "-o", "savepath=%s" % tmp_path]
    shown = subprocess.run(command + list(options), cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert shown.returncode == 0, shown.stderr
    return shown.stdout.partition("2. Worker Nodes occupancy")[2].partition("3. User accounts")[0].splitlines()


# demo72 has a CPU count for every node, and no node with a reason to be out of use.
@pytest.mark.parametrize("key, cell", [("np", "144"), ("reason", " ")])
def test_the_example_row_is_a_column_before_the_core_map(tmp_path, key, cell):
    lines = matrix(tmp_path, key, "-c", "OFF")
    assert "(wnid_lines/CPUs/gpu_map/core_map/Node state/queue name)" in lines[0]
    nodes = [line for line in lines if line.startswith("tray")]
    assert len(nodes) == 18 and all(line.split("|")[1] == cell for line in nodes)


def test_the_example_row_is_lines_when_nodes_are_columns(tmp_path):
    assert [line for line in matrix(tmp_path, "np", "-T", "-c", "OFF") if line.endswith("=CPUs")] == [digit * 18 + "=CPUs" for digit in "144"]


def test_the_example_colours_its_values(tmp_path):
    assert sum("\x1b[1;33m144" in line for line in matrix(tmp_path, "np", "-c", "ON")) == 18


@pytest.mark.parametrize("value, color", [(59, ""), (60, "Yellow"), ("80.5", "Red"), (100, "Red"), (-1, ""), ("down", "Gray_L"), ("up", ""), ("", ""), (None, "")])
def test_a_colour_goes_by_number_or_by_text(value, color):
    assert value_color(value, {"80": "Red", "60": "Yellow", "down": "Gray_L"}) == color


@pytest.mark.parametrize("colors", ["60 Yellow", ["Yellow"], ["60 Yellow, 80 Rad"], ["60 Yelow, 80 Red"]])
def test_a_wrong_colour_is_refused_by_name(colors):
    config = configuration.with_backend_defaults(yaml_parser.parse(str(ROOT / "qtopconf.yaml")))
    config["workernodes_matrix"].append({"load": {"yaml_key": "np", "label": "Load", "max_len": 3, "colors": colors}})
    with pytest.raises(ValueError, match=r"workernodes_matrix\.load\.colors"):
        configuration.validate_config(config)


def test_every_text_or_number_of_a_node_can_be_asked_for():
    fields = json.loads((ROOT / "schema/cluster-state.schema.json").read_text(encoding="utf-8"))["$defs"]["node"]["properties"]
    plain = {name for name, field in fields.items() if field.get("type") in ("string", "integer", "number") or "oneOf" in field or "anyOf" in field}
    assert set(constants.NODE_FIELDS) == plain - {"domainname", "state", "qid"}  # the first two are always on the screen; qtop writes no qid


@pytest.mark.parametrize("asked, columns", [("np", "np"), (" slurm_node_state,np,np", "slurm_node_state/np")])
def test_node_fields_are_columns_before_the_core_map(tmp_path, asked, columns):
    shown = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo72", "-c", "OFF", "--node-fields", asked)
    assert "(wnid_lines/%s/gpu_map/core_map/" % columns in shown.stdout
    assert re.search(r"(?m)^tray02\|.*\b144\|", shown.stdout)


def test_a_configured_row_keeps_its_label_when_its_field_is_asked_for(tmp_path):
    assert "(wnid_lines/CPUs/gpu_map/" in matrix(tmp_path, "np", "-c", "OFF", "--node-fields", "np")[0]


def test_an_unknown_node_field_is_a_usage_error(tmp_path):
    refused = run_cli(tmp_path, "qtop_py.qtop", "-b", "demo72", "--node-fields", "np,temperature")
    assert refused.returncode == 2 and "unknown field 'temperature'; choose from np, reason" in refused.stderr
