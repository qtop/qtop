## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""workernodes_matrix: a site's own row, as the example in qtopconf.yaml shows it (issue 28)."""

import subprocess
import sys
from pathlib import Path

import pytest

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
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "demo72", "-c", "OFF", "-F", "-f", str(tmp_path / "site.yaml"), "-o", "savepath=%s" % tmp_path]
    shown = subprocess.run(command + list(options), cwd=str(ROOT), stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert shown.returncode == 0, shown.stderr
    return shown.stdout.partition("2. Worker Nodes occupancy")[2].partition("3. User accounts")[0].splitlines()


# demo72 has a CPU count for every node, and no node with a reason to be out of use.
@pytest.mark.parametrize("key, cell", [("np", "144"), ("reason", " ")])
def test_the_example_row_is_a_column_before_the_core_map(tmp_path, key, cell):
    lines = matrix(tmp_path, key)
    assert "(wnid_lines/CPUs/gpu_map/core_map/Node state/queue name)" in lines[0]
    nodes = [line for line in lines if line.startswith("tray")]
    assert len(nodes) == 18 and all(line.split("|")[1] == cell for line in nodes)


def test_the_example_row_is_lines_when_nodes_are_columns(tmp_path):
    assert [line for line in matrix(tmp_path, "np", "-T") if line.endswith("=CPUs")] == [digit * 18 + "=CPUs" for digit in "144"]
