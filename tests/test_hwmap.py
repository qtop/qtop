## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for the experimental hardware map (qtop_py/hwmap.py) and its notes."""

import os
from pathlib import Path
from types import SimpleNamespace

import pytest
from support import sample_backend

from qtop_py import hwmap
from qtop_py.core_errors import OperationalError
from qtop_py.core_sample import sanitize_config
from qtop_py.plugins.slurm import SlurmBatchSystem

ROOT = Path(__file__).resolve().parents[1]
H100NVL = ROOT / "tests/plugins/slurm_samples/h100nvl"
TRACES = {"squeue_file": "squeue.txt", "sinfo_file": "sinfo.txt", "scontrol_file": "scontrol.txt"}


def h100nvl_nodes():
    slurm = sample_backend(SlurmBatchSystem, H100NVL, TRACES)
    return slurm.get_cluster_state(slurm.options)["nodes"]


def test_groups_are_numbered_per_level_across_lines():
    groups = hwmap.parse("gb[001-144] rack:2 block:4 node:18 gpu:4\nx[1-36]  rack:1 block:2 node:18  # one more rack\nlogin[1-2] node:2\n")
    assert list(groups)[:2] == ["rack0/block0", "rack0/block1"] and len(groups) == 11
    assert groups["rack1/block7"]["hosts"][0] == "gb127" and groups["rack2/block9"]["hosts"][-1] == "x36"
    assert groups["login[1-2]"] == {"hosts": ["login1", "login2"], "devices": []}
    assert hwmap.parse("h[1-8] rack:2 node:4 nvlink:2 gpu:2")["rack1"]["devices"] == [("nvlink", 2), ("gpu", 2)]


@pytest.mark.parametrize(
    ("text", "message"),
    (
        ("h[1-8] rack:3 node:4", "line 1: rack:3 node:4 describes 12 nodes; h\\[1-8\\] has 8"),
        ("h[1-8] rack:2", "exactly one node level"),
        ("h[1-8] node:4 node:4", "exactly one node level"),
        ("h[1-8] rack:2 rack:1 node:4", "distinct level names"),
        ("h[1-8] Rack:2 node:4", "'Rack:2' is not level:count"),
        ("h[1-8] rack:0 node:8", "'rack:0' is not level:count"),
        ("h[1-8] node:8 gpu:2 nvlink:2", "the last level after node names the devices"),
        ("h[1-8] node:8\n\n# x\nh[8-9] node:2", "line 4: h8 is already in an earlier line"),
        ("h[1-8", "expected a hostlist and levels"),
        ("h[1-8 node:8", "line 1: "),
        ("# nothing\n", "no lines"),
    ),
)
def test_malformed_maps_name_the_line(text, message):
    with pytest.raises(ValueError, match=message):
        hwmap.parse(text)


def test_the_h100nvl_example_summarizes_racks_and_nvlink_pairs():
    """8 servers, 2 racks, 4 H100 NVL each as 2 NVLink pairs; h100nvl07 drained, job 404 on both racks."""
    lines = hwmap.notes(h100nvl_nodes(), str(H100NVL / "hardware-map.txt"), SlurmBatchSystem.node_state_marker)
    assert lines == [
        "INFO: Hardware map (experimental_hardware_map):",
        "INFO: rack0: 4 nodes (2 partial, 2 full), gpu 3/16 idle, nvlink 1/8 idle, jobs across groups: 404",
        "INFO: rack1: 4 nodes (2 free, 1 partial, 1 unavailable), gpu 10/16 idle, nvlink 5/8 idle, jobs across groups: 404",
    ]


def test_unreported_hosts_count_mismatches_and_unreadable_maps(tmp_path):
    path = tmp_path / "map.txt"
    path.write_text("h100nvl[01-09] rack:3 node:3 gpu:8\n")
    lines = hwmap.notes(h100nvl_nodes(), str(path), SlurmBatchSystem.node_state_marker)
    assert "INFO: rack2: 3 nodes (1 free, 1 unavailable, 1 not reported), gpu 4/8 idle" in lines
    assert "WARNING: rack0: 3 nodes report other than 8 gpu, as the map says" in lines
    assert hwmap.notes([], str(tmp_path / "gone.txt"), SlurmBatchSystem.node_state_marker)[0].startswith("WARNING: Hardware map not shown: experimental_hardware_map: cannot read")


def test_a_changed_map_is_read_again(tmp_path):
    path = tmp_path / "map.txt"
    path.write_text("a[1-2] node:2\n")
    assert list(hwmap.load(str(path))) == ["a[1-2]"]
    path.write_text("a[1-4] rack:2 node:2\n")
    os.utime(str(path), ns=(0, 10**18))
    assert list(hwmap.load(str(path))) == ["rack0", "rack1"]


def test_the_setting_is_checked_once_and_made_absolute(tmp_path, monkeypatch):
    from qtop_py.configuration import update_config_with_cmdline_vars

    monkeypatch.chdir(tmp_path)
    (tmp_path / "map.txt").write_text("a[1-2] node:2\n")
    config = update_config_with_cmdline_vars(SimpleNamespace(OPTION=["experimental_hardware_map=map.txt"]), {})
    assert config["experimental_hardware_map"] == str(tmp_path / "map.txt")
    (tmp_path / "bad.txt").write_text("a[1-2] node:3\n")
    with pytest.raises(OperationalError, match="Invalid experimental_hardware_map: .*bad.txt line 1"):
        update_config_with_cmdline_vars(SimpleNamespace(OPTION=["experimental_hardware_map=bad.txt"]), {})


def test_anonymized_samples_omit_the_map():
    masked, omitted = sanitize_config({"experimental_hardware_map": "/etc/qtop/hw.txt"}, {"user": {}, "queue": {}, "node": {}})
    assert "experimental_hardware_map" not in masked and "experimental_hardware_map" in omitted
