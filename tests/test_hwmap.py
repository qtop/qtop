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
    lines = hwmap.parse("gb[001-144] rack=72 block=18 gpu=0-3\nx[1-36]  rack=36 block=18  # one more rack\nlogin[1-2]\n")
    grouped = hwmap.groups(lines, [])
    assert list(grouped)[:2] == ["rack0/block0", "rack0/block1"] and len(grouped) == 11
    assert grouped["rack1/block7"][1][-1] == "gb144" and grouped["rack2/block9"][1][-1] == "x36"
    assert grouped["login[1-2]"][1] == ["login1", "login2"] and grouped["login[1-2]"][0]["kind"] is None


def test_devices_and_device_sets():
    (line,) = hwmap.parse("h[1-8] rack=4 gpu=0-3 nvlink=0-1,2-3 numa=0+2,1+3")
    assert (line["kind"], line["devices"]) == ("gpu", [0, 1, 2, 3])
    assert line["sets"] == [("nvlink", [[0, 1], [2, 3]]), ("numa", [[0, 2], [1, 3]])]


def test_regex_lines_group_autoscaled_nodes_by_named_captures():
    lines = hwmap.parse(
        "re:^gke-tpu-(?P<pool>[a-z0-9-]+)-[0-9a-f]{4}$  tpu=0-3\nre:^cpu-[0-9a-f]{4}#?$   # no capture: one group, named by the pattern\ngke-tpu-v5p-a-0000  tpu=0-3\n"
    )
    names = ["gke-tpu-v5p-a-1a2b", "gke-tpu-v5p-b-3c4d", "gke-tpu-v5p-a-5e6f", "cpu-0001", "gke-tpu-v5p-a-0000", "other"]
    grouped = hwmap.groups(lines, names)
    assert {name: hosts for name, (_, hosts) in grouped.items()} == {
        "gke-tpu-v5p-a-0000": ["gke-tpu-v5p-a-0000"],  # a hostlist line wins over a regex
        "pool=v5p-a": ["gke-tpu-v5p-a-1a2b", "gke-tpu-v5p-a-5e6f"],
        "pool=v5p-b": ["gke-tpu-v5p-b-3c4d"],
        "re:^cpu-[0-9a-f]{4}#?$": ["cpu-0001"],
    }


@pytest.mark.parametrize(
    ("text", "message"),
    (
        ("h[1-8] rack=3", "line 1: 8 hosts do not split into groups of 3"),
        ("h[1-8] rack=8 block=3", "groups of 8 nodes do not split into groups of 3"),
        ("h[1-8] rack=4 rack=2", "rack is given twice"),
        ("h[1-8] rack:4", "'rack:4' is not key=value"),
        ("h[1-8] rack=0", "rack=0: expected <group>=<nodes per group>"),
        ("h[1-8] gpu=0-3 tpu=0-3", "one device kind per line"),
        ("h[1-8] gpu=3-1", "'3-1' is not an ascending range"),
        ("h[1-8] gpu=0,1", "'0,1' is not a device index list"),
        ("h[1-8] gpu=0-3 nvlink=0-1,1-2", "nvlink sets must split the line's devices without repeats"),
        ("h[1-8] nvlink=0-1", "nvlink sets must split"),
        ("h[1-8] gpu=0-3 nvlink=0-4", "nvlink sets must split"),
        ("re:^gke- rack=4", "a re: line is grouped by its named captures"),
        ("re:(unclosed gpu=0", "line 1: missing \\)"),
        ("h[1-8]\n\n# x\nh[8-9]", "line 4: h8 is already in an earlier line"),
        ("h[1-8 gpu=0", "line 1: .h\\[1-8. is not a hostlist"),
        ("# nothing\n", "no lines"),
    ),
)
def test_malformed_maps_name_the_line(text, message):
    with pytest.raises(ValueError, match=message):
        hwmap.parse(text)


def test_the_h100nvl_example_summarizes_racks_nvlink_pairs_and_numa_nodes():
    """8 servers, 4 per rack, 4 H100 NVL each in 2 NVLink pairs; h100nvl07 drained, job 404 on both racks."""
    lines = hwmap.notes(h100nvl_nodes(), str(H100NVL / "hardware-map.txt"), SlurmBatchSystem.node_state_marker)
    assert lines == [
        "INFO: Hardware map (experimental_hardware_map):",
        "INFO: rack0: 4 nodes (2 partial, 2 full), gpu 3/16 idle, nvlink 1/8 idle, numa 1/8 idle, jobs across groups: 404",
        "INFO: rack1: 4 nodes (2 free, 1 partial, 1 unavailable), gpu 10/16 idle, nvlink 5/8 idle, numa 5/8 idle, jobs across groups: 404",
    ]


def test_unreported_hosts_count_mismatches_and_unreadable_maps(tmp_path):
    path = tmp_path / "map.txt"
    path.write_text("h100nvl[01-09] rack=3 gpu=0-7\n")
    lines = hwmap.notes(h100nvl_nodes(), str(path), SlurmBatchSystem.node_state_marker)
    assert "INFO: rack2: 3 nodes (1 free, 1 unavailable, 1 not reported), gpu 4/8 idle" in lines
    assert "WARNING: rack0: 3 nodes report gpu other than 0-7, as the map says" in lines
    assert hwmap.notes([], str(tmp_path / "gone.txt"), SlurmBatchSystem.node_state_marker)[0].startswith("WARNING: Hardware map not shown: experimental_hardware_map: cannot read")


def test_regex_groups_in_the_notes(tmp_path):
    path = tmp_path / "map.txt"
    path.write_text("re:^h100nvl0(?P<half>[1-4])$ gpu=0-3\nre:^h100nvl  gpu=0-3 nvlink=0-1,2-3\n")
    lines = hwmap.notes(h100nvl_nodes(), str(path), SlurmBatchSystem.node_state_marker)
    assert lines[1:3] == ["INFO: half=1: 1 nodes (1 full), gpu 0/4 idle, jobs across groups: 401", "INFO: half=2: 1 nodes (1 full), gpu 0/4 idle, jobs across groups: 401"]
    assert lines[-1] == "INFO: re:^h100nvl: 4 nodes (2 free, 1 partial, 1 unavailable), gpu 10/16 idle, nvlink 5/8 idle, jobs across groups: 404"


def test_a_changed_map_is_read_again(tmp_path):
    path = tmp_path / "map.txt"
    path.write_text("a[1-2]\n")
    assert [line["nodes"] for line in hwmap.load(str(path))] == ["a[1-2]"]
    path.write_text("a[1-4] rack=2\n")
    os.utime(str(path), ns=(0, 10**18))
    assert list(hwmap.groups(hwmap.load(str(path)), [])) == ["rack0", "rack1"]


def test_the_setting_is_checked_once_and_made_absolute(tmp_path, monkeypatch):
    from qtop_py.configuration import update_config_with_cmdline_vars

    monkeypatch.chdir(tmp_path)
    (tmp_path / "map.txt").write_text("a[1-2]\n")
    config = update_config_with_cmdline_vars(SimpleNamespace(OPTION=["experimental_hardware_map=map.txt"]), {})
    assert config["experimental_hardware_map"] == str(tmp_path / "map.txt")
    (tmp_path / "bad.txt").write_text("a[1-2] rack=3\n")
    with pytest.raises(OperationalError, match="Invalid experimental_hardware_map: .*bad.txt line 1"):
        update_config_with_cmdline_vars(SimpleNamespace(OPTION=["experimental_hardware_map=bad.txt"]), {})


def test_anonymized_samples_omit_the_map():
    masked, omitted = sanitize_config({"experimental_hardware_map": "/etc/qtop/hw.txt"}, {"user": {}, "queue": {}, "node": {}})
    assert "experimental_hardware_map" not in masked and "experimental_hardware_map" in omitted
