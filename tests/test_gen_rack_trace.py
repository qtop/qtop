## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import logging
import re
from pathlib import Path

import pytest

from qtop_py import core_api
from qtop_py.plugins.slurm import SlurmBatchSystem
from tools import gen_rack_trace as gen

SAMPLES = Path(__file__).resolve().parent / "plugins" / "slurm_samples"
COMMITTED = {"rack_draining": "20261123T040000", "rack_node_fail": "20261123T163000"}


def generate(root, *ARGS):
    assert gen.main(["--out", str(root)] + list(ARGS)) == 0
    return sorted((root / "snapshots").iterdir())


@pytest.fixture(scope="module")
def one_rack(tmp_path_factory):
    return generate(tmp_path_factory.mktemp("one_rack"), "--interval", "1800")


@pytest.fixture(scope="module")
def two_racks(tmp_path_factory):
    return generate(tmp_path_factory.mktemp("two_racks"), "--racks", "2", "--hours", "8", "--interval", "3600")


def segment_blocks(snapshot):
    """Yield (segment, nodes per block) of each running multi-node --segment job in a snapshot."""
    for record in (snapshot / "scontrol.txt").read_text().split("\n\n"):
        segment = re.search(r"\bSegment=(\d+)", record)
        if segment:
            nodes = SlurmBatchSystem.expand_nodelist(re.search(r"\bNodeList=(\S+)", record).group(1))
            per_block = {}
            for node in nodes:
                block = (int(node[len(gen.NODE_PREFIX) :]) - 1) // gen.NODES_PER_RACK
                per_block[block] = per_block.get(block, 0) + 1
            yield int(segment.group(1)), per_block


def test_committed_rack_samples_regenerate_byte_for_byte(one_rack):
    snapshots = {path.name: path for path in one_rack}
    for sample, stamp in COMMITTED.items():
        for trace in ("squeue.txt", "sinfo.txt", "scontrol.txt", "topology.txt"):
            assert (snapshots[stamp] / trace).read_bytes() == (SAMPLES / sample / trace).read_bytes(), (sample, trace)


def test_every_snapshot_parses_without_warnings_and_with_scheduler_cpu_ids(one_rack, tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        for snapshot in one_rack:
            state = core_api.collect_state(SlurmBatchSystem, str(tmp_path), core_api.BackendOptions(SOURCEDIR=str(snapshot)))
            assert {node["slurm_block"] for node in state["nodes"]} == {"rack01"}
            assert "estimated" not in {node.get("cpu_allocation_source") for node in state["nodes"]}, snapshot.name
    assert not caplog.records


def test_trace_shows_queue_reasons_drains_and_final_states(one_rack):
    squeue = "".join((snapshot / "squeue.txt").read_text() for snapshot in one_rack)
    sinfo = "".join((snapshot / "sinfo.txt").read_text() for snapshot in one_rack)
    for reason in ("(Resources)", "(Priority)", "(Dependency)", "(JobArrayTaskLimit)"):
        assert reason in squeue
    assert {"|NF|", "|CD|", "|CA|"} <= {code for code in re.findall(r"\|[A-Z]{1,2}\|", squeue)}
    assert {"|drng|", "|drain|", "|mix|", "|alloc|"} <= set(re.findall(r"\|[a-z]+\|", sinfo))


def test_segments_stay_inside_one_topology_block(one_rack, two_racks):
    seen = set()
    for snapshot in one_rack + two_racks:
        for segment, per_block in segment_blocks(snapshot):
            assert all(count % segment == 0 for count in per_block.values()), (snapshot, segment, per_block)
            seen.add((segment, len(per_block)))
    assert {(8, 1), (16, 1)} <= seen  # the campaign: 8 nodes on one rack, 16 on two


def test_sacct_rows_have_every_field(one_rack):
    lines = (one_rack[0].parent.parent / "sacct.txt").read_text().splitlines()
    width = lines[0].count("|")
    assert all(line.count("|") == width for line in lines)
    assert any("--segment=8 --dependency=afterany:" in line for line in lines)


def test_helpers():
    assert gen.ranges([5, 1, 2, 3]) == "1-3,5"
    assert gen.hostlist(["gpu001", "gpu002", "gpu004"]) == "gpu[001-002,004]"
    assert gen.hostlist(["gpu007"]) == "gpu007"
    assert gen.hostlist([]) == ""
    assert gen.slurm_duration(2 * 86400 + 61) == "2-00:01:01"


def test_bad_arguments_are_rejected():
    with pytest.raises(SystemExit):
        gen.parse_args(["--racks", "0"])


@pytest.fixture(scope="module")
def tiered(tmp_path_factory):
    root = tmp_path_factory.mktemp("tiered")
    return root, generate(root, "--partitions", "tiered", "--interval", "1800")


def test_tiered_partitions_parse_and_follow_the_common_queue_names(tiered, tmp_path, caplog):
    root, snapshots = tiered
    names = ["urgent", "interactive", "debug", "gpu", "batch", "transfer", "gpu-low", "batch-low"]
    assert re.findall(r"^PartitionName=(\S+)", (root / "slurm.conf.snippet").read_text(), re.M) == names
    with caplog.at_level(logging.WARNING):
        for snapshot in snapshots:
            state = core_api.collect_state(SlurmBatchSystem, str(tmp_path), core_api.BackendOptions(SOURCEDIR=str(snapshot)))
            assert "estimated" not in {node.get("cpu_allocation_source") for node in state["nodes"]}, snapshot.name
    assert not caplog.records
    assert {line.split("|")[1].rstrip("*") for line in (snapshots[0] / "sinfo.txt").read_text().splitlines()} == set(names)


def test_tiered_preempts_low_tiers_and_starts_the_urgent_job_at_once(tiered):
    root, _ = tiered
    sacct = [line.split("|") for line in (root / "sacct.txt").read_text().splitlines()[1:]]
    preempted = {row[5] for row in sacct if row[6] == "PREEMPTED"}
    assert "gpu-low" in preempted and preempted <= {"gpu-low", "batch-low", "gpu", "batch", "transfer"}
    urgent = [row for row in sacct if row[5] == "urgent"]
    assert len(urgent) == 1 and urgent[0][8] == urgent[0][9]  # submitted and started in the same second
    events = (root / "events.log").read_text()
    assert "preempt: urgent" in events and "GPU failure on" in events and "maintenance: draining" in events


def test_tiered_cpu_only_jobs_strand_gpus(tiered):
    _, snapshots = tiered
    stranded = 0
    for snapshot in snapshots:
        for line in (snapshot / "sinfo.txt").read_text().splitlines():
            fields = line.split("|")
            stranded += fields[1] == "gpu*" and fields[2] == "alloc" and fields[5] == "gpu:0(IDX:N/A)"
    assert stranded  # whole nodes taken by CPU-only batch work, GPUs idle
    cpu_only = [record for snapshot in snapshots for record in (snapshot / "scontrol.txt").read_text().split("\n\n") if "TresPerNode=N/A" in record]
    assert cpu_only and all("GRES=" not in record for record in cpu_only)
