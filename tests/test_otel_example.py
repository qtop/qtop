## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""contrib/otel: the collector example reads labels and keys that qtop writes, and gives them the names in the docs."""

import re
from pathlib import Path

from qtop_py import metrics

ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = re.sub("#.*", "", (ROOT / "contrib/otel/collector.yaml").read_text(encoding="utf-8"))


def test_the_example_reads_what_qtop_writes():
    source = Path(metrics.__file__).read_text(encoding="utf-8")
    labels = re.findall(r"from_attribute: (\w+)", EXAMPLE)
    assert labels == re.findall(r"key: (\w+), action: delete", EXAMPLE)
    for label in labels + ["state"]:
        assert re.search(r"\b%s=|\"%s\":" % (label, label), source), label
    assert set(re.findall(r'"(qtop_\w+)"', EXAMPLE)) <= set(metrics.METRICS)
    public = (ROOT / "tests/public_interface.txt").read_text(encoding="utf-8").split()
    assert {"job." + key for key in re.findall(r'log\.body\["(\w+)"\]', EXAMPLE)} - {"job.jobs"} <= set(public)


def test_the_names_it_gives_are_the_documented_ones():
    names = set(re.findall(r"\b(?:qtop|host|user|k8s)\.[a-z0-9.]+\b(?!\.\w)", EXAMPLE))
    table = (ROOT / "docs/cluster-state-model.md").read_text(encoding="utf-8")
    assert len(names) == 11 and all("`%s`" % name in table for name in names)
