## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
import os
import subprocess
import sys
from pathlib import Path

import pytest

from qtop_py import configuration
from qtop_py.colormap import color_to_code, queue_to_color
from qtop_py.mvu import QueueColors

ROOT = Path(__file__).resolve().parents[1]


def test_rules_match_whole_queue_names_and_the_last_rule_wins():
    colors = QueueColors([{"gpu.*": "Green_L"}, {"batch.*": "Blue"}, {"gpu-low": "Gray_L"}], queue_to_color)
    assert [colors.get(queue) for queue in ("gpu", "gpu-low", "batch", "batch-low")] == ["Green_L", "Gray_L", "Blue", "Blue"]
    assert colors.get("my-gpu", "") == ""  # whole names only: gpu.* does not colour my-gpu
    assert colors["urgent"] == queue_to_color["urgent"] and "urgent" in colors  # the built-in table still applies
    assert colors.get("scratch", "") == "" and "scratch" not in colors
    with pytest.raises(KeyError):
        colors.__getitem__("scratch")
    assert set(colors) >= set(queue_to_color) | {"gpu", "gpu-low"} and len(colors) == len(set(colors))


def test_rules_override_built_in_names():
    assert QueueColors([{"urgent": "Green_L"}], queue_to_color)["urgent"] == "Green_L"
    assert QueueColors([], queue_to_color)["urgent"] == queue_to_color["urgent"]


def test_an_invalid_queue_pattern_is_a_configuration_error():
    configuration._validate_colors({"queue_color_mappings": [{"gpu.*": "Green_L"}]})
    with pytest.raises(ValueError, match=r"queue_color_mappings: expected valid regular expressions, not 'gpu\[\*'"):
        configuration._validate_colors({"queue_color_mappings": [{"gpu[*": "Green_L"}]})
    with pytest.raises(ValueError, match="colour names from colormap.py, not 'green'"):
        configuration._validate_colors({"queue_color_mappings": [{"gpu.*": "green"}]})
    configuration._validate_colors({"queue_color_mappings": None})  # the shipped qtopconf.yaml sets no rules


def test_shipped_qtopconf_sets_no_queue_rules_so_the_built_in_colours_apply():
    shipped = configuration.parse_layer(str(ROOT / "qtopconf.yaml"))
    assert not shipped.get("queue_color_mappings")


def test_qtopconf_queue_color_mappings_colour_the_queue_names(tmp_path):
    """A custom layer's queue_color_mappings reach the display (they were validated, then ignored)."""
    conf = tmp_path / "colours.yaml"
    conf.write_text("queue_color_mappings:\n  - gpu.*: Green_L\n  - batch.*: Blue\n")
    env = dict(os.environ, HOME=str(tmp_path), COLUMNS="160")
    env.pop("QTOP_SCHEDULER", None)
    sample = ROOT / "tests/plugins/slurm_samples/rack_node_fail"
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(sample), "-F", "-c", "ON", "-f", str(conf), "-o", "savepath=" + str(tmp_path / "out")]
    result = subprocess.run(command, cwd=str(ROOT), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert result.returncode == 0, result.stderr
    queueing = next(line for line in result.stdout.splitlines() if line.startswith("\x1b[1;36mQueueing"))
    assert "\x1b[%smgpu\x1b[0;m" % color_to_code["Green_L"] in queueing
    assert "\x1b[%smdebug\x1b[0;m" % color_to_code["Purple"] in queueing  # no rule matches: the built-in colour


def test_common_queue_names_have_distinct_default_hues_and_low_tiers_keep_theirs():
    defaults = {queue: queue_to_color[queue] for queue in ("urgent", "interactive", "debug", "gpu", "batch", "transfer")}
    assert len(set(defaults.values())) == len(defaults)
    for queue in ("gpu", "batch"):  # best-effort -low queues: the same hue, not bold
        assert color_to_code[queue_to_color[queue + "-low"]].split(";")[1] == color_to_code[queue_to_color[queue]].split(";")[1]
        assert color_to_code[queue_to_color[queue + "-low"]].startswith("0;") and color_to_code[queue_to_color[queue]].startswith("1;")
