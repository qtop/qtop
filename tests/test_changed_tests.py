## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""make dev-test-changed: changed files map to the tests that cover them."""

from tools.changed_tests import covering_tests

TESTS = {
    "tests/test_collector.py": "",
    "tests/plugins/test_slurm.py": "from qtop_py.plugins.slurm import SlurmBatchSystem\n",
    "tests/test_poll_policy.py": "from qtop_py.schedulers import collector, registry\n",
    "tests/test_configuration.py": "parse(ROOT / 'qtopconf.yaml')\n",
    "tests/test_other.py": "from qtop_py.schedulers import registry\n",
}


def test_a_module_maps_to_its_namesake_and_its_importers():
    assert covering_tests(["qtop_py/schedulers/collector.py"], TESTS) == ["tests/test_collector.py", "tests/test_poll_policy.py"]
    assert covering_tests(["qtop_py/plugins/slurm.py"], TESTS) == ["tests/plugins/test_slurm.py"]


def test_a_test_runs_itself_and_other_files_map_by_name():
    assert covering_tests(["tests/test_other.py", "qtopconf.yaml"], TESTS) == ["tests/test_configuration.py", "tests/test_other.py"]
    assert covering_tests(["docs/unrelated.md"], TESTS) == []
