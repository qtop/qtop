## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Fixtures shared across test modules."""

import importlib.util
import itertools
import logging
import sys
from pathlib import Path

import pytest

from qtop_py import core_warnings, qtop, user_details, utils

ROOT = Path(__file__).resolve().parents[1]
MISSING = object()
# Module attributes the retired legacy adapters read via globals(); a run must not bring any of them back.
# Pinned in requirements-ci.txt for every Python (module -> requirement); without one, tests fail far from the cause.
REQUIRED_TOOLS = {"ruff": "ruff", "yaml": "PyYAML", "packaging": "packaging"}
MODULE_STATE = ("QTOPPATH", "HELP_FP", "scheduler", "config", "dynamic_config", "viewport", "user_to_color", "args", "snapshot", "transposed_sections")


def missing_tools():
    """Return the requirements of REQUIRED_TOOLS that are not installed."""
    return [requirement for module, requirement in REQUIRED_TOOLS.items() if importlib.util.find_spec(module) is None]


def pytest_configure(config):
    """Stop before collection, naming the fix, when a pinned tool the tests use is missing."""
    if missing_tools():
        raise pytest.UsageError("not installed: %s; run make ci-deps in the pinned venv, or make agent-check on any OS with uv" % ", ".join(missing_tools()))


def pytest_collection_modifyitems(items):
    """Skip the checkout tests where the files they check are absent, as in the sdist."""
    if not (ROOT / "AGENTS.md").exists():
        for item in items:
            if item.get_closest_marker("checkout"):
                item.add_marker(pytest.mark.skip(reason="needs a full checkout"))


@pytest.fixture(autouse=True)
def fresh_warnings():
    """Each test is a new run: no once-per-run warning has been given yet, no user looked up."""
    core_warnings.reset()
    user_details._REALTIME_DETAILS.clear()


@pytest.fixture(autouse=True)
def no_xdg_dirs(monkeypatch):
    """Tests use qtop's own $HOME/.local/qtop layout, whatever XDG directories the developer has set."""
    for name in ("XDG_CONFIG_HOME", "XDG_STATE_HOME"):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    """Run qtop's CLI inside the test process: runtime(*args) -> (exit code, output directory).

    Always -c OFF -E (and -O unless save_only=False), with HOME, the log and config paths in tmp_path.
    Much cheaper than a subprocess; it asserts that a run leaves qtop's module-level state alone.
    """
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USER", "runtime-test")
    monkeypatch.delenv("QTOP_SCHEDULER", raising=False)
    monkeypatch.delenv("QTOP_COLOR", raising=False)
    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setattr(qtop, "USERPATH", str(home / ".local/qtop"))
    monkeypatch.setattr(qtop, "SYSTEMCONFDIR", str(tmp_path / "etc"))
    log = str(tmp_path / "logs/qtop.log")
    monkeypatch.setattr(utils, "QTOP_LOGFILE", log)
    sequence = itertools.count()
    views = []  # every MVU_query result, so tests can inspect the derived cluster
    real_query = qtop.MVU_query
    monkeypatch.setattr(qtop, "MVU_query", lambda model: views.append(real_query(model)) or views[-1])

    def run(*arguments, save_only=True):
        output = tmp_path / ("output-%s" % next(sequence))
        output.mkdir()
        monkeypatch.chdir(ROOT)
        monkeypatch.setattr(sys, "argv", ["qtop", "-c", "OFF", "-E"] + (["-O"] if save_only else []) + list(arguments) + ["-o", "savepath=" + str(output)])
        logger = logging.getLogger()
        handlers = logger.handlers[:]
        level, disabled = logger.level, logger.disabled
        before = {name: vars(qtop).get(name, MISSING) for name in MODULE_STATE}
        try:
            return qtop.cli_main(), output
        finally:
            assert {name: vars(qtop).get(name, MISSING) for name in MODULE_STATE} == before, "main() changed module-level state"
            for handler in logger.handlers[:]:
                if handler not in handlers:
                    logger.removeHandler(handler)
                    handler.close()
            logger.setLevel(level)
            logger.disabled = disabled

    run.views = views
    return run
