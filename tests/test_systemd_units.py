## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Tests for contrib/systemd: the timer runs the service, and the service's qtop command line parses."""

import shlex
import sys
from configparser import ConfigParser
from pathlib import Path

from qtop_py import utils

ROOT = Path(__file__).resolve().parents[1]


def unit(name):
    parser = ConfigParser(interpolation=None, strict=True)
    parser.optionxform = str  # systemd keys are case-sensitive
    parser.read_string((ROOT / "contrib/systemd" / name).read_text(encoding="utf-8"))
    return parser


def test_the_timer_runs_the_metrics_service_every_minute():
    timer = unit("qtop-metrics.timer")
    assert timer["Timer"]["OnCalendar"] == "minutely"
    assert timer["Install"]["WantedBy"] == "timers.target"
    assert (ROOT / "contrib/systemd/qtop-metrics.service").is_file()  # a timer starts the service of the same name


def test_the_service_runs_one_quiet_poll_that_writes_metrics_and_logs_under_its_state_directory(monkeypatch):
    service = unit("qtop-metrics.service")["Service"]
    command = shlex.split(service["ExecStart"])
    assert command[0].endswith("/qtop") and service["Type"] == "oneshot"
    monkeypatch.setattr(sys, "argv", ["qtop"] + command[1:])
    args = utils.parse_qtop_cmdline_args()
    assert args.ONLYSAVETOFILE and args.METRICS_OUT.endswith("/textfile_collector/qtop.prom")
    assert service["Environment"] == "XDG_STATE_HOME=/var/lib" and service["StateDirectory"] == "qtop"
