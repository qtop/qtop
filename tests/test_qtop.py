##
## qtop is a tool to monitor queuing systems - https://github.com/qtop/qtop
##
## Copyright (c) 2016 Fotis Georgatos
## Copyright (c) 2016 Sotiris Fragkiskos
## Copyright (c) 2023 Hewlett Packard Enterprise Development LP
## Copyright (c) 2026 Jacob Hatchett
##
## SPDX-License-Identifier: MIT
##

import datetime
import logging
import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from mvu_support import explicit_model

from qtop_py import configuration, mvu_query
from qtop_py import core_yaml_parser as yaml_parser
from qtop_py import qtop as qtop_module
from qtop_py import utils as qtop_utils
from qtop_py.input_parsing import get_date_obj_from_str
from qtop_py.mvu import MVU_colorize_nodestate, MVU_compress_colored_line
from qtop_py.mvu_query import Cluster, WNFilter, WNOccupancy
from qtop_py.qtop import (
    NoSchedulerFound,
    SchedulerNotSpecified,
    init_dirs,
)
from qtop_py.schedulers import registry
from qtop_py.schedulers.registry import decide_batch_system
from qtop_py.snapshot import JobRow


@pytest.mark.parametrize("config,base", [({}, 0), ({"rem_empty_corelines": 0}, 0), ({"rem_empty_corelines": 2}, 2), ({"rem_empty_corelines": "1"}, 1)])
@pytest.mark.parametrize("remove", [0, 1, 2])
def test_update_config_defaults_missing_coreline_setting(config, base, remove):
    args = SimpleNamespace(OPTION=[], TRANSPOSE=False, REM_EMPTY_CORELINES=remove)
    assert configuration.update_config_with_cmdline_vars(args, dict(config))["rem_empty_corelines"] == base + remove


def test_sort_worker_nodes_uses_named_sort_keys():
    cluster = Cluster.__new__(Cluster)
    cluster.MVU_model = explicit_model()
    cluster.config = {"sorting": {"user_sort": ["sort by all numbers"], "reverse": False}}
    cluster.worker_nodes = [
        {"domainname": "node10", "state": "-", "np": "1", "core_job_map": {}},
        {"domainname": "node2", "state": "-", "np": "1", "core_job_map": {}},
    ]

    assert [node["domainname"] for node in cluster._sort_worker_nodes()] == ["node2", "node10"]


def test_sort_worker_nodes_rejects_custom_python_sorting():
    cluster = Cluster.__new__(Cluster)
    cluster.MVU_model = explicit_model()
    cluster.config = {"sorting": {"user_sort": ["sort by custom definition"], "reverse": False}}
    cluster.worker_nodes = [{"domainname": "node1", "state": "-", "np": "1", "core_job_map": {}}]

    with pytest.raises(ValueError, match="custom Python sorting expressions"):
        cluster._sort_worker_nodes()


def test_a_bug_while_sorting_worker_nodes_is_raised_not_logged_as_bad_input(monkeypatch):
    def typo(*_args):
        raise NameError("name 'undefined' is not defined")  # a bug in qtop, now that sorting has no eval

    monkeypatch.setattr(mvu_query, "re", SimpleNamespace(sub=typo))  # only mvu_query's view of re
    cluster = Cluster.__new__(Cluster)
    cluster.MVU_model = explicit_model()
    cluster.config = {"sorting": {"user_sort": ["sort by all numbers"], "reverse": False}}
    cluster.worker_nodes = [{"domainname": "node2"}, {"domainname": "node10"}]

    with pytest.raises(NameError, match="undefined"):
        cluster._sort_worker_nodes()


def test_scheduler_autodetection_skips_demo_and_missing_commands(monkeypatch):
    available = {"echo": "/bin/echo", "qhost": "/usr/bin/qhost"}
    monkeypatch.setattr(registry.shutil, "which", available.get)
    config = {"signature_commands": {"demo": "echo", "pbs": "pbsnodes", "sge": "qhost"}}

    assert registry.auto_get_avail_batch_system(config, registry.discover_qtop_batch_systems()) == "sge"


def test_scheduler_autodetection_fails_when_only_demo_is_available(monkeypatch):
    monkeypatch.setattr(registry.shutil, "which", lambda command: "/bin/echo" if command == "echo" else None)
    config = {"signature_commands": {"demo": "echo", "pbs": "pbsnodes"}}

    with pytest.raises(SchedulerNotSpecified):
        registry.auto_get_avail_batch_system(config, registry.discover_qtop_batch_systems())


def test_scheduler_autodetection_follows_the_configured_detection_order(monkeypatch):
    """qtopconf.yaml puts Slurm before PBS (Slurm's torque wrappers install pbsnodes); unlisted backends follow."""
    config = configuration.with_backend_defaults(yaml_parser.parse(str(Path(__file__).resolve().parents[1] / "qtopconf.yaml")))
    available = {"pbsnodes": "/usr/bin/pbsnodes", "qacct": "/usr/bin/qacct", "sinfo": "/usr/bin/sinfo", "flux": "/usr/bin/flux"}
    monkeypatch.setattr(registry.shutil, "which", available.get)
    systems = registry.discover_qtop_batch_systems()

    assert config["detection_order"][:3] == ["slurm", "slurm_json", "pbs"] and config["detection_order"][-1] == "flux"
    assert registry.auto_get_avail_batch_system(config, systems) == "slurm"
    configuration.merge_layer(config, {"detection_order": ["flux", "sge"]})  # a layer replaces the whole list
    assert registry.auto_get_avail_batch_system(config, systems) == "flux"
    configuration.merge_layer(config, {"detection_order": ["oar"]})  # listed but absent; the rest in configuration order
    assert registry.auto_get_avail_batch_system(config, systems) == next(name for name, command in config["signature_commands"].items() if command in available)


def test_experimental_features_require_explicit_opt_in(capsys):
    with pytest.raises(SystemExit) as exc_info:
        qtop_module.require_experimental_opt_in(SimpleNamespace(ANONYMIZE=False, WEB=True, EXPERIMENTAL=False))

    assert exc_info.value.code == 1
    assert "The web interface" in capsys.readouterr().out


def test_anonymization_is_no_longer_experimental():  # qtop/qtop#548
    assert qtop_module.require_experimental_opt_in(SimpleNamespace(ANONYMIZE=True, WEB=False, EXPERIMENTAL=False)) is None


def test_experimental_features_accept_explicit_opt_in():
    args = SimpleNamespace(ANONYMIZE=True, WEB=True, EXPERIMENTAL=True)

    assert qtop_module.require_experimental_opt_in(args) is None


def test_node_state_colorization_returns_new_nodes_without_mutating_input():
    worker_nodes = [
        {
            "domainname": "node1",
            "state": "-X",
            "qname": [qtop_utils.ColorStr("batch", color="green")],
            "core_job_map": {},
        }
    ]

    result = MVU_colorize_nodestate(
        worker_nodes,
        {"-X": "red"},
    )

    assert result is not worker_nodes
    assert result[0] is not worker_nodes[0]
    assert worker_nodes[0]["state"] == "-X"
    assert result[0]["qname"] is worker_nodes[0]["qname"]
    assert [str(state) for state in result[0]["state"]] == ["-", "X"]
    assert [state.color for state in result[0]["state"]] == ["red", "red"]


def test_color_str_iteration_matches_string_and_is_repeatable():
    colored = qtop_utils.ColorStr("abc", color="Blue")

    assert list(colored) == ["a", "b", "c"]
    assert list(colored) == ["a", "b", "c"]


@pytest.mark.parametrize(
    "domain_name, match",
    (
        ("lrms123", "lrms123"),
        ("td123.pic.es", "td123"),
        ("gridmon.ucc.ie", "gridmon"),
        ("gridmon.cs.tcd.ie", "gridmon"),
        ("wn123.grid.ucc.ie", "wn123"),
        ("lcg123.gridpp.rl.ac.uk", "lcg123"),
        ("compute-123-123", "compute-123-123"),
        ("wn-hp-123.egi.local", "wn-hp-123"),
        ("woinic-123.egi.local", "woinic-123"),
        ("wn123-ara.bifi.unizar.es", "wn123-ara"),
        ("c123-123-123.gridka.de", "c123-123-123"),
        ("n123-iep-grid.saske.sk", "n123-iep-grid"),
    ),
)
def test_re_node(domain_name, match):
    re_node = r"([A-Za-z0-9-]+)(?=\.|$)"
    m = re.search(re_node, domain_name)
    try:
        assert m.group(0) == match
    except AttributeError:
        pytest.fail("node name did not match")


@pytest.mark.parametrize(
    "domain_name, number",
    (
        ("wn067.grid.cs.tcd.ie", 67),
        ("gridmon.cs.tcs.ie", -1),
        ("wn003.cs.tcs.ie", 3),
        ("wn01-03-003.cs.tcs.ie", 103003),
    ),
)
def test_batch_nodes_sorting(domain_name, number):
    domain_name = domain_name.split(".", 1)[0]
    assert int(re.sub(r"[A-Za-z_-]+", "", domain_name) or -1) == number


def test_init_dirs_uses_parent_when_source_is_a_file(tmp_path, monkeypatch):
    source_file = tmp_path / "sinfo.txt"
    source_file.write_text("node01|debug|idle|8\n", encoding="utf-8")
    changed_to = []
    args = SimpleNamespace(SOURCEDIR=str(source_file))
    monkeypatch.setattr(qtop_module.os, "chdir", changed_to.append)

    result = init_dirs(args, str(tmp_path / "fallback"))

    assert result.SOURCEDIR == str(tmp_path)
    assert result.workdir == str(tmp_path)
    assert changed_to == [str(tmp_path)]


def test_compress_colored_line_groups_adjacent_colors_and_accepts_empty_input():
    red = "\x1b[31m"
    blue = "\x1b[34m"
    reset = "\x1b[0;m"

    assert MVU_compress_colored_line("") == ""
    assert MVU_compress_colored_line("dn0foo|0350__####|-|tu |") == "dn0foo|0350__####|-|tu |"
    assert MVU_compress_colored_line(red + "A" + reset + red + "B" + reset + blue + "C" + reset) == red + "AB" + reset + blue + "C" + reset


def test_compress_colored_line_resets_only_coloured_runs():
    """-T core lines end in an uncoloured =Cpu0 label, which once got a reset of its own."""
    red, reset = "\x1b[1;31m", "\x1b[0;m"
    assert MVU_compress_colored_line(red + "2" + reset + red + "2" + reset + "=Cpu0") == red + "22" + reset + "=Cpu0"
    assert MVU_compress_colored_line("label: " + red + "301" + reset + red + "4" + reset + " tail") == "label: " + red + "3014" + reset + " tail"


def test_transposed_matrix_output_closes_only_the_colours_it_opens(tmp_path):
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, HOME=str(tmp_path), COLUMNS="160")
    env.pop("QTOP_SCHEDULER", None)
    sample = root / "tests/plugins/slurm_samples/rack_draining"
    command = [sys.executable, "-m", "qtop_py.qtop", "-b", "slurm", "-s", str(sample), "-T", "-c", "ON", "-o", "savepath=" + str(tmp_path / "out")]
    result = subprocess.run(command, cwd=str(root), env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    assert result.returncode == 0, result.stderr
    assert "=Cpu0" in result.stdout and "=Cpu0\x1b[0;m" not in result.stdout
    codes = re.findall(r"\x1b\[([0-9;]*)m", result.stdout)
    assert codes.count("0;") == len(codes) - codes.count("0;")  # every reset closes one opened colour


def test_normalize_config_returns_a_runtime_copy():
    raw_config = {
        "possible_ids": "01",
        "transpose_wn_matrices": "False",
        "fill_with_user_firstletter": "True",
        "faster_xml_parsing": "False",
        "vertical_separator_every_X_columns": "5",
        "overwrite_sample_file": "False",
        "sorting": {"reverse": "True"},
        "vertical_separator": "'|'",
        "workernodes_matrix": [{"wn id lines": {"alt_label_colors": ["White, Blue_L"], "user_cut_matrix_width": "12"}}],
    }

    normalized = configuration.normalize_config(raw_config)

    assert raw_config["possible_ids"] == "01"
    assert raw_config["sorting"]["reverse"] == "True"
    assert normalized["possible_ids"] == ["0", "1"]
    assert normalized["sorting"]["reverse"] is True
    assert normalized["ALT_LABEL_COLORS"] == ["White", "Blue_L"]
    assert normalized["SEPARATOR"] == "|"
    assert normalized["USER_CUT_MATRIX_WIDTH"] == 12


@pytest.fixture
def config():
    return {}


@pytest.mark.parametrize(
    "cmdline_switch, env_var, config_file_batch_option, returned_scheduler",
    (
        (None, None, "sge", "sge"),
        (None, "oar", "sge", "oar"),
        ("sge", None, None, "sge"),
        ("oar", None, "sge", "oar"),
        ("sge", None, "auto", "sge"),
        ("sge", "auto", None, "sge"),
        ("oar", "pbs", "sge", "oar"),
    ),
)
def test_get_selected_batch_system(cmdline_switch, env_var, config_file_batch_option, returned_scheduler, config):
    schedulers = ["sge", "oar", "pbs"]
    available_batch_systems = {name: qtop_module.scheduler_backend(name) for name in schedulers}
    assert (
        decide_batch_system(
            cmdline_switch,
            env_var,
            config_file_batch_option,
            schedulers,
            available_batch_systems,
            config,
        )
        == returned_scheduler
    )


@pytest.mark.parametrize(
    "cmdline_switch, env_var, config_file_batch_option, returned_scheduler",
    (
        ("auto", None, "sge", "should_raise_SchedulerNotSpecified"),
        ("auto", "pbs", "sge", "should_raise_SchedulerNotSpecified"),
        (None, "auto", "sge", "should_raise_SchedulerNotSpecified"),
        (None, None, "auto", "should_raise_SchedulerNotSpecified"),
    ),
)
def test_get_selected_batch_system_raises_scheduler_not_specified(
    cmdline_switch,
    env_var,
    config_file_batch_option,
    returned_scheduler,
    config,
):
    schedulers = ["sge", "oar", "pbs"]
    available_batch_systems = {name: qtop_module.scheduler_backend(name) for name in schedulers}
    config = {"signature_commands": {"pbs": "pbsnodes", "oar": "oarnodes", "sge": "qhost", "demo": "echo"}}

    with pytest.raises(SchedulerNotSpecified):
        decide_batch_system(
            cmdline_switch,
            env_var,
            config_file_batch_option,
            schedulers,
            available_batch_systems,
            config,
        )


@pytest.mark.parametrize(
    "cmdline_switch, env_var, config_file_batch_option, returned_scheduler",
    (
        (None, None, None, "should_raise_NoSchedulerFound"),
        (None, None, "NotAScheduler", "should_raise_NoSchedulerFound"),
    ),
)
def test_get_selected_batch_system_raises_no_scheduler_found(
    cmdline_switch,
    env_var,
    config_file_batch_option,
    returned_scheduler,
    config,
):
    schedulers = ["sge", "oar", "pbs"]
    available_batch_systems = {name: qtop_module.scheduler_backend(name) for name in schedulers}
    with pytest.raises(NoSchedulerFound):
        decide_batch_system(
            cmdline_switch,
            env_var,
            config_file_batch_option,
            schedulers,
            available_batch_systems,
            config,
        )


@pytest.mark.parametrize(
    "s, now, day_meant",
    (
        (
            "21:00",
            datetime.datetime(year=2016, month=11, day=20, hour=1, minute=10, second=0),
            datetime.datetime(year=2016, month=11, day=19, hour=20, minute=10, second=0).day,
        ),
        (
            "21:00",
            datetime.datetime(year=2016, month=11, day=20, hour=22, minute=10, second=0),
            datetime.datetime(year=2016, month=11, day=20, hour=20, minute=10, second=0).day,
        ),
    ),
)
def test_get_date_obj_from_str(s, now, day_meant):
    """
    Two cases:
    at 01:00 in the morning, the user inputs 21:00 (the previous day is implied)
    at 22:10 at night, the user inputs again 21:00 (the same day is implied)
    """
    assert get_date_obj_from_str(s, now).day == day_meant


@pytest.mark.parametrize(
    "now,expected",
    (
        ((2026, 11, 1, 1), (2026, 10, 31, 21)),
        ((2027, 1, 1, 1), (2026, 12, 31, 21)),
        ((2028, 3, 1, 1), (2028, 2, 29, 21)),
        ((2026, 3, 1, 1), (2026, 2, 28, 21)),
        ((2026, 11, 1, 22), (2026, 11, 1, 21)),
    ),
)
def test_short_replay_time_handles_calendar_boundaries(now, expected):
    assert get_date_obj_from_str("2100", datetime.datetime(*now)) == datetime.datetime(*expected)


@pytest.mark.parametrize("value, expected", (("11-18T18:23", (2028, 11, 18, 18, 23)), ("0229T1200", (2028, 2, 29, 12, 0))))
def test_month_day_replay_time_implies_the_current_year(value, expected):
    """Leap day included: parsing without the year used 1900, which has no 29 February."""
    assert get_date_obj_from_str(value, datetime.datetime(2028, 12, 1, 9)) == datetime.datetime(*expected)


@pytest.mark.parametrize("dynamic", [False, True])
@pytest.mark.parametrize(
    "rule, expected",
    [
        ({"include_name_patterns": ["^node03$"]}, ["node03"]),
        ({"exclude_name_patterns": ["^N/A$"]}, ["node01", "node03"]),
    ],
)
def test_node_filters_enable_compact_mapping(dynamic, rule, expected):
    nodes = [{"domainname": name, "state": [qtop_utils.ColorStr("-")], "np": 2, "core_job_map": {0: job}} for name, job in [("node01", "100"), ("node03", "200")]]
    config = {
        "filtering": [] if dynamic else [rule],
        "sorting": {},
        "remapping": [],
        "percentage": 0.8,
        "exotic_starting_wn_nr": 9000,
        "workernodes_matrix": [{"wn id lines": {"max_len": 0}}],
    }
    snapshot = SimpleNamespace(jobs_dict={}, queues_dict={}, total_running_jobs=2, total_queued_jobs=0)
    args = SimpleNamespace(ANONYMIZE=False, BLINDREMAP=False)

    model = explicit_model(config, args, display_overrides={"filtering": [rule]} if dynamic else {})
    cluster = Cluster(snapshot, nodes, WNFilter, config, args, MVU_model=model)

    assert cluster.remap is True
    assert not hasattr(args, "REMAP")
    assert [node["domainname"] for node in cluster.workernode_dict.values()] == expected
    assert cluster.total_wn == cluster.available_wn == len(expected)
    assert cluster.working_cores == len(expected)
    assert cluster.total_cores == 2 * len(expected)


@pytest.mark.parametrize("filters", [None, [], [{}]])
def test_empty_dynamic_filters_do_not_force_remapping(filters):
    cluster = Cluster.__new__(Cluster)
    cluster.MVU_model = explicit_model(display_overrides={"filtering": filters})
    cluster.config = {"filtering": [{"include_name_patterns": ["node"]}], "percentage": 0.8, "exotic_starting_wn_nr": 9000}
    cluster.args = SimpleNamespace(BLINDREMAP=False)
    cluster.total_wn = 2
    cluster.workernode_list = [1, 3]
    cluster.offdown_nodes = 0

    assert cluster.decide_remapping(["01", "03"], {"node"}) is False


@pytest.mark.parametrize("value", ["", "abc", "12345", "20260101T1200"])
def test_unsupported_date_formats_raise_value_error(value):
    with pytest.raises(ValueError, match="datetime format provided is incorrect"):
        get_date_obj_from_str(value, datetime.datetime(2026, 10, 25, 12))


@pytest.mark.parametrize("verbose, expected", [(None, logging.WARNING), (0, logging.WARNING), (-1, logging.WARNING), (1, logging.INFO), (2, logging.DEBUG), (3, logging.DEBUG)])
def test_init_logging_sets_file_level(tmp_path, monkeypatch, verbose, expected):
    monkeypatch.setattr(qtop_utils, "QTOP_LOGFILE", str(tmp_path / "qtop.log"))
    logger = logging.getLogger()
    old_handlers = list(logger.handlers)
    old_level, old_disabled = logger.level, logger.disabled
    try:
        qtop_utils.init_logging(SimpleNamespace(verbose=verbose, DEBUG=False))
        added = [handler for handler in logger.handlers if handler not in old_handlers]
        assert next(handler for handler in added if isinstance(handler, logging.FileHandler)).level == expected
    finally:
        for handler in list(logger.handlers):
            if handler not in old_handlers:
                logger.removeHandler(handler)
                handler.close()
        logger.setLevel(old_level)
        logger.disabled = old_disabled


@pytest.mark.parametrize(
    "tty, env, expected",
    [
        (True, {}, "ON"),
        (False, {}, "OFF"),
        (True, {"NO_COLOR": "1"}, "OFF"),
        (True, {"NO_COLOR": ""}, "ON"),
        (True, {"NO_COLOR": "1", "QTOP_COLOR": "ON"}, "ON"),
        (False, {"QTOP_COLOR": "ON"}, "ON"),
    ],
)
def test_color_auto_honours_no_color_and_qtop_color(monkeypatch, tty, env, expected):
    for name in ("NO_COLOR", "QTOP_COLOR"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(sys, "stdout", SimpleNamespace(isatty=lambda: tty))
    args, _ = qtop_module.process_args(SimpleNamespace(COLOR="AUTO", FORCE_NAMES=False))
    assert args.COLOR == expected


def test_python_dash_m_qtop_py_runs_the_cli():
    root = Path(__file__).resolve().parents[1]
    env = {name: value for name, value in os.environ.items() if name != "PYTHONPATH"}
    output = subprocess.run([sys.executable, "-m", "qtop_py", "--version"], cwd=str(root), env=env, stdout=subprocess.PIPE, check=True)
    assert ("qtop current version: " + qtop_module.__version__).encode() in output.stdout


def test_cluster_node_views_are_built_once_without_touching_the_input_nodes():
    nodes = [{"domainname": "wn0%d.site" % index, "state": [qtop_utils.ColorStr("-")], "np": 2, "core_job_map": cores} for index, cores in ((1, {"0": "7"}), (3, {}))]
    config = {
        "filtering": [],
        "sorting": {},
        "remapping": [{"^wn": "node"}],
        "percentage": 0.8,
        "exotic_starting_wn_nr": 9000,
        "workernodes_matrix": [{"wn id lines": {"max_len": 0}}],
    }
    snapshot = SimpleNamespace(jobs_dict={"7": JobRow("alice", "R", "batch")}, queues_dict={}, total_running_jobs=1, total_queued_jobs=0)
    args = SimpleNamespace(ANONYMIZE=False, BLINDREMAP=False)
    cluster = Cluster(snapshot, nodes, WNFilter, config, args, MVU_model=explicit_model(config, args))
    assert [(node["host"], node["node_job_set"], node["node_user_set"]) for node in cluster.workernode_dict.values()] == [
        ("node01", {"7"}, {"alice"}),
        ("N/A", set(), set()),
        ("node03", set(), set()),
    ]
    assert all(set(node) == {"domainname", "state", "np", "core_job_map"} for node in nodes)
    assert WNOccupancy.calculate_user_node_use(cluster) == {"alice": 1}


def test_summary_free_counts_nodes_not_state_letters():
    """A node with a free state and a flag letter (e.g. -r) is one free node, so Free never exceeds Total."""
    states = [["-"], ["-", "r"], ["b"]]
    nodes = [{"domainname": "node0%d" % index, "state": [qtop_utils.ColorStr(letter) for letter in state], "np": 2, "core_job_map": {}} for index, state in enumerate(states, 1)]
    config = {"filtering": [], "sorting": {}, "remapping": [], "percentage": 0.8, "exotic_starting_wn_nr": 9000, "workernodes_matrix": [{"wn id lines": {"max_len": 0}}]}
    snapshot = SimpleNamespace(jobs_dict={}, queues_dict={}, total_running_jobs=0, total_queued_jobs=0)
    args = SimpleNamespace(ANONYMIZE=False, BLINDREMAP=False)
    cluster = Cluster(snapshot, nodes, WNFilter, config, args, MVU_model=explicit_model(config, args))
    assert (cluster.total_wn, cluster.available_wn) == (3, 2)
