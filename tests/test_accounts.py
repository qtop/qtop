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

import os
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from mvu_support import explicit_model

from qtop_py import configuration, user_details
from qtop_py import qtop as qtop_module
from qtop_py import utils as qtop_utils
from qtop_py.colormap import color_to_code
from qtop_py.constants import SYMBOL_LONG_TAIL_USER, SYMBOL_UNKNOWN_NODE_STATE
from qtop_py.core_errors import JobNotFound
from qtop_py.input_parsing import extract_regex_detail
from qtop_py.mvu_query import WNOccupancy
from qtop_py.ui import mvu_view

SYMBOL_NON_EXISTENT_NODE = "#"


SYMBOL_SEPARATOR = "|"


SYMBOL_UNUSED_CORE = "_"


SYMBOL_POSSIBLE_IDS_WITH_RESERVED = [
    "0",
    SYMBOL_NON_EXISTENT_NODE,
    SYMBOL_UNUSED_CORE,
    SYMBOL_LONG_TAIL_USER,
    SYMBOL_UNKNOWN_NODE_STATE,
    "1",
    SYMBOL_SEPARATOR,
]


def user_symbol_config(fill_with_user_firstletter=None, possible_ids=None):
    config = {
        "non_existent_node_symbol": SYMBOL_NON_EXISTENT_NODE,
        "SEPARATOR": SYMBOL_SEPARATOR,
    }
    if fill_with_user_firstletter is not None:
        config["fill_with_user_firstletter"] = fill_with_user_firstletter
    if possible_ids is not None:
        config["possible_ids"] = possible_ids
    return config


def test_create_job_counts():  # user_names, job_states, state_abbrevs
    user_names = ["sotiris", "kostas", "yannis", "petros"]
    state_abbrevs = {"C": "cancelled_of_user", "E": "exiting_of_user", "r": "running_of_user"}
    job_states = ["r", "E", "r", "C"]

    class Snapshot(object):
        jobs_dict = {}

    snapshot = Snapshot()

    wns_occupancy = WNOccupancy(None, None, snapshot, None, MVU_model=explicit_model())
    assert wns_occupancy._create_user_job_counts(user_names, job_states, state_abbrevs) == {
        "cancelled_of_user": {"sotiris": 0, "kostas": 0, "yannis": 0, "petros": 1},
        "exiting_of_user": {"sotiris": 0, "kostas": 1, "yannis": 0, "petros": 0},
        "running_of_user": {"sotiris": 1, "kostas": 0, "yannis": 1, "petros": 0},
    }


def test_create_user_job_counts_raises_jobnotfound():  # user_names, job_states, state_abbrevs
    user_names = ["sotiris", "kostas", "yannis", "petros"]
    state_abbrevs = {"C": "cancelled_of_user", "E": "exiting_of_user", "r": "running_of_user"}
    job_states = ["r", "E", "x", "C"]

    class Snapshot(object):
        jobs_dict = {}

    snapshot = Snapshot()
    wns_occupancy = WNOccupancy(None, None, snapshot, None, MVU_model=explicit_model())
    with pytest.raises(JobNotFound):
        wns_occupancy._create_user_job_counts(user_names, job_states, state_abbrevs)


@pytest.mark.parametrize("switches, shown", (([], True), (["-4"], False), (["--noaccounttotals"], False), (["--accounttotals"], True)))
def test_account_totals_are_shown_unless_hidden_with_4(monkeypatch, switches, shown):
    monkeypatch.setattr(sys, "argv", ["qtop"] + switches)

    args = qtop_utils.parse_qtop_cmdline_args()

    assert args.SHOW_ACCOUNT_TOTALS is shown


def test_display_account_totals_is_separate_from_user_rows(monkeypatch, capsys):
    class Args(object):
        COLOR = "OFF"
        CLASSIC = False
        SHOW_ACCOUNT_TOTALS = True

    class WNSOccupancy(object):
        account_jobs_table = [
            ["0", 2, 3, 5, "alice", 1],
            ["1", 4, 0, 4, "bob", 2],
        ]
        nodes_in_use = 2  # alice's node is one of bob's two
        user_color_patterns = {
            "0": "account_not_colored",
            "1": "account_not_colored",
        }

    args = Args()
    config = {"SEPARATOR": "|"}
    wns_occupancy = WNSOccupancy()
    display = mvu_view.TextDisplay(None, config, None, wns_occupancy, None, args, MVU_model=explicit_model(config, args))

    display.display_user_accounts_pool_mappings(wns_occupancy)
    assert "[ T] Totals" not in capsys.readouterr().out
    display.display_account_totals()
    output = capsys.readouterr().out
    assert "Account totals" in output
    assert "[ T] Totals" in output
    assert "|   9      6      3      0 |" in output
    assert "|     2 |" in output  # distinct nodes, not the 1 + 2 per-user sum


@pytest.mark.parametrize("realtime", [False, True])
@pytest.mark.parametrize("value", [None, "", " \t", False, 0])
def test_missing_user_details_command_is_optional(monkeypatch, caplog, realtime, value):
    key = "user_details_realtime" if realtime else "user_details_cache"
    info = {"field_to_use": 5}
    if value is not None:
        info[key] = value
    options = SimpleNamespace(GET_GECOS=True)
    config = {"extract_info": info}
    monkeypatch.setattr(qtop_module.subprocess, "Popen", lambda *args, **kwargs: pytest.fail("No command should run"))
    assert user_details.get_detail_of_name([], config, options) == {}
    assert "user_details_realtime" in caplog.text  # an empty cache command falls back to the real-time one


@pytest.mark.parametrize("realtime", [False, True])
def test_configured_user_details_command_still_returns_details(tmp_path, monkeypatch, realtime):
    key = "user_details_realtime" if realtime else "user_details_cache"
    command = "getent passwd %s" if realtime else "cat $HOME/passwd"
    calls = []
    process = SimpleNamespace(returncode=0, communicate=lambda *args, **kwargs: ("alice:x:1000:1000:Alice Example:/home/alice:/bin/sh\n", ""))
    (tmp_path / "passwd").write_text("")  # the cache is read only if it exists
    monkeypatch.setenv("HOME", str(tmp_path))
    options = SimpleNamespace(GET_GECOS=True)
    config = {"extract_info": {key: command}}
    monkeypatch.setattr(qtop_module.subprocess, "Popen", lambda command, **kwargs: calls.append(command) or process)
    monkeypatch.setattr(user_details, "communicate_with_timeout", lambda *args: (b"alice:x:1000:1000:Alice Example:/home/alice:/bin/sh\n", b""))
    assert user_details.get_detail_of_name([["0", 1, 0, 1, "alice", 1]], config, options) == {"alice": "Alice Example"}
    assert calls == [["getent", "passwd", "alice"] if realtime else ["cat", str(tmp_path / "passwd")]]


@pytest.mark.parametrize("realtime", [False, True])
def test_unavailable_user_details_command_is_optional(monkeypatch, caplog, realtime):
    key = "user_details_realtime" if realtime else "user_details_cache"
    config = {"extract_info": {key: "missing-command %s" if realtime else "missing-command"}}
    options = SimpleNamespace(GET_GECOS=True)

    def unavailable(*args, **kwargs):
        raise FileNotFoundError("executable not found")

    monkeypatch.setattr(qtop_module.subprocess, "Popen", unavailable)
    assert user_details.get_detail_of_name([["0", 1, 0, 1, "alice", 1]], config, options) == {}
    assert key in caplog.text
    assert "missing-command" in caplog.text


def test_display_user_accounts_pool_mappings_hides_totals_by_default(monkeypatch, capsys):
    class Args(object):
        COLOR = "OFF"
        CLASSIC = False
        SHOW_ACCOUNT_TOTALS = False

    class WNSOccupancy(object):
        account_jobs_table = [
            ["0", 2, 3, 5, "alice", 1],
            ["1", 4, 0, 4, "bob", 2],
        ]
        user_color_patterns = {
            "0": "account_not_colored",
            "1": "account_not_colored",
        }

    args = Args()
    config = {"SEPARATOR": "|"}
    wns_occupancy = WNSOccupancy()
    display = mvu_view.TextDisplay(None, config, None, wns_occupancy, None, args, MVU_model=explicit_model(config, args))

    display.display_user_accounts_pool_mappings(wns_occupancy)

    output = capsys.readouterr().out
    assert "alice" in output
    assert "[ T] Totals" not in output


def test_display_user_accounts_can_show_primary_groups(monkeypatch, capsys):
    args = SimpleNamespace(COLOR="OFF", CLASSIC=False, SHOW_ACCOUNT_TOTALS=False, SHOW_GROUPS=True)
    occupancy = SimpleNamespace(
        account_jobs_table=[["0", 2, 3, 5, "alice", 1]],
        user_color_patterns={"0": "account_not_colored"},
    )
    config = {"SEPARATOR": "|"}
    monkeypatch.setattr(user_details, "get_primary_group_names", lambda table: {"alice": "research"})
    model = explicit_model(config, args)
    user_details.MVU_resolve_user_details(model, occupancy, force=True)

    mvu_view.TextDisplay(None, config, None, occupancy, None, args, MVU_model=model).display_user_accounts_pool_mappings(occupancy)

    output = capsys.readouterr().out
    assert "primary group" in output
    assert "research" in output


@pytest.mark.parametrize("color", ["White", "Gray2BG", "Red_LOnGrayBG", "reset", "unknown"])
@pytest.mark.parametrize("mode", ["ON", "OFF"])
@pytest.mark.parametrize("groups", [None, {"alice": "research"}])
def test_account_row_colors_preserve_visible_alignment(monkeypatch, capsys, color, mode, groups):
    args = SimpleNamespace(COLOR=mode)
    config = {"SEPARATOR": "|"}
    monkeypatch.setitem(color_to_code, "Gray2BG", ";47")
    display = mvu_view.TextDisplay(None, config, None, None, None, args, MVU_model=explicit_model(config, args, user_to_color={"user": color}))
    line = ["0", 2, 3, 5, "alice", 1]
    display.display_account_jobs_line(line, "user", {"alice": "Alice"}, groups)
    rendered = capsys.readouterr().out
    args.COLOR = "OFF"
    display.display_account_jobs_line(line, "user", {"alice": "Alice"}, groups)
    plain = capsys.readouterr().out
    assert re.sub(r"\x1b\[[0-9;]*m", "", rendered) == plain


@pytest.mark.parametrize("mode", ["ON", "OFF"])
def test_a_long_account_name_widens_the_column_instead_of_shifting_its_row(capsys, mode):
    args = SimpleNamespace(COLOR=mode, CLASSIC=False)
    config = {"SEPARATOR": "|"}
    display = mvu_view.TextDisplay(None, config, None, None, None, args, MVU_model=explicit_model(config, args))
    table = [["0", 1, 0, 1, "a_very_long_username_01", 1], ["1", 0, 1, 1, "carol", 0]]
    width = display.account_width(table)
    display.display_account_table_header(width)
    for line in table:
        display.display_account_jobs_line(line, "account_not_colored", {}, account_width=width)
    rows = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out).splitlines()
    assert width == 23 and len({row.index("|") for row in rows}) == 1 and "a_very_long_username_01|" in rows[1]
    assert display.account_width([["0", 1, 0, 1, "carol", 1]]) == 18  # short names keep the classic width


def test_strict_check_counts_unique_jobs_across_slots_nodes_and_shared_resources():
    nodes = [
        {"core_job_map": {0: "101", 1: "101"}, "oar_job_ids": ["101", "102"]},
        {"core_job_map": {0: "101", 1: "103", 2: "?"}},
    ]
    assert WNOccupancy._count_jobs_strict(nodes) == 3
    arrays = [{"core_job_map": {0: "42[1]", 1: "42[2]"}}]
    assert WNOccupancy._count_jobs_strict(arrays, {"42"}) == 1
    assert WNOccupancy._count_jobs_strict(arrays, {"42[1]", "42[2]"}) == 2
    snapshot = SimpleNamespace(worker_nodes=nodes, jobs_dict={"101": SimpleNamespace(job_state="R"), "102": SimpleNamespace(job_state="R"), "103": SimpleNamespace(job_state="F")})
    config = {"state_abbreviations": {"oar": {"R": "running_of_user", "F": "Finishing"}}}
    occupancy = SimpleNamespace(snapshot=snapshot, config=config, MVU_model=explicit_model(config, scheduler="oar"))
    assert WNOccupancy.MVU_check_jobs(occupancy, SimpleNamespace(total_running_jobs=2)) is None
    assert "Counted jobs (2)" in WNOccupancy.MVU_check_jobs(occupancy, SimpleNamespace(total_running_jobs=3))
    snapshot.jobs_dict = {"101": SimpleNamespace(job_state="r"), "102": SimpleNamespace(job_state="Rr"), "103": SimpleNamespace(job_state="s")}
    occupancy.config = {"state_abbreviations": {"sge": {"r": "running_of_user", "Rr": "running_of_user", "s": "suspended_of_user"}}}
    occupancy.MVU_model = explicit_model(occupancy.config, scheduler="sge")
    assert WNOccupancy.MVU_check_jobs(occupancy, SimpleNamespace(total_running_jobs=2)) is None


def test_available_possible_ids_filters_reserved_user_symbols():
    config = user_symbol_config(possible_ids=SYMBOL_POSSIBLE_IDS_WITH_RESERVED)

    assert configuration.available_possible_ids(config) == ["0", "1"]


def test_load_yaml_config_keeps_user_symbol_pool_bounded(tmp_path):
    config, _, _ = configuration.load_yaml_config(
        SimpleNamespace(CONFFILE=None), str(Path(__file__).resolve().parents[1]), str(tmp_path), str(tmp_path / "etc"), str(tmp_path / "user")
    )

    assert config["possible_ids"] == list("0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz")
    assert "}" not in config["possible_ids"]


def test_user_symbols_use_asterisk_for_long_tail_users():
    wns_occupancy = WNOccupancy.__new__(WNOccupancy)
    wns_occupancy.config = user_symbol_config(
        fill_with_user_firstletter=False,
        possible_ids=SYMBOL_POSSIBLE_IDS_WITH_RESERVED[:-1],
    )

    user_lot = [
        ("alice", 4),
        ("bob", 3),
        ("charlie", 2),
        ("dora", 1),
    ]
    user_to_id = wns_occupancy._create_id_for_users(user_lot)

    assert [str(user_to_id[user]) for user, _ in user_lot] == ["0", "1", SYMBOL_LONG_TAIL_USER, SYMBOL_LONG_TAIL_USER]


def test_firstletter_user_symbols_do_not_reuse_reserved_markers():
    wns_occupancy = WNOccupancy.__new__(WNOccupancy)
    wns_occupancy.config = user_symbol_config(fill_with_user_firstletter=True, possible_ids=["0", "1"])

    user_lot = [
        (SYMBOL_UNUSED_CORE + "hidden", 4),
        (SYMBOL_NON_EXISTENT_NODE + "system", 3),
        (SYMBOL_UNKNOWN_NODE_STATE + "unknown", 2),
        (SYMBOL_LONG_TAIL_USER + "wildcard", 1),
        ("alice", 1),
    ]
    user_to_id = wns_occupancy._create_id_for_users(user_lot)

    assert str(user_to_id[SYMBOL_UNUSED_CORE + "hidden"]) == SYMBOL_LONG_TAIL_USER
    assert str(user_to_id[SYMBOL_NON_EXISTENT_NODE + "system"]) == SYMBOL_LONG_TAIL_USER
    assert str(user_to_id[SYMBOL_UNKNOWN_NODE_STATE + "unknown"]) == SYMBOL_LONG_TAIL_USER
    assert str(user_to_id[SYMBOL_LONG_TAIL_USER + "wildcard"]) == SYMBOL_LONG_TAIL_USER
    assert str(user_to_id["alice"]) == "a"


def test_account_jobs_table_preserves_precomputed_user_symbols():
    wns_occupancy = WNOccupancy.__new__(WNOccupancy)
    user_to_id = {
        "overflow": qtop_utils.ColorStr(SYMBOL_LONG_TAIL_USER),
        "alice": qtop_utils.ColorStr("0"),
    }
    account_jobs_table = [
        ["placeholder", 2, 0, 2, "overflow", 1],
        ["placeholder", 1, 0, 1, "alice", 1],
    ]

    account_jobs_table, user_to_id = wns_occupancy._create_account_jobs_table(user_to_id, account_jobs_table)

    assert str(account_jobs_table[0][0]) == SYMBOL_LONG_TAIL_USER
    assert account_jobs_table[0][0].color == "Red_L"
    assert str(account_jobs_table[1][0]) == "0"
    assert account_jobs_table[1][0].color == "Red_L"
    assert str(user_to_id["overflow"]) == SYMBOL_LONG_TAIL_USER


def test_long_tail_symbol_is_not_colored_like_a_single_user():
    wns_occupancy = WNOccupancy.__new__(WNOccupancy)
    wns_occupancy.config = user_symbol_config()
    wns_occupancy.account_jobs_table = [
        [qtop_utils.ColorStr("0"), 1, 0, 1, "alice", 1],
        [qtop_utils.ColorStr(SYMBOL_LONG_TAIL_USER), 1, 0, 1, "overflow", 1],
    ]

    pattern = wns_occupancy.make_pattern_out_of_mapping({"alice": "Red_L"})

    assert pattern["0"] == "alice"
    assert pattern[SYMBOL_LONG_TAIL_USER] == "account_not_colored"
    assert pattern[SYMBOL_NON_EXISTENT_NODE] == SYMBOL_NON_EXISTENT_NODE
    assert pattern[SYMBOL_UNUSED_CORE] == SYMBOL_UNUSED_CORE
    assert pattern[SYMBOL_SEPARATOR] == "account_not_colored"


@pytest.mark.parametrize(
    "regex, field, expected",
    (
        ("re.search('^([^,]*)', field).group(1)", "Alice Example, Room 7", "Alice Example"),
        ('re.search("(R[a-z]+ [0-9]+)", field).group(1)', "Alice Example, Room 7", "Room 7"),
        ("field.split(',')[0]", "Alice", ValueError),  # only re.search(...).group(n) is accepted
        ("re.search('^Bob', field).group(0)", "Alice", ValueError),  # no match
    ),
)
def test_user_detail_regex_expressions(regex, field, expected):
    if expected is ValueError:
        with pytest.raises(ValueError):
            extract_regex_detail(regex, field)
    else:
        assert extract_regex_detail(regex, field) == expected


def test_user_details_apply_the_regex_and_keep_unmatched_fields_whole(monkeypatch, caplog):
    passwd = b"alice:x:1:1:Alice Example, Room 7:/home/alice:/bin/sh\nbob:x:2:2:Bob:/home/bob:/bin/sh\nmalformed\n"
    monkeypatch.setattr(user_details, "start_command", lambda *args, **kwargs: SimpleNamespace(returncode=0))
    monkeypatch.setattr(user_details, "communicate_with_timeout", lambda *args: (passwd, b"getent: partial result\n"))
    config = {"extract_info": {"user_details_cache": "cat passwd", "regex": "re.search('^([^,]*),', field).group(1)"}}
    assert user_details.get_detail_of_name([], config, SimpleNamespace(GET_GECOS=True)) == {"alice": "Alice Example", "bob": "Bob"}
    assert "getent: partial result" in caplog.text


def test_account_details_are_read_only_when_asked(monkeypatch):
    config = {"extract_info": {"user_details_realtime": "getent passwd %s", "user_details_cache": "cat passwd"}}
    monkeypatch.setattr(qtop_module.subprocess, "Popen", lambda *args, **kwargs: pytest.fail("No command should run without -G"))
    assert user_details.get_detail_of_name([["0", 1, 0, 1, "alice", 1]], config, SimpleNamespace(GET_GECOS=False)) == {}


def test_g_prefers_the_cache_file_and_asks_the_directory_once_per_user(tmp_path, monkeypatch):
    cache = tmp_path / "getent_passwd.txt"
    config = {"extract_info": {"user_details_cache": "cat %s" % cache, "user_details_realtime": "getent passwd %s"}}
    calls = []

    def run(command, **kwargs):
        calls.append(command)
        return SimpleNamespace(returncode=0 if command[0] == "cat" else 2)  # getent: 2 = some users unknown

    passwd = b"alice:x:1:1:Alice:/home/alice:/bin/sh\n"
    monkeypatch.setattr(qtop_module.subprocess, "Popen", run)
    monkeypatch.setattr(user_details, "communicate_with_timeout", lambda *args: (passwd, b""))
    table = [["0", 1, 0, 1, "alice", 1], ["1", 1, 0, 1, "bob", 1]]
    options = SimpleNamespace(GET_GECOS=True)
    for _ in range(3):  # a refreshing qtop: no cache file yet, so getent, once for both users
        assert user_details.get_detail_of_name(table, config, options) == {"alice": "Alice"}
    assert calls == [["getent", "passwd", "alice", "bob"]]
    cache.write_bytes(passwd)
    assert user_details.get_detail_of_name(table, config, options) == {"alice": "Alice"}
    assert calls[1:] == [["cat", str(cache)]]  # with a cache file, the directory is not asked


def test_primary_groups_resolve_known_users_and_skip_unknown_ones(monkeypatch, caplog):
    grp, pwd = pytest.importorskip("grp"), pytest.importorskip("pwd")
    me = pwd.getpwuid(os.getuid()).pw_name
    user_details.get_primary_group_name.cache_clear()
    table = [["0", 1, 0, 1, me, 1], ["0", 1, 0, 1, "qtop-no-such-user", 1], ["", 2, 0, 2, "Totals", 2]]
    assert user_details.get_primary_group_names(table) == {me: grp.getgrgid(pwd.getpwnam(me).pw_gid).gr_name}
    assert "qtop-no-such-user" in caplog.text
    user_details.get_primary_group_name.cache_clear()
    monkeypatch.setitem(sys.modules, "grp", None)  # as on Windows: no Unix group database
    assert user_details.get_primary_group_names(table) == {}
    assert "unavailable on this platform" in caplog.text
    user_details.get_primary_group_name.cache_clear()


def test_unknown_scheduler_job_state_preserves_accounting(caplog):
    state_abbrevs = {"R": "running_of_user", "PD": "queued_of_user"}
    occupancy = WNOccupancy.__new__(WNOccupancy)
    occupancy.config = {"state_abbreviations": {"slurm": state_abbrevs}}
    occupancy.MVU_model = explicit_model(occupancy.config, scheduler="slurm")
    users = ["alice", "bob", "alice"]
    counts = occupancy._calculate_user_job_counts(users, ["R", "NEW_STATE", "PD"])
    assert counts["running_of_user"] == {"alice": 1, "bob": 0}
    assert counts["queued_of_user"] == {"alice": 1, "bob": 0}
    assert counts["unknown_of_user"] == {"alice": 0, "bob": 1}
    assert state_abbrevs == {"R": "running_of_user", "PD": "queued_of_user"}
    assert "Unknown job state NEW_STATE" in caplog.text


@pytest.mark.parametrize(
    "firstletter, alphabet, user_ids, expected",
    (
        (False, ["z", "a", "0"], {"alice": "0", "bob": "a", "carol": "z", "zoe": "*", "dave": "*"}, ["carol", "bob", "alice", "dave", "zoe"]),
        (True, ["z", "a", "0"], {"alice": "a", "adam": "a", "bob": "b", "zoe": "*", "dave": "*"}, ["adam", "alice", "bob", "dave", "zoe"]),
        (False, ["0", "1"], {"alice": "0", "adam": "0", "bob": "1", "zoe": "*", "dave": "*"}, ["adam", "alice", "bob", "dave", "zoe"]),
    ),
)
def test_section_three_orders_by_displayed_id_then_username(firstletter, alphabet, user_ids, expected):
    occupancy = WNOccupancy.__new__(WNOccupancy)
    occupancy.config = user_symbol_config(fill_with_user_firstletter=firstletter, possible_ids=alphabet)
    users = list(user_ids)
    # Job counts deliberately disagree with both ID order and username order.
    totals = dict((user, index + 1) for index, user in enumerate(users))
    occupancy.user_machine_use = dict((user, 1) for user in users)
    counts = {"running_of_user": totals, "queued_of_user": dict((user, 0) for user in users)}
    symbols = dict((user, qtop_utils.ColorStr(symbol)) for user, symbol in user_ids.items())
    table = occupancy._create_sort_acct_jobs_table(counts, list(totals.items()), symbols)
    table, symbols = occupancy._create_account_jobs_table(symbols, table)
    assert [row[4] for row in table] == expected
    assert dict((row[4], str(row[0])) for row in table) == user_ids
    assert dict((row[4], row[3]) for row in table) == totals
    assert all(row[0].color == "Red_L" for row in table)
    # Input order cannot override the alphabetical tie-breaker.
    reversed_table = occupancy._create_sort_acct_jobs_table(counts, list(reversed(list(totals.items()))), symbols)
    assert [row[4] for row in reversed_table] == expected


@pytest.mark.parametrize("totals, expected_pattern", (({"alice": 1, "adam": 5}, "alice"), ({"alice": 3, "adam": 3}, "adam")))
def test_shared_firstletter_id_keeps_legacy_color_mapping(totals, expected_pattern):
    occupancy = WNOccupancy.__new__(WNOccupancy)
    occupancy.config = user_symbol_config(fill_with_user_firstletter=True, possible_ids=["0", "1"])
    occupancy.user_machine_use = dict((user, 1) for user in totals)
    counts = {"running_of_user": totals, "queued_of_user": dict((user, 0) for user in totals)}
    symbols = occupancy._create_id_for_users(list(totals.items()))
    occupancy.account_jobs_table = occupancy._create_sort_acct_jobs_table(counts, list(totals.items()), symbols)
    assert [row[4] for row in occupancy.account_jobs_table] == ["adam", "alice"]
    patterns = occupancy.make_pattern_out_of_mapping({"alice": "Green", "adam": "Blue"})
    assert patterns["a"] == expected_pattern
    assert all(str(symbol) == "a" for symbol in symbols.values())


@pytest.mark.parametrize("failure", ["timeout", "exit", "quoting"])
def test_user_details_failures_are_optional_and_processes_reaped(tmp_path, monkeypatch, caplog, failure):
    import shlex
    import time

    script = tmp_path / "user lookup.py"
    script.write_text(
        "import sys, time\n"
        + ("time.sleep(10)\n" if failure == "timeout" else "print('alice:x:1:1:Partial Name:/home/alice:/bin/sh')\nprint('lookup unavailable', file=sys.stderr)\nsys.exit(7)\n")
    )
    command = " ".join(shlex.quote(value) for value in (sys.executable, str(script))) if failure != "quoting" else "unterminated '"
    options = SimpleNamespace(GET_GECOS=True)
    config = {"extract_info": {"user_details_cache": command}, "scheduler_command_timeout": 1}  # 0.2 s flaked under parallel load
    processes = []
    popen = qtop_module.subprocess.Popen

    def track(*args, **kwargs):
        process = popen(*args, **kwargs)
        processes.append(process)
        return process

    monkeypatch.setattr(qtop_module.subprocess, "Popen", track)
    started = time.monotonic()
    assert user_details.get_detail_of_name([], config, options) == {}
    assert time.monotonic() - started < 5
    assert all(process.returncode is not None for process in processes)
    assert "skipping user details" in caplog.text


@pytest.mark.parametrize("realtime", [False, True])
def test_user_details_preserve_quoted_arguments_and_skip_malformed_rows(tmp_path, monkeypatch, realtime):
    import shlex

    script = tmp_path / "user lookup.py"
    script.write_text("import sys\nassert sys.argv[1:] == ['alice smith']\nprint('malformed')\nprint('alice smith:x:1:1:Alice Smith:/home/alice:/bin/sh')\n")
    command = " ".join(shlex.quote(value) for value in (sys.executable, str(script))) + (" %s" if realtime else " 'alice smith'")
    key = "user_details_realtime" if realtime else "user_details_cache"
    options = SimpleNamespace(GET_GECOS=True)
    config = {"extract_info": {key: command}}
    assert user_details.get_detail_of_name([["0", 1, 0, 1, "alice smith", 1]], config, options) == {"alice smith": "Alice Smith"}
