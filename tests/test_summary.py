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

import re
import sys
from types import SimpleNamespace

import pytest
from mvu_support import explicit_model

from qtop_py import qtop as qtop_module
from qtop_py import utils as qtop_utils
from qtop_py.mvu import MVU_keep_queue_initials_only_and_colorize, MVU_Model
from qtop_py.mvu_query import WNOccupancy
from qtop_py.ui import mvu_view
from qtop_py.ui.viewport import Viewport


def test_queue_colorization_returns_new_nodes_without_mutating_input():
    worker_nodes = [
        {
            "domainname": "node1",
            "state": "-",
            "qname": ["batch", "urgent"],
            "core_job_map": {},
        }
    ]

    result = MVU_keep_queue_initials_only_and_colorize(
        worker_nodes,
        {"batch": "green", "urgent": "red"},
    )

    assert result is not worker_nodes
    assert result[0] is not worker_nodes[0]
    assert worker_nodes[0]["qname"] == ["batch", "urgent"]
    assert [str(queue) for queue in result[0]["qname"]] == ["batch", "urgent"]
    assert [queue.color for queue in result[0]["qname"]] == ["green", "red"]


@pytest.mark.parametrize(
    "switch, attribute",
    (("--show-groups", "SHOW_GROUPS"), ("--expand-queues", "EXPAND_QUEUES"), ("--no-wrap-queues", "NO_WRAP_QUEUES")),
)
def test_optional_accounting_summary_switches(monkeypatch, switch, attribute):
    monkeypatch.setattr(sys, "argv", ["qtop", switch])

    args = qtop_utils.parse_qtop_cmdline_args()

    assert getattr(args, attribute) is True


def test_queueing_summary_preserves_order_and_expands(capsys):
    class Cluster(object):
        remap = False
        total_running_jobs = 2
        total_queued_jobs = 1
        queues_dict = {
            "compute": SimpleNamespace(run="1", queued="1", state="E"),
            "debug": SimpleNamespace(run="1", queued="0", state="E"),
        }
        total_wn = 2
        offdown_nodes = 0
        available_wn = 1
        working_cores = 2
        total_cores = 4

    args = SimpleNamespace(CLASSIC=False, WATCH=True, EXPAND_QUEUES=True, COLOR="OFF")
    model = MVU_Model({}, args, None, backend=qtop_module.scheduler_backend("slurm"))
    mvu_view.TextDisplay(None, {}, None, None, Cluster(), args, MVU_model=model).display_job_accounting_summary(Cluster(), None)

    output = capsys.readouterr().out
    assert "Queueing :\n             Total   R   Q   Other\n  compute  :     2 = 1 + 1 +     0\n  debug    :     1 = 1 + 0 +     0\n" in output


@pytest.mark.parametrize(
    "queues, watch, overrides, expanded",
    ((150, True, {}, True), (2, True, {}, False), (150, False, {}, False), (150, True, {"queue_summary_expanded": False}, False)),
)
def test_queue_summary_expands_in_watch_mode_when_wider_than_the_terminal(capsys, queues, watch, overrides, expanded):
    queues_dict = {"queue_%03d" % index: SimpleNamespace(run="1", queued="2", state="E") for index in range(queues)}
    cluster = SimpleNamespace(
        remap=False, total_running_jobs=0, total_queued_jobs=0, queues_dict=queues_dict, total_wn=0, offdown_nodes=0, available_wn=0, working_cores=0, total_cores=0
    )
    args = SimpleNamespace(CLASSIC=False, WATCH=watch, ANONYMIZE=True, NO_WRAP_QUEUES=False, COLOR="OFF")
    viewport = Viewport()
    viewport.set_term_size(40, 100)
    model = MVU_Model({}, args, viewport, backend=qtop_module.scheduler_backend("pbs"), display_overrides=overrides)
    mvu_view.TextDisplay(None, {}, viewport, None, cluster, args, MVU_model=model).display_job_accounting_summary(cluster, None)

    output = capsys.readouterr().out
    assert ("\n  queue_000  :     3 = 1 + 2 +     0\n" in output) is expanded
    assert ("Queueing : queue_000: 1 + 2 |" in output) is not expanded


@pytest.mark.parametrize("color", ("OFF", "ON"))
def test_expanded_queues_align_and_count_other_jobs_per_queue(capsys, monkeypatch, color):
    monkeypatch.setenv("TERM", "xterm-256color")
    queues = {"batch": SimpleNamespace(run="2", queued="1", state="E"), "q": SimpleNamespace(run="0", queued="105", state="D")}
    listing = (("R", "batch"), ("R", "batch"), ("Q", "batch"), ("C", "batch"), ("E", "batch"), ("W", "q"))  # q's W is in its 105 already
    jobs = {str(n): SimpleNamespace(job_state=state, job_queue=queue) for n, (state, queue) in enumerate(listing)}
    cluster = SimpleNamespace(
        remap=False, total_running_jobs=12, total_queued_jobs=108, queues_dict=queues, total_wn=0, offdown_nodes=0, available_wn=0, working_cores=0, total_cores=0
    )
    args = SimpleNamespace(CLASSIC=False, WATCH=False, EXPAND_QUEUES=True, ANONYMIZE=True, COLOR=color)
    model = MVU_Model({}, args, None, backend=qtop_module.scheduler_backend("pbs"))
    config = {"state_abbreviations": {"pbs": PBS_STATES}}
    mvu_view.TextDisplay(SimpleNamespace(jobs_dict=jobs), config, None, None, cluster, args, MVU_model=model).display_job_accounting_summary(
        cluster, SimpleNamespace(jobs_dict=jobs)
    )

    lines = [re.sub(r"\x1b\[[0-9;]*m", "", line) for line in capsys.readouterr().out.splitlines()]
    start = lines.index("Queueing :")
    assert lines[start + 1 : start + 4] == ["           Total   R     Q   Other", "  batch  :     5 = 2 +   1 +     2", "  q*     :   105 = 0 + 105 +     0"]


def test_demo_notice_uses_high_contrast_blue(monkeypatch):
    class Cluster(object):
        remap = False
        total_running_jobs = 0
        total_queued_jobs = 0
        queues_dict = {}
        total_wn = 0
        offdown_nodes = 0
        available_wn = 0
        working_cores = 0
        total_cores = 0

    args = SimpleNamespace(CLASSIC=False, WATCH=True, COLOR="OFF")
    model = MVU_Model({}, args, None, backend=qtop_module.scheduler_backend("demo"))
    color_calls = []

    def record_color(text, color_func=None, *unused_args, **unused_kwargs):
        color_calls.append((text, color_func))
        return text

    monkeypatch.setattr(model, "MVU_colorize", record_color)

    display = mvu_view.TextDisplay(None, {}, None, None, Cluster(), args, MVU_model=model)
    display.display_job_accounting_summary(Cluster(), None)

    demo_calls = [(text, color) for text, color in color_calls if text.startswith("This data is simulated.")]
    assert demo_calls == [
        (
            "This data is simulated. As soon as you connect to one of the supported scheduling systems,\nyou will see live data from your cluster. Press q to Quit.",
            "Blue_L",
        )
    ]


PBS_STATES = {"R": "running_of_user", "Q": "queued_of_user", "C": "cancelled_of_user", "E": "exiting_of_user", "X": "expired_of_user"}


def _plain_accounts(monkeypatch, capsys, config, table, totals=False, color="OFF", nodes_in_use=2):
    args = SimpleNamespace(COLOR=color, CLASSIC=False, SHOW_ACCOUNT_TOTALS=totals, SHOW_GROUPS=False)
    occupancy = SimpleNamespace(account_jobs_table=table, nodes_in_use=nodes_in_use, user_color_patterns={str(row[0]): "account_not_colored" for row in table})
    config = dict(config, SEPARATOR="|")
    display = mvu_view.TextDisplay(None, config, None, occupancy, None, args, MVU_model=explicit_model(config, args))
    display.display_user_accounts_pool_mappings(occupancy)
    rows = capsys.readouterr().out.splitlines()
    if totals:
        display.display_account_totals()
        rows += capsys.readouterr().out.splitlines()[-1:]
    return rows


@pytest.mark.parametrize("color, tty, style", (("ON", False, "colour"), ("OFF", True, "reverse"), ("OFF", False, None)))
def test_totals_row_counts_take_the_summary_colours(monkeypatch, capsys, color, tty, style):
    monkeypatch.setenv("TERM", "xterm-256color")
    monkeypatch.setattr(sys, "__stdout__", SimpleNamespace(isatty=lambda: tty))
    rows = [["0", 2, 3, 6, "alice", 1, {"running_of_user": 2, "queued_of_user": 3}], ["1", 1, 0, 1, "bob", 1, {"running_of_user": 1}]]
    totals = _plain_accounts(monkeypatch, capsys, {"accounts_states": ["running_of_user", "queued_of_user", "other_of_user"]}, rows, totals=True, color=color)[-1]
    codes = {
        "colour": ("\x1b[1;37;44m%s\x1b[0;m", "\x1b[0;30;42m%s\x1b[0;m", "\x1b[0;30;48;5;208m%s\x1b[0;m", "\x1b[0;30;43m%s\x1b[0;m"),
        "reverse": ("\x1b[7m%s\x1b[0m",) * 4,
        None: ("%s",) * 4,
    }[style]
    bar = CYAN % "|" if style == "colour" else "|"  # the row's other text takes the colour of the word Summary
    assert bar + "   %s      %s      %s      %s " % tuple(code % count for code, count in zip(codes, (7, 3, 3, 1))) + bar in totals
    assert totals.startswith("%s %s%s %s" % ((CYAN % "[", CYAN % "T", CYAN % "]", CYAN % "Totals") if style == "colour" else ("[", "T", "]", "Totals")))


def test_account_state_columns_default_to_r_q_and_other_for_old_and_new_rows(monkeypatch, capsys):
    old_row = ["0", 2, 3, 6, "alice", 1]
    new_row = ["0", 2, 3, 6, "alice", 1, {"running_of_user": 2, "queued_of_user": 3, "cancelled_of_user": 1}]
    old, new = (_plain_accounts(monkeypatch, capsys, {}, [row]) for row in (old_row, new_row))
    assert old == new
    assert "|jobs >=   R +    Q +    O | nodes |" in new[-2]
    assert new[-1].startswith("[ 0] alice             |   6      2      3      1 |     1 |")  # O: the cancelled job


def test_account_state_columns_are_tunable_with_labels_and_other(monkeypatch, capsys):
    config = {"accounts_states": ["running_of_user", "cancelled_of_user", "queued_of_user", {"expired_of_user": "X"}, "other_of_user"]}
    row = ["0", 2, 3, 9, "alice", 1, {"running_of_user": 2, "queued_of_user": 3, "cancelled_of_user": 1, "exiting_of_user": 3}]
    lines = _plain_accounts(monkeypatch, capsys, config, [row, ["1", 1, 0, 1, "bob", 1, {"running_of_user": 1}]], totals=True)
    assert "|jobs >=   R +    C +    Q +    X +    O | nodes |" in lines[-4]
    assert lines[-3].startswith("[ 0] alice             |   9      2      1      3      0      3 |     1 |")
    assert lines[-2].startswith("[ 1] bob               |   1      1      0      0      0      0 |     1 |")
    assert lines[-1].startswith("[ T] Totals            |  10      3      1      3      0      3 |     2 |")


CYAN = "\x1b[1;36m%s\x1b[0;m"  # Cyan_L, the colour of the word Summary


# A Torque-like listing behind qstat -q's 7 running and 4 queued: its Que also counts the 2 W jobs.
LISTED = ["R"] * 7 + ["Q", "Q", "W", "W", "C"]


def _summary(config, jobs_states, color="OFF", queues=True):
    class Cluster(object):
        remap = False
        total_running_jobs, total_queued_jobs = 7, 4
        queues_dict = {"batch": SimpleNamespace(run="7", queued="4", state="E")} if queues else {}
        total_wn = offdown_nodes = available_wn = working_cores = total_cores = 0

    args = SimpleNamespace(CLASSIC=False, WATCH=True, COLOR=color)
    model = MVU_Model({}, args, None, backend=qtop_module.scheduler_backend("pbs"))
    snapshot = SimpleNamespace(jobs_dict={str(n): SimpleNamespace(job_state=state) for n, state in enumerate(jobs_states)})
    config = dict(config, state_abbreviations={"pbs": PBS_STATES})
    mvu_view.TextDisplay(None, config, None, None, Cluster(), args, MVU_model=model).display_job_accounting_summary(Cluster(), snapshot)


def test_summary_states_default_to_scheduler_reported_r_plus_q(capsys):
    _summary({}, LISTED)  # R and Q as the scheduler reports them; Other is the one listed job beyond them (C), not W again
    assert "|   12=7+4+1 jobs (Total=R+Q+Other)" in capsys.readouterr().out


def test_summary_counts_the_job_list_without_queue_totals(capsys):  # e.g. an empty qstat -q
    _summary({}, LISTED, queues=False)
    assert "|   12=7+2+3 jobs (Total=R+Q+Other)" in capsys.readouterr().out


@pytest.mark.parametrize(
    "term, colorterm, orange",
    (("xterm-256color", "", "0;30;48;5;208"), ("xterm", "truecolor", "0;30;48;5;208"), ("linux", "", "1;37;41"), ("xterm", "", "1;37;41")),
)
def test_summary_counts_have_blue_green_orange_yellow_backgrounds(capsys, monkeypatch, term, colorterm, orange):
    monkeypatch.setenv("TERM", term)
    monkeypatch.setenv("COLORTERM", colorterm)
    _summary({}, LISTED, color="ON")
    counts = ["\x1b[%sm%s\x1b[0;m" % pair for pair in zip(("1;37;44", "0;30;42", orange, "0;30;43"), ("12", "7", "4", "1"))]
    out = capsys.readouterr().out
    assert counts[0] + CYAN % "=" + (CYAN % "+").join(counts[1:]) in out
    assert CYAN % "Summary" + CYAN % "  : Total:" in out  # the line's other text takes the colour of the word Summary
    assert CYAN % " (Total=R+Q+Other)" in out


def test_summary_colours_are_configurable(capsys):
    _summary({"summary_colours": ["BlackOnBlue", "BlackOnRed"]}, LISTED, color="ON")  # two colours, reused in turn
    counts = ["\x1b[%sm%s\x1b[0;m" % pair for pair in zip(("0;30;44", "0;30;41", "0;30;44", "0;30;41"), ("12", "7", "4", "1"))]
    assert counts[0] + CYAN % "=" + (CYAN % "+").join(counts[1:]) in capsys.readouterr().out


@pytest.mark.parametrize("tty", (True, False))
def test_monochrome_summary_counts_are_reversed_only_on_a_terminal(capsys, monkeypatch, tty):
    monkeypatch.setattr(sys, "__stdout__", SimpleNamespace(isatty=lambda: tty))
    _summary({}, LISTED)
    expected = "\x1b[7m12\x1b[0m=\x1b[7m7\x1b[0m+\x1b[7m4\x1b[0m+\x1b[7m1\x1b[0m" if tty else "12=7+4+1"
    assert "|   %s jobs (Total=R+Q+Other)" % expected in capsys.readouterr().out


def test_summary_states_count_the_job_list_when_tuned(capsys):
    _summary({"summary_states": ["running_of_user", {"queued_of_user": "Qd"}, "other_of_user"]}, ["R", "R", "Q", "C", "Z"])
    assert "|   5=2+1+2 jobs (Total=R+Qd+O)" in capsys.readouterr().out


def test_job_state_totals_keep_unknown_states():
    assert WNOccupancy.job_state_totals(["R", "R", "Z"], {"R": "running_of_user"}) == {"running_of_user": 2, "unknown_of_user": 1}


@pytest.mark.parametrize(
    "term,colours,code",
    [
        ("xterm-256color", None, "0;30;48;5;208"),
        ("linux", None, "1;37;41"),
        ("xterm", ["BlackOnBlue", "BlackOnRed"], "0;30;44"),
        ("xterm", ["BlackOnBlue", "BlackOnGreen", "BlackOnRed"], "0;30;41"),
    ],
    ids=("orange", "red-fallback", "cycled-config", "custom-config"),
)
@pytest.mark.parametrize("user_colour", ("Red_L", "BlackOnOrange256"), ids=("foreground-user", "background-user"))
def test_queued_counts_share_summary_background_without_changing_table_alignment(monkeypatch, capsys, term, colours, code, user_colour):
    monkeypatch.setenv("TERM", term)
    monkeypatch.delenv("COLORTERM", raising=False)
    config = {"accounts_states": [{"queued_of_user": "WAIT"}, "running_of_user"]}
    if colours:
        config["summary_colours"] = colours
    _summary(config, LISTED, color="ON")
    lines = capsys.readouterr().out.splitlines()
    for label in ("Summary", "Queueing"):
        assert "\x1b[%sm4\x1b[0;m" % code in next(line for line in lines if re.sub(r"\x1b\[[0-9;]*m", "", line).startswith(label))
    row = ["0", 2, 3, 5, "alice", 1, {"running_of_user": 2, "queued_of_user": 3}]
    plain = _plain_accounts(monkeypatch, capsys, config, [row])[-1]
    args = SimpleNamespace(COLOR="ON", CLASSIC=False)
    model = MVU_Model({}, args, None, user_to_color={"alice": user_colour})
    display = mvu_view.TextDisplay(None, dict(config, SEPARATOR="|"), None, None, None, args, MVU_model=model)
    display.display_account_jobs_line(row, "alice", {})
    coloured = capsys.readouterr().out.rstrip("\n")
    assert "\x1b[%sm3\x1b[0;m" % code in coloured
    colours_by_state = mvu_view.summary_count_colours(config)
    for count, index in ((5, 0), (2, 1)):
        assert model.MVU_colorize(str(count), colours_by_state[index % len(colours_by_state)]) in coloured
    assert re.sub(r"\x1b\[[0-9;]*m", "", coloured) == plain


@pytest.mark.parametrize("color", ("ON", "OFF"))
@pytest.mark.parametrize("clipped", (False, True), ids=("compact", "clipped"))
def test_no_wrap_queues_clips_only_the_queueing_row(capsys, color, clipped):
    queues = {"queue_%03d" % index: SimpleNamespace(run="1", queued="2", state="E") for index in range(150)}
    cluster = SimpleNamespace(
        remap=False, total_running_jobs=150, total_queued_jobs=300, queues_dict=queues, total_wn=0, offdown_nodes=0, available_wn=0, working_cores=0, total_cores=0
    )
    args = SimpleNamespace(CLASSIC=False, WATCH=True, NO_WRAP_QUEUES=clipped, COLOR=color)
    viewport = Viewport()
    viewport.set_term_size(40, 40)
    model = MVU_Model({}, args, viewport, backend=qtop_module.scheduler_backend("pbs"), display_overrides={} if clipped else {"queue_summary_layout": "compact"})
    mvu_view.TextDisplay(None, {}, viewport, None, None, args, MVU_model=model).display_job_accounting_summary(cluster, None)
    output = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)
    queue_line = next(line for line in output.splitlines() if line.startswith("Queueing"))
    assert queue_line.startswith("Queueing : queue_000: 1 + 2 |")
    assert (len(queue_line) <= 40) == clipped
    assert ("queue_149" in queue_line) != clipped
    if clipped:
        assert any(line.startswith("* implies blocked") for line in output.splitlines())
    assert "Job accounting summary" in output and "Summary" in output


@pytest.mark.parametrize("color", ("ON", "OFF"))
def test_hidden_queue_layout_drops_only_the_queueing_lines(capsys, color):
    queues = {"long": SimpleNamespace(run="1", queued="2", state="E")}
    cluster = SimpleNamespace(
        remap=False, total_running_jobs=1, total_queued_jobs=2, queues_dict=queues, total_wn=0, offdown_nodes=0, available_wn=0, working_cores=0, total_cores=0
    )
    args = SimpleNamespace(CLASSIC=False, WATCH=True, NO_WRAP_QUEUES=True, COLOR=color)
    viewport = Viewport()
    viewport.set_term_size(40, 80)
    model = MVU_Model({}, args, viewport, backend=qtop_module.scheduler_backend("pbs"), display_overrides={"queue_summary_layout": "hidden"})
    mvu_view.TextDisplay(None, {}, viewport, None, None, args, MVU_model=model).display_job_accounting_summary(cluster, None)
    output = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)
    assert "Queueing :" not in output and "implies blocked" not in output  # the title banner also says "Queueing"
    assert "Job accounting summary" in output and "Summary" in output


@pytest.mark.parametrize("expanded", (False, True), ids=("compact", "expanded"))
@pytest.mark.parametrize("configured", (False, True), ids=("fallback", "configured"))
def test_queue_labels_match_matrix_letter_backgrounds(capsys, expanded, configured):
    from qtop_py.mvu import MVU_keep_queue_initials_only_and_colorize

    config = {"palettes": {"PALETTES": ["custom"], "custom": {"White": "0;30;43", "BlackOnBlue": "0;30;44"}}}
    args = SimpleNamespace(CLASSIC=False, WATCH=False, EXPAND_QUEUES=expanded, ANONYMIZE=True, COLOR="ON")
    model = MVU_Model(config, args, None, backend=qtop_module.scheduler_backend("slurm"), user_to_color={"NoPattern": "White"})
    model.queue_to_color = {"batch": "BlackOnBlue"} if configured else {}
    queue = SimpleNamespace(run="1", queued="0", state="up")
    cluster = SimpleNamespace(
        remap=False, total_running_jobs=1, total_queued_jobs=0, queues_dict={"batch": queue}, total_wn=1, offdown_nodes=0, available_wn=0, working_cores=1, total_cores=1
    )
    display = mvu_view.TextDisplay(None, config, None, None, cluster, args, MVU_model=model)
    display.display_job_accounting_summary(cluster, None)
    output = capsys.readouterr().out
    cell = MVU_keep_queue_initials_only_and_colorize([{"qname": ["batch"]}], model.queue_to_color)[0]["qname"][0]
    expected = model.MVU_colorize(cell.initial, color_func=cell.color)
    assert "\x1b[0;30;%sm" % ("44" if configured else "43") in expected
    assert expected.replace("mb\x1b", "mbatch\x1b") in output
