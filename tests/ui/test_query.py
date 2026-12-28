## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Filter and highlight queries: their rules, errors, and the text the status line shows."""

from types import SimpleNamespace

import pytest

from qtop_py.mvu import MVU_update
from qtop_py.ui import controls
from qtop_py.ui import effects as ui_effects
from qtop_py.ui.controls import KeyboardInput
from qtop_py.ui.query import describe_rules, describe_sort, parse_filter, parse_highlight, parse_sort
from qtop_py.ui.viewport import Viewport


@pytest.mark.parametrize(
    ("query", "rules"),
    (
        ("", []),
        ("gpu", [{"include_name_patterns": ["gpu"]}]),
        ("state:d,o", [{"include_node_states": ["d", "o"]}]),
        (
            "node:^gpu !state:d !login queue:short",
            [{"exclude_node_states": ["d"]}, {"exclude_name_patterns": ["login"]}, {"include_name_patterns": ["^gpu"]}, {"include_queues": ["short"]}],
        ),
        ("num:1,4-6,8-8", [{"include_numbers": ["1", "4", "5", "6", "8"]}]),
        ("node:a:b", [{"include_name_patterns": ["a:b"]}]),
    ),
)
def test_filter_queries_become_filtering_rules_with_exclusions_first(query, rules):
    assert parse_filter(query) == rules


@pytest.mark.parametrize(
    ("query", "rules"),
    (
        ("alice", [{"or_include_user_pat": ["alice"]}]),
        ("user:alice,bob", [{"or_include_user_pat": ["alice", "bob"]}]),
        ("id:3,a", [{"or_include_user_id": ["3", "a"]}]),
        ("user:alice,bob queue:gpu", [{"include_user_pat": ["(?:alice|bob)"]}, {"include_queue": ["gpu"]}]),
    ),
)
def test_highlight_queries_match_any_value_of_one_term_and_all_of_several(query, rules):
    assert parse_highlight(query) == rules


@pytest.mark.parametrize(
    ("parse", "query", "message"),
    (
        (parse_filter, "colour:red", "unknown filter field colour:"),
        (parse_filter, "state:", "state: needs a value"),
        (parse_filter, "node:[", "node:[ is not a valid pattern"),
        (parse_filter, "num:5-2", "num:5-2 is not a number or a rising range"),
        (parse_filter, "num:x-2", "num:x-2 is not a number or a rising range"),
        (parse_filter, "!queue:short", "!queue: is not supported"),
        (parse_highlight, "!alice", "highlight has no !"),
        (parse_highlight, "id:1,2 queue:gpu", "id: takes one value"),
        (parse_highlight, "state:d", "unknown highlight field state:"),
    ),
)
def test_bad_queries_say_what_is_wrong(parse, query, message):
    with pytest.raises(ValueError, match=message.replace("[", r"\[")):
        parse(query)


def test_rules_read_back_as_queries_including_configured_ones():
    assert describe_rules(parse_filter("!state:d node:^gpu")) == "!state:d node:^gpu"
    assert describe_rules([{"or_include_queue": ["whole", "grid"]}, {"include_user_pat": ["x"]}]) == "queue:whole,grid user:x"
    assert describe_rules([{}, {"or_include_numbers": [3, 4]}, {"made_up": ["x"]}]) == "num:3,4 made_up=x"
    assert describe_rules(None) == describe_rules([]) == ""


def model(**overrides):
    viewport = Viewport()
    viewport.set_term_size(5, 200)
    viewport.max_height = 100
    config = {"filtering": [], "highlight": [], "sorting": {}, "transpose_wn_matrices": False, "rem_empty_corelines": 0}
    return SimpleNamespace(viewport=viewport, display_overrides=dict(overrides), config=config)


def keyboard(monkeypatch, typed):
    pending = bytearray(typed.encode())
    stream = SimpleNamespace(fileno=lambda: 42)
    monkeypatch.setattr(controls.os, "read", lambda *_args: bytes([pending.pop(0)]) if pending else b"")
    monkeypatch.setattr(controls.select, "select", lambda *_args: ([stream] if pending else [], [], []))
    return KeyboardInput(stream)


@pytest.mark.parametrize(
    ("action", "typed", "key", "expected"),
    (
        ("filter", "\x15node:gpu\r", "filtering", [{"include_name_patterns": ["gpu"]}]),
        ("filter", "\x7fo\r", "filtering", [{"include_node_states": ["o"]}]),  # starts from the active query
        ("filter", "\x15\r", "filtering", []),  # an empty query clears
        ("filter", "\x15state:\r", "filtering", [{"include_node_states": ["d"]}]),  # a bad query leaves the rules alone
        ("filter", "node:x\x1b", "filtering", [{"include_node_states": ["d"]}]),  # Esc cancels
        ("highlight", "user:alice\r", "highlight", [{"or_include_user_pat": ["alice"]}]),
    ),
)
def test_query_prompts_edit_the_active_rules_on_the_notice_row(monkeypatch, capsys, action, typed, key, expected):
    state = model(filtering=[{"include_node_states": ["d"]}])
    ui_effects.query_prompt(state, keyboard(monkeypatch, typed), action)
    assert state.display_overrides[key] == expected
    if typed == "\x15state:\r":
        assert "Filter not changed: state: needs a value" in capsys.readouterr().out


def test_esc_clears_the_filter_then_the_highlight_then_the_sort():
    state = model(filtering=[{"include_node_states": ["d"]}], highlight=[{"or_include_user_pat": ["a"]}], user_sort=[("sort by node state", [])])
    notices = []
    for _ in range(4):
        state, effects = MVU_update(state, "\x1b")
        notices.append(effects[0][1])
    assert notices == ["Filter cleared", "Highlight cleared", "Sort cleared", "Nothing to clear"]
    assert (state.display_overrides["filtering"], state.display_overrides["highlight"], state.display_overrides["user_sort"]) == ([], [], [])


@pytest.mark.parametrize(("key", "action"), (("\\", "filter"), ("*", "highlight"), ("n", "search_next"), ("N", "search_previous")))
def test_new_keys_request_their_effects(key, action):
    assert MVU_update(model(), key)[1] == ((action, None),)


def test_n_and_shift_n_step_through_matches_and_wrap(tmp_path):
    source = tmp_path / "frame.out"
    source.write_text("needle\nx\nneedle\nx\nneedle\n")
    state = model(search_text="needle")
    state.viewport.v_start = 0
    steps = []
    for action in ("search_next", "search_next", "search_next", "search_previous"):
        ui_effects.navigate_prompt(state, None, action, str(source))
        steps.append(state.viewport.v_start)
    assert steps == [2, 4, 0, 4]


@pytest.mark.parametrize(
    ("query", "labels", "reverse"),
    (("", [], False), ("state,cores", ["sort by node state", "sort by nr of cores"], False), ("occupancy reverse", ["sort by core occupancy"], True)),
)
def test_sort_queries_name_the_sort_keys_and_read_back(query, labels, reverse):
    assert parse_sort(query) == (labels, reverse)
    assert describe_sort(labels, reverse) == query


def test_an_unknown_sort_key_lists_the_known_ones():
    with pytest.raises(ValueError, match="unknown sort key colour, use name, number, state, cores, occupancy, letter, length or reverse"):
        parse_sort("colour")


def test_angle_brackets_cycle_the_main_sort_key_and_i_reverses():
    state = model(user_sort=[("sort by nr of cores", []), ("sort by node state", [])])
    notices = []
    for key in (">", ">", "<", "I", "I"):
        state, effects = MVU_update(state, key)
        notices.append(effects[0][1])
    assert notices == ["Sort: occupancy,state", "Sort: letter,state", "Sort: occupancy,state", "Sort: occupancy,state reverse", "Sort: occupancy,state"]
    assert MVU_update(model(), "<")[1][0][1] == "Sort: length"  # from no sort, < starts at the end
    state, effects = MVU_update(model(sort_reverse=True), "\x1b")
    assert effects[0][1] == "Sort cleared" and "sort_reverse" not in state.display_overrides


@pytest.mark.parametrize(
    ("typed", "sort", "reverse"),
    (
        ("\x15state reverse\r", [("sort by node state", [])], True),
        ("\x15\r", [], None),
        ("\x15nope\r", [("sort by nr of cores", [])], None),  # a bad query leaves the sort alone
    ),
)
def test_the_sort_prompt_takes_the_same_keys(monkeypatch, typed, sort, reverse):
    state = model(user_sort=[("sort by nr of cores", [])])
    ui_effects.query_prompt(state, keyboard(monkeypatch, typed), "sort")
    assert state.display_overrides["user_sort"] == sort
    assert state.display_overrides.get("sort_reverse") is reverse


@pytest.mark.parametrize(("typed", "expected"), (("3", [{"or_include_user_id": ["3"]}]), ("\x1b", [{"or_include_user_id": ["7"]}]), ("7", [])))
def test_u_highlights_one_user_by_id_and_the_same_id_clears_it(monkeypatch, typed, expected):
    state = model(highlight=[{"or_include_user_id": ["7"]}])
    assert MVU_update(state, "u")[1] == (("user_highlight", None),)
    ui_effects.user_prompt(state, keyboard(monkeypatch, typed))
    assert state.display_overrides["highlight"] == expected
