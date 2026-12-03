## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Watch-mode keyboard behavior through MVU_update/MVU_effects (as in main()), using real viewport bounds."""

from types import SimpleNamespace

import pytest

from qtop_py import qtop
from qtop_py.mvu_query import WNFilter
from qtop_py.ui import effects as ui_effects
from qtop_py.ui.viewport import Viewport


def make_controls(color="OFF"):
    view = Viewport(20, 30)
    view.set_term_size(10, 20)
    view.max_height, view.max_width = 100, 200
    config = {"transpose_wn_matrices": False, "rem_empty_corelines": 0}
    args = SimpleNamespace(COLOR=color, EXPAND_QUEUES=False)
    model = qtop.MVU_Model(config, args, view, display_overrides={"force_names": False}, help_file="help.txt")
    return SimpleNamespace(model=model, cluster=SimpleNamespace(WNFilter=WNFilter, worker_nodes=[]))


@pytest.fixture
def controls():
    return make_controls()


def press(controls, key):
    controls.model, effects = qtop.MVU_update(controls.model, key)
    ui_effects.MVU_effects(controls.model, effects, controls.cluster, [0, 0, 0, 0], [0, 0, 0, 0])


def view(controls):
    return controls.model.viewport


def overrides(controls):
    return controls.model.display_overrides


@pytest.mark.parametrize(
    "key, vertical, horizontal",
    (
        ("j", 29, 30),  # a 10-row terminal pages by 9 lines: its last row is for notices
        (" ", 29, 30),
        ("k", 11, 30),
        ("\x7f", 11, 30),
        ("l", 20, 40),
        ("h", 20, 20),
        ("$", 20, 180),
        ("0", 20, 0),
        ("J", 91, 30),
        ("G", 91, 30),
        ("K", 0, 30),
        ("g", 0, 30),
        ("R", 0, 0),
    ),
)
def test_movement_keys_respect_viewport(controls, key, vertical, horizontal):
    press(controls, key)
    assert (view(controls).v_start, view(controls).h_start) == (vertical, horizontal)


@pytest.mark.parametrize("key", ("j", "G"))
def test_downward_movement_stops_at_bottom(controls, capsys, key):
    view(controls).scroll_bottom()
    press(controls, key)
    assert view(controls).v_start == 91
    assert "Staying put" in capsys.readouterr().out


@pytest.mark.parametrize("key, setting", (("t", "transpose_wn_matrices"), ("F", "force_names")))
def test_display_toggles_are_reversible(controls, key, setting):
    press(controls, key)
    assert overrides(controls)[setting] is True
    press(controls, key)
    assert overrides(controls)[setting] is False


def test_color_mapping_and_empty_coreline_modes_cycle(controls):
    press(controls, "m")
    assert overrides(controls)["core_coloring"] == "queue_to_color"
    press(controls, "m")
    assert overrides(controls)["core_coloring"] == "user_to_color"
    for expected in (1, 2, 0):
        press(controls, "r")
        assert overrides(controls)["rem_empty_corelines"] == expected


def test_help_returns_to_cluster_and_quit_leaves_cleanup_to_owner(controls):
    press(controls, "?")
    assert overrides(controls)["show_help"] is True
    press(controls, "?")
    assert "show_help" not in overrides(controls)
    with pytest.raises(SystemExit) as stopped:
        press(controls, "q")
    assert stopped.value.code == 0
    assert "web" not in vars(qtop)  # no module-level server for the controls to stop; RunResources owns it


def test_unknown_key_leaves_view_and_settings_unchanged(controls):
    before = dict(overrides(controls))
    press(controls, "z")
    assert (view(controls).v_start, view(controls).h_start) == (20, 30)
    assert overrides(controls) == before


def test_q_cycles_compact_expanded_clipped_and_hidden_layouts(controls):
    for expected in ("hidden", "compact", "expanded", "clipped", "hidden"):  # starts from the default, clipped
        press(controls, "Q")
        assert overrides(controls)["queue_summary_layout"] == expected


def test_q_starts_from_the_actual_automatic_layout(controls):
    controls.model.args.WATCH = True
    controls.model.args.NO_WRAP_QUEUES = False
    controls.model.snapshot = SimpleNamespace(queues_dict={"long_queue": SimpleNamespace(run="100", queued="100")})
    press(controls, "Q")
    assert overrides(controls)["queue_summary_layout"] == "clipped"


def test_q_can_leave_the_cli_clipped_layout(controls):
    controls.model.args.NO_WRAP_QUEUES = True
    press(controls, "Q")
    assert overrides(controls)["queue_summary_layout"] == "hidden"
    press(controls, "Q")
    assert overrides(controls)["queue_summary_layout"] == "compact"
