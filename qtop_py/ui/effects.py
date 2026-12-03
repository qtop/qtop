## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Watch prompts, notices and menus for explicit MVU effects."""

import re
import sys
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, Optional, Tuple

from qtop_py.core_safety import visible_text
from qtop_py.ui.controls import KeyboardInput
from qtop_py.ui.query import describe_rules, parse_filter, parse_highlight
from qtop_py.ui.terminal import menu_terminal
from qtop_py.ui.viewport import Viewport, terminal_rows

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final


def MVU_effects(
    model: Any,
    effects: Iterable[Tuple[str, Optional[str]]],
    cluster: Any,
    old_attrs: Any,
    new_attrs: Any,
    keyboard: Optional[KeyboardInput] = None,
    output_fp: Optional[str] = None,
) -> None:
    """Execute requested UI I/O outside MVU_update and the snapshot query."""
    for action, value in effects:
        if action == "notice":
            write_notice("%s %s" % (model.MVU_colorize("***", "Green_L"), visible_text(value or "")), model.viewport)
        elif action in ("search", "line", "search_next", "search_previous"):
            navigate_prompt(model, keyboard or KeyboardInput(sys.stdin), action, output_fp)
        elif action == "quit":
            print(model.MVU_colorize("\nExiting. Thank you for ..watching ;)\n", "Cyan_L"))
            raise SystemExit(0)
        elif action == "sort":
            choose_sort(model.viewport, model.display_overrides, old_attrs, new_attrs, model.MVU_colorize)
        elif action in ("filter", "highlight"):
            query_prompt(model, keyboard or KeyboardInput(sys.stdin), action)


def write_notice(message: str, viewport: Viewport) -> None:
    """Replace the reserved notice row without wrapping or scrolling the frame."""
    row = next(terminal_rows([message], viewport.h_term_size)).rstrip("\n")
    print("\r\x1b[2K" + row, end="", flush=True)


def _read_prompt(model: Any, keyboard: KeyboardInput, prefix: str, text: str = "") -> Optional[str]:
    """Echo and edit text, starting from text, on the notice row until Enter; return it, or None for Escape."""
    while True:
        shown = list(terminal_rows([prefix + visible_text(text)], model.viewport.h_term_size))[-1].rstrip("\n")
        print("\r\x1b[2K" + shown, end="", flush=True)
        char = keyboard.read()
        if char in ("\r", "\n", "\x1b"):
            break
        if char in ("\x7f", "\b"):
            text = text[:-1]
        elif char == "\x15":
            text = ""
        elif len(text) < 256 and len(char) == 1 and char.isprintable():
            text += char
    print("\r\x1b[2K", end="", flush=True)
    return None if char == "\x1b" else text


def _search(model: Any, text: str, output_fp: str, backwards: bool = False) -> None:
    """Move to the next (or previous) displayed row containing text, wrapping around at the end."""
    matches = []
    with open(output_fp, encoding="utf-8") as source:
        start = 0
        for line in source:
            visible = re.sub(r"\x1b(?:\[[0-9;:]*m|c)", "", line)
            position = visible.find(text)
            if position >= 0:
                matches.append(start + sum(1 for _ in terminal_rows([visible[: position + 1]], model.viewport.h_term_size)) - 1)
            start += sum(1 for _ in terminal_rows([line], model.viewport.h_term_size))
    if not matches:
        write_notice("Pattern not found", model.viewport)
        return
    current = model.viewport.v_start
    if backwards:
        model.viewport.v_start = max((index for index in matches if index < current), default=matches[-1])
    else:
        model.viewport.v_start = min((index for index in matches if index > current), default=matches[0])


def navigate_prompt(model: Any, keyboard: KeyboardInput, action: str, output_fp: Optional[str]) -> None:
    """Read a literal search or one-based displayed-row address on the notice row; n/N repeat the search."""
    if action in ("search_next", "search_previous"):
        text = model.display_overrides.get("search_text", "")
        if not text:
            write_notice("No search yet: press / first", model.viewport)
        elif output_fp:
            _search(model, text, output_fp, backwards=action == "search_previous")
        return
    text = _read_prompt(model, keyboard, "/" if action == "search" else ":")
    if text is None:
        return
    if action == "line":
        if text.isdecimal() and int(text) > 0:
            model.viewport.v_start = int(text) - 1
        else:
            write_notice("Enter a positive displayed line number", model.viewport)
        return
    text = text or model.display_overrides.get("search_text", "")
    if not text or not output_fp:
        return
    model.display_overrides["search_text"] = text
    _search(model, text, output_fp)


def choose_sort(viewport: Viewport, display_overrides: Dict[str, Any], old_attrs: Any, new_attrs: Any, colorize: Callable[..., Any]) -> None:
    """Ask for a worker-node sort order and store it in the display overrides."""
    sort_map: Dict[str, Any] = OrderedDict()

    sort_map["0"] = ("sort reset", [])
    sort_map["1"] = ("sort by nodename-notnum", [])
    sort_map["2"] = ("sort by nodename-notnum length", [])
    sort_map["3"] = ("sort by all numbers", [])
    sort_map["4"] = ("sort by first letter", [])
    sort_map["5"] = ("sort by node state", [])
    sort_map["6"] = ("sort by nr of cores", [])
    sort_map["7"] = ("sort by core occupancy", [])

    print(
        "Type in sort order. This can be a single number or a sequence of numbers,\n"
        "e.g. to sort first by first word, then by all numbers then by first name length, type 132, then <enter>."
    )

    for nr, sort_method in sort_map.items():
        print("(%s): %s" % (colorize(nr, color_func="Red_L"), sort_method[0]))

    with menu_terminal(old_attrs, new_attrs):
        display_overrides["user_sort"] = []
        while True:
            sort_choice = input(
                "\nChoose sorting order, or Enter to exit:-> ",
            )
            if not sort_choice:
                break

            sort_order = list(sort_choice)
            if not set(sort_order).issubset(sort_map):
                continue

            sort_args = [sort_map[i] for i in sort_order]
            display_overrides["user_sort"] = sort_args
            break
    viewport.reset_display()


QUERY_HINTS: "Final" = {
    "filter": "filter (state: node: num: queue:, ! excludes, Enter applies, empty clears, Esc cancels): ",
    "highlight": "highlight (user: id: queue:, Enter applies, empty clears, Esc cancels): ",
}


def query_prompt(model: Any, keyboard: KeyboardInput, action: str) -> None:
    """Edit the filter or highlight query on the notice row, starting from the active one."""
    key, parse = ("filtering", parse_filter) if action == "filter" else ("highlight", parse_highlight)
    current = describe_rules(model.display_overrides.get(key, model.config.get(key)) or ())
    text = _read_prompt(model, keyboard, QUERY_HINTS[action], current)
    if text is None:
        return
    try:
        rules = parse(text)
    except ValueError as exc:
        write_notice("%s not changed: %s" % (action.capitalize(), visible_text(str(exc))), model.viewport)
        return
    model.display_overrides[key] = rules
    model.viewport.reset_display()
