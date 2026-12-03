## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Explicit model/update/query/view boundaries; I/O effects belong to the runtime."""

import copy
import re
import signal
from collections import namedtuple
from itertools import groupby
from typing import Any, Callable, Dict, Iterable, Iterator, List, Mapping, Optional, Set, Tuple

from qtop_py import utils
from qtop_py.colormap import color_to_code, nodestate_backgrounds_default, queue_to_color
from qtop_py.constants import SYMBOL_LONG_TAIL_USER
from qtop_py.schedulers.metadata import extensions
from qtop_py.ui.controls import NAVIGATION_KEYS
from qtop_py.ui.query import SORT_KEYS, describe_rules, describe_sort

TerminalInfo = namedtuple("TerminalInfo", ["frame_time", "wide_colours", "is_tty"])


def MVU_reserved_pattern_mappings(config: Mapping[str, Any]) -> Dict[str, str]:
    """Return display symbols that must never be interpreted as user patterns."""
    return {
        config["non_existent_node_symbol"]: "#",
        "_": "_",
        SYMBOL_LONG_TAIL_USER: "account_not_colored",
        config["SEPARATOR"]: "account_not_colored",
    }


ANSI_RUN_RE = re.compile(r"((?:\x1b\[[0-9;]*m)*)([^\x1b]*)")


def MVU_compress_colored_line(value: str) -> str:
    """Coalesce adjacent text that uses the same ANSI color code; uncoloured text gets no reset."""
    if "\x1b[" not in value:  # uncoloured (-c OFF): nothing to coalesce, add no reset
        return value
    runs = [(color, text) for item in re.split(r"\x1b\[0;m", value) for color, text in ANSI_RUN_RE.findall(item) if color or text]
    return "".join(color + "".join(text for _, text in group) + ("\x1b[0;m" if color else "") for color, group in groupby(runs, key=lambda run: run[0]))


def MVU_gauge_core_vectors(
    core_user_map: Dict[str, Any], node_column_start: int, node_column_stop: int, coreline_notthere_or_unused: Callable[..., bool], non_existent_symbol: str, remove_corelines: int
) -> Iterator[Tuple[Any, int, str, bool]]:
    """Yield each core line with a flag telling whether REM_EMPTY_CORELINES may omit it."""
    delta = node_column_stop - node_column_start
    for ind, (k, vector) in enumerate(list(core_user_map.items())):  # Cpu0vector, ... or Gpu0vector, ...
        core_x_vector = vector[node_column_start:node_column_stop]
        core_x_str = "".join(str(x) for x in core_x_vector)
        yield core_x_vector, ind, k, coreline_notthere_or_unused(non_existent_symbol, remove_corelines, delta, core_x_str)


def MVU_keep_queue_initials_only_and_colorize(worker_nodes: Iterable[Mapping[str, Any]], queue_to_color: Mapping[str, str]) -> List[Dict[str, Any]]:
    """Return copies of the worker nodes with each queue name as a coloured ColorStr."""
    return [
        dict(
            worker_node,
            qname=[utils.ColorStr(queue, color=queue_to_color.get(queue, "")) for queue in worker_node["qname"]],
        )
        for worker_node in worker_nodes
    ]


# --node-state-bg tiers. Node state letters across backends that mean no new work can start there: down, offline,
# unknown, and SGE's unknown/error/suspended/disabled states; OAR's s is "Suspected".
UNAVAILABLE_STATE_CHARS = frozenset("dou?ESsDC")
# Backend flag marks (Slurm, SLURM_NODE_FLAGS) that take a node out of service, or hold it for other jobs.
UNAVAILABLE_FLAG_MARKS = frozenset("?^@$#%~!")
RESERVED_STATE_CHARS = frozenset("r")
RESERVED_FLAG_MARKS = frozenset("p")


def MVU_node_availability(worker_node: Mapping[str, Any], marker: str = "") -> str:
    """Return the --node-state-bg tier of a node: free, partial, full, reserved or unavailable.

    The state letters and the backend's flag mark decide unavailable and reserved; otherwise the used
    share of the node's cores does, or the state letter when the backend reports no core count.
    """
    state = str(worker_node.get("state") or "?")
    if marker in UNAVAILABLE_FLAG_MARKS or UNAVAILABLE_STATE_CHARS & set(state):
        return "unavailable"
    if marker in RESERVED_FLAG_MARKS or RESERVED_STATE_CHARS & set(state):
        return "reserved"
    try:
        cores = int(worker_node.get("np") or 0)
    except (TypeError, ValueError):
        cores = 0
    used = len(worker_node.get("core_job_map") or {})
    if cores > 0:
        return "free" if not used else "partial" if used < cores else "full"
    return "free" if state == "-" and not used else "full" if state == "j" else "partial"


def MVU_colorize_nodestate(
    worker_nodes: Iterable[Mapping[str, Any]],
    nodestate_to_color: Mapping[str, str],
    backgrounds: Optional[Mapping[str, str]] = None,
    marker: Callable[[Mapping[str, Any]], str] = lambda node: "",
) -> List[Dict[str, Any]]:
    """Return copies of the worker nodes with their state coloured by nodestate_to_color.

    With backgrounds (--node-state-bg), the colour comes from the node's availability tier instead;
    marker returns the backend's flag mark for a node.
    """
    nodes = []
    for worker_node in worker_nodes:
        if backgrounds:
            color = backgrounds.get(MVU_node_availability(worker_node, marker(worker_node)), "")
        else:
            color = nodestate_to_color.get(worker_node["state"], "")
        nodes.append(dict(worker_node, state=[utils.ColorStr(nodestate, color=color) for nodestate in worker_node["state"]]))
    return nodes


def MVU_state_backgrounds(config: Optional[Mapping[str, Any]], scheme: str = "health") -> Dict[str, str]:
    """Return the tier colours of a --node-state-bg scheme: colormap's defaults updated by qtopconf.yaml nodestate_backgrounds."""
    overrides = ((config or {}).get("nodestate_backgrounds") or {}).get(scheme) or {}
    return dict(nodestate_backgrounds_default[scheme], **overrides)


def MVU_palette_order(model: "MVU_Model") -> List[str]:
    """Return the palettes that keys p/P cycle through, from palettes.yaml."""
    return list((model.config or {}).get("palettes", {}).get("PALETTES") or ["default"])


def MVU_palette(model: "MVU_Model") -> Dict[str, str]:
    """Return the current palette's colour codes; empty for the default colours."""
    name = model.display_overrides.get("palette", MVU_palette_order(model)[0])
    return (model.config or {}).get("palettes", {}).get(name) or {}


def MVU_colorize(
    model: "MVU_Model",
    text: Any,
    color_func: Optional[str] = None,
    pattern: str = "NoPattern",
    mapping: Optional[Mapping[str, str]] = None,
    bg_color: Optional[str] = None,
    bold: bool = False,
) -> Any:
    """Return text wrapped in the ANSI colour given by color_func, or found by pattern in mapping.

    color_func is a colour name or a function returning one; then pattern and mapping are not needed.
    Otherwise pattern is looked up in mapping, which defaults to user_to_color (account name to colour);
    nodestate_to_color and queue_to_color are the other mappings.

    Examples:
    s = ColorStr(string='This is some text', color='Red_L')
    print(colorize(s, color_func=s.color), end=" ") # Red_L is applied directly
    print(colorize(s.str, pattern='alicesgm')) # mapping defaults to user_to_color
    print(colorize(s.str, color_func=s.color, bg_color='BlueBG')) # bg and fg colors applied directly

    state = ColorStr('running. coloring according to node state')
    print(colorize(state.str, mapping=nodestate_to_color, pattern=state.initial))
    """
    bg_color = bg_color if bg_color else "NOBG"
    if not mapping:
        mapping = model.user_to_color
    palette = MVU_palette(model)
    try:
        name = color_func if color_func else mapping[pattern]
        ansi_color = palette.get(name, color_to_code[name])
    except KeyError:
        return text
    else:
        if bold and ansi_color[0] in "01":
            ansi_color = "1" + ansi_color[1:]
        if model.args.COLOR == "ON" and pattern != "account_not_colored":
            text = "\033[%(fg_color)s%(bg_color)sm%(text)s\033[0;m" % {"fg_color": ansi_color, "bg_color": palette.get(bg_color, color_to_code[bg_color]), "text": text}

        return text


class QueueColors(Mapping[str, str]):
    """Queue name to colour: qtopconf queue_color_mappings first, then colormap's built-in queue_to_color.

    A mapping rule is a regular expression that must match the whole queue name (gpu.* covers gpu
    and gpu-low); the last matching rule wins, as for user_color_mappings. Built-in names match
    exactly. Each name is resolved once, on first lookup; get() returns its default for a queue no
    rule or built-in name colours.
    """

    def __init__(self, rules: Iterable[Mapping[str, str]], defaults: Mapping[str, str]) -> None:
        self._rules = [(re.compile(pattern), color) for rule in rules for pattern, color in rule.items()][::-1]
        self._defaults = defaults
        self._resolved: Dict[str, str] = {}

    def __getitem__(self, name: str) -> str:
        if name not in self._resolved:
            color = next((color for rx, color in self._rules if isinstance(name, str) and rx.fullmatch(name)), None)
            self._resolved[name] = self._defaults[name] if color is None else color  # KeyError: an uncoloured queue
        return self._resolved[name]

    def __iter__(self) -> Iterator[str]:
        return iter(dict(self._defaults, **self._resolved))

    def __len__(self) -> int:
        return len(dict(self._defaults, **self._resolved))


class MVU_Model(object):
    """Everything one qtop frame needs: configuration, options, viewport, scheduler backend, snapshot and colour maps."""

    def __init__(
        self,
        config: Dict[str, Any],
        args: Any,
        viewport: Any,
        backend: Any = None,
        display_overrides: Optional[Dict[str, Any]] = None,
        snapshot: Any = None,
        user_to_color: Optional[Dict[str, str]] = None,
        nodestate_to_color: Optional[Dict[str, str]] = None,
        package_path: str = "",
        help_file: str = "",
    ) -> None:
        self.config, self.args, self.viewport = config, args, viewport
        self.backend, self.scheduler = backend, getattr(backend, "display_scheduler", backend.get_mnemonic()) if backend is not None else ""
        self.display_overrides = {} if display_overrides is None else display_overrides
        self.snapshot, self.user_to_color = snapshot, {} if user_to_color is None else user_to_color
        self.nodestate_to_color = {} if nodestate_to_color is None else nodestate_to_color
        self.queue_to_color = QueueColors((config or {}).get("queue_color_mappings") or [], queue_to_color)
        self.package_path, self.help_file = package_path, help_file
        self.transposed_sections: List[str] = []
        self.user_details: Dict[str, Any] = {}
        # Frame time and terminal facts the runtime captured (ui.terminal.capture_terminal), so the
        # view reads no clock or environment; None only for models built outside the main loop.
        self.terminal: Optional[TerminalInfo] = None

    def MVU_colorize(self, *args: Any, **kwargs: Any) -> Any:
        """Colour text with this model's colour maps; see MVU_colorize."""
        return MVU_colorize(self, *args, **kwargs)

    def MVU_node_job_ids(self, node: Mapping[str, Any]) -> Set[str]:
        """Return the job IDs on a node, including the backend's extra node job fields."""
        return MVU_node_job_ids(node, self.backend)

    def MVU_reset_sigpipe(self) -> None:
        """Restore the default SIGPIPE action, so piping into head exits quietly."""
        value = getattr(signal, "SIGPIPE", None)
        if value is not None:
            signal.signal(value, signal.SIG_DFL)


def MVU_node_job_ids(node: Mapping[str, Any], backend: Any = None) -> Set[str]:
    """Return the job IDs on a node: its core map plus the standard and backend-specific job fields."""
    jobs = set(node["core_job_map"].values())
    fields = extensions().node_job_fields if backend is None else set(extensions().node_job_fields).union(backend.node_job_fields)
    for field in fields:
        jobs.update(node.get(field, []))
    return jobs


def MVU_queue_layout(model: "MVU_Model", queues: Optional[Mapping[str, Any]] = None) -> str:
    """Resolve explicit queue layouts before the default width-based expansion."""
    layout = model.display_overrides.get("queue_summary_layout")
    if isinstance(layout, str):
        return layout
    if "queue_summary_expanded" in model.display_overrides:
        return "expanded" if model.display_overrides["queue_summary_expanded"] else "compact"
    if getattr(model.args, "EXPAND_QUEUES", False):
        return "expanded"
    if getattr(model.args, "NO_WRAP_QUEUES", True):
        return "clipped"
    if getattr(model.args, "WATCH", False) and model.viewport:
        queues = getattr(model.snapshot, "queues_dict", {}) if queues is None else queues
        text = "".join("%s*: %s + %s | " % (name, queue.run, queue.queued) for name, queue in queues.items())
        note = getattr(model.backend, "blocked_queue_note", "")
        if len("Queueing : * implies blocked" + note + text) > model.viewport.h_term_size:
            return "expanded"
    return "compact"


def _clear_one_view_rule(next_model: "MVU_Model") -> str:
    """Esc: clear the filter, else the highlight, else the sort; return the notice."""
    overrides = next_model.display_overrides
    for key, name in (("filtering", "Filter"), ("highlight", "Highlight")):
        if describe_rules(overrides.get(key, next_model.config.get(key)) or ()):
            overrides[key] = []
            next_model.viewport.reset_display()
            return name + " cleared"
    if overrides.get("user_sort") or "sort_reverse" in overrides:
        overrides["user_sort"] = []
        overrides.pop("sort_reverse", None)
        next_model.viewport.reset_display()
        return "Sort cleared"
    return "Nothing to clear"


def _change_sort(next_model: "MVU_Model", message: str) -> str:
    """< and > move the main sort key through SORT_KEYS, keeping the others after it; I reverses."""
    overrides = next_model.display_overrides
    if message == "I":
        overrides["sort_reverse"] = not overrides.get("sort_reverse", (next_model.config.get("sorting") or {}).get("reverse", False))
    else:
        labels = [label for label, _ in overrides.get("user_sort") or ()]
        cycle = [label for _, label in SORT_KEYS]
        index = cycle.index(labels[0]) if labels and labels[0] in cycle else (-1 if message == ">" else 0)
        first = cycle[(index + (1 if message == ">" else -1)) % len(cycle)]
        overrides["user_sort"] = [(label, []) for label in [first] + [label for label in labels[1:] if label != first]]
    next_model.viewport.reset_display()
    return "Sort: " + (describe_sort([label for label, _ in overrides.get("user_sort") or ()], overrides.get("sort_reverse", False)) or "none")


DISPLAY_TOGGLE_KEYS = ("t", "S", "Q", "m", "1", "2", "3", "4", "p", "P", "F", "?", "r")


def _toggle_display(model: "MVU_Model", next_model: "MVU_Model", message: str) -> str:
    """Apply one display toggle key to next_model's overrides; return its notice."""
    if message == "t":
        next_model.display_overrides["transpose_wn_matrices"] = not next_model.display_overrides.get("transpose_wn_matrices", next_model.config["transpose_wn_matrices"])
        next_model.viewport.reset_display()
        return "Transposing matrix..."
    if message == "S":
        stacked = not next_model.display_overrides.get("stack_jobs_per_node", next_model.config.get("stack_jobs_per_node", False))
        next_model.display_overrides["stack_jobs_per_node"] = stacked
        return "Stacking jobs per node" if stacked else "Showing jobs on their scheduler cores"
    if message == "Q":
        layouts = ("compact", "expanded", "clipped", "hidden")
        layout = layouts[(layouts.index(MVU_queue_layout(model)) + 1) % len(layouts)]
        next_model.display_overrides["queue_summary_layout"] = layout
        return "Queueing layout: " + layout
    if message == "m":
        mapping = "queue_to_color" if next_model.display_overrides.get("core_coloring", "user_to_color") == "user_to_color" else "user_to_color"
        next_model.display_overrides["core_coloring"] = mapping
        return "Changing to " + ("queue" if mapping == "queue_to_color" else "user")
    if message in ("1", "2", "3", "4"):  # as -1 through -4, toggle the four independent sections
        key = "SHOW_ACCOUNT_TOTALS" if message == "4" else "sect_%s_off" % message
        next_model.display_overrides[key] = not next_model.display_overrides.get(key, getattr(next_model.args, key, message == "4"))
        return "Toggling section 4 (Account totals)" if message == "4" else "Toggling section " + message
    if message in ("p", "P"):
        order = MVU_palette_order(next_model)
        current = next_model.display_overrides.get("palette", order[0])
        next_model.display_overrides["palette"] = order[(order.index(current) + (1 if message == "p" else -1)) % len(order)] if current in order else order[0]
        return "Palette: %s" % next_model.display_overrides["palette"]
    if message == "F":
        next_model.display_overrides["force_names"] = not next_model.display_overrides.get("force_names", False)
        return "Toggling full-name/incremental nr WN labels"
    if message == "?":
        next_model.viewport.reset_display()
        # UI state records only that help is shown; the runtime, which owns the files, opens help_file.
        if next_model.display_overrides.pop("show_help", False) is False:
            next_model.display_overrides["show_help"] = True
        return "opening help..."
    if message == "r":
        mode = (next_model.display_overrides.get("rem_empty_corelines", next_model.config["rem_empty_corelines"]) + 1) % 3
        next_model.display_overrides["rem_empty_corelines"] = mode
        return ("Showing all corelines", 'Hiding not-really-there ("#") corelines', 'Hiding all unused ("#" and "_") corelines')[mode]
    raise ValueError("not a display toggle key: %r" % message)


def MVU_update(model: "MVU_Model", message: str, payload: Any = None) -> Tuple["MVU_Model", Tuple[Tuple[str, Optional[str]], ...]]:
    """Return the next model and effect requests without performing terminal or scheduler I/O."""
    keys = set(NAVIGATION_KEYS) | {
        "snapshot",
        "layout",
        "terminal",
        "t",
        "S",
        "Q",
        "m",
        "q",
        "F",
        "s",
        "f",
        "H",
        "?",
        "r",
        "p",
        "P",
        "1",
        "2",
        "3",
        "4",
        "/",
        ":",
        "n",
        "N",
        "\\",
        "*",
        "\x1b",
        "<",
        ">",
        "I",
        "u",
    }
    if message not in keys:
        return model, ()
    next_model = copy.copy(model)
    next_model.display_overrides = model.display_overrides.copy()
    next_model.viewport = copy.copy(model.viewport)
    effects: List[Tuple[str, Optional[str]]] = []
    if message == "snapshot":
        if payload is None:
            raise ValueError("Snapshot update requires collected data")
        next_model.snapshot, next_model.config, next_model.args, next_model.backend, next_model.user_to_color, next_model.nodestate_to_color = payload
        next_model.scheduler = getattr(next_model.backend, "display_scheduler", next_model.backend.get_mnemonic())
    elif message == "layout":
        next_model.viewport = copy.copy(payload)
    elif message == "terminal":
        next_model.terminal = payload
    elif message in NAVIGATION_KEYS:
        method, text, bounded = NAVIGATION_KEYS[message]
        moved = getattr(next_model.viewport, method)()
        effects.append(("notice", text if not bounded or moved else "Staying put"))
    elif message in ("/", ":", "n", "N"):
        effects.append(({"/": "search", ":": "line", "n": "search_next", "N": "search_previous"}[message], None))
    elif message == "\x1b":
        effects.append(("notice", _clear_one_view_rule(next_model)))
    elif message in ("<", ">", "I"):
        effects.append(("notice", _change_sort(next_model, message)))
    elif message in DISPLAY_TOGGLE_KEYS:
        effects.append(("notice", _toggle_display(model, next_model, message)))
    else:
        effects.append(({"q": "quit", "s": "sort", "f": "filter", "\\": "filter", "H": "highlight", "*": "highlight", "u": "user_highlight"}[message], None))
    return next_model, tuple(effects)
