## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Load and prepare qtop configuration without runtime-global dependencies."""

import copy
import difflib
import logging
import os
import re
import sys
import time
from math import isfinite
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping, NamedTuple, Set, Tuple, cast

if TYPE_CHECKING:
    from typing import Final

    from qtop_py.core_state_types import Config

from qtop_py import core_yaml_parser as yaml_parser
from qtop_py import fileutils
from qtop_py.colormap import NODE_STATE_BG_TIERS, color_to_code, nodestate_backgrounds_default, nodestate_to_color_default, user_to_color_default
from qtop_py.constants import (
    MAX_USER_ACCOUNTS_HEADER_LEN,
    NODE_FIELDS,
    PALETTES_YAML,
    QTOPCONF_YAML,
    SYMBOL_LONG_TAIL_USER,
    SYMBOL_UNKNOWN_NODE_STATE,
    SYSTEM_CONF,
    USER_ID_RANKING_COUNT_KEYS,
    USER_ID_RANKING_NAME_KEYS,
)
from qtop_py.core_errors import OperationalError
from qtop_py.core_process import DEFAULT_SCHEDULER_COMMAND_TIMEOUT
from qtop_py.core_safety import ResourceLimitError, literal_eval, visible_text
from qtop_py.schedulers import registry
from qtop_py.schedulers.gpu import ACCELERATOR_KINDS

logger = logging.getLogger(__name__)

FILTER_KINDS: "Final" = tuple(prefix + kind for prefix in ("include_", "or_include_", "exclude_") for kind in ("node_states", "name_patterns", "numbers", "accelerators")) + (
    "include_queues",
)
HIGHLIGHT_KINDS: "Final" = tuple(prefix + kind for prefix in ("include_", "or_include_") for kind in ("user_pat", "queue", "user_id"))

# Parsed YAML layers by path, each with the stat signature it was parsed under.
# Watch mode reloads the configuration every frame; an unchanged file is
# deep-copied from here instead of being re-parsed, and any edit (new mtime,
# ctime, size or inode) or removal invalidates its entry.
_LAYER_CACHE: Dict[str, Tuple[Tuple[int, ...], Dict[str, Any]]] = {}
# A file modified within this many seconds of being read is not cached: an edit
# in the same mtime tick could otherwise keep an identical signature.
RACY_WINDOW_S: "Final" = 2.0


def _stat_signature(path: str) -> Tuple[int, ...]:
    st = os.stat(path)
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def parse_layer(path: str) -> Dict[str, Any]:
    """Parse one YAML layer, reusing the last parse while the file is unchanged.

    Returns a fresh deep copy each call, so callers may mutate their frame's
    configuration without touching the cache or other frames. Missing or
    unreadable files and parse errors propagate from yaml_parser.parse and are
    never cached.
    """
    key = os.path.abspath(path)  # watch mode may chdir between frames
    try:
        signature = _stat_signature(path)
    except OSError:
        _LAYER_CACHE.pop(key, None)
        return yaml_parser.parse(path, strict=True)  # uncached: the parser raises the same errors as before caching
    cached = _LAYER_CACHE.get(key)
    if cached is not None and cached[0] == signature:
        return copy.deepcopy(cached[1])
    layer = yaml_parser.parse(path, strict=True)  # stat first: an edit during the parse changes the signature
    if time.time() - signature[3] / 1e9 > RACY_WINDOW_S:
        _LAYER_CACHE[key] = (signature, copy.deepcopy(layer))
    else:
        _LAYER_CACHE.pop(key, None)
    return layer


def clear_layer_cache() -> None:
    """Forget every cached configuration and palette layer."""
    _LAYER_CACHE.clear()


def literal(value: Any) -> Any:
    """Evaluate a Python literal, or return the value unchanged if it is not one."""
    try:
        return literal_eval(value)
    except ResourceLimitError:
        raise
    except (ValueError, SyntaxError, TypeError):
        return value


def _require(condition: object, path: str, expected: str) -> None:
    if not condition:
        raise ValueError("%s: expected %s" % (path, expected))


def _integer(value: Any, path: str, minimum: int = 0) -> None:
    value = literal(value)
    _require(type(value) is int and value >= minimum, path, "an integer >= %s" % minimum)


def _mapping(value: Any, path: str) -> Any:
    _require(isinstance(value, dict), path, "a mapping")
    return value


def _text(value: Any, path: str) -> None:
    _require(isinstance(value, str) and bool(value.strip()), path, "nonempty text")


def validate_config(config: Any) -> None:
    """Check merged defaults/overrides; retain extensible backend-specific keys."""
    # `config: Any` in the validators: the input is untrusted and these checks establish its shape.
    _mapping(config, "configuration")
    _validate_scalars(config)
    _validate_runtime(config)
    _validate_colors(config)
    _validate_palettes(config)
    _validate_state_columns(config)
    _validate_rules(config)
    _validate_display(config)
    _validate_user_id_ranking(config)
    _validate_user_accounts_header(config)
    _validate_matrix(config)
    _validate_commands(config)


def _flag(value: Any, path: str) -> None:
    """Require a Python boolean: literal() keeps false, no and off as text, and nonempty text is true."""
    value = literal(value)
    _require(type(value) in (bool, int) and value in (False, True), path, "True, False, 0 or 1, not %r" % (value,))


def _validate_scalars(config: Any) -> None:
    """Required text, flag and counter settings."""
    for key in ("scheduler", "savepath", "vertical_separator", "non_existent_node_symbol"):
        _text(config.get(key), key)
    for key in ("transpose_wn_matrices", "fill_with_user_firstletter", "overwrite_sample_file", "stack_jobs_per_node"):
        _flag(config.get(key, False) if key == "stack_jobs_per_node" else config.get(key), key)
    for key in ("vertical_separator_every_X_columns", "rem_empty_corelines", "exotic_starting_wn_nr"):
        _integer(config.get(key, 0), key)


def _validate_runtime(config: Any) -> None:
    """Command timeout, polling policy, experimental web endpoint, node id symbols and sorting."""
    collection_settings(config)
    _seconds(config.get("poll_min_interval", 0), "poll_min_interval")
    _flag(config.get("poll_min_interval_enforced", False), "poll_min_interval_enforced")
    host = config.get("experimental_web_host", "127.0.0.1")
    _require(
        isinstance(host, str) and bool(host) and ":" not in host and not any(char.isspace() or ord(char) < 32 for char in host),
        "experimental_web_host",
        "a nonempty IPv4 address or hostname",
    )
    port = literal(config.get("experimental_web_port", 8080))
    _require(type(port) is int and 1 <= port <= 65535, "experimental_web_port", "an integer from 1 to 65535")
    switch(config.get("experimental_web_public", False), "experimental_web_public")
    ids = config.get("possible_ids")
    _require(isinstance(ids, (str, list, tuple)) and bool(ids), "possible_ids", "a nonempty sequence of single characters")
    _require(all(isinstance(symbol, str) and len(symbol) == 1 for symbol in ids), "possible_ids", "single characters")
    sorting = _mapping(config.get("sorting"), "sorting")
    _flag(sorting.get("reverse", False), "sorting.reverse")
    order = sorting.get("user_sort")
    _require(order is None or isinstance(order, list) and all(isinstance(item, str) for item in order), "sorting.user_sort", "a list of sort names or null")


def _seconds(value: Any, path: str) -> float:
    """Return value as non-negative finite seconds, or raise ValueError naming path."""
    value = literal(value)
    try:
        seconds = float(value)
        _require(not isinstance(value, bool) and isfinite(seconds) and seconds >= 0, path, "non-negative finite seconds")
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("%s: expected non-negative finite seconds" % path) from error
    return seconds


def poll_interval(config: Mapping[str, Any], args: Any = None) -> float:
    """Return the effective minimum seconds between live scheduler queries; 0 means no floor.

    --min-poll-interval wins over poll_min_interval from any layer or -o, but never goes below a
    floor the site enforces in /etc/qtop.conf.
    """
    requested = getattr(args, "MIN_POLL_INTERVAL", None)
    seconds = _seconds(config.get("poll_min_interval", 0) if requested is None else requested, "poll_min_interval")
    floor = getattr(args, "_site_poll_floor", 0.0)  # kept on args, out of reach of later layers and -o
    if seconds < floor:
        logger.debug("Site polling policy raises the minimum poll interval from %gs to %gs", seconds, floor)
    return max(seconds, floor)


class CollectionSettings(NamedTuple):
    """Validated settings consumed by live scheduler collection."""

    SAVEPATH: str
    TIMEOUT: float


def collection_settings(config: Mapping[str, Any]) -> CollectionSettings:
    """Validate the collection boundary while retaining extension configuration."""
    SAVEPATH = config["savepath"]
    _text(SAVEPATH, "savepath")
    TIMEOUT = config.get("scheduler_command_timeout", DEFAULT_SCHEDULER_COMMAND_TIMEOUT)
    try:
        _require(not isinstance(TIMEOUT, bool) and isfinite(float(TIMEOUT)) and float(TIMEOUT) > 0, "scheduler_command_timeout", "positive finite seconds")
        return CollectionSettings(cast(str, SAVEPATH), float(TIMEOUT))
    except (TypeError, ValueError, OverflowError) as error:
        raise ValueError("scheduler_command_timeout: expected positive finite seconds") from error


def _validate_user_id_ranking(config: "Config") -> None:
    """Distinct count keys in any order, then exactly one name key last, so ID assignment is a total order."""
    USER_ID_RANKING = config.get("user_id_ranking")
    if USER_ID_RANKING is None:
        return
    expected = "a list of distinct %s keys ending in %s" % ("/".join(USER_ID_RANKING_COUNT_KEYS), " or ".join(USER_ID_RANKING_NAME_KEYS))
    _require(isinstance(USER_ID_RANKING, list) and bool(USER_ID_RANKING), "user_id_ranking", expected)
    COUNT_KEYS, NAME_KEY = USER_ID_RANKING[:-1], USER_ID_RANKING[-1]
    _require(NAME_KEY in USER_ID_RANKING_NAME_KEYS, "user_id_ranking", expected)
    _require(all(key in USER_ID_RANKING_COUNT_KEYS for key in COUNT_KEYS), "user_id_ranking", expected)
    _require(len(set(COUNT_KEYS)) == len(COUNT_KEYS), "user_id_ranking", expected)


def _validate_user_accounts_header(config: "Config") -> None:
    """Single-line note, possibly empty; control characters are escaped at render time."""
    USER_ACCOUNTS_HEADER = config.get("user_accounts_header")
    if USER_ACCOUNTS_HEADER is None:
        return
    _require(
        isinstance(USER_ACCOUNTS_HEADER, str) and "\n" not in USER_ACCOUNTS_HEADER and len(USER_ACCOUNTS_HEADER) <= MAX_USER_ACCOUNTS_HEADER_LEN,
        "user_accounts_header",
        "single-line text of at most %d characters" % MAX_USER_ACCOUNTS_HEADER_LEN,
    )


def accelerator_map_placement(value: Any) -> str:
    """Return where the job-ID lines of the accelerator map go: before or after the node matrix, or off (the default).

    The matrix itself always shows each device's user, as for cores; these lines add job IDs.
    YAML text and Python values both work: before/after, and true/false/on/off/yes/no/1/0
    (true means before). Raise ValueError otherwise.
    """
    text = str(value).strip().lower()
    if text in ("before", "true", "on", "yes", "1"):
        return "before"
    if text in ("after",):
        return "after"
    if text in ("off", "false", "no", "0", "none"):
        return "off"
    raise ValueError("accelerator_map: expected before, after or false")


def matrix_accelerators(value: Any) -> Tuple[str, ...]:
    """Return the accelerator kinds to display, in ACCELERATOR_KINDS order: matrix cells, job-ID lines and block notes.

    Takes "gpu, tpu", a YAML list, all/true (every kind, the default) or none/false (CPUs only).
    Display only: collection, exports, -A and replay keep every device. Raise ValueError otherwise.
    """
    if isinstance(value, (list, tuple)):
        value = ",".join(str(item) for item in value)
    names = [name for name in re.split(r"[\s,\[\]]+", str(value).strip().lower()) if name]
    if names in (["all"], ["true"]):
        return tuple(ACCELERATOR_KINDS)
    if names in ([], ["none"], ["false"], ["off"]):
        return ()
    unknown = [name for name in names if name not in ACCELERATOR_KINDS]
    if unknown:
        raise ValueError("matrix_accelerators: expected all, none or some of %s, not %s" % (", ".join(ACCELERATOR_KINDS), ", ".join(unknown)))
    return tuple(kind for kind in ACCELERATOR_KINDS if kind in names)


def switch(value: Any, key: str) -> bool:
    """Return a yes/no setting as a bool: YAML text and Python values (true/false, yes/no, on/off, 1/0)."""
    text = str(value).strip().lower()
    if text in ("true", "yes", "on", "1"):
        return True
    if text in ("false", "no", "off", "0", "none", ""):
        return False
    raise ValueError("%s: expected true or false" % key)


def _validate_display(config: Any) -> None:
    """Display sections, then each backend's own settings (check_config)."""
    for backend in registry.PLUGIN_BATCH_SYSTEMS:
        if "check_config" in vars(backend):
            backend.check_config(config)
    parts = config.get("user_display_parts")
    allowed = ("job_accounting_summary", "workernodes_matrix", "user_accounts_pool_mappings")
    _require(isinstance(parts, list) and len(parts) <= 3 and all(part in allowed for part in parts), "user_display_parts", "up to three known display sections")
    accelerator_map_placement(config.get("accelerator_map", "off"))
    switch(config.get("experimental_nvlink_blocks", False), "experimental_nvlink_blocks")
    matrix_accelerators(config.get("matrix_accelerators", "all"))


def _compiles(pattern: str) -> bool:
    try:
        re.compile(pattern)
    except re.error:
        return False
    return True


def _validate_colors(config: Any) -> None:
    """User, node-state and queue color mappings."""
    for key in ("user_color_mappings", "nodestate_color_mappings", "queue_color_mappings"):
        entries = config.get(key)
        _require(isinstance(entries, list) or not entries, key, "a list of mappings")
        for entry in entries or []:
            _mapping(entry, key)
            _require(all(isinstance(pattern, str) and isinstance(color, str) for pattern, color in entry.items()), key, "text patterns and color names")
            if key == "queue_color_mappings":  # compiled when the display starts, so a bad pattern is a config error here
                for pattern, color in entry.items():
                    _require(_compiles(pattern), key, "valid regular expressions, not %r" % pattern)
                    _require(color in color_to_code, key, "colour names from colormap.py, not %r" % color)
    backgrounds = config.get("nodestate_backgrounds") or {}
    _require(
        isinstance(backgrounds, dict) and set(backgrounds) <= set(nodestate_backgrounds_default), "nodestate_backgrounds", "a mapping of availability or health to tier colours"
    )
    for scheme, tiers in backgrounds.items():
        key = "nodestate_backgrounds." + scheme
        tiers = tiers or {}
        _require(isinstance(tiers, dict) and all(tier in NODE_STATE_BG_TIERS for tier in tiers), key, "a mapping of %s to colormap color names" % ", ".join(NODE_STATE_BG_TIERS))
        _require(all(colour in color_to_code for colour in tiers.values()), key, "colormap color names")
    colours = config.get("summary_colours")
    _require(not colours or (isinstance(colours, list) and all(colour in color_to_code for colour in colours)), "summary_colours", "a list of colormap color names")


def _validate_palettes(config: Any) -> None:
    """Palettes from palettes.yaml: PALETTES names defined palettes, each mapping colour names to SGR codes."""
    palettes = _mapping(config.get("palettes") or {}, "palettes")
    order = palettes.get("PALETTES", ["default"])
    _require(isinstance(order, list) and order and all(name == "default" or name in palettes for name in order), "palettes.PALETTES", "a list of defined palette names")
    for name, codes in palettes.items():
        valid = isinstance(codes, dict) and all(colour in color_to_code and re.fullmatch(r"[0-9]+(;[0-9]+)*", str(code)) for colour, code in codes.items())
        _require(name == "PALETTES" or valid, "palettes." + name, "colormap colour names mapped to SGR codes (digits and ;)")


def load_palettes(directories: Tuple[str, ...]) -> Dict[str, Any]:
    """Merge palettes.yaml from each directory in turn, palette by palette and colour by colour."""
    palettes: Dict[str, Any] = {}
    for directory in directories:
        try:
            layer = parse_layer(os.path.join(directory, PALETTES_YAML))
        except FileNotFoundError:
            continue
        for name, entries in layer.items():
            palettes[name] = entries if name == "PALETTES" or not isinstance(entries, dict) else dict(palettes.get(name, {}), **entries)
    return palettes


def _validate_state_columns(config: Any) -> None:
    """accounts_states and summary_states must name known state keys."""
    known_states = {"other_of_user", "unknown_of_user"} | {str(key) for states in (config.get("state_abbreviations") or {}).values() for key in (states or {}).values()}
    for key in ("accounts_states", "summary_states"):
        entries = config.get(key)
        _require(entries is None or isinstance(entries, list) and bool(entries), key, "a nonempty list of state keys")
        for entry in entries or ():
            if isinstance(entry, dict):
                _require(len(entry) == 1 and all(isinstance(label, str) and bool(label.strip()) for label in entry.values()), key, "state keys or {state key: label} mappings")
                entry = next(iter(entry))
            _require(entry in known_states, key, "state keys from state_abbreviations, other_of_user or unknown_of_user")


def _validate_rules(config: Any) -> None:
    """Filtering and highlight rules: each maps a known kind to its values."""
    for key, kinds in (("filtering", FILTER_KINDS), ("highlight", HIGHLIGHT_KINDS)):
        rules = config.get(key) or []
        expected = "a list of rules such as {%s: [value, ...]}" % kinds[0]
        _require(isinstance(rules, (list, tuple)), key, expected)
        for rule in rules:
            _require(isinstance(rule, dict) and bool(rule) and set(rule) <= set(kinds), key, expected + ", not %r" % (rule,))
            _require(all(isinstance(values, (list, tuple, str)) for values in rule.values()), key, expected + ", not %r" % (rule,))


def _validate_matrix(config: Any) -> None:
    """Worker-node matrix definitions and terminal size."""
    matrices = config.get("workernodes_matrix")
    _require(isinstance(matrices, list) and bool(matrices), "workernodes_matrix", "a nonempty list of mappings")
    for index, entry in enumerate(matrices):
        _mapping(entry, "workernodes_matrix[%s]" % index)
        _require(len(entry) == 1, "workernodes_matrix[%s]" % index, "one matrix definition")
        for name, settings in entry.items():
            _mapping(settings, "workernodes_matrix.%s" % name)
            colors = settings.get("colors", [])
            pairs = [entry.rsplit(None, 1) for entry in yaml_parser.fix_config_list(colors)] if isinstance(colors, list) else [[]]
            _require(
                all(len(pair) == 2 and pair[1] in color_to_code for pair in pairs), "workernodes_matrix.%s.colors" % name, "[value Color, ...], with color names from colormap.py"
            )
    labels = _mapping(matrices[0].get("wn id lines"), "workernodes_matrix[0].wn id lines")
    for key in ("max_len", "min_masking_threshold", "user_cut_matrix_width"):
        _integer(labels.get(key), "workernodes_matrix.wn id lines.%s" % key, 1 if key == "max_len" else 0)
    _require(
        isinstance(labels.get("alt_label_colors"), list) and bool(labels["alt_label_colors"]) and all(isinstance(color, str) for color in labels["alt_label_colors"]),
        "workernodes_matrix.wn id lines.alt_label_colors",
        "a nonempty list of color names",
    )
    if "term_size" in config:
        size = literal(config["term_size"])
        _require(isinstance(size, (list, tuple)) and len(size) == 2, "term_size", "[rows, columns]")
        _require(all(type(literal(value)) is int and literal(value) > 0 for value in size), "term_size", "two positive integers")


def _validate_commands(config: Any) -> None:
    """Scheduler command pairs, signature commands and extract_info."""
    for key in ("schedulers", "signature_commands", "state_abbreviations"):
        _mapping(config.get(key), key)
    for name, entries in config["schedulers"].items():
        for key, command in _mapping(entries, "schedulers.%s" % name).items():
            path = "schedulers.%s.%s" % (name, key)
            _text(command, path)
            _require(", " in command and all(part.strip() for part in command.split(", ", 1)), path, "a filename, command pair")
    for name, command in config["signature_commands"].items():
        _text(command, "signature_commands.%s" % name)
    order = config.get("detection_order", [])
    _require(isinstance(order, list), "detection_order", "a list of backend names")
    for index, name in enumerate(order):
        _text(name, "detection_order[%d]" % index)
    info = config.get("extract_info")
    if info:
        _mapping(info, "extract_info")
        _integer(info.get("field_to_use", 5), "extract_info.field_to_use", 2)
        _require(info.get("regex") is None or isinstance(info["regex"], str), "extract_info.regex", "text or null")


def configured_separator(config: Dict[str, Any]) -> Any:
    """Return the matrix column separator, without quotes."""
    separator = config.get("SEPARATOR", config.get("vertical_separator", "|"))
    return separator.replace("'", "") if isinstance(separator, str) else separator


def reserved_user_symbols(config: Dict[str, Any]) -> Set[str]:
    """Return the symbols that may not serve as user IDs."""
    return set(
        symbol
        for symbol in (
            config.get("non_existent_node_symbol", "#"),
            configured_separator(config),
            "_",
            SYMBOL_LONG_TAIL_USER,
            SYMBOL_UNKNOWN_NODE_STATE,
        )
        if symbol
    )


def available_possible_ids(config: Dict[str, Any]) -> List[str]:
    """Return the configured user ID symbols, minus the reserved ones."""
    reserved_symbols = reserved_user_symbols(config)
    return [symbol for symbol in config["possible_ids"] if symbol not in reserved_symbols]


def normalize_config(raw_config: Dict[str, Any]) -> Dict[str, Any]:
    """Return a runtime-ready configuration without mutating parser output."""
    config = copy.deepcopy(raw_config)
    config["possible_ids"] = list(config["possible_ids"])
    for key in (
        "transpose_wn_matrices",
        "fill_with_user_firstletter",
        "vertical_separator_every_X_columns",
        "overwrite_sample_file",
    ):
        config[key] = literal(config[key])
    config["stack_jobs_per_node"] = bool(literal(config.get("stack_jobs_per_node", False)))
    config["accelerator_map"] = accelerator_map_placement(config.get("accelerator_map", "off"))
    config["experimental_nvlink_blocks"] = switch(config.get("experimental_nvlink_blocks", False), "experimental_nvlink_blocks")
    config["matrix_accelerators"] = matrix_accelerators(config.get("matrix_accelerators", "all"))
    config["sorting"]["reverse"] = literal(config["sorting"].get("reverse", "0"))
    wn_id_lines = config["workernodes_matrix"][0]["wn id lines"]
    config["ALT_LABEL_COLORS"] = yaml_parser.fix_config_list(wn_id_lines["alt_label_colors"])
    config["SEPARATOR"] = config["vertical_separator"].replace("'", "")
    config["USER_CUT_MATRIX_WIDTH"] = int(wn_id_lines["user_cut_matrix_width"])
    for key in ("user_color_mappings", "nodestate_color_mappings", "queue_color_mappings", "remapping"):
        config[key] = config.get(key) or []  # YAML leaves an empty list as None
    return config


def color_map(defaults: Mapping[str, str], rules: List[Mapping[str, str]]) -> Dict[str, str]:
    """Return defaults overlaid with a list of one-entry YAML mappings, later rules winning."""
    return {**defaults, **{name: color for rule in rules for name, color in rule.items()}}


# Keys qtop reads, for -o. Not taken from the loaded configuration alone: a replayed snapshot may predate some.
OPTION_KEYS: "Final" = frozenset(
    """
    accelerator_map accounts_states auto_delete_old_output_files_after core_coloring detection_order
    exotic_starting_wn_nr experimental_gpu_pairs experimental_hardware_map
    experimental_nvlink_blocks experimental_queue_nodes experimental_web_host experimental_web_port
    experimental_web_public
    extract_info fill_with_user_firstletter filtering highlight horizontal_separator
    kubernetes_cpu_accounting kubernetes_ignore_pods matrix_accelerators nodestate_backgrounds
    nodestate_color_mappings non_existent_node_symbol oar_node_state_mappings occupancy_column_order
    overwrite_sample_file palettes percentage poll_min_interval poll_min_interval_enforced
    possible_ids queue_color_mappings rem_empty_corelines remapping replay_last savepath scheduler
    scheduler_command_timeout schedulers sge_whole_queues signature_commands sorting
    stack_jobs_per_node state_abbreviations summary_colours summary_states term_size
    transpose_wn_matrices user_accounts_header user_color_mappings user_display_parts
    user_id_ranking vertical_separator vertical_separator_every_X_columns workernodes_matrix
    """.split()
)
DERIVED_KEYS: "Final" = frozenset(("ALT_LABEL_COLORS", "SEPARATOR", "USER_CUT_MATRIX_WIDTH"))  # computed by normalize_config


_REPORTED_KEYS: Set[Tuple[str, str]] = set()  # watch mode reads the layers again for every frame


def _suggestion(key: str, known: Iterable[str]) -> str:
    """Return a hint at the known key closest to key, or nothing."""
    close = difflib.get_close_matches(key, sorted(known), n=1)
    return "; did you mean %r?" % close[0] if close else ""


def report_unknown_keys(layer: Mapping[str, Any], known: Set[str], path: str) -> None:
    """Warn once about each key of a configuration file that qtop does not read, most likely a typing error."""
    _report_unknown(layer, known, path)
    backends = registry.discover_qtop_batch_systems()
    for section in BACKEND_SECTIONS:
        names = layer.get(section)
        if isinstance(names, dict):
            _report_unknown(names, set(backends), path, section + ".")
            for name in backends.keys() & names.keys() if section == "schedulers" else ():
                if isinstance(names[name], dict):
                    _report_unknown(names[name], set(backends[name].default_commands), path, "schedulers.%s." % name)


def _report_unknown(layer: Mapping[str, Any], known: Set[str], path: str, prefix: str = "") -> None:
    for key in sorted(str(key) for key in layer if key not in known):
        if (path, prefix + key) not in _REPORTED_KEYS:
            _REPORTED_KEYS.add((path, prefix + key))
            message = visible_text("%s: qtop does not read the key %r%s" % (path, prefix + key, _suggestion(key, known)))
            logger.warning(message)
            sys.stderr.write("qtop: warning: %s\n" % message)


def check_option_key(key: str, config: Mapping[str, Any]) -> None:
    """Raise OperationalError for a -o key qtop does not read, suggesting the closest known key."""
    known = (set(config) - DERIVED_KEYS) | OPTION_KEYS
    if key not in known:
        raise OperationalError("Unknown -o key %r%s." % (key, _suggestion(key, known)))


def get_key_val_from_option_string(string: str) -> Tuple[str, Any]:
    """Split a -o KEY=VALUE option; raise OperationalError if it is malformed."""
    key, separator, val = string.partition("=")
    if not separator or not key.strip():
        raise OperationalError("Invalid -o option %r; expected KEY=VALUE." % string)
    return key, val


def update_config_with_cmdline_vars(args: Any, config: Dict[str, Any]) -> Dict[str, Any]:
    """Apply the -o, -T and -E switches to the configuration."""
    config["rem_empty_corelines"] = int(config.get("rem_empty_corelines", 0))
    for opt in getattr(args, "OPTION", ()):
        key, val = get_key_val_from_option_string(opt)
        check_option_key(key, config)
        config[key] = literal(val)
    try:  # -o comes after normalize_config: read these settings the same way, e.g. -o experimental_nvlink_blocks=true
        config["accelerator_map"] = accelerator_map_placement(config.get("accelerator_map", "off"))
        config["experimental_nvlink_blocks"] = switch(config.get("experimental_nvlink_blocks", False), "experimental_nvlink_blocks")
        config["matrix_accelerators"] = matrix_accelerators(config.get("matrix_accelerators", "all"))
        _flag(config.get("transpose_wn_matrices", False), "transpose_wn_matrices")  # before -T negates it: not "false" is False
    except ValueError as error:
        raise OperationalError("Invalid -o option: %s" % error) from error
    if config.get("experimental_hardware_map"):  # from qtopconf.yaml or -o: check it once, before the first frame
        from qtop_py import hwmap

        # absolute now: qtop later works in the source and savepath directories
        config["experimental_hardware_map"] = os.path.abspath(os.path.expanduser(str(config["experimental_hardware_map"])))
        try:
            hwmap.load(config["experimental_hardware_map"])
        except ValueError as error:
            raise OperationalError("Invalid experimental_hardware_map: %s" % error) from error

    asked = getattr(args, "NODE_FIELDS", [])
    if asked:  # a row that the configuration has already keeps its own label, length and colors
        rows = config["workernodes_matrix"]
        shown = {row.get("yaml_key") for part in rows for row in part.values()}
        added = [{"field " + name: {"yaml_key": name, "label": name, "max_len": NODE_FIELDS[name]}} for name in asked if name not in shown]
        config["workernodes_matrix"] = rows[:1] + added + rows[1:]

    if getattr(args, "TRANSPOSE", False):
        config["transpose_wn_matrices"] = not config["transpose_wn_matrices"]

    if getattr(args, "REM_EMPTY_CORELINES", 0):
        config["rem_empty_corelines"] += args.REM_EMPTY_CORELINES

    return config


BACKEND_SECTIONS: "Final" = ("schedulers", "signature_commands", "state_abbreviations")


def merge_layer(config: Dict[str, Any], layer: Mapping[str, Any]) -> None:
    """config.update(layer), except that the backend sections merge per backend and, within one, per key.

    A layer that sets schedulers: {slurm: {sinfo_file: ...}} changes that one command and keeps the
    other Slurm commands and every other backend's.
    """
    layer = dict(layer)
    for key in BACKEND_SECTIONS:
        if isinstance(config.get(key), dict) and isinstance(layer.get(key), dict):
            merged = dict(config[key])
            for name, value in layer[key].items():
                current = merged.get(name)
                merged[name] = {**current, **value} if isinstance(current, dict) and isinstance(value, dict) else value
            layer[key] = merged
    config.update(layer)


def with_backend_defaults(config: Mapping[str, Any]) -> Dict[str, Any]:
    """Return config over the commands, signature commands and state names the backends declare."""
    merged: Dict[str, Any] = registry.backend_defaults(registry.discover_qtop_batch_systems())
    merge_layer(merged, config)
    return merged


def prepare_config(config: Dict[str, Any], args: Any = None) -> Tuple[Dict[str, Any], Dict[str, str], Dict[str, str]]:
    """Validate and normalise the configuration; return it with the user and node-state colour maps."""
    config = with_backend_defaults(config)
    validate_config(config)
    config = normalize_config(config)

    user_to_color = color_map(user_to_color_default, config["user_color_mappings"])
    nodestate_to_color = color_map(nodestate_to_color_default, config["nodestate_color_mappings"])
    config["possible_ids"] = available_possible_ids(config)

    if args is not None:
        config = update_config_with_cmdline_vars(args, config)
        validate_config(config)
    strict = bool(getattr(args, "STRICT_PARENTS", False))
    config["savepath"] = fileutils.with_fallback("savepath", config["savepath"], lambda path: fileutils.private_save_directory(path, strict), strict=strict)
    logger.debug("%s files will be saved in directory %s.", config["scheduler"], config["savepath"])

    return config, user_to_color, nodestate_to_color


def load_yaml_config(args: Any, package_dir: str, initial_cwd: str, system_dir: str, user_dir: str) -> Tuple[Dict[str, Any], Dict[str, str], Dict[str, str]]:
    """Load defaults < system < user < custom, then prepare CLI overrides; user_dir may name $HOME."""
    user_dir = os.path.expandvars(user_dir)
    if getattr(args, "load_sample", None):
        return prepare_config(args.sample_snapshot["config"], args)
    config = parse_layer(os.path.join(os.path.realpath(package_dir), QTOPCONF_YAML))
    logger.info("Default configuration dictionary loaded. Length: %s items", len(config))
    known = set(config) | OPTION_KEYS
    layers = (("Env", system_dir, SYSTEM_CONF), ("User", user_dir, QTOPCONF_YAML))
    for label, directory, name in layers[1:] if os.name == "nt" else layers:  # any Windows user may create C:\etc
        try:
            layer = parse_layer(os.path.join(directory, name))
        except FileNotFoundError:
            logger.info("%s could not be found in %s/", name, directory)
        else:
            report_unknown_keys(layer, known, os.path.join(directory, name))
            merge_layer(config, layer)
            logger.info("%s configuration loaded from %s/%s. Length: %s items", label, directory, name, len(layer))
            if label == "Env":  # only the system layer can enforce; later layers, -o and the CLI cannot lower it
                enforced = literal(layer.get("poll_min_interval_enforced", False)) is True
                args._site_poll_floor = _seconds(layer.get("poll_min_interval", 0), "poll_min_interval") if enforced else 0.0
    if args.CONFFILE:
        for directory in (user_dir, initial_cwd):
            try:
                custom = parse_layer(os.path.join(directory, args.CONFFILE))
            except FileNotFoundError:
                continue
            report_unknown_keys(custom, known, os.path.join(directory, args.CONFFILE))
            merge_layer(config, custom)
            logger.info("Custom User configuration loaded from %s/. Length: %s items", directory, len(custom))
            break
        else:
            raise OperationalError("Custom configuration file %s was not found in %s/ or %s/." % (args.CONFFILE, user_dir, initial_cwd))
    if "palettes" not in config:  # not setdefault(): that would load every palettes.yaml even when a layer already set them
        config["palettes"] = load_palettes((os.path.realpath(package_dir), system_dir, user_dir))
    logger.info("Updated main dictionary. Length: %s items", len(config))
    return prepare_config(config, args)


CONFIG_ERRORS: "Final" = (ValueError, TypeError, KeyError, IndexError, AttributeError, StopIteration)
