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
"""A small parser for the YAML subset that qtopconf and scheduler traces use."""

import logging
import os
import re
from typing import TYPE_CHECKING, Any, Dict, Iterable, Iterator, List, Mapping, Optional, Tuple

from qtop_py import core_inputs as inputs
from qtop_py import core_safety as safety
from qtop_py.core_safety import ResourceLimitError, literal_eval

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

logger = logging.getLogger(__name__)

"""Small dependency-free parser for qtop's deliberately limited YAML subset."""


def literal_or_original(value: Any) -> Any:
    """Evaluate a Python literal, or return the value unchanged if it is not one."""
    try:
        return literal_eval(value)
    except ResourceLimitError:
        raise
    except (ValueError, SyntaxError):
        return value


def expand_single_literal_list(container: List[Any]) -> Any:
    """Return the list a single-string container spells as a literal, or the container unchanged."""
    if len(container) != 1 or not isinstance(container[0], str):
        return container
    literal_value = literal_or_original(container[0])
    if literal_value == container[0]:
        return container
    try:
        return list(literal_value)
    except TypeError:
        return container


def fix_config_list(config_list: Any) -> List[str]:
    """Transforms a list of the form ['a, b'] to ['a', 'b'].

    Raises TypeError if the first element is not a string, surfacing a clear,
    actionable error here instead of a cryptic AttributeError from ``str.split``
    further down when the function is handed a non-string value (e.g. a list of
    ints).
    """
    if not config_list:
        return []
    item = config_list[0]
    if not isinstance(item, str):
        raise TypeError("fix_config_list expected a list of strings; got first element of type %r" % type(item).__name__)
    list_items = item.split(",")
    return [nr.strip() for nr in list_items]


CLOSING: "Final" = {"[": "]", "{": "}", '"': '"', "'": "'"}


def check_line(line: str, after_blank: bool) -> None:
    """Raise ValueError for a configuration line, without its comment, that get_line's readers would take for something else."""
    text = line.strip()
    if "\t" in line[: len(line) - len(line.lstrip())]:
        raise ValueError("indent with spaces, not tabs")
    dashed = text.split(None, 1)[0] == "-"
    if dashed and after_blank:
        raise ValueError("a list item must follow its key without a blank line")
    text = text[1:].strip() if dashed else text
    key, _, value = text.partition(" ")
    if not dashed and (key == ":" or not key.endswith(":")):
        raise ValueError("expected 'key:' or 'key: value', not %r" % text[:60])
    if text[:1] in ("{", "[") or not key.endswith(":"):  # an item without a key
        if text[:1] != "{" and ": " in text:
            raise ValueError("a key in a list may not contain spaces: %r" % text[:60])
        value = text
    value = value.strip()
    closing = CLOSING.get(value[:1])
    if closing and (len(value) < 2 or value[-1] != closing):
        raise ValueError("%s is never closed" % value[0])
    if re.match(r"\{[^{}]*: ", value):
        raise ValueError("write each 'key: value' on a line of its own, not inside {}")


def unquoted(word: str) -> str:
    """Return a word or key without the quotes around it: 'key': is key:."""
    return re.sub(r"^(['\"])(.*)\1(:?)$", r"\2\3", word)


def get_line(fin: Iterable[str], verbatim: bool = False, SEPARATOR: Optional[str] = None, DEF_INDENT: int = 2, strict: bool = False) -> Iterator[List[Any]]:
    """Yield [indentation change, text up to SEPARATOR, rest] per line, without comments.

    The indentation change against the previous line is 1 (deeper), 0 (same) or -1 (shallower);
    empty lines yield only the change. DEF_INDENT is the indent width: 2 in qtopconf, 4 in oarnodes -Y.
    strict passes each line to check_line, as configuration files want.
    """
    indent = 0
    indenter = {
        0: 0,
        DEF_INDENT / 2: 1,
        DEF_INDENT: 1,
        3 * int(float(DEF_INDENT) / 2): 2,
        2 * DEF_INDENT: 2,
        -DEF_INDENT / 2: -1,
        -DEF_INDENT: -1,
        -3 * int(float(DEF_INDENT) / 2): -2,
        -2 * DEF_INDENT: -2,
    }
    total = 0
    blank = True  # whether the line before was empty, or there was none
    for line in fin:
        total += len(line.encode("utf-8"))
        if total > safety.MAX_INPUT_BYTES or len(line) > safety.MAX_LITERAL_BYTES:
            raise ResourceLimitError("YAML input exceeds size or line limit")
        if len(line) - len(line.lstrip(" ")) > safety.MAX_DEPTH * DEF_INDENT:
            raise ResourceLimitError("YAML input exceeds nesting limit")
        if line.lstrip().startswith("#") or line.strip() == "---":
            continue
        elif " #" in line and not line.endswith("#\n"):
            line = line.split(" #", 1)[0]
        if strict and line.strip() not in ("", "..."):
            check_line(line, blank)
        blank = not line.strip()

        prev_indent = indent
        indent = len(line) - len(line.lstrip(" "))
        diff = indent - prev_indent
        try:
            d_indent = indenter[diff]
        except KeyError:
            d_indent = diff

        line = line.rstrip()
        list_line: List[Any] = verbatim and [d_indent, line] or [d_indent] + line.split(None or SEPARATOR, 1)

        if len(list_line) > 1:
            list_line[1] = unquoted(list_line[1])
        yield list_line


def convert_dash_key_in_dict(d: Any) -> Any:
    """Recursively unwrap sole-key dash containers without dropping sibling keys.

    Preserve the historical literal-dash representation under ``state``.
    Scalar values pass through unchanged.
    """
    if not isinstance(d, dict):
        return d

    def convert(value: Any, parent_key: Optional[str] = None) -> Any:
        if isinstance(value, list):
            return [convert(item) for item in value]
        if not isinstance(value, dict):
            return value
        converted = {key: convert(child, key) for key, child in value.items()}
        if parent_key != "state" and set(converted) == {"-"}:
            return converted["-"]
        return converted

    return {key: convert(value, key) for key, value in d.items()}


def _counted(fin: Iterable[str], position: List[int]) -> Iterator[str]:
    """Yield fin's lines, keeping the number of the last one in position[0]."""
    for position[0], line in enumerate(fin, 1):
        yield line


def _read_blocks(fin: Iterable[str], lines: Iterator[List[Any]]) -> Dict[str, Any]:
    raw_key_values: Dict[str, Any] = {}
    line = next(lines, [])  # [] when the file holds only comments
    while line:
        block, line = read_yaml_config_block(line, fin, lines)
        block = convert_dash_key_in_dict(block)
        for k in block:
            block[k] = convert_dash_key_in_dict(block[k])
        raw_key_values.update(block)
    return raw_key_values


def parse(fn: str, DEF_INDENT: int = 2, options: Any = None, strict: bool = False) -> Dict[str, Any]:
    """Parse a YAML file within MAX_INPUT_BYTES into a dict; a ValueError names the line it was reading.

    strict refuses lines outside the subset, which are otherwise read as something else.
    """
    position = [0]
    with inputs.open_input(fn, mode="r", encoding="utf-8", options=options) as fin:
        if os.fstat(fin.fileno()).st_size > safety.MAX_INPUT_BYTES:
            raise ResourceLimitError("YAML input exceeds size limit")
        if os.fstat(fin.fileno()).st_size == 0:
            raise ValueError("Configuration file is empty: %s" % fn)
        logger.debug("File state before parse: %s", fin)
        counted = _counted(fin, position)
        try:
            return _read_blocks(counted, get_line(counted, DEF_INDENT=DEF_INDENT, strict=strict))
        except ResourceLimitError:
            raise
        except ValueError as error:
            raise ValueError("line %d of %s: %s" % (position[0], fn, error)) from error


def _list_container(parent: Dict[str, Any], key: str) -> List[Any]:
    values = parent.setdefault(key, [])
    if not isinstance(values, list):
        raise ValueError("Nested YAML values require a list for key %r" % key)
    return values


def _extend_list(parent: Dict[str, Any], key: str, value: Any) -> None:
    if not isinstance(value, (str, list)):
        raise ValueError("YAML list continuation requires text or a list")
    values = _list_container(parent, key)
    values.extend([value] if isinstance(value, str) else value)


def _add_or_extend(container: Dict[str, Any], key_value: Dict[str, Any], as_key: bool, list_key: Optional[str] = None) -> None:
    """Set key_value's key in container when as_key, else extend container's list (at list_key, default that key)."""
    k = next(iter(key_value))
    if as_key:
        container[k] = key_value[k]
    else:
        _extend_list(container, list_key or k, key_value[k])


def _add_same_level(parent_container: Dict[str, Any], key_value: Dict[str, Any]) -> None:
    """Put a same-level line's key-value into parent_container: as a key, into the open list item, or onto a list."""
    k = next(iter(key_value))
    if parent_container == {} or "-" not in parent_container:
        parent_container[k] = key_value[k]
    elif "-" not in key_value:
        last_item = _list_container(parent_container, "-").pop()
        if not isinstance(last_item, dict):
            raise ValueError("YAML mapping continuation requires a mapping list item")
        key_value.update(last_item)
        _list_container(parent_container, "-").append(key_value)
    else:
        _extend_list(parent_container, k, key_value[k])


def read_yaml_config_block(line: List[Any], fin: Iterable[str], get_lines: Iterator[List[Any]]) -> Tuple[Dict[str, Any], Any]:
    """Read one top-level block starting at line; return it and the next line."""
    block: Dict[str, Any] = dict()
    open_containers: List[Any] = [block]
    key_value: Dict[str, Any] = {}

    while len(line) == 1:  # skip empty lines; [] at the end of the file
        line = next(get_lines, [])

    while len(line) > 1:  # as long as a blank line is not reached (i.e. block is not complete)
        step, dashed, parent = line[0], line[1] == "-", open_containers[-1]
        if step < -2 or (step == -2 and not dashed):
            raise ValueError("Unsupported YAML indentation transition: %s" % step)
        # key_value still belongs to the previous line here; for the first block line, short circuit logic skips it
        same_level = step == 0 or (step == 1 and key_value and next(iter(key_value)) == "-") or (step == -1 and dashed)  # or entry level
        key_value, container = process_line(line, fin, get_lines, parent)
        if same_level:
            _add_same_level(parent, key_value)
        elif step > 0:  # go down one level
            _add_or_extend(parent, key_value, parent == {})  # {}: a key above waits for values
        else:  # go up two levels
            if len(open_containers) > 1:
                open_containers.pop()
            _add_or_extend(open_containers[-1], key_value, not open_containers[-1].get("-"), list_key="-")
        if container == {}:
            open_containers.append(container)  # the next line goes into this key's value
        line = next(get_lines, [])
        if line[-1:] == ["..."]:
            break
    return block, line or ""


def process_line(list_line: List[Any], fin: Iterable[str], get_lines: Iterator[List[Any]], parent_container: Any) -> Tuple[Dict[str, Any], Any]:
    """Add one key line to parent_container, reading any nested block; return the key-value and next line."""
    key = list_line[1]
    container: Any  # mapping, list or scalar, depending on the line

    if len(list_line) == 2:  # key-only, so what's in the line following should be written in a new container
        container = {}
        return {key.rstrip(":"): container}, container

    if len(list_line) == 3:
        container = list_line[2]

        if container.endswith(":"):  # key: '-'           - testkey:
            parent_key = key
            key = unquoted(container)
            new_container: Dict[str, Any] = {}
            return {parent_key: [{key.rstrip(":"): new_container}]}, new_container  # list

        if ": " in container:  # key: '-'               - testkey: testvalue
            key, container = container.split(None, 1)
            container = container[1:-1].split(", ") if container.startswith("[") else container
            container = "" if container in ("''", '""') else container
            if isinstance(container, list):
                container = expand_single_literal_list(container)
            return {"-": [{unquoted(key).rstrip(":"): container}]}, container  # list

        if container.endswith("|"):
            container = process_code(fin)
            return {key.rstrip(":"): container}, parent_container

        if key == "-":  # i.e.  - testvalue
            return {"-": [container]}, container  # was parent_container******was :[container]}, container
        # i.e. a line of the form 'testkey: testvalue'
        container = [container[1:-1]] if container.startswith("[") else container  # list
        if isinstance(container, list):
            container = expand_single_literal_list(container)
        elif container.startswith("'") and container.endswith("'"):
            container = literal_or_original(container)
        return {key.rstrip(":"): container}, container  # was parent_container#str
    raise ValueError("Didn't anticipate that!")


def process_code(fin: Iterable[str]) -> str:
    """Return a verbatim (code) block as one string."""
    get_code = get_line(fin, verbatim=True)
    line = next(get_code)
    code = []
    while line[0] > -1:
        code.append(" " + line[-1])
        try:
            line = next(get_code)
        except StopIteration:
            break
    return "\n".join([c.strip() for c in code]).strip()


def safe_load(fin: str, DEF_INDENT: int = 2, options: Any = None) -> Dict[str, Any]:
    """Parse a YAML file into a dict."""
    a_dict = parse(fin, DEF_INDENT, options)
    logger.debug("YAML dict length: %s", len(a_dict))
    return a_dict


def get_yaml_key_part(config: Mapping[str, Any], scheduler: str, outermost_key: str) -> Iterator[Tuple[str, str, List[str]]]:
    """Yield the outermost_key entries that hold a user-set yaml key subkey."""
    # e.g. outermost_key is 'workernodes_matrix'
    for part in config[outermost_key]:
        part_name = [i for i in part][0]
        part_options = part[part_name]
        yaml_key = part_options.get("yaml_key")
        # if no systems line exists, all systems are supported, and thus the current
        systems = fix_config_list(part_options.get("systems", [scheduler]))
        if yaml_key:
            yield yaml_key, part_name, systems
