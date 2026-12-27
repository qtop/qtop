## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""One-line filter and highlight queries, translated to the qtopconf.yaml rule lists.

A query is a list of space-separated terms, each ``field:value,value``: a comma means any of the
values, a space means all terms, and ``!`` excludes. A bare word is a node name (filter) or a user
name (highlight). The rules are the ones ``filtering:`` and ``highlight:`` take, so a query and a
configuration describe the same view.
"""

import re
from typing import TYPE_CHECKING, Dict, Iterator, List, Mapping, Sequence, Tuple

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

Rule = Dict[str, List[str]]

FILTER_FIELDS: "Final" = {"state": "node_states", "node": "name_patterns", "num": "numbers", "queue": "queues", "accel": "accelerators"}
HIGHLIGHT_FIELDS: "Final" = {"user": "user_pat", "id": "user_id", "queue": "queue"}
PATTERN_FIELDS: "Final" = ("node", "user", "queue")
# Sort keys in the order < and > cycle through them, with the labels sorting.user_sort takes.
SORT_KEYS: "Final" = (
    ("name", "sort by nodename-notnum"),
    ("number", "sort by all numbers"),
    ("state", "sort by node state"),
    ("cores", "sort by nr of cores"),
    ("occupancy", "sort by core occupancy"),
    ("letter", "sort by first letter"),
    ("length", "sort by nodename-notnum length"),
)


def _terms(text: str, default: str) -> Iterator[Tuple[bool, str, List[str]]]:
    """Yield (excluded, field, values) for each term of a query."""
    for word in text.split():
        excluded = word.startswith("!")
        field, colon, value = word[excluded:].partition(":")
        if not colon:
            field, value = default, word[excluded:]
        values = [item for item in value.split(",") if item]
        if not values:
            raise ValueError("%s: needs a value" % field)
        if field in PATTERN_FIELDS:
            for item in values:
                try:
                    re.compile(item)
                except re.error as exc:
                    raise ValueError("%s:%s is not a valid pattern: %s" % (field, item, exc)) from exc
        yield excluded, field, values


def _numbers(values: Sequence[str]) -> List[str]:
    """Expand num: values such as 3,7-9 into single positions."""
    numbers: List[str] = []
    for value in values:
        first, dash, last = value.partition("-")
        if not (first.isdecimal() and (not dash or last.isdecimal())) or (dash and int(last) < int(first)):
            raise ValueError("num:%s is not a number or a rising range" % value)
        numbers.extend(str(number) for number in range(int(first), int(last if dash else first) + 1))
    return numbers


def parse_filter(text: str) -> List[Rule]:
    """Turn a filter query into filtering rules: exclusions first, then the terms every node must match."""
    excluded: List[Rule] = []
    included: List[Rule] = []
    for is_excluded, field, values in _terms(text, "node"):
        kind = FILTER_FIELDS.get(field)
        if kind is None:
            raise ValueError("unknown filter field %s:, use %s" % (field, ", ".join(name + ":" for name in FILTER_FIELDS)))
        if is_excluded and field == "queue":
            raise ValueError("!queue: is not supported; filter on the queues to keep instead")
        values = _numbers(values) if field == "num" else values
        (excluded if is_excluded else included).append({("exclude_" if is_excluded else "include_") + kind: values})
    return excluded + included


def parse_highlight(text: str) -> List[Rule]:
    """Turn a highlight query into highlight rules: one term matches any value, several terms must all match."""
    terms = list(_terms(text, "user"))
    for is_excluded, field, _values in terms:
        if field not in HIGHLIGHT_FIELDS:
            raise ValueError("unknown highlight field %s:, use %s" % (field, ", ".join(name + ":" for name in HIGHLIGHT_FIELDS)))
        if is_excluded:
            raise ValueError("highlight has no !; highlight what to show instead")
    if len(terms) == 1:
        _, field, values = terms[0]
        return [{"or_include_" + HIGHLIGHT_FIELDS[field]: values}]
    rules: List[Rule] = []
    for _, field, values in terms:
        if field == "id" and len(values) > 1:
            raise ValueError("id: takes one value when combined with other terms")
        rules.append({"include_" + HIGHLIGHT_FIELDS[field]: [values[0] if len(values) == 1 else "(?:%s)" % "|".join(values)]})
    return rules


def describe_rules(rules: Sequence[Mapping[str, Sequence[object]]]) -> str:
    """Write filtering or highlight rules back as a query, for the status line; unknown rules keep their key."""
    fields = {kind: field for table in (FILTER_FIELDS, HIGHLIGHT_FIELDS) for field, kind in table.items()}
    terms: List[str] = []
    for rule in rules or ():
        for key, values in (rule or {}).items():
            field = fields.get(key.split("clude_", 1)[-1])
            text = ",".join(str(value) for value in (values or ()))
            terms.append(("!" if key.startswith("exclude_") else "") + (field + ":" if field else key + "=") + text)
    return " ".join(terms)


def parse_sort(text: str) -> Tuple[List[str], bool]:
    """Turn a sort query such as "state,cores reverse" into (sorting.user_sort labels, reverse)."""
    labels: List[str] = []
    reverse = False
    names = dict(SORT_KEYS)
    for word in text.replace(",", " ").split():
        if word == "reverse":
            reverse = True
        elif word in names:
            labels.append(names[word])
        else:
            raise ValueError("unknown sort key %s, use %s or reverse" % (word, ", ".join(name for name, _ in SORT_KEYS)))
    return labels, reverse


def describe_sort(labels: Sequence[str], reverse: bool = False) -> str:
    """Write sorting labels back as a sort query; unknown labels keep their text."""
    names = {label: name for name, label in SORT_KEYS}
    return " ".join(filter(None, (",".join(names.get(str(label), str(label)) for label in labels), "reverse" if reverse else "")))
