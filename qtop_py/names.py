## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""--name-map: a site's own names for the keys of --json and for the metrics and labels of --metrics-out.

A table is a YAML file of "qtop's name: other name" lines; see schema/names-opentelemetry.yaml, which qtop ships.
"""

import json
import os
import re
from typing import TYPE_CHECKING, Any, Dict, Iterable, List, Mapping

from qtop_py import core_yaml_parser as yaml_parser
from qtop_py.configuration import literal
from qtop_py.core_errors import OperationalError
from qtop_py.metrics import LABELS, METRICS, label_name, prometheus_name

if TYPE_CHECKING:
    from typing import Final

SHIPPED: "Final" = "opentelemetry"
RECORDS: "Final" = {"jobs": "job.", "nodes": "node.", "queues": "queue."}
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_.:-]{0,127}")


def load(source: str, schema_file: str) -> Dict[str, str]:
    """Return the table in the file source, or the shipped one; raise OperationalError if a line is wrong."""
    path = os.path.join(os.path.dirname(schema_file), "names-%s.yaml" % SHIPPED) if source == SHIPPED else os.path.expanduser(source)
    try:
        table = {old: literal(new) for old, new in yaml_parser.parse(path, strict=True).items()}
    except (ValueError, OSError) as error:
        raise OperationalError("Cannot read --name-map %s: %s" % (source, getattr(error, "strerror", None) or error)) from error
    with open(schema_file, encoding="utf-8") as stream:
        schema = json.load(stream)
    groups = [list(schema["properties"])] + [[prefix + key for key in schema["$defs"][prefix[:-1]]["properties"]] for prefix in RECORDS.values()]
    per_metric = ["%s.%s" % (metric, label) for metric in METRICS for label in LABELS]
    known = {name for group in groups for name in group}.union(METRICS, LABELS, per_metric)
    for old, new in table.items():
        if old not in known:
            raise OperationalError("--name-map %s: qtop has no key, metric or label %r" % (source, old))
        if not isinstance(new, str) or not NAME.fullmatch(new):
            raise OperationalError("--name-map %s: %s needs a name of letters, digits and _ . : -, not %r" % (source, old, new))
    for group in groups:
        _unique(source, [table.get(name, name.split(".")[-1]) for name in group])
    _unique(source, [prometheus_name(table.get(metric, metric)) for metric in METRICS])
    for metric in METRICS:
        _unique(source, [label_name(metric, label, table) for label in LABELS])
    return dict(table)


def _unique(source: str, names: List[str]) -> None:
    twice = sorted({name for name in names if names.count(name) > 1})
    if twice:
        raise OperationalError("--name-map %s: two names become %s" % (source, ", ".join(twice)))


def rename(state: Mapping[str, Any], table: Mapping[str, str]) -> Dict[str, Any]:
    """Return a cluster state with the names of table; the lists inside a record keep theirs."""

    def records(kind: str, rows: Iterable[Mapping[str, Any]]) -> List[Dict[str, Any]]:
        return [{table.get(RECORDS[kind] + key, key): value for key, value in row.items()} for row in rows]

    return {table.get(key, key): records(key, value) if key in RECORDS else value for key, value in state.items()}
