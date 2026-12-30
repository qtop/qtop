## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Optional job and node details, the same for every backend: why, and since when.

A job may carry submit_time and reason, a node reason and reason_time, and the load average the node
itself reported, with the load_time of that report. Times are whole seconds since
1970 in UTC. Schedulers that print a date without its zone mean the zone of the host qtop runs on, so
such a date is read in that zone; see "Reliable UTC times" in docs/ROADMAP.md.
"""

import functools
import re
import time
from typing import Any, Dict, Mapping, Optional, Tuple, cast

from qtop_py.core_errors import SchedulerInputError

NO_REASON = ("", "-", "None", "none", "N/A", "(null)")
CLOCK = re.compile(r"\b[0-9]{2}:[0-9]{2}:([0-5][0-9])\b")
FIELDS = ("submit_time", "reason", "reason_time", "load", "load_time")


@functools.lru_cache(maxsize=4096)
def _local_seconds(text: str, formats: Tuple[str, ...], _zone: Tuple[str, str]) -> Optional[int]:
    """Convert a date in this host's zone; strptime is slow, so each text is converted once (_zone: not again in another zone)."""
    for layout in formats:
        try:
            return max(0, int(time.mktime(time.strptime(text, layout)))) or None
        except (ValueError, OverflowError):
            continue
    return None


def utc_seconds(text: Any, *formats: str) -> Optional[int]:
    """Return text as seconds since 1970: digits as they are, a date in one of formats in this host's zone, else None."""
    text = str(text).strip()
    if re.fullmatch(r"[1-9][0-9]{0,11}", text):
        return int(text)
    clock = CLOCK.search(text)  # jobs of the same minute share one conversion
    if clock is None:
        return _local_seconds(text, formats, time.tzname)
    minute = _local_seconds(text[: clock.start(1)] + "00" + text[clock.end(1) :], formats, time.tzname)
    return minute and minute + int(clock.group(1))


def details(reason: Any = None, **times: Optional[int]) -> Dict[str, Any]:
    """Return the fields that are set, for a job or node record."""
    found: Dict[str, Any] = {name: seconds for name, seconds in times.items() if seconds}
    return dict(found, reason=reason.strip()) if isinstance(reason, str) and reason.strip() not in NO_REASON else found


def node_load(load: Optional[str], reported: Optional[str] = None) -> Dict[str, Any]:
    """Return a node's own load average, and when it reported that; empty if the scheduler has no such number."""
    if not re.fullmatch(r"[0-9]{1,6}(?:[.][0-9]{1,9})?", load or ""):
        return {}
    return dict({"load": float(load or 0)}, **details(load_time=utc_seconds(reported)))


def pick(record: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the detail fields of a parsed record."""
    return {name: record[name] for name in FIELDS if name in record}


def validate(record: Mapping[str, object], label: str) -> None:
    """Raise SchedulerInputError if a detail is malformed."""
    if "reason" in record and not (isinstance(record["reason"], str) and record["reason"]):
        raise SchedulerInputError("%s reason must be nonempty text" % label)
    load = record.get("load", 0)
    if type(load) not in (int, float) or not 0 <= cast(float, load) < float("inf"):
        raise SchedulerInputError("%s load must be a nonnegative number" % label)
    for name in ("submit_time", "reason_time", "load_time"):
        seconds = record.get(name, 1)
        if type(seconds) is not int or seconds <= 0:
            raise SchedulerInputError("%s %s must be a positive number of seconds" % (label, name))


def mask(record: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the details that -A may show: times, and a reason that is one word, such as Priority; free text may hold names."""
    shown = pick(record)
    if not re.fullmatch(r"[A-Za-z]+", str(shown.get("reason", ""))):
        shown.pop("reason", None)
    return shown
