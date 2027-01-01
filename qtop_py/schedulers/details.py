## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Optional job and node details, the same for every backend: why, and since when.

A job may carry its name, submit_time and reason, a node reason and reason_time, and the load average the node
itself reported, with the load_time of that report. Times are whole seconds since
1970 in UTC. Schedulers that print a date without its zone mean the zone of their host. That is the
zone qtop runs in, unless saved traces came with TIME_REFERENCE: when and with which UTC offsets they were saved.
"""

import bisect
import calendar
import contextlib
import functools
import os
import re
import threading
import time
from typing import Any, Dict, Generator, List, Mapping, Optional, Tuple, cast

from qtop_py.core_errors import SchedulerInputError
from qtop_py.core_safety import load_json

NO_REASON = ("", "-", "None", "none", "N/A", "(null)")
CLOCK = re.compile(r"\b[0-9]{2}:[0-9]{2}:([0-5][0-9])\b")
TIME_REFERENCE = "qtop-time-reference.json"  # beside the traces of a -L archive
REFERENCE_LIMIT = 64 * 1024
OFFSET_YEARS = 3  # how far back the saved offsets go
DAY = 86400
Offsets = Tuple[Tuple[int, int], ...]  # (from this UTC second on, seconds ahead of UTC), oldest first
FIELDS = ("name", "submit_time", "reason", "reason_time", "load", "load_time")


class _Source(threading.local):
    """Where the traces being read come from: this host now, or the time reference saved with them."""

    captured: Optional[int] = None
    offsets: Offsets = ()


_SOURCE = _Source()


def now() -> float:
    """Return when the traces being read were saved, if they say so, else the current time."""
    return _SOURCE.captured or time.time()


def _offset(seconds: int) -> int:
    return calendar.timegm(time.localtime(seconds)) - seconds


def _host_reference() -> Dict[str, Any]:
    """Return the current time and this host's UTC offsets of the last years, one entry per change."""
    captured = int(time.time())
    first = captured - OFFSET_YEARS * 366 * DAY
    offsets: List[Tuple[int, int]] = [(first, _offset(first))]
    for day in range(first, captured + 2 * DAY, DAY):
        before, after = day - DAY, day
        if _offset(after) == offsets[-1][1]:
            continue
        while after - before > 1:
            middle = (before + after) // 2
            before, after = (middle, after) if _offset(middle) == offsets[-1][1] else (before, middle)
        offsets.append((after, _offset(after)))
    return {"captured": captured, "utc_offsets": offsets}


def _read_reference(path: str) -> Dict[str, Any]:
    """Return a saved time reference; raise SchedulerInputError if it is malformed."""
    try:
        with open(path, "rb") as stream:
            saved = load_json(stream, limit=REFERENCE_LIMIT)
        captured, offsets = saved["captured"], tuple((since, offset) for since, offset in saved["utc_offsets"])
        numbers = [captured] + [number for pair in offsets for number in pair]
        if not offsets or any(type(number) is not int or abs(number) > 1 << 40 for number in numbers) or captured <= 0:
            raise ValueError("whole seconds expected")
        if list(offsets) != sorted(offsets) or any(abs(offset) > DAY for _, offset in offsets):
            raise ValueError("offsets out of order or beyond a day")
    except (ValueError, TypeError, KeyError) as error:
        raise SchedulerInputError("%s is malformed: %s" % (TIME_REFERENCE, error)) from error
    return {"captured": captured, "utc_offsets": offsets}


def time_reference(directory: Optional[str]) -> Optional[Dict[str, Any]]:
    """Return the time reference of the traces saved in directory, None if they have none; without a directory, this host's."""
    if not directory:
        return _host_reference()
    path = os.path.join(directory, TIME_REFERENCE)
    return _read_reference(path) if os.path.isfile(path) else None


@contextlib.contextmanager
def dates_of(directory: Optional[str]) -> Generator[None, None, None]:
    """Read dates, in this thread, as the host meant them that saved the traces in directory; None: this host."""
    saved = (time_reference(directory) if directory else None) or {"captured": None, "utc_offsets": ()}
    before = _SOURCE.captured, _SOURCE.offsets
    _SOURCE.captured, _SOURCE.offsets = saved["captured"], saved["utc_offsets"]
    try:
        yield
    finally:
        _SOURCE.captured, _SOURCE.offsets = before


def _seconds(date: time.struct_time, offsets: Offsets) -> int:
    """Return a date as UTC seconds: with the last offset already valid by then, else the oldest known; no offsets: in this host's zone."""
    if not offsets:
        return int(time.mktime(date))
    wall = calendar.timegm(date)
    changes = [since + offset for since, offset in offsets]  # the wall clock right after each change
    return wall - offsets[max(0, bisect.bisect_right(changes, wall) - 1)][1]


@functools.lru_cache(maxsize=4096)
def _local_seconds(text: str, formats: Tuple[str, ...], offsets: Offsets, _zone: Tuple[str, str]) -> Optional[int]:
    """Convert a date; strptime is slow, so each text is converted once (_zone: not again in another zone)."""
    for layout in formats:
        try:
            return max(0, _seconds(time.strptime(text, layout), offsets)) or None
        except (ValueError, OverflowError):
            continue
    return None


def utc_seconds(text: Any, *formats: str) -> Optional[int]:
    """Return text as seconds since 1970: digits as they are, a date in one of formats in the scheduler's zone, else None."""
    text = str(text).strip()
    if re.fullmatch(r"[1-9][0-9]{0,11}", text):
        return int(text)
    clock = CLOCK.search(text)  # jobs of the same minute share one conversion
    if clock is None:
        return _local_seconds(text, formats, _SOURCE.offsets, time.tzname)
    minute = _local_seconds(text[: clock.start(1)] + "00" + text[clock.end(1) :], formats, _SOURCE.offsets, time.tzname)
    return minute and minute + int(clock.group(1))


def job_name(text: Any) -> Dict[str, str]:
    """Return the name a user gave a job, as a detail field; empty if it has none."""
    name = text.strip() if isinstance(text, str) else ""
    return {"name": name} if name not in ("", "(null)") else {}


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
    if label == "jobs" and "name" in record and not (isinstance(record["name"], str) and record["name"]):
        raise SchedulerInputError("job name must be nonempty text")
    load = record.get("load", 0)
    if type(load) not in (int, float) or not 0 <= cast(float, load) < float("inf"):
        raise SchedulerInputError("%s load must be a nonnegative number" % label)
    for name in ("submit_time", "reason_time", "load_time"):
        seconds = record.get(name, 1)
        if type(seconds) is not int or seconds <= 0:
            raise SchedulerInputError("%s %s must be a positive number of seconds" % (label, name))


def mask(record: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the details that -A may show: times, and a reason that is one word, such as Priority; job names and free text may hold names."""
    shown = pick(record)
    shown.pop("name", None)
    if not re.fullmatch(r"[A-Za-z]+", str(shown.get("reason", ""))):
        shown.pop("reason", None)
    return shown
