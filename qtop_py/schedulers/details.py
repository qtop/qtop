## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Optional job and node details: a job's submit_time and reason, a node's reason and reason_time.

Times are whole seconds since 1970 in UTC. A backend sets a time only if the scheduler gives it that
way: a date without its zone is left out rather than guessed.
"""

import re
from typing import Any, Dict, Mapping

from qtop_py.core_errors import SchedulerInputError

NO_REASON = ("", "None", "none", "N/A")
FIELDS = ("submit_time", "reason", "reason_time")


def details(reason: Any = None, **times: Any) -> Dict[str, Any]:
    """Return the fields that are set, for a job or node record; times are numbers or their digits."""
    found: Dict[str, Any] = {name: int(value) for name, value in times.items() if re.fullmatch(r"[1-9][0-9]{0,11}", str(value))}
    return dict(found, reason=reason.strip()) if isinstance(reason, str) and reason.strip() not in NO_REASON else found


def pick(record: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the detail fields of a parsed record."""
    return {name: record[name] for name in FIELDS if name in record}


def validate(record: Mapping[str, object], label: str) -> None:
    """Raise SchedulerInputError if a detail is malformed."""
    if "reason" in record and not (isinstance(record["reason"], str) and record["reason"]):
        raise SchedulerInputError("%s reason must be nonempty text" % label)
    for name in ("submit_time", "reason_time"):
        seconds = record.get(name, 1)
        if type(seconds) is not int or seconds <= 0:
            raise SchedulerInputError("%s %s must be a positive number of seconds" % (label, name))


def mask(record: Mapping[str, Any]) -> Dict[str, Any]:
    """Return the details that -A may show: times, and a reason that is one word, such as Priority; free text may hold names."""
    shown = pick(record)
    if not re.fullmatch(r"[A-Za-z]+", str(shown.get("reason", ""))):
        shown.pop("reason", None)
    return shown
