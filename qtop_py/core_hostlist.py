## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Bounded host-range expansion without dependencies on scheduler plugins."""

import logging
import re
from collections import OrderedDict
from typing import List, Optional

from qtop_py.core_errors import SchedulerInputError

logger = logging.getLogger(__name__)


class HostlistParser:
    # Bound both numeric ranges and Cartesian products from untrusted traces.
    """Expand and validate Slurm-style host lists such as node[01-04,07]."""

    MAX_EXPANDED_NODES = 100000

    @classmethod
    def expand_nodelist(cls, nodelist: Optional[str]) -> List[str]:
        """Expand comma-separated host groups; reject malformed lists as a unit.

        Commas inside brackets separate numeric choices. Unbalanced brackets,
        empty groups, descending ranges and oversized expansions are unusable;
        return no hosts rather than assigning a job to an invented hostname.
        """
        nodelist = nodelist.strip() if nodelist else ""
        if not nodelist or nodelist.startswith("("):
            return []

        try:
            expanded: List[str] = []
            for group in cls._split_groups(nodelist):
                if not group or re.search(r"\s", group):
                    raise SchedulerInputError("empty or whitespace-containing host group")
                pending = [group]
                while any("[" in item for item in pending):
                    next_pending = []
                    for item in pending:
                        next_pending.extend(cls._expand_first_range(item))
                        if len(expanded) + len(next_pending) > cls.MAX_EXPANDED_NODES:
                            raise SchedulerInputError("too many expanded hosts")
                    pending = next_pending
                expanded.extend(pending)
                if len(expanded) > cls.MAX_EXPANDED_NODES:
                    raise SchedulerInputError("too many expanded hosts")
            return list(OrderedDict.fromkeys(expanded))
        except ValueError as error:
            logger.warning("Ignoring invalid host list %r: %s", nodelist, error)
            return []

    @staticmethod
    def _split_groups(nodelist: str) -> List[str]:
        """Split at the commas outside brackets; raise SchedulerInputError on unbalanced or nested brackets."""
        groups = []
        depth = 0
        start = 0
        for index, char in enumerate(nodelist):
            if char == "[":
                if depth:
                    raise SchedulerInputError("nested brackets")
                depth = 1
            elif char == "]":
                if not depth:
                    raise SchedulerInputError("unmatched closing bracket")
                depth = 0
            elif char == "," and not depth:
                groups.append(nodelist[start:index])
                start = index + 1
        if depth:
            raise SchedulerInputError("unmatched opening bracket")
        groups.append(nodelist[start:])
        return groups

    @classmethod
    def _expand_first_range(cls, value: str) -> List[str]:
        match = re.search(r"\[([^\]]+)\]", value)
        if not match:
            if "[" in value:
                raise SchedulerInputError("empty host range")
            return [value]

        prefix = value[: match.start()]
        suffix = value[match.end() :]
        choices = []
        for token in match.group(1).split(","):
            if not re.fullmatch(r"[0-9]+(?:-[0-9]+)?", token):
                raise SchedulerInputError("invalid numeric host range")
            if "-" not in token:
                choices.append(token)
                continue
            start, end = token.split("-", 1)
            first, last = int(start), int(end)
            if last < first:
                raise SchedulerInputError("descending host range")
            if len(choices) + last - first + 1 > cls.MAX_EXPANDED_NODES:
                raise SchedulerInputError("too many expanded hosts")
            width = len(start)
            choices.extend(str(number).zfill(width) for number in range(first, last + 1))
        return [prefix + choice + suffix for choice in choices]
