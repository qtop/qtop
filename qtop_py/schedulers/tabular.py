## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Shared legacy tabular input for PBS and OAR backends."""

import logging
import re
from typing import Any, Dict, Sequence

from qtop_py.core_serialiser import StatExtractor
from qtop_py.schedulers.details import details, utc_seconds

logger = logging.getLogger(__name__)


class TabularStatExtractor(StatExtractor):
    """Parse whitespace-separated qstat-like tables."""

    def _process_qstat_line(self, pattern: str, line: str, re_match_positions: Sequence[str]) -> Dict[str, Any]:
        """Return the named fields of a qstat-like line matched by pattern."""
        m = re.search(pattern, line.strip())

        try:
            if m is None:
                raise AttributeError("qstat row did not match")
            job_id, user, job_state, queue = [m.group(x) for x in re_match_positions]
            submitted = m.groupdict().get("submitted")
        except AttributeError:
            logger.warning("Line: %s not properly parsed by regex expression. Assuming alternative qstat format.", line.strip())
            raise
        job_id = job_id.split(".")[0]
        return dict({"JobId": job_id, "UnixAccount": user, "S": job_state, "Queue": queue}, **details(submit_time=utc_seconds(submitted, "%Y-%m-%d %H:%M:%S")))
