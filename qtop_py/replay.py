## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Record the cluster state behind each watch-mode frame; step through the recorded states with -R."""

import datetime
import gzip
import json
import math
import os
import re
import tempfile
import time
from typing import Any, Dict, List, Mapping, Optional, Tuple
from zlib import error as ZlibError

from qtop_py import core_safety as safety
from qtop_py import core_sample as sample
from qtop_py.core_cluster_state import validate_cluster_state
from qtop_py.core_errors import OperationalError
from qtop_py.mvu import TerminalInfo
from qtop_py.snapshot import Snapshot

## qtop_state_<YYYYmmddTHHMMSS>_pid<PID>_<random>.json.gz
STATE_NAME = re.compile(r"qtop_state_([0-9]{8}T[0-9]{6})_pid([0-9]+)_.*\.json\.gz$")
TIME_FORMAT = "%Y%m%dT%H%M%S"
UTC_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
STATE_LIMIT = 64 * 1024 * 1024  # decompressed bytes, as for support snapshots


def utc_text(seconds: float) -> str:
    """Return a Unix time as UTC text, to the second."""
    return time.strftime(UTC_FORMAT, time.gmtime(seconds))


def observed_utc(observation: Any, began: float) -> List[str]:
    """Return the UTC window in which the scheduler answered: the poll's, or from began (Unix time) until now."""
    now, start, end = time.time(), began, time.time()
    if observation is not None:  # timed on the monotonic clock, perhaps some redraws ago
        offset = now - time.monotonic()
        start, end = observation.started + offset, observation.completed + offset
    return [utc_text(math.floor(start)), utc_text(math.ceil(end))]


def record_state(resources: Any, snapshot: Snapshot, scheduler: str, savepath: str, timestr: str, reference: Optional[Mapping[str, Any]] = None) -> None:
    """Save the whole cluster state for -R and the audit report, once per scheduler poll; redraws add nothing.

    reference holds what an audit needs besides the state: observed_utc, for a live collection only, and anonymized.
    """
    if resources.observation is not None and resources.observation is resources.recorded:
        return
    saved: Dict[str, Any] = {"scheduler": scheduler, "state": snapshot.to_cluster_state()}
    saved.update(reference or {})
    content = gzip.compress(json.dumps(saved).encode("utf-8"))
    # Renamed into place, so an interrupt never leaves a truncated state for -R to trip over.
    handle, partial = tempfile.mkstemp(prefix=".qtop_state_%s_pid%d_" % (timestr, os.getpid()), suffix=".json.gz", dir=savepath)
    with os.fdopen(handle, "wb") as output:
        output.write(content)
    os.replace(partial, os.path.join(savepath, os.path.basename(partial)[1:]))
    resources.recorded = resources.observation


class Replay:
    """The recorded states -R plays, the one now shown, and whether playing is paused."""

    def __init__(self, PATHS: List[str]) -> None:
        self.PATHS = PATHS
        self.position = 0
        self.paused = False

    def load(self, backends: Mapping[str, Any], anonymize: bool) -> Tuple[Snapshot, Any]:
        """Return the current state as a snapshot, and the backend that recorded it."""
        path = self.PATHS[self.position]
        try:
            with gzip.open(path, "rb") as stream:
                saved = safety.load_json(stream, limit=STATE_LIMIT)
            backend = backends[saved["scheduler"]]
            state = validate_cluster_state(saved["state"], tolerant=True)
        except (OSError, EOFError, ZlibError, ValueError, TypeError, KeyError) as error:
            raise OperationalError("Cannot replay %s: %s" % (path, error)) from error
        if anonymize:
            state = sample.anonymize_state(state)[0]
        return Snapshot.from_cluster_state(state, validated=not anonymize, display_state=getattr(backend, "display_job_state", None)), backend

    def at_recorded_time(self, terminal: TerminalInfo) -> TerminalInfo:
        """Return terminal with the time the current state was recorded, for the frame's header."""
        match = STATE_NAME.match(os.path.basename(self.PATHS[self.position]))
        return terminal._replace(frame_time=str(datetime.datetime.strptime(match.group(1), TIME_FORMAT))) if match else terminal

    def notice(self) -> str:
        """Return the bottom-row reminder of the position and keys."""
        return "Replay %d/%d%s   c: pause/continue   , and .: step" % (self.position + 1, len(self.PATHS), " (paused)" if self.paused else "")

    def key(self, char: str) -> bool:
        """Apply a key, or the newline that ends a frame's time; return False once the last state has played."""
        if char == "c":
            self.paused = not self.paused
        elif char in (",", "."):
            self.paused = True
            self.position = min(max(self.position + (1 if char == "." else -1), 0), len(self.PATHS) - 1)
        elif char == "\n" and not self.paused:
            self.position += 1
        return self.position < len(self.PATHS)
