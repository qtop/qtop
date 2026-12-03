## Copyright (c) 2026 qtop contributors
## SPDX-License-Identifier: MIT
"""Single-writer scheduler polling independent of terminal redraws, within the site's polling policy."""

import logging
import os
import tempfile
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Dict, NamedTuple, Optional, Tuple

from qtop_py.core_errors import OperationalError

if TYPE_CHECKING:  # typing.Final is Python 3.8+; the quoted annotations keep 3.6 working
    from typing import Final

logger = logging.getLogger(__name__)

Observation = NamedTuple("Observation", [("state", Any), ("system", Any), ("backend", Any), ("traces", Dict[str, Tuple[str, bytes]]), ("started", float), ("completed", float)])


POLL_STAMP: "Final" = ".last_scheduler_poll"


class PollGate:
    """Space live scheduler queries at least INTERVAL seconds apart, in this process and across runs.

    The start of each query is stamped in the private savepath, so a new qtop started right after
    another waits for the rest of the interval. notify(seconds) hears of each wait, so the caller
    can announce it; the background poller's waits keep the screen redrawing the last result.
    """

    def __init__(self, INTERVAL: float, STAMP_PATH: Optional[str] = None, clock: Callable[[], float] = time.time, notify: Optional[Callable[[float], None]] = None) -> None:
        self.INTERVAL, self.STAMP_PATH, self.clock, self.notify = INTERVAL, STAMP_PATH, clock, notify
        self.last = float("-inf")

    def _stamped(self) -> float:
        try:
            with open(self.STAMP_PATH or "", encoding="ascii") as stream:
                return float(stream.read(32))
        except (OSError, ValueError):
            return float("-inf")

    def delay(self) -> float:
        """Return the seconds until the next query may start; never more than INTERVAL, even after a clock step back."""
        last = max(self.last, self._stamped())
        return min(self.INTERVAL, max(0.0, last + self.INTERVAL - self.clock()))

    def wait(self, cancel: threading.Event) -> None:
        """Block until a query may start, then stamp it; raise OperationalError if cancelled while waiting."""
        if self.INTERVAL <= 0:
            return
        delay = self.delay()
        if delay > 0:
            logger.info("Polling policy: next scheduler query in %.0fs", delay)
            if self.notify is not None:
                self.notify(delay)
            if cancel.wait(delay):
                raise OperationalError("scheduler query cancelled while waiting for the polling policy")
        self.last = self.clock()
        if self.STAMP_PATH:
            try:
                with open(self.STAMP_PATH, "w", encoding="ascii") as stream:
                    stream.write("%.3f" % self.last)
            except OSError as error:
                logger.debug("Cannot stamp the last scheduler query in %s: %s", self.STAMP_PATH, error)


class CollectionPoller:
    """Publish complete observations atomically, retaining the previous success on failure."""

    def __init__(self, collect: Callable[[str, threading.Event], Any], INTERVAL: float, clock: Callable[[], float] = time.monotonic, SAVEPATH: Optional[str] = None) -> None:
        if INTERVAL <= 0:
            raise ValueError("collection interval must be positive")
        self.collect, self.INTERVAL, self.clock = collect, INTERVAL, clock
        self.SAVEPATH = SAVEPATH
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.collection_lock = threading.Lock()
        self.error = ""
        self.thread: Optional[threading.Thread] = None
        self.latest = self._collect()
        self.deadline = self.latest.started + INTERVAL

    def _collect(self) -> Observation:
        started = self.clock()
        with tempfile.TemporaryDirectory(prefix="qtop-collection-", dir=self.SAVEPATH) as directory:
            state, system, backend, paths = self.collect(directory, self.stop)
            traces = {}
            for key, path in paths.items():
                with open(path, "rb") as stream:
                    traces[key] = (os.path.basename(path), stream.read())
        return Observation(state, system, backend, traces, started, self.clock())

    def refresh(self) -> bool:
        """Attempt at most one due collection; never publish a partial result."""
        with self.collection_lock:
            if self.stop.is_set() or self.clock() < self.deadline:
                return False
            try:
                observed = self._collect()
            except (OperationalError, OSError, ValueError, TypeError) as error:
                if not self.stop.is_set():
                    logger.warning("Scheduler collection failed; retaining last successful snapshot: %s", error)
                    with self.lock:
                        self.error = str(error)
            else:
                with self.lock:
                    self.latest, self.error = observed, ""
            # Keep the original cadence, skipping missed slots rather than overlapping.
            elapsed = max(0, self.clock() - self.deadline)
            self.deadline += (int(elapsed // self.INTERVAL) + 1) * self.INTERVAL
            return True

    def read(self) -> Tuple[Observation, str]:
        """Return one coherent publication and its most recent failure diagnostic."""
        with self.lock:
            return self.latest, self.error

    def _run(self) -> None:
        while not self.stop.wait(max(0, self.deadline - self.clock())):
            self.refresh()

    def start(self) -> None:
        """Start the sole collector once; redraws only read its published result."""
        if self.thread is None:
            self.thread = threading.Thread(target=self._run, name="qtop-collector", daemon=True)
            self.thread.start()

    def close(self) -> None:
        """Cancel in-flight commands and reap the worker before releasing its data."""
        self.stop.set()
        if self.thread is not None:
            self.thread.join()
