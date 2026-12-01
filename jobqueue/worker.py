from __future__ import annotations

import threading
import time
import traceback
from typing import Any, Callable

from .queue import JobQueue

Handler = Callable[[Any], Any]


class Worker:
    """Pulls jobs and dispatches them to handlers registered by job name."""

    def __init__(self, queue: JobQueue, handlers: dict[str, Handler], lease_seconds: float = 30.0):
        self.queue, self.handlers, self.lease = queue, dict(handlers), lease_seconds

    def run_once(self) -> bool:
        """Process at most one job. Returns False if nothing was ready."""
        job = self.queue.claim(self.lease)
        if job is None:
            return False
        handler = self.handlers.get(job.name)
        if handler is None:
            self.queue.fail(job.id, f"no handler registered for '{job.name}'")
            return True
        try:
            result = handler(job.payload)
        except Exception as e:  # handler bugs must never kill the worker
            self.queue.fail(job.id, f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}")
        else:
            try:
                self.queue.complete(job.id, result)
            except TypeError as e:  # non-JSON-serialisable result
                self.queue.fail(job.id, f"result not serialisable: {e}")
        return True

    def drain(self, max_jobs: int = 10_000) -> int:
        """Process jobs until none are ready. Returns the number processed."""
        n = 0
        while n < max_jobs and self.run_once():
            n += 1
        return n

    def run_forever(self, stop: threading.Event, poll_interval: float = 0.5) -> None:
        while not stop.is_set():
            if not self.run_once():
                stop.wait(poll_interval)
