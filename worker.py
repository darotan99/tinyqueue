"""Runs jobs from a Queue."""

from __future__ import annotations

import logging
import threading
import traceback
from typing import Callable, Optional

from .core import Job, Queue

log = logging.getLogger("tinyqueue")


def exponential_backoff(attempt: int) -> float:
    """2s, 4s, 8s ... capped at one hour."""
    return min(2 ** min(attempt, 12), 3600)


class Worker:
    def __init__(self, queue: Queue, *, lease: float = 60, poll_interval: float = 1,
                 backoff: Callable[[int], float] = exponential_backoff) -> None:
        self.queue = queue
        self.lease = lease
        self.poll_interval = poll_interval
        self.backoff = backoff
        self._stop = threading.Event()

    def stop(self) -> None:
        """Finish the current job, then leave the run loop."""
        self._stop.set()

    def run(self, burst: bool = False) -> None:
        """Process jobs until stopped. With burst=True, exit when none are ready."""
        while not self._stop.is_set():
            if not self.run_once():
                if burst:
                    return
                self._stop.wait(self.poll_interval)

    def run_once(self) -> bool:
        """Process at most one job. Returns False if none was ready."""
        job = self.queue.claim(self.lease)
        if job is None:
            return False
        func = self.queue.tasks.get(job.task)
        if func is None:
            self.queue.fail(job, f"unknown task {job.task!r}", self.backoff(job.attempts))
            log.error("job %s: unknown task %r", job.id, job.task)
            return True

        error: Optional[str] = None
        finished = threading.Event()
        beat = threading.Thread(target=self._heartbeat, args=(job, finished), daemon=True)
        beat.start()
        try:
            func(*job.args, **job.kwargs)
        except Exception:
            error = traceback.format_exc()
        finally:
            finished.set()
            beat.join()

        if error is None:
            owned = self.queue.complete(job)
            log.info("job %s (%s) done", job.id, job.task)
        else:
            owned = self.queue.fail(job, error, self.backoff(job.attempts))
            log.warning("job %s (%s) failed:\n%s", job.id, job.task, error)
        if not owned:
            log.warning("job %s: lease was lost; result not recorded", job.id)
        return True

    def _heartbeat(self, job: Job, finished: threading.Event) -> None:
        while not finished.wait(self.lease / 3):
            try:
                self.queue.heartbeat(job, self.lease)
            except Exception:
                log.exception("job %s: heartbeat failed", job.id)
