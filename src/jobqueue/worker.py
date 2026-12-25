import logging
import os
import random
import signal
import socket
import threading
import time
from collections.abc import Callable, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from typing import Any
from uuid import uuid4

import psycopg

from jobqueue import db
from jobqueue.queue import Job, ack, fail, heartbeat, lease

log = logging.getLogger(__name__)

Handler = Callable[[Job], Any]


class PermanentError(Exception):
    """Raise from a handler when retrying can't help: the job is dead-lettered now."""


class RetryAfter(Exception):
    """Raise from a handler to retry no sooner than the given number of seconds."""

    def __init__(self, message: str, seconds: float):
        super().__init__(message)
        self.seconds = seconds


class Worker:
    """Runs jobs whose type is in handlers, up to concurrency at a time.

    A handler that returns completes its job; one that raises fails it, to be
    retried (see also PermanentError and RetryAfter). Leases are extended for as long as the handler runs, so a handler
    that can hang (a network call, say) needs its own timeout.
    """

    def __init__(
        self,
        handlers: Mapping[str, Handler],
        dsn: str | None = None,
        *,
        concurrency: int = 4,
        lease_seconds: float = 30,
        poll_seconds: float = 0.5,
        retry_base_seconds: float = 1,
    ):
        self.id = f"{socket.gethostname()}:{os.getpid()}:{uuid4().hex[:6]}"
        self._handlers = dict(handlers)
        self._dsn = dsn
        self._concurrency = concurrency
        self._lease_seconds = lease_seconds
        self._poll_seconds = poll_seconds
        self._retry_base_seconds = retry_base_seconds
        self._stopping = False

    def stop(self) -> None:
        """Take no new jobs; run() returns once the current ones finish."""
        # A plain flag, not an Event: setting an Event from a signal handler can deadlock.
        self._stopping = True

    def run(self) -> None:
        """Work until stop(), SIGTERM or SIGINT. A second signal kills immediately.

        Raises if the database connection is lost. Run it under something that
        restarts it; unfinished jobs are picked up again when their leases expire.
        """
        previous = {}
        if threading.current_thread() is threading.main_thread():
            for sig in (signal.SIGTERM, signal.SIGINT):
                previous[sig] = signal.signal(sig, self._on_signal)
        try:
            # ponytail: every thread shares this one connection (psycopg locks it), so a
            # worker's queue operations are serialised. Run more worker processes to scale.
            with db.connect(self._dsn) as conn, ThreadPoolExecutor(self._concurrency) as pool:
                self._loop(conn, pool)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def _on_signal(self, signum, frame) -> None:
        self.stop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            signal.signal(sig, signal.SIG_DFL)

    def _loop(self, conn: psycopg.Connection, pool: ThreadPoolExecutor) -> None:
        """Claim jobs and keep their leases alive; the pool does the work."""
        types = list(self._handlers)
        running: dict[Future, Job] = {}
        beat_every = self._lease_seconds / 3  # survives one missed beat
        next_beat = time.monotonic() + beat_every

        while running or not self._stopping:
            claimed = None
            if not self._stopping and len(running) < self._concurrency:
                claimed = lease(conn, self.id, self._lease_seconds, types)
                if claimed:
                    running[pool.submit(self._run_job, conn, claimed)] = claimed

            if time.monotonic() >= next_beat:
                for job in running.values():
                    heartbeat(conn, job, self._lease_seconds)
                next_beat = time.monotonic() + beat_every

            if not claimed:  # full, idle or draining: wait for a slot or the next poll
                pause = self._poll_seconds * random.uniform(0.5, 1)
                pause = max(0, min(pause, next_beat - time.monotonic()))
                if running:
                    wait(running, timeout=pause, return_when=FIRST_COMPLETED)
                else:
                    time.sleep(pause)

            for future in [f for f in running if f.done()]:
                job = running.pop(future)
                if error := future.exception():
                    log.error("could not record the result of job %s", job.id, exc_info=error)

    def _run_job(self, conn: psycopg.Connection, job: Job) -> None:
        try:
            self._handlers[job.type](job)
        except BaseException as e:  # including SystemExit, which would only end this thread
            error = f"{type(e).__name__}: {e}"
            log.warning("job %s failed, attempt %s: %s", job.id, job.attempts, error, exc_info=True)
            recorded = fail(
                conn,
                job,
                error,
                retry=not isinstance(e, PermanentError),
                min_delay_seconds=e.seconds if isinstance(e, RetryAfter) else 0,
                base_seconds=self._retry_base_seconds,
            )
        else:
            recorded = ack(conn, job)
        if not recorded:
            log.warning("job %s lost its lease while running; result ignored", job.id)
