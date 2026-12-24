import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

import psycopg
import pytest

from jobqueue.queue import enqueue, lease
from jobqueue.worker import Worker


@contextmanager
def running(dsn, handlers, **options):
    """Run a worker in a thread, then stop it and surface any error it raised."""
    worker = Worker(handlers, dsn, **{"poll_seconds": 0.05, "retry_base_seconds": 0.05} | options)
    with ThreadPoolExecutor(1) as pool:
        result = pool.submit(worker.run)
        try:
            yield result
        finally:
            worker.stop()
        result.result(timeout=10)


def wait_until(check, timeout=10):
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.02)


def counts(conn):
    return dict(conn.execute("SELECT status, count(*) FROM jobs GROUP BY 1").fetchall())


def test_runs_handlers_and_completes_jobs(conn, test_dsn):
    for n in range(20):
        enqueue(conn, "double", {"n": n})
    seen = []
    with running(test_dsn, {"double": lambda job: seen.append(job.payload["n"])}):
        wait_until(lambda: counts(conn) == {"succeeded": 20})
    assert sorted(seen) == list(range(20))


def test_raising_handler_is_retried_then_dead_lettered(conn, test_dsn):
    enqueue(conn, "flaky", max_attempts=3)
    enqueue(conn, "broken", max_attempts=2)
    enqueue(conn, "exits", max_attempts=1)

    def flaky(job):
        if job.attempts < 3:
            raise RuntimeError("not yet")

    def broken(job):
        raise ValueError("bad input")

    with running(test_dsn, {"flaky": flaky, "broken": broken, "exits": lambda job: sys.exit("bye")}):
        wait_until(lambda: counts(conn) == {"succeeded": 1, "dead": 2})
    rows = conn.execute("SELECT type, status, attempts, last_error FROM jobs ORDER BY type").fetchall()
    assert rows == [
        ("broken", "dead", 2, "ValueError: bad input"),
        ("exits", "dead", 1, "SystemExit: bye"),
        ("flaky", "succeeded", 3, "RuntimeError: not yet"),
    ]


def test_runs_exactly_concurrency_jobs_at_once(conn, test_dsn):
    for _ in range(12):
        enqueue(conn, "t")
    lock, active, peak = threading.Lock(), 0, 0

    def handler(job):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.1)
        with lock:
            active -= 1

    with running(test_dsn, {"t": handler}, concurrency=4):
        wait_until(lambda: counts(conn) == {"succeeded": 12})
    assert peak == 4


def test_heartbeats_keep_a_long_job_from_being_run_twice(conn, test_dsn):
    enqueue(conn, "slow")
    runs = []

    def slow(job):
        runs.append(job.attempts)
        time.sleep(2)  # over three times the lease

    with running(test_dsn, {"slow": slow}, lease_seconds=0.6):
        with running(test_dsn, {"slow": slow}, lease_seconds=0.6):
            wait_until(lambda: counts(conn) == {"succeeded": 1})
    assert runs == [1]


def test_leaves_job_types_it_cannot_handle(conn, test_dsn):
    enqueue(conn, "other", priority=10)
    enqueue(conn, "mine")
    with running(test_dsn, {"mine": lambda job: None}):
        wait_until(lambda: counts(conn) == {"succeeded": 1, "queued": 1})
    assert conn.execute("SELECT status, attempts FROM jobs WHERE type='other'").fetchone() == ("queued", 0)


def test_lost_database_connection_stops_the_worker_loudly(conn, test_dsn):
    with pytest.raises(psycopg.OperationalError):
        with running(test_dsn, {"t": lambda job: None}) as result:
            others = "FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
            wait_until(lambda: conn.execute(f"SELECT count(*) {others}").fetchone()[0] == 1)
            conn.execute(f"SELECT pg_terminate_backend(pid) {others}")
            wait_until(result.done)


SLOW_WORKER = """
import sys, time
from jobqueue.worker import Worker

def slow(job):
    print("started", flush=True)
    time.sleep(1.5)

Worker({"slow": slow}, sys.argv[1], concurrency=3, lease_seconds=0.6).run()
"""


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signal_finishes_current_jobs_and_takes_no_more(conn, test_dsn, sig):
    for _ in range(10):
        enqueue(conn, "slow")
    proc = subprocess.Popen([sys.executable, "-c", SLOW_WORKER, test_dsn], stdout=subprocess.PIPE, text=True)
    try:
        for _ in range(3):
            assert proc.stdout.readline() == "started\n"
        proc.send_signal(sig)
        assert proc.wait(timeout=10) == 0
    finally:
        proc.kill()
        proc.wait()
        proc.stdout.close()

    rows = conn.execute("SELECT status, attempts, count(*) FROM jobs GROUP BY 1, 2 ORDER BY 1").fetchall()
    assert rows == [("queued", 0, 7), ("succeeded", 1, 3)]


def test_jobs_finishing_during_shutdown_keep_their_leases(conn, test_dsn):
    for _ in range(3):
        enqueue(conn, "slow")
    proc = subprocess.Popen([sys.executable, "-c", SLOW_WORKER, test_dsn], stdout=subprocess.PIPE, text=True)
    try:
        for _ in range(3):
            assert proc.stdout.readline() == "started\n"
        proc.send_signal(signal.SIGTERM)
        while proc.poll() is None:  # each job outlasts its lease, and someone wants it
            assert lease(conn, "thief") is None
            time.sleep(0.02)
    finally:
        proc.kill()
        proc.wait()
        proc.stdout.close()
    assert conn.execute("SELECT status, attempts, count(*) FROM jobs GROUP BY 1, 2").fetchall() == [
        ("succeeded", 1, 3)
    ]


def test_second_signal_exits_immediately(conn, test_dsn):
    enqueue(conn, "slow")
    code = SLOW_WORKER.replace("time.sleep(1.5)", "time.sleep(60)")
    proc = subprocess.Popen([sys.executable, "-c", code, test_dsn], stdout=subprocess.PIPE, text=True)
    try:
        assert proc.stdout.readline() == "started\n"
        proc.send_signal(signal.SIGTERM)
        time.sleep(0.5)
        assert proc.poll() is None  # draining
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=5) == -signal.SIGTERM
    finally:
        proc.kill()
        proc.wait()
        proc.stdout.close()
