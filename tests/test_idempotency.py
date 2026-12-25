import os
import runpy
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from jobqueue import db
from jobqueue.queue import ack, enqueue, lease

DEMO = Path(__file__).parents[1] / "demo" / "charges.py"
WORKERS = 10
JOBS = 1000


def test_enqueue_same_key_returns_the_existing_job(conn):
    first = enqueue(conn, "t", {"n": 1}, idempotency_key="k")
    assert enqueue(conn, "t", {"n": 2}, idempotency_key="k") == first
    assert conn.execute("SELECT payload FROM jobs").fetchall() == [({"n": 1},)]


def test_enqueue_same_key_does_not_rerun_a_finished_job(conn):
    first = enqueue(conn, "t", idempotency_key="k")
    assert ack(conn, lease(conn, "w1"))
    assert enqueue(conn, "t", idempotency_key="k") == first
    assert lease(conn, "w1") is None


def test_enqueue_without_a_key_always_adds(conn):
    assert enqueue(conn, "t") != enqueue(conn, "t")


def test_enqueue_key_of_another_job_type_is_an_error(conn):
    enqueue(conn, "email", idempotency_key="order-42")
    with pytest.raises(ValueError, match="belongs to a 'email' job"):
        enqueue(conn, "invoice", idempotency_key="order-42")


def test_enqueue_same_key_concurrently_adds_one_job(conn, test_dsn):
    start = Barrier(20, timeout=30)

    def submit(_):
        with db.connect(test_dsn) as c:
            start.wait()
            return [enqueue(c, "t", idempotency_key=f"k{n}") for n in range(20)]

    with ThreadPoolExecutor(20) as pool:
        results = list(pool.map(submit, range(20)))
    assert all(ids == results[0] for ids in results)
    assert conn.execute("SELECT count(*) FROM jobs").fetchone() == (20,)


def test_each_charge_applies_once_despite_failures_and_killed_workers(conn, test_dsn):
    conn.execute(runpy.run_path(str(DEMO))["SCHEMA"])
    conn.execute("INSERT INTO accounts VALUES ('acme', 0)")
    with conn.transaction():
        for n in [*range(JOBS), *range(JOBS)]:  # every job submitted twice
            enqueue(
                conn,
                "charge",
                {"account": "acme", "cents": n},
                max_attempts=50,
                idempotency_key=f"charge:{n}",
            )

    env = os.environ | {"JOBQUEUE_DSN": test_dsn}
    procs = [
        subprocess.Popen([sys.executable, DEMO, "0.15"], env=env, stderr=subprocess.DEVNULL)
        for _ in range(WORKERS)
    ]
    try:
        deadline = time.monotonic() + 60
        to_kill = procs[:3]
        done = 0
        while done < JOBS:
            assert time.monotonic() < deadline, f"only {done} jobs finished"
            time.sleep(0.05)
            done = conn.execute("SELECT count(*) FROM jobs WHERE status = 'succeeded'").fetchone()[0]
            if to_kill and done > 200 * (4 - len(to_kill)):  # at 200, 400 and 600 done
                to_kill.pop().kill()
        assert not to_kill
        for p in procs[3:]:
            p.send_signal(signal.SIGTERM)
        assert [p.wait(timeout=10) for p in procs[3:]] == [0] * (WORKERS - 3)
    finally:
        for p in procs:
            p.kill()
            p.wait()

    def one(sql):
        return conn.execute(sql).fetchone()[0]

    runs = one("SELECT count(*) FROM charge_runs")
    print(f"{JOBS} jobs, handler ran {runs} times, {one('SELECT count(*) FROM charges')} charges")
    assert runs > JOBS  # some really did run more than once
    assert one("SELECT count(*) FROM jobs") == JOBS
    assert one("SELECT count(*) FROM charges") == JOBS
    assert one("SELECT balance_cents FROM accounts") == -sum(range(JOBS))
