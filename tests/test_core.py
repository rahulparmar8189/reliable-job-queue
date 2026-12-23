from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from jobqueue import db
from jobqueue.queue import ack, enqueue, lease

# Each worker holds its own connection; Postgres defaults to max_connections=100.
WORKERS = 50
JOBS = 1000


def test_enqueue_lease_ack(conn):
    job_id = enqueue(conn, "email", {"to": "a@example.com"})

    job = lease(conn, "w1")
    assert (job.id, job.type, job.payload) == (job_id, "email", {"to": "a@example.com"})
    assert (job.attempts, job.locked_by) == (1, "w1")
    assert lease(conn, "w2") is None  # already taken

    assert ack(conn, job.id, "w1")
    row = conn.execute("SELECT status, locked_by, finished_at IS NOT NULL FROM jobs").fetchone()
    assert row == ("succeeded", None, True)
    assert lease(conn, "w1") is None


def test_lease_on_empty_queue(conn):
    assert lease(conn, "w1") is None


def test_only_the_holder_can_ack_and_only_once(conn):
    enqueue(conn, "t")
    job = lease(conn, "w1")
    assert not ack(conn, job.id, "w2")
    assert ack(conn, job.id, "w1")
    assert not ack(conn, job.id, "w1")


def test_enqueue_rolls_back_with_the_callers_transaction(conn):
    with conn.transaction(force_rollback=True):
        enqueue(conn, "t")
    assert lease(conn, "w1") is None


def test_concurrent_workers_lease_each_job_exactly_once(conn, test_dsn):
    with conn.transaction():
        ids = {enqueue(conn, "t", {"n": n}) for n in range(JOBS)}
    start = Barrier(WORKERS, timeout=30)

    def work(n):
        leased = []
        with db.connect(test_dsn) as c:
            start.wait()  # everyone connected, now race
            while job := lease(c, f"w{n}"):
                leased.append(job.id)
                assert ack(c, job.id, f"w{n}")
        return leased

    with ThreadPoolExecutor(WORKERS) as pool:
        leases = Counter(id for got in pool.map(work, range(WORKERS)) for id in got)

    assert set(leases) == ids  # none lost
    assert set(leases.values()) == {1}  # none leased twice
    assert conn.execute("SELECT status, attempts, count(*) FROM jobs GROUP BY 1, 2").fetchall() == [
        ("succeeded", 1, JOBS)
    ]
