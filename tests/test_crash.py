import subprocess
import sys
import time

from jobqueue.queue import ack, enqueue, heartbeat, lease

# A real worker process: claims a job, then heartbeats forever without finishing.
STUCK_WORKER = """
import sys, time
from jobqueue import db
from jobqueue.queue import heartbeat, lease

with db.connect(sys.argv[1]) as c:
    job = lease(c, "victim", lease_seconds=1)
    print(job.id, flush=True)
    while heartbeat(c, job, lease_seconds=1):
        time.sleep(0.1)
"""


def expire(conn):
    conn.execute("UPDATE jobs SET lease_expires_at = now()")


def test_killed_worker_job_is_finished_by_another(conn, test_dsn):
    job_id = enqueue(conn, "t")
    victim = subprocess.Popen(
        [sys.executable, "-c", STUCK_WORKER, test_dsn], stdout=subprocess.PIPE, text=True
    )
    try:
        assert victim.stdout.readline().strip() == str(job_id)
        time.sleep(1.5)  # longer than the lease: only heartbeats keep it held
        assert victim.poll() is None
        assert lease(conn, "rescuer") is None
    finally:
        victim.kill()  # SIGKILL: no cleanup runs
        victim.wait()
        victim.stdout.close()

    deadline = time.monotonic() + 5
    while not (job := lease(conn, "rescuer")):
        assert time.monotonic() < deadline, "job was never recovered"
        time.sleep(0.05)

    assert (job.id, job.attempts) == (job_id, 2)
    assert ack(conn, job)
    assert conn.execute("SELECT status FROM jobs").fetchall() == [("succeeded",)]


def test_worker_that_lost_its_lease_is_fenced_out(conn):
    enqueue(conn, "t")
    stale = lease(conn, "w1")
    expire(conn)
    current = lease(conn, "w2")

    assert not heartbeat(conn, stale)
    assert not ack(conn, stale)
    assert ack(conn, current)


def test_stale_claim_is_fenced_out_even_for_the_same_worker(conn):
    enqueue(conn, "t")
    stale = lease(conn, "w1")
    expire(conn)
    current = lease(conn, "w1")

    assert not heartbeat(conn, stale)
    assert not ack(conn, stale)
    assert ack(conn, current)


def test_late_ack_counts_if_nobody_reclaimed_the_job(conn):
    enqueue(conn, "t")
    job = lease(conn, "w1")
    expire(conn)
    assert ack(conn, job)
    assert lease(conn, "w2") is None
