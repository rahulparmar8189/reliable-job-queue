import time
from dataclasses import replace

from jobqueue.queue import ack, enqueue, fail, heartbeat, lease, replay


def expire(conn):
    conn.execute("UPDATE jobs SET lease_expires_at = now() WHERE status = 'running'")


def kill_job(conn):
    """Enqueue a job and fail its only attempt."""
    job_id = enqueue(conn, "t", max_attempts=1)
    assert fail(conn, lease(conn, "w1"), "boom") == "dead"
    return job_id


def test_failing_job_backs_off_then_goes_to_the_dlq(conn):
    enqueue(conn, "t", max_attempts=4)
    leased_at, statuses = [], []
    deadline = time.monotonic() + 15
    while "dead" not in statuses:
        assert time.monotonic() < deadline
        if job := lease(conn, "w1"):
            leased_at.append(time.monotonic())
            statuses.append(fail(conn, job, f"boom {job.attempts}", base_seconds=0.2))
        time.sleep(0.01)

    assert statuses == ["queued", "queued", "queued", "dead"]
    gaps = [b - a for a, b in zip(leased_at, leased_at[1:])]
    print("backoff gaps:", [round(g, 2) for g in gaps])
    for gap, full in zip(gaps, [0.2, 0.4, 0.8]):  # doubles; jitter spans half to all of it
        assert full / 2 <= gap <= full + 0.5  # allow for a slow machine

    assert conn.execute(
        "SELECT status, attempts, last_error, finished_at IS NOT NULL, locked_by FROM jobs"
    ).fetchone() == ("dead", 4, "boom 4", True, None)
    assert lease(conn, "w1") is None


def test_backoff_is_capped(conn):
    enqueue(conn, "t")
    job = replace(lease(conn, "w1"), attempts=100_000)
    assert fail(conn, job, "boom", max_seconds=60) == "queued"
    wait = conn.execute("SELECT extract(epoch FROM run_at - now())::float FROM jobs").fetchone()[0]
    assert 25 < wait <= 60


def test_error_with_nul_byte_is_stored(conn):
    enqueue(conn, "t")
    assert fail(conn, lease(conn, "w1"), "bad\x00bytes") == "queued"
    assert conn.execute("SELECT last_error FROM jobs").fetchone() == ("badbytes",)


def test_job_that_always_crashes_its_worker_is_dead_lettered(conn):
    poison = enqueue(conn, "poison", priority=1, max_attempts=3)
    for attempt in (1, 2, 3):
        assert lease(conn, "w1").attempts == attempt
        expire(conn)
    healthy = enqueue(conn, "healthy")

    # The same call buries the poison job and moves on to the next one.
    assert lease(conn, "w1").id == healthy
    status, attempts, error = conn.execute(
        "SELECT status, attempts, last_error FROM jobs WHERE id = %s", (poison,)
    ).fetchone()
    assert (status, attempts) == ("dead", 3)
    assert "lease expired" in error


def test_worker_that_lost_its_lease_cannot_fail_the_job(conn):
    enqueue(conn, "t")
    stale = lease(conn, "w1")
    expire(conn)
    current = lease(conn, "w2")
    assert fail(conn, stale, "boom") is None
    assert ack(conn, current)


def test_replay_gives_a_dead_job_fresh_attempts(conn):
    job_id = kill_job(conn)
    assert replay(conn, job_id)
    job = lease(conn, "w1")
    assert (job.id, job.attempts) == (job_id, 1)
    assert ack(conn, job)
    assert not replay(conn, job_id)  # only dead jobs


def test_claim_from_before_a_replay_is_fenced_out(conn):
    enqueue(conn, "t", max_attempts=1)
    stale = lease(conn, "w1")
    expire(conn)
    assert lease(conn, "w1") is None  # buried
    assert replay(conn, stale.id)
    current = lease(conn, "w1")

    assert (stale.locked_by, stale.attempts) == (current.locked_by, current.attempts)
    assert not heartbeat(conn, stale)
    assert not ack(conn, stale)
    assert ack(conn, current)


def test_fail_without_retry_goes_straight_to_the_dlq(conn):
    enqueue(conn, "t", max_attempts=5)
    assert fail(conn, lease(conn, "w1"), "never going to work", retry=False) == "dead"
    row = conn.execute("SELECT attempts, last_error, finished_at IS NOT NULL FROM jobs").fetchone()
    assert row == (1, "never going to work", True)


def test_min_delay_overrides_a_shorter_backoff_only(conn):
    def wait_after(**options):
        conn.execute("TRUNCATE jobs")
        enqueue(conn, "t")
        fail(conn, lease(conn, "w1"), "boom", **options)
        return conn.execute("SELECT extract(epoch FROM run_at - now())::float FROM jobs").fetchone()[0]

    assert 59 < wait_after(base_seconds=1, min_delay_seconds=60) <= 66
    assert 49 < wait_after(base_seconds=100, min_delay_seconds=1) <= 100
