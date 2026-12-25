import time
from datetime import datetime, timedelta, timezone

import pytest

from jobqueue.queue import enqueue, lease


def from_now(**kwargs):
    return datetime.now(timezone.utc) + timedelta(**kwargs)


def drain(conn):
    order = []
    while job := lease(conn, "w1"):
        order.append(job.type)
    return order


def test_higher_priority_first_then_oldest(conn):
    enqueue(conn, "low", priority=-1)
    enqueue(conn, "normal-1")
    enqueue(conn, "normal-2")
    enqueue(conn, "high-1", priority=10)
    enqueue(conn, "high-2", priority=10)
    assert drain(conn) == ["high-1", "high-2", "normal-1", "normal-2", "low"]


def test_batch_runs_in_order_and_a_recovered_job_keeps_its_place(conn):
    with conn.transaction():
        for n in range(20):
            enqueue(conn, str(n))
    assert lease(conn, "crashed").type == "0"
    conn.execute("UPDATE jobs SET lease_expires_at = now() WHERE status = 'running'")
    assert drain(conn) == [str(n) for n in range(20)]


def test_priority_beats_waiting_longer(conn):
    enqueue(conn, "old", run_at=from_now(hours=-1))
    enqueue(conn, "urgent", priority=1)
    assert drain(conn) == ["urgent", "old"]


def test_future_job_waits_without_blocking_lower_priority_work(conn):
    enqueue(conn, "future", priority=100, run_at=from_now(hours=1))
    enqueue(conn, "now")
    assert drain(conn) == ["now"]


def test_scheduled_job_runs_once_due(conn):
    due = from_now(seconds=0.5)
    enqueue(conn, "t", run_at=due)
    assert lease(conn, "w1") is None

    deadline = time.monotonic() + 5
    while not lease(conn, "w1"):
        assert time.monotonic() < deadline, "scheduled job never ran"
        time.sleep(0.01)
    assert datetime.now(timezone.utc) >= due


def test_run_at_in_another_timezone_means_the_same_instant(conn):
    due = from_now(hours=1)
    enqueue(conn, "t", run_at=due.astimezone(timezone(timedelta(hours=-8))))
    assert conn.execute("SELECT run_at FROM jobs").fetchone()[0] == due


def test_naive_run_at_is_rejected(conn):
    with pytest.raises(ValueError, match="timezone-aware"):
        enqueue(conn, "t", run_at=datetime.now())
