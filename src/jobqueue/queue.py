import random
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import class_row
from psycopg.types.json import Jsonb


@dataclass(frozen=True)
class Job:
    id: UUID
    type: str
    payload: Any
    attempts: int
    max_attempts: int
    locked_by: str
    lease_token: UUID
    lease_expires_at: datetime


def enqueue(
    conn: psycopg.Connection,
    type: str,
    payload: Any = None,
    *,
    priority: int = 0,
    run_at: datetime | None = None,
    max_attempts: int = 5,
    idempotency_key: str | None = None,
) -> UUID:
    """Add a job. Runs in the caller's transaction, if one is open.

    Higher priority runs first, then earliest run_at. Priority is strict: a steady
    stream of high-priority jobs starves lower ones. run_at delays the job until
    then and must be timezone-aware.

    If a job with this idempotency_key already exists, whatever its status, nothing
    is added and that job's id is returned. To rerun a dead one, use replay.
    """
    if run_at is not None and run_at.utcoffset() is None:
        # Postgres would read it in the session's timezone, hours off with no error.
        raise ValueError("run_at must be timezone-aware")
    # clock_timestamp, not now(): now() is the same for a whole transaction, which would
    # leave a batch in no particular order and send recovered jobs to the back of it.
    row = conn.execute(
        """
        INSERT INTO jobs (type, payload, priority, run_at, max_attempts, idempotency_key)
        VALUES (%s, %s, %s, coalesce(%s, clock_timestamp()), %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING id
        """,
        (
            type,
            Jsonb({} if payload is None else payload),
            priority,
            run_at,
            max_attempts,
            idempotency_key,
        ),
    ).fetchone()
    if row:
        return row[0]

    job_id, existing_type = conn.execute(
        "SELECT id, type FROM jobs WHERE idempotency_key = %s", (idempotency_key,)
    ).fetchone()
    if existing_type != type:  # two different jobs sharing a key: don't drop one silently
        raise ValueError(f"idempotency_key {idempotency_key!r} belongs to a {existing_type!r} job")
    return job_id


def lease(
    conn: psycopg.Connection,
    worker_id: str,
    lease_seconds: float = 30,
    types: list[str] | None = None,
) -> Job | None:
    """Claim the next due job, or return None if nothing is available.

    With types, only jobs of those types are considered.

    Jobs whose lease ran out (the worker crashed or stalled) are claimable
    again, and each claim counts as an attempt. One that already used its last
    attempt goes to the dead-letter queue instead. The claim must be committed
    before the job runs, so use an autocommit connection.
    """
    while job := _claim(conn, worker_id, lease_seconds, types):
        if job.attempts <= job.max_attempts:
            return job
        fail(conn, job, "lease expired on the final attempt (worker crashed or stalled)")
    return None


# ponytail: the index is ordered by priority, so a claim steps over every future job
# with a higher priority than the next due one (about 13 ms at 100k of them, 0.3 ms
# without). If that matters, hold future jobs in a separate 'scheduled' status.
def _claim(
    conn: psycopg.Connection, worker_id: str, lease_seconds: float, types: list[str] | None
) -> Job | None:
    with conn.cursor(row_factory=class_row(Job)) as cur:
        return cur.execute(
            """
            UPDATE jobs
            SET status = 'running',
                attempts = attempts + 1,
                locked_by = %s,
                lease_token = gen_random_uuid(),
                lease_expires_at = now() + make_interval(secs => %s)
            WHERE id = (
                SELECT id FROM jobs
                WHERE ((status = 'queued' AND run_at <= now())
                    OR (status = 'running' AND lease_expires_at <= now()))
                  AND (%s::text[] IS NULL OR type = ANY(%s))
                ORDER BY priority DESC, run_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id, type, payload, attempts, max_attempts,
                      locked_by, lease_token, lease_expires_at
            """,
            (worker_id, lease_seconds, types, types),
        ).fetchone()


# Fencing: lease_token identifies one specific claim and is cleared when the job
# leaves 'running', so a worker that lost its lease can't touch the job.


def heartbeat(conn: psycopg.Connection, job: Job, lease_seconds: float = 30) -> bool:
    """Extend the lease from now. False means the job was lost: stop working on it."""
    cur = conn.execute(
        """
        UPDATE jobs
        SET lease_expires_at = now() + make_interval(secs => %s)
        WHERE id = %s AND lease_token = %s
        """,
        (lease_seconds, job.id, job.lease_token),
    )
    return cur.rowcount == 1


def ack(conn: psycopg.Connection, job: Job) -> bool:
    """Mark a job succeeded. False means this claim no longer holds the job."""
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'succeeded', finished_at = now(),
            locked_by = NULL, lease_token = NULL, lease_expires_at = NULL
        WHERE id = %s AND lease_token = %s
        """,
        (job.id, job.lease_token),
    )
    return cur.rowcount == 1


def fail(
    conn: psycopg.Connection,
    job: Job,
    error: str,
    *,
    retry: bool = True,
    min_delay_seconds: float = 0,
    base_seconds: float = 1,
    max_seconds: float = 3600,
) -> str | None:
    """Record a failed attempt: retry later, or dead-letter if attempts ran out.

    The delay doubles each attempt up to max_seconds, then is randomised between
    half and all of that so jobs that failed together don't retry together. It is
    never less than min_delay_seconds. With retry=False the job is dead-lettered now.
    Returns the new status ('queued' or 'dead'), or None if the job was lost.
    """
    backoff = min(max_seconds, base_seconds * 2.0 ** min(job.attempts - 1, 60))
    delay = max(random.uniform(backoff / 2, backoff), min_delay_seconds * random.uniform(1, 1.1))
    row = conn.execute(
        """
        UPDATE jobs
        SET status = CASE WHEN %(retry)s AND attempts < max_attempts THEN 'queued' ELSE 'dead' END,
            finished_at = CASE WHEN %(retry)s AND attempts < max_attempts THEN NULL ELSE now() END,
            attempts = least(attempts, max_attempts),
            run_at = now() + make_interval(secs => %(delay)s),
            last_error = %(error)s,
            locked_by = NULL, lease_token = NULL, lease_expires_at = NULL
        WHERE id = %(id)s AND lease_token = %(token)s
        RETURNING status
        """,
        {
            "retry": retry,
            "delay": delay,
            # Postgres text can't hold NUL bytes, and a bad message must not block the retry.
            "error": error.replace("\x00", ""),
            "id": job.id,
            "token": job.lease_token,
        },
    ).fetchone()
    return row[0] if row else None


def replay(conn: psycopg.Connection, job_id: UUID) -> bool:
    """Requeue a dead job with a fresh set of attempts. False if it isn't dead."""
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'queued', attempts = 0, run_at = now(), finished_at = NULL
        WHERE id = %s AND status = 'dead'
        """,
        (job_id,),
    )
    return cur.rowcount == 1
