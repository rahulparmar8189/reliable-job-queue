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
    lease_expires_at: datetime


def enqueue(
    conn: psycopg.Connection,
    type: str,
    payload: Any = None,
    *,
    priority: int = 0,
    run_at: datetime | None = None,
    max_attempts: int = 5,
) -> UUID:
    """Add a job. Runs in the caller's transaction, if one is open."""
    row = conn.execute(
        """
        INSERT INTO jobs (type, payload, priority, run_at, max_attempts)
        VALUES (%s, %s, %s, coalesce(%s, now()), %s)
        RETURNING id
        """,
        (type, Jsonb({} if payload is None else payload), priority, run_at, max_attempts),
    ).fetchone()
    return row[0]


def lease(conn: psycopg.Connection, worker_id: str, lease_seconds: float = 30) -> Job | None:
    """Claim the next due job, or return None if nothing is available.

    The claim must be committed before the job runs, so use an autocommit
    connection. worker_id must be unique per worker: ack relies on it.
    """
    with conn.cursor(row_factory=class_row(Job)) as cur:
        return cur.execute(
            """
            UPDATE jobs
            SET status = 'running',
                attempts = attempts + 1,
                locked_by = %s,
                lease_expires_at = now() + make_interval(secs => %s)
            WHERE id = (
                SELECT id FROM jobs
                WHERE status = 'queued' AND run_at <= now()
                ORDER BY priority DESC, run_at
                LIMIT 1
                FOR UPDATE SKIP LOCKED
            )
            RETURNING id, type, payload, attempts, max_attempts, locked_by, lease_expires_at
            """,
            (worker_id, lease_seconds),
        ).fetchone()


def ack(conn: psycopg.Connection, job_id: UUID, worker_id: str) -> bool:
    """Mark a job succeeded. False means this worker doesn't hold the job."""
    cur = conn.execute(
        """
        UPDATE jobs
        SET status = 'succeeded', finished_at = now(), locked_by = NULL, lease_expires_at = NULL
        WHERE id = %s AND locked_by = %s AND status = 'running'
        """,
        (job_id, worker_id),
    )
    return cur.rowcount == 1
