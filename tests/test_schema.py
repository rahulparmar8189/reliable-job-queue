import psycopg
import pytest


def test_defaults(conn):
    row = conn.execute(
        "INSERT INTO jobs (type) VALUES ('t') RETURNING status, attempts, max_attempts, priority"
    ).fetchone()
    assert row == ("queued", 0, 5, 0)


def test_rejects_unknown_status(conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        conn.execute("INSERT INTO jobs (type, status) VALUES ('t', 'bogus')")


def test_idempotency_key_is_unique(conn):
    conn.execute("INSERT INTO jobs (type, idempotency_key) VALUES ('t', 'k')")
    with pytest.raises(psycopg.errors.UniqueViolation):
        conn.execute("INSERT INTO jobs (type, idempotency_key) VALUES ('t', 'k')")
