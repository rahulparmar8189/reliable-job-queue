import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import psycopg
from psycopg.conninfo import make_conninfo

SCHEMA = Path(__file__).resolve().parents[2] / "schema.sql"


def dsn() -> str:
    return os.environ.get("JOBQUEUE_DSN", "dbname=jobqueue")


def connect(dsn_: str | None = None) -> psycopg.Connection:
    return psycopg.connect(dsn_ or dsn(), autocommit=True)


def init_schema(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text())


@contextmanager
def temporary_database(prefix: str) -> Iterator[str]:
    """DSN of a new database with the schema applied, dropped afterwards.

    For the tests, demo and benchmark. $JOBQUEUE_ADMIN_DSN must be allowed to
    create databases.
    """
    admin_dsn = os.environ.get("JOBQUEUE_ADMIN_DSN", "dbname=postgres")
    name = f"{prefix}_{uuid4().hex[:8]}"
    temp_dsn = make_conninfo(admin_dsn, dbname=name)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
        try:
            with connect(temp_dsn) as conn:
                init_schema(conn)
            yield temp_dsn
        finally:
            admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')
