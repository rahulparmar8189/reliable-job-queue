import os
from pathlib import Path

import psycopg

SCHEMA = Path(__file__).resolve().parents[2] / "schema.sql"


def dsn() -> str:
    return os.environ.get("JOBQUEUE_DSN", "dbname=jobqueue")


def connect(dsn_: str | None = None) -> psycopg.Connection:
    return psycopg.connect(dsn_ or dsn(), autocommit=True)


def init_schema(conn: psycopg.Connection) -> None:
    conn.execute(SCHEMA.read_text())
