import os
import uuid

import psycopg
import pytest

from jobqueue import db

ADMIN_DSN = os.environ.get("JOBQUEUE_ADMIN_DSN", "dbname=postgres")


@pytest.fixture(scope="session")
def test_dsn():
    """A throwaway database with the schema applied, dropped at the end."""
    name = f"jobqueue_test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(ADMIN_DSN, autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
        try:
            with psycopg.connect(f"dbname={name}", autocommit=True) as c:
                db.init_schema(c)
            yield f"dbname={name}"
        finally:
            admin.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


@pytest.fixture
def conn(test_dsn):
    """A fresh connection with an empty jobs table."""
    with db.connect(test_dsn) as c:
        c.execute("TRUNCATE jobs")
        yield c
