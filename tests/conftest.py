import pytest

from jobqueue import db


@pytest.fixture(scope="session")
def test_dsn():
    with db.temporary_database("jobqueue_test") as dsn:
        yield dsn


@pytest.fixture
def conn(test_dsn):
    """A fresh connection with an empty jobs table."""
    with db.connect(test_dsn) as c:
        c.execute("TRUNCATE jobs")
        yield c
