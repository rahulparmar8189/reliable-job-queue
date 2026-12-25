import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from jobqueue.queue import ack, enqueue, fail, lease


@pytest.fixture
def cli(test_dsn):
    def run(*args, dsn=test_dsn, code=0):
        result = subprocess.run(
            [sys.executable, "-c", "from jobqueue.cli import main; main()", *map(str, args)],
            env=os.environ | {"JOBQUEUE_DSN": dsn, "NO_COLOR": "1", "COLUMNS": "200"},
            capture_output=True,
            text=True,
        )
        assert result.returncode == code, result.stdout + result.stderr
        assert "Traceback" not in result.stderr
        return result.stdout if code == 0 else result.stdout + result.stderr

    return run


def kill_job(conn, type="t", payload=None, error="boom"):
    job_id = enqueue(conn, type, payload, max_attempts=1, priority=100)
    assert fail(conn, lease(conn, "w1"), error) == "dead"
    return job_id


def test_empty_queue(conn, cli):
    assert cli("stats") == "No jobs.\n"
    assert cli("ls") == "No matching jobs.\n"
    assert cli("dlq") == "0 dead\n"
    assert cli("replay", "--all") == "Requeued 0\n"


def test_stats_counts_every_state(conn, cli):
    kill_job(conn, "a")
    enqueue(conn, "a")
    ack(conn, lease(conn, "w1"))
    for _ in range(2):  # one running, one stalled
        enqueue(conn, "a")
        lease(conn, "w1")
    conn.execute(
        "UPDATE jobs SET lease_expires_at = now() WHERE id = (SELECT id FROM jobs WHERE status = 'running' LIMIT 1)"
    )
    now = datetime.now(timezone.utc)
    enqueue(conn, "a", run_at=now + timedelta(hours=1))
    for _ in range(3):
        enqueue(conn, "typo", run_at=now - timedelta(hours=2))

    lines = [line.split() for line in cli("stats").splitlines()]
    #                   ready scheduled running stalled succeeded dead
    assert lines[1] == ["a", "0", "1", "1", "1", "1", "1", "-"]
    assert lines[2][:-1] == ["typo", "3", "0", "0", "0", "0", "0"]
    assert lines[2][-1].startswith("2:00:0")


def test_ls_filters_and_limits(conn, cli):
    dead = kill_job(conn, "a")
    queued = [enqueue(conn, "b") for _ in range(3)]
    assert len(cli("ls").splitlines()) == 1 + 4
    assert str(dead) in cli("ls", "--status", "dead")
    assert str(dead) not in cli("ls", "--type", "b")
    assert [line.split()[0] for line in cli("ls", "--limit", 2).splitlines()[1:]] == [
        str(queued[2]),
        str(queued[1]),
    ]
    cli("ls", "--status", "bogus", code=2)


def test_dlq_shows_why_a_job_died(conn, cli):
    old = kill_job(conn, "a")
    new = kill_job(conn, "b", {"to": "x"}, error="ValueError: bad\naddress")
    out = cli("dlq")
    assert out.index(str(new)) < out.index(str(old))
    assert "ValueError: bad address" in out
    assert '{"to": "x"}' in out
    assert out.endswith("2 dead\n")
    assert cli("dlq", "--limit", 1).endswith("2 dead, showing 1\n")
    assert str(old) not in cli("dlq", "--type", "b")


def test_job_data_cannot_send_escape_codes_to_the_terminal(conn, cli):
    kill_job(conn, "t\x1b[2J", {"k": "\x1b[31m"}, error="\x1b]0;owned\x07")
    for command in ("stats", "ls", "dlq"):
        out = cli(command)
        assert "\x1b" not in out and "\x07" not in out


def test_replay_by_id(conn, cli):
    first, second = kill_job(conn), kill_job(conn)
    assert cli("replay", first) == "Requeued 1\n"
    assert dict(conn.execute("SELECT id, status FROM jobs").fetchall()) == {first: "queued", second: "dead"}

    missing = uuid4()
    out = cli("replay", second, missing, code=1)  # does what it can, reports the rest
    assert "Requeued 1\n" in out and f"Not a dead job: {missing}" in out


def test_replay_all_of_a_type(conn, cli):
    kill_job(conn, "a"), kill_job(conn, "a"), kill_job(conn, "b")
    assert cli("replay", "--all", "--type", "a") == "Requeued 2\n"
    assert conn.execute("SELECT type FROM jobs WHERE status = 'dead'").fetchall() == [("b",)]
    assert cli("replay", "--all") == "Requeued 1\n"


def test_ambiguous_replay_changes_nothing(conn, cli):
    dead = kill_job(conn)
    for args in ([], [dead, "--all"], [dead, "--type", "t"], ["--type", "t"], ["not-a-uuid"]):
        cli("replay", *args, code=2)
    assert conn.execute("SELECT status FROM jobs").fetchall() == [("dead",)]


def test_database_problems_are_explained(cli):
    assert "Can't reach the database" in cli("stats", dsn="dbname=no_such_db_here", code=1)
    assert "Apply schema.sql" in cli("stats", dsn="dbname=postgres", code=1)
