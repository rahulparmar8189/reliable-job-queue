"""The LLM demo, using the real Anthropic SDK against a local stand-in for the API."""

import random
import sys
from pathlib import Path

import anthropic
import pytest

from jobqueue.queue import enqueue, lease
from test_worker import counts, running, wait_until

sys.path.insert(0, str(Path(__file__).parents[1] / "demo"))
import triage  # noqa: E402
from fake_claude import FakeClaude  # noqa: E402


@pytest.fixture
def results(conn):
    conn.execute(triage.SCHEMA)
    conn.execute("TRUNCATE triage")
    return lambda: conn.execute("SELECT count(*) FROM triage").fetchone()[0]


def handler(fake, dsn):
    client = anthropic.Anthropic(base_url=fake.url, api_key="not-a-real-key", timeout=0.5)
    return triage.make_handler(client, dsn)


def scripted(*faults):
    faults = list(faults)
    return lambda: faults.pop(0) if faults else None


def test_ticket_is_sent_and_the_answer_saved(conn, test_dsn, results):
    job_id = enqueue(conn, "triage", {"ticket": "I was charged twice"})
    with FakeClaude() as fake, running(test_dsn, {"triage": handler(fake, test_dsn)}):
        wait_until(lambda: counts(conn) == {"succeeded": 1})
    row = conn.execute("SELECT * FROM triage").fetchone()
    assert row == (job_id, "other", "low", "(simulated answer)", triage.MODEL, 100, 20)

    [(_, body)] = fake.requests
    assert body["messages"] == [{"role": "user", "content": "I was charged twice"}]
    assert body["fallbacks"] == "default"
    assert body["output_config"]["effort"] == "low"
    assert body["output_config"]["format"]["type"] == "json_schema"


@pytest.mark.parametrize("fault", ["429", "500", "529", "hang", "schema_enforcement_failed", "max_tokens"])
def test_temporary_problem_is_retried_by_the_queue(conn, test_dsn, results, fault):
    enqueue(conn, "triage", {"ticket": "x"})
    with FakeClaude(scripted(fault)) as fake, running(test_dsn, {"triage": handler(fake, test_dsn)}):
        wait_until(lambda: counts(conn) == {"succeeded": 1})
    assert conn.execute("SELECT attempts FROM jobs").fetchone() == (2,)
    assert len(fake.requests) == 2  # one per attempt: the SDK didn't retry on its own as well
    assert results() == 1


@pytest.mark.parametrize("fault", ["400", "401", "refusal"])
def test_hopeless_request_is_not_retried(conn, test_dsn, results, fault):
    enqueue(conn, "triage", {"ticket": "x"})
    with FakeClaude(scripted(fault)) as fake, running(test_dsn, {"triage": handler(fake, test_dsn)}):
        wait_until(lambda: counts(conn) == {"dead": 1})
    attempts, error = conn.execute("SELECT attempts, last_error FROM jobs").fetchone()
    assert attempts == 1 and error.startswith("PermanentError: ")
    assert len(fake.requests) == 1


def test_waits_as_long_as_the_api_asks(conn, test_dsn, results):
    enqueue(conn, "triage", {"ticket": "x"})
    with FakeClaude(scripted("429"), retry_after=1.5) as fake:
        with running(test_dsn, {"triage": handler(fake, test_dsn)}):  # backoff alone: 0.05s
            wait_until(lambda: counts(conn) == {"succeeded": 1})
    (first, _), (second, _) = fake.requests
    assert 1.5 <= second - first < 3


def test_rerun_after_a_crash_does_not_pay_again(conn, test_dsn, results):
    enqueue(conn, "triage", {"ticket": "x"})
    job = lease(conn, "w1")
    with FakeClaude() as fake:
        run = handler(fake, test_dsn)
        run(job)  # saves the answer; imagine the worker dies here, before the ack
        run(job)
    assert len(fake.requests) == 1
    assert results() == 1


def test_every_ticket_gets_one_answer_from_a_very_flaky_api(conn, test_dsn, results):
    rng = random.Random(1)
    faults = ["429", "500", "529", "schema_enforcement_failed"]
    with conn.transaction():
        for n in range(200):
            enqueue(conn, "triage", {"ticket": f"ticket {n}"}, max_attempts=50)
    with FakeClaude(lambda: rng.choice(faults) if rng.random() < 0.4 else None) as fake:
        handlers = {"triage": handler(fake, test_dsn)}
        with running(test_dsn, handlers, concurrency=4), running(test_dsn, handlers, concurrency=4):
            wait_until(lambda: counts(conn) == {"succeeded": 200}, timeout=30)
    assert len(fake.requests) > 200
    assert results() == 200
