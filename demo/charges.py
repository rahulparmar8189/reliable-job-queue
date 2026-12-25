"""A handler that is safe to run twice: each job charges the account exactly once.

Run a worker with: JOBQUEUE_DSN=... python demo/charges.py [failure_rate]
"""

import random
import sys

from jobqueue import db
from jobqueue.worker import Worker

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (name text PRIMARY KEY, balance_cents bigint NOT NULL);
CREATE TABLE IF NOT EXISTS charges (job_id uuid PRIMARY KEY, account text NOT NULL, cents bigint NOT NULL);
-- Every time the handler ran, so you can see how often a naive one would have charged.
CREATE TABLE IF NOT EXISTS charge_runs (job_id uuid NOT NULL);
"""

failure_rate = 0.0


def maybe_fail(where):
    if random.random() < failure_rate:
        raise RuntimeError(f"simulated failure {where}")


def charge(job):
    account, cents = job.payload["account"], job.payload["cents"]
    with db.connect() as conn:
        conn.execute("INSERT INTO charge_runs VALUES (%s)", (job.id,))

        # The charges row marks the job as done, and commits together with the balance
        # change: either both happened or neither did.
        with conn.transaction():
            first_time = conn.execute(
                "INSERT INTO charges VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                (job.id, account, cents),
            ).rowcount
            maybe_fail("halfway through")
            if first_time:
                conn.execute(
                    "UPDATE accounts SET balance_cents = balance_cents - %s WHERE name = %s",
                    (cents, account),
                )
    maybe_fail("after charging, before the queue knows")


if __name__ == "__main__":
    failure_rate = float(sys.argv[1]) if len(sys.argv) > 1 else 0.0
    Worker(
        {"charge": charge}, concurrency=2, lease_seconds=1, poll_seconds=0.1, retry_base_seconds=0.05
    ).run()
