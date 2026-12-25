"""Kill -9 workers while they charge an account, then check that nothing was lost or doubled.

Uses a temporary database. Exits with status 1 if any check fails.
"""

import os
import random
import subprocess
import sys
import time
from pathlib import Path
from statistics import median

from jobqueue import db
from jobqueue.queue import enqueue

import charges

JOBS = 600
WORKERS = 4
FAILURE_RATE = 0.1
WORK_SECONDS = 0.15
KILL_EVERY = 1.0
TIME_LIMIT = 120


def main(dsn) -> bool:
    started = time.monotonic()

    def say(message):
        print(f"[{time.monotonic() - started:5.1f}s] {message}", flush=True)

    def start_worker():
        return subprocess.Popen(
            [sys.executable, Path(__file__).with_name("charges.py"), str(FAILURE_RATE), str(WORK_SECONDS)],
            env=os.environ | {"JOBQUEUE_DSN": dsn},
            stderr=subprocess.DEVNULL,  # tracebacks of the simulated failures
        )

    with db.connect(dsn) as conn:

        def one(sql, *params):
            return conn.execute(sql, params).fetchone()[0]

        conn.execute(charges.SCHEMA)
        conn.execute("INSERT INTO accounts VALUES ('acme', 0)")
        with conn.transaction():
            for n in range(JOBS):
                enqueue(conn, "charge", {"account": "acme", "cents": n}, max_attempts=50)
            poison = enqueue(conn, "poison", max_attempts=3, priority=1)
        say(f"{JOBS} charges and 1 poison job queued; {WORKERS} workers; {FAILURE_RATE:.0%} random failures")

        workers = [start_worker() for _ in range(WORKERS)]
        orphans = {}  # (job id, attempt) held by a dead worker -> when it died
        recovery_times = []
        deaths = 0
        next_kill = time.monotonic() + KILL_EVERY
        try:
            while one("SELECT count(*) FROM jobs WHERE status IN ('queued', 'running')"):
                if time.monotonic() - started > TIME_LIMIT:
                    say("FAILED: time limit reached")
                    return False
                if time.monotonic() >= next_kill:
                    random.choice(workers).kill()  # SIGKILL: no chance to clean up
                    next_kill = time.monotonic() + KILL_EVERY

                for i, worker in enumerate(workers):
                    if worker.poll() is None:
                        continue
                    died, deaths = time.monotonic(), deaths + 1
                    held = conn.execute(
                        "SELECT id, attempts FROM jobs WHERE status = 'running' AND split_part(locked_by, ':', 2) = %s",
                        (str(worker.pid),),
                    ).fetchall()
                    orphans |= dict.fromkeys(held, died)
                    done = one("SELECT count(*) FROM jobs WHERE status = 'succeeded'")
                    say(f"worker {worker.pid} died holding {len(held)} jobs; {done}/{JOBS} done")
                    workers[i] = start_worker()  # what systemd, Docker or Kubernetes would do

                for (job_id, attempt), died in list(orphans.items()):
                    if one("SELECT attempts > %s OR status = 'dead' FROM jobs WHERE id = %s", attempt, job_id):
                        recovery_times.append(time.monotonic() - died)
                        del orphans[job_id, attempt]
                time.sleep(0.02)
        finally:
            for worker in workers:
                worker.terminate()
            for worker in workers:
                worker.wait()

        say("queue is empty")
        runs = one("SELECT count(*) FROM charge_runs")
        print(f"\n{deaths} workers killed, {len(recovery_times)} jobs orphaned and recovered")
        if recovery_times:
            print(
                f"recovery time: median {median(recovery_times):.2f}s, max {max(recovery_times):.2f}s"
                " (the lease is 1s)"
            )
        print(f"the charge handler ran {runs} times for {JOBS} jobs\n")

        checks = {
            "no job lost": one("SELECT count(*) FROM jobs WHERE type = 'charge' AND status = 'succeeded'") == JOBS,
            "every charge applied exactly once": one("SELECT count(*) FROM charges") == JOBS
            and one("SELECT balance_cents FROM accounts") == -sum(range(JOBS)),
            "poison job is in the dead-letter queue": one("SELECT status FROM jobs WHERE id = %s", poison) == "dead",
        }
        for name, ok in checks.items():
            print(f"{'PASS' if ok else 'FAIL'}  {name}")
        return all(checks.values())


if __name__ == "__main__":
    with db.temporary_database("jobqueue_chaos") as temp_dsn:
        ok = main(temp_dsn)
    sys.exit(not ok)
