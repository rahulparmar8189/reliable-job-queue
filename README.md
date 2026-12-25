# reliable-job-queue

A durable background job queue on Postgres: leases with crash recovery, exponential-backoff retries, and a replayable dead-letter queue. At-least-once delivery plus idempotency.

Status: in progress (Phase 7 done: crash recovery, retries with exponential backoff and jitter, a dead-letter queue with replay, priorities, scheduled jobs, a concurrent worker with graceful shutdown, idempotency, and a command-line tool).

## Usage

```python
from jobqueue import db
from jobqueue.queue import enqueue
from jobqueue.worker import Worker

with db.connect("dbname=jobqueue") as conn:  # needs schema.sql applied once
    enqueue(conn, "email", {"to": "a@example.com"})

def send_email(job):
    print("sending to", job.payload["to"])  # raise to retry

Worker({"email": send_email}, "dbname=jobqueue", concurrency=4).run()  # until SIGTERM or Ctrl-C
```

## Idempotency

A job can run more than once, for example if its worker dies after the work but before recording it. No queue can rule that out, so the aim is for a repeat to have no effect:

- **Adding a job twice:** `enqueue(conn, "charge", {...}, idempotency_key="charge:order-42")` adds it once and returns the same id every time.
- **Running a job twice, database effects:** write a row keyed by `job.id` in the same transaction as the effect, and skip the effect if the row exists. [demo/charges.py](demo/charges.py) does this.
- **Running a job twice, external APIs:** pass `job.id` as the API's own idempotency key. If it has none, a repeat can take effect twice.

`tests/test_idempotency.py` runs 1,000 charges through 10 worker processes with random failures and `kill -9`, and checks that each one is applied exactly once.

## Command line

Set `JOBQUEUE_DSN` to your database, then:

```
$ uv run jobqueue stats
TYPE   READY  SCHEDULED  RUNNING  STALLED  SUCCEEDED  DEAD  OLDEST WAIT
email  0      1          1        0        3          1     -
emial  1      0          0        0        0          0     0:42:00
```

Here `emial` is a typo: no worker handles that type, so its wait keeps growing.

- `jobqueue ls [--status STATUS] [--type TYPE] [--limit N]`: list jobs, newest first
- `jobqueue dlq [--type TYPE] [--limit N]`: dead jobs with their error and payload
- `jobqueue replay ID...` or `jobqueue replay --all [--type TYPE]`: requeue dead jobs

## Dev

```
uv sync
uv run pytest      # needs a local Postgres; set JOBQUEUE_ADMIN_DSN if "dbname=postgres" doesn't work for you
```
