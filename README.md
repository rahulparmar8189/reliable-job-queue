# reliable-job-queue

A durable background job queue on Postgres: leases with crash recovery, exponential-backoff retries, and a replayable dead-letter queue. At-least-once delivery plus idempotency.

Status: in progress (Phase 5 done: crash recovery, retries with exponential backoff and jitter, a dead-letter queue with replay, priorities, scheduled jobs, and a concurrent worker with graceful shutdown).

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

A job can run more than once (for example if its worker dies after the work but before recording it), so handlers must be safe to repeat.

## Dev

```
uv sync
uv run pytest      # needs a local Postgres; set JOBQUEUE_ADMIN_DSN if "dbname=postgres" doesn't work for you
```
