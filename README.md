# reliable-job-queue

A durable background job queue on Postgres: leases with crash recovery, exponential-backoff retries, and a replayable dead-letter queue. At-least-once delivery plus idempotency.

Status: in progress (Phase 1 done: enqueue, lease and ack, with no double-leasing under 50 concurrent workers).

## Dev

```
uv sync
uv run pytest      # needs a local Postgres; set JOBQUEUE_ADMIN_DSN if "dbname=postgres" doesn't work for you
```
