# reliable-job-queue

A durable background job queue on Postgres: leases with crash recovery, exponential-backoff retries, and a replayable dead-letter queue. At-least-once delivery plus idempotency.

Status: in progress (Phase 0 done: schema and test harness).

## Dev

```
uv sync
uv run pytest      # needs a local Postgres; set JOBQUEUE_ADMIN_DSN if "dbname=postgres" doesn't work for you
```
