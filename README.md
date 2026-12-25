# reliable-job-queue

[![CI](https://github.com/rahulparmar8189/reliable-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/rahulparmar8189/reliable-job-queue/actions/workflows/ci.yml)

A background job queue in Python on Postgres. Jobs survive `kill -9`, failures retry with exponential backoff, and jobs that keep failing go to a dead-letter queue you can inspect and replay.

## See it survive crashes

```
docker compose run --build --rm demo
```

Four workers charge an account 600 times. 10% of the steps fail at random, a worker is killed with `kill -9` every second, and one job kills any worker that touches it. From one run on a laptop:

```
19 workers killed, 35 jobs orphaned and recovered
recovery time: median 0.96s, max 1.03s (the lease is 1s)
the charge handler ran 758 times for 600 jobs

PASS  no job lost
PASS  every charge applied exactly once
PASS  poison job is in the dead-letter queue
```

`docker compose down` removes the database afterwards. Without Docker, `uv run python demo/chaos.py` uses your local Postgres (in a temporary database).

## How it works

```mermaid
stateDiagram-v2
    [*] --> queued: enqueue
    queued --> running: lease
    running --> succeeded: ack
    running --> queued: fail (retry after backoff)
    running --> running: lease expired, another worker takes over
    running --> dead: out of attempts
    dead --> queued: replay
```

Everything is one `jobs` table ([schema.sql](schema.sql)) and a handful of short SQL statements ([queue.py](src/jobqueue/queue.py)).

- **No double claims.** Workers claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`, so they skip rows another worker is claiming instead of waiting for them.
- **Crash recovery.** A claim is a lease that expires. Live workers extend it with heartbeats; a dead worker's jobs become claimable again. The claim query handles this itself, so there is no separate cleanup process.
- **Fencing.** Every claim gets a random token, and finishing a job requires the current one. A worker that froze and came back can't overwrite the newer run.
- **Poison jobs.** Each claim counts as an attempt, so a job that kills its worker before it can report anything still ends up in the dead-letter queue.
- **Graceful shutdown.** On SIGTERM a worker takes no new jobs, and keeps heartbeating the current ones until they finish.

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

## Example: LLM jobs

LLM calls are slow, rate-limited and sometimes fail, which is what a job queue is for. [demo/triage.py](demo/triage.py) sorts support tickets with Claude (category, urgency, one-line summary):

```
uv run python demo/triage.py --simulate   # no API key: a local stand-in that fails half the time
uv run python demo/triage.py              # real API: set ANTHROPIC_API_KEY first
```

| What happens | What the job does |
|---|---|
| Timeout, dropped connection, 5xx, overloaded | Retries with backoff |
| Rate limited, or any error with a `retry-after` | Waits at least as long as the API asked (`raise RetryAfter(message, seconds)`) |
| Bad request, bad key, or the model declines | Goes straight to the dead-letter queue (`raise PermanentError(message)`) |
| Worker dies after saving the answer | The next run finds the saved answer and doesn't pay for a second call |

The SDK's own retries are turned off, so there is one retry policy, and a waiting job doesn't hold up a worker. A worker that dies during a call, before the answer is saved, does pay for that call twice.

The tests run the real Anthropic SDK against the local stand-in, not the live API.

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

## Performance

Queue overhead only: the handler does nothing. Real worker processes, 4 threads each, median of 3 rounds.

| Workers | Jobs/s | Lease p50 | Lease p99 |
|---|---|---|---|
| 1 | 3,168 | 0.30 ms | 0.49 ms |
| 4 | 7,968 | 0.47 ms | 0.80 ms |
| 16 | 9,070 | 1.52 ms | 6.78 ms |

Measured with `uv run python bench/bench.py` on an Apple M1 (8 cores, 16 GB) with Postgres 14 on the same machine and default settings. Going from 4 to 16 workers adds little here because workers and database share 8 cores. macOS doesn't force writes all the way to disk by default, so expect different numbers on a Linux server.

## Tradeoffs and limits

- **At-least-once, not exactly-once.** See [Idempotency](#idempotency).
- **Why Postgres and not Redis or Kafka?** Jobs are durable by default, can be added in the same transaction as your own data, and can be inspected with SQL. The cost is throughput: one database is the ceiling, and Redis or Kafka go well beyond it.
- **Recovery takes up to one lease.** The default is 30 s. A shorter lease recovers faster but costs more heartbeats, and a brief stall is more likely to cause a repeat run.
- **Hung handlers hang forever.** Heartbeats keep them alive, so network calls need their own timeout.
- **Priority is strict.** A steady stream of high-priority jobs starves lower ones.
- **Many future high-priority jobs slow down claims.** Each claim steps over them: about 13 ms with 100,000 of them, 0.3 ms without.
- **Polling.** An idle worker notices a new job within 0.5 s by default.
- **Finished jobs are kept.** Nothing deletes them yet, so a long-running deployment needs a cleanup job.

## Dev

```
uv sync
uv run pytest      # needs a local Postgres; set JOBQUEUE_ADMIN_DSN if "dbname=postgres" doesn't work for you
```
