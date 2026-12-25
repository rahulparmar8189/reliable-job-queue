"""Queue overhead: real worker processes running a handler that does nothing.

Reports jobs/s and lease() latency for 1, 4 and 16 workers, against a backlog that
never runs dry. Uses a temporary database. Takes about a minute.
"""

import multiprocessing as mp
import signal
import time
from statistics import median, quantiles

from jobqueue import db, worker

WORKER_COUNTS = [1, 4, 16]
ROUNDS = 3
WARM_UP = 1.0
MEASURE = 4.0
BACKLOG = 60_000


def run_worker(dsn, begin, end, results):
    latencies = []
    real_lease = worker.lease

    def timed_lease(*args):
        before = time.monotonic()
        job = real_lease(*args)
        after = time.monotonic()
        if job and begin.value <= before and after <= end.value:
            latencies.append((after - before) * 1000)
        return job

    worker.lease = timed_lease
    w = worker.Worker({"noop": lambda job: None}, dsn, concurrency=4)
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    w.run()  # until SIGTERM
    results.put(latencies)


def measure(dsn, count):
    """One round: (jobs/s, lease latencies in ms)."""
    with db.connect(dsn) as conn:
        conn.execute("TRUNCATE jobs")
        conn.execute("INSERT INTO jobs (type) SELECT 'noop' FROM generate_series(1, %s)", (BACKLOG,))
        conn.execute("VACUUM ANALYZE jobs")

        begin, end = mp.Value("d", float("inf")), mp.Value("d", float("inf"))
        results = mp.Queue()
        procs = [mp.Process(target=run_worker, args=(dsn, begin, end, results)) for _ in range(count)]
        for p in procs:
            p.start()
        done = "SELECT count(*) FROM jobs WHERE status = 'succeeded'"
        while conn.execute(done).fetchone()[0] < count:  # all processes are up, or nearly
            time.sleep(0.05)
        time.sleep(WARM_UP)

        before = conn.execute(done).fetchone()[0]
        begin.value = time.monotonic()
        end.value = begin.value + MEASURE
        time.sleep(MEASURE)
        elapsed = time.monotonic() - begin.value
        after = conn.execute(done).fetchone()[0]
        for p in procs:
            p.terminate()
        latencies = [ms for _ in procs for ms in results.get(timeout=30)]
        for p in procs:
            p.join()
        assert after < BACKLOG, "backlog ran dry; raise BACKLOG"
    return (after - before) / elapsed, latencies


if __name__ == "__main__":
    print("workers  jobs/s (min-max)      lease p50  lease p99", flush=True)
    with db.temporary_database("jobqueue_bench") as temp_dsn:
        for count in WORKER_COUNTS:
            rounds = [measure(temp_dsn, count) for _ in range(ROUNDS)]
            rates = [rate for rate, _ in rounds]
            cuts = quantiles([ms for _, latencies in rounds for ms in latencies], n=100)
            spread = f"{median(rates):.0f} ({min(rates):.0f}-{max(rates):.0f})"
            print(f"{count:>7}  {spread:<20}  {cuts[49]:6.2f} ms  {cuts[98]:6.2f} ms", flush=True)
