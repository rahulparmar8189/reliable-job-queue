-- One table. The dead-letter queue is just status = 'dead'.
CREATE TABLE jobs (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    type             text        NOT NULL,
    payload          jsonb       NOT NULL DEFAULT '{}',
    priority         int         NOT NULL DEFAULT 0,          -- higher runs first
    run_at           timestamptz NOT NULL DEFAULT clock_timestamp(), -- not before this time
    idempotency_key  text        UNIQUE,                      -- duplicate enqueues collapse
    status           text        NOT NULL DEFAULT 'queued'
                     CHECK (status IN ('queued', 'running', 'succeeded', 'dead')),
    attempts         int         NOT NULL DEFAULT 0,
    max_attempts     int         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    last_error       text,
    locked_by        text,                                    -- worker id holding the lease
    lease_token      uuid,                                    -- new for every claim; fences out stale workers
    lease_expires_at timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz
);

-- Leasing scans only unfinished jobs, so keep the index partial.
CREATE INDEX jobs_ready_idx ON jobs (priority DESC, run_at) WHERE status IN ('queued', 'running');
