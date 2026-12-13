-- Jobs: one row per unit of work. A job is "pending" until a worker claims it,
-- "running" while a worker holds its lease, and ends "succeeded", "dead"
-- (out of attempts, or a permanent error) or "cancelled".
-- A failed attempt with retries left goes back to "pending" with a later run_at.
CREATE TABLE jobs (
    id               BIGSERIAL PRIMARY KEY,
    queue            TEXT        NOT NULL DEFAULT 'default',
    type             TEXT        NOT NULL,
    payload          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    priority         SMALLINT    NOT NULL DEFAULT 0,
    state            TEXT        NOT NULL DEFAULT 'pending'
                     CHECK (state IN ('pending', 'running', 'succeeded', 'dead', 'cancelled')),
    attempts         INT         NOT NULL DEFAULT 0,
    max_attempts     INT         NOT NULL DEFAULT 5 CHECK (max_attempts > 0),
    run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    timeout_seconds  INT         NOT NULL DEFAULT 300 CHECK (timeout_seconds > 0),
    unique_key       TEXT,
    last_error       TEXT,
    result           JSONB,
    locked_by        TEXT,
    lease_expires_at TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at       TIMESTAMPTZ,
    finished_at      TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The hot path: "give me the best ready job". Partial index = only pending rows.
CREATE INDEX jobs_fetch_idx ON jobs (queue, priority DESC, run_at, id) WHERE state = 'pending';
-- The reaper looks for running jobs whose lease has expired.
CREATE INDEX jobs_lease_idx ON jobs (lease_expires_at) WHERE state = 'running';
CREATE INDEX jobs_state_idx ON jobs (state, id DESC);
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE finished_at IS NOT NULL;
-- At most one live job per unique key (deduplication / idempotent enqueue).
CREATE UNIQUE INDEX jobs_unique_key_idx ON jobs (unique_key)
    WHERE unique_key IS NOT NULL AND state IN ('pending', 'running');

-- History of every attempt, for debugging and throughput stats.
CREATE TABLE job_attempts (
    id          BIGSERIAL PRIMARY KEY,
    job_id      BIGINT      NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    attempt     INT         NOT NULL,
    worker_id   TEXT        NOT NULL,
    outcome     TEXT        NOT NULL,  -- succeeded | retry | dead | released
    error       TEXT,
    started_at  TIMESTAMPTZ,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX job_attempts_job_idx ON job_attempts (job_id, attempt);
CREATE INDEX job_attempts_finished_idx ON job_attempts (finished_at);

CREATE TABLE queues (
    name       TEXT PRIMARY KEY,
    paused     BOOLEAN     NOT NULL DEFAULT false,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE workers (
    id           TEXT PRIMARY KEY,
    hostname     TEXT        NOT NULL,
    queues       TEXT[]      NOT NULL,
    concurrency  INT         NOT NULL,
    in_flight    INT         NOT NULL DEFAULT 0,
    processed    BIGINT      NOT NULL DEFAULT 0,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Recurring jobs (cron). next_run_at is claimed with FOR UPDATE SKIP LOCKED,
-- so any number of server instances can run the scheduler safely.
CREATE TABLE schedules (
    name            TEXT PRIMARY KEY,
    cron            TEXT        NOT NULL,
    queue           TEXT        NOT NULL DEFAULT 'default',
    type            TEXT        NOT NULL,
    payload         JSONB       NOT NULL DEFAULT '{}'::jsonb,
    priority        SMALLINT    NOT NULL DEFAULT 0,
    max_attempts    INT         NOT NULL DEFAULT 5,
    timeout_seconds INT         NOT NULL DEFAULT 300,
    enabled         BOOLEAN     NOT NULL DEFAULT true,
    last_run_at     TIMESTAMPTZ,
    next_run_at     TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Wake idle workers immediately (LISTEN/NOTIFY) instead of waiting for the next poll.
CREATE FUNCTION conveyor_notify_job() RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('conveyor_jobs', NEW.queue);
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER jobs_notify_insert AFTER INSERT ON jobs
    FOR EACH ROW WHEN (NEW.state = 'pending' AND NEW.run_at <= now())
    EXECUTE FUNCTION conveyor_notify_job();

CREATE TRIGGER jobs_notify_update AFTER UPDATE OF state ON jobs
    FOR EACH ROW WHEN (NEW.state = 'pending' AND OLD.state <> 'pending' AND NEW.run_at <= now())
    EXECUTE FUNCTION conveyor_notify_job();
