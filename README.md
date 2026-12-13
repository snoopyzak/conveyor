# Conveyor

[![CI](https://github.com/snoopyzak/conveyor/actions/workflows/ci.yml/badge.svg)](https://github.com/snoopyzak/conveyor/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-17-336791)
![License: MIT](https://img.shields.io/badge/license-MIT-green)

**A distributed background job queue for Go, built on PostgreSQL.**

Web apps push slow or unreliable work (sending emails, resizing images, calling webhooks,
generating reports) to a queue so requests stay fast. Conveyor does that with the database you
already run: no Redis, no RabbitMQ. Any number of workers on any number of machines pull jobs
safely, failed jobs are retried with exponential backoff, crashed workers are detected and their
jobs recovered, and everything is visible in a live dashboard and in Prometheus/Grafana.

![Conveyor dashboard](docs/dashboard.png)

## Features

- **Safe concurrent consumption** with `SELECT … FOR UPDATE SKIP LOCKED`: workers never claim the
  same job and never block each other.
- **Instant pickup** through PostgreSQL `LISTEN/NOTIFY` (idle workers wake up in milliseconds),
  with polling as a fallback for delayed jobs.
- **Retries** with exponential backoff and jitter, per-job `max_attempts`, `RetryAfter(err, d)`
  for rate limits, `Permanent(err)` to skip retries, and a **dead-letter** state with one-click
  requeue.
- **Leases and heartbeats**: a running job is reserved for a lease that the worker keeps
  extending. If a worker crashes or loses its network, a reaper puts its jobs back in the queue.
  A **fencing token** (job id + attempt + worker id) stops a "zombie" worker from overwriting
  the result of the attempt that replaced it.
- **Scheduling**: delayed jobs (`run_at`), cron schedules (`*/5 * * * *`, `@every 30s`) that
  fire exactly once even with several server instances, priorities, per-job timeouts.
- **Deduplication** with unique keys (idempotent enqueue).
- **Graceful shutdown**: workers stop fetching, let running jobs finish, and release the ones
  that don't finish in time without burning an attempt.
- **Operations**: REST API, web dashboard (queues, jobs, attempt history, workers, schedules,
  pause/resume), Prometheus metrics for server and workers, a provisioned Grafana dashboard,
  optional API token, retention cleanup, health and readiness probes.

## Quick start

Run the whole demo stack (PostgreSQL, server, 3 workers, a load generator, Prometheus, Grafana):

```bash
docker compose up --build
```

| URL | What |
| --- | --- |
| http://localhost:8080 | Conveyor dashboard and REST API |
| http://localhost:3000 | Grafana (dashboard "Conveyor", no login) |
| http://localhost:9090 | Prometheus |

The load generator enqueues ~15 jobs per second of five demo types. Some fail on purpose: emails
hit a flaky SMTP server, webhooks get rate limited (`429`, retried after the delay the handler
asks for), and one webhook endpoint is always down, so you can watch jobs retry with backoff and
land in the dead-letter queue.

| Job detail: every attempt, its worker and error | Grafana |
| --- | --- |
| ![Job detail](docs/jobs.png) | ![Grafana](docs/grafana.png) |

## Using it from Go

```go
pool, _ := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
conveyor.Migrate(ctx, pool)

// Producer (e.g. in an HTTP handler)
client := conveyor.NewClient(pool)
client.Enqueue(ctx, "email.send", Welcome{To: user.Email},
    conveyor.Queue("emails"),
    conveyor.MaxAttempts(10),
    conveyor.UniqueKey("welcome:"+user.ID)) // enqueue twice, run once

// Consumer (any number of processes / machines)
w := conveyor.NewWorker(pool, conveyor.WorkerOptions{
    Queues:      []string{"emails"},
    Concurrency: 20,
    Metrics:     prometheus.DefaultRegisterer,
})
w.Handle("email.send", func(ctx context.Context, job *conveyor.Job) (any, error) {
    var p Welcome
    if err := job.Decode(&p); err != nil {
        return nil, conveyor.Permanent(err) // bad payload: don't retry
    }
    id, err := mailer.Send(ctx, p.To)
    return map[string]string{"message_id": id}, err // the result is stored with the job
})
w.Run(ctx) // returns after a graceful drain when ctx is cancelled
```

## Using it over HTTP

```bash
# enqueue
curl -X POST localhost:8080/api/v1/jobs -H 'Content-Type: application/json' -d '{
  "type": "image.resize", "queue": "media", "priority": 5, "delay_seconds": 10,
  "payload": {"url": "https://cdn.example.com/cat.jpg", "widths": [320, 640]}
}'

# recurring job
curl -X PUT localhost:8080/api/v1/schedules/nightly-report -H 'Content-Type: application/json' \
  -d '{"cron": "0 3 * * *", "type": "report.generate", "queue": "reports"}'
```

| Method | Path | |
| --- | --- | --- |
| `POST` | `/api/v1/jobs` | enqueue (`type`, `queue`, `payload`, `priority`, `max_attempts`, `run_at` or `delay_seconds`, `timeout_seconds`, `unique_key`) |
| `POST` | `/api/v1/jobs/batch` | enqueue up to 1000 jobs in one transaction |
| `GET` | `/api/v1/jobs` | list, filter by `state`, `queue`, `type`; keyset pagination with `before_id` |
| `GET` | `/api/v1/jobs/{id}` | job with its full attempt history |
| `POST` | `/api/v1/jobs/{id}/retry` · `/cancel` | requeue a dead/cancelled job · cancel a pending one |
| `GET` | `/api/v1/queues` | per-queue counts and latency |
| `POST` | `/api/v1/queues/{name}/pause` · `/resume` · `/retry-dead` | queue controls |
| `GET` | `/api/v1/stats` | totals and per-minute throughput |
| `GET` | `/api/v1/workers` | live workers (heartbeat in the last 30 s) |
| `GET` `PUT` `DELETE` | `/api/v1/schedules[/{name}]` | cron schedules |
| `GET` | `/metrics` · `/healthz` · `/readyz` | Prometheus, liveness, readiness |

With `--api-token` (or `CONVEYOR_API_TOKEN`), every write endpoint requires
`Authorization: Bearer <token>`.

## How it works

```mermaid
flowchart LR
    P[Producers<br/>Go client / REST API] -->|INSERT| J[(jobs)]
    J -. NOTIFY conveyor_jobs .-> W1 & W2 & W3
    subgraph Workers
      W1[worker 1] & W2[worker 2] & W3[worker N]
    end
    W1 & W2 & W3 -->|"claim: FOR UPDATE SKIP LOCKED<br/>heartbeat: extend lease<br/>complete / fail (fenced)"| J
    S[Server<br/>API, dashboard] --> J
    S --> R[reaper: expired leases]
    S --> C[scheduler: cron]
    R & C --> J
    J --- A[(job_attempts)]
    W1 & W2 & W3 & S -->|/metrics| PR[Prometheus] --> G[Grafana]
```

**Job lifecycle.**

```mermaid
stateDiagram-v2
    [*] --> pending: enqueue
    pending --> running: worker claims (attempts + 1)
    running --> succeeded: handler returns nil
    running --> pending: error, attempts left (run_at = now + backoff)
    running --> dead: error and no attempts left, or Permanent(err)
    running --> pending: lease expired (worker crashed) / released on shutdown
    pending --> cancelled: cancel
    dead --> pending: retry
    cancelled --> pending: retry
```

**Claiming a job** is a single statement. The partial index
`(queue, priority DESC, run_at, id) WHERE state = 'pending'` keeps it fast however many finished
jobs the table holds:

```sql
WITH next AS (
    SELECT id FROM jobs
    WHERE state = 'pending' AND queue = ANY($1) AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED          -- rows locked by another worker are skipped, not waited on
)
UPDATE jobs SET state = 'running', attempts = attempts + 1, locked_by = $3,
                lease_expires_at = now() + $4
FROM next WHERE jobs.id = next.id
RETURNING jobs.*;
```

**Delivery guarantee: at least once.** A job's outcome is recorded only by the worker holding the
current attempt (`WHERE id = $1 AND attempts = $2 AND locked_by = $3`). If a worker dies after
doing the work but before recording it, the job runs again on another worker, so handlers should
be idempotent (unique keys and the stored attempt history help). This is the same guarantee as
Sidekiq, Celery or SQS.

**Exactly-once cron firing.** Each server instance runs the scheduler. Due schedules are selected
`FOR UPDATE SKIP LOCKED` and every fired job gets the unique key `schedule:<name>:<fire time>`, so
two instances can never enqueue the same run twice (tested with 5 concurrent schedulers).

## Benchmarks

`conveyor bench` enqueues N no-op jobs and measures how fast in-process workers drain them. Each
job costs one claim (batched) plus one fenced completion and history insert. On a laptop (8 cores,
PostgreSQL 17 in Docker with default settings):

| | |
| --- | --- |
| enqueue (batches of 1000) | ~10,500 jobs/s |
| claim + complete, 4 workers × 25 concurrency | ~2,000 jobs/s |
| jobs run more than once | 0 of 20,000 |

PostgreSQL commits are the limit here; batching completions would raise it further, but even this
is roughly 170 million jobs a day, far beyond what most products need.

## Tests

```bash
make test-db   # throwaway PostgreSQL on port 55432
make test      # go test -race against the real database
```

The integration tests run against a real PostgreSQL, each in its own schema, in parallel and
under the race detector. They cover, among others: 12 workers claiming 600 jobs concurrently
with no overlap; 3 workers processing 500 jobs with zero double execution; retry → success;
dead-lettering; `Permanent` errors, panics and unknown job types; timeouts; delayed jobs;
`LISTEN/NOTIFY` waking a worker whose poll interval is one minute; reaping a crashed worker's jobs
and rejecting its late result (fencing); graceful drain and forced release on shutdown; unique
keys; paused queues; cron firing once across 5 concurrent schedulers; the REST API including
auth, validation and pagination; and the metrics endpoints. CI also boots the Docker Compose
stack and checks that a job goes all the way through.

## Project layout

```
conveyor.go, worker.go, backoff.go   public Go SDK: Client, Worker, options, errors
internal/store/                      every SQL query (claim, fence, reap, stats, schedules)
internal/migrate/                    embedded, versioned SQL migrations
internal/server/                     REST API, embedded dashboard (web/), metrics, background loops
internal/demo/                       demo job handlers and load generator
cmd/conveyor/                        CLI: server, worker, migrate, enqueue, load, bench
deploy/                              Prometheus config and Grafana dashboard
```

## Limitations

Conveyor is a portfolio project, not a hardened product. Job arguments live in PostgreSQL, so
very large payloads belong in object storage with a reference in the job. There is no
multi-tenant isolation, no per-queue rate limiting and no job dependencies (workflows) yet;
those would be natural next steps.

## License

MIT
