// Package store holds every SQL query Conveyor runs against PostgreSQL.
package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Job states.
const (
	StatePending   = "pending"
	StateRunning   = "running"
	StateSucceeded = "succeeded"
	StateDead      = "dead"
	StateCancelled = "cancelled"
)

// Errors returned by the store.
var (
	ErrNotFound = errors.New("not found")
	// ErrLostLease means the job is no longer owned by this worker (its lease
	// expired and it was handed to someone else), so the result is discarded.
	ErrLostLease = errors.New("lease lost: job is no longer owned by this worker")
	ErrConflict  = errors.New("job is not in a state that allows this operation")
	// ErrInvalid wraps validation errors (bad input from the caller).
	ErrInvalid = errors.New("invalid request")
)

func invalid(msg string) error { return fmt.Errorf("%w: %s", ErrInvalid, msg) }

type Job struct {
	ID             int64           `json:"id" db:"id"`
	Queue          string          `json:"queue" db:"queue"`
	Type           string          `json:"type" db:"type"`
	Payload        json.RawMessage `json:"payload" db:"payload"`
	Priority       int16           `json:"priority" db:"priority"`
	State          string          `json:"state" db:"state"`
	Attempts       int32           `json:"attempts" db:"attempts"`
	MaxAttempts    int32           `json:"max_attempts" db:"max_attempts"`
	RunAt          time.Time       `json:"run_at" db:"run_at"`
	TimeoutSeconds int32           `json:"timeout_seconds" db:"timeout_seconds"`
	UniqueKey      *string         `json:"unique_key,omitempty" db:"unique_key"`
	LastError      *string         `json:"last_error,omitempty" db:"last_error"`
	Result         json.RawMessage `json:"result,omitempty" db:"result"`
	LockedBy       *string         `json:"locked_by,omitempty" db:"locked_by"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty" db:"lease_expires_at"`
	CreatedAt      time.Time       `json:"created_at" db:"created_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty" db:"started_at"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty" db:"finished_at"`
	UpdatedAt      time.Time       `json:"updated_at" db:"updated_at"`
}

const jobColumns = `id, queue, type, payload, priority, state, attempts, max_attempts, run_at,
	timeout_seconds, unique_key, last_error, result, locked_by, lease_expires_at,
	created_at, started_at, finished_at, updated_at`

// prefixed returns jobColumns qualified with a table alias.
func prefixed(alias string) string {
	cols := strings.Split(jobColumns, ",")
	for i, c := range cols {
		cols[i] = alias + "." + strings.TrimSpace(c)
	}
	return strings.Join(cols, ", ")
}

type Attempt struct {
	Attempt    int32      `json:"attempt" db:"attempt"`
	WorkerID   string     `json:"worker_id" db:"worker_id"`
	Outcome    string     `json:"outcome" db:"outcome"`
	Error      *string    `json:"error,omitempty" db:"error"`
	StartedAt  *time.Time `json:"started_at,omitempty" db:"started_at"`
	FinishedAt time.Time  `json:"finished_at" db:"finished_at"`
}

// Store wraps a pgx pool. All methods are safe for concurrent use.
type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func collectJobs(rows pgx.Rows) ([]Job, error) {
	return pgx.CollectRows(rows, pgx.RowToStructByName[Job])
}

func collectOne(rows pgx.Rows) (Job, error) {
	j, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Job])
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

// ---------------------------------------------------------------- enqueue

type EnqueueParams struct {
	Queue          string          `json:"queue"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	Priority       int16           `json:"priority"`
	MaxAttempts    int32           `json:"max_attempts"`
	RunAt          *time.Time      `json:"run_at,omitempty"`
	TimeoutSeconds int32           `json:"timeout_seconds"`
	UniqueKey      string          `json:"unique_key,omitempty"`
}

func (p *EnqueueParams) normalize() error {
	if p.Type == "" {
		return invalid("type is required")
	}
	if p.Queue == "" {
		p.Queue = "default"
	}
	if len(p.Payload) == 0 {
		p.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(p.Payload) {
		return invalid("payload must be valid JSON")
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 5
	}
	if p.TimeoutSeconds <= 0 {
		p.TimeoutSeconds = 300
	}
	return nil
}

const enqueueSQL = `
INSERT INTO jobs (queue, type, payload, priority, max_attempts, run_at, timeout_seconds, unique_key)
VALUES ($1, $2, $3, $4, $5, COALESCE($6, now()), $7, NULLIF($8, ''))
ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND state IN ('pending', 'running') DO NOTHING
RETURNING ` + jobColumns

// Enqueue inserts a job. If UniqueKey is set and a live job with that key
// exists, nothing is inserted and the existing job is returned with created=false.
func (s *Store) Enqueue(ctx context.Context, p EnqueueParams) (job Job, created bool, err error) {
	if err := p.normalize(); err != nil {
		return Job{}, false, err
	}
	rows, err := s.pool.Query(ctx, enqueueSQL, p.Queue, p.Type, p.Payload, p.Priority, p.MaxAttempts,
		p.RunAt, p.TimeoutSeconds, p.UniqueKey)
	if err != nil {
		return Job{}, false, err
	}
	job, err = collectOne(rows)
	if err == nil {
		return job, true, nil
	}
	if !errors.Is(err, ErrNotFound) || p.UniqueKey == "" {
		return Job{}, false, err
	}
	rows, err = s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE unique_key = $1 AND state IN ('pending', 'running')`, p.UniqueKey)
	if err != nil {
		return Job{}, false, err
	}
	job, err = collectOne(rows)
	return job, false, err
}

// EnqueueBatch inserts many jobs in one round trip.
func (s *Store) EnqueueBatch(ctx context.Context, params []EnqueueParams) ([]Job, error) {
	batch := &pgx.Batch{}
	for i := range params {
		p := &params[i]
		if err := p.normalize(); err != nil {
			return nil, fmt.Errorf("job %d: %w", i, err)
		}
		batch.Queue(enqueueSQL, p.Queue, p.Type, p.Payload, p.Priority, p.MaxAttempts, p.RunAt,
			p.TimeoutSeconds, p.UniqueKey)
	}
	var out []Job
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		res := tx.SendBatch(ctx, batch)
		defer res.Close()
		for range params {
			rows, err := res.Query()
			if err != nil {
				return err
			}
			jobs, err := collectJobs(rows)
			if err != nil {
				return err
			}
			out = append(out, jobs...) // duplicates (unique_key) are skipped
		}
		return res.Close()
	})
	return out, err
}

// ------------------------------------------------------------ worker side

// Fetch atomically claims up to limit ready jobs from the given queues.
// FOR UPDATE SKIP LOCKED lets many workers poll concurrently without ever
// claiming the same row and without waiting on each other's locks.
func (s *Store) Fetch(ctx context.Context, queues []string, limit int, workerID string, lease time.Duration) ([]Job, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
WITH next AS (
    SELECT j.id FROM jobs j
    WHERE j.state = 'pending'
      AND j.queue = ANY($1)
      AND j.run_at <= now()
      AND NOT EXISTS (SELECT 1 FROM queues q WHERE q.name = j.queue AND q.paused)
    ORDER BY j.priority DESC, j.run_at, j.id
    LIMIT $2
    FOR UPDATE OF j SKIP LOCKED
)
UPDATE jobs j SET
    state = 'running',
    attempts = j.attempts + 1,
    locked_by = $3,
    started_at = now(),
    lease_expires_at = now() + make_interval(secs => $4),
    updated_at = now()
FROM next WHERE j.id = next.id
RETURNING `+prefixed("j"), queues, limit, workerID, lease.Seconds())
	if err != nil {
		return nil, err
	}
	return collectJobs(rows)
}

// ExtendLeases pushes back the lease of jobs this worker is still running.
func (s *Store) ExtendLeases(ctx context.Context, ids []int64, workerID string, lease time.Duration) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
		WHERE id = ANY($1) AND state = 'running' AND locked_by = $2`, ids, workerID, lease.Seconds())
	return tag.RowsAffected(), err
}

// Complete marks a job as succeeded. The (id, attempt, worker) triple is a
// fencing token: a worker whose lease expired cannot overwrite the outcome
// of the attempt that replaced it.
func (s *Store) Complete(ctx context.Context, id int64, attempt int32, workerID string, result json.RawMessage) error {
	var outcome string
	err := s.pool.QueryRow(ctx, `
WITH done AS (
    UPDATE jobs SET state = 'succeeded', result = $4, finished_at = now(), lease_expires_at = NULL,
           locked_by = NULL, updated_at = now()
    WHERE id = $1 AND attempts = $2 AND locked_by = $3 AND state = 'running'
    RETURNING id, attempts, started_at
)
INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, started_at)
SELECT id, attempts, $3, 'succeeded', started_at FROM done
RETURNING outcome`, id, attempt, workerID, nullableJSON(result)).Scan(&outcome)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLostLease
	}
	return err
}

// Fail records a failed attempt. The job is retried at now()+retryIn, unless
// it is out of attempts or permanent is set, in which case it becomes dead.
// It returns the job's new state.
func (s *Store) Fail(ctx context.Context, id int64, attempt int32, workerID, errMsg string, retryIn time.Duration, permanent bool) (string, error) {
	var state string
	err := s.pool.QueryRow(ctx, `
WITH failed AS (
    UPDATE jobs SET
        state = CASE WHEN $6 OR attempts >= max_attempts THEN 'dead' ELSE 'pending' END,
        run_at = CASE WHEN $6 OR attempts >= max_attempts THEN run_at ELSE now() + make_interval(secs => $5) END,
        finished_at = CASE WHEN $6 OR attempts >= max_attempts THEN now() ELSE NULL END,
        last_error = $4, lease_expires_at = NULL, locked_by = NULL, updated_at = now()
    WHERE id = $1 AND attempts = $2 AND locked_by = $3 AND state = 'running'
    RETURNING id, attempts, started_at, state
)
INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, error, started_at)
SELECT id, attempts, $3, CASE WHEN state = 'dead' THEN 'dead' ELSE 'retry' END, $4, started_at FROM failed
RETURNING CASE WHEN outcome = 'dead' THEN 'dead' ELSE 'pending' END`,
		id, attempt, workerID, truncate(errMsg, 4000), retryIn.Seconds(), permanent).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrLostLease
	}
	return state, err
}

// Release hands running jobs back to the queue without counting the attempt
// (used when a worker shuts down before its handlers finished).
func (s *Store) Release(ctx context.Context, ids []int64, workerID string) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	tag, err := s.pool.Exec(ctx, `
WITH released AS (
    UPDATE jobs SET state = 'pending', attempts = attempts - 1, run_at = now(), locked_by = NULL,
           lease_expires_at = NULL, updated_at = now()
    WHERE id = ANY($1) AND locked_by = $2 AND state = 'running'
    RETURNING id, attempts, started_at
)
INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, error, started_at)
SELECT id, attempts + 1, $2, 'released', 'worker shut down', started_at FROM released`, ids, workerID)
	return tag.RowsAffected(), err
}

// ReapExpiredLeases recovers jobs whose worker stopped heartbeating (crashed,
// lost its network, was OOM-killed...). They are retried or marked dead.
func (s *Store) ReapExpiredLeases(ctx context.Context) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
WITH expired AS (
    SELECT id FROM jobs WHERE state = 'running' AND lease_expires_at < now()
    FOR UPDATE SKIP LOCKED
), reaped AS (
    UPDATE jobs j SET
        state = CASE WHEN j.attempts >= j.max_attempts THEN 'dead' ELSE 'pending' END,
        finished_at = CASE WHEN j.attempts >= j.max_attempts THEN now() ELSE NULL END,
        run_at = now(),
        last_error = 'lease expired: worker ' || COALESCE(j.locked_by, '?') || ' stopped responding',
        locked_by = NULL, lease_expires_at = NULL, updated_at = now()
    FROM expired WHERE j.id = expired.id
    RETURNING j.id, j.attempts, j.started_at, j.state, j.last_error
)
INSERT INTO job_attempts (job_id, attempt, worker_id, outcome, error, started_at)
SELECT id, attempts, 'reaper', CASE WHEN state = 'dead' THEN 'dead' ELSE 'retry' END, last_error, started_at
FROM reaped`)
	return tag.RowsAffected(), err
}

// ------------------------------------------------------------ management

func (s *Store) Get(ctx context.Context, id int64) (Job, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = $1`, id)
	if err != nil {
		return Job{}, err
	}
	return collectOne(rows)
}

func (s *Store) Attempts(ctx context.Context, id int64) ([]Attempt, error) {
	rows, err := s.pool.Query(ctx, `SELECT attempt, worker_id, outcome, error, started_at, finished_at
		FROM job_attempts WHERE job_id = $1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[Attempt])
}

type ListFilter struct {
	State    string
	Queue    string
	Type     string
	BeforeID int64 // keyset pagination: only jobs with id < BeforeID
	Limit    int
}

func (s *Store) List(ctx context.Context, f ListFilter) ([]Job, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 50
	}
	var (
		where []string
		args  []any
	)
	add := func(cond string, v any) {
		args = append(args, v)
		where = append(where, fmt.Sprintf(cond, len(args)))
	}
	if f.State != "" {
		add("state = $%d", f.State)
	}
	if f.Queue != "" {
		add("queue = $%d", f.Queue)
	}
	if f.Type != "" {
		add("type = $%d", f.Type)
	}
	if f.BeforeID > 0 {
		add("id < $%d", f.BeforeID)
	}
	q := `SELECT ` + jobColumns + ` FROM jobs`
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	args = append(args, f.Limit)
	q += fmt.Sprintf(" ORDER BY id DESC LIMIT $%d", len(args))
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return collectJobs(rows)
}

// Retry puts a dead or cancelled job back in the queue with a fresh set of attempts.
func (s *Store) Retry(ctx context.Context, id int64) (Job, error) {
	rows, err := s.pool.Query(ctx, `UPDATE jobs SET state = 'pending', attempts = 0, run_at = now(),
		finished_at = NULL, updated_at = now()
		WHERE id = $1 AND state IN ('dead', 'cancelled') RETURNING `+jobColumns, id)
	if err != nil {
		return Job{}, err
	}
	return s.orConflict(ctx, id, rows)
}

// Cancel stops a job that has not started yet.
func (s *Store) Cancel(ctx context.Context, id int64) (Job, error) {
	rows, err := s.pool.Query(ctx, `UPDATE jobs SET state = 'cancelled', finished_at = now(), updated_at = now()
		WHERE id = $1 AND state = 'pending' RETURNING `+jobColumns, id)
	if err != nil {
		return Job{}, err
	}
	return s.orConflict(ctx, id, rows)
}

func (s *Store) orConflict(ctx context.Context, id int64, rows pgx.Rows) (Job, error) {
	job, err := collectOne(rows)
	if errors.Is(err, ErrNotFound) {
		if _, getErr := s.Get(ctx, id); getErr == nil {
			return Job{}, ErrConflict
		}
	}
	return job, err
}

// RetryAllDead requeues every dead job of a queue (or all queues if empty).
func (s *Store) RetryAllDead(ctx context.Context, queue string) (int64, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE jobs SET state = 'pending', attempts = 0, run_at = now(),
		finished_at = NULL, updated_at = now()
		WHERE state = 'dead' AND ($1 = '' OR queue = $1)`, queue)
	return tag.RowsAffected(), err
}

// DeleteFinished removes succeeded and cancelled jobs that finished before the cutoff.
func (s *Store) DeleteFinished(ctx context.Context, before time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM jobs WHERE state IN ('succeeded', 'cancelled') AND finished_at < $1`, before)
	return tag.RowsAffected(), err
}

// ------------------------------------------------------------------ queues

type QueueStats struct {
	Name          string  `json:"name"`
	Paused        bool    `json:"paused"`
	Pending       int64   `json:"pending"`
	Scheduled     int64   `json:"scheduled"` // pending but run_at in the future
	Running       int64   `json:"running"`
	Succeeded     int64   `json:"succeeded"`
	Dead          int64   `json:"dead"`
	Cancelled     int64   `json:"cancelled"`
	LatencySecond float64 `json:"latency_seconds"` // age of the oldest ready job
}

func (s *Store) QueueStats(ctx context.Context) ([]QueueStats, error) {
	rows, err := s.pool.Query(ctx, `
WITH names AS (SELECT DISTINCT queue AS name FROM jobs UNION SELECT name FROM queues)
SELECT n.name,
       COALESCE(q.paused, false),
       COUNT(j.id) FILTER (WHERE j.state = 'pending' AND j.run_at <= now()),
       COUNT(j.id) FILTER (WHERE j.state = 'pending' AND j.run_at > now()),
       COUNT(j.id) FILTER (WHERE j.state = 'running'),
       COUNT(j.id) FILTER (WHERE j.state = 'succeeded'),
       COUNT(j.id) FILTER (WHERE j.state = 'dead'),
       COUNT(j.id) FILTER (WHERE j.state = 'cancelled'),
       COALESCE(EXTRACT(EPOCH FROM now() - MIN(j.run_at) FILTER (WHERE j.state = 'pending' AND j.run_at <= now())), 0)::float8
FROM names n
LEFT JOIN queues q ON q.name = n.name
LEFT JOIN jobs j ON j.queue = n.name
GROUP BY n.name, q.paused
ORDER BY n.name`)
	if err != nil {
		return nil, err
	}
	var out []QueueStats
	for rows.Next() {
		var q QueueStats
		if err := rows.Scan(&q.Name, &q.Paused, &q.Pending, &q.Scheduled, &q.Running, &q.Succeeded,
			&q.Dead, &q.Cancelled, &q.LatencySecond); err != nil {
			return nil, err
		}
		out = append(out, q)
	}
	return out, rows.Err()
}

func (s *Store) SetQueuePaused(ctx context.Context, name string, paused bool) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO queues (name, paused) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET paused = EXCLUDED.paused, updated_at = now()`, name, paused)
	if err == nil && !paused {
		_, err = s.pool.Exec(ctx, `SELECT pg_notify('conveyor_jobs', $1)`, name)
	}
	return err
}

type ThroughputPoint struct {
	Minute    time.Time `json:"minute"`
	Succeeded int64     `json:"succeeded"`
	Failed    int64     `json:"failed"`
}

// Throughput returns finished attempts per minute over the last `minutes` minutes.
func (s *Store) Throughput(ctx context.Context, minutes int) ([]ThroughputPoint, error) {
	rows, err := s.pool.Query(ctx, `
SELECT m.minute,
       COUNT(a.id) FILTER (WHERE a.outcome = 'succeeded'),
       COUNT(a.id) FILTER (WHERE a.outcome IN ('retry', 'dead'))
FROM generate_series(date_trunc('minute', now()) - make_interval(mins => $1 - 1), date_trunc('minute', now()), '1 minute') AS m(minute)
LEFT JOIN job_attempts a ON a.finished_at >= m.minute AND a.finished_at < m.minute + interval '1 minute'
GROUP BY m.minute ORDER BY m.minute`, minutes)
	if err != nil {
		return nil, err
	}
	var out []ThroughputPoint
	for rows.Next() {
		var p ThroughputPoint
		if err := rows.Scan(&p.Minute, &p.Succeeded, &p.Failed); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// ----------------------------------------------------------------- workers

type Worker struct {
	ID          string    `json:"id" db:"id"`
	Hostname    string    `json:"hostname" db:"hostname"`
	Queues      []string  `json:"queues" db:"queues"`
	Concurrency int32     `json:"concurrency" db:"concurrency"`
	InFlight    int32     `json:"in_flight" db:"in_flight"`
	Processed   int64     `json:"processed" db:"processed"`
	StartedAt   time.Time `json:"started_at" db:"started_at"`
	LastSeenAt  time.Time `json:"last_seen_at" db:"last_seen_at"`
}

func (s *Store) HeartbeatWorker(ctx context.Context, w Worker) error {
	_, err := s.pool.Exec(ctx, `
INSERT INTO workers (id, hostname, queues, concurrency, in_flight, processed)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO UPDATE SET in_flight = EXCLUDED.in_flight, processed = EXCLUDED.processed, last_seen_at = now()`,
		w.ID, w.Hostname, w.Queues, w.Concurrency, w.InFlight, w.Processed)
	return err
}

func (s *Store) RemoveWorker(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id)
	return err
}

// ActiveWorkers returns workers seen recently and forgets the ones gone silent.
func (s *Store) ActiveWorkers(ctx context.Context, within time.Duration) ([]Worker, error) {
	if _, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE last_seen_at < now() - make_interval(secs => $1)`,
		(10 * within).Seconds()); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, hostname, queues, concurrency, in_flight, processed, started_at, last_seen_at
		FROM workers WHERE last_seen_at >= now() - make_interval(secs => $1) ORDER BY started_at`, within.Seconds())
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[Worker])
}

func nullableJSON(b json.RawMessage) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
