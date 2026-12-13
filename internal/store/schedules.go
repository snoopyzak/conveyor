package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/robfig/cron/v3"
)

type Schedule struct {
	Name           string          `json:"name" db:"name"`
	Cron           string          `json:"cron" db:"cron"`
	Queue          string          `json:"queue" db:"queue"`
	Type           string          `json:"type" db:"type"`
	Payload        json.RawMessage `json:"payload" db:"payload"`
	Priority       int16           `json:"priority" db:"priority"`
	MaxAttempts    int32           `json:"max_attempts" db:"max_attempts"`
	TimeoutSeconds int32           `json:"timeout_seconds" db:"timeout_seconds"`
	Enabled        bool            `json:"enabled" db:"enabled"`
	LastRunAt      *time.Time      `json:"last_run_at,omitempty" db:"last_run_at"`
	NextRunAt      time.Time       `json:"next_run_at" db:"next_run_at"`
	CreatedAt      time.Time       `json:"created_at" db:"created_at"`
}

const scheduleColumns = `name, cron, queue, type, payload, priority, max_attempts, timeout_seconds,
	enabled, last_run_at, next_run_at, created_at`

// CronParser accepts standard 5-field expressions, an optional leading
// seconds field, and descriptors such as @hourly or @every 30s.
var CronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month |
	cron.Dow | cron.Descriptor)

// NextRun computes the next fire time of a cron expression after t.
func NextRun(expr string, t time.Time) (time.Time, error) {
	sched, err := CronParser.Parse(expr)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: cron expression %q: %v", ErrInvalid, expr, err)
	}
	next := sched.Next(t)
	if next.IsZero() {
		return time.Time{}, invalid(fmt.Sprintf("cron expression %q never fires", expr))
	}
	return next, nil
}

func (s *Store) UpsertSchedule(ctx context.Context, sc Schedule) (Schedule, error) {
	if sc.Name == "" || sc.Type == "" {
		return Schedule{}, invalid("name and type are required")
	}
	next, err := NextRun(sc.Cron, time.Now())
	if err != nil {
		return Schedule{}, err
	}
	if sc.Queue == "" {
		sc.Queue = "default"
	}
	if len(sc.Payload) == 0 {
		sc.Payload = json.RawMessage(`{}`)
	}
	if !json.Valid(sc.Payload) {
		return Schedule{}, invalid("payload must be valid JSON")
	}
	if sc.MaxAttempts <= 0 {
		sc.MaxAttempts = 5
	}
	if sc.TimeoutSeconds <= 0 {
		sc.TimeoutSeconds = 300
	}
	rows, err := s.pool.Query(ctx, `
INSERT INTO schedules (name, cron, queue, type, payload, priority, max_attempts, timeout_seconds, enabled, next_run_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (name) DO UPDATE SET cron = EXCLUDED.cron, queue = EXCLUDED.queue, type = EXCLUDED.type,
    payload = EXCLUDED.payload, priority = EXCLUDED.priority, max_attempts = EXCLUDED.max_attempts,
    timeout_seconds = EXCLUDED.timeout_seconds, enabled = EXCLUDED.enabled, next_run_at = EXCLUDED.next_run_at
RETURNING `+scheduleColumns,
		sc.Name, sc.Cron, sc.Queue, sc.Type, sc.Payload, sc.Priority, sc.MaxAttempts, sc.TimeoutSeconds, sc.Enabled, next)
	if err != nil {
		return Schedule{}, err
	}
	return pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Schedule])
}

func (s *Store) ListSchedules(ctx context.Context) ([]Schedule, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+scheduleColumns+` FROM schedules ORDER BY name`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByName[Schedule])
}

func (s *Store) DeleteSchedule(ctx context.Context, name string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM schedules WHERE name = $1`, name)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

// FireDueSchedules enqueues one job for every enabled schedule whose time has
// come, and moves next_run_at forward, all in one transaction. Rows are locked
// with SKIP LOCKED and each job gets a unique key derived from the schedule
// name and fire time, so concurrent schedulers never enqueue a run twice.
func (s *Store) FireDueSchedules(ctx context.Context, now time.Time) (int, error) {
	fired := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT `+scheduleColumns+` FROM schedules
			WHERE enabled AND next_run_at <= $1 FOR UPDATE SKIP LOCKED`, now)
		if err != nil {
			return err
		}
		due, err := pgx.CollectRows(rows, pgx.RowToStructByName[Schedule])
		if err != nil {
			return err
		}
		for _, sc := range due {
			next, err := NextRun(sc.Cron, now)
			if err != nil {
				return err
			}
			key := "schedule:" + sc.Name + ":" + strconv.FormatInt(sc.NextRunAt.Unix(), 10)
			if _, err := tx.Exec(ctx, `
INSERT INTO jobs (queue, type, payload, priority, max_attempts, timeout_seconds, unique_key)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL AND state IN ('pending', 'running') DO NOTHING`,
				sc.Queue, sc.Type, sc.Payload, sc.Priority, sc.MaxAttempts, sc.TimeoutSeconds, key); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE schedules SET last_run_at = $2, next_run_at = $3 WHERE name = $1`,
				sc.Name, now, next); err != nil {
				return err
			}
			fired++
		}
		return nil
	})
	return fired, err
}
