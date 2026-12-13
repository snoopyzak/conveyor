// Package conveyor is a PostgreSQL-backed background job queue.
//
// Producers enqueue jobs with a Client; Workers claim them with
// SELECT ... FOR UPDATE SKIP LOCKED, run the registered Handler, and record
// the outcome. Failed jobs are retried with exponential backoff and end up
// in a dead-letter state once they run out of attempts.
//
//	client := conveyor.NewClient(pool)
//	client.Enqueue(ctx, "email.send", map[string]string{"to": "ada@example.com"},
//		conveyor.Queue("emails"), conveyor.MaxAttempts(10))
//
//	w := conveyor.NewWorker(pool, conveyor.WorkerOptions{Queues: []string{"emails"}})
//	w.Handle("email.send", func(ctx context.Context, job *conveyor.Job) (any, error) {
//		var p struct{ To string }
//		if err := job.Decode(&p); err != nil {
//			return nil, conveyor.Permanent(err) // bad payload: retrying won't help
//		}
//		return nil, sendEmail(ctx, p.To)
//	})
//	w.Run(ctx)
package conveyor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/snoopyzak/conveyor/internal/migrate"
	"github.com/snoopyzak/conveyor/internal/store"
)

// Job is a unit of work as stored in the database.
type Job struct {
	store.Job
}

// Decode unmarshals the job payload into v.
func (j *Job) Decode(v any) error {
	if err := json.Unmarshal(j.Payload, v); err != nil {
		return fmt.Errorf("decode payload of job %d: %w", j.ID, err)
	}
	return nil
}

// Migrate creates or upgrades the Conveyor tables.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := migrate.Up(ctx, pool)
	return err
}

// Client enqueues jobs.
type Client struct {
	store *store.Store
}

func NewClient(pool *pgxpool.Pool) *Client { return &Client{store: store.New(pool)} }

// EnqueueOption customizes a job at enqueue time.
type EnqueueOption func(*store.EnqueueParams)

// Queue sets the queue (default "default").
func Queue(name string) EnqueueOption { return func(p *store.EnqueueParams) { p.Queue = name } }

// Priority: higher runs first within a queue (default 0).
func Priority(n int16) EnqueueOption { return func(p *store.EnqueueParams) { p.Priority = n } }

// MaxAttempts sets how many times the job may run before it is dead (default 5).
func MaxAttempts(n int32) EnqueueOption { return func(p *store.EnqueueParams) { p.MaxAttempts = n } }

// Timeout bounds a single attempt (default 5 minutes).
func Timeout(d time.Duration) EnqueueOption {
	return func(p *store.EnqueueParams) { p.TimeoutSeconds = int32(max(1, d.Round(time.Second)/time.Second)) }
}

// RunAt schedules the job for later.
func RunAt(t time.Time) EnqueueOption { return func(p *store.EnqueueParams) { p.RunAt = &t } }

// Delay schedules the job d from now.
func Delay(d time.Duration) EnqueueOption { return RunAt(time.Now().Add(d)) }

// UniqueKey deduplicates: while a pending or running job has this key,
// enqueueing another one returns the existing job instead.
func UniqueKey(key string) EnqueueOption { return func(p *store.EnqueueParams) { p.UniqueKey = key } }

// Enqueue adds a job. payload is marshalled to JSON (a json.RawMessage or
// []byte is used as is).
func (c *Client) Enqueue(ctx context.Context, jobType string, payload any, opts ...EnqueueOption) (*Job, error) {
	raw, err := marshal(payload)
	if err != nil {
		return nil, err
	}
	p := store.EnqueueParams{Type: jobType, Payload: raw}
	for _, o := range opts {
		o(&p)
	}
	j, _, err := c.store.Enqueue(ctx, p)
	if err != nil {
		return nil, err
	}
	return &Job{j}, nil
}

func marshal(payload any) (json.RawMessage, error) {
	switch v := payload.(type) {
	case nil:
		return json.RawMessage(`{}`), nil
	case json.RawMessage:
		return v, nil
	case []byte:
		return json.RawMessage(v), nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, fmt.Errorf("marshal payload: %w", err)
		}
		return b, nil
	}
}

// ---------------------------------------------------------------- errors

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent wraps an error to mark the job dead right away, without retries.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent reports whether err was wrapped with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

type retryAfterError struct {
	err   error
	delay time.Duration
}

func (e retryAfterError) Error() string { return e.err.Error() }
func (e retryAfterError) Unwrap() error { return e.err }

// RetryAfter fails the attempt and asks for the next one after d instead of
// the default backoff (useful for rate limits that say when to come back).
func RetryAfter(err error, d time.Duration) error {
	if err == nil {
		err = errors.New("retry requested")
	}
	return retryAfterError{err, d}
}
