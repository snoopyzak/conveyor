package conveyor_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/snoopyzak/conveyor"
	"github.com/snoopyzak/conveyor/internal/store"
	"github.com/snoopyzak/conveyor/internal/testdb"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func instantBackoff(int) time.Duration { return 10 * time.Millisecond }

func startWorker(t *testing.T, pool *pgxpool.Pool, opts conveyor.WorkerOptions, register func(*conveyor.Worker)) (stop func()) {
	t.Helper()
	if opts.Logger == nil {
		opts.Logger = quiet
	}
	if opts.Backoff == nil {
		opts.Backoff = instantBackoff
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 50 * time.Millisecond
	}
	w := conveyor.NewWorker(pool, opts)
	register(w)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("worker: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before timeout")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func jobState(t *testing.T, pool *pgxpool.Pool, id int64) store.Job {
	t.Helper()
	j, err := store.New(pool).Get(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestWorkerProcessesEveryJobExactlyOnce(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	client := conveyor.NewClient(pool)
	ctx := context.Background()
	const total = 500

	var processed sync.Map
	var dupes atomic.Int32
	handler := func(ctx context.Context, job *conveyor.Job) (any, error) {
		if _, loaded := processed.LoadOrStore(job.ID, true); loaded {
			dupes.Add(1)
		}
		return nil, nil
	}
	for i := range 3 { // three competing workers
		startWorker(t, pool, conveyor.WorkerOptions{ID: string(rune('a' + i)), Concurrency: 8},
			func(w *conveyor.Worker) { w.Handle("count", handler) })
	}
	for i := range total {
		if _, err := client.Enqueue(ctx, "count", map[string]int{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 30*time.Second, func() bool {
		var n int
		_ = pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE state = 'succeeded'`).Scan(&n)
		return n == total
	})
	if d := dupes.Load(); d != 0 {
		t.Fatalf("%d jobs ran more than once", d)
	}
}

func TestWorkerRetriesUntilSuccess(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	var calls atomic.Int32
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("flaky", func(ctx context.Context, job *conveyor.Job) (any, error) {
			if calls.Add(1) < 3 {
				return nil, errors.New("temporary glitch")
			}
			return map[string]string{"status": "done"}, nil
		})
	})
	job, err := conveyor.NewClient(pool).Enqueue(context.Background(), "flaky", nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 10*time.Second, func() bool { return jobState(t, pool, job.ID).State == store.StateSucceeded })
	j := jobState(t, pool, job.ID)
	if j.Attempts != 3 || string(j.Result) != `{"status": "done"}` {
		t.Fatalf("attempts=%d result=%s", j.Attempts, j.Result)
	}
}

func TestWorkerDeadLettersAfterMaxAttempts(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("broken", func(ctx context.Context, job *conveyor.Job) (any, error) {
			return nil, errors.New("always fails")
		})
	})
	job, _ := conveyor.NewClient(pool).Enqueue(context.Background(), "broken", nil, conveyor.MaxAttempts(3))
	waitFor(t, 10*time.Second, func() bool { return jobState(t, pool, job.ID).State == store.StateDead })
	if j := jobState(t, pool, job.ID); j.Attempts != 3 || *j.LastError != "always fails" {
		t.Fatalf("got %+v", j)
	}
}

func TestPermanentErrorAndPanicsAndUnknownTypes(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("invalid", func(ctx context.Context, job *conveyor.Job) (any, error) {
			return nil, conveyor.Permanent(errors.New("payload is garbage"))
		})
		w.Handle("panics", func(ctx context.Context, job *conveyor.Job) (any, error) {
			var m map[string]int
			m["boom"] = 1 // nil map write
			return nil, nil
		})
	})
	client := conveyor.NewClient(pool)
	ctx := context.Background()
	inv, _ := client.Enqueue(ctx, "invalid", nil, conveyor.MaxAttempts(10))
	pan, _ := client.Enqueue(ctx, "panics", nil, conveyor.MaxAttempts(1))
	unk, _ := client.Enqueue(ctx, "nobody-handles-this", nil, conveyor.MaxAttempts(10))

	waitFor(t, 10*time.Second, func() bool {
		return jobState(t, pool, inv.ID).State == store.StateDead &&
			jobState(t, pool, pan.ID).State == store.StateDead &&
			jobState(t, pool, unk.ID).State == store.StateDead
	})
	if jobState(t, pool, inv.ID).Attempts != 1 {
		t.Error("permanent error was retried")
	}
	if e := *jobState(t, pool, pan.ID).LastError; len(e) < 6 || e[:6] != "panic:" {
		t.Errorf("panic not captured: %q", e)
	}
	if e := *jobState(t, pool, unk.ID).LastError; e != `no handler registered for job type "nobody-handles-this"` {
		t.Errorf("unknown type error: %q", e)
	}
}

func TestWorkerEnforcesTimeout(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("slow", func(ctx context.Context, job *conveyor.Job) (any, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		})
	})
	job, _ := conveyor.NewClient(pool).Enqueue(context.Background(), "slow", nil,
		conveyor.Timeout(time.Second), conveyor.MaxAttempts(1))
	waitFor(t, 10*time.Second, func() bool { return jobState(t, pool, job.ID).State == store.StateDead })
	if e := *jobState(t, pool, job.ID).LastError; e != "timed out after 1s: context deadline exceeded" {
		t.Fatalf("error = %q", e)
	}
}

func TestScheduledJobsWaitForRunAt(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	ran := make(chan time.Time, 1)
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("later", func(ctx context.Context, job *conveyor.Job) (any, error) {
			ran <- time.Now()
			return nil, nil
		})
	})
	start := time.Now()
	if _, err := conveyor.NewClient(pool).Enqueue(context.Background(), "later", nil, conveyor.Delay(700*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	select {
	case at := <-ran:
		if at.Sub(start) < 650*time.Millisecond {
			t.Fatalf("ran after %v, before its run_at", at.Sub(start))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("scheduled job never ran")
	}
}

func TestListenNotifyWakesIdleWorkerQuickly(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	ran := make(chan struct{}, 1)
	// A very long poll interval: only LISTEN/NOTIFY can make this fast.
	startWorker(t, pool, conveyor.WorkerOptions{PollInterval: time.Minute}, func(w *conveyor.Worker) {
		w.Handle("ping", func(ctx context.Context, job *conveyor.Job) (any, error) {
			ran <- struct{}{}
			return nil, nil
		})
	})
	time.Sleep(300 * time.Millisecond) // let the worker go idle
	start := time.Now()
	if _, err := conveyor.NewClient(pool).Enqueue(context.Background(), "ping", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ran:
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("took %v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("notification did not wake the worker")
	}
}

func TestGracefulShutdownWaitsForRunningJobs(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	started := make(chan struct{})
	stop := startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("work", func(ctx context.Context, job *conveyor.Job) (any, error) {
			close(started)
			time.Sleep(500 * time.Millisecond)
			return nil, nil
		})
	})
	job, _ := conveyor.NewClient(pool).Enqueue(context.Background(), "work", nil)
	<-started
	stop() // returns only after the running job finished
	if s := jobState(t, pool, job.ID).State; s != store.StateSucceeded {
		t.Fatalf("state after graceful stop = %s", s)
	}
}

func TestShutdownTimeoutReleasesJobs(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	started := make(chan struct{})
	stop := startWorker(t, pool, conveyor.WorkerOptions{ShutdownTimeout: 200 * time.Millisecond}, func(w *conveyor.Worker) {
		w.Handle("stuck", func(ctx context.Context, job *conveyor.Job) (any, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		})
	})
	job, _ := conveyor.NewClient(pool).Enqueue(context.Background(), "stuck", nil)
	<-started
	stop()
	j := jobState(t, pool, job.ID)
	if j.State != store.StatePending || j.Attempts != 0 {
		t.Fatalf("job not released: state=%s attempts=%d", j.State, j.Attempts)
	}
}

func TestRetryAfterOverridesBackoff(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	var calls atomic.Int32
	startWorker(t, pool, conveyor.WorkerOptions{}, func(w *conveyor.Worker) {
		w.Handle("ratelimited", func(ctx context.Context, job *conveyor.Job) (any, error) {
			calls.Add(1)
			return nil, conveyor.RetryAfter(errors.New("429"), time.Hour)
		})
	})
	job, _ := conveyor.NewClient(pool).Enqueue(context.Background(), "ratelimited", nil)
	waitFor(t, 5*time.Second, func() bool { return calls.Load() == 1 && jobState(t, pool, job.ID).State == store.StatePending })
	if until := time.Until(jobState(t, pool, job.ID).RunAt); until < 59*time.Minute {
		t.Fatalf("retry scheduled in %v, want ~1h", until)
	}
}

func TestWorkerMetrics(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	reg := prometheus.NewRegistry()
	startWorker(t, pool, conveyor.WorkerOptions{Metrics: reg}, func(w *conveyor.Worker) {
		w.Handle("ok", func(ctx context.Context, job *conveyor.Job) (any, error) { return nil, nil })
	})
	client := conveyor.NewClient(pool)
	for range 5 {
		_, _ = client.Enqueue(context.Background(), "ok", nil)
	}
	waitFor(t, 5*time.Second, func() bool {
		n, _ := testutil.GatherAndCount(reg, "conveyor_worker_jobs_total")
		if n == 0 {
			return false
		}
		mfs, _ := reg.Gather()
		for _, mf := range mfs {
			if mf.GetName() == "conveyor_worker_jobs_total" {
				return mf.GetMetric()[0].GetCounter().GetValue() == 5
			}
		}
		return false
	})
}

func TestUniqueKeyThroughClient(t *testing.T) {
	t.Parallel()
	pool := testdb.New(t)
	client := conveyor.NewClient(pool)
	ctx := context.Background()
	a, _ := client.Enqueue(ctx, "sync", nil, conveyor.UniqueKey("user:7"))
	b, _ := client.Enqueue(ctx, "sync", nil, conveyor.UniqueKey("user:7"))
	if a.ID != b.ID {
		t.Fatalf("duplicate job created: %d vs %d", a.ID, b.ID)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	b := conveyor.ExponentialBackoff(time.Second, 10*time.Second)
	for attempt, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 10: 10 * time.Second} {
		for range 50 {
			got := b(attempt)
			if got < want*8/10 || got > want*12/10 {
				t.Fatalf("attempt %d: %v not within 20%% of %v", attempt, got, want)
			}
		}
	}
}
