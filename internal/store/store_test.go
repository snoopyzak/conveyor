package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/snoopyzak/conveyor/internal/store"
	"github.com/snoopyzak/conveyor/internal/testdb"
)

func newStore(t *testing.T) *store.Store {
	t.Helper()
	return store.New(testdb.New(t))
}

func enqueue(t *testing.T, s *store.Store, p store.EnqueueParams) store.Job {
	t.Helper()
	j, _, err := s.Enqueue(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestEnqueueDefaults(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	j := enqueue(t, s, store.EnqueueParams{Type: "email.send"})
	if j.Queue != "default" || j.State != store.StatePending || j.MaxAttempts != 5 || j.TimeoutSeconds != 300 {
		t.Fatalf("unexpected defaults: %+v", j)
	}
	if string(j.Payload) != "{}" {
		t.Fatalf("payload = %s", j.Payload)
	}
	if _, _, err := s.Enqueue(context.Background(), store.EnqueueParams{}); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("missing type: got %v", err)
	}
	if _, _, err := s.Enqueue(context.Background(), store.EnqueueParams{Type: "x", Payload: json.RawMessage("{bad")}); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("bad payload: got %v", err)
	}
}

func TestFetchOrdersByPriorityThenRunAt(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	past := time.Now().Add(-time.Minute)
	future := time.Now().Add(time.Hour)
	low := enqueue(t, s, store.EnqueueParams{Type: "a", Priority: 0, RunAt: &past})
	high := enqueue(t, s, store.EnqueueParams{Type: "a", Priority: 10})
	enqueue(t, s, store.EnqueueParams{Type: "a", Priority: 99, RunAt: &future}) // not ready yet
	enqueue(t, s, store.EnqueueParams{Type: "a", Queue: "other"})               // other queue

	jobs, err := s.Fetch(ctx, []string{"default"}, 10, "w1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 || jobs[0].ID != high.ID || jobs[1].ID != low.ID {
		t.Fatalf("got %+v", jobs)
	}
	for _, j := range jobs {
		if j.State != store.StateRunning || j.Attempts != 1 || *j.LockedBy != "w1" || j.LeaseExpiresAt == nil {
			t.Fatalf("claimed job not marked running: %+v", j)
		}
	}
}

// Many concurrent workers must never claim the same job.
func TestFetchConcurrentWorkersGetDisjointJobs(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	const total = 600
	batch := make([]store.EnqueueParams, total)
	for i := range batch {
		batch[i] = store.EnqueueParams{Type: "x"}
	}
	if _, err := s.EnqueueBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	var (
		mu   sync.Mutex
		seen = map[int64]string{}
		wg   sync.WaitGroup
	)
	for w := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := string(rune('a' + w))
			for {
				jobs, err := s.Fetch(ctx, []string{"default"}, 7, id, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if len(jobs) == 0 {
					return
				}
				mu.Lock()
				for _, j := range jobs {
					if prev, dup := seen[j.ID]; dup {
						t.Errorf("job %d claimed by %s and %s", j.ID, prev, id)
					}
					seen[j.ID] = id
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != total {
		t.Fatalf("claimed %d of %d jobs", len(seen), total)
	}
}

func TestCompleteAndFencing(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x"})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w1", time.Minute)
	j := jobs[0]

	if err := s.Complete(ctx, j.ID, j.Attempts, "someone-else", nil); !errors.Is(err, store.ErrLostLease) {
		t.Fatalf("wrong worker: got %v", err)
	}
	if err := s.Complete(ctx, j.ID, j.Attempts+1, "w1", nil); !errors.Is(err, store.ErrLostLease) {
		t.Fatalf("stale attempt: got %v", err)
	}
	if err := s.Complete(ctx, j.ID, j.Attempts, "w1", json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatal(err)
	}
	got, _ := s.Get(ctx, j.ID)
	if got.State != store.StateSucceeded || string(got.Result) != `{"ok": true}` || got.FinishedAt == nil {
		t.Fatalf("got %+v result=%s", got, got.Result)
	}
	attempts, _ := s.Attempts(ctx, j.ID)
	if len(attempts) != 1 || attempts[0].Outcome != "succeeded" {
		t.Fatalf("attempts = %+v", attempts)
	}
}

func TestFailRetriesThenDies(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x", MaxAttempts: 2})

	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	state, err := s.Fail(ctx, jobs[0].ID, 1, "w", "boom 1", 0, false)
	if err != nil || state != store.StatePending {
		t.Fatalf("first failure: state=%s err=%v", state, err)
	}
	jobs, _ = s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	if len(jobs) != 1 || jobs[0].Attempts != 2 {
		t.Fatalf("retry not fetched: %+v", jobs)
	}
	state, err = s.Fail(ctx, jobs[0].ID, 2, "w", "boom 2", 0, false)
	if err != nil || state != store.StateDead {
		t.Fatalf("second failure: state=%s err=%v", state, err)
	}
	got, _ := s.Get(ctx, jobs[0].ID)
	if got.State != store.StateDead || *got.LastError != "boom 2" {
		t.Fatalf("got %+v", got)
	}
	attempts, _ := s.Attempts(ctx, got.ID)
	if len(attempts) != 2 || attempts[0].Outcome != "retry" || attempts[1].Outcome != "dead" {
		t.Fatalf("attempts = %+v", attempts)
	}
}

func TestFailBackoffDelaysRetry(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x"})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	if _, err := s.Fail(ctx, jobs[0].ID, 1, "w", "later", time.Hour, false); err != nil {
		t.Fatal(err)
	}
	again, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	if len(again) != 0 {
		t.Fatal("job retried before its backoff elapsed")
	}
	got, _ := s.Get(ctx, jobs[0].ID)
	if time.Until(got.RunAt) < 59*time.Minute {
		t.Fatalf("run_at = %v", got.RunAt)
	}
}

func TestPermanentFailureSkipsRetries(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x", MaxAttempts: 10})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	state, err := s.Fail(ctx, jobs[0].ID, 1, "w", "bad input", 0, true)
	if err != nil || state != store.StateDead {
		t.Fatalf("state=%s err=%v", state, err)
	}
}

func TestReaperRecoversJobsFromCrashedWorkers(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	a := enqueue(t, s, store.EnqueueParams{Type: "x", MaxAttempts: 3})
	b := enqueue(t, s, store.EnqueueParams{Type: "x", MaxAttempts: 1})
	if _, err := s.Fetch(ctx, []string{"default"}, 2, "crashed", 10*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	n, err := s.ReapExpiredLeases(ctx)
	if err != nil || n != 2 {
		t.Fatalf("reaped %d, err %v", n, err)
	}
	ga, _ := s.Get(ctx, a.ID)
	gb, _ := s.Get(ctx, b.ID)
	if ga.State != store.StatePending || gb.State != store.StateDead {
		t.Fatalf("a=%s b=%s", ga.State, gb.State)
	}
	// The crashed worker coming back must not be able to report a result.
	if err := s.Complete(ctx, a.ID, 1, "crashed", nil); !errors.Is(err, store.ErrLostLease) {
		t.Fatalf("zombie completion: got %v", err)
	}
}

func TestExtendLeasesKeepsJobsAlive(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x"})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", 50*time.Millisecond)
	if n, err := s.ExtendLeases(ctx, []int64{jobs[0].ID}, "w", time.Minute); err != nil || n != 1 {
		t.Fatalf("extend: n=%d err=%v", n, err)
	}
	time.Sleep(100 * time.Millisecond)
	if n, _ := s.ReapExpiredLeases(ctx); n != 0 {
		t.Fatal("job with a fresh lease was reaped")
	}
}

func TestReleaseReturnsJobWithoutUsingAnAttempt(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x"})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	if n, err := s.Release(ctx, []int64{jobs[0].ID}, "w"); err != nil || n != 1 {
		t.Fatalf("release n=%d err=%v", n, err)
	}
	got, _ := s.Get(ctx, jobs[0].ID)
	if got.State != store.StatePending || got.Attempts != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestUniqueKeyDeduplicates(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	first, created, err := s.Enqueue(ctx, store.EnqueueParams{Type: "x", UniqueKey: "invoice-42"})
	if err != nil || !created {
		t.Fatalf("first: created=%v err=%v", created, err)
	}
	dup, created, err := s.Enqueue(ctx, store.EnqueueParams{Type: "x", UniqueKey: "invoice-42"})
	if err != nil || created || dup.ID != first.ID {
		t.Fatalf("duplicate: created=%v id=%d err=%v", created, dup.ID, err)
	}
	// Once the job is finished the key is free again.
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	_ = s.Complete(ctx, jobs[0].ID, 1, "w", nil)
	_, created, err = s.Enqueue(ctx, store.EnqueueParams{Type: "x", UniqueKey: "invoice-42"})
	if err != nil || !created {
		t.Fatalf("after completion: created=%v err=%v", created, err)
	}
}

func TestPausedQueueIsNotFetched(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "q"})
	if err := s.SetQueuePaused(ctx, "q", true); err != nil {
		t.Fatal(err)
	}
	if jobs, _ := s.Fetch(ctx, []string{"q"}, 1, "w", time.Minute); len(jobs) != 0 {
		t.Fatal("fetched from a paused queue")
	}
	_ = s.SetQueuePaused(ctx, "q", false)
	if jobs, _ := s.Fetch(ctx, []string{"q"}, 1, "w", time.Minute); len(jobs) != 1 {
		t.Fatal("resumed queue not fetched")
	}
}

func TestCancelRetryAndConflicts(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	j := enqueue(t, s, store.EnqueueParams{Type: "x"})
	if _, err := s.Retry(ctx, j.ID); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("retry pending: %v", err)
	}
	c, err := s.Cancel(ctx, j.ID)
	if err != nil || c.State != store.StateCancelled {
		t.Fatalf("cancel: %+v %v", c, err)
	}
	if _, err := s.Cancel(ctx, j.ID); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("double cancel: %v", err)
	}
	r, err := s.Retry(ctx, j.ID)
	if err != nil || r.State != store.StatePending || r.Attempts != 0 {
		t.Fatalf("retry: %+v %v", r, err)
	}
	if _, err := s.Cancel(ctx, 999999); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("missing: %v", err)
	}
}

func TestQueueStatsAndThroughput(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	future := time.Now().Add(time.Hour)
	enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "a"})
	enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "a"})
	enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "a", RunAt: &future})
	enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "b"})
	jobs, _ := s.Fetch(ctx, []string{"b"}, 1, "w", time.Minute)
	_ = s.Complete(ctx, jobs[0].ID, 1, "w", nil)

	stats, err := s.QueueStats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(stats) != 2 || stats[0].Pending != 2 || stats[0].Scheduled != 1 || stats[1].Succeeded != 1 {
		t.Fatalf("stats = %+v", stats)
	}
	series, err := s.Throughput(ctx, 5)
	if err != nil || len(series) != 5 || series[4].Succeeded != 1 {
		t.Fatalf("throughput = %+v err=%v", series, err)
	}
}

func TestDeleteFinishedRespectsRetention(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	enqueue(t, s, store.EnqueueParams{Type: "x"})
	keep := enqueue(t, s, store.EnqueueParams{Type: "x", Queue: "other"})
	jobs, _ := s.Fetch(ctx, []string{"default"}, 1, "w", time.Minute)
	_ = s.Complete(ctx, jobs[0].ID, 1, "w", nil)
	n, err := s.DeleteFinished(ctx, time.Now().Add(time.Second))
	if err != nil || n != 1 {
		t.Fatalf("deleted %d err=%v", n, err)
	}
	if _, err := s.Get(ctx, keep.ID); err != nil {
		t.Fatal("pending job was deleted")
	}
}

func TestSchedulesFireOnceAcrossConcurrentSchedulers(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	if _, err := s.UpsertSchedule(ctx, store.Schedule{Name: "nightly", Cron: "@every 1h", Type: "report", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpsertSchedule(ctx, store.Schedule{Name: "bad", Cron: "not a cron", Type: "x"}); !errors.Is(err, store.ErrInvalid) {
		t.Fatalf("bad cron: %v", err)
	}
	// Pretend the schedule is due and fire it from 5 "servers" at once.
	if _, err := s.Pool().Exec(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.FireDueSchedules(ctx, time.Now()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	jobs, _ := s.List(ctx, store.ListFilter{Type: "report"})
	if len(jobs) != 1 {
		t.Fatalf("expected exactly one scheduled job, got %d", len(jobs))
	}
	list, _ := s.ListSchedules(ctx)
	if list[0].LastRunAt == nil || time.Until(list[0].NextRunAt) < 59*time.Minute {
		t.Fatalf("schedule not advanced: %+v", list[0])
	}
}

func TestListPagination(t *testing.T) {
	t.Parallel()
	s := newStore(t)
	ctx := context.Background()
	for range 25 {
		enqueue(t, s, store.EnqueueParams{Type: "x"})
	}
	page1, _ := s.List(ctx, store.ListFilter{Limit: 10})
	page2, _ := s.List(ctx, store.ListFilter{Limit: 10, BeforeID: page1[9].ID})
	page3, _ := s.List(ctx, store.ListFilter{Limit: 10, BeforeID: page2[9].ID})
	if len(page1) != 10 || len(page2) != 10 || len(page3) != 5 || page2[0].ID != page1[9].ID-1 {
		t.Fatalf("pages: %d %d %d", len(page1), len(page2), len(page3))
	}
}

func TestNextRun(t *testing.T) {
	base := time.Date(2026, 1, 1, 10, 30, 0, 0, time.UTC)
	cases := map[string]time.Time{
		"0 * * * *":    time.Date(2026, 1, 1, 11, 0, 0, 0, time.UTC),
		"*/15 * * * *": time.Date(2026, 1, 1, 10, 45, 0, 0, time.UTC),
		"30 * * * * *": time.Date(2026, 1, 1, 10, 30, 30, 0, time.UTC),
		"@daily":       time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		"@every 90s":   base.Add(90 * time.Second),
	}
	for expr, want := range cases {
		got, err := store.NextRun(expr, base)
		if err != nil || !got.Equal(want) {
			t.Errorf("%q: got %v (%v), want %v", expr, got, err, want)
		}
	}
	if _, err := store.NextRun("61 * * * *", base); err == nil {
		t.Error("invalid minute accepted")
	}
}
