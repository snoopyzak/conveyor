package conveyor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/snoopyzak/conveyor/internal/store"
)

// Handler runs one job. The returned result (may be nil) is stored as JSON.
// Return an error to fail the attempt; wrap it with Permanent to skip retries
// or with RetryAfter to choose the retry delay. ctx is cancelled when the
// job's timeout expires or the worker is forced to stop.
type Handler func(ctx context.Context, job *Job) (any, error)

type WorkerOptions struct {
	// ID identifies this worker in the dashboard and in job_attempts.
	// Default: hostname-pid.
	ID string
	// Queues to consume (default: ["default"]).
	Queues []string
	// Concurrency is the maximum number of jobs run at the same time (default 10).
	Concurrency int
	// PollInterval is the fallback polling period. New jobs normally wake the
	// worker instantly through LISTEN/NOTIFY; polling catches delayed jobs. Default 1s.
	PollInterval time.Duration
	// LeaseDuration is how long a claimed job stays reserved without a
	// heartbeat. Heartbeats run every LeaseDuration/3. Default 30s.
	LeaseDuration time.Duration
	// ShutdownTimeout is how long Run waits for running jobs after ctx is
	// cancelled before releasing them back to the queue. Default 30s.
	ShutdownTimeout time.Duration
	// Backoff computes retry delays (default DefaultBackoff).
	Backoff BackoffFunc
	Logger  *slog.Logger
	// Metrics, if set, receives the worker's Prometheus metrics.
	Metrics prometheus.Registerer
}

// Worker consumes jobs from one or more queues.
type Worker struct {
	opts     WorkerOptions
	pool     *pgxpool.Pool
	store    *store.Store
	log      *slog.Logger
	metrics  *workerMetrics
	queueSet map[string]bool

	mu       sync.RWMutex
	handlers map[string]Handler

	inflightMu sync.Mutex
	inflight   map[int64]int32 // job id -> attempt

	processed atomic.Int64
	wake      chan struct{}
}

func NewWorker(pool *pgxpool.Pool, opts WorkerOptions) *Worker {
	if len(opts.Queues) == 0 {
		opts.Queues = []string{"default"}
	}
	if opts.Concurrency <= 0 {
		opts.Concurrency = 10
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = time.Second
	}
	if opts.LeaseDuration <= 0 {
		opts.LeaseDuration = 30 * time.Second
	}
	if opts.ShutdownTimeout <= 0 {
		opts.ShutdownTimeout = 30 * time.Second
	}
	if opts.Backoff == nil {
		opts.Backoff = DefaultBackoff
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.ID == "" {
		host, _ := os.Hostname()
		opts.ID = fmt.Sprintf("%s-%d", host, os.Getpid())
	}
	w := &Worker{
		opts:     opts,
		pool:     pool,
		store:    store.New(pool),
		log:      opts.Logger.With("worker", opts.ID),
		queueSet: map[string]bool{},
		handlers: map[string]Handler{},
		inflight: map[int64]int32{},
		wake:     make(chan struct{}, 1),
	}
	for _, q := range opts.Queues {
		w.queueSet[q] = true
	}
	if opts.Metrics != nil {
		w.metrics = newWorkerMetrics(opts.Metrics)
	}
	return w
}

// ID returns the worker's identifier.
func (w *Worker) ID() string { return w.opts.ID }

// Handle registers the handler for a job type.
func (w *Worker) Handle(jobType string, h Handler) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.handlers[jobType] = h
}

func (w *Worker) handler(jobType string) Handler {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.handlers[jobType]
}

func (w *Worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run processes jobs until ctx is cancelled, then drains gracefully.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.RLock()
	n := len(w.handlers)
	w.mu.RUnlock()
	if n == 0 {
		return errors.New("conveyor: no handlers registered")
	}
	if err := w.heartbeat(ctx); err != nil {
		return fmt.Errorf("conveyor: register worker: %w", err)
	}
	w.log.Info("worker started", "queues", w.opts.Queues, "concurrency", w.opts.Concurrency)

	// Jobs get their own context so that cancelling ctx stops fetching but
	// lets running jobs finish (up to ShutdownTimeout).
	jobCtx, forceStop := context.WithCancel(context.Background())
	defer forceStop()
	hbCtx, stopHeartbeat := context.WithCancel(context.Background())
	defer stopHeartbeat()

	go w.listen(ctx)
	go w.heartbeatLoop(hbCtx)

	var wg sync.WaitGroup
	sem := make(chan struct{}, w.opts.Concurrency)
	ticker := time.NewTicker(w.opts.PollInterval)
	defer ticker.Stop()
	fetchFailures := 0

	for ctx.Err() == nil {
		free := w.opts.Concurrency - len(sem)
		var jobs []store.Job
		if free > 0 {
			var err error
			jobs, err = w.store.Fetch(ctx, w.opts.Queues, free, w.opts.ID, w.opts.LeaseDuration)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				fetchFailures++
				if w.metrics != nil {
					w.metrics.fetchErrors.Inc()
				}
				delay := min(time.Duration(fetchFailures)*500*time.Millisecond, 10*time.Second)
				w.log.Error("fetch failed", "err", err, "retry_in", delay)
				select {
				case <-ctx.Done():
				case <-time.After(delay):
				}
				continue
			}
			fetchFailures = 0
		}
		for _, j := range jobs {
			sem <- struct{}{}
			wg.Add(1)
			w.track(j.ID, j.Attempts)
			go func(j store.Job) {
				defer wg.Done()
				defer func() {
					w.untrack(j.ID)
					<-sem
					w.signal()
				}()
				w.process(jobCtx, &Job{j})
			}(j)
		}
		if free > 0 && len(jobs) == free {
			continue // the queue may have more ready jobs: fetch again right away
		}
		select {
		case <-ctx.Done():
		case <-w.wake:
		case <-ticker.C:
		}
	}

	w.log.Info("worker stopping: waiting for running jobs", "in_flight", len(sem))
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(w.opts.ShutdownTimeout):
		ids := w.inflightIDs()
		w.log.Warn("shutdown timeout: cancelling and releasing running jobs", "jobs", ids)
		forceStop()
		<-done
	}
	stopHeartbeat()

	cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = w.store.RemoveWorker(cleanup, w.opts.ID)
	w.log.Info("worker stopped", "processed", w.processed.Load())
	return nil
}

func (w *Worker) process(jobCtx context.Context, job *Job) {
	start := time.Now()
	labels := prometheus.Labels{"queue": job.Queue, "type": job.Type}
	if w.metrics != nil {
		w.metrics.inFlight.Inc()
		defer w.metrics.inFlight.Dec()
		if job.Attempts == 1 {
			w.metrics.startDelay.With(prometheus.Labels{"queue": job.Queue}).Observe(
				max(0, job.StartedAt.Sub(job.RunAt).Seconds()))
		}
	}
	log := w.log.With("job_id", job.ID, "type", job.Type, "attempt", job.Attempts)

	var (
		result any
		err    error
	)
	if h := w.handler(job.Type); h == nil {
		err = Permanent(fmt.Errorf("no handler registered for job type %q", job.Type))
	} else {
		ctx, cancel := context.WithTimeout(jobCtx, time.Duration(job.TimeoutSeconds)*time.Second)
		result, err = safeCall(ctx, h, job)
		if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && jobCtx.Err() == nil {
			err = fmt.Errorf("timed out after %ds: %w", job.TimeoutSeconds, err)
		}
		cancel()
	}
	elapsed := time.Since(start)

	report, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	outcome := "succeeded"
	switch {
	case err == nil:
		var raw []byte
		if result != nil {
			raw, err = marshal(result)
		}
		if err == nil {
			err = w.store.Complete(report, job.ID, job.Attempts, w.opts.ID, raw)
			if err == nil {
				log.Debug("job succeeded", "duration", elapsed)
				break
			}
		}
		fallthrough
	default:
		if jobCtx.Err() != nil { // forced shutdown: give the job back, don't count the attempt
			outcome = "released"
			if _, rerr := w.store.Release(report, []int64{job.ID}, w.opts.ID); rerr != nil {
				log.Error("release failed", "err", rerr)
			}
			break
		}
		if errors.Is(err, store.ErrLostLease) {
			outcome = "lost_lease"
			log.Warn("result discarded: lease was lost (job ran longer than its lease without heartbeats?)")
			break
		}
		delay := w.opts.Backoff(int(job.Attempts))
		var ra retryAfterError
		if errors.As(err, &ra) {
			delay = ra.delay
		}
		state, ferr := w.store.Fail(report, job.ID, job.Attempts, w.opts.ID, err.Error(), delay, IsPermanent(err))
		switch {
		case ferr != nil:
			outcome = "lost_lease"
			log.Error("could not record failure", "err", ferr, "job_err", err)
		case state == store.StateDead:
			outcome = "dead"
			log.Warn("job failed permanently", "err", err, "attempts", job.Attempts)
		default:
			outcome = "retry"
			log.Info("job failed, will retry", "err", err, "retry_in", delay.Round(time.Millisecond))
		}
	}

	w.processed.Add(1)
	if w.metrics != nil {
		w.metrics.jobs.With(prometheus.Labels{"queue": job.Queue, "type": job.Type, "outcome": outcome}).Inc()
		w.metrics.duration.With(labels).Observe(elapsed.Seconds())
	}
}

// safeCall turns a panicking handler into a failed attempt.
func safeCall(ctx context.Context, h Handler, job *Job) (result any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v\n%s", r, debug.Stack())
		}
	}()
	return h(ctx, job)
}

func (w *Worker) track(id int64, attempt int32) {
	w.inflightMu.Lock()
	w.inflight[id] = attempt
	w.inflightMu.Unlock()
}

func (w *Worker) untrack(id int64) {
	w.inflightMu.Lock()
	delete(w.inflight, id)
	w.inflightMu.Unlock()
}

func (w *Worker) inflightIDs() []int64 {
	w.inflightMu.Lock()
	defer w.inflightMu.Unlock()
	ids := make([]int64, 0, len(w.inflight))
	for id := range w.inflight {
		ids = append(ids, id)
	}
	return ids
}

func (w *Worker) heartbeat(ctx context.Context) error {
	ids := w.inflightIDs()
	if _, err := w.store.ExtendLeases(ctx, ids, w.opts.ID, w.opts.LeaseDuration); err != nil {
		return err
	}
	return w.store.HeartbeatWorker(ctx, store.Worker{
		ID:          w.opts.ID,
		Hostname:    hostname(),
		Queues:      w.opts.Queues,
		Concurrency: int32(w.opts.Concurrency),
		InFlight:    int32(len(ids)),
		Processed:   w.processed.Load(),
	})
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	t := time.NewTicker(w.opts.LeaseDuration / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			hctx, cancel := context.WithTimeout(ctx, w.opts.LeaseDuration/3)
			if err := w.heartbeat(hctx); err != nil && ctx.Err() == nil {
				w.log.Warn("heartbeat failed", "err", err)
			}
			cancel()
		}
	}
}

// listen holds a dedicated connection doing LISTEN conveyor_jobs and wakes
// the fetch loop as soon as a job lands in one of our queues.
func (w *Worker) listen(ctx context.Context) {
	for ctx.Err() == nil {
		pc, err := w.pool.Acquire(ctx)
		if err != nil {
			sleepCtx(ctx, time.Second)
			continue
		}
		conn := pc.Hijack() // keep this connection out of the pool
		if _, err := conn.Exec(ctx, "LISTEN conveyor_jobs"); err == nil {
			for {
				n, err := conn.WaitForNotification(ctx)
				if err != nil {
					break
				}
				if w.queueSet[n.Payload] {
					w.signal()
				}
			}
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		_ = conn.Close(closeCtx)
		cancel()
		if ctx.Err() == nil {
			w.log.Warn("notification listener disconnected; reconnecting")
			sleepCtx(ctx, time.Second)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

// ----------------------------------------------------------------- metrics

type workerMetrics struct {
	jobs        *prometheus.CounterVec
	duration    *prometheus.HistogramVec
	startDelay  *prometheus.HistogramVec
	inFlight    prometheus.Gauge
	fetchErrors prometheus.Counter
}

func newWorkerMetrics(reg prometheus.Registerer) *workerMetrics {
	return &workerMetrics{
		jobs: register(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "conveyor_worker_jobs_total",
			Help: "Job attempts finished by this worker, by outcome (succeeded, retry, dead, released, lost_lease).",
		}, []string{"queue", "type", "outcome"})),
		duration: register(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "conveyor_worker_job_duration_seconds",
			Help:    "Time spent running job handlers.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2.5, 12),
		}, []string{"queue", "type"})),
		startDelay: register(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "conveyor_worker_job_start_delay_seconds",
			Help:    "Time between a job becoming ready and a worker starting it (first attempts only).",
			Buckets: prometheus.ExponentialBuckets(0.001, 3, 12),
		}, []string{"queue"})),
		inFlight: register(reg, prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "conveyor_worker_jobs_in_flight",
			Help: "Jobs currently being processed.",
		})),
		fetchErrors: register(reg, prometheus.NewCounter(prometheus.CounterOpts{
			Name: "conveyor_worker_fetch_errors_total",
			Help: "Failed attempts to claim jobs from the database.",
		})),
	}
}

// register registers c, or returns the already registered collector of the
// same name (several workers can share one process and registry).
func register[C prometheus.Collector](reg prometheus.Registerer, c C) C {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(C); ok {
				return existing
			}
		}
		panic(err)
	}
	return c
}
