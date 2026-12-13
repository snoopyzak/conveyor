// Package server is the Conveyor control plane: REST API, web dashboard,
// cron scheduler, lease reaper, retention cleanup and Prometheus metrics.
package server

import (
	"context"
	"embed"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/snoopyzak/conveyor/internal/store"
)

//go:embed web
var webFS embed.FS

type Config struct {
	Addr string
	// APIToken, if set, is required (as "Authorization: Bearer <token>") for
	// every request that changes state.
	APIToken string
	// Retention: succeeded and cancelled jobs older than this are deleted. 0 keeps them forever.
	Retention time.Duration
	// Background loop periods (defaults are fine; tests shorten them).
	SchedulerInterval time.Duration
	ReaperInterval    time.Duration
	StatsInterval     time.Duration
	// DisableBackground turns off the scheduler, reaper, cleanup and stats loops.
	DisableBackground bool
}

type Server struct {
	cfg      Config
	store    *store.Store
	log      *slog.Logger
	registry *prometheus.Registry
	metrics  *serverMetrics
	handler  http.Handler
	ready    sync.Once
}

func New(cfg Config, st *store.Store, log *slog.Logger) *Server {
	if cfg.SchedulerInterval <= 0 {
		cfg.SchedulerInterval = time.Second
	}
	if cfg.ReaperInterval <= 0 {
		cfg.ReaperInterval = 5 * time.Second
	}
	if cfg.StatsInterval <= 0 {
		cfg.StatsInterval = 5 * time.Second
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	s := &Server{cfg: cfg, store: st, log: log, registry: reg, metrics: newServerMetrics(reg)}
	s.handler = s.routes()
	return s
}

// Handler returns the HTTP handler (API, dashboard, /metrics, health checks).
func (s *Server) Handler() http.Handler { return s.handler }

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	api := func(pattern string, h http.HandlerFunc, mutating bool) {
		var handler http.Handler = h
		if mutating {
			handler = s.requireToken(handler)
		}
		mux.Handle(pattern, s.instrument(pattern, handler))
	}

	api("POST /api/v1/jobs", s.enqueueJob, true)
	api("POST /api/v1/jobs/batch", s.enqueueBatch, true)
	api("GET /api/v1/jobs", s.listJobs, false)
	api("GET /api/v1/jobs/{id}", s.getJob, false)
	api("POST /api/v1/jobs/{id}/retry", s.retryJob, true)
	api("POST /api/v1/jobs/{id}/cancel", s.cancelJob, true)
	api("GET /api/v1/queues", s.listQueues, false)
	api("POST /api/v1/queues/{name}/pause", s.pauseQueue, true)
	api("POST /api/v1/queues/{name}/resume", s.resumeQueue, true)
	api("POST /api/v1/queues/{name}/retry-dead", s.retryDead, true)
	api("GET /api/v1/stats", s.stats, false)
	api("GET /api/v1/workers", s.listWorkers, false)
	api("GET /api/v1/schedules", s.listSchedules, false)
	api("PUT /api/v1/schedules/{name}", s.putSchedule, true)
	api("DELETE /api/v1/schedules/{name}", s.deleteSchedule, true)

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("GET /readyz", s.readyz)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{}))

	static, _ := fs.Sub(webFS, "web")
	mux.Handle("GET /", http.FileServerFS(static))
	return securityHeaders(mux)
}

// Run serves HTTP and runs the background loops until ctx is cancelled.
func (s *Server) Run(ctx context.Context) error {
	srv := &http.Server{
		Addr:              s.cfg.Addr,
		Handler:           s.handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	var wg sync.WaitGroup
	if !s.cfg.DisableBackground {
		s.startBackground(ctx, &wg)
	}

	errc := make(chan error, 1)
	go func() {
		s.log.Info("HTTP server listening", "addr", s.cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
		close(errc)
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := srv.Shutdown(shutdownCtx)
	wg.Wait()
	s.log.Info("server stopped")
	return err
}

func (s *Server) startBackground(ctx context.Context, wg *sync.WaitGroup) {
	loop := func(name string, every time.Duration, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				runCtx, cancel := context.WithTimeout(ctx, max(every, 10*time.Second))
				if err := fn(runCtx); err != nil && ctx.Err() == nil {
					s.log.Error("background task failed", "task", name, "err", err)
				}
				cancel()
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}

	loop("scheduler", s.cfg.SchedulerInterval, func(ctx context.Context) error {
		n, err := s.store.FireDueSchedules(ctx, time.Now())
		if n > 0 {
			s.metrics.schedulesFired.Add(float64(n))
			s.log.Info("enqueued scheduled jobs", "count", n)
		}
		return err
	})
	loop("reaper", s.cfg.ReaperInterval, func(ctx context.Context) error {
		n, err := s.store.ReapExpiredLeases(ctx)
		if n > 0 {
			s.metrics.reaped.Add(float64(n))
			s.log.Warn("recovered jobs from unresponsive workers", "count", n)
		}
		return err
	})
	loop("stats", s.cfg.StatsInterval, s.refreshGauges)
	if s.cfg.Retention > 0 {
		loop("cleanup", time.Minute, func(ctx context.Context) error {
			n, err := s.store.DeleteFinished(ctx, time.Now().Add(-s.cfg.Retention))
			if n > 0 {
				s.log.Info("deleted finished jobs past retention", "count", n)
			}
			return err
		})
	}
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Pool().Ping(ctx); err != nil {
		http.Error(w, "database unavailable: "+err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ready\n"))
}

func (s *Server) refreshGauges(ctx context.Context) error {
	queues, err := s.store.QueueStats(ctx)
	if err != nil {
		return err
	}
	s.metrics.jobs.Reset()
	s.metrics.latency.Reset()
	for _, q := range queues {
		for state, n := range map[string]int64{
			"pending": q.Pending, "scheduled": q.Scheduled, "running": q.Running,
			"succeeded": q.Succeeded, "dead": q.Dead, "cancelled": q.Cancelled,
		} {
			s.metrics.jobs.WithLabelValues(q.Name, state).Set(float64(n))
		}
		s.metrics.latency.WithLabelValues(q.Name).Set(q.LatencySecond)
		paused := 0.0
		if q.Paused {
			paused = 1
		}
		s.metrics.paused.WithLabelValues(q.Name).Set(paused)
	}
	workers, err := s.store.ActiveWorkers(ctx, 30*time.Second)
	if err != nil {
		return err
	}
	s.metrics.workers.Set(float64(len(workers)))
	return nil
}
