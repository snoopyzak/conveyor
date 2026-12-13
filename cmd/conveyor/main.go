// Command conveyor runs the Conveyor server, a demo worker, migrations, a
// load generator and an end-to-end benchmark.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/snoopyzak/conveyor"
	"github.com/snoopyzak/conveyor/internal/demo"
	"github.com/snoopyzak/conveyor/internal/migrate"
	"github.com/snoopyzak/conveyor/internal/server"
	"github.com/snoopyzak/conveyor/internal/store"
)

const usage = `Conveyor: a PostgreSQL-backed distributed job queue.

Usage:
  conveyor server    run the API, dashboard, scheduler and reaper
  conveyor worker    run a worker with the demo handlers
  conveyor migrate   create or upgrade the database schema
  conveyor enqueue   enqueue a job through the HTTP API
  conveyor load      generate a steady stream of demo jobs
  conveyor bench     measure end-to-end throughput

Run "conveyor <command> -h" for the options of a command.
Database: --database-url or $DATABASE_URL (default postgres://conveyor:conveyor@localhost:5432/conveyor).
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: logLevel()}))
	slog.SetDefault(log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmds := map[string]func(context.Context, []string) error{
		"server":  runServer,
		"worker":  runWorker,
		"migrate": runMigrate,
		"enqueue": runEnqueue,
		"load":    runLoad,
		"bench":   runBench,
	}
	cmd, ok := cmds[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := cmd(ctx, os.Args[2:]); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func logLevel() slog.Level {
	if strings.EqualFold(os.Getenv("LOG_LEVEL"), "debug") {
		return slog.LevelDebug
	}
	return slog.LevelInfo
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func dbFlag(fs *flag.FlagSet) *string {
	return fs.String("database-url", env("DATABASE_URL", "postgres://conveyor:conveyor@localhost:5432/conveyor"),
		"PostgreSQL connection string")
}

// connect opens a pool, retrying for a while so containers can start in any order.
func connect(ctx context.Context, url string, maxConns int32) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				return pool, nil
			}
			pool.Close()
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, fmt.Errorf("connect to database: %w", err)
		}
		slog.Warn("database not ready, retrying", "err", err)
		time.Sleep(2 * time.Second)
	}
}

// ------------------------------------------------------------------ server

func runServer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	dbURL := dbFlag(fs)
	addr := fs.String("addr", env("CONVEYOR_ADDR", ":8080"), "HTTP listen address")
	token := fs.String("api-token", os.Getenv("CONVEYOR_API_TOKEN"), "require this bearer token for write endpoints")
	retention := fs.Duration("retention", 24*time.Hour, "delete succeeded/cancelled jobs older than this (0 = keep)")
	noMigrate := fs.Bool("no-migrate", false, "do not apply migrations at startup")
	fs.Parse(args)

	pool, err := connect(ctx, *dbURL, 0)
	if err != nil {
		return err
	}
	defer pool.Close()
	if !*noMigrate {
		applied, err := migrate.Up(ctx, pool)
		if err != nil {
			return err
		}
		for _, m := range applied {
			slog.Info("applied migration", "name", m)
		}
	}
	srv := server.New(server.Config{Addr: *addr, APIToken: *token, Retention: *retention}, store.New(pool), slog.Default())
	return srv.Run(ctx)
}

// ------------------------------------------------------------------ worker

func runWorker(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	dbURL := dbFlag(fs)
	queues := fs.String("queues", env("CONVEYOR_QUEUES", "default,emails,media,reports,webhooks"), "comma-separated queues")
	concurrency := fs.Int("concurrency", 20, "jobs processed in parallel")
	metricsAddr := fs.String("metrics-addr", env("CONVEYOR_METRICS_ADDR", ":9100"), "Prometheus metrics address (empty = off)")
	id := fs.String("id", os.Getenv("CONVEYOR_WORKER_ID"), "worker id (default hostname-pid)")
	fs.Parse(args)

	pool, err := connect(ctx, *dbURL, int32(*concurrency/2+4))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := conveyor.Migrate(ctx, pool); err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	w := conveyor.NewWorker(pool, conveyor.WorkerOptions{
		ID: *id, Queues: strings.Split(*queues, ","), Concurrency: *concurrency, Metrics: reg,
	})
	demo.Register(w)

	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		go func() {
			if err := http.ListenAndServe(*metricsAddr, mux); err != nil {
				slog.Error("metrics server", "err", err)
			}
		}()
	}
	return w.Run(ctx)
}

// ----------------------------------------------------------------- migrate

func runMigrate(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ExitOnError)
	dbURL := dbFlag(fs)
	fs.Parse(args)
	pool, err := connect(ctx, *dbURL, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	applied, err := migrate.Up(ctx, pool)
	if err != nil {
		return err
	}
	fmt.Printf("applied %d migration(s) %v\n", len(applied), applied)
	return nil
}

// ----------------------------------------------------------------- enqueue

func runEnqueue(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("enqueue", flag.ExitOnError)
	serverURL := fs.String("server", env("CONVEYOR_URL", "http://localhost:8080"), "Conveyor server URL")
	token := fs.String("api-token", os.Getenv("CONVEYOR_API_TOKEN"), "API token")
	jobType := fs.String("type", "", "job type (required)")
	queue := fs.String("queue", "default", "queue")
	payload := fs.String("payload", "{}", "JSON payload")
	priority := fs.Int("priority", 0, "priority (higher first)")
	delay := fs.Duration("delay", 0, "run after this delay")
	attempts := fs.Int("max-attempts", 5, "max attempts")
	unique := fs.String("unique-key", "", "deduplication key")
	fs.Parse(args)
	if *jobType == "" {
		return errors.New("--type is required")
	}
	body, _ := json.Marshal(map[string]any{
		"type": *jobType, "queue": *queue, "payload": json.RawMessage(*payload), "priority": *priority,
		"delay_seconds": int(delay.Seconds()), "max_attempts": *attempts, "unique_key": *unique,
	})
	out, err := post(ctx, *serverURL+"/api/v1/jobs", *token, body)
	if err != nil {
		return err
	}
	fmt.Println(string(out))
	return nil
}

func put(ctx context.Context, url, token string, body []byte) error {
	_, err := send(ctx, http.MethodPut, url, token, body)
	return err
}

func post(ctx context.Context, url, token string, body []byte) ([]byte, error) {
	return send(ctx, http.MethodPost, url, token, body)
}

func send(ctx context.Context, method, url, token string, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// -------------------------------------------------------------------- load

func runLoad(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	serverURL := fs.String("server", env("CONVEYOR_URL", "http://localhost:8080"), "Conveyor server URL")
	token := fs.String("api-token", os.Getenv("CONVEYOR_API_TOKEN"), "API token")
	rate := fs.Float64("rate", 20, "jobs per second")
	duration := fs.Duration("duration", 0, "stop after this long (0 = until interrupted)")
	fs.Parse(args)

	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	// Send batches every 250ms so high rates don't need one request per job.
	const tick = 250 * time.Millisecond
	perTick := *rate * tick.Seconds()
	carry := 0.0
	t := time.NewTicker(tick)
	defer t.Stop()
	sent := 0
	slog.Info("generating load", "rate", *rate, "server", *serverURL)

	// A couple of recurring jobs so the scheduler has something to do.
	for name, sc := range map[string]map[string]any{
		"hourly-digest":  {"cron": "0 * * * *", "type": "email.send", "queue": "emails", "payload": map[string]string{"to": "team@example.com", "subject": "Hourly digest"}},
		"usage-report":   {"cron": "@every 1m", "type": "report.generate", "queue": "reports"},
		"webhook-health": {"cron": "*/20 * * * * *", "type": "webhook.deliver", "queue": "webhooks", "payload": map[string]string{"url": "https://hooks.example.com/health"}},
	} {
		body, _ := json.Marshal(sc)
		if err := put(ctx, *serverURL+"/api/v1/schedules/"+name, *token, body); err != nil {
			slog.Warn("could not create demo schedule", "name", name, "err", err)
		}
	}
	for {
		select {
		case <-ctx.Done():
			slog.Info("load generator stopped", "sent", sent)
			return nil
		case <-t.C:
		}
		carry += perTick
		n := int(carry)
		carry -= float64(n)
		if n == 0 {
			continue
		}
		jobs := make([]map[string]any, n)
		for i := range jobs {
			queue, typ, payload, prio := demo.RandomJob()
			jobs[i] = map[string]any{"queue": queue, "type": typ, "payload": payload, "priority": prio}
		}
		body, _ := json.Marshal(map[string]any{"jobs": jobs})
		if _, err := post(ctx, *serverURL+"/api/v1/jobs/batch", *token, body); err != nil {
			if ctx.Err() != nil {
				continue
			}
			slog.Warn("enqueue failed", "err", err)
			continue
		}
		sent += n
	}
}

// ------------------------------------------------------------------- bench

// runBench enqueues N no-op jobs, starts W in-process workers and measures
// how fast the queue drains: the cost of claim + complete round trips.
func runBench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	dbURL := dbFlag(fs)
	jobs := fs.Int("jobs", 20000, "number of jobs")
	workers := fs.Int("workers", 4, "worker instances")
	concurrency := fs.Int("concurrency", 25, "concurrency per worker")
	fs.Parse(args)

	pool, err := connect(ctx, *dbURL, int32(*workers**concurrency/2+8))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := conveyor.Migrate(ctx, pool); err != nil {
		return err
	}
	queue := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	st := store.New(pool)

	fmt.Printf("enqueueing %d jobs in queue %s...\n", *jobs, queue)
	start := time.Now()
	for done := 0; done < *jobs; {
		n := min(1000, *jobs-done)
		batch := make([]store.EnqueueParams, n)
		for i := range batch {
			batch[i] = store.EnqueueParams{Queue: queue, Type: "noop"}
		}
		if _, err := st.EnqueueBatch(ctx, batch); err != nil {
			return err
		}
		done += n
	}
	enqueueDur := time.Since(start)
	fmt.Printf("enqueue: %v (%.0f jobs/s)\n", enqueueDur.Round(time.Millisecond), float64(*jobs)/enqueueDur.Seconds())

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	errc := make(chan error, *workers)
	start = time.Now()
	for i := range *workers {
		w := conveyor.NewWorker(pool, conveyor.WorkerOptions{
			ID: fmt.Sprintf("bench-%d", i), Queues: []string{queue}, Concurrency: *concurrency,
			PollInterval: 50 * time.Millisecond, Logger: quiet,
		})
		w.Handle("noop", func(context.Context, *conveyor.Job) (any, error) { return nil, nil })
		go func() { errc <- w.Run(runCtx) }()
	}
	for {
		var left int64
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE queue = $1 AND state <> 'succeeded'`, queue).Scan(&left); err != nil {
			return err
		}
		if left == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-errc:
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
	processDur := time.Since(start)
	cancel()
	fmt.Printf("process: %v (%.0f jobs/s) with %d workers x %d concurrency\n",
		processDur.Round(time.Millisecond), float64(*jobs)/processDur.Seconds(), *workers, *concurrency)

	var dupes int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT job_id FROM job_attempts a JOIN jobs j ON j.id = a.job_id
		WHERE j.queue = $1 GROUP BY job_id HAVING count(*) > 1) d`, queue).Scan(&dupes); err != nil {
		return err
	}
	fmt.Printf("jobs processed more than once: %d\n", dupes)
	_, err = pool.Exec(context.Background(), `DELETE FROM jobs WHERE queue = $1`, queue)
	return err
}
