package server

import "github.com/prometheus/client_golang/prometheus"

type serverMetrics struct {
	jobs           *prometheus.GaugeVec
	latency        *prometheus.GaugeVec
	paused         *prometheus.GaugeVec
	workers        prometheus.Gauge
	enqueued       *prometheus.CounterVec
	reaped         prometheus.Counter
	schedulesFired prometheus.Counter
	httpRequests   *prometheus.CounterVec
	httpDuration   *prometheus.HistogramVec
}

func newServerMetrics(reg prometheus.Registerer) *serverMetrics {
	m := &serverMetrics{
		jobs: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "conveyor_queue_jobs",
			Help: "Number of jobs per queue and state.",
		}, []string{"queue", "state"}),
		latency: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "conveyor_queue_latency_seconds",
			Help: "Age of the oldest job that is ready to run but not started (0 if none).",
		}, []string{"queue"}),
		paused: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "conveyor_queue_paused",
			Help: "1 if the queue is paused.",
		}, []string{"queue"}),
		workers: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "conveyor_workers_online",
			Help: "Workers that sent a heartbeat in the last 30 seconds.",
		}),
		enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "conveyor_api_jobs_enqueued_total",
			Help: "Jobs enqueued through the HTTP API.",
		}, []string{"queue"}),
		reaped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "conveyor_jobs_reaped_total",
			Help: "Running jobs recovered after their worker stopped heartbeating.",
		}),
		schedulesFired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "conveyor_schedules_fired_total",
			Help: "Jobs enqueued by cron schedules.",
		}),
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "conveyor_http_requests_total",
			Help: "API requests by route and status code.",
		}, []string{"route", "code"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "conveyor_http_request_duration_seconds",
			Help:    "API request latency.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route"}),
	}
	reg.MustRegister(m.jobs, m.latency, m.paused, m.workers, m.enqueued, m.reaped, m.schedulesFired,
		m.httpRequests, m.httpDuration)
	return m
}
