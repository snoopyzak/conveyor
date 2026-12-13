package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/snoopyzak/conveyor/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB

type apiError struct {
	Error string `json:"error"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeJSON(w, http.StatusNotFound, apiError{"not found"})
	case errors.Is(err, store.ErrInvalid):
		writeJSON(w, http.StatusBadRequest, apiError{err.Error()})
	case errors.Is(err, store.ErrConflict):
		writeJSON(w, http.StatusConflict, apiError{err.Error()})
	case errors.As(err, &pgErr) && pgErr.Code == "23505":
		writeJSON(w, http.StatusConflict, apiError{"a live job with the same unique_key already exists"})
	case errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22"): // data exceptions
		writeJSON(w, http.StatusBadRequest, apiError{pgErr.Message})
	default:
		s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeJSON(w, http.StatusInternalServerError, apiError{"internal error"})
	}
}

func badRequest(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, apiError{msg})
}

func decodeBody(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		badRequest(w, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		badRequest(w, "invalid job id")
		return 0, false
	}
	return id, true
}

// enqueueRequest is EnqueueParams plus a convenience delay.
type enqueueRequest struct {
	store.EnqueueParams
	DelaySeconds int `json:"delay_seconds,omitempty"`
}

func (e *enqueueRequest) params() store.EnqueueParams {
	p := e.EnqueueParams
	if e.DelaySeconds > 0 && p.RunAt == nil {
		t := time.Now().Add(time.Duration(e.DelaySeconds) * time.Second)
		p.RunAt = &t
	}
	return p
}

type enqueueResponse struct {
	store.Job
	Duplicate bool `json:"duplicate"`
}

// POST /api/v1/jobs
func (s *Server) enqueueJob(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if !decodeBody(w, r, &req) {
		return
	}
	job, created, err := s.store.Enqueue(r.Context(), req.params())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	status := http.StatusCreated
	if !created {
		status = http.StatusOK
	}
	s.metrics.enqueued.WithLabelValues(job.Queue).Inc()
	writeJSON(w, status, enqueueResponse{Job: job, Duplicate: !created})
}

// POST /api/v1/jobs/batch  {"jobs": [...]}
func (s *Server) enqueueBatch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Jobs []enqueueRequest `json:"jobs"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	if len(req.Jobs) == 0 || len(req.Jobs) > 1000 {
		badRequest(w, "jobs must contain between 1 and 1000 items")
		return
	}
	params := make([]store.EnqueueParams, len(req.Jobs))
	for i := range req.Jobs {
		params[i] = req.Jobs[i].params()
	}
	jobs, err := s.store.EnqueueBatch(r.Context(), params)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	for _, j := range jobs {
		s.metrics.enqueued.WithLabelValues(j.Queue).Inc()
	}
	writeJSON(w, http.StatusCreated, map[string]any{"jobs": jobs, "count": len(jobs)})
}

// GET /api/v1/jobs?state=&queue=&type=&before_id=&limit=
func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.ListFilter{State: q.Get("state"), Queue: q.Get("queue"), Type: q.Get("type")}
	if v := q.Get("before_id"); v != "" {
		f.BeforeID, _ = strconv.ParseInt(v, 10, 64)
	}
	if v := q.Get("limit"); v != "" {
		f.Limit, _ = strconv.Atoi(v)
	}
	jobs, err := s.store.List(r.Context(), f)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if jobs == nil {
		jobs = []store.Job{}
	}
	resp := map[string]any{"jobs": jobs}
	if len(jobs) > 0 {
		resp["next_before_id"] = jobs[len(jobs)-1].ID
	}
	writeJSON(w, http.StatusOK, resp)
}

// GET /api/v1/jobs/{id}
func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.store.Get(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	attempts, err := s.store.Attempts(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if attempts == nil {
		attempts = []store.Attempt{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"job": job, "attempts": attempts})
}

func (s *Server) retryJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.store.Retry(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) cancelJob(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	job, err := s.store.Cancel(r.Context(), id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) listQueues(w http.ResponseWriter, r *http.Request) {
	queues, err := s.store.QueueStats(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if queues == nil {
		queues = []store.QueueStats{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"queues": queues})
}

func (s *Server) setPaused(w http.ResponseWriter, r *http.Request, paused bool) {
	name := r.PathValue("name")
	if err := s.store.SetQueuePaused(r.Context(), name, paused); err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"queue": name, "paused": paused})
}

func (s *Server) pauseQueue(w http.ResponseWriter, r *http.Request)  { s.setPaused(w, r, true) }
func (s *Server) resumeQueue(w http.ResponseWriter, r *http.Request) { s.setPaused(w, r, false) }

func (s *Server) retryDead(w http.ResponseWriter, r *http.Request) {
	n, err := s.store.RetryAllDead(r.Context(), r.PathValue("name"))
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"requeued": n})
}

// GET /api/v1/stats: totals across queues plus per-minute throughput.
func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	minutes := 60
	if v, err := strconv.Atoi(r.URL.Query().Get("minutes")); err == nil && v > 0 && v <= 24*60 {
		minutes = v
	}
	queues, err := s.store.QueueStats(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	var total store.QueueStats
	total.Name = "all"
	for _, q := range queues {
		total.Pending += q.Pending
		total.Scheduled += q.Scheduled
		total.Running += q.Running
		total.Succeeded += q.Succeeded
		total.Dead += q.Dead
		total.Cancelled += q.Cancelled
		total.LatencySecond = max(total.LatencySecond, q.LatencySecond)
	}
	series, err := s.store.Throughput(r.Context(), minutes)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"totals": total, "throughput": series})
}

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	workers, err := s.store.ActiveWorkers(r.Context(), 30*time.Second)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if workers == nil {
		workers = []store.Worker{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
}

func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListSchedules(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if list == nil {
		list = []store.Schedule{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": list})
}

// PUT /api/v1/schedules/{name}
func (s *Server) putSchedule(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Cron           string          `json:"cron"`
		Queue          string          `json:"queue"`
		Type           string          `json:"type"`
		Payload        json.RawMessage `json:"payload"`
		Priority       int16           `json:"priority"`
		MaxAttempts    int32           `json:"max_attempts"`
		TimeoutSeconds int32           `json:"timeout_seconds"`
		Enabled        *bool           `json:"enabled"`
	}
	if !decodeBody(w, r, &req) {
		return
	}
	enabled := req.Enabled == nil || *req.Enabled
	sc, err := s.store.UpsertSchedule(r.Context(), store.Schedule{
		Name: r.PathValue("name"), Cron: req.Cron, Queue: req.Queue, Type: req.Type, Payload: req.Payload,
		Priority: req.Priority, MaxAttempts: req.MaxAttempts, TimeoutSeconds: req.TimeoutSeconds, Enabled: enabled,
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, sc)
}

func (s *Server) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	if err := s.store.DeleteSchedule(r.Context(), r.PathValue("name")); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ---------------------------------------------------------------- middleware

func (s *Server) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.APIToken != "" {
			got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			if subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.APIToken)) != 1 {
				writeJSON(w, http.StatusUnauthorized, apiError{"missing or invalid API token"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) instrument(route string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.metrics.httpRequests.WithLabelValues(route, strconv.Itoa(rec.status)).Inc()
		s.metrics.httpDuration.WithLabelValues(route).Observe(time.Since(start).Seconds())
	})
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self'; script-src 'self'; img-src 'self' data:")
		next.ServeHTTP(w, r)
	})
}
