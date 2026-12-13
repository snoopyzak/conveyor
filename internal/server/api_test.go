package server_test

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/snoopyzak/conveyor/internal/server"
	"github.com/snoopyzak/conveyor/internal/store"
	"github.com/snoopyzak/conveyor/internal/testdb"
)

type harness struct {
	t     *testing.T
	srv   *httptest.Server
	token string
}

func newHarness(t *testing.T, token string) *harness {
	t.Helper()
	pool := testdb.New(t)
	s := server.New(server.Config{APIToken: token, DisableBackground: true}, store.New(pool),
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return &harness{t: t, srv: ts, token: token}
}

func (h *harness) do(method, path string, body any, out any) int {
	h.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, h.srv.URL+path, r)
	req.Header.Set("Content-Type", "application/json")
	if h.token != "" {
		req.Header.Set("Authorization", "Bearer "+h.token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil && err != io.EOF {
			h.t.Fatalf("%s %s: decode: %v", method, path, err)
		}
	}
	return resp.StatusCode
}

func TestEnqueueGetListCancelRetry(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "")
	var job store.Job
	code := h.do("POST", "/api/v1/jobs", map[string]any{
		"type": "email.send", "queue": "emails", "payload": map[string]string{"to": "a@b.c"}, "priority": 5,
	}, &job)
	if code != http.StatusCreated || job.ID == 0 || job.Queue != "emails" || job.Priority != 5 {
		t.Fatalf("enqueue: %d %+v", code, job)
	}

	var detail struct {
		Job      store.Job       `json:"job"`
		Attempts []store.Attempt `json:"attempts"`
	}
	if code := h.do("GET", "/api/v1/jobs/"+itoa(job.ID), nil, &detail); code != 200 || detail.Job.ID != job.ID {
		t.Fatalf("get: %d", code)
	}

	var list struct {
		Jobs []store.Job `json:"jobs"`
	}
	h.do("GET", "/api/v1/jobs?queue=emails&state=pending", nil, &list)
	if len(list.Jobs) != 1 {
		t.Fatalf("list: %+v", list)
	}

	var cancelled store.Job
	if code := h.do("POST", "/api/v1/jobs/"+itoa(job.ID)+"/cancel", nil, &cancelled); code != 200 || cancelled.State != "cancelled" {
		t.Fatalf("cancel: %d %+v", code, cancelled)
	}
	if code := h.do("POST", "/api/v1/jobs/"+itoa(job.ID)+"/cancel", nil, nil); code != http.StatusConflict {
		t.Fatalf("second cancel: %d", code)
	}
	var retried store.Job
	if code := h.do("POST", "/api/v1/jobs/"+itoa(job.ID)+"/retry", nil, &retried); code != 200 || retried.State != "pending" {
		t.Fatalf("retry: %d %+v", code, retried)
	}
	if code := h.do("GET", "/api/v1/jobs/987654", nil, nil); code != http.StatusNotFound {
		t.Fatalf("missing job: %d", code)
	}
	if code := h.do("GET", "/api/v1/jobs/abc", nil, nil); code != http.StatusBadRequest {
		t.Fatalf("bad id: %d", code)
	}
}

func TestEnqueueValidationAndDuplicates(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "")
	if code := h.do("POST", "/api/v1/jobs", map[string]any{"queue": "x"}, nil); code != http.StatusBadRequest {
		t.Fatalf("missing type: %d", code)
	}
	if code := h.do("POST", "/api/v1/jobs", map[string]any{"type": "x", "bogus": 1}, nil); code != http.StatusBadRequest {
		t.Fatalf("unknown field: %d", code)
	}
	var first, second struct {
		ID        int64 `json:"id"`
		Duplicate bool  `json:"duplicate"`
	}
	h.do("POST", "/api/v1/jobs", map[string]any{"type": "x", "unique_key": "k1"}, &first)
	code := h.do("POST", "/api/v1/jobs", map[string]any{"type": "x", "unique_key": "k1"}, &second)
	if code != http.StatusOK || !second.Duplicate || second.ID != first.ID {
		t.Fatalf("duplicate: %d %+v %+v", code, first, second)
	}
}

func TestBatchQueuesAndStats(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "")
	jobs := []map[string]any{}
	for i := range 30 {
		q := "a"
		if i%3 == 0 {
			q = "b"
		}
		jobs = append(jobs, map[string]any{"type": "t", "queue": q})
	}
	var res struct {
		Count int `json:"count"`
	}
	if code := h.do("POST", "/api/v1/jobs/batch", map[string]any{"jobs": jobs}, &res); code != 201 || res.Count != 30 {
		t.Fatalf("batch: %d %+v", code, res)
	}
	h.do("POST", "/api/v1/queues/b/pause", nil, nil)

	var queues struct {
		Queues []store.QueueStats `json:"queues"`
	}
	h.do("GET", "/api/v1/queues", nil, &queues)
	if len(queues.Queues) != 2 || queues.Queues[0].Pending != 20 || !queues.Queues[1].Paused {
		t.Fatalf("queues: %+v", queues)
	}
	var stats struct {
		Totals     store.QueueStats        `json:"totals"`
		Throughput []store.ThroughputPoint `json:"throughput"`
	}
	h.do("GET", "/api/v1/stats?minutes=10", nil, &stats)
	if stats.Totals.Pending != 30 || len(stats.Throughput) != 10 {
		t.Fatalf("stats: %+v", stats)
	}
}

func TestSchedulesAPI(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "")
	var sc store.Schedule
	code := h.do("PUT", "/api/v1/schedules/cleanup", map[string]any{"cron": "*/5 * * * *", "type": "cleanup"}, &sc)
	if code != 200 || !sc.Enabled || sc.Queue != "default" {
		t.Fatalf("put: %d %+v", code, sc)
	}
	if code := h.do("PUT", "/api/v1/schedules/bad", map[string]any{"cron": "every tuesday", "type": "x"}, nil); code != 400 {
		t.Fatalf("bad cron: %d", code)
	}
	var list struct {
		Schedules []store.Schedule `json:"schedules"`
	}
	h.do("GET", "/api/v1/schedules", nil, &list)
	if len(list.Schedules) != 1 {
		t.Fatalf("list: %+v", list)
	}
	if code := h.do("DELETE", "/api/v1/schedules/cleanup", nil, nil); code != http.StatusNoContent {
		t.Fatalf("delete: %d", code)
	}
	if code := h.do("DELETE", "/api/v1/schedules/cleanup", nil, nil); code != http.StatusNotFound {
		t.Fatalf("delete again: %d", code)
	}
}

func TestAPITokenProtectsWrites(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "s3cret")
	anon := &harness{t: t, srv: h.srv}
	if code := anon.do("POST", "/api/v1/jobs", map[string]any{"type": "x"}, nil); code != http.StatusUnauthorized {
		t.Fatalf("anonymous write: %d", code)
	}
	if code := anon.do("GET", "/api/v1/queues", nil, nil); code != http.StatusOK {
		t.Fatalf("anonymous read: %d", code)
	}
	if code := h.do("POST", "/api/v1/jobs", map[string]any{"type": "x"}, nil); code != http.StatusCreated {
		t.Fatalf("authorized write: %d", code)
	}
}

func TestDashboardHealthAndMetrics(t *testing.T) {
	t.Parallel()
	h := newHarness(t, "")
	for path, want := range map[string]string{
		"/":        "<title>Conveyor</title>",
		"/app.js":  "use strict",
		"/healthz": "ok",
		"/readyz":  "ready",
	} {
		resp, err := http.Get(h.srv.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 || !strings.Contains(string(body), want) {
			t.Errorf("%s: %d %q", path, resp.StatusCode, body[:min(len(body), 80)])
		}
		if path == "/" && !strings.Contains(resp.Header.Get("Content-Security-Policy"), "default-src 'self'") {
			t.Error("missing CSP header")
		}
	}
	h.do("GET", "/api/v1/queues", nil, nil)
	resp, _ := http.Get(h.srv.URL + "/metrics")
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(body), `conveyor_http_requests_total{code="200",route="GET /api/v1/queues"}`) {
		t.Error("request metrics missing")
	}
}

func itoa(n int64) string { return strings.TrimSpace(string(must(json.Marshal(n)))) }

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}
