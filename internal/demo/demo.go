// Package demo provides example job handlers and a load generator, so a
// fresh `docker compose up` shows realistic traffic: fast and slow jobs,
// transient failures that succeed on retry, and jobs that end up dead.
package demo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/snoopyzak/conveyor"
)

// Register adds the demo handlers to a worker.
func Register(w *conveyor.Worker) {
	w.Handle("email.send", sendEmail)
	w.Handle("image.resize", resizeImage)
	w.Handle("report.generate", generateReport)
	w.Handle("webhook.deliver", deliverWebhook)
	w.Handle("noop", func(ctx context.Context, job *conveyor.Job) (any, error) { return nil, nil })
}

// work sleeps for a random duration in [lo, hi), honoring cancellation.
func work(ctx context.Context, lo, hi time.Duration) error {
	d := lo + time.Duration(rand.Int64N(int64(hi-lo)))
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func sendEmail(ctx context.Context, job *conveyor.Job) (any, error) {
	var p struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
	}
	if err := job.Decode(&p); err != nil {
		return nil, conveyor.Permanent(err)
	}
	if !strings.Contains(p.To, "@") {
		return nil, conveyor.Permanent(fmt.Errorf("invalid recipient %q", p.To))
	}
	if err := work(ctx, 30*time.Millisecond, 250*time.Millisecond); err != nil {
		return nil, err
	}
	if rand.Float64() < 0.08 {
		return nil, errors.New("smtp: 421 service temporarily unavailable")
	}
	return map[string]string{"message_id": fmt.Sprintf("<%d.%d@conveyor.local>", job.ID, time.Now().UnixNano())}, nil
}

func resizeImage(ctx context.Context, job *conveyor.Job) (any, error) {
	var p struct {
		URL    string `json:"url"`
		Widths []int  `json:"widths"`
	}
	if err := job.Decode(&p); err != nil {
		return nil, conveyor.Permanent(err)
	}
	if err := work(ctx, 200*time.Millisecond, 1500*time.Millisecond); err != nil {
		return nil, err
	}
	if rand.Float64() < 0.05 {
		return nil, errors.New("storage: upload failed: connection reset by peer")
	}
	variants := make([]string, 0, len(p.Widths))
	for _, w := range p.Widths {
		variants = append(variants, fmt.Sprintf("%s?w=%d", p.URL, w))
	}
	return map[string]any{"variants": variants}, nil
}

func generateReport(ctx context.Context, job *conveyor.Job) (any, error) {
	if err := work(ctx, time.Second, 3*time.Second); err != nil {
		return nil, err
	}
	return map[string]any{"rows": rand.IntN(50000), "url": fmt.Sprintf("/reports/%d.csv", job.ID)}, nil
}

func deliverWebhook(ctx context.Context, job *conveyor.Job) (any, error) {
	var p struct {
		URL string `json:"url"`
	}
	if err := job.Decode(&p); err != nil {
		return nil, conveyor.Permanent(err)
	}
	if err := work(ctx, 20*time.Millisecond, 400*time.Millisecond); err != nil {
		return nil, err
	}
	switch {
	case strings.Contains(p.URL, "down.example"):
		// Endpoint always failing: retried with backoff until it lands in the dead-letter state.
		return nil, errors.New("POST " + p.URL + ": 503 Service Unavailable")
	case rand.Float64() < 0.25:
		return nil, conveyor.RetryAfter(errors.New("POST "+p.URL+": 429 Too Many Requests"), 2*time.Second)
	}
	return map[string]int{"status": 200}, nil
}

// RandomJob returns a plausible job for the load generator.
func RandomJob() (queue, jobType string, payload map[string]any, priority int16) {
	switch r := rand.IntN(100); {
	case r < 45:
		return "emails", "email.send", map[string]any{
			"to": fmt.Sprintf("user%d@example.com", rand.IntN(10000)), "subject": "Your receipt",
		}, 0
	case r < 65:
		return "media", "image.resize", map[string]any{
			"url": fmt.Sprintf("https://cdn.example.com/u/%d.jpg", rand.IntN(1e6)), "widths": []int{320, 640, 1280},
		}, 0
	case r < 70:
		return "reports", "report.generate", map[string]any{"account": rand.IntN(500)}, -1
	case r < 99:
		return "webhooks", "webhook.deliver", map[string]any{
			"url": fmt.Sprintf("https://hooks.example.com/%d", rand.IntN(100)),
		}, 1
	default:
		return "webhooks", "webhook.deliver", map[string]any{"url": "https://down.example/hook"}, 1
	}
}
