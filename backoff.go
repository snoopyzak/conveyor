package conveyor

import (
	"math"
	"math/rand/v2"
	"time"
)

// BackoffFunc returns how long to wait before retrying after the given
// (1-based) attempt failed.
type BackoffFunc func(attempt int) time.Duration

// ExponentialBackoff doubles the delay after every failed attempt, starting
// at base and capped at max, with ±20% random jitter so that jobs that failed
// together (say, during an outage) don't all retry at the same instant.
func ExponentialBackoff(base, maxDelay time.Duration) BackoffFunc {
	return func(attempt int) time.Duration {
		if attempt < 1 {
			attempt = 1
		}
		d := float64(base) * math.Pow(2, float64(attempt-1))
		if d > float64(maxDelay) || math.IsInf(d, 0) {
			d = float64(maxDelay)
		}
		jitter := 0.8 + 0.4*rand.Float64()
		return time.Duration(d * jitter)
	}
}

// DefaultBackoff: 5s, 10s, 20s, 40s ... capped at one hour.
var DefaultBackoff = ExponentialBackoff(5*time.Second, time.Hour)
