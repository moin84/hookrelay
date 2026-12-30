package delivery

import (
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	Delivered = "DELIVERED"
	Retry     = "RETRYING"
	DLQ       = "DLQ"
)

type Result struct {
	StatusCode        int
	Error             string
	Temporary         bool
	RetryAfter        time.Duration
	ProviderMessageID string
	Quarantine        bool
}

type Outcome struct {
	Status  string
	Next    time.Time
	Result  Result
	Latency time.Duration
}

type Policy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

func (p Policy) Decide(now time.Time, attempt int, result Result, elapsed time.Duration) Outcome {
	out := Outcome{Status: Delivered, Result: result, Latency: elapsed}
	if result.Error == "" {
		return out
	}
	out.Status = DLQ
	if !result.Temporary || attempt >= p.MaxAttempts {
		return out
	}
	delay := p.BaseDelay
	for i := 1; i < attempt && delay < p.MaxDelay; i++ {
		delay = min(delay*2, p.MaxDelay)
	}
	// Equal jitter avoids synchronized retries and immediate retries.
	delay = delay/2 + time.Duration(rand.Int63n(int64(delay/2)+1))
	out.Status = Retry
	out.Next = now.Add(max(delay, result.RetryAfter))
	return out
}

func RetryAfter(value string, now time.Time) time.Duration {
	// Prevent an upstream from scheduling arbitrary far-future retries.
	const limit = 24 * time.Hour
	value = strings.TrimSpace(value)
	if seconds, err := strconv.ParseUint(value, 10, 64); err == nil {
		return time.Duration(min(seconds, uint64(limit/time.Second))) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		return max(0, min(t.Sub(now), limit))
	}
	return 0
}
