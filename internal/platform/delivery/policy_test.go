package delivery

import (
	"net/http"
	"testing"
	"time"
)

func TestRetryPolicy(t *testing.T) {
	now := time.Now()
	p := Policy{MaxAttempts: 3, BaseDelay: time.Second, MaxDelay: 3 * time.Second}
	temporary := Result{Error: "connection failed", Temporary: true}
	for i := 0; i < 50; i++ {
		out := p.Decide(now, 2, temporary, 0)
		if delay := out.Next.Sub(now); out.Status != Retry || delay < time.Second || delay > 2*time.Second {
			t.Fatalf("attempt two: %+v", out)
		}
	}
	temporary.RetryAfter = 7 * time.Second
	if out := p.Decide(now, 1, temporary, 0); out.Next.Sub(now) != 7*time.Second {
		t.Fatalf("Retry-After ignored: %+v", out)
	}
	for _, tc := range []struct {
		attempt int
		result  Result
		status  string
	}{
		{3, temporary, DLQ}, {1, Result{Error: "permanent"}, DLQ}, {1, Result{StatusCode: 200}, Delivered},
	} {
		if out := p.Decide(now, tc.attempt, tc.result, 0); out.Status != tc.status || !out.Next.IsZero() {
			t.Fatalf("want %s, got %+v", tc.status, out)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for value, want := range map[string]time.Duration{
		"7": 7 * time.Second, "-3": 0, "garbage": 0, "999999999": 24 * time.Hour,
		now.Add(3 * time.Second).Format(http.TimeFormat):  3 * time.Second,
		now.Add(-3 * time.Second).Format(http.TimeFormat): 0,
	} {
		if got := RetryAfter(value, now); got != want {
			t.Errorf("%q: got %v, want %v", value, got, want)
		}
	}
}
