package dispatch

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hookrelay/internal/platform/delivery"
	"hookrelay/internal/platform/webhookurl"
	"hookrelay/pkg/events"
	"hookrelay/pkg/logging"
)

func TestWebhookSignaturesAndRateLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		for header, secret := range map[string]string{"X-Signature-256": "old", "X-Signature-256-Next": "new"} {
			digest := hmac.New(sha256.New, []byte(secret))
			digest.Write(body)
			want := "sha256=" + hex.EncodeToString(digest.Sum(nil))
			if r.Header.Get(header) != want {
				t.Errorf("incorrect %s for exact request body", header)
			}
		}
		if r.Header.Get("X-Trace-ID") != "trace" || r.Header.Get("X-Delivery-ID") != "delivery-a" || r.Header.Get("X-Delivery-Attempt") != "2" {
			t.Error("expected trace and delivery headers")
		}
		var event events.Event
		if json.Unmarshal(body, &event) != nil || event.ID != "event-a" || event.Type != "order.paid" || string(event.Payload) != `{"order_id":42}` {
			t.Errorf("unexpected event body: %s", body)
		}
		w.Header().Set("Retry-After", "3")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	p := webhookurl.New("127.0.0.1")
	client := p.Client(time.Second)
	defer client.CloseIdleConnections()
	result := (Webhook{Policy: p, Client: client}).Send(logging.Context(context.Background(), "trace"), delivery.Work{
		ID: "delivery-a", URL: server.URL, CurrentSecret: "old", NextSecret: "new", Attempt: 2, Run: 1,
		Event: events.Event{ID: "event-a", Type: "order.paid", Payload: json.RawMessage(`{"order_id":42}`)},
	})
	if result.StatusCode != 429 || !result.Temporary || result.RetryAfter != 3*time.Second {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestWebhookDoesNotFollowRedirects(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			t.Error("followed redirect")
		}
		w.Header().Set("Location", "/redirect")
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	p := webhookurl.New("127.0.0.1")
	client := p.Client(time.Second)
	defer client.CloseIdleConnections()
	result := (Webhook{Policy: p, Client: client}).Send(context.Background(), delivery.Work{URL: server.URL})
	if result.Error == "" || result.Temporary || result.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("unexpected result: %+v", result)
	}
}
