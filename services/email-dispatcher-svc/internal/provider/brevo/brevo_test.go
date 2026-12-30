package brevo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"hookrelay/services/email-dispatcher-svc/internal/provider"
)

func TestSend(t *testing.T) {
	for _, tc := range []struct {
		status    int
		body      string
		kind      provider.Kind
		messageID string
	}{
		{201, `{"messageIds":["provider-id"]}`, "", "provider-id"},
		{400, `{"code":"duplicate_parameter","message":"Duplicate request. The idempotency key has already been used."}`, "", ""},
		{400, `{"code":"duplicate_parameter","message":"Another duplicate parameter"}`, provider.ErrPermanent, ""},
		{429, "rate limited", provider.ErrRateLimited, ""},
		{503, "unavailable", provider.ErrTemporary, ""},
	} {
		t.Run(fmt.Sprintf("%d-%s", tc.status, tc.kind), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req request
				err := json.NewDecoder(r.Body).Decode(&req)
				if err != nil || r.Method != "POST" || r.Header.Get("api-key") != "test-key" ||
					req.Sender.Email != "from@example.test" || len(req.Versions) != 1 ||
					len(req.Versions[0].To) != 1 || req.Versions[0].To[0].Email != "to@example.test" ||
					req.Headers["idempotencyKey"] != "stable-key" {
					t.Errorf("unexpected request: %+v (%v)", req, err)
				}
				w.Header().Set("Retry-After", "2")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			adapter := Brevo{URL: server.URL, APIKey: "test-key", Client: server.Client()}
			result, err := adapter.Send(context.Background(), provider.Message{
				IdempotencyKey: "stable-key", To: []string{"to@example.test"}, From: "from@example.test", Subject: "Test",
			})
			if tc.kind == "" {
				if err != nil || result.MessageID != tc.messageID {
					t.Fatalf("unexpected result: %+v, %v", result, err)
				}
				return
			}
			var failure *provider.Error
			if !errors.As(err, &failure) || failure.Kind != tc.kind || failure.StatusCode != tc.status ||
				(tc.kind != provider.ErrPermanent && failure.RetryAfter != 2*time.Second) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
