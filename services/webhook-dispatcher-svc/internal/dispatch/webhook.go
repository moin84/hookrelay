package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"hookrelay/internal/platform/delivery"
	"hookrelay/internal/platform/webhookurl"
	"hookrelay/pkg/logging"
	"hookrelay/services/webhook-dispatcher-svc/internal/signer"
)

type Webhook struct {
	Policy webhookurl.Policy
	Client *http.Client
}

func (w Webhook) Send(ctx context.Context, job delivery.Work) delivery.Result {
	if err := w.Policy.Validate(job.URL); err != nil {
		return delivery.Result{Error: webhookurl.ErrBlocked.Error()}
	}
	body, err := json.Marshal(job.Event)
	if err != nil {
		return delivery.Result{Error: "invalid stored webhook payload"}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.URL, bytes.NewReader(body))
	if err != nil {
		return delivery.Result{Error: "invalid stored webhook URL"}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "HookRelay/1")
	req.Header.Set("X-Trace-ID", logging.Trace(ctx))
	req.Header.Set("X-Event-ID", job.Event.ID)
	req.Header.Set("X-Delivery-ID", job.ID)
	req.Header.Set("X-Delivery-Attempt", strconv.Itoa(job.Attempt))
	req.Header.Set("X-Delivery-Run", strconv.Itoa(job.Run))
	req.Header.Set("X-Signature-256", signer.Sign(job.CurrentSecret, body))
	if job.NextSecret != "" {
		req.Header.Set("X-Signature-256-Next", signer.Sign(job.NextSecret, body))
	}
	resp, err := w.Client.Do(req)
	if errors.Is(err, webhookurl.ErrBlocked) {
		return delivery.Result{Error: webhookurl.ErrBlocked.Error()}
	}
	if err != nil {
		return delivery.Result{Error: "webhook connection failed or timed out", Temporary: true}
	}
	defer resp.Body.Close()
	result := delivery.Result{StatusCode: resp.StatusCode}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		// Drain small responses for connection reuse without trusting an unbounded body.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return result
	}
	result.Error = fmt.Sprintf("webhook returned HTTP %d", resp.StatusCode)
	result.Temporary = resp.StatusCode == 429 || resp.StatusCode == 408 || resp.StatusCode >= 500
	result.Quarantine = resp.StatusCode == http.StatusGone
	if result.Temporary {
		result.RetryAfter = delivery.RetryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	return result
}
