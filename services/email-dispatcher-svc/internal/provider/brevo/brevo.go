package brevo

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"hookrelay/internal/platform/delivery"
	"hookrelay/services/email-dispatcher-svc/internal/provider"
)

const Endpoint = "https://api.brevo.com/v3/smtp/email"

type Brevo struct {
	APIKey string
	URL    string
	Client *http.Client
}

func (Brevo) Name() string { return "brevo" }

type address struct {
	Email string `json:"email"`
}

type version struct {
	To []address `json:"to"`
}

type request struct {
	Sender   address           `json:"sender"`
	To       []address         `json:"to"`
	Subject  string            `json:"subject"`
	Text     string            `json:"textContent,omitempty"`
	HTML     string            `json:"htmlContent,omitempty"`
	Tags     []string          `json:"tags,omitempty"`
	Headers  map[string]string `json:"headers"`
	Versions []version         `json:"messageVersions"`
}

func (b Brevo) Send(ctx context.Context, msg provider.Message) (provider.SendResult, error) {
	result := provider.SendResult{ProviderName: b.Name()}
	body := request{
		Sender: address{msg.From}, Subject: msg.Subject, Text: msg.TextBody, HTML: msg.HTMLBody,
		Tags: msg.Tags, Headers: map[string]string{"idempotencyKey": msg.IdempotencyKey},
	}
	for _, recipient := range msg.To {
		body.To = append(body.To, address{recipient})
	}
	body.Versions = []version{{To: body.To}}
	data, err := json.Marshal(body)
	if err != nil {
		return result, &provider.Error{Kind: provider.ErrPermanent, Provider: b.Name()}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.URL, bytes.NewReader(data))
	if err != nil {
		return result, &provider.Error{Kind: provider.ErrPermanent, Provider: b.Name()}
	}
	req.Header.Set("api-key", b.APIKey)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.Client.Do(req)
	if err != nil {
		return result, &provider.Error{Kind: provider.ErrTemporary, Provider: b.Name()}
	}
	defer resp.Body.Close()
	var response struct {
		MessageID  string   `json:"messageId"`
		MessageIDs []string `json:"messageIds"`
		Code       string   `json:"code"`
		Message    string   `json:"message"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&response)
	result.StatusCode = resp.StatusCode
	if (resp.StatusCode >= 200 && resp.StatusCode < 300) || duplicateKey(resp.StatusCode, response.Code, response.Message) {
		result.MessageID = response.MessageID
		if result.MessageID == "" && len(response.MessageIDs) != 0 {
			result.MessageID = response.MessageIDs[0]
		}
		return result, nil
	}
	failure := &provider.Error{Kind: provider.ErrPermanent, Provider: b.Name(), StatusCode: resp.StatusCode}
	switch {
	case resp.StatusCode == 429:
		failure.Kind = provider.ErrRateLimited
	case resp.StatusCode == 408 || resp.StatusCode >= 500:
		failure.Kind = provider.ErrTemporary
	}
	if failure.Kind != provider.ErrPermanent {
		failure.RetryAfter = delivery.RetryAfter(resp.Header.Get("Retry-After"), time.Now())
	}
	return result, failure
}

func duplicateKey(status int, code, message string) bool {
	if status < 400 || status >= 500 || code != "duplicate_parameter" {
		return false
	}
	return strings.Contains(strings.ToLower(message), "idempotency")
}
