package events

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/mail"
	"regexp"
	"time"
)

const (
	Webhook = "WEBHOOK"
	Email   = "EMAIL"
)

var (
	uuidPattern  = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	typePattern  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
	tracePattern = regexp.MustCompile(`^[0-9a-fA-F]{32}$`)
)

type Event struct {
	ID         string          `json:"event_id"`
	TenantID   string          `json:"tenant_id"`
	Type       string          `json:"event_type"`
	Payload    json.RawMessage `json:"payload"`
	OccurredAt time.Time       `json:"occurred_at"`
}

type Envelope struct {
	DeliveryID string `json:"delivery_id"`
	Version    int64  `json:"version"`
	Route      string `json:"route"`
	TraceID    string `json:"trace_id"`
}

func (e Envelope) Valid(channel string) bool {
	return UUID(e.DeliveryID) && e.Version > 0 && e.Route == channel && tracePattern.MatchString(e.TraceID)
}

func UUID(value string) bool { return uuidPattern.MatchString(value) }
func Type(value string) bool { return typePattern.MatchString(value) }

func Token(size int) (string, error) {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func Trace(value string) string {
	if tracePattern.MatchString(value) {
		return value
	}
	trace, err := Token(16)
	if err != nil {
		panic(err)
	}
	return trace
}

func Address(value string) bool {
	addr, err := mail.ParseAddress(value)
	return err == nil && addr.Address == value && addr.Name == "" && len(value) <= 254
}
