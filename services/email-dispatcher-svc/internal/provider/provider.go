package provider

import (
	"context"
	"time"
)

type Message struct {
	IdempotencyKey string
	To             []string
	From           string
	Subject        string
	HTMLBody       string
	TextBody       string
	Tags           []string
}

type SendResult struct {
	ProviderName string
	MessageID    string
	StatusCode   int
}

type EmailProvider interface {
	Name() string
	Send(context.Context, Message) (SendResult, error)
}

type Kind string

const (
	ErrRateLimited Kind = "rate limited"
	ErrTemporary   Kind = "temporary failure"
	ErrPermanent   Kind = "permanent failure"
)

type Error struct {
	Kind       Kind
	Provider   string
	StatusCode int
	RetryAfter time.Duration
}

func (e *Error) Error() string { return e.Provider + ": " + string(e.Kind) }
