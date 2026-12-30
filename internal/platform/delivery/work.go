package delivery

import (
	"context"
	"time"

	"hookrelay/pkg/events"
)

type Work struct {
	Event         events.Event
	ID            string
	SendKey       string
	Target        string
	URL           string
	CurrentSecret string
	NextSecret    string
	Attempt       int
	Run           int
}

type Processed struct {
	Attempted bool
	Outcome   Outcome
}

type Repository interface {
	Process(context.Context, events.Envelope, time.Duration, func(context.Context, Work) Outcome) (Processed, error)
}
