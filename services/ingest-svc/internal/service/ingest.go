package service

import (
	"context"
	"errors"
	"regexp"
	"strings"

	"hookrelay/pkg/events"
)

var (
	ErrInvalid = errors.New("invalid event")
	eventID    = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/-]{0,127}$`)
)

type Repository interface {
	Ingest(context.Context, events.Event, string, string, string) (bool, error)
}

type Request struct {
	events.Event
	EmailRecipient string `json:"email_recipient"`
	NotifyEmail    *bool  `json:"notify_email"`
}

type Ingest struct{ Repository Repository }

func (i Ingest) Accept(ctx context.Context, req Request, key, trace string) (bool, error) {
	if !eventID.MatchString(req.ID) || !events.UUID(req.TenantID) || !events.Type(req.Type) ||
		len(req.Payload) == 0 || string(req.Payload) == "null" {
		return false, ErrInvalid
	}
	recipient := strings.TrimSpace(req.EmailRecipient)
	if (recipient != "" && !events.Address(recipient)) || (req.NotifyEmail != nil && *req.NotifyEmail && recipient == "") {
		return false, ErrInvalid
	}
	if req.NotifyEmail != nil && !*req.NotifyEmail {
		recipient = ""
	}
	return i.Repository.Ingest(ctx, req.Event, key, recipient, trace)
}
