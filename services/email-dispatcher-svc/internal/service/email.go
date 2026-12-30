package service

import (
	"context"
	"errors"
	"fmt"
	"html"

	"hookrelay/internal/platform/delivery"
	"hookrelay/services/email-dispatcher-svc/internal/provider"
)

type Email struct {
	Provider provider.EmailProvider
	From     string
}

func (e Email) Send(ctx context.Context, work delivery.Work) delivery.Result {
	subject := "Event notification: " + work.Event.Type
	text := fmt.Sprintf("Event %s (%s) occurred at %s.", work.Event.ID, work.Event.Type, work.Event.OccurredAt.UTC().Format("2006-01-02 15:04:05 UTC"))
	sent, err := e.Provider.Send(ctx, provider.Message{
		IdempotencyKey: work.SendKey, To: []string{work.Target}, From: e.From, Subject: subject,
		TextBody: text, HTMLBody: "<p>" + html.EscapeString(text) + "</p>", Tags: []string{"hookrelay"},
	})
	if err == nil {
		return delivery.Result{StatusCode: sent.StatusCode, ProviderMessageID: sent.MessageID}
	}
	var failure *provider.Error
	if errors.As(err, &failure) {
		return delivery.Result{StatusCode: failure.StatusCode, Error: failure.Error(),
			Temporary:  failure.Kind == provider.ErrRateLimited || failure.Kind == provider.ErrTemporary,
			RetryAfter: failure.RetryAfter}
	}
	return delivery.Result{Error: "email provider failed", Temporary: true}
}
