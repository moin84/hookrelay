package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"

	"hookrelay/internal/platform/app"
	"hookrelay/pkg/events"
	"hookrelay/services/email-dispatcher-svc/internal/provider"
	"hookrelay/services/email-dispatcher-svc/internal/provider/brevo"
	"hookrelay/services/email-dispatcher-svc/internal/provider/mailpit"
	"hookrelay/services/email-dispatcher-svc/internal/service"
)

func main() { app.Main("email-dispatcher-svc", run) }

func run(ctx context.Context) error {
	cfg, err := app.WorkerSettings(events.Email)
	if err != nil {
		return err
	}
	from := os.Getenv("EMAIL_FROM")
	if !events.Address(from) {
		return errors.New("EMAIL_FROM must be a bare email address")
	}
	var selected provider.EmailProvider
	switch app.Env("EMAIL_PROVIDER", "brevo") {
	case "brevo":
		key := os.Getenv("BREVO_API_KEY")
		if key == "" {
			return errors.New("BREVO_API_KEY is required for the Brevo provider")
		}
		client := &http.Client{
			Timeout:       cfg.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		defer client.CloseIdleConnections()
		selected = brevo.Brevo{APIKey: key, URL: brevo.Endpoint, Client: client}
	case "mailpit":
		address := app.Env("MAILPIT_SMTP_ADDR", "localhost:1025")
		if _, _, err := net.SplitHostPort(address); err != nil {
			return errors.New("MAILPIT_SMTP_ADDR must be host:port")
		}
		selected = mailpit.Mailpit{Address: address}
	default:
		return errors.New("EMAIL_PROVIDER must be brevo or mailpit")
	}
	email := service.Email{Provider: selected, From: from}
	return app.Worker(ctx, events.Email, cfg, email.Send)
}
