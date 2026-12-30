package main

import (
	"context"
	"os"

	"hookrelay/internal/platform/app"
	"hookrelay/internal/platform/webhookurl"
	"hookrelay/pkg/events"
	"hookrelay/services/webhook-dispatcher-svc/internal/dispatch"
)

func main() { app.Main("webhook-dispatcher-svc", run) }

func run(ctx context.Context) error {
	cfg, err := app.WorkerSettings(events.Webhook)
	if err != nil {
		return err
	}
	policy := webhookurl.New(os.Getenv("WEBHOOK_LOCAL_HOSTS"))
	client := policy.Client(cfg.Timeout)
	defer client.CloseIdleConnections()
	webhook := dispatch.Webhook{Policy: policy, Client: client}
	return app.Worker(ctx, events.Webhook, cfg, webhook.Send)
}
