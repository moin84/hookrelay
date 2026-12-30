package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"hookrelay/internal/platform/broker"
	"hookrelay/internal/platform/delivery"
	"hookrelay/internal/platform/store"
	"hookrelay/pkg/events"
	"hookrelay/pkg/metrics"
)

type WorkerConfig struct {
	Count   int
	Timeout time.Duration
	Spacing time.Duration
	Policy  delivery.Policy
}

func WorkerSettings(channel string) (WorkerConfig, error) {
	var cfg WorkerConfig
	count, err := Int("WORKERS", 8, 1, 64)
	if err != nil {
		return cfg, err
	}
	seconds, err := Int("OUTBOUND_TIMEOUT_SECONDS", 5, 1, 60)
	if err != nil {
		return cfg, err
	}
	tries, err := Int("MAX_ATTEMPTS", 6, 1, 30)
	if err != nil {
		return cfg, err
	}
	base, err := Int("RETRY_BASE_MS", 2000, 50, 60000)
	if err != nil {
		return cfg, err
	}
	maxDelay, err := Int("RETRY_MAX_MS", 300000, base, 86400000)
	if err != nil {
		return cfg, err
	}
	cfg = WorkerConfig{Count: count, Timeout: time.Duration(seconds) * time.Second,
		Policy: delivery.Policy{MaxAttempts: tries, BaseDelay: time.Duration(base) * time.Millisecond, MaxDelay: time.Duration(maxDelay) * time.Millisecond}}
	if channel == events.Webhook {
		interval, err := Int("ENDPOINT_INTERVAL_MS", 250, 0, 60000)
		if err != nil {
			return cfg, err
		}
		cfg.Spacing = time.Duration(interval) * time.Millisecond
	}
	return cfg, nil
}

func Worker(ctx context.Context, channel string, cfg WorkerConfig, send func(context.Context, delivery.Work) delivery.Result) error {
	address := os.Getenv("AMQP_URL")
	if address == "" {
		return errors.New("AMQP_URL is required")
	}
	db, err := DB(ctx, int32(cfg.Count+4))
	if err != nil {
		return err
	}
	defer db.Close()
	ctx, cancel := context.WithCancel(ctx)
	var repo delivery.Repository = store.Store{Pool: db}
	consumer := broker.Consumer{Channel: channel, Address: address, Workers: cfg.Count,
		Handle: func(ctx context.Context, msg events.Envelope) error {
			ctx, cancel := context.WithTimeout(ctx, cfg.Timeout+10*time.Second)
			defer cancel()
			processed, err := repo.Process(ctx, msg, cfg.Spacing, func(ctx context.Context, work delivery.Work) delivery.Outcome {
				start := time.Now()
				sendCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
				defer cancel()
				result := send(sendCtx, work)
				now := time.Now()
				return cfg.Policy.Decide(now, work.Attempt, result, now.Sub(start))
			})
			if err == nil && processed.Attempted {
				out := processed.Outcome
				metrics.Attempts.WithLabelValues(channel, out.Status).Inc()
				metrics.Latency.WithLabelValues(channel).Observe(out.Latency.Seconds())
				slog.InfoContext(ctx, "delivery attempt committed", "trace_id", msg.TraceID,
					"delivery_id", msg.DeliveryID, "channel", channel, "status", out.Status, "status_code", out.Result.StatusCode)
			}
			return err
		}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		consumer.Run(ctx)
	}()
	defer func() { cancel(); <-done }()
	return Serve(ctx, Env("HTTP_ADDR", ":8080"), http.NewServeMux(), func(ctx context.Context) error {
		if err := consumer.Ready(); err != nil {
			return err
		}
		return db.Ping(ctx)
	})
}
