package main

import (
	"context"
	"errors"
	"net/http"
	"os"

	"hookrelay/internal/platform/app"
	"hookrelay/internal/platform/broker"
	"hookrelay/internal/platform/store"
	ingesthttp "hookrelay/services/ingest-svc/internal/http"
	"hookrelay/services/ingest-svc/internal/service"
)

func main() { app.Main("ingest-svc", run) }

func run(ctx context.Context) error {
	address := os.Getenv("AMQP_URL")
	if address == "" {
		return errors.New("AMQP_URL is required")
	}
	maxBody, err := app.Int("MAX_EVENT_BYTES", 256<<10, 1024, 10<<20)
	if err != nil {
		return err
	}
	db, err := app.DB(ctx, 16)
	if err != nil {
		return err
	}
	defer db.Close()
	repo := store.Store{Pool: db}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		broker.Outbox(ctx, repo, address)
	}()
	defer func() { cancel(); <-done }()
	mux := http.NewServeMux()
	ingesthttp.Register(mux, service.Ingest{Repository: repo}, int64(maxBody))
	return app.Serve(ctx, app.Env("HTTP_ADDR", ":8080"), mux, db.Ping)
}
