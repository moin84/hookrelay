package main

import (
	"context"
	"net/http"
	"os"

	"hookrelay/internal/platform/app"
	"hookrelay/internal/platform/store"
	"hookrelay/internal/platform/webhookurl"
	opshttp "hookrelay/services/ops-svc/internal/http"
)

func main() { app.Main("ops-svc", run) }

func run(ctx context.Context) error {
	key, err := app.AdminKey()
	if err != nil {
		return err
	}
	db, err := app.DB(ctx, 16)
	if err != nil {
		return err
	}
	defer db.Close()
	mux := http.NewServeMux()
	api := opshttp.API{Store: store.Store{Pool: db}, URLPolicy: webhookurl.New(os.Getenv("WEBHOOK_LOCAL_HOSTS"))}
	api.Register(mux, key)
	return app.Serve(ctx, app.Env("HTTP_ADDR", ":8081"), mux, db.Ping)
}
