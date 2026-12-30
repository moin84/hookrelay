package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"hookrelay/pkg/httpx"
	"hookrelay/pkg/logging"
	"hookrelay/pkg/metrics"
)

func Env(name, fallback string) string {
	if value, exists := os.LookupEnv(name); exists {
		return value
	}
	return fallback
}

func Int(name string, fallback, min, max int) (int, error) {
	value, err := strconv.Atoi(Env(name, strconv.Itoa(fallback)))
	if err != nil || value < min || value > max {
		return 0, fmt.Errorf("%s must be an integer in [%d, %d]", name, min, max)
	}
	return value, nil
}

func AdminKey() (string, error) {
	key := os.Getenv("OPS_API_KEY")
	if len(key) < 32 {
		return "", errors.New("OPS_API_KEY must contain at least 32 characters")
	}
	return key, nil
}

func DB(ctx context.Context, max int32) (*pgxpool.Pool, error) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, errors.New("invalid DATABASE_URL")
	}
	cfg.MaxConns = max
	return pgxpool.NewWithConfig(ctx, cfg)
}

func Main(service string, run func(context.Context) error) {
	logging.Setup(service)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func Serve(ctx context.Context, addr string, mux *http.ServeMux, ready func(context.Context) error) error {
	httpx.Health(mux, ready)
	metrics.Register(mux)
	srv := &http.Server{
		Addr: addr, Handler: httpx.Trace(mux), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	slog.Info("HTTP server starting", "address", addr)
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		defer srv.Close()
		return srv.Shutdown(shutdown)
	}
}
