package main

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"hookrelay/internal/platform/app"
	"hookrelay/pkg/httpx"
)

func main() { app.Main("chaos-receiver", run) }

func run(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{mode}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, http.MaxBytesReader(w, r.Body, 12<<20)); err != nil {
			httpx.Error(w, http.StatusBadRequest, "invalid body")
			return
		}
		attempt, _ := strconv.Atoi(r.Header.Get("X-Delivery-Attempt"))
		switch r.PathValue("mode") {
		case "ok":
			w.WriteHeader(http.StatusNoContent)
		case "flaky":
			if attempt <= 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
		case "rate-limit":
			if attempt <= 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
			} else {
				w.WriteHeader(http.StatusNoContent)
			}
		case "slow":
			timer := time.NewTimer(30 * time.Second)
			defer timer.Stop()
			select {
			case <-r.Context().Done():
			case <-timer.C:
				w.WriteHeader(http.StatusNoContent)
			}
		case "dead":
			w.WriteHeader(http.StatusGone)
		case "unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	})
	return app.Serve(ctx, app.Env("HTTP_ADDR", ":8080"), mux, func(context.Context) error { return nil })
}
