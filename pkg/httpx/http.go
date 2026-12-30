package httpx

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"hookrelay/pkg/events"
	"hookrelay/pkg/logging"
)

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Debug("write HTTP response", "error", err)
	}
}

func Error(w http.ResponseWriter, status int, message string) {
	JSON(w, status, map[string]string{"error": message})
}

func Internal(w http.ResponseWriter, r *http.Request, err error) {
	slog.ErrorContext(r.Context(), "request failed", "trace_id", logging.Trace(r.Context()), "error", err)
	Error(w, http.StatusInternalServerError, "internal server error")
}

func Decode(w http.ResponseWriter, r *http.Request, limit int64, dst any) bool {
	if r.ContentLength > limit {
		Error(w, http.StatusRequestEntityTooLarge, "request body too large")
		return false
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, limit))
	d.DisallowUnknownFields()
	err := d.Decode(dst)
	if err == nil {
		err = d.Decode(new(json.RawMessage))
		if errors.Is(err, io.EOF) {
			return true
		}
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		Error(w, http.StatusRequestEntityTooLarge, "request body too large")
	} else {
		Error(w, http.StatusBadRequest, "invalid JSON request")
	}
	return false
}

func Bearer(r *http.Request) string {
	scheme, key, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if ok && strings.EqualFold(scheme, "Bearer") && !strings.ContainsAny(key, " \t") {
		return key
	}
	return ""
}

func Admin(key string, next http.HandlerFunc) http.HandlerFunc {
	expected := sha256.Sum256([]byte(key))
	return func(w http.ResponseWriter, r *http.Request) {
		actual := sha256.Sum256([]byte(Bearer(r)))
		if subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			Error(w, http.StatusUnauthorized, "invalid bearer token")
			return
		}
		next(w, r)
	}
}

func Trace(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := events.Trace(r.Header.Get("X-Trace-ID"))
		w.Header().Set("X-Trace-ID", id)
		next.ServeHTTP(w, r.WithContext(logging.Context(r.Context(), id)))
	})
}

func Health(mux *http.ServeMux, ready func(context.Context) error) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		JSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			Error(w, http.StatusServiceUnavailable, "not ready")
			return
		}
		JSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
}
