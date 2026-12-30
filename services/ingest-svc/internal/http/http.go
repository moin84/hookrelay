package ingesthttp

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5/pgconn"
	"hookrelay/internal/platform/store"
	"hookrelay/pkg/httpx"
	"hookrelay/pkg/logging"
	"hookrelay/pkg/metrics"
	"hookrelay/services/ingest-svc/internal/service"
)

func Register(mux *http.ServeMux, ingest service.Ingest, maxBody int64) {
	mux.HandleFunc("POST /v1/events", func(w http.ResponseWriter, r *http.Request) {
		key := httpx.Bearer(r)
		if key == "" {
			unauthorized(w)
			return
		}
		var req *service.Request
		if !httpx.Decode(w, r, maxBody, &req) {
			return
		}
		if req == nil {
			httpx.Error(w, http.StatusBadRequest, "invalid event")
			return
		}
		created, err := ingest.Accept(r.Context(), *req, key, logging.Trace(r.Context()))
		var dbErr *pgconn.PgError
		switch {
		case errors.Is(err, service.ErrInvalid):
			httpx.Error(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, store.ErrUnauthorized):
			unauthorized(w)
		case errors.Is(err, store.ErrConflict):
			httpx.Error(w, http.StatusConflict, "event_id already used with different content")
		case errors.As(err, &dbErr) && (dbErr.Code == "22P02" || dbErr.Code == "22P05" || dbErr.Code == "22003"):
			httpx.Error(w, http.StatusBadRequest, "payload cannot be stored as JSON")
		case err != nil:
			httpx.Internal(w, r, err)
		default:
			outcome := "duplicate"
			if created {
				outcome = "created"
			}
			metrics.Ingest.WithLabelValues(outcome).Inc()
			httpx.JSON(w, http.StatusAccepted, map[string]string{"event_id": req.ID, "status": "queued"})
		}
	})
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	httpx.Error(w, http.StatusUnauthorized, "invalid tenant or API key")
}
