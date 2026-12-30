package opshttp

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"hookrelay/internal/platform/store"
	"hookrelay/internal/platform/webhookurl"
	"hookrelay/pkg/events"
	"hookrelay/pkg/httpx"
	"hookrelay/pkg/logging"
	"hookrelay/services/ops-svc/internal/cursor"
)

const bodyLimit = 16 << 10

type API struct {
	Store     store.Store
	URLPolicy webhookurl.Policy
}

func (a API) Register(mux *http.ServeMux, key string) {
	mux.HandleFunc("POST /v1/tenants", httpx.Admin(key, a.tenant))
	mux.HandleFunc("PATCH /v1/tenants/{id}", httpx.Admin(key, a.setTenant))
	mux.HandleFunc("POST /v1/endpoints", httpx.Admin(key, a.endpoint))
	mux.HandleFunc("PATCH /v1/endpoints/{id}", httpx.Admin(key, a.setEndpoint))
	mux.HandleFunc("POST /v1/endpoints/{id}/rotate-secret", httpx.Admin(key, a.rotate(false)))
	mux.HandleFunc("POST /v1/endpoints/{id}/promote-secret", httpx.Admin(key, a.rotate(true)))
	mux.HandleFunc("GET /v1/deliveries", httpx.Admin(key, a.deliveries))
	mux.HandleFunc("GET /v1/deliveries/{id}/attempts", httpx.Admin(key, a.attempts))
	mux.HandleFunc("POST /v1/deliveries/{id}/replay", httpx.Admin(key, a.replay))
}

func failure(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		httpx.Error(w, http.StatusNotFound, "resource not found")
	case errors.Is(err, store.ErrConflict):
		httpx.Error(w, http.StatusConflict, "delivery must be failed or in DLQ with an active tenant and endpoint")
	default:
		httpx.Internal(w, r, err)
	}
}

func (a API) tenant(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name string `json:"name"`
	}
	if !httpx.Decode(w, r, bodyLimit, &body) {
		return
	}
	name := strings.TrimSpace(body.Name)
	if name == "" || len(name) > 128 || strings.ContainsRune(name, 0) {
		httpx.Error(w, http.StatusBadRequest, "name must be 1 to 128 bytes")
		return
	}
	id, key, err := a.Store.CreateTenant(r.Context(), name)
	if err != nil {
		failure(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusCreated, map[string]string{"id": id, "api_key": key})
}

func (a API) setTenant(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Status string `json:"status"`
	}
	if !httpx.Decode(w, r, bodyLimit, &body) {
		return
	}
	id := r.PathValue("id")
	if !events.UUID(id) || !activeOrPaused(body.Status) {
		httpx.Error(w, http.StatusBadRequest, "invalid tenant ID or status")
		return
	}
	if err := a.Store.SetTenant(r.Context(), id, body.Status); err != nil {
		failure(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func validTypes(types []string) bool {
	if len(types) == 0 || len(types) > 100 {
		return false
	}
	for _, t := range types {
		if t != "*" && !events.Type(t) {
			return false
		}
	}
	return true
}

func (a API) endpoint(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Tenant string   `json:"tenant_id"`
		URL    string   `json:"url"`
		Types  []string `json:"subscribed_events"`
	}
	if !httpx.Decode(w, r, bodyLimit, &body) {
		return
	}
	if !events.UUID(body.Tenant) || !validTypes(body.Types) || a.URLPolicy.Validate(body.URL) != nil {
		httpx.Error(w, http.StatusBadRequest, "invalid tenant_id, url, or subscribed_events")
		return
	}
	id, secret, err := a.Store.CreateEndpoint(r.Context(), body.Tenant, body.URL, body.Types)
	if err != nil {
		failure(w, r, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.JSON(w, http.StatusCreated, map[string]string{"id": id, "signing_secret": secret})
}

func scope(w http.ResponseWriter, r *http.Request) (tenant, id string, ok bool) {
	tenant, id = r.URL.Query().Get("tenant_id"), r.PathValue("id")
	if !events.UUID(tenant) || (id != "" && !events.UUID(id)) {
		httpx.Error(w, http.StatusBadRequest, "invalid tenant_id or resource ID")
		return "", "", false
	}
	return strings.ToLower(tenant), strings.ToLower(id), true
}

func activeOrPaused(value string) bool { return value == "ACTIVE" || value == "PAUSED" }

func (a API) setEndpoint(w http.ResponseWriter, r *http.Request) {
	tenant, id, ok := scope(w, r)
	if !ok {
		return
	}
	var body struct {
		URL    *string  `json:"url"`
		Types  []string `json:"subscribed_events"`
		Status *string  `json:"status"`
	}
	if !httpx.Decode(w, r, bodyLimit, &body) {
		return
	}
	if (body.URL == nil && body.Types == nil && body.Status == nil) ||
		(body.URL != nil && a.URLPolicy.Validate(*body.URL) != nil) ||
		(body.Types != nil && !validTypes(body.Types)) || (body.Status != nil && !activeOrPaused(*body.Status)) {
		httpx.Error(w, http.StatusBadRequest, "invalid endpoint update")
		return
	}
	if err := a.Store.SetEndpoint(r.Context(), tenant, id, body.URL, body.Types, body.Status); err != nil {
		failure(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a API) rotate(promote bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant, id, ok := scope(w, r)
		if !ok {
			return
		}
		secret, err := a.Store.Rotate(r.Context(), tenant, id, promote)
		if err != nil {
			failure(w, r, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		field := "signing_secret_next"
		if promote {
			field = "signing_secret_current"
		}
		httpx.JSON(w, http.StatusOK, map[string]string{field: secret})
	}
}

type page[T any] struct {
	Items []T    `json:"items"`
	Next  string `json:"next_cursor"`
	More  bool   `json:"has_more"`
}

func pagination(w http.ResponseWriter, r *http.Request, scope string) (int, *time.Time, string, bool) {
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		var err error
		limit, err = strconv.Atoi(raw)
		if err != nil || limit < 1 || limit > 200 {
			httpx.Error(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return 0, nil, "", false
		}
	}
	if value := r.URL.Query().Get("cursor"); value != "" {
		p, err := cursor.Decode(value, scope)
		if err != nil {
			httpx.Error(w, http.StatusBadRequest, "invalid cursor")
			return 0, nil, "", false
		}
		return limit, &p.Time, p.ID, true
	}
	return limit, nil, "", true
}

func (a API) deliveries(w http.ResponseWriter, r *http.Request) {
	tenant, _, ok := scope(w, r)
	if !ok {
		return
	}
	channel, status := r.URL.Query().Get("channel"), r.URL.Query().Get("status")
	if (channel != "" && channel != events.Webhook && channel != events.Email) || !validStatus(status) {
		httpx.Error(w, http.StatusBadRequest, "invalid channel or status")
		return
	}
	key := strings.Join([]string{"deliveries", tenant, channel, status}, "/")
	limit, at, after, ok := pagination(w, r, key)
	if !ok {
		return
	}
	if at != nil && !events.UUID(after) {
		httpx.Error(w, http.StatusBadRequest, "invalid cursor")
		return
	}
	items, err := a.Store.Deliveries(r.Context(), tenant, channel, status, limit+1, at, after)
	if err != nil {
		failure(w, r, err)
		return
	}
	result := page[store.Delivery]{Items: items}
	if len(items) > limit {
		last := items[limit-1]
		result = page[store.Delivery]{items[:limit], cursor.Encode(last.CreatedAt, last.ID, key), true}
	}
	if result.Items == nil {
		result.Items = []store.Delivery{}
	}
	httpx.JSON(w, http.StatusOK, result)
}

func validStatus(status string) bool {
	switch status {
	case "", "PENDING", "RETRYING", "DELIVERED", "DLQ", "FAILED":
		return true
	default:
		return false
	}
}

func (a API) attempts(w http.ResponseWriter, r *http.Request) {
	tenant, id, ok := scope(w, r)
	if !ok {
		return
	}
	key := "attempts/" + tenant + "/" + id
	limit, at, after, ok := pagination(w, r, key)
	if !ok {
		return
	}
	var afterID int64
	if at != nil {
		var err error
		afterID, err = strconv.ParseInt(after, 10, 64)
		if err != nil || afterID < 1 {
			httpx.Error(w, http.StatusBadRequest, "invalid cursor")
			return
		}
	}
	items, err := a.Store.Attempts(r.Context(), tenant, id, limit+1, at, afterID)
	if err != nil {
		failure(w, r, err)
		return
	}
	result := page[store.Attempt]{Items: items}
	if len(items) > limit {
		last := items[limit-1]
		result = page[store.Attempt]{items[:limit], cursor.Encode(last.At, strconv.FormatInt(last.ID, 10), key), true}
	}
	if result.Items == nil {
		result.Items = []store.Attempt{}
	}
	httpx.JSON(w, http.StatusOK, result)
}

func (a API) replay(w http.ResponseWriter, r *http.Request) {
	tenant, id, ok := scope(w, r)
	if !ok {
		return
	}
	if err := a.Store.Replay(r.Context(), tenant, id, logging.Trace(r.Context())); err != nil {
		failure(w, r, err)
		return
	}
	httpx.JSON(w, http.StatusAccepted, map[string]string{"id": id, "status": "queued"})
}
