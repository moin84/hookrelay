package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	Ingest = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hookrelay_events_total", Help: "Accepted events by ingest outcome.",
	}, []string{"outcome"})
	Attempts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hookrelay_delivery_attempts_total", Help: "Committed delivery attempts by channel and outcome.",
	}, []string{"channel", "outcome"})
	Latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "hookrelay_delivery_duration_seconds", Help: "Duration of outbound delivery attempts.",
	}, []string{"channel"})
	Published = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "hookrelay_outbox_published_total", Help: "Outbox records published and committed.",
	}, []string{"route"})
)

func Register(mux *http.ServeMux) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(Ingest, Attempts, Latency, Published, prometheus.NewGoCollector(), prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
}
