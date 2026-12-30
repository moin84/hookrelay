package broker

import (
	"context"
	"log/slog"
	"time"

	"hookrelay/internal/platform/store"
	"hookrelay/pkg/metrics"
)

func Outbox(ctx context.Context, db store.Store, address string) {
	publisher := &Publisher{Address: address}
	defer publisher.Close()
	for ctx.Err() == nil {
		route, err := db.PublishOne(ctx, publisher.Publish)
		switch {
		case err != nil:
			if ctx.Err() == nil {
				slog.Warn("outbox publish deferred", "error", err)
				sleep(ctx, time.Second)
			}
		case route == "":
			sleep(ctx, 200*time.Millisecond)
		default:
			metrics.Published.WithLabelValues(route).Inc()
		}
	}
}
