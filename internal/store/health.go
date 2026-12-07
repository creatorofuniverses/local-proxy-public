package store

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// healthWriteTimeout bounds a single proxy_health insert.
const healthWriteTimeout = 5 * time.Second

// RecordHealth inserts one snapshot row of droppedTotal (store.Async's
// dropped-events counter — see Async.Dropped) and fallbackTotal (store.
// Async's fallback-file-append counter — see Async.FallbackWritten) into
// proxy_health, stamped with the current time.
func RecordHealth(ctx context.Context, pool *pgxpool.Pool, droppedTotal, fallbackTotal int64) error {
	ctx, cancel := context.WithTimeout(ctx, healthWriteTimeout)
	defer cancel()
	_, err := pool.Exec(ctx,
		`INSERT INTO proxy_health (ts, dropped_events_total, fallback_events_total) VALUES (now(), $1, $2)`,
		droppedTotal, fallbackTotal)
	return err
}

// StartHealthRecorder writes dropped()'s and fallbackWritten()'s current
// values into proxy_health once every `every`, until ctx is cancelled.
// This is what makes those two counters — otherwise visible only in
// process memory (Async.Dropped / Async.FallbackWritten) and in warning
// logs — queryable by the Grafana dashboard
// (deploy/grafana/dashboards/reliability.json). It is deliberately
// best-effort: a failed write is logged and retried on the next tick,
// never blocking the caller or competing with the request hot path or the
// event writer for a database connection.
func StartHealthRecorder(ctx context.Context, pool *pgxpool.Pool, dropped, fallbackWritten func() int64, every time.Duration) {
	go func() {
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := RecordHealth(ctx, pool, dropped(), fallbackWritten()); err != nil {
					slog.Warn("store: failed to record proxy_health", "error", err)
				}
			}
		}
	}()
}
