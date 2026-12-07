package keys

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// listenerRetryDelay bounds how quickly a dropped LISTEN connection is
// retried, so a persistently unreachable database does not spin the retry
// loop.
const listenerRetryDelay = 2 * time.Second

// StartInvalidationListener holds a LISTEN keys_changed connection and
// evicts r's cache for the notified keyid whenever Repo.Revoke or
// Repo.Rotate fires pg_notify (Task 8). It reconnects on any failure —
// dropped connection, database restart, temporary outage — instead of
// giving up: pg_notify is deliberately best-effort (see Repo.Revoke), so
// the Resolver's 5-second TTL is the correctness backstop. A permanently
// dead listener must only ever degrade revocation latency to "up to one
// TTL", never to "never happens", which is exactly why this keeps retrying
// for as long as ctx is alive rather than returning an error after one
// failed attempt.
func StartInvalidationListener(ctx context.Context, pool *pgxpool.Pool, r *Resolver) error {
	go func() {
		for {
			if err := listenOnce(ctx, pool, r); err != nil {
				if ctx.Err() != nil {
					return
				}
				slog.Warn("keys: invalidation listener dropped, retrying", "error", err)
				select {
				case <-ctx.Done():
					return
				case <-time.After(listenerRetryDelay):
				}
			}
		}
	}()
	return nil
}

// listenOnce acquires one connection, issues LISTEN keys_changed, and
// blocks invalidating r for each notification until the connection fails
// or ctx is cancelled.
func listenOnce(ctx context.Context, pool *pgxpool.Pool, r *Resolver) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "LISTEN keys_changed"); err != nil {
		return err
	}
	for {
		n, err := conn.Conn().WaitForNotification(ctx)
		if err != nil {
			return err
		}
		r.Invalidate(n.Payload)
	}
}
