package keys

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestStartInvalidationListenerInvalidatesOnRevoke is an integration test
// against the live database: it starts a real LISTEN keys_changed
// listener, primes the resolver's cache with a long TTL (so only the
// listener, not TTL expiry, can explain an observed change), revokes the
// key through Repo.Revoke (which fires pg_notify), and asserts the next
// Resolve sees the revocation promptly rather than only after the TTL
// would have expired on its own.
func TestStartInvalidationListenerInvalidatesOnRevoke(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)
	// TTL long enough that, absent the listener, the cache would still be
	// serving the pre-revoke entry when this test's deadline is reached.
	resolver := NewResolver(repo, time.Hour, time.Hour)

	full, k, err := Generate("listener-test", nil)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	listenCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := StartInvalidationListener(listenCtx, pool, resolver); err != nil {
		t.Fatalf("StartInvalidationListener: %v", err)
	}
	// Give the background goroutine time to acquire a connection and issue
	// LISTEN before we NOTIFY — Postgres only delivers a notification to
	// sessions already listening at the moment it fires, it does not queue
	// for late subscribers.
	time.Sleep(300 * time.Millisecond)

	if _, err := resolver.Resolve(ctx, full, ""); err != nil {
		t.Fatalf("priming Resolve: %v", err)
	}

	if err := repo.Revoke(ctx, k.KeyID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		_, lastErr = resolver.Resolve(ctx, full, "")
		if errors.Is(lastErr, ErrRevoked) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("resolver did not observe the revocation via the listener within 3s; last error: %v", lastErr)
}

// TestStartInvalidationListenerReconnectsAfterConnectionDrop pins that a
// dropped listener connection is retried rather than left dead: it forces
// the listening backend to be terminated (pg_terminate_backend), then
// checks a subsequent revoke still reaches the resolver — proving a fresh
// LISTEN was re-established.
func TestStartInvalidationListenerReconnectsAfterConnectionDrop(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)
	resolver := NewResolver(repo, time.Hour, time.Hour)

	full, k, err := Generate("listener-reconnect-test", nil)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	listenCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if err := StartInvalidationListener(listenCtx, pool, resolver); err != nil {
		t.Fatalf("StartInvalidationListener: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	// Terminate whatever backend(s) are sitting in LISTEN so the listener
	// goroutine has to notice the drop and reconnect. application_name
	// isn't set by pgx by default, so target by state instead: any idle
	// backend in this test database other than our own probe connection.
	if _, err := pool.Exec(ctx, `
		SELECT pg_terminate_backend(pid) FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'idle'
		  AND query = 'LISTEN keys_changed'`); err != nil {
		t.Fatalf("pg_terminate_backend: %v", err)
	}
	// Give the retry loop (listenerRetryDelay = 2s) time to reconnect.
	time.Sleep(3 * time.Second)

	if _, err := resolver.Resolve(ctx, full, ""); err != nil {
		t.Fatalf("priming Resolve after reconnect: %v", err)
	}
	if err := repo.Revoke(ctx, k.KeyID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		_, lastErr = resolver.Resolve(ctx, full, "")
		if errors.Is(lastErr, ErrRevoked) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("resolver did not observe the revocation after a forced reconnect within 3s; last error: %v", lastErr)
}
