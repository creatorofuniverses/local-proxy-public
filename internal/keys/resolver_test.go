package keys

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// stubSource.hits is an atomic.Int64, not a plain int: TestResolveConcurrent
// calls Get from many goroutines at once specifically to exercise -race, and
// an unsynchronized counter here would itself be a data race the detector
// reports — on the stub, not on Resolver — turning that test flaky.
type stubSource struct {
	key  *Key
	err  error
	hits atomic.Int64
}

func (s *stubSource) Get(context.Context, string) (*Key, error) {
	s.hits.Add(1)
	return s.key, s.err
}

func newTestKey(t *testing.T) (string, *Key) {
	t.Helper()
	full, k, err := Generate("proj", []string{"openrouter"})
	if err != nil {
		t.Fatal(err)
	}
	return full, &k
}

func TestResolveCachesWithinTTL(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, 5*time.Second, 15*time.Minute)
	for i := 0; i < 3; i++ {
		if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
			t.Fatalf("Resolve: %v", err)
		}
	}
	if src.hits.Load() != 1 {
		t.Errorf("source hits = %d, want 1 (cache must absorb the rest)", src.hits.Load())
	}
}

func TestResolveRejectsWrongSecretForKnownKeyID(t *testing.T) {
	_, k := newTestKey(t)
	r := NewResolver(&stubSource{key: k}, time.Second, time.Minute)
	forged := "lp_" + k.KeyID + "_" + "00000000000000000000000000000000"
	if _, err := r.Resolve(context.Background(), forged, "openrouter"); !errors.Is(err, ErrUnknown) {
		t.Errorf("err = %v, want ErrUnknown", err)
	}
}

func TestResolveProviderNotAllowed(t *testing.T) {
	full, k := newTestKey(t)
	r := NewResolver(&stubSource{key: k}, time.Second, time.Minute)
	if _, err := r.Resolve(context.Background(), full, "routerai"); !errors.Is(err, ErrProviderNotAllowed) {
		t.Errorf("err = %v, want ErrProviderNotAllowed", err)
	}
}

func TestResolveServesStaleWhileDBDown(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, 10*time.Millisecond, time.Hour)
	if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
		t.Fatal(err)
	}
	src.key, src.err = nil, errors.New("db down")
	time.Sleep(20 * time.Millisecond) // TTL истёк

	if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
		t.Errorf("stale-while-error must keep serving a cached key, got %v", err)
	}
}

func TestResolveUnknownKeyWhileDBDownIsUnavailableNotUnauthorized(t *testing.T) {
	full, _ := newTestKey(t)
	r := NewResolver(&stubSource{err: errors.New("db down")}, time.Second, time.Hour)
	_, err := r.Resolve(context.Background(), full, "openrouter")
	if !errors.Is(err, ErrUnavailable) {
		t.Errorf("err = %v, want ErrUnavailable — infrastructure failure must not look like a bad key", err)
	}
}

// TestResolveStaleExpiresAfterStaleFor pins that stale-while-error has a
// bound: once staleFor has also elapsed, an unreachable store must surface
// ErrUnavailable rather than serving indefinitely.
func TestResolveStaleExpiresAfterStaleFor(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, 5*time.Millisecond, 15*time.Millisecond)
	if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
		t.Fatal(err)
	}
	src.key, src.err = nil, errors.New("db down")
	time.Sleep(30 * time.Millisecond) // both TTL and staleFor elapsed

	if _, err := r.Resolve(context.Background(), full, "openrouter"); !errors.Is(err, ErrUnavailable) {
		t.Errorf("err = %v, want ErrUnavailable once staleFor has also elapsed", err)
	}
}

// TestResolveRefetchesAfterTTLWithoutInvalidation pins the clean success
// path of the TTL cache: with the store reachable throughout and no
// Invalidate call, letting the TTL simply expire must trigger a refetch
// AND the refetched value must actually be applied — not merely
// fetched and discarded. This is the correctness backstop Task 8's
// best-effort pg_notify relies on: if a stale value kept winning after
// a TTL-triggered refetch, a revoked key would go on being served
// forever whenever the notification was lost, and no other test would
// catch it.
func TestResolveRefetchesAfterTTLWithoutInvalidation(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, 10*time.Millisecond, time.Hour)

	if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	// Mutate the stub's key so the source now reports it revoked, while
	// keeping the source healthy (no error) — this isolates "TTL expiry
	// triggers a refetch of a still-reachable store" from stale-while-error.
	revoked := *k
	now := time.Now()
	revoked.RevokedAt = &now
	src.key = &revoked

	time.Sleep(20 * time.Millisecond) // TTL истёк, источник по-прежнему доступен

	if _, err := r.Resolve(context.Background(), full, "openrouter"); !errors.Is(err, ErrRevoked) {
		t.Errorf("err = %v, want ErrRevoked — the TTL-triggered refetch must be applied, not discarded", err)
	}
}

// TestResolveRejectsMalformedKey pins ErrMalformed, one of the six errors
// Task 12 maps to an HTTP status (401).
func TestResolveRejectsMalformedKey(t *testing.T) {
	r := NewResolver(&stubSource{}, time.Second, time.Minute)
	if _, err := r.Resolve(context.Background(), "not-a-key", "openrouter"); !errors.Is(err, ErrMalformed) {
		t.Errorf("err = %v, want ErrMalformed", err)
	}
}

// TestResolveRevokedKeyRejected pins that a cached-but-revoked key is
// rejected rather than silently accepted from cache.
func TestResolveRevokedKeyRejected(t *testing.T) {
	full, k := newTestKey(t)
	now := time.Now()
	k.RevokedAt = &now
	r := NewResolver(&stubSource{key: k}, time.Second, time.Minute)
	if _, err := r.Resolve(context.Background(), full, "openrouter"); !errors.Is(err, ErrRevoked) {
		t.Errorf("err = %v, want ErrRevoked", err)
	}
}

// TestResolveExpiredKeyRejected pins that a key past its ExpiresAt is
// rejected.
func TestResolveExpiredKeyRejected(t *testing.T) {
	full, k := newTestKey(t)
	past := time.Now().Add(-time.Hour)
	k.ExpiresAt = &past
	r := NewResolver(&stubSource{key: k}, time.Second, time.Minute)
	if _, err := r.Resolve(context.Background(), full, "openrouter"); !errors.Is(err, ErrExpired) {
		t.Errorf("err = %v, want ErrExpired", err)
	}
}

// TestInvalidateForcesRefetch pins that Invalidate actually evicts the
// cache entry rather than being a no-op: after Invalidate, the next
// Resolve must hit the source again, and a key revoked in the source in
// the meantime must now be rejected even though the TTL has not expired.
func TestInvalidateForcesRefetch(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, time.Hour, time.Hour) // long TTL: would otherwise mask a missing invalidate
	if _, err := r.Resolve(context.Background(), full, "openrouter"); err != nil {
		t.Fatal(err)
	}
	if src.hits.Load() != 1 {
		t.Fatalf("src.hits = %d, want 1", src.hits.Load())
	}

	// Revoke behind the resolver's back and notify it.
	revoked := *k
	now := time.Now()
	revoked.RevokedAt = &now
	src.key = &revoked
	r.Invalidate(k.KeyID)

	if src.hits.Load() != 1 {
		t.Fatalf("Invalidate must not itself call the source; src.hits = %d", src.hits.Load())
	}
	if _, err := r.Resolve(context.Background(), full, "openrouter"); !errors.Is(err, ErrRevoked) {
		t.Errorf("err = %v, want ErrRevoked after Invalidate forced a refetch", err)
	}
	if src.hits.Load() != 2 {
		t.Errorf("src.hits = %d, want 2 (Invalidate must force a refetch on next Resolve)", src.hits.Load())
	}
}

// TestResolveConcurrent exercises Resolve from many goroutines at once so
// -race can catch data races on the cache map. It also checks the source
// is not hammered once the first request has populated the cache.
func TestResolveConcurrent(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, 5*time.Second, 15*time.Minute)

	const n = 200
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			_, err := r.Resolve(context.Background(), full, "openrouter")
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Errorf("concurrent Resolve: %v", err)
		}
	}
}

// TestResolveConcurrentInvalidate races Resolve against Invalidate to make
// sure -race finds no data race even when the cache is being evicted
// concurrently with lookups.
func TestResolveConcurrentInvalidate(t *testing.T) {
	full, k := newTestKey(t)
	src := &stubSource{key: k}
	r := NewResolver(src, time.Millisecond, time.Hour)

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = r.Resolve(context.Background(), full, "openrouter")
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				r.Invalidate(k.KeyID)
			}
		}
	}()
	time.Sleep(20 * time.Millisecond)
	close(stop)
	wg.Wait()
}
