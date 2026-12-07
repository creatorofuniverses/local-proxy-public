package keys

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"
)

var (
	ErrMalformed          = errors.New("keys: malformed key")
	ErrUnknown            = errors.New("keys: unknown key")
	ErrRevoked            = errors.New("keys: revoked key")
	ErrExpired            = errors.New("keys: expired key")
	ErrProviderNotAllowed = errors.New("keys: provider not allowed for this key")
	ErrUnavailable        = errors.New("keys: key store unavailable")
)

// Source is what the Resolver consumes to look up keys that are not
// already cached. *Repo satisfies it: Get returns (nil, nil) for a key
// that genuinely does not exist, and a non-nil error only when the store
// itself is unreachable.
type Source interface {
	Get(ctx context.Context, keyid string) (*Key, error)
}

type cached struct {
	key       *Key
	refreshed time.Time
}

// Resolver validates a presented key on the hot path of every proxied
// request. It caches successful lookups for ttl to keep the store off the
// hot path, and — critically — keeps serving a previously-seen key for up
// to staleFor after ttl expires if the store becomes unreachable, so a
// database blip degrades cache freshness rather than availability. An
// unknown keyid encountered while the store is unreachable is reported as
// ErrUnavailable, never ErrUnknown: a caller must never be told their
// credential is bad when the real problem is an infrastructure outage.
type Resolver struct {
	src      Source
	ttl      time.Duration
	staleFor time.Duration

	mu    sync.RWMutex
	cache map[string]cached
}

func NewResolver(src Source, ttl, staleFor time.Duration) *Resolver {
	return &Resolver{src: src, ttl: ttl, staleFor: staleFor, cache: map[string]cached{}}
}

// Invalidate evicts keyid from the cache. It is called by the pg_notify
// listener (Task 17) when a key is revoked, so the next Resolve for that
// keyid re-checks the store instead of serving a stale cache entry for up
// to ttl. It is best-effort by design: the TTL is the correctness
// backstop, so a missed or lost notification only costs at most one TTL's
// worth of staleness, never an inconsistent result.
func (r *Resolver) Invalidate(keyid string) {
	r.mu.Lock()
	delete(r.cache, keyid)
	r.mu.Unlock()
}

// Resolve validates a presented key against provider and returns the
// underlying Key record on success. Errors are one of ErrMalformed,
// ErrUnknown, ErrRevoked, ErrExpired, ErrProviderNotAllowed or
// ErrUnavailable — Task 12 maps these to HTTP statuses, so the
// distinctions must stay exact.
func (r *Resolver) Resolve(ctx context.Context, presented, provider string) (*Key, error) {
	keyid, secret, ok := Parse(presented)
	if !ok {
		return nil, ErrMalformed
	}

	k, err := r.lookup(ctx, keyid)
	if err != nil {
		return nil, err
	}

	// Constant-time comparison, and a wrong secret for a known keyid must
	// return the same ErrUnknown as a keyid that does not exist at all —
	// otherwise an attacker could distinguish "this keyid exists" from
	// "it does not" by the error returned.
	if subtle.ConstantTimeCompare(k.SecretSHA256, HashSecret(secret)) != 1 {
		return nil, ErrUnknown
	}
	if k.RevokedAt != nil {
		return nil, ErrRevoked
	}
	if k.ExpiresAt != nil && k.ExpiresAt.Before(time.Now()) {
		return nil, ErrExpired
	}
	if len(k.Providers) > 0 && !slices.Contains(k.Providers, provider) {
		return nil, ErrProviderNotAllowed
	}
	return k, nil
}

// lookup returns the Key for keyid, consulting the cache first and falling
// back to the source once ttl has elapsed. If the source errors (store
// unreachable) it serves a cached entry up to staleFor old before finally
// reporting ErrUnavailable.
func (r *Resolver) lookup(ctx context.Context, keyid string) (*Key, error) {
	now := time.Now()
	r.mu.RLock()
	entry, hit := r.cache[keyid]
	r.mu.RUnlock()

	if hit && now.Sub(entry.refreshed) < r.ttl {
		return entry.key, nil
	}

	k, err := r.src.Get(ctx, keyid)
	if err != nil {
		// stale-while-error: the store is unreachable, but we have seen
		// this key before within staleFor — keep serving it rather than
		// failing the request outright.
		if hit && now.Sub(entry.refreshed) < r.staleFor {
			slog.Warn("keys: serving stale cache entry, key store unreachable",
				"keyid", keyid, "stale_for", now.Sub(entry.refreshed), "error", err)
			return entry.key, nil
		}
		return nil, ErrUnavailable
	}
	if k == nil {
		return nil, ErrUnknown
	}

	r.mu.Lock()
	r.cache[keyid] = cached{key: k, refreshed: now}
	r.mu.Unlock()
	return k, nil
}
