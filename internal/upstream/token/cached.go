package token

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

const (
	cacheSkew        = 30 * time.Second // Token serves the cached value until ExpiresAt − cacheSkew
	minUsableLife    = 2 * time.Minute  // a fetched token with less life left is a failure
	refreshLead      = 5 * time.Minute  // see refreshDeadline
	refreshLatest    = 60 * time.Second // see refreshDeadline
	fetchTimeout     = 10 * time.Second
	firstBackoff     = time.Second
	maxBackoff       = time.Minute
	minInvalidateAge = 60 * time.Second
	invalidateEvery  = time.Minute
)

// Options configures a Cached. Nil Now, After and Logger default to time.Now,
// time.After and slog.Default().
type Options struct {
	Name   string // "<provider>/<label>", used only in logs
	Now    func() time.Time
	After  func(time.Duration) <-chan time.Time
	Logger *slog.Logger
}

// Cached hands out a Fetcher's token, refreshing it ahead of expiry in Run and
// on demand in Token. Concurrent fetches are coalesced into one, which runs
// detached from any caller's context.
type Cached struct {
	f     Fetcher
	name  string
	now   func() time.Time
	after func(time.Duration) <-chan time.Time
	log   *slog.Logger
	wake  chan struct{} // nudges Run after an honoured Invalidate

	mu             sync.Mutex
	tok            Token
	issuedAt       time.Time
	refreshAt      time.Time
	lastErr        error
	backoff        time.Duration
	nextAttempt    time.Time
	inflight       *fetchCall
	lastInvalidate time.Time
	freshLogged    bool // "fresh token rejected" already logged for the cached token
}

// fetchCall is one shared fetch. tok and err are set before done is closed.
type fetchCall struct {
	done chan struct{}
	tok  Token
	err  error
}

// NewCached returns a cache over f. It fetches nothing until Token or Run
// asks; start Run once per cache to refresh ahead of expiry.
func NewCached(f Fetcher, o Options) *Cached {
	c := &Cached{f: f, name: o.Name, now: o.Now, after: o.After, log: o.Logger, wake: make(chan struct{}, 1)}
	if c.now == nil {
		c.now = time.Now
	}
	if c.after == nil {
		c.after = time.After
	}
	if c.log == nil {
		c.log = slog.Default()
	}
	return c
}

// Token returns the cached token, or joins or starts a fetch when there is
// none. While a failed fetch is backing off it returns that fetch's error
// without trying again. If ctx ends first, the error wraps ctx.Err(); the
// shared fetch carries on for the other callers.
func (c *Cached) Token(ctx context.Context) (Token, error) {
	c.mu.Lock()
	now := c.now()
	if c.tok.Value != "" && now.Before(c.tok.ExpiresAt.Add(-cacheSkew)) {
		tok := c.tok
		c.mu.Unlock()
		return tok, nil
	}
	if c.lastErr != nil && now.Before(c.nextAttempt) {
		err := c.lastErr
		c.mu.Unlock()
		return Token{}, err
	}
	joined := c.inflight != nil // someone else started the fetch we wait on
	waitStart := now
	call := c.startLocked(ctx, true)
	c.mu.Unlock()

	select {
	case <-call.done:
		if joined {
			c.log.Info("waited on token fetch", "name", c.name, "duration", c.now().Sub(waitStart))
		}
		return call.tok, call.err
	case <-ctx.Done():
		return Token{}, fmt.Errorf("waiting for token: %w", ctx.Err())
	}
}

// Invalidate drops the cached token after the upstream rejected it. It is
// ignored when tok is not the cached value, when the token is younger than
// 60 s, or when another invalidate was honoured less than a minute ago.
func (c *Cached) Invalidate(tok string) {
	c.mu.Lock()
	if tok == "" || tok != c.tok.Value {
		c.mu.Unlock()
		return
	}
	now := c.now()
	age := now.Sub(c.issuedAt)
	if age < minInvalidateAge {
		logIt := !c.freshLogged // once per cached token, not at request rate
		c.freshLogged = true
		c.mu.Unlock()
		if logIt {
			c.log.Warn("fresh token rejected", "name", c.name, "age", age)
		}
		return
	}
	if !c.lastInvalidate.IsZero() && now.Sub(c.lastInvalidate) < invalidateEvery {
		c.mu.Unlock()
		return
	}
	c.lastInvalidate = now
	c.tok, c.issuedAt, c.refreshAt, c.freshLogged = Token{}, time.Time{}, time.Time{}, false
	c.lastErr, c.backoff, c.nextAttempt = nil, 0, time.Time{}
	c.mu.Unlock()

	select {
	case c.wake <- struct{}{}:
	default:
	}
	c.log.Info("token invalidated", "name", c.name, "age", age)
}

// Run fetches a token at once (unless a usable one is already cached, in
// which case it waits for that token's refresh deadline), then refreshes it
// ahead of expiry and retries failures on the backoff schedule. It returns
// when ctx is done.
func (c *Cached) Run(ctx context.Context) {
	for ctx.Err() == nil {
		call, wait := c.plan(ctx)
		if call != nil {
			select {
			case <-call.done:
			case <-ctx.Done():
				return
			}
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-c.wake:
		case <-c.after(wait):
		}
	}
}

// plan joins or starts a fetch when one is due, or else says how long Run
// should sleep before looking again.
func (c *Cached) plan(ctx context.Context) (*fetchCall, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.inflight != nil {
		return c.inflight, 0
	}
	now := c.now()
	var due time.Time // zero: nothing cached and no failure yet, so fetch now
	switch {
	case c.lastErr != nil:
		due = c.nextAttempt
	case c.tok.Value != "":
		due = c.refreshAt
	}
	if due.After(now) {
		return nil, due.Sub(now)
	}
	return c.startLocked(ctx, false), 0
}

// startLocked returns the in-flight fetch, starting one if there is none.
// c.mu must be held.
func (c *Cached) startLocked(ctx context.Context, onRequestPath bool) *fetchCall {
	if c.inflight != nil {
		return c.inflight
	}
	call := &fetchCall{done: make(chan struct{})}
	c.inflight = call
	go c.fetch(context.WithoutCancel(ctx), call, onRequestPath)
	return call
}

func (c *Cached) fetch(base context.Context, call *fetchCall, onRequestPath bool) {
	ctx, cancel := context.WithTimeout(base, fetchTimeout)
	defer cancel()
	start := c.now()
	tok, err := c.f.Fetch(ctx)

	c.mu.Lock()
	now := c.now()
	if err == nil && (tok.Value == "" || tok.ExpiresAt.Sub(now) < minUsableLife) {
		err = &FetchError{Err: errUnusable}
	}
	if err != nil {
		c.backoff = min(max(2*c.backoff, firstBackoff), maxBackoff)
		c.lastErr, c.nextAttempt = err, now.Add(c.backoff)
		call.err = err
	} else {
		c.tok, c.issuedAt, c.refreshAt, c.freshLogged = tok, now, refreshDeadline(now, tok.ExpiresAt), false
		c.lastErr, c.backoff, c.nextAttempt = nil, 0, time.Time{}
		call.tok = tok
	}
	backoff := c.backoff
	c.inflight = nil
	c.mu.Unlock()
	defer close(call.done) // after logging, so a caller that got the result also sees its log line

	if err != nil {
		status := 0
		var fe *FetchError
		if errors.As(err, &fe) {
			status = fe.Status
		}
		c.log.Warn("token fetch failed", "name", c.name, "status", status, "backoff", backoff, "error", err)
		return
	}
	c.log.Info("token fetched", "name", c.name, "lifetime", tok.ExpiresAt.Sub(now))
	if onRequestPath {
		c.log.Info("token fetched on request path", "name", c.name, "duration", now.Sub(start))
	}
}

// refreshDeadline is min(max(exp − 5 min, issued + 0.8 × lifetime), exp − 60 s):
// long-lived tokens refresh 5 min early, short ones at 80 % of their life,
// and none later than a minute before expiry.
func refreshDeadline(issued, exp time.Time) time.Time {
	at := exp.Add(-refreshLead)
	if late := issued.Add(exp.Sub(issued) * 4 / 5); late.After(at) {
		at = late
	}
	if latest := exp.Add(-refreshLatest); at.After(latest) {
		at = latest
	}
	return at
}
