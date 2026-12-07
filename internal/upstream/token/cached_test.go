package token

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeClock is a manual clock. After records each request; the test fires the
// returned channel itself.
type fakeClock struct {
	mu     sync.Mutex
	t      time.Time
	afters chan afterCall
}

type afterCall struct {
	d  time.Duration
	ch chan time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{
		t:      time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC),
		afters: make(chan afterCall, 64),
	}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

func (c *fakeClock) Advance(d time.Duration) { c.Set(c.Now().Add(d)) }

func (c *fakeClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	c.afters <- afterCall{d: d, ch: ch}
	return ch
}

// nextAfter waits for Run to ask for a timer, which it does only once the
// previous fetch has completed.
func (c *fakeClock) nextAfter(t *testing.T) afterCall {
	t.Helper()
	select {
	case a := <-c.afters:
		return a
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not ask After for a timer")
		return afterCall{}
	}
}

type step struct {
	tok   Token
	err   error
	block chan struct{}
}

// fakeFetcher replays scripted results and counts calls.
type fakeFetcher struct {
	mu      sync.Mutex
	steps   []step
	calls   int
	ctxErrs []error
	started chan struct{}
}

func newFakeFetcher() *fakeFetcher { return &fakeFetcher{started: make(chan struct{}, 64)} }

func (f *fakeFetcher) push(s ...step) {
	f.mu.Lock()
	f.steps = append(f.steps, s...)
	f.mu.Unlock()
}

func (f *fakeFetcher) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakeFetcher) CtxErrs() []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]error(nil), f.ctxErrs...)
}

func (f *fakeFetcher) Fetch(ctx context.Context) (Token, error) {
	f.mu.Lock()
	f.calls++
	s := step{err: errors.New("fake: no scripted result")}
	if len(f.steps) > 0 {
		s, f.steps = f.steps[0], f.steps[1:]
	}
	f.mu.Unlock()
	select {
	case f.started <- struct{}{}:
	default:
	}
	if s.block != nil {
		select {
		case <-s.block:
		case <-ctx.Done():
		}
	}
	f.mu.Lock()
	f.ctxErrs = append(f.ctxErrs, ctx.Err())
	f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Token{}, &FetchError{Err: err}
	}
	return s.tok, s.err
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func newTestCached(t *testing.T) (*Cached, *fakeClock, *fakeFetcher, *syncBuffer) {
	t.Helper()
	clk, f, logs := newFakeClock(), newFakeFetcher(), &syncBuffer{}
	c := NewCached(f, Options{
		Name:   "gigachat/main",
		Now:    clk.Now,
		After:  clk.After,
		Logger: slog.New(slog.NewTextHandler(logs, nil)),
	})
	t.Cleanup(func() {
		if strings.Contains(logs.String(), "secret-") {
			t.Errorf("logs leak a token value:\n%s", logs)
		}
	})
	return c, clk, f, logs
}

func ok(value string, now time.Time, life time.Duration) step {
	return step{tok: Token{Value: value, ExpiresAt: now.Add(life)}}
}

func rejected() step { return step{err: &FetchError{Status: 401}} }

// startRun runs c.Run until the test ends and checks that it returns.
func startRun(t *testing.T, c *Cached) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run did not return after cancel")
		}
	})
	return cancel
}

func mustToken(t *testing.T, c *Cached, want string) {
	t.Helper()
	got, err := c.Token(context.Background())
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	if got.Value != want {
		t.Fatalf("Token = %q, want %q", got.Value, want)
	}
}

func wantCalls(t *testing.T, f *fakeFetcher, want int) {
	t.Helper()
	if got := f.Calls(); got != want {
		t.Fatalf("fetches = %d, want %d", got, want)
	}
}

func TestCachedReusesTokenWithinLifetime(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	f.push(ok("secret-tok-1", clk.Now(), 30*time.Minute))

	mustToken(t, c, "secret-tok-1")
	mustToken(t, c, "secret-tok-1")
	clk.Advance(20 * time.Minute)
	mustToken(t, c, "secret-tok-1")
	wantCalls(t, f, 1)

	out := logs.String()
	for _, want := range []string{`msg="token fetched"`, "name=gigachat/main", "lifetime=30m0s", `msg="token fetched on request path"`, "duration="} {
		if !strings.Contains(out, want) {
			t.Errorf("logs miss %q:\n%s", want, out)
		}
	}
}

func TestCachedRefetchesInsideSkew(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	start := clk.Now()
	f.push(ok("secret-tok-1", start, 30*time.Minute))
	mustToken(t, c, "secret-tok-1")

	exp := start.Add(30 * time.Minute)
	clk.Set(exp.Add(-31 * time.Second))
	mustToken(t, c, "secret-tok-1")
	wantCalls(t, f, 1)

	clk.Set(exp.Add(-29 * time.Second))
	f.push(ok("secret-tok-2", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-2")
	wantCalls(t, f, 2)
}

func TestCachedRejectsUnusableResult(t *testing.T) {
	cases := []struct {
		name string
		tok  func(now time.Time) Token
	}{
		{"90s of life", func(now time.Time) Token { return Token{Value: "secret-short", ExpiresAt: now.Add(90 * time.Second)} }},
		{"empty response", func(time.Time) Token { return Token{} }},
		{"empty value", func(now time.Time) Token { return Token{ExpiresAt: now.Add(30 * time.Minute)} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, clk, f, _ := newTestCached(t)
			f.push(step{tok: tc.tok(clk.Now())})

			_, err := c.Token(context.Background())
			var fe *FetchError
			if !errors.As(err, &fe) || fe.Error() != "token endpoint: unusable token" {
				t.Fatalf("err = %v, want FetchError unusable token", err)
			}
			if IsRejected(err) {
				t.Fatalf("IsRejected(%v) = true", err)
			}
			if strings.Contains(err.Error(), "secret-") || strings.Contains(err.Error(), "<nil>") {
				t.Fatalf("err text = %q", err)
			}
			wantCalls(t, f, 1)

			if _, err := c.Token(context.Background()); err == nil {
				t.Fatal("second Token succeeded, want fast failure")
			}
			wantCalls(t, f, 1)
		})
	}
}

func TestCachedCoalescesConcurrentFetches(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	release := make(chan struct{})
	s := ok("secret-tok-1", clk.Now(), 30*time.Minute)
	s.block = release
	f.push(s)

	const n = 50
	var ready, done sync.WaitGroup
	ready.Add(n)
	done.Add(n)
	got := make(chan string, n)
	for range n {
		go func() {
			defer done.Done()
			ready.Done()
			tok, err := c.Token(context.Background())
			if err != nil {
				t.Errorf("Token: %v", err)
			}
			got <- tok.Value
		}()
	}
	<-f.started
	ready.Wait()
	time.Sleep(5 * time.Millisecond) // let the callers reach the shared fetch
	close(release)
	done.Wait()
	close(got)

	for v := range got {
		if v != "secret-tok-1" {
			t.Fatalf("Token = %q", v)
		}
	}
	wantCalls(t, f, 1)
}

func TestCallerCancelDoesNotCancelSharedFetch(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	release := make(chan struct{})
	s := ok("secret-tok-1", clk.Now(), 30*time.Minute)
	s.block = release
	f.push(s)

	ctxA, cancelA := context.WithCancel(context.Background())
	errA := make(chan error, 1)
	go func() {
		_, err := c.Token(ctxA)
		errA <- err
	}()
	<-f.started

	type result struct {
		tok Token
		err error
	}
	resB := make(chan result, 1)
	go func() {
		tok, err := c.Token(context.Background())
		resB <- result{tok, err}
	}()

	cancelA()
	if err := <-errA; !errors.Is(err, context.Canceled) {
		t.Fatalf("caller A err = %v, want context.Canceled", err)
	}
	time.Sleep(5 * time.Millisecond) // let B reach the shared fetch
	close(release)

	b := <-resB
	if b.err != nil || b.tok.Value != "secret-tok-1" {
		t.Fatalf("caller B = %q, %v", b.tok.Value, b.err)
	}
	wantCalls(t, f, 1)
	if errs := f.CtxErrs(); errs[0] != nil {
		t.Fatalf("shared fetch ctx was cancelled: %v", errs[0])
	}
}

func TestCachedFailsFastDuringBackoff(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	f.push(rejected())
	if _, err := c.Token(context.Background()); !IsRejected(err) {
		t.Fatalf("err = %v, want rejected", err)
	}
	wantCalls(t, f, 1)

	backoffs := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
	for i, b := range backoffs {
		b *= time.Second
		clk.Advance(b - time.Millisecond)
		if _, err := c.Token(context.Background()); !IsRejected(err) {
			t.Fatalf("backoff %v: fast err = %v, want rejected", b, err)
		}
		wantCalls(t, f, i+1)

		clk.Advance(time.Millisecond)
		f.push(rejected())
		if _, err := c.Token(context.Background()); !IsRejected(err) {
			t.Fatalf("backoff %v: err = %v, want rejected", b, err)
		}
		wantCalls(t, f, i+2)
	}

	out := logs.String()
	for _, want := range []string{`msg="token fetch failed" name=gigachat/main status=401 backoff=1s error="token endpoint: status 401"`, "backoff=1m0s"} {
		if !strings.Contains(out, want) {
			t.Errorf("logs miss %q:\n%s", want, out)
		}
	}
}

func TestCachedRecoversAfterStartupFailure(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	f.push(step{err: &FetchError{Status: 500}})
	startRun(t, c)

	a := clk.nextAfter(t)
	if a.d != time.Second {
		t.Fatalf("backoff timer = %v, want 1s", a.d)
	}
	if _, err := c.Token(context.Background()); err == nil {
		t.Fatal("Token during startup backoff succeeded")
	}

	clk.Advance(time.Second)
	f.push(ok("secret-tok-1", clk.Now(), 30*time.Minute))
	a.ch <- clk.Now()
	clk.nextAfter(t) // the refresh timer: the second fetch has completed

	mustToken(t, c, "secret-tok-1")
	wantCalls(t, f, 2)
	if strings.Contains(logs.String(), "on request path") {
		t.Fatalf("a request-path fetch happened:\n%s", logs)
	}
}

func TestRunRefreshesAhead(t *testing.T) {
	cases := []struct {
		life, refresh time.Duration
	}{
		{30 * time.Minute, 25 * time.Minute}, // max(25 min, 24 min)
		{10 * time.Minute, 8 * time.Minute},  // max(5 min, 8 min)
		{2 * time.Minute, 60 * time.Second},  // capped at ExpiresAt − 60 s
	}
	for _, tc := range cases {
		t.Run(tc.life.String(), func(t *testing.T) {
			c, clk, f, _ := newTestCached(t)
			f.push(ok("secret-tok-1", clk.Now(), tc.life))
			startRun(t, c)

			a := clk.nextAfter(t)
			if a.d != tc.refresh {
				t.Fatalf("refresh timer = %v, want %v", a.d, tc.refresh)
			}
			clk.Advance(tc.refresh)
			f.push(ok("secret-tok-2", clk.Now(), tc.life))
			a.ch <- clk.Now()

			if a2 := clk.nextAfter(t); a2.d != tc.refresh {
				t.Fatalf("second refresh timer = %v, want %v", a2.d, tc.refresh)
			}
			wantCalls(t, f, 2)
			mustToken(t, c, "secret-tok-2")
			wantCalls(t, f, 2)
		})
	}
}

func TestInvalidateBounds(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	t0 := clk.Now()
	f.push(ok("secret-tok-1", t0, 30*time.Minute))
	mustToken(t, c, "secret-tok-1")

	// A value that is not the cached one is ignored; so is a token 30 s old,
	// and that rejection is logged.
	clk.Set(t0.Add(30 * time.Second))
	c.Invalidate("secret-stale")
	c.Invalidate("secret-tok-1")
	mustToken(t, c, "secret-tok-1")
	wantCalls(t, f, 1)
	if !strings.Contains(logs.String(), `msg="fresh token rejected" name=gigachat/main age=30s`) {
		t.Fatalf("logs miss fresh token rejected:\n%s", logs)
	}

	// At 61 s it is honoured and the next Token fetches.
	clk.Set(t0.Add(61 * time.Second))
	c.Invalidate("secret-tok-1")
	clk.Set(t0) // the wall clock steps back, so the next token looks old sooner
	f.push(ok("secret-tok-2", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-2")
	wantCalls(t, f, 2)

	// tok-2 is 120 s old but the last honoured invalidate was 59 s ago: the
	// once-per-minute bound alone ignores it. (On a steady clock the age bound
	// already implies it.)
	clk.Set(t0.Add(120 * time.Second))
	c.Invalidate("secret-tok-2")
	mustToken(t, c, "secret-tok-2")
	wantCalls(t, f, 2)

	clk.Set(t0.Add(122 * time.Second))
	c.Invalidate("secret-tok-2")
	f.push(ok("secret-tok-3", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-3")
	wantCalls(t, f, 3)
}

func TestFreshTokenRejectedLoggedOncePerToken(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	t0 := clk.Now()
	f.push(ok("secret-tok-1", t0, 30*time.Minute))
	mustToken(t, c, "secret-tok-1")
	count := func() int { return strings.Count(logs.String(), `msg="fresh token rejected"`) }

	clk.Set(t0.Add(30 * time.Second))
	c.Invalidate("secret-tok-1")
	clk.Set(t0.Add(40 * time.Second))
	c.Invalidate("secret-tok-1")
	if n := count(); n != 1 {
		t.Fatalf("fresh token rejected logged %d times for one token, want 1:\n%s", n, logs)
	}

	// A new token gets its own log line.
	clk.Set(t0.Add(61 * time.Second))
	c.Invalidate("secret-tok-1")
	f.push(ok("secret-tok-2", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-2")
	clk.Advance(10 * time.Second)
	c.Invalidate("secret-tok-2")
	c.Invalidate("secret-tok-2")
	if n := count(); n != 2 {
		t.Fatalf("fresh token rejected logged %d times for two tokens, want 2:\n%s", n, logs)
	}
}

func TestInvalidateClearsFailureState(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	t0 := clk.Now()
	f.push(ok("secret-tok-1", t0, 30*time.Minute))
	mustToken(t, c, "secret-tok-1")

	// Inside the skew the refetch fails, so the cache is in backoff.
	clk.Set(t0.Add(30*time.Minute - 29*time.Second))
	f.push(step{err: &FetchError{Status: 503}})
	if _, err := c.Token(context.Background()); err == nil {
		t.Fatal("Token succeeded, want failure")
	}
	wantCalls(t, f, 2)

	c.Invalidate("secret-tok-1")
	f.push(ok("secret-tok-2", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-2")
	wantCalls(t, f, 3)
}

func TestInvalidateWakesRun(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	f.push(ok("secret-tok-1", clk.Now(), 30*time.Minute))
	startRun(t, c)
	if a := clk.nextAfter(t); a.d != 25*time.Minute {
		t.Fatalf("refresh timer = %v", a.d)
	}

	clk.Advance(61 * time.Second)
	f.push(ok("secret-tok-2", clk.Now(), 30*time.Minute))
	c.Invalidate("secret-tok-1")
	clk.nextAfter(t) // Run refetched without its timer firing

	wantCalls(t, f, 2)
	mustToken(t, c, "secret-tok-2")
	wantCalls(t, f, 2)
}

func TestRunStopsOnContextCancel(t *testing.T) {
	waitReturn := func(t *testing.T, done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Run did not return within 1s of cancel")
		}
	}

	t.Run("during fetch", func(t *testing.T) {
		c, clk, f, _ := newTestCached(t)
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		s := ok("secret-tok-1", clk.Now(), 30*time.Minute)
		s.block = release
		f.push(s)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { c.Run(ctx); close(done) }()
		<-f.started
		cancel()
		waitReturn(t, done)
	})

	t.Run("while sleeping", func(t *testing.T) {
		c, clk, f, _ := newTestCached(t)
		f.push(ok("secret-tok-1", clk.Now(), 30*time.Minute))

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { c.Run(ctx); close(done) }()
		clk.nextAfter(t)
		cancel()
		waitReturn(t, done)
	})
}

func TestCachedUnusableWhenExpiresAtAbsent(t *testing.T) {
	c, clk, f, _ := newTestCached(t)
	f.push(step{tok: Token{Value: "secret-noexp"}}) // 2xx without expires_at

	_, err := c.Token(context.Background())
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Error() != "token endpoint: unusable token" {
		t.Fatalf("err = %v, want FetchError unusable token", err)
	}
	if IsRejected(err) {
		t.Fatalf("IsRejected(%v) = true", err)
	}
	wantCalls(t, f, 1)
	clk.Advance(100 * time.Millisecond)
	if _, err := c.Token(context.Background()); err == nil {
		t.Fatal("second Token succeeded, want fail-fast")
	}
	wantCalls(t, f, 1)
}

func TestTokenLogsWaitOnJoinedFetch(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	release := make(chan struct{})
	s := ok("secret-tok-1", clk.Now(), 30*time.Minute)
	s.block = release
	f.push(s)

	startRun(t, c) // Run starts the fetch
	<-f.started
	done := make(chan struct{})
	go func() {
		defer close(done)
		mustToken(t, c, "secret-tok-1")
	}()
	time.Sleep(10 * time.Millisecond) // let the caller join the fetch
	close(release)
	<-done

	out := logs.String()
	if !strings.Contains(out, "waited on token fetch") {
		t.Errorf("joined caller's wait not logged:\n%s", out)
	}
	if strings.Contains(out, "on request path") {
		t.Errorf("fetch started by Run logged as request path:\n%s", out)
	}
}

func TestTokenStarterDoesNotLogWaitedTwice(t *testing.T) {
	c, clk, f, logs := newTestCached(t)
	f.push(ok("secret-tok-1", clk.Now(), 30*time.Minute))
	mustToken(t, c, "secret-tok-1")
	out := logs.String()
	if !strings.Contains(out, "token fetched on request path") {
		t.Errorf("missing request-path log:\n%s", out)
	}
	if strings.Contains(out, "waited on token fetch") {
		t.Errorf("starter double-logged:\n%s", out)
	}
}
