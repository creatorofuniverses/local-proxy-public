package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/budget"
	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/proxy"
	"local-proxy/internal/store"
	"local-proxy/internal/upstream"
)

const (
	// keysTTL is the resolver's cache freshness window. It is also the
	// correctness backstop for key revocation: the pg_notify-driven
	// listener (keys.StartInvalidationListener) is best-effort by design,
	// so a lost or delayed notification must only ever cost up to one TTL's
	// worth of staleness, never a revocation that silently never happens.
	keysTTL = 5 * time.Second
	// keysStaleFor is how long the resolver keeps serving a previously-seen
	// key once the store becomes unreachable, so a database blip degrades
	// cache freshness rather than availability. The spec (section 8) is the
	// authority for this number — 15 minutes — and it must appear exactly
	// once in the codebase, here.
	keysStaleFor = 15 * time.Minute

	lastUsedFlushEvery = time.Minute
	healthRecordEvery  = time.Minute
	migrateRetryEvery  = 5 * time.Second

	shutdownTimeout = 10 * time.Second
	closeTimeout    = 5 * time.Second
)

const serveUsage = `usage: proxy serve --config <path>

Serves the pass-through proxy plus /healthz, /readyz and /metrics. Needs a
config file (see deploy/config.example.yaml); provider API keys are read
from the environment variables it names.
`

func runServeCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(serveUsage)
		return nil
	}
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to config.yaml (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return errors.New("serve: --config is required")
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serve(ctx, cfg, serveHooks{})
}

// serveHooks lets an embedding caller observe serve's lifecycle.
type serveHooks struct {
	// OnListening, if set, receives the bound address (useful with port 0)
	// once the listener is up and before requests are served.
	OnListening func(addr string)

	// beforeListen, if set, runs just before the HTTP listener is bound
	// (tests only).
	beforeListen func()
}

// serve wires every collaborator together and blocks until ctx is
// cancelled (or the listener itself fails). Section 8 of the spec requires
// the process to bind and serve even when Postgres is unreachable at
// startup: pgxpool.New below only parses the DSN and does not connect
// eagerly, migrations run in a retrying background goroutine instead of
// gating startup, and every DB-backed collaborator (the resolver, the
// event writer) already degrades to a safe failure mode on its own
// (ErrUnavailable -> 503, JSONL fallback) rather than erroring out here.
func serve(ctx context.Context, cfg *config.Config, hooks serveHooks) error {
	// Background goroutines below run on ctx; cancelling it on every return
	// keeps an early error from leaking them when serve is embedded.
	ctx, cancelBackground := context.WithCancel(ctx)
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		cancelBackground()
		// Only a malformed DSN reaches this branch (pgxpool.New does not
		// connect eagerly) — a genuine config error worth refusing to
		// start over, unlike an unreachable database.
		return fmt.Errorf("serve: database_url: %w", err)
	}
	// One deferred step, run after every later defer (the HTTP shutdown and
	// the flushes of last_used_at and the event queue, which still need the
	// pool): cancel the background goroutines first, so the invalidation
	// listener releases its LISTEN connection, then close the pool, which
	// waits for every acquired connection. In the other order an early
	// return (a listen address already taken) hangs in pool.Close.
	defer func() {
		cancelBackground()
		pool.Close()
	}()

	registry, err := upstream.NewRegistry(cfg)
	if err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	// Rotating-credential sources (auth: gigachat) fetch and refresh their
	// tokens in the background, so the first request rarely waits on OAuth.
	// ctx is cancelled on return, which stops them.
	registry.Start(ctx)

	repo := keys.NewRepo(pool)
	resolver := keys.NewResolver(repo, keysTTL, keysStaleFor)

	// Migrations touch the database, so — like everything else here — they
	// must not block startup. Until they (and the database) succeed, every
	// key lookup fails with keys.ErrUnavailable, which the handler already
	// maps to 503; normal 200/401 behaviour resumes on its own once this
	// goroutine's next attempt succeeds.
	go runMigrationsUntilReady(ctx, pool)

	if err := keys.StartInvalidationListener(ctx, pool, resolver); err != nil {
		return fmt.Errorf("serve: %w", err)
	}

	lastUsed := keys.NewLastUsedRecorder(pool, lastUsedFlushEvery)
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if err := lastUsed.Close(cctx); err != nil {
			slog.Warn("serve: last_used_at flush did not finish cleanly on shutdown", "error", err)
		}
	}()

	sink := store.NewPostgres(pool)
	async := store.NewAsync(sink, cfg.FallbackPath, cfg.QueueCapacity)
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
		defer cancel()
		if err := async.Close(cctx); err != nil {
			slog.Warn("serve: event queue did not drain cleanly on shutdown", "error", err)
		}
	}()

	store.StartHealthRecorder(ctx, pool, async.Dropped, async.FallbackWritten, healthRecordEvery)

	var budgetGate proxy.BudgetGate
	var extraMetrics []func(io.Writer)
	if len(cfg.Budgets) > 0 {
		tracker := budget.NewTracker(cfg.Budgets, budget.NewPGSnapshotter(pool), time.Now)
		go tracker.Run(ctx, budget.ReconcileEvery)
		budgetGate = tracker
		extraMetrics = append(extraMetrics, tracker.WriteMetrics)
	}

	handler := proxy.New(proxy.Deps{
		Registry: registry,
		Resolver: resolver,
		Writer:   &touchingWriter{next: async, lastUsed: lastUsed},
		Timeouts: cfg.Timeouts,
		Budget:   budgetGate,
	})

	mux := http.NewServeMux()
	// /healthz and /readyz are registered ahead of the catch-all proxy
	// handler so they answer without ever going through key resolution —
	// a caller checking health has no virtual key to present.
	health := proxy.HealthHandler(func() bool { return dbReachable(ctx, pool) })
	mux.Handle("/healthz", health)
	mux.Handle("/readyz", health)
	mux.Handle("/metrics", proxy.MetricsHandler(async.Dropped, async.FallbackWritten, extraMetrics...))
	mux.Handle("/", handler)

	if hooks.beforeListen != nil {
		hooks.beforeListen()
	}
	ln, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("serve: listen: %w", err)
	}
	server := &http.Server{Handler: mux}

	errCh := make(chan error, 1)
	slog.Info("serve: listening", "addr", ln.Addr().String())
	if hooks.OnListening != nil {
		hooks.OnListening(ln.Addr().String())
	}
	go func() {
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		slog.Info("serve: shutting down")
	case err := <-errCh:
		return err
	}

	sctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	return server.Shutdown(sctx)
}

// dbReachable is /readyz's only consumer: a bounded ping, never on the
// request hot path.
func dbReachable(parent context.Context, pool *pgxpool.Pool) bool {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	return pool.Ping(ctx) == nil
}

// runMigrationsUntilReady retries store.Migrate, bounded per attempt, until
// it succeeds or ctx is cancelled. It never blocks serve's caller: it is
// always started with `go`.
func runMigrationsUntilReady(ctx context.Context, pool *pgxpool.Pool) {
	for {
		mctx, cancel := context.WithTimeout(ctx, migrateRetryEvery)
		err := store.Migrate(mctx, pool)
		cancel()
		if err == nil {
			slog.Info("serve: migrations applied")
			return
		}
		slog.Warn("serve: migrations not applied yet, will retry", "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(migrateRetryEvery):
		}
	}
}

// touchingWriter wraps the primary event writer to also record a
// last_used_at touch for the resolved key on every write. This is the same
// per-request point the handler already uses to record telemetry (Task
// 12's handler calls Writer.Write exactly once per request that reached a
// router), so last_used_at tracking needs no separate hook into
// internal/proxy. Both delegate calls — LastUsedRecorder.Touch and
// Async.Write — are non-blocking, so this stays safe on the hot path.
type touchingWriter struct {
	next     store.Writer
	lastUsed *keys.LastUsedRecorder
}

func (w *touchingWriter) Write(ev event.CallEvent) {
	w.lastUsed.Touch(ev.KeyID)
	w.next.Write(ev)
}

var _ store.Writer = (*touchingWriter)(nil)
