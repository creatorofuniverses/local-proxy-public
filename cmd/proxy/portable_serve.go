//go:build portable

package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"local-proxy/internal/config"
	"local-proxy/internal/portable"
	"local-proxy/internal/portable/pgembed"
)

const (
	// pgWatchEvery is how often serve checks that its Postgres still runs.
	pgWatchEvery = 5 * time.Second
	// enrichStopGrace bounds the wait for the enrich child on shutdown;
	// after it the child is killed (its claims are leases, ADR-0002).
	enrichStopGrace = 10 * time.Second
)

// portableServe runs Postgres, the proxy and the enrich child on home in the
// foreground until SIGINT/SIGTERM or ctx is cancelled. Postgres failing to
// start is an error; Postgres dying later is restarted while the proxy keeps
// forwarding.
func portableServe(ctx context.Context, home portable.Home) error {
	ready := takeReadyFD()
	defer ready.close()

	// Signals are caught from the start: a SIGTERM while Postgres starts or
	// migrations run must stop the detached postmaster, not kill this
	// process and leave the postmaster behind with the lock released.
	ctx, stopSignals := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil {
		return fmt.Errorf("portable serve: lock %s: %w", home.LockPath(), err)
	}
	if !ok {
		return errors.New("another instance is running on this home")
	}
	defer lock.Unlock()

	cfg, err := portablePrepare(home)
	if err != nil {
		return err
	}
	port, err := pgWantPort()
	if err != nil {
		return err
	}
	pgLog, err := pgStartLog(home)
	if err != nil {
		return err
	}
	defer pgLog.Close()
	// pgembed.Start stops a server it started when it fails or ctx ends
	// before it returns (pg_ctl start and the database check run on ctx).
	srv, err := pgembed.Start(ctx, home, port, pgLog)
	if err != nil {
		if ctx.Err() != nil {
			return errors.New("portable serve: interrupted while postgres was starting")
		}
		return fmt.Errorf("portable serve: postgres did not start: %w", err)
	}

	runErr := runPortableInstance(ctx, home, cfg, srv, ready)
	if err := srv.Stop(); err != nil {
		// A Restart that shutdown interrupted leaves nothing to stop: not
		// a failure of a clean shutdown. Unknown liveness counts as a
		// failure.
		if alive, aerr := srv.Alive(); alive || aerr != nil {
			slog.Error("portable serve: stop postgres", "error", err, "status_error", aerr)
			if runErr == nil {
				runErr = err
			}
		} else {
			slog.Warn("portable serve: postgres was already down at shutdown", "error", err)
		}
	}
	if err := os.Remove(home.InstancePath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		slog.Warn("portable serve: remove instance record", "error", err)
	}
	return runErr
}

// runPortableInstance runs everything that needs the started Postgres: the
// migrations, the instance record, the Postgres watcher, the supervised
// enrich child and serve itself. When ctx ends (SIGINT/SIGTERM) it stops the
// supervision and the enrich child before serve shuts HTTP down and drains.
func runPortableInstance(ctx context.Context, home portable.Home, cfg *config.Config, srv *pgembed.Server, ready *readyFD) error {
	if err := migrate(ctx, srv.DSN()); err != nil {
		if ctx.Err() != nil {
			return errors.New("portable serve: interrupted while migrating")
		}
		return fmt.Errorf("portable serve: %w", err)
	}
	cfg.DatabaseURL = srv.DSN()

	state, err := newInstanceState(home, srv.Port(), cfg.Listen)
	if err != nil {
		return err
	}
	defer state.close()

	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("portable serve: locate executable: %w", err)
	}
	// An *os.File, not a wrapper: exec hands the fd to the child directly,
	// so no copying goroutine (and no pipe a grandchild could hold) exists.
	proxyLog, err := openAppend(home.ProxyLog())
	if err != nil {
		return err
	}
	defer proxyLog.Close()

	// Supervision and the Postgres watcher run on bgCtx, serve on serveCtx;
	// shutdown cancels them in the order the spec mandates.
	bgCtx, stopBackground := context.WithCancel(context.Background())
	defer stopBackground()
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	var bg sync.WaitGroup

	bg.Add(1)
	go func() {
		defer bg.Done()
		watchPostgres(bgCtx, srv, state, pgWatchEvery)
	}()

	var childMu sync.Mutex
	var child *portable.Child
	// The worker refuses a config buildAdapters rejects, so the same check
	// decides here: a child that cannot run would only crash-loop.
	if _, _, err := buildAdapters(cfg, &http.Client{}); err != nil {
		slog.Info("portable serve: route enrichment disabled; no enrich child", "reason", err)
		state.update(func(in *portable.Instance) {
			in.EnrichDisabled = true
			in.EnrichDisabledReason = err.Error()
		})
	} else {
		argv := []string{exe, "portable", "--home", home.Dir, "enrich"}
		env := enrichChildEnv()
		startEnrich := func() (*portable.Child, error) {
			c, err := portable.StartChild(argv, env, proxyLog)
			if err == nil {
				childMu.Lock()
				child = c
				childMu.Unlock()
			}
			return c, err
		}
		bg.Add(1)
		go func() {
			defer bg.Done()
			portable.Supervise(bgCtx, "enrich", startEnrich, &portable.Backoff{Min: time.Second, Max: time.Minute},
				func(pid int) {
					state.update(func(in *portable.Instance) { in.EnrichPID = pid })
				},
				func(err error) {
					slog.Warn("portable serve: enrich child exited; restarting it", "error", err)
					state.update(func(in *portable.Instance) {
						in.EnrichPID = 0
						in.EnrichRestarts++
					})
				})
		}()
	}

	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			stopBackground()
			bg.Wait()
			childMu.Lock()
			c := child
			childMu.Unlock()
			if err := portable.StopChild(c, enrichStopGrace); err != nil {
				slog.Warn("portable serve: stop enrich child", "error", err)
			}
			cancelServe()
		})
	}
	served := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			shutdown()
		case <-served:
		}
	}()

	err = serve(serveCtx, cfg, serveHooks{OnListening: func(addr string) {
		state.update(func(in *portable.Instance) { in.Listen = addr })
		ready.send(addr)
	}})
	close(served)
	shutdown()
	return err
}

// watchedPostgres is what watchPostgres needs of a *pgembed.Server.
type watchedPostgres interface {
	Alive() (bool, error)
	Restart(ctx context.Context) error
	Port() int
}

// watchPostgres restarts Postgres, on the same port, whenever it is found
// dead, retrying with backoff; the proxy keeps forwarding meanwhile. A check
// that cannot tell (pg_ctl failed to run, say for lack of memory or file
// descriptors) is logged and skipped: only a server known to be down is
// restarted.
func watchPostgres(ctx context.Context, srv watchedPostgres, state *instanceState, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		alive, err := srv.Alive()
		if err != nil {
			slog.Warn("portable serve: cannot tell whether postgres runs; not restarting it", "error", err)
			continue
		}
		if alive {
			continue
		}
		slog.Warn("portable serve: postgres is down; restarting it")
		state.update(func(in *portable.Instance) { in.DBUp = false })
		b := portable.Backoff{Min: time.Second, Max: time.Minute}
		for {
			err := srv.Restart(ctx)
			if err == nil {
				break
			}
			if ctx.Err() != nil {
				return
			}
			slog.Warn("portable serve: postgres restart failed", "error", err)
			t := time.NewTimer(b.Next())
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		slog.Info("portable serve: postgres restarted", "port", srv.Port())
		state.update(func(in *portable.Instance) {
			in.DBUp = true
			in.PGRestarts++
			in.PGPort = srv.Port()
		})
	}
}

// enrichChildEnv is the current environment (with the .env applied) marked
// for the enrich child, without serve's readiness fd.
func enrichChildEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "LP_READY_FD=") || strings.HasPrefix(kv, "LP_PORTABLE_CHILD=") {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "LP_PORTABLE_CHILD=enrich")
}

// instanceState is the live instance record; every change is written to
// run/instance.json at once.
type instanceState struct {
	mu     sync.Mutex
	path   string
	in     portable.Instance
	closed bool
}

func newInstanceState(home portable.Home, pgPort int, listen string) (*instanceState, error) {
	pid := os.Getpid()
	start, err := portable.ProcStartTime(pid)
	if err != nil {
		return nil, fmt.Errorf("portable serve: own start time: %w", err)
	}
	s := &instanceState{path: home.InstancePath(), in: portable.Instance{
		Home: home.Dir, ServePID: pid, ServeStart: start, PGPort: pgPort,
		Listen: listen, Version: buildVersion(), StartedAt: time.Now().UTC(), DBUp: true,
	}}
	if err := portable.WriteInstance(s.path, s.in); err != nil {
		return nil, fmt.Errorf("portable serve: write %s: %w", s.path, err)
	}
	return s, nil
}

func (s *instanceState) update(fn func(*portable.Instance)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	fn(&s.in)
	if err := portable.WriteInstance(s.path, s.in); err != nil {
		slog.Warn("portable serve: write instance record", "error", err)
	}
}

// close stops further writes, so the record cannot reappear once removed.
func (s *instanceState) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
}

// readyFD is the readiness pipe 'start' passes as LP_READY_FD (fd 3): serve
// writes one "ready <addr>" line to it once listening, then closes it.
type readyFD struct {
	f    *os.File
	once sync.Once
}

// takeReadyFD adopts the fd named by LP_READY_FD, marking it close-on-exec
// so the enrich child does not hold the pipe open.
func takeReadyFD() *readyFD {
	v := os.Getenv("LP_READY_FD")
	if v == "" {
		return nil
	}
	fd, err := strconv.Atoi(v)
	if err != nil || fd < 3 {
		slog.Warn("portable serve: ignoring LP_READY_FD", "value", v)
		return nil
	}
	syscall.CloseOnExec(fd)
	return &readyFD{f: os.NewFile(uintptr(fd), "ready")}
}

func (r *readyFD) send(addr string) {
	if r == nil {
		return
	}
	r.once.Do(func() {
		if _, err := fmt.Fprintf(r.f, "ready %s\n", addr); err != nil {
			slog.Warn("portable serve: write readiness", "error", err)
		}
		r.f.Close()
	})
}

func (r *readyFD) close() {
	if r == nil {
		return
	}
	r.once.Do(func() { r.f.Close() })
}
