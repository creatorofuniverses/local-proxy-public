//go:build portable

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/portable"
	"local-proxy/internal/portable/pgembed"
	"local-proxy/internal/store"
)

const (
	// attachPoll and attachTimeout bound the wait of a CLI command for an
	// instance that holds the lock but has not written its record yet.
	attachPoll    = 200 * time.Millisecond
	attachTimeout = 30 * time.Second
)

// withDatabase runs fn against the home's Postgres: the running instance's
// when one holds the lock, otherwise a temporary one started (and migrated)
// for fn alone and stopped afterwards.
func withDatabase(ctx context.Context, home portable.Home, fn func(ctx context.Context, dsn string) error) error {
	return withHomeDatabase(ctx, home, true, fn)
}

// withHomeDatabase is withDatabase; with mayStart false it only attaches,
// and a free lock (no instance) is an error.
func withHomeDatabase(ctx context.Context, home portable.Home, mayStart bool, fn func(ctx context.Context, dsn string) error) error {
	if err := refuseExternalDatabase(home); err != nil {
		return err
	}
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil {
		return fmt.Errorf("portable: lock %s: %w", home.LockPath(), err)
	}
	if !ok {
		return attachRunning(ctx, home, fn)
	}
	defer lock.Unlock()
	if !mayStart {
		return errors.New("portable: no instance is running on this home")
	}
	return withTemporaryPostgres(ctx, home, func(ctx context.Context, dsn string) error {
		if err := migrate(ctx, dsn); err != nil {
			return err
		}
		return fn(ctx, dsn)
	})
}

// withTemporaryPostgres starts the home's Postgres for fn alone and stops it
// afterwards. The caller holds the instance lock; nothing is migrated.
func withTemporaryPostgres(ctx context.Context, home portable.Home, fn func(ctx context.Context, dsn string) error) error {
	port, err := pgWantPort()
	if err != nil {
		return err
	}
	pgLog, err := pgStartLog(home)
	if err != nil {
		return err
	}
	defer pgLog.Close()
	srv, err := pgembed.Start(ctx, home, port, pgLog)
	if err != nil {
		return err
	}
	defer func() {
		if err := srv.Stop(); err != nil {
			slog.Error("portable: stop temporary postgres", "error", err)
		}
	}()
	return fn(ctx, srv.DSN())
}

// attachRunning waits for the lock holder's instance record to be live with
// a Postgres port, then runs fn on that Postgres.
func attachRunning(ctx context.Context, home portable.Home, fn func(ctx context.Context, dsn string) error) error {
	deadline := time.Now().Add(attachTimeout)
	tick := time.NewTicker(attachPoll)
	defer tick.Stop()
	for {
		in, err := portable.ReadInstance(home.InstancePath())
		if err == nil && in.Live(home.Dir) && in.PGPort != 0 {
			dsn, err := pgembed.ConnectInfo(home, in.PGPort)
			if err != nil {
				return err
			}
			return fn(ctx, dsn)
		}
		if time.Now().After(deadline) {
			return errors.New("instance is locked but not ready")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// migrate applies the schema migrations to dsn.
func migrate(ctx context.Context, dsn string) error {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("portable: connect: %w", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("portable: migrate: %w", err)
	}
	return nil
}

func isHelpArg(a string) bool { return a == "-h" || a == "--help" || a == "help" }

// refuseDatabaseURLFlag keeps a portable command on the home's database.
func refuseDatabaseURLFlag(args []string) error {
	for _, a := range args {
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if strings.HasPrefix(a, "-") && name == "database-url" {
			return errors.New("portable: --database-url is not allowed: the portable build uses its embedded Postgres")
		}
	}
	return nil
}

// portableKeys is 'proxy keys' with the home's DSN after the subcommand name.
func portableKeys(ctx context.Context, home portable.Home, args []string) error {
	if len(args) == 0 {
		return runKeys(ctx, args)
	}
	switch args[0] {
	case "issue", "list", "revoke", "rotate":
	default: // help or an unknown subcommand: no database needed
		return runKeys(ctx, args)
	}
	if err := refuseDatabaseURLFlag(args); err != nil {
		return err
	}
	return withDatabase(ctx, home, func(ctx context.Context, dsn string) error {
		withDSN := append([]string{args[0], "--database-url", dsn}, args[1:]...)
		return runKeys(ctx, withDSN)
	})
}

// portableExport is 'proxy export' with the home's DSN in front.
func portableExport(ctx context.Context, home portable.Home, args []string) error {
	if len(args) > 0 && isHelpArg(args[0]) {
		return runExportCmd(ctx, args)
	}
	if err := refuseDatabaseURLFlag(args); err != nil {
		return err
	}
	return withDatabase(ctx, home, func(ctx context.Context, dsn string) error {
		return runExportCmd(ctx, append([]string{"--database-url", dsn}, args...))
	})
}

// portableDump is 'proxy dump' on the home's database: the running
// instance's, which keeps serving, or a temporary one.
func portableDump(ctx context.Context, home portable.Home, args []string) error {
	if err := refuseDatabaseURLFlag(args); err != nil {
		return err
	}
	o, err := parseDumpArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	return withDatabase(ctx, home, func(ctx context.Context, dsn string) error {
		return dumpToFile(ctx, dsn, o)
	})
}

// portableRestore is 'proxy restore' into the home's own Postgres, started
// under the instance lock without serving and without migrating (the
// target must be empty). A running instance is refused.
func portableRestore(ctx context.Context, home portable.Home, args []string) error {
	if err := refuseDatabaseURLFlag(args); err != nil {
		return err
	}
	o, err := parseRestoreArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if _, err := os.Stat(o.in); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	if err := refuseExternalDatabase(home); err != nil {
		return err
	}
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil {
		return fmt.Errorf("portable: lock %s: %w", home.LockPath(), err)
	}
	if !ok {
		return errors.New("restore: an instance is running on this home: stop the instance before restoring into this home")
	}
	defer lock.Unlock()
	return withTemporaryPostgres(ctx, home, func(ctx context.Context, dsn string) error {
		return restoreFromFile(ctx, dsn, o.in)
	})
}

// portableEnrich is 'proxy enrich' on the home's config and database. As
// serve's child (LP_PORTABLE_CHILD=enrich) it only attaches to its parent's
// instance and exits once that parent is gone.
func portableEnrich(ctx context.Context, home portable.Home, args []string) error {
	child := os.Getenv("LP_PORTABLE_CHILD") == "enrich"
	if child && os.Getppid() == 1 {
		return errors.New("enrich: parent serve is gone")
	}
	if len(args) > 0 && isHelpArg(args[0]) {
		fmt.Print(enrichUsage)
		return nil
	}
	for _, a := range args {
		name, _, _ := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if strings.HasPrefix(a, "-") && name == "config" {
			return errors.New("enrich: --config is the home's config.yaml in portable mode")
		}
	}
	opts, err := parseEnrichOptions(append([]string{"--config", home.ConfigPath()}, args...), time.Now())
	if err != nil {
		return err
	}
	cfg, err := portablePrepare(home)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	if child {
		go portable.WatchParent(ctx, cancel)
	}
	return withHomeDatabase(ctx, home, !child, func(ctx context.Context, dsn string) error {
		cfg.DatabaseURL = dsn
		return runEnrich(ctx, opts, cfg)
	})
}

// portableDB runs only the home's Postgres in the foreground: it prints the
// DSN on one line and stops Postgres on SIGINT/SIGTERM.
func portableDB(ctx context.Context, home portable.Home, args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("db: unexpected arguments: %v", args)
	}
	if err := refuseExternalDatabase(home); err != nil {
		return err
	}
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil {
		return fmt.Errorf("portable: lock %s: %w", home.LockPath(), err)
	}
	if !ok {
		return errors.New("another instance is running on this home")
	}
	defer lock.Unlock()
	port, err := pgWantPort()
	if err != nil {
		return err
	}
	pgLog, err := pgStartLog(home)
	if err != nil {
		return err
	}
	defer pgLog.Close()
	srv, err := pgembed.Start(ctx, home, port, pgLog)
	if err != nil {
		return err
	}
	fmt.Println(srv.DSN())
	<-ctx.Done()
	return srv.Stop()
}

// portableReport is 'proxy report' on the home's database, with this host's
// name and the home's events-fallback file in the report.
func portableReport(ctx context.Context, home portable.Home, args []string) error {
	if len(args) > 0 && isHelpArg(args[0]) {
		return runReportCmd(ctx, args)
	}
	if err := refuseDatabaseURLFlag(args); err != nil {
		return err
	}
	o, err := parseReportArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	return withDatabase(ctx, home, func(ctx context.Context, dsn string) error {
		o.dsn = dsn
		return writeReport(ctx, o, host, fallbackPath(home), true)
	})
}
