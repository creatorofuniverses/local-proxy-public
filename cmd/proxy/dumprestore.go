package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/dump"
)

const dumpUsage = `usage: proxy dump --out FILE [--host NAME] [--database-url URL]

Writes every application table (calls, keys, enrichment, health) to FILE as
one tar.gz archive, read from a single snapshot while the proxy keeps
writing. The archive holds key hashes only: no provider keys, no .env.

  --out FILE           the archive to write (required)
  --host NAME          source name recorded in the archive (default: hostname)
  --database-url URL   postgres connection string (default: $DATABASE_URL)
`

const restoreUsage = `usage: proxy restore --in FILE [--database-url URL]

Loads an archive written by 'proxy dump' into an empty database, in one
transaction: a failure leaves the database empty. A database that was
already migrated is refused.

  --in FILE            the archive to read (required)
  --database-url URL   postgres connection string (default: $DATABASE_URL)
`

type dumpOptions struct{ dbURL, out, host string }

// parseDumpArgs parses 'proxy dump' flags; help is flag.ErrHelp.
func parseDumpArgs(args []string) (dumpOptions, error) {
	fs := flag.NewFlagSet("dump", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(fs.Output(), dumpUsage) }
	var o dumpOptions
	fs.StringVar(&o.out, "out", "", "archive to write")
	fs.StringVar(&o.host, "host", "", "source name recorded in the archive")
	fs.StringVar(&o.dbURL, "database-url", "", "postgres connection string")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 {
		return o, fmt.Errorf("dump: unexpected arguments: %v", fs.Args())
	}
	if o.out == "" {
		return o, errors.New("dump: --out is required")
	}
	if o.host == "" {
		h, err := os.Hostname()
		if err != nil {
			return o, fmt.Errorf("dump: hostname: %w (pass --host)", err)
		}
		o.host = h
	}
	return o, nil
}

type restoreOptions struct{ dbURL, in string }

// parseRestoreArgs parses 'proxy restore' flags; help is flag.ErrHelp.
func parseRestoreArgs(args []string) (restoreOptions, error) {
	fs := flag.NewFlagSet("restore", flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(fs.Output(), restoreUsage) }
	var o restoreOptions
	fs.StringVar(&o.in, "in", "", "archive to read")
	fs.StringVar(&o.dbURL, "database-url", "", "postgres connection string")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() != 0 {
		return o, fmt.Errorf("restore: unexpected arguments: %v", fs.Args())
	}
	if o.in == "" {
		return o, errors.New("restore: --in is required")
	}
	return o, nil
}

// databaseURL is flagValue, else $DATABASE_URL, as export resolves it.
func databaseURL(flagValue string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v, nil
	}
	return "", errors.New("no database URL: pass --database-url or set DATABASE_URL")
}

func runDumpCmd(ctx context.Context, args []string) error {
	o, err := parseDumpArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	url, err := databaseURL(o.dbURL)
	if err != nil {
		return err
	}
	return dumpToFile(ctx, url, o)
}

func runRestoreCmd(ctx context.Context, args []string) error {
	o, err := parseRestoreArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	url, err := databaseURL(o.dbURL)
	if err != nil {
		return err
	}
	return restoreFromFile(ctx, url, o.in)
}

// dumpToFile dumps dsn's database to o.out. The archive is written next to
// it under a temporary name and renamed into place only once complete, so a
// failed dump never leaves a file that looks like an archive.
func dumpToFile(ctx context.Context, dsn string, o dumpOptions) error {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("dump: connect: %w", err)
	}
	defer pool.Close()

	tmp := o.out + ".partial"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("dump: %w", err)
	}
	m, err := dump.Dump(ctx, pool, f, o.host)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(tmp, o.out)
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	fmt.Fprintf(os.Stderr, "dump: %s: %s\n", o.out, describe(m))
	return nil
}

// restoreFromFile restores the archive at in into dsn's database.
func restoreFromFile(ctx context.Context, dsn, in string) error {
	f, err := os.Open(in)
	if err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	defer f.Close()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("restore: connect: %w", err)
	}
	defer pool.Close()
	m, err := dump.Restore(ctx, pool, f)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "restore: %s: %s\n", in, describe(m))
	return nil
}

// describe is one line about an archive: source, time and row counts.
func describe(m dump.Manifest) string {
	var rows int64
	for _, t := range m.Tables {
		rows += t.Rows
	}
	return fmt.Sprintf("host %s, taken %s, %d tables, %d rows, schema %s",
		m.Host, m.CreatedAt.Format(time.RFC3339), len(m.Tables), rows, m.Migrations[len(m.Migrations)-1])
}
