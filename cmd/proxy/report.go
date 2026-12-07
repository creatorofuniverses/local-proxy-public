package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/report"
	"local-proxy/internal/store"
)

const reportUsage = `usage: proxy report [flags]

  --database-url <url>  postgres connection string (default: $DATABASE_URL)
  --since <when>        window start (default: 7d). Accepts 2026-09-01,
                        RFC3339, or relative: 7d, 2h, 30m
  --until <when>        window end (default: now)
  --out <file>          write the HTML to a file (default: stdout)
  --expected <r,m,s>    exclude matching router, model and recorded HTTP status
                        from the operational rate (repeatable). Router and
                        model are exact and cannot contain commas. An empty
                        model matches an empty model.
                        Example: --expected deepseek,GigaChat-3-Lightning,404

Writes one self-contained HTML file (no external resources, readable on a
phone): calls per day, failures per 1000, latency, cost, provider-pin
compliance and data quality. The purchasing failure rate covers parsed
chat/messages calls within the request peek limit. The operational rate
covers every recorded call except the --expected ones. A failure is a recorded
HTTP 4xx/5xx or an outcome other than ok. Every table shows its sample size.
`

type reportOptions struct {
	dsn          string
	since, until time.Time
	out          string
	expected     []report.Expected
}

func parseReportArgs(args []string) (reportOptions, error) {
	fs := flag.NewFlagSet("report", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dbURL := fs.String("database-url", "", "")
	since := fs.String("since", "7d", "")
	until := fs.String("until", "now", "")
	out := fs.String("out", "", "")
	var expected []report.Expected
	fs.Func("expected", "", func(v string) error {
		e, err := parseExpected(v)
		if err == nil {
			expected = append(expected, e)
		}
		return err
	})
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Print(reportUsage)
		}
		return reportOptions{}, err
	}
	if fs.NArg() > 0 {
		return reportOptions{}, fmt.Errorf("report: unexpected arguments: %v", fs.Args())
	}
	now := time.Now().UTC()
	o := reportOptions{dsn: *dbURL, out: *out, expected: expected}
	var err error
	if o.since, err = store.ParseSince(*since, now); err != nil {
		return o, fmt.Errorf("report: --since: %w", err)
	}
	if o.until, err = store.ParseSince(*until, now); err != nil {
		return o, fmt.Errorf("report: --until: %w", err)
	}
	if !o.since.Before(o.until) {
		return o, errors.New("report: --since must be before --until")
	}
	return o, nil
}

// parseExpected parses one --expected value, ROUTER,MODEL,STATUS.
func parseExpected(v string) (report.Expected, error) {
	parts := strings.Split(v, ",")
	if len(parts) != 3 {
		return report.Expected{}, fmt.Errorf("want ROUTER,MODEL,STATUS, got %q", v)
	}
	router, model := parts[0], parts[1]
	if router == "" {
		return report.Expected{}, fmt.Errorf("%q: empty router", v)
	}
	status, err := strconv.Atoi(strings.TrimSpace(parts[2]))
	if err != nil || status < 100 || status > 599 {
		return report.Expected{}, fmt.Errorf("%q: status must be an HTTP status 100-599", v)
	}
	return report.Expected{Router: router, Model: model, Status: status}, nil
}

// runReportCmd is 'proxy report' against an external database.
func runReportCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(reportUsage)
		return nil
	}
	o, err := parseReportArgs(args)
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if o.dsn == "" {
		o.dsn = os.Getenv("DATABASE_URL")
	}
	if o.dsn == "" {
		return errors.New("no database URL: pass --database-url or set DATABASE_URL")
	}
	host, _ := os.Hostname()
	return writeReport(ctx, o, host, "", false)
}

// writeReport (migrate: apply migrations first) connects to o.dsn, collects
// the data and writes the HTML to o.out (or stdout). The file is written as
// <out>.partial once collection has worked and renamed into place only when
// complete, so a failed report never leaves a file that looks finished.
func writeReport(ctx context.Context, o reportOptions, host, fallbackPath string, migrate bool) error {
	pool, err := pgxpool.New(ctx, o.dsn)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()
	if migrate {
		// Only the portable home's own database: it may be fresh.
		if err := store.Migrate(ctx, pool); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	} else {
		// A read-only report never does DDL on someone else's database.
		pending, err := store.PendingMigrations(ctx, pool)
		if err != nil {
			return fmt.Errorf("report: check schema: %w", err)
		}
		if len(pending) > 0 {
			return fmt.Errorf("report: database schema is behind this binary (missing %s); start proxy serve once against it, then retry", pending[0])
		}
	}
	data, err := report.Collect(ctx, pool, report.Options{Since: o.since, Until: o.until, Host: host, FallbackPath: fallbackPath, Expected: o.expected})
	if err != nil {
		return fmt.Errorf("report: %w", err)
	}
	if o.out == "" {
		return report.Render(os.Stdout, data)
	}
	tmp := o.out + ".partial"
	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("create %s: %w", tmp, err)
	}
	err = report.Render(f, data)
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
	return nil
}
