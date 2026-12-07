package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/config"
	"local-proxy/internal/enrich"
	"local-proxy/internal/store"
)

const enrichUsage = `usage: proxy enrich --config <path> [flags]

Runs asynchronous typed route lookups for OpenRouter, Polza.ai and AllTokens.
Default mode is a daemon. Operator modes:

  --once                         drain work currently due, then exit
  --once --backfill-since 180d  create eligible historical jobs, then drain
  --requeue-terminal --router <name> [--error-class schema] [--since 24h]
  --cleanup-orphans              delete bounded orphan enrichment rows and exit

Worker defaults: poll interval 1m, batch 100, concurrency 4, lookup timeout
10s, max 12 attempts per epoch, max epoch age 24h.
`

type enrichOptions struct {
	ConfigPath      string
	Once            bool
	BackfillSince   time.Time
	RequeueTerminal bool
	CleanupOrphans  bool
	Router          string
	ErrorClass      string
	Since           time.Time
	PollInterval    time.Duration
	BatchSize       int
	Concurrency     int
	LookupTimeout   time.Duration
	MaxAttempts     int
	MaxAge          time.Duration
}

func parseEnrichOptions(args []string, now time.Time) (enrichOptions, error) {
	var opts enrichOptions
	fs := flag.NewFlagSet("enrich", flag.ContinueOnError)
	fs.StringVar(&opts.ConfigPath, "config", "", "path to config.yaml (required)")
	fs.BoolVar(&opts.Once, "once", false, "drain currently due jobs and exit")
	backfillRaw := fs.String("backfill-since", "", "historical window, accepted only with --once")
	fs.BoolVar(&opts.RequeueTerminal, "requeue-terminal", false, "requeue matching terminal jobs and exit")
	fs.BoolVar(&opts.CleanupOrphans, "cleanup-orphans", false, "delete orphan enrichment rows and exit")
	fs.StringVar(&opts.Router, "router", "", "router for --requeue-terminal")
	fs.StringVar(&opts.ErrorClass, "error-class", "", "optional error class for --requeue-terminal")
	sinceRaw := fs.String("since", "", "optional recent window for --requeue-terminal")
	fs.DurationVar(&opts.PollInterval, "poll-interval", time.Minute, "daemon idle poll interval")
	fs.IntVar(&opts.BatchSize, "batch-size", 100, "database work quantum")
	fs.IntVar(&opts.Concurrency, "concurrency", 4, "maximum concurrent lookups")
	fs.DurationVar(&opts.LookupTimeout, "lookup-timeout", 10*time.Second, "per-lookup timeout")
	fs.IntVar(&opts.MaxAttempts, "max-attempts", 12, "maximum attempts per epoch")
	fs.DurationVar(&opts.MaxAge, "max-age", 24*time.Hour, "maximum retry epoch age")
	if err := fs.Parse(args); err != nil {
		return enrichOptions{}, err
	}
	if opts.ConfigPath == "" {
		return enrichOptions{}, errors.New("enrich: --config is required")
	}
	if fs.NArg() != 0 {
		return enrichOptions{}, fmt.Errorf("enrich: unexpected arguments: %v", fs.Args())
	}
	if opts.PollInterval <= 0 || opts.BatchSize <= 0 || opts.Concurrency <= 0 ||
		opts.LookupTimeout <= 0 || opts.MaxAttempts <= 0 || opts.MaxAge <= 0 {
		return enrichOptions{}, errors.New("enrich: durations, batch, concurrency and retry budgets must be positive")
	}
	if *backfillRaw != "" {
		if !opts.Once || opts.RequeueTerminal || opts.CleanupOrphans {
			return enrichOptions{}, errors.New("enrich: --backfill-since requires --once and no other operator mode")
		}
		parsed, err := store.ParseSince(*backfillRaw, now)
		if err != nil {
			return enrichOptions{}, fmt.Errorf("enrich: --backfill-since: %w", err)
		}
		opts.BackfillSince = parsed
	}
	if opts.RequeueTerminal {
		if opts.Once || opts.CleanupOrphans {
			return enrichOptions{}, errors.New("enrich: --requeue-terminal is a separate operator mode")
		}
		if opts.Router == "" {
			return enrichOptions{}, errors.New("enrich: --requeue-terminal requires --router")
		}
	} else if opts.Router != "" || opts.ErrorClass != "" || *sinceRaw != "" {
		return enrichOptions{}, errors.New("enrich: --router, --error-class and --since require --requeue-terminal")
	}
	if opts.CleanupOrphans && opts.Once {
		return enrichOptions{}, errors.New("enrich: --cleanup-orphans is already a one-shot mode")
	}
	if *sinceRaw != "" {
		parsed, err := store.ParseSince(*sinceRaw, now)
		if err != nil {
			return enrichOptions{}, fmt.Errorf("enrich: --since: %w", err)
		}
		opts.Since = parsed
	}
	return opts, nil
}

func runEnrichCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(enrichUsage)
		return nil
	}
	opts, err := parseEnrichOptions(args, time.Now())
	if err != nil {
		return err
	}
	cfg, err := config.Load(opts.ConfigPath)
	if err != nil {
		return fmt.Errorf("enrich: %w", err)
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runEnrich(ctx, opts, cfg)
}

// runEnrich runs the enrichment modes selected by opts against cfg's
// database. The caller owns signal handling.
func runEnrich(ctx context.Context, opts enrichOptions, cfg *config.Config) error {
	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("enrich: database_url: %w", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("enrich: migrate: %w", err)
	}
	repo := enrich.NewPostgresRepository(pool)

	if opts.CleanupOrphans {
		return drainOrphans(ctx, repo, opts.BatchSize)
	}
	if opts.RequeueTerminal {
		count, err := repo.RequeueTerminal(ctx, enrich.RequeueFilter{
			Router: opts.Router, ErrorClass: enrich.ErrorClass(opts.ErrorClass), Since: opts.Since,
		})
		if err != nil {
			return fmt.Errorf("enrich: requeue: %w", err)
		}
		slog.Info("route enrichment terminal jobs requeued", "router", opts.Router,
			"error_class", opts.ErrorClass, "count", count)
		return nil
	}

	adapters, routers, err := buildAdapters(cfg, &http.Client{})
	if err != nil {
		return err
	}
	if !opts.BackfillSince.IsZero() {
		for {
			count, err := repo.Backfill(ctx, routers, opts.BackfillSince, opts.BatchSize)
			if err != nil {
				return fmt.Errorf("enrich: backfill: %w", err)
			}
			if count < opts.BatchSize {
				break
			}
		}
	}
	worker, err := enrich.NewWorker(repo, adapters, enrich.WorkerConfig{
		PollInterval: opts.PollInterval, BatchSize: opts.BatchSize,
		Concurrency: opts.Concurrency, LookupTimeout: opts.LookupTimeout,
		MaxAttempts: opts.MaxAttempts, MaxAge: opts.MaxAge,
	}, slog.Default())
	if err != nil {
		return fmt.Errorf("enrich: %w", err)
	}
	if err := worker.Run(ctx, opts.Once); err != nil {
		return fmt.Errorf("enrich: worker: %w", err)
	}
	return nil
}

func drainOrphans(ctx context.Context, repo enrich.Repository, batchSize int) error {
	for {
		count, err := repo.DeleteOrphans(ctx, batchSize)
		if err != nil {
			return fmt.Errorf("enrich: cleanup orphans: %w", err)
		}
		if count < int64(batchSize) {
			return nil
		}
	}
}

// buildAdapters creates one lookup adapter per pooled key of every
// enrichment-capable provider, lookup-only keys included (ADR-0004), and
// returns the distinct routers they cover.
func buildAdapters(cfg *config.Config, client *http.Client) (map[enrich.Credential]enrich.Adapter, []string, error) {
	adapters := make(map[enrich.Credential]enrich.Adapter)
	seen := make(map[string]bool)
	var routers []string
	for _, provider := range cfg.Providers {
		if provider.NoAuth() {
			// No key to look routes up with; serve records no intent for it.
			continue
		}
		for _, key := range provider.Keys {
			adapter, err := enrich.NewAdapter(provider.Name, provider.BaseURL, key.APIKey, client)
			if err != nil {
				if provider.Name == "openrouter" || provider.Name == "polzaai" || provider.Name == "alltokens" {
					return nil, nil, fmt.Errorf("enrich: adapter %q/%q: %w", provider.Name, key.Label, err)
				}
				continue
			}
			cred := enrich.Credential{Router: provider.Name, Label: key.Label}
			if _, exists := adapters[cred]; exists {
				return nil, nil, fmt.Errorf("enrich: duplicate adapter %q/%q", provider.Name, key.Label)
			}
			adapters[cred] = adapter
			if !seen[provider.Name] {
				seen[provider.Name] = true
				routers = append(routers, provider.Name)
			}
		}
	}
	if len(adapters) == 0 {
		return nil, nil, errors.New("enrich: config has no keyed openrouter, polzaai, or alltokens provider (auth: none providers are not enriched)")
	}
	sort.Strings(routers)
	return adapters, routers, nil
}
