package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/config"
	"local-proxy/internal/enrich"
)

func TestParseEnrichOptionsDefaultsAndModes(t *testing.T) {
	now := time.Date(2026, 9, 12, 12, 0, 0, 0, time.UTC)
	opts, err := parseEnrichOptions([]string{"--config", "config.yaml", "--once"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if opts.ConfigPath != "config.yaml" || !opts.Once || opts.BatchSize != 100 || opts.Concurrency != 4 || opts.PollInterval != time.Minute || opts.LookupTimeout != 10*time.Second || opts.MaxAttempts != 12 || opts.MaxAge != 24*time.Hour {
		t.Errorf("defaults = %+v", opts)
	}
	backfill, err := parseEnrichOptions([]string{"--config", "c", "--once", "--backfill-since", "180d"}, now)
	if err != nil || !backfill.BackfillSince.Equal(now.Add(-180*24*time.Hour)) {
		t.Fatalf("backfill options = %+v, %v", backfill, err)
	}
	requeue, err := parseEnrichOptions([]string{"--config", "c", "--requeue-terminal", "--router", "openrouter", "--error-class", "schema", "--since", "24h"}, now)
	if err != nil || !requeue.RequeueTerminal || requeue.Router != "openrouter" || requeue.ErrorClass != "schema" || !requeue.Since.Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("requeue options = %+v, %v", requeue, err)
	}
}

func TestParseEnrichOptionsRejectsInvalidCombinations(t *testing.T) {
	now := time.Now()
	for _, args := range [][]string{
		{"--once"},
		{"--config", "c", "--backfill-since", "7d"},
		{"--config", "c", "--once", "--cleanup-orphans"},
		{"--config", "c", "--requeue-terminal"},
		{"--config", "c", "--router", "openrouter"},
		{"--config", "c", "--concurrency", "0"},
		{"--config", "c", "--lookup-timeout", "0s"},
	} {
		if _, err := parseEnrichOptions(args, now); err == nil {
			t.Errorf("args %v unexpectedly accepted", args)
		}
	}
}

func TestMainDispatchAndUsageIncludeEnrich(t *testing.T) {
	if err := run(t.Context(), []string{"enrich", "--help"}); err != nil {
		t.Fatalf("enrich --help: %v", err)
	}
	var usageText strings.Builder
	writeUsage(&usageText)
	if !strings.Contains(usageText.String(), "enrich") {
		t.Fatalf("usage missing enrich: %q", usageText.String())
	}
}

func TestBuildAdaptersOnePerPooledKey(t *testing.T) {
	cfg := &config.Config{Providers: []config.ProviderConfig{
		{Name: "openrouter", BaseURL: "https://openrouter.ai", Keys: []config.KeyConfig{
			{Label: "default", APIKey: "a"},
			{Label: "evolution", APIKey: "b", Projects: []string{"evolution"}},
			{Label: "old", APIKey: "c"},
		}},
		{Name: "routerai", BaseURL: "https://routerai.ru", Keys: []config.KeyConfig{{Label: "default", APIKey: "d"}}},
	}}
	adapters, routers, err := buildAdapters(cfg, &http.Client{})
	if err != nil {
		t.Fatal(err)
	}
	if len(adapters) != 3 || len(routers) != 1 || routers[0] != "openrouter" {
		t.Fatalf("adapters=%d routers=%v; want 3 openrouter adapters and no routerai", len(adapters), routers)
	}
	for _, label := range []string{"default", "evolution", "old"} {
		if adapters[enrich.Credential{Router: "openrouter", Label: label}] == nil {
			t.Errorf("missing adapter for openrouter/%s", label)
		}
	}
}

func TestBuildAdaptersRejectsDuplicateCredential(t *testing.T) {
	p := config.ProviderConfig{Name: "openrouter", BaseURL: "https://openrouter.ai",
		Keys: []config.KeyConfig{{Label: "default", APIKey: "a"}}}
	cfg := &config.Config{Providers: []config.ProviderConfig{p, p}}
	if _, _, err := buildAdapters(cfg, &http.Client{}); err == nil {
		t.Fatal("duplicate openrouter/default adapter accepted")
	}
}

func TestBuildAdaptersSkipsAuthNoneProviders(t *testing.T) {
	keyless := config.ProviderConfig{Name: "openrouter", BaseURL: "https://openrouter.ai", Auth: config.AuthNone,
		DefaultKey: "default", Keys: []config.KeyConfig{{Label: "default"}}}
	keyed := config.ProviderConfig{Name: "polzaai", BaseURL: "https://polza.ai",
		Keys: []config.KeyConfig{{Label: "default", APIKey: "p"}}}

	adapters, routers, err := buildAdapters(&config.Config{Providers: []config.ProviderConfig{keyless, keyed}}, &http.Client{})
	if err != nil {
		t.Fatalf("an auth: none canonical provider must be skipped, not fail the worker: %v", err)
	}
	if len(adapters) != 1 || len(routers) != 1 || routers[0] != "polzaai" {
		t.Fatalf("adapters=%d routers=%v; want only polzaai", len(adapters), routers)
	}

	// Only keyless providers: nothing to enrich, the usual "no provider" error.
	if _, _, err := buildAdapters(&config.Config{Providers: []config.ProviderConfig{keyless}}, &http.Client{}); err == nil {
		t.Fatal("buildAdapters succeeded with only an auth: none provider")
	}
}
