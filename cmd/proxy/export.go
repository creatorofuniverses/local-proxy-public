package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

const exportUsage = `usage: proxy export [flags]

  --key <keyid>        only this virtual key
  --project <name>      only this project
  --model <name>         only this model
  --provider <name>      only this provider
  --outcome <outcome>    only this outcome (ok|upstream_error|timeout|client_abort|stream_broken)
  --from <when>          window start (default: 24h ago). Accepts 2026-09-01,
                         RFC3339, or relative: 7d, 2h, 30m, now
  --to <when>            window end (default: now)
  --format jsonl|csv     output format (default: jsonl)
  --summary              print a per-currency failure/cost summary instead of rows
  -o <file>              write to file instead of stdout

The export contains only calls columns: no keys, headers, or bodies. Needs a
database connection: pass --database-url or set the DATABASE_URL environment
variable.
`

func runExportCmd(ctx context.Context, args []string) error {
	if len(args) > 0 && (args[0] == "-h" || args[0] == "--help" || args[0] == "help") {
		fmt.Print(exportUsage)
		return nil
	}

	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	keyID := fs.String("key", "", "only this virtual key")
	project := fs.String("project", "", "only this project")
	model := fs.String("model", "", "only this model")
	provider := fs.String("provider", "", "only this provider")
	outcome := fs.String("outcome", "", "only this outcome")
	from := fs.String("from", "", "window start (default: 24h ago)")
	to := fs.String("to", "", "window end (default: now)")
	format := fs.String("format", "jsonl", "output format: jsonl or csv")
	summary := fs.Bool("summary", false, "print a per-currency summary instead of rows")
	outFile := fs.String("o", "", "write to file instead of stdout")
	dbURL := fs.String("database-url", "", "postgres connection string (default: $DATABASE_URL)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *format != "jsonl" && *format != "csv" {
		return fmt.Errorf("export: --format must be jsonl or csv, got %q", *format)
	}

	now := time.Now().UTC()
	f := store.DefaultFilter(now)
	if *from != "" {
		t, err := store.ParseSince(*from, now)
		if err != nil {
			return fmt.Errorf("export: --from: %w", err)
		}
		f.From = t
	}
	if *to != "" {
		t, err := store.ParseSince(*to, now)
		if err != nil {
			return fmt.Errorf("export: --to: %w", err)
		}
		f.To = t
	}
	f.KeyID = *keyID
	f.Project = *project
	f.Model = *model
	f.Provider = *provider
	f.Outcome = *outcome

	if dbURLStr := *dbURL; dbURLStr == "" {
		if os.Getenv("DATABASE_URL") == "" {
			return errors.New("no database URL: pass --database-url or set DATABASE_URL")
		}
	}
	url := *dbURL
	if url == "" {
		url = os.Getenv("DATABASE_URL")
	}
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	pg := store.NewPostgres(pool)

	var w io.Writer = os.Stdout
	if *outFile != "" {
		file, err := os.Create(*outFile)
		if err != nil {
			return fmt.Errorf("create %s: %w", *outFile, err)
		}
		defer file.Close()
		w = file
	}

	if *summary {
		sums, err := pg.Summary(ctx, f)
		if err != nil {
			return err
		}
		return writeSummary(w, os.Stderr, sums, *format)
	}

	rows, err := pg.Query(ctx, f)
	if err != nil {
		return err
	}
	if *format == "csv" {
		return writeCSV(w, rows)
	}
	return writeJSONL(w, rows)
}

// callRow is the JSON/CSV projection of event.CallEvent used for export:
// same fields, exported under the calls column names so a dump reads
// naturally to anyone who has seen the schema.
type callRow struct {
	ID           string `json:"id"`
	TS           string `json:"ts"`
	KeyID        string `json:"keyid"`
	Provider     string `json:"provider"`
	Surface      string `json:"surface"`
	Stream       bool   `json:"stream"`
	Model        string `json:"model"`
	RequestBytes int64  `json:"request_bytes"`
	HTTPStatus   int    `json:"http_status"`
	Outcome      string `json:"outcome"`
	ErrorClass   string `json:"error_class"`
	FinishReason string `json:"finish_reason"`

	UpstreamProvider   string `json:"upstream_provider"`
	GenerationID       string `json:"generation_id"`
	NativeFinishReason string `json:"native_finish_reason"`

	TTFBMs   *int64 `json:"ttfb_ms"`
	TTFTMs   *int64 `json:"ttft_ms"`
	TotalMs  int64  `json:"total_ms"`
	StreamMs *int64 `json:"stream_ms"`

	PromptTokens     *int64 `json:"prompt_tokens"`
	CompletionTokens *int64 `json:"completion_tokens"`
	ReasoningTokens  *int64 `json:"reasoning_tokens"`
	CachedTokens     *int64 `json:"cached_tokens"`

	CostReported *float64 `json:"cost_reported"`
	CostCurrency string   `json:"cost_currency"`

	// Unparsed and PeekTruncated mark a row whose outcome/metrics cannot be
	// fully trusted (see event.CallEvent and migrations/004_*.sql) — surfaced
	// here so a --summary consumer isn't the only place that can tell.
	Unparsed      bool `json:"unparsed"`
	PeekTruncated bool `json:"peek_truncated"`

	RequestMetadataVersion          *int16   `json:"request_metadata_version"`
	RequestMetadataComplete         *bool    `json:"request_metadata_complete"`
	RequestedModelBase              *string  `json:"requested_model_base"`
	RequestedReasoningEffort        *string  `json:"requested_reasoning_effort"`
	RequestedMaxTokens              *int64   `json:"requested_max_tokens"`
	RequestedProviderOnly           []string `json:"requested_provider_only"`
	RequestedProviderAllowFallbacks *bool    `json:"requested_provider_allow_fallbacks"`
	RequestedModelProvider          *string  `json:"requested_model_provider"`
	RequestedModelAllowFallbacks    *bool    `json:"requested_model_allow_fallbacks"`
	ResponseModel                   *string  `json:"response_model"`
	ResponseHeaderGenerationID      *string  `json:"response_header_generation_id"`
	RouteEnrichmentPending          bool     `json:"route_enrichment_pending"`
	// UpstreamKeyLabel is the pooled upstream key that served the call;
	// empty for a NULL column (pre-pool rows, which mean the default key).
	UpstreamKeyLabel string `json:"upstream_key_label"`
}

func toCallRow(e event.CallEvent) callRow {
	return callRow{
		ID: e.ID, TS: e.TS.UTC().Format(time.RFC3339Nano), KeyID: e.KeyID,
		Provider: e.Provider, Surface: e.Surface, Stream: e.Stream, Model: e.Model,
		RequestBytes: e.RequestBytes, HTTPStatus: e.HTTPStatus,
		Outcome: string(e.Outcome), ErrorClass: string(e.ErrorClass), FinishReason: e.FinishReason,
		UpstreamProvider: e.UpstreamProvider, GenerationID: e.GenerationID, NativeFinishReason: e.NativeFinishReason,
		TTFBMs: e.TTFBMs, TTFTMs: e.TTFTMs, TotalMs: e.TotalMs, StreamMs: e.StreamMs,
		PromptTokens: e.PromptTokens, CompletionTokens: e.CompletionTokens,
		ReasoningTokens: e.ReasoningTokens, CachedTokens: e.CachedTokens,
		CostReported: e.CostReported, CostCurrency: e.CostCurrency,
		Unparsed: e.Unparsed, PeekTruncated: e.PeekTruncated,
		RequestMetadataVersion: e.RequestMetadataVersion, RequestMetadataComplete: e.RequestMetadataComplete,
		RequestedModelBase: e.RequestedModelBase, RequestedReasoningEffort: e.RequestedReasoningEffort,
		RequestedMaxTokens: e.RequestedMaxTokens, RequestedProviderOnly: e.RequestedProviderOnly,
		RequestedProviderAllowFallbacks: e.RequestedProviderAllowFallbacks,
		RequestedModelProvider:          e.RequestedModelProvider, RequestedModelAllowFallbacks: e.RequestedModelAllowFallbacks,
		ResponseModel: e.ResponseModel, ResponseHeaderGenerationID: e.ResponseHeaderGenerationID,
		RouteEnrichmentPending: e.RouteEnrichmentPending,
		UpstreamKeyLabel:       e.UpstreamKeyLabel,
	}
}

func writeJSONL(w io.Writer, rows []event.CallEvent) error {
	enc := json.NewEncoder(w)
	for _, e := range rows {
		if err := enc.Encode(toCallRow(e)); err != nil {
			return err
		}
	}
	return nil
}

func optInt(p *int64) string {
	if p == nil {
		return ""
	}
	return strconv.FormatInt(*p, 10)
}

func optFloat(p *float64) string {
	if p == nil {
		return ""
	}
	return strconv.FormatFloat(*p, 'f', -1, 64)
}

func optInt16(p *int16) string {
	if p == nil {
		return ""
	}
	return strconv.FormatInt(int64(*p), 10)
}

func optBool(p *bool) string {
	if p == nil {
		return ""
	}
	return strconv.FormatBool(*p)
}

func optString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func optStrings(v []string) string {
	if v == nil {
		return ""
	}
	raw, _ := json.Marshal(v)
	return string(raw)
}

var csvHeader = []string{
	"id", "ts", "keyid", "provider", "surface", "stream", "model", "request_bytes",
	"http_status", "outcome", "error_class", "finish_reason",
	"upstream_provider", "generation_id", "native_finish_reason",
	"ttfb_ms", "ttft_ms", "total_ms", "stream_ms",
	"prompt_tokens", "completion_tokens", "reasoning_tokens", "cached_tokens",
	"cost_reported", "cost_currency", "unparsed", "peek_truncated",
	"request_metadata_version", "request_metadata_complete", "requested_model_base",
	"requested_reasoning_effort", "requested_max_tokens", "requested_provider_only",
	"requested_provider_allow_fallbacks", "requested_model_provider",
	"requested_model_allow_fallbacks", "response_model",
	"response_header_generation_id", "route_enrichment_pending",
	"upstream_key_label",
}

func writeCSV(w io.Writer, rows []event.CallEvent) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(csvHeader); err != nil {
		return err
	}
	for _, e := range rows {
		r := toCallRow(e)
		rec := []string{
			r.ID, r.TS, r.KeyID, r.Provider, r.Surface, strconv.FormatBool(r.Stream), r.Model,
			strconv.FormatInt(r.RequestBytes, 10),
			strconv.Itoa(r.HTTPStatus), r.Outcome, r.ErrorClass, r.FinishReason,
			r.UpstreamProvider, r.GenerationID, r.NativeFinishReason,
			optInt(r.TTFBMs), optInt(r.TTFTMs), strconv.FormatInt(r.TotalMs, 10), optInt(r.StreamMs),
			optInt(r.PromptTokens), optInt(r.CompletionTokens), optInt(r.ReasoningTokens), optInt(r.CachedTokens),
			optFloat(r.CostReported), r.CostCurrency,
			strconv.FormatBool(r.Unparsed), strconv.FormatBool(r.PeekTruncated),
			optInt16(r.RequestMetadataVersion), optBool(r.RequestMetadataComplete),
			optString(r.RequestedModelBase), optString(r.RequestedReasoningEffort),
			optInt(r.RequestedMaxTokens), optStrings(r.RequestedProviderOnly),
			optBool(r.RequestedProviderAllowFallbacks), optString(r.RequestedModelProvider),
			optBool(r.RequestedModelAllowFallbacks), optString(r.ResponseModel),
			optString(r.ResponseHeaderGenerationID), strconv.FormatBool(r.RouteEnrichmentPending),
			r.UpstreamKeyLabel,
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// summaryRow is Summary's JSON projection: pointer fields (TTFTp95Ms,
// CostTotal, CostCoverage, CostPerSuccess) can be legitimately absent (no
// successes, no cost reported by the router), which must round-trip as
// JSON null rather than 0 — a purchasing decision reading 0 instead of
// "unknown" is exactly the kind of silent wrong number this export exists
// to avoid. CostPerSuccess in particular is computed over PRICED successes
// only (PricedSuccessCount, not SuccessCount) — CostCoverage says what
// fraction of successes that actually is; read the two together.
type summaryRow struct {
	Currency             string   `json:"currency"`
	Total                int64    `json:"total"`
	Failures             int64    `json:"failures"`
	FailuresPer1000      float64  `json:"failures_per_1000"`
	StreamBroken         int64    `json:"stream_broken"`
	UpstreamAuthFailures int64    `json:"upstream_auth_failures"`
	TTFTp95Ms            *int64   `json:"ttft_p95_ms"`
	CostTotal            *float64 `json:"cost_total"`
	SuccessCount         int64    `json:"success_count"`
	PricedSuccessCount   int64    `json:"priced_success_count"`
	CostCoverage         *float64 `json:"cost_coverage"`
	CostPerSuccess       *float64 `json:"cost_per_success"`
}

var summaryCSVHeader = []string{
	"currency", "total", "failures", "failures_per_1000", "stream_broken",
	"upstream_auth_failures", "ttft_p95_ms", "cost_total",
	"success_count", "priced_success_count", "cost_coverage", "cost_per_success",
}

// writeSummary writes sums to w in jsonl or csv (per format), and writes a
// human-facing note to noteW (stderr in production) when the window held
// no calls at all.
//
// An empty window is exactly the case unattended automation hits most —
// a quiet night, a filter that matched nothing, a key unused since
// yesterday — and it is the one case nobody is watching to read a
// friendly sentence. So the data stream stays valid-but-empty for its
// format (zero lines for jsonl, header-only for csv) instead of emitting
// a plain-text sentinel that breaks a jq/pandas pipe; the sentinel moves
// to stderr, where an interactive user still sees it.
func writeSummary(w, noteW io.Writer, sums []store.Summary, format string) error {
	if len(sums) == 0 {
		fmt.Fprintln(noteW, "no calls in window")
	}
	if format == "csv" {
		return writeSummaryCSV(w, sums)
	}
	return writeSummaryJSONL(w, sums)
}

func writeSummaryJSONL(w io.Writer, sums []store.Summary) error {
	for _, s := range sums {
		r := summaryRow{
			Currency: s.Currency, Total: s.Total, Failures: s.Failures,
			FailuresPer1000: s.FailuresPer1000, StreamBroken: s.StreamBroken,
			UpstreamAuthFailures: s.UpstreamAuthFailures,
			TTFTp95Ms:            s.TTFTp95Ms, CostTotal: s.CostTotal,
			SuccessCount: s.SuccessCount, PricedSuccessCount: s.PricedSuccessCount,
			CostCoverage: s.CostCoverage, CostPerSuccess: s.CostPerSuccess,
		}
		b, err := json.Marshal(r)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintln(w, string(b)); err != nil {
			return err
		}
	}
	return nil
}

func writeSummaryCSV(w io.Writer, sums []store.Summary) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(summaryCSVHeader); err != nil {
		return err
	}
	for _, s := range sums {
		rec := []string{
			s.Currency, strconv.FormatInt(s.Total, 10), strconv.FormatInt(s.Failures, 10),
			strconv.FormatFloat(s.FailuresPer1000, 'f', -1, 64),
			strconv.FormatInt(s.StreamBroken, 10), strconv.FormatInt(s.UpstreamAuthFailures, 10),
			optInt(s.TTFTp95Ms), optFloat(s.CostTotal),
			strconv.FormatInt(s.SuccessCount, 10), strconv.FormatInt(s.PricedSuccessCount, 10),
			optFloat(s.CostCoverage), optFloat(s.CostPerSuccess),
		}
		if err := cw.Write(rec); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}
