package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/event"
)

// Postgres writes CallEvents to the calls table.
type Postgres struct{ pool *pgxpool.Pool }

func NewPostgres(pool *pgxpool.Pool) *Postgres { return &Postgres{pool: pool} }

// ensurePartition creates the monthly partition that ts falls into, if it
// does not already exist.
func (p *Postgres) ensurePartition(ctx context.Context, ts time.Time) error {
	_, err := p.pool.Exec(ctx, partitionDDL(ts))
	return err
}

// EnsurePartitionTx is ensurePartition inside tx: it creates the monthly
// partition of calls that month falls into, if it does not already exist.
func EnsurePartitionTx(ctx context.Context, tx pgx.Tx, month time.Time) error {
	_, err := tx.Exec(ctx, partitionDDL(month))
	return err
}

// partitionDDL is the CREATE TABLE of the calls_YYYY_MM partition holding
// ts. The month and its bounds are UTC: the bounds carry an explicit +00
// offset, so they do not shift with the session's TimeZone (a server on
// Europe/Moscow would otherwise end calls_2026_03 at 21:00 UTC on 31 March,
// and a restore on another server could not place the same rows).
func partitionDDL(ts time.Time) string {
	ts = ts.UTC()
	start := time.Date(ts.Year(), ts.Month(), 1, 0, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 1, 0)
	name := fmt.Sprintf("calls_%s", start.Format("2006_01"))
	const bound = "2006-01-02 15:04:05+00"
	return fmt.Sprintf(
		`CREATE TABLE IF NOT EXISTS %s PARTITION OF calls FOR VALUES FROM ('%s') TO ('%s')`,
		name, start.Format(bound), end.Format(bound))
}

// WriteBatch ensures the target month's partition(s) exist, then bulk-loads
// evs into calls via COPY.
func (p *Postgres) WriteBatch(ctx context.Context, evs []event.CallEvent) error {
	if len(evs) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for _, e := range evs {
		k := e.TS.UTC().Format("2006_01")
		if !seen[k] {
			if err := p.ensurePartition(ctx, e.TS); err != nil {
				return err
			}
			seen[k] = true
		}
	}
	rows := make([][]any, 0, len(evs))
	for _, e := range evs {
		rows = append(rows, []any{
			e.ID, e.TS, e.KeyID, e.Provider, e.Surface, e.Stream, e.Model, e.RequestBytes,
			e.HTTPStatus, string(e.Outcome), string(e.ErrorClass), e.FinishReason,
			e.UpstreamProvider, e.GenerationID, e.NativeFinishReason,
			e.TTFBMs, e.TTFTMs, e.TotalMs, e.StreamMs,
			e.PromptTokens, e.CompletionTokens, e.ReasoningTokens, e.CachedTokens,
			e.CostReported, e.CostCurrency, e.Unparsed, e.PeekTruncated,
			e.RequestMetadataVersion, e.RequestMetadataComplete, e.RequestedModelBase,
			e.RequestedReasoningEffort, e.RequestedMaxTokens, e.RequestedProviderOnly,
			e.RequestedProviderAllowFallbacks, e.RequestedModelProvider,
			e.RequestedModelAllowFallbacks, e.ResponseModel,
			e.ResponseHeaderGenerationID, e.RouteEnrichmentPending,
			nullIfEmpty(e.UpstreamKeyLabel),
		})
	}
	_, err := p.pool.CopyFrom(ctx, pgx.Identifier{"calls"}, []string{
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
	}, pgx.CopyFromRows(rows))
	return err
}

// nullIfEmpty stores an unset label as SQL NULL; the column CHECK rejects an empty string.
func nullIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
