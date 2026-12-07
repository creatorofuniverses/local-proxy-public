package store

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"local-proxy/internal/event"
)

// Filter narrows an export/summary to a time window and, optionally, a
// virtual key, project, model, provider, or outcome. Only calls columns
// are ever touched: no keys, headers, or bodies are stored in the calls
// table to begin with (see internal/event.CallEvent), so nothing here can
// leak them.
type Filter struct {
	From, To time.Time
	KeyID    string
	Project  string
	Model    string
	Provider string
	Outcome  string
}

var relRe = regexp.MustCompile(`^(\d+)([mhd])$`)

// ParseSince parses --from/--to values in either absolute form
// (2026-09-01, or full RFC3339) or relative-to-now form (7d, 2h, 30m, or
// the literal "now"). now is passed in explicitly so callers (and tests)
// control what "now" means.
func ParseSince(s string, now time.Time) (time.Time, error) {
	if s == "now" {
		return now, nil
	}
	if m := relRe.FindStringSubmatch(s); m != nil {
		n, _ := strconv.Atoi(m[1])
		switch m[2] {
		case "m":
			return now.Add(-time.Duration(n) * time.Minute), nil
		case "h":
			return now.Add(-time.Duration(n) * time.Hour), nil
		case "d":
			return now.Add(-time.Duration(n) * 24 * time.Hour), nil
		}
	}
	if t, err := time.Parse("2006-01-02", s); err == nil {
		return t.UTC(), nil
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	return time.Time{}, fmt.Errorf("cannot parse time %q: use 2026-09-01, RFC3339, 7d, 2h, 30m or now", s)
}

// DefaultFilter is the window used when the caller passes no --from/--to:
// the last 24 hours, so a filter-less invocation cannot dump the whole
// database by accident.
func DefaultFilter(now time.Time) Filter {
	return Filter{From: now.Add(-24 * time.Hour), To: now}
}

// whereClause builds the shared WHERE clause (and its positional args) for
// both Query and Summary: the time window plus whichever optional filters
// are set. Both callers append their own trailing SQL (ORDER BY / GROUP BY)
// after the returned placeholder count.
func (f Filter) whereClause() (clause string, args []any) {
	clause = "ts >= $1 AND ts < $2"
	args = []any{f.From, f.To}
	add := func(col, val string) {
		if val == "" {
			return
		}
		args = append(args, val)
		clause += fmt.Sprintf(" AND %s = $%d", col, len(args))
	}
	add("keyid", f.KeyID)
	add("model", f.Model)
	add("provider", f.Provider)
	add("outcome", f.Outcome)
	// Project is not a column on calls (see migrations/001_init.sql); it
	// lives on api_keys. Filtering by it means joining through keyid.
	if f.Project != "" {
		args = append(args, f.Project)
		clause = strings.Replace(clause,
			"ts >= $1",
			"keyid IN (SELECT keyid FROM api_keys WHERE project = $"+strconv.Itoa(len(args))+") AND ts >= $1",
			1)
	}
	return clause, args
}

const exportColumns = `id, ts, keyid, provider, surface, stream, model, request_bytes,
	http_status, outcome, error_class, finish_reason,
	upstream_provider, generation_id, native_finish_reason,
	ttfb_ms, ttft_ms, total_ms, stream_ms,
	prompt_tokens, completion_tokens, reasoning_tokens, cached_tokens,
	cost_reported, cost_currency, unparsed, peek_truncated,
	request_metadata_version, request_metadata_complete, requested_model_base,
	requested_reasoning_effort, requested_max_tokens, requested_provider_only,
	requested_provider_allow_fallbacks, requested_model_provider,
	requested_model_allow_fallbacks, response_model,
	response_header_generation_id, route_enrichment_pending, upstream_key_label`

// Query returns the calls rows matching f, newest first. Only calls
// columns are selected: no key material, headers, or request/response
// bodies exist on this table to begin with, so an export built from this
// is always safe to attach to a bug report.
func (p *Postgres) Query(ctx context.Context, f Filter) ([]event.CallEvent, error) {
	where, args := f.whereClause()
	sql := fmt.Sprintf(`SELECT %s FROM calls WHERE %s ORDER BY ts DESC`, exportColumns, where)
	rows, err := p.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []event.CallEvent
	for rows.Next() {
		var e event.CallEvent
		var outcome, errorClass string
		var upstreamKeyLabel *string
		if err := rows.Scan(
			&e.ID, &e.TS, &e.KeyID, &e.Provider, &e.Surface, &e.Stream, &e.Model, &e.RequestBytes,
			&e.HTTPStatus, &outcome, &errorClass, &e.FinishReason,
			&e.UpstreamProvider, &e.GenerationID, &e.NativeFinishReason,
			&e.TTFBMs, &e.TTFTMs, &e.TotalMs, &e.StreamMs,
			&e.PromptTokens, &e.CompletionTokens, &e.ReasoningTokens, &e.CachedTokens,
			&e.CostReported, &e.CostCurrency, &e.Unparsed, &e.PeekTruncated,
			&e.RequestMetadataVersion, &e.RequestMetadataComplete, &e.RequestedModelBase,
			&e.RequestedReasoningEffort, &e.RequestedMaxTokens, &e.RequestedProviderOnly,
			&e.RequestedProviderAllowFallbacks, &e.RequestedModelProvider,
			&e.RequestedModelAllowFallbacks, &e.ResponseModel,
			&e.ResponseHeaderGenerationID, &e.RouteEnrichmentPending,
			&upstreamKeyLabel,
		); err != nil {
			return nil, err
		}
		e.Outcome = event.Outcome(outcome)
		e.ErrorClass = event.ErrorClass(errorClass)
		if upstreamKeyLabel != nil {
			e.UpstreamKeyLabel = *upstreamKeyLabel
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Summary is one row of the failure/cost summary, scoped to a single
// cost_currency: routers report spend in different units (real currency,
// provider credits, ...), so summing across currencies would produce a
// meaningless blended number (spec section 9.1). Callers get one Summary
// per currency seen in the window.
type Summary struct {
	Currency             string
	Total                int64
	Failures             int64
	FailuresPer1000      float64
	StreamBroken         int64
	UpstreamAuthFailures int64
	TTFTp95Ms            *int64
	CostTotal            *float64

	// SuccessCount is every outcome='ok' call in the window, regardless of
	// whether its cost was ever reported. PricedSuccessCount is the subset
	// of those with a non-NULL cost_reported. The gap between the two is
	// exactly the successes CostPerSuccess below has no visibility into —
	// a router that never reports cost, or a response whose parse hit the
	// buffering cap — see CostCoverage.
	SuccessCount       int64
	PricedSuccessCount int64

	// CostCoverage is PricedSuccessCount / SuccessCount: how much of the
	// success population CostPerSuccess is actually computed over. nil
	// when SuccessCount is 0 (no successes to have coverage over at all).
	// A caller MUST read this alongside CostPerSuccess — a low coverage
	// means the figure is real but describes only a slice of traffic.
	CostCoverage *float64

	// CostPerSuccess is total recorded spend across every outcome in the
	// window (a failed-but-billed call still cost money — see the
	// numerator comment in Summary()) divided by PricedSuccessCount, i.e.
	// computed over PRICED successes only, not every success. nil when
	// PricedSuccessCount is 0: with no priced success to divide by, the
	// true figure is unknown and must never read as a free 0.
	CostPerSuccess *float64
}

// FailurePredicateSQL is the exact failure predicate from spec section
// 9.1, parenthesized because AND binds tighter than OR in SQL and an
// unparenthesized version would silently mean something different than it
// reads:
//
//   - upstream_error / timeout / stream_broken count as failures, UNLESS
//     error_class = bad_request (that is the caller's own defect, not a
//     provider failure). rate_limit is deliberately left counting: for a
//     purchasing decision, a refusal to serve is as much a failure as a
//     500.
//   - client_abort counts as a failure only when ttft_ms IS NULL: that
//     combination means the client's SDK gave up while the provider
//     stayed silent, as opposed to a client hanging up after already
//     getting a first token.
const FailurePredicateSQL = `(
      outcome IN ('upstream_error','timeout','stream_broken')
  AND coalesce(error_class,'') <> 'bad_request'
)
OR (outcome = 'client_abort' AND ttft_ms IS NULL)`

// HeadlinePopulationSQL restricts the purchasing headline (failures per
// 1000, Total/Failures below) to what this proxy can actually observe.
// Spec section 11 grounds the v1 purchasing metric in the "chat" and
// "messages" surfaces only — a row on any other surface ('other':
// Responses API, embeddings, ...) was still proxied, but its SSE/body was
// never parsed, so a run of successful 'other' traffic would silently
// dilute failures-per-1000 for the surfaces the metric is actually about.
// `unparsed` and `peek_truncated` (migrations/004_observability_flags.sql)
// catch the remaining ways a chat/messages row's own outcome or
// model/stream can be unreliable (an encoded response body this proxy
// does not decompress, or a request whose model/stream lay past the
// request-peek window) — those rows are excluded for the same reason.
// See the dashboard's "representativeness" panels for how much traffic
// this leaves out.
const HeadlinePopulationSQL = `surface IN ('chat','messages') AND NOT unparsed AND NOT peek_truncated`

// Summary aggregates f's window into one row per cost_currency: totals,
// the spec's failure predicate, stream_broken and upstream auth-failure
// counts broken out on their own (an error_class auth or token_auth row inside calls can
// only mean our own real provider key is dead — virtual keys are rejected
// before any row is written — so it must never hide inside a generic
// failure count), p95 TTFT, and cost totals.
func (p *Postgres) Summary(ctx context.Context, f Filter) ([]Summary, error) {
	where, args := f.whereClause()
	sql := fmt.Sprintf(`
SELECT
  cost_currency,
  count(*) FILTER (WHERE %[1]s)                           AS total,
  count(*) FILTER (WHERE %[1]s AND (%[2]s))                AS failures,
  count(*) FILTER (WHERE outcome = 'stream_broken')       AS stream_broken,
  count(*) FILTER (WHERE error_class IN ('auth','token_auth')) AS upstream_auth_failures,
  percentile_disc(0.95) WITHIN GROUP (ORDER BY ttft_ms)   AS ttft_p95,
  sum(cost_reported)                                      AS cost_total,
  count(*) FILTER (WHERE outcome = 'ok')                  AS success_count,
  count(*) FILTER (WHERE outcome = 'ok'
                     AND cost_reported IS NOT NULL)       AS priced_success_count
FROM calls
WHERE %[3]s
GROUP BY cost_currency`, HeadlinePopulationSQL, FailurePredicateSQL, where)

	rows, err := p.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Summary
	for rows.Next() {
		var s Summary
		if err := rows.Scan(
			&s.Currency, &s.Total, &s.Failures, &s.StreamBroken, &s.UpstreamAuthFailures,
			&s.TTFTp95Ms, &s.CostTotal, &s.SuccessCount, &s.PricedSuccessCount,
		); err != nil {
			return nil, err
		}
		if s.Total > 0 {
			s.FailuresPer1000 = float64(s.Failures) / float64(s.Total) * 1000
		}
		// Coverage: how much of the success population CostPerSuccess
		// below is actually computed over. A caller must read this
		// alongside the figure — see Summary.CostCoverage.
		if s.SuccessCount > 0 {
			v := float64(s.PricedSuccessCount) / float64(s.SuccessCount)
			s.CostCoverage = &v
		}
		// Numerator is TOTAL recorded cost across every outcome in the
		// window, not just successful ones: a failed-but-billed call (a
		// 500 after the model already generated, a stream that broke
		// mid-way) still cost money, and that spend must be amortised
		// over the successes it did not buy — otherwise a cheap but
		// frequently-failing router looks cheaper than it actually is.
		// Denominator is PRICED successes only (cost_reported IS NOT
		// NULL), NOT every success: a success whose cost is unknown (a
		// router that never reports cost, or a response whose parse hit
		// the buffering cap — see internal/proxy/tap.go's unparsed cap)
		// contributes no information about cost per success, so counting
		// it in the denominator would silently bias the figure toward
		// zero the more such successes there are (ten calls, one priced
		// success at 1.0 and nine unpriced ones, used to report 0.1 per
		// success — a number with no relationship to the true, unknown
		// cost of those nine). Cost accounting, unlike the failure-rate
		// headline above, is not restricted to chat/messages surfaces
		// (see docs/queries.sql Q5/Q6).
		if s.CostTotal != nil && s.PricedSuccessCount > 0 {
			v := *s.CostTotal / float64(s.PricedSuccessCount)
			s.CostPerSuccess = &v
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
