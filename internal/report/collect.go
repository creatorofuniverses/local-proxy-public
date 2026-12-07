// Package report builds the static, single-file HTML report of the proxy's
// recorded calls. It reads the database directly and reuses the dashboard
// SQL for derived metrics (provider-pin compliance, ADR-0003) instead of
// re-implementing it.
package report

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/deploy/grafana/dashboards"
	"local-proxy/internal/store"
)

// Options selects the report window and where the host-local facts come from.
type Options struct {
	Since, Until time.Time
	Host         string
	// FallbackPath is the events-fallback JSONL file whose line count is
	// reported (events that could not reach the database). Empty or missing
	// counts as zero.
	FallbackPath string
	// Expected lists the router/model/HTTP status combinations whose
	// responses are expected (a known 404 of a model the router does not
	// serve, for example). The operational rate leaves them out of both
	// its count and its n, and says how many it left out.
	Expected []Expected
}

// Expected is one explicit exclusion from the operational rate: calls with
// exactly this provider, model (empty matches only an empty model) and HTTP
// status.
type Expected struct {
	Router, Model string
	Status        int
}

func (e Expected) String() string {
	quote := func(value string) string {
		// HTML collapses runs of spaces, which are significant in selectors.
		return strings.ReplaceAll(fmt.Sprintf("%q", value), " ", `\u0020`)
	}
	return fmt.Sprintf("%s / %s / HTTP %d", quote(e.Router), quote(e.Model), e.Status)
}

// Point is one bar of the volume chart: calls of a provider on a UTC day.
type Point struct {
	Day      time.Time
	Provider string
	Calls    int64
}

// Table is a rendered-as-is section: every cell is already formatted text.
type Table struct {
	Title, Note string
	Columns     []string
	Rows        [][]string
}

// Data is everything Render needs.
type Data struct {
	Host          string
	Since, Until  time.Time
	Generated     time.Time
	Volume        []Point
	Tables        []Table
	FallbackLines int64
}

const (
	failuresTitle    = "Failures per 1000"
	operationalTitle = "Operational errors and aborts"
	latencyTitle     = "Latency (ms)"
	costTitle        = "Cost"
	complianceTitle  = "Strict provider pin compliance"
	qualityTitle     = "Data quality"

	// compliancePanel is the dashboard panel whose SQL derives pin compliance.
	compliancePanel = "Соблюдение строгого provider pin"
)

// Collect runs every report query against pool.
func Collect(ctx context.Context, pool *pgxpool.Pool, o Options) (Data, error) {
	d := Data{Host: o.Host, Since: o.Since, Until: o.Until, Generated: time.Now().UTC()}
	var err error
	if d.Volume, err = collectVolume(ctx, pool, o); err != nil {
		return d, fmt.Errorf("volume: %w", err)
	}
	fail, err := collectFailures(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("failures: %w", err)
	}
	ops, err := collectOperational(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("operational failures: %w", err)
	}
	lat, err := collectLatency(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("latency: %w", err)
	}
	cost, err := collectCost(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("cost: %w", err)
	}
	d.Tables = append(d.Tables, fail, ops, lat, cost)
	comp, err := collectCompliance(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("compliance: %w", err)
	}
	if len(comp.Rows) > 0 {
		d.Tables = append(d.Tables, comp)
	}
	q, err := collectQuality(ctx, pool, o)
	if err != nil {
		return d, fmt.Errorf("data quality: %w", err)
	}
	d.Tables = append(d.Tables, q)
	if d.FallbackLines, err = countLines(o.FallbackPath); err != nil {
		return d, err
	}
	return d, nil
}

func collectVolume(ctx context.Context, pool *pgxpool.Pool, o Options) ([]Point, error) {
	rows, err := pool.Query(ctx, `
SELECT date_trunc('day', ts AT TIME ZONE 'UTC') AS day, provider, count(*)
FROM calls WHERE ts >= $1 AND ts < $2
GROUP BY 1, 2 ORDER BY 1, 2`, o.Since, o.Until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Point
	for rows.Next() {
		var p Point
		if err := rows.Scan(&p.Day, &p.Provider, &p.Calls); err != nil {
			return nil, err
		}
		p.Day = p.Day.UTC()
		out = append(out, p)
	}
	return out, rows.Err()
}

func modelName(m string) string {
	if m == "" {
		return "(unknown)"
	}
	return m
}

func collectFailures(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title:   failuresTitle,
		Note:    "Only chat/messages calls that are parsed and not peek-truncated count; n is that population. Observational: callers send different workloads.",
		Columns: []string{"provider", "model", "n", "failures", "failures per 1000"},
	}
	rows, err := pool.Query(ctx, `
SELECT provider, model, count(*), count(*) FILTER (WHERE (`+store.FailurePredicateSQL+`))
FROM calls WHERE ts >= $1 AND ts < $2 AND `+store.HeadlinePopulationSQL+`
GROUP BY provider, model ORDER BY provider, model`, o.Since, o.Until)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	for rows.Next() {
		var provider, model string
		var n, f int64
		if err := rows.Scan(&provider, &model, &n, &f); err != nil {
			return t, err
		}
		t.Rows = append(t.Rows, []string{provider, modelName(model), itoa(n), itoa(f), fmt.Sprintf("%.1f", 1000*float64(f)/float64(n))})
	}
	return t, rows.Err()
}

// operationalFailureSQL counts any recorded HTTP error status or non-ok
// outcome, including bad_request and every client_abort.
const operationalFailureSQL = `(http_status >= 400 OR outcome <> 'ok')`

func collectOperational(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title: operationalTitle,
		Note: "Every call in the window, any surface, unparsed rows and empty models included. " +
			"A failure is a recorded HTTP 4xx/5xx or an outcome other than ok (timeouts, aborts, in-band errors). " +
			"Non-ok below 400 also includes calls with no recorded HTTP status, such as proxy-side timeouts.",
		Columns: []string{"provider", "n", "errors+aborts", "HTTP 4xx", "HTTP 5xx", "non-ok below 400", "per 1000"},
	}
	var rules []Expected
	var matches, exclusionCounts []string
	args := []any{o.Since, o.Until}
	seen := make(map[Expected]bool, len(o.Expected))
	for _, rule := range o.Expected {
		if seen[rule] {
			continue
		}
		seen[rule] = true
		rules = append(rules, rule)
		param := len(args) + 1
		match := fmt.Sprintf("(provider = $%d AND model = $%d AND http_status = $%d)", param, param+1, param+2)
		matches = append(matches, match)
		exclusionCounts = append(exclusionCounts, "count(*) FILTER (WHERE "+match+")")
		args = append(args, rule.Router, rule.Model, rule.Status)
	}
	included := "TRUE"
	if len(matches) > 0 {
		included = "NOT (" + strings.Join(matches, " OR ") + ")"
	}
	// Compute the note from the same statement snapshot as the aggregates.
	counts := "CASE WHEN grouping(provider) = 1 THEN ARRAY[" + strings.Join(exclusionCounts, ", ") + "]::bigint[] END"
	rows, err := pool.Query(ctx, `
SELECT provider, count(*) FILTER (WHERE `+included+`),
  count(*) FILTER (WHERE `+included+` AND `+operationalFailureSQL+`),
  count(*) FILTER (WHERE `+included+` AND http_status BETWEEN 400 AND 499),
  count(*) FILTER (WHERE `+included+` AND http_status >= 500),
  count(*) FILTER (WHERE `+included+` AND http_status < 400 AND outcome <> 'ok'),
  `+counts+`
FROM calls WHERE ts >= $1 AND ts < $2
GROUP BY ROLLUP (provider) ORDER BY grouping(provider), provider`, args...)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	var excluded []int64
	for rows.Next() {
		var p *string // NULL on the ROLLUP total row
		var n, f, c4, c5, other int64
		var rowCounts []int64
		if err := rows.Scan(&p, &n, &f, &c4, &c5, &other, &rowCounts); err != nil {
			return t, err
		}
		provider := "all"
		if p != nil {
			provider = *p
		} else {
			excluded = rowCounts
		}
		rate := "-"
		if n > 0 {
			rate = fmt.Sprintf("%.1f", 1000*float64(f)/float64(n))
		}
		t.Rows = append(t.Rows, []string{provider, itoa(n), itoa(f), itoa(c4), itoa(c5), itoa(other), rate})
	}
	if err := rows.Err(); err != nil {
		return t, err
	}
	if len(rules) == 0 {
		t.Note += " No expected responses are excluded (pass --expected ROUTER,MODEL,STATUS)."
		return t, nil
	}
	parts := make([]string, 0, len(rules))
	for i, rule := range rules {
		parts = append(parts, fmt.Sprintf("%s: %d", rule, excluded[i]))
	}
	t.Note += " Excluded as expected (calls left out of n): " + strings.Join(parts, "; ") + "."
	return t, nil
}

func collectLatency(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title: latencyTitle,
		Note: "total_ms covers chat/messages calls that are not peek-truncated (transport time stays valid for unparsed responses). " +
			"TTFT covers streaming calls that are parsed and not peek-truncated; no streaming traffic means no TTFT sample, not zero latency.",
		Columns: []string{"provider", "model", "n total", "total p50", "total p95", "n TTFT", "TTFT p50", "TTFT p95"},
	}
	rows, err := pool.Query(ctx, `
SELECT provider, model,
  count(*) FILTER (WHERE surface IN ('chat','messages') AND NOT peek_truncated),
  percentile_cont(0.5)  WITHIN GROUP (ORDER BY total_ms) FILTER (WHERE surface IN ('chat','messages') AND NOT peek_truncated),
  percentile_cont(0.95) WITHIN GROUP (ORDER BY total_ms) FILTER (WHERE surface IN ('chat','messages') AND NOT peek_truncated),
  count(ttft_ms) FILTER (WHERE `+ttftPopulation+`),
  percentile_cont(0.5)  WITHIN GROUP (ORDER BY ttft_ms) FILTER (WHERE `+ttftPopulation+`),
  percentile_cont(0.95) WITHIN GROUP (ORDER BY ttft_ms) FILTER (WHERE `+ttftPopulation+`)
FROM calls WHERE ts >= $1 AND ts < $2
GROUP BY provider, model
HAVING count(*) FILTER (WHERE surface IN ('chat','messages') AND NOT peek_truncated) > 0
ORDER BY provider, model`, o.Since, o.Until)
	if err != nil {
		return t, err
	}
	defer rows.Close()
	for rows.Next() {
		var provider, model string
		var n, nt int64
		var t50, t95, f50, f95 *float64
		if err := rows.Scan(&provider, &model, &n, &t50, &t95, &nt, &f50, &f95); err != nil {
			return t, err
		}
		t.Rows = append(t.Rows, []string{provider, modelName(model), itoa(n), ms(t50), ms(t95), itoa(nt), ms(f50), ms(f95)})
	}
	return t, rows.Err()
}

const ttftPopulation = `surface IN ('chat','messages') AND stream AND NOT unparsed AND NOT peek_truncated AND ttft_ms IS NOT NULL`

func collectCost(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title:   costTitle,
		Note:    "chat/messages, parsed responses only. Cost as reported by the router, per currency. Coverage is the share of successful calls that carry a cost; cost per success divides by priced successes only.",
		Columns: []string{"currency", "headline calls", "total cost", "coverage", "cost per success"},
	}
	sums, err := store.NewPostgres(pool).Summary(ctx, store.Filter{From: o.Since, To: o.Until})
	if err != nil {
		return t, err
	}
	for _, s := range sums {
		cur := s.Currency
		if cur == "" {
			cur = "(none)"
		}
		t.Rows = append(t.Rows, []string{cur, itoa(s.Total), optFloat(s.CostTotal, 4), optPct(s.CostCoverage), optFloat(s.CostPerSuccess, 6)})
	}
	return t, nil
}

func collectCompliance(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title: complianceTitle,
		Note:  "Derived by the dashboard's own SQL (ADR-0003) from request metadata, route lookups and the response's upstream provider.",
	}
	rows, err := pool.Query(ctx, `
SELECT DISTINCT provider, COALESCE(NULLIF(requested_model_base,''), model)
FROM calls WHERE ts >= $1 AND ts < $2 AND surface IN ('chat','messages')`, o.Since, o.Until)
	if err != nil {
		return t, err
	}
	var providers, models []string
	seenP, seenM := map[string]bool{}, map[string]bool{}
	for rows.Next() {
		var p, m string
		if err := rows.Scan(&p, &m); err != nil {
			rows.Close()
			return t, err
		}
		if !seenP[p] {
			seenP[p] = true
			providers = append(providers, p)
		}
		if !seenM[m] {
			seenM[m] = true
			models = append(models, m)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return t, err
	}
	if len(providers) == 0 {
		return t, nil
	}
	sql, err := dashboards.PanelSQL("model-provider-overview.json", compliancePanel)
	if err != nil {
		return t, err
	}
	res, err := pool.Query(ctx, dashboards.ExpandForReport(sql, o.Since, o.Until, providers, models))
	if err != nil {
		return t, err
	}
	defer res.Close()
	for _, fd := range res.FieldDescriptions() {
		t.Columns = append(t.Columns, fd.Name)
	}
	for res.Next() {
		vals, err := res.Values()
		if err != nil {
			return t, err
		}
		row := make([]string, len(vals))
		for i, v := range vals {
			row[i] = cell(v)
		}
		t.Rows = append(t.Rows, row)
	}
	return t, res.Err()
}

func collectQuality(ctx context.Context, pool *pgxpool.Pool, o Options) (Table, error) {
	t := Table{
		Title:   qualityTitle,
		Note:    "Unparsed rows (encoded body) and peek-truncated rows (model/stream past the request peek window) are excluded from the purchasing failure rate. The operational rate includes them unless they match an explicit exclusion.",
		Columns: []string{"what", "calls"},
	}
	var total, unparsed, peek int64
	err := pool.QueryRow(ctx, `
SELECT count(*), count(*) FILTER (WHERE unparsed), count(*) FILTER (WHERE peek_truncated)
FROM calls WHERE ts >= $1 AND ts < $2`, o.Since, o.Until).Scan(&total, &unparsed, &peek)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return t, err
	}
	t.Rows = [][]string{{"unparsed", itoa(unparsed)}, {"peek_truncated", itoa(peek)}, {"all calls in window", itoa(total)}}
	return t, nil
}

func countLines(path string) (int64, error) {
	if path == "" {
		return 0, nil
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var n int64
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		n++
	}
	return n, sc.Err()
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func ms(p *float64) string {
	if p == nil {
		return "-"
	}
	return strconv.FormatInt(int64(math.Round(*p)), 10)
}

func optFloat(p *float64, prec int) string {
	if p == nil {
		return "-"
	}
	return strconv.FormatFloat(*p, 'f', prec, 64)
}

func optPct(p *float64) string {
	if p == nil {
		return "-"
	}
	return fmt.Sprintf("%.1f%%", 100**p)
}

// cell formats one value of the dynamic compliance result.
func cell(v any) string {
	switch x := v.(type) {
	case nil:
		return "-"
	case float64:
		return fmt.Sprintf("%.1f", x)
	case pgtype.Numeric:
		f, err := x.Float64Value()
		if err != nil || !f.Valid {
			return "-"
		}
		return fmt.Sprintf("%.1f", f.Float64)
	default:
		return fmt.Sprint(x)
	}
}
