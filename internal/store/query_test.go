package store

import (
	"context"
	"testing"
	"time"

	"local-proxy/internal/event"
	"local-proxy/internal/keys"
)

// --- Step 1 tests from the brief -------------------------------------------------

func TestParseSinceAcceptsAbsoluteAndRelative(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	cases := map[string]time.Time{
		"2026-09-01": time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC),
		"7d":         now.Add(-7 * 24 * time.Hour),
		"2h":         now.Add(-2 * time.Hour),
		"30m":        now.Add(-30 * time.Minute),
		"now":        now,
	}
	for in, want := range cases {
		got, err := ParseSince(in, now)
		if err != nil {
			t.Fatalf("ParseSince(%q): %v", in, err)
		}
		if !got.Equal(want) {
			t.Errorf("ParseSince(%q) = %v, want %v", in, got, want)
		}
	}
	if _, err := ParseSince("yesterday", now); err == nil {
		t.Error("ParseSince accepted an unsupported form")
	}
}

func TestDefaultWindowIsLast24Hours(t *testing.T) {
	now := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	f := DefaultFilter(now)
	if !f.From.Equal(now.Add(-24*time.Hour)) || !f.To.Equal(now) {
		t.Errorf("default window = %v..%v, want last 24h", f.From, f.To)
	}
}

// --- Query filtering tests ---------------------------------------------------

// seedRows writes a small, self-contained fixture set (all timestamped
// "now", all using a unique keyid/project/model/provider for this test run
// so re-running against a non-empty database never mixes fixtures from a
// previous run into the assertions) and returns the unique keyid used.
func seedForQueryTest(t *testing.T, pg *Postgres, ts time.Time) (keyid string) {
	t.Helper()
	ctx := context.Background()
	keyid = "query-test-" + newTestUUID(t)

	evs := []event.CallEvent{
		{
			ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "openrouter",
			Surface: "chat", Model: "model-a", Outcome: event.OutcomeOK, TotalMs: 10,
			CostCurrency:           "usd",
			RequestMetadataVersion: i16p(1), RequestMetadataComplete: boolp(true),
			RequestedModelBase: stringp("model-a"), RequestedReasoningEffort: stringp("high"),
			RequestedMaxTokens: i64p(64), RequestedProviderOnly: []string{"deepinfra"},
			RequestedProviderAllowFallbacks: boolp(false), RequestedModelProvider: stringp("deepinfra"),
			RequestedModelAllowFallbacks: boolp(false), ResponseModel: stringp("model-a-response"),
		},
		{
			ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "anthropic",
			Surface: "messages", Model: "model-b", Outcome: event.OutcomeUpstreamError,
			ErrorClass: event.ErrServerError, TotalMs: 20, CostCurrency: "usd",
		},
		{
			// A different keyid entirely: must never show up when the
			// filter asks only for `keyid`.
			ID: newTestUUID(t), TS: ts, KeyID: "other-" + newTestUUID(t), Provider: "openrouter",
			Surface: "chat", Model: "model-a", Outcome: event.OutcomeOK, TotalMs: 30,
			CostCurrency: "usd",
		},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	return keyid
}

func TestQueryFiltersByKeyIDWindowAndOtherFields(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := seedForQueryTest(t, pg, ts)

	from := ts.Add(-time.Minute)
	to := ts.Add(time.Minute)

	// Filtering by keyid alone must return exactly the two rows for that
	// key, never the third row belonging to a different key.
	got, err := pg.Query(ctx, Filter{From: from, To: to, KeyID: keyid})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("Query by keyid: got %d rows, want 2", len(got))
	}
	for _, ev := range got {
		if ev.KeyID != keyid {
			t.Errorf("Query by keyid leaked row with KeyID=%q", ev.KeyID)
		}
		if ev.Model == "model-a" {
			if ev.RequestedReasoningEffort == nil || *ev.RequestedReasoningEffort != "high" ||
				ev.ResponseModel == nil || *ev.ResponseModel != "model-a-response" ||
				len(ev.RequestedProviderOnly) != 1 || ev.RequestedProviderOnly[0] != "deepinfra" {
				t.Errorf("Query lost requested/actual telemetry: %+v", ev)
			}
		}
	}

	// Narrowing further by provider must return exactly one row.
	got, err = pg.Query(ctx, Filter{From: from, To: to, KeyID: keyid, Provider: "anthropic"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 1 || got[0].Provider != "anthropic" {
		t.Fatalf("Query by keyid+provider: got %+v, want single anthropic row", got)
	}

	// Narrowing by model must return exactly one row.
	got, err = pg.Query(ctx, Filter{From: from, To: to, KeyID: keyid, Model: "model-a"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 1 || got[0].Model != "model-a" {
		t.Fatalf("Query by keyid+model: got %+v, want single model-a row", got)
	}

	// Narrowing by outcome must return exactly one row.
	got, err = pg.Query(ctx, Filter{From: from, To: to, KeyID: keyid, Outcome: "upstream_error"})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 1 || got[0].Outcome != event.OutcomeUpstreamError {
		t.Fatalf("Query by keyid+outcome: got %+v, want single upstream_error row", got)
	}

	// A window that excludes ts entirely must return nothing, proving the
	// time bounds are actually applied rather than ignored.
	got, err = pg.Query(ctx, Filter{From: ts.Add(time.Hour), To: ts.Add(2 * time.Hour), KeyID: keyid})
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("Query outside window: got %d rows, want 0", len(got))
	}
}

// TestQueryAndSummaryFilterByProject pins that --project narrows through
// the api_keys table (calls has no project column of its own): a project
// filter must include only calls made under keys belonging to that
// project, and exclude calls made under a different project's key even
// when that key's rows are otherwise in-window.
func TestQueryAndSummaryFilterByProject(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)
	repo := keys.NewRepo(pool)

	unique := newTestUUID(t)
	projectA := "proj-a-" + unique
	projectB := "proj-b-" + unique

	_, keyA, err := keys.Generate(projectA, nil)
	if err != nil {
		t.Fatalf("keys.Generate: %v", err)
	}
	if err := repo.Insert(ctx, keyA); err != nil {
		t.Fatalf("repo.Insert keyA: %v", err)
	}
	_, keyB, err := keys.Generate(projectB, nil)
	if err != nil {
		t.Fatalf("keys.Generate: %v", err)
	}
	if err := repo.Insert(ctx, keyB); err != nil {
		t.Fatalf("repo.Insert keyB: %v", err)
	}

	ts := time.Now().UTC()
	evs := []event.CallEvent{
		{ID: newTestUUID(t), TS: ts, KeyID: keyA.KeyID, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
		{ID: newTestUUID(t), TS: ts, KeyID: keyB.KeyID, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	f := Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), Project: projectA}

	got, err := pg.Query(ctx, f)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if len(got) != 1 || got[0].KeyID != keyA.KeyID {
		t.Fatalf("Query by project: got %+v, want exactly keyA's row", got)
	}

	sums, err := pg.Summary(ctx, f)
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 || sums[0].Total != 1 {
		t.Fatalf("Summary by project: got %+v, want a single bucket with total 1", sums)
	}
}

// --- Summary tests -------------------------------------------------------------

func i64pq(v int64) *int64     { return &v }
func f64pq(v float64) *float64 { return &v }

// TestSummarySplitsByCurrency pins the global constraint that Summary must
// never blend spend across currencies: two rows sharing every other
// dimension but differing cost_currency must surface as two Summary
// entries, one per currency, not a single merged one.
func TestSummarySplitsByCurrency(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "summary-currency-" + newTestUUID(t)

	evs := []event.CallEvent{
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "openrouter", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1,
			CostReported: f64pq(1.0), CostCurrency: "usd"},
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "openrouter", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1,
			CostReported: f64pq(100.0), CostCurrency: "credits"},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 2 {
		t.Fatalf("Summary: got %d currency buckets, want 2 (one per currency): %+v", len(sums), sums)
	}
	byCurrency := map[string]Summary{}
	for _, s := range sums {
		byCurrency[s.Currency] = s
	}
	usd, ok := byCurrency["usd"]
	if !ok || usd.Total != 1 || usd.CostTotal == nil || *usd.CostTotal != 1.0 {
		t.Errorf("usd bucket wrong: %+v", usd)
	}
	credits, ok := byCurrency["credits"]
	if !ok || credits.Total != 1 || credits.CostTotal == nil || *credits.CostTotal != 100.0 {
		t.Errorf("credits bucket wrong: %+v", credits)
	}
}

// TestSummaryFailurePredicateAndAuthCount pins the exact failure predicate
// from the spec (bracketed, since AND binds tighter than OR) and the
// separate auth-failure surfacing:
//   - upstream_error / timeout / stream_broken count as failures EXCEPT
//     when error_class = bad_request (caller's own defect).
//   - rate_limit (a 429, error_class=rate_limit, outcome=upstream_error)
//     DOES count as a failure — a refusal to serve is a failure for a
//     purchasing decision.
//   - client_abort counts as a failure only when ttft_ms IS NULL (provider
//     was silent); a client_abort that already got a first token must not
//     count.
//   - error_class=auth rows must be counted in UpstreamAuthFailures
//     without being hidden inside a generic bucket, and (per this test)
//     must also be counted as a Failures since outcome=upstream_error and
//     error_class != bad_request.
func TestSummaryFailurePredicateAndAuthCount(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "summary-pred-" + newTestUUID(t)

	evs := []event.CallEvent{
		// ok: not a failure.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
		// upstream_error + bad_request: excluded from failures (caller's defect).
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeUpstreamError, ErrorClass: event.ErrBadRequest,
			TotalMs: 1, CostCurrency: "usd"},
		// upstream_error + rate_limit: counts as a failure.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeUpstreamError, ErrorClass: event.ErrRateLimit,
			TotalMs: 1, CostCurrency: "usd"},
		// timeout: counts as a failure.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeTimeout, ErrorClass: event.ErrTimeout,
			TotalMs: 1, CostCurrency: "usd"},
		// stream_broken: counts as a failure, and as StreamBroken.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeStreamBroken, TotalMs: 1, CostCurrency: "usd"},
		// client_abort with ttft_ms NULL: counts as a failure (provider
		// stayed silent, client's SDK gave up).
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeClientAbort, TotalMs: 1, CostCurrency: "usd"},
		// client_abort with ttft_ms set: NOT a failure (client had already
		// gotten a first token before giving up).
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeClientAbort, TTFTMs: i64pq(5),
			TotalMs: 1, CostCurrency: "usd"},
		// upstream_error + auth: counts as a failure AND as UpstreamAuthFailures.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeUpstreamError, ErrorClass: event.ErrAuth,
			TotalMs: 1, CostCurrency: "usd"},
		// upstream_error + token_auth: the OAuth endpoint rejected our key;
		// same signal as auth, so it counts for both measures too.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeUpstreamError, ErrorClass: event.ErrTokenAuth,
			TotalMs: 1, CostCurrency: "usd"},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 {
		t.Fatalf("Summary: got %d buckets, want 1 (single currency usd): %+v", len(sums), sums)
	}
	s := sums[0]

	if s.Total != int64(len(evs)) {
		t.Errorf("Total = %d, want %d", s.Total, len(evs))
	}
	// Failures: rate_limit, timeout, stream_broken, client_abort(NULL ttft),
	// auth, token_auth = 6. Excluded: ok, bad_request, client_abort(with ttft).
	const wantFailures = 6
	if s.Failures != wantFailures {
		t.Errorf("Failures = %d, want %d", s.Failures, wantFailures)
	}
	if s.StreamBroken != 1 {
		t.Errorf("StreamBroken = %d, want 1", s.StreamBroken)
	}
	if s.UpstreamAuthFailures != 2 {
		t.Errorf("UpstreamAuthFailures = %d, want 2 (auth + token_auth)", s.UpstreamAuthFailures)
	}
	wantPer1000 := float64(wantFailures) / float64(len(evs)) * 1000
	if s.FailuresPer1000 != wantPer1000 {
		t.Errorf("FailuresPer1000 = %v, want %v", s.FailuresPer1000, wantPer1000)
	}
}

// TestCostPerSuccessAmortizesFailedButBilledSpend pins the fix for
// CostPerSuccess's numerator: the spec defines "cost per successful
// request" as cost / successes specifically so that a cheap-but-frequently
// -failing router becomes more expensive in effective terms — you still
// pay for a failed attempt that already cost the upstream a generation (a
// 500 after the model responded, a stream that broke mid-way), and that
// spend must be amortised over the successes it did not buy.
//
// One success costing 1.0 and one failed-but-billed call also costing 1.0
// must produce a CostPerSuccess of 2.0 (total spend 2.0 / one success),
// never 1.0 (which would be merely the average cost of a successful call,
// exactly what a numerator that only sums ok-outcome cost would give).
func TestCostPerSuccessAmortizesFailedButBilledSpend(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "cost-per-success-" + newTestUUID(t)

	evs := []event.CallEvent{
		// Success, cost 1.0.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1,
			CostReported: f64pq(1.0), CostCurrency: "usd"},
		// Failed but billed anyway (e.g. the model had already generated
		// before the stream broke), cost 1.0. Must still count in the
		// numerator despite not being a success.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeStreamBroken, TotalMs: 1,
			CostReported: f64pq(1.0), CostCurrency: "usd"},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 {
		t.Fatalf("Summary: got %d buckets, want 1: %+v", len(sums), sums)
	}
	s := sums[0]

	if s.CostTotal == nil || *s.CostTotal != 2.0 {
		t.Fatalf("CostTotal = %v, want 2.0 (both calls' cost, regardless of outcome)", s.CostTotal)
	}
	if s.CostPerSuccess == nil {
		t.Fatal("CostPerSuccess = nil, want 2.0")
	}
	const want = 2.0
	if *s.CostPerSuccess != want {
		t.Errorf("CostPerSuccess = %v, want %v (total billed cost / one success — NOT %v, the average cost of only the successful call)",
			*s.CostPerSuccess, want, 1.0)
	}
}

// TestCostPerSuccessDenominatorIsPricedSuccessesOnly pins the fix for
// CostPerSuccess's denominator being biased by successes whose cost is
// unknown (a router that never reports cost, or a response whose parse hit
// the buffering cap). Exactly the motivating example from the review: one
// success priced at 1.0 and nine successes with no reported cost at all.
//
// Before the fix, the denominator was every success regardless of pricing
// (10), so CostPerSuccess came back 0.1 — a number with no relationship to
// the true, unknown cost of those nine unpriced calls. After the fix the
// denominator is PricedSuccessCount (1), so CostPerSuccess must be 1.0, and
// CostCoverage (PricedSuccessCount/SuccessCount) must report 0.1 — 10% of
// successes actually have a known cost — so a reader of the figure can see
// how much of the population it actually describes.
func TestCostPerSuccessDenominatorIsPricedSuccessesOnly(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "cost-coverage-" + newTestUUID(t)

	evs := []event.CallEvent{
		// One priced success.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1,
			CostReported: f64pq(1.0), CostCurrency: "usd"},
	}
	for i := 0; i < 9; i++ {
		// Nine successes with no reported cost at all.
		evs = append(evs, event.CallEvent{
			ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd",
		})
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 {
		t.Fatalf("Summary: got %d buckets, want 1: %+v", len(sums), sums)
	}
	s := sums[0]

	if s.SuccessCount != 10 {
		t.Errorf("SuccessCount = %d, want 10", s.SuccessCount)
	}
	if s.PricedSuccessCount != 1 {
		t.Errorf("PricedSuccessCount = %d, want 1", s.PricedSuccessCount)
	}
	if s.CostCoverage == nil || *s.CostCoverage != 0.1 {
		t.Fatalf("CostCoverage = %v, want 0.1 (1 priced success / 10 successes)", s.CostCoverage)
	}
	if s.CostTotal == nil || *s.CostTotal != 1.0 {
		t.Fatalf("CostTotal = %v, want 1.0", s.CostTotal)
	}
	if s.CostPerSuccess == nil || *s.CostPerSuccess != 1.0 {
		t.Fatalf("CostPerSuccess = %v, want 1.0 (1.0 spend / 1 PRICED success) — NOT 0.1, which would silently blend in nine successes of unknown cost",
			s.CostPerSuccess)
	}
}

// TestCostPerSuccessIsNilNotZeroWhenNoSuccessIsPriced pins the other half
// of the same fix: when NO success in the window has a known cost
// (coverage is exactly 0), CostPerSuccess must come back nil, never 0 — a
// literal 0 would read as "this router is free", which is not what "cost
// unknown" means.
func TestCostPerSuccessIsNilNotZeroWhenNoSuccessIsPriced(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "cost-coverage-zero-" + newTestUUID(t)

	evs := []event.CallEvent{
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 {
		t.Fatalf("Summary: got %d buckets, want 1: %+v", len(sums), sums)
	}
	s := sums[0]

	if s.SuccessCount != 2 {
		t.Errorf("SuccessCount = %d, want 2", s.SuccessCount)
	}
	if s.PricedSuccessCount != 0 {
		t.Errorf("PricedSuccessCount = %d, want 0", s.PricedSuccessCount)
	}
	if s.CostCoverage == nil || *s.CostCoverage != 0 {
		t.Fatalf("CostCoverage = %v, want 0", s.CostCoverage)
	}
	if s.CostTotal != nil {
		t.Fatalf("CostTotal = %v, want nil (sum of no rows)", s.CostTotal)
	}
	if s.CostPerSuccess != nil {
		t.Fatalf("CostPerSuccess = %v, want nil — unknown cost must never read as free (0)", *s.CostPerSuccess)
	}
}

// TestSummaryHeadlinePopulationExcludesOtherSurfaceAndUnobservedRows pins
// spec section 11: the purchasing headline (Total/Failures/FailuresPer1000)
// rests on the "chat"/"messages" surfaces only. A successful call on an
// unmodelled surface ("other": Responses API, embeddings, ...) must not
// dilute the failure rate by inflating Total without ever being able to
// contribute to Failures; likewise a row this proxy could not actually
// observe (Unparsed: an encoded response body, or PeekTruncated: model/
// stream past the request-peek window) must not silently count as a clean
// "ok" either.
func TestSummaryHeadlinePopulationExcludesOtherSurfaceAndUnobservedRows(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	keyid := "headline-pop-" + newTestUUID(t)

	evs := []event.CallEvent{
		// Counted: an ordinary observed chat success.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
		// Excluded: successful, but on a surface this proxy never parses —
		// must not dilute the rate by padding Total alone.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "other",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd"},
		// Excluded: chat surface, but the response body was never parsed
		// (e.g. an encoded stream) — outcome is not a trustworthy observation.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd",
			Unparsed: true},
		// Excluded: chat surface, but model/stream (and so the tap/metrics)
		// could not be determined with certainty.
		{ID: newTestUUID(t), TS: ts, KeyID: keyid, Provider: "p", Surface: "chat",
			Model: "m", Outcome: event.OutcomeOK, TotalMs: 1, CostCurrency: "usd",
			PeekTruncated: true},
	}
	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	sums, err := pg.Summary(ctx, Filter{From: ts.Add(-time.Minute), To: ts.Add(time.Minute), KeyID: keyid})
	if err != nil {
		t.Fatalf("Summary: %v", err)
	}
	if len(sums) != 1 {
		t.Fatalf("Summary: got %d buckets, want 1: %+v", len(sums), sums)
	}
	if got := sums[0].Total; got != 1 {
		t.Errorf("Total = %d, want 1 (only the observed chat/messages row counts toward the headline population)", got)
	}
}
