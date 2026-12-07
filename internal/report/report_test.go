package report

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/event"
	"local-proxy/internal/store"
	"local-proxy/internal/testdb"
)

var update = flag.Bool("update", false, "rewrite testdata/golden.html")

func fixedData() Data {
	d0 := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	return Data{
		Host:      "box-1",
		Since:     d0,
		Until:     d0.Add(3 * 24 * time.Hour),
		Generated: time.Date(2026, 11, 13, 9, 30, 0, 0, time.UTC),
		Volume: []Point{
			{Day: d0, Provider: "routerai", Calls: 40},
			{Day: d0, Provider: "polzaai", Calls: 10},
			{Day: d0.Add(24 * time.Hour), Provider: "routerai", Calls: 25},
			{Day: d0.Add(48 * time.Hour), Provider: "polzaai", Calls: 5},
		},
		Tables: []Table{
			{Title: "Failures per 1000", Note: "chat/messages only", Columns: []string{"provider", "model", "n", "failures per 1000"},
				Rows: [][]string{{"routerai", "m<script>alert(1)</script>", "65", "15.4"}, {"polzaai", "x", "15", "0.0"}}},
			{Title: "Data quality", Columns: []string{"what", "calls"}, Rows: [][]string{{"unparsed", "2"}}},
		},
		FallbackLines: 3,
	}
}

func TestRenderGolden(t *testing.T) {
	var buf bytes.Buffer
	if err := Render(&buf, fixedData()); err != nil {
		t.Fatal(err)
	}
	got := buf.String()
	golden := filepath.Join("testdata", "golden.html")
	if *update {
		if err := os.WriteFile(golden, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if got != string(want) {
		t.Errorf("render differs from %s (run with -update)", golden)
	}
	if !strings.HasPrefix(got, "<!doctype html>") {
		t.Error("missing doctype")
	}
	if strings.Contains(got, "http://") || strings.Contains(got, "https://") {
		t.Error("report must contain no external URL")
	}
	if strings.Contains(got, "<script>alert") {
		t.Error("model name not escaped")
	}
	if !strings.Contains(got, `name="viewport"`) || !strings.Contains(got, "overflow-x") {
		t.Error("missing viewport meta or scroll container")
	}
}

func ev(i int, provider, model string, f func(*event.CallEvent)) event.CallEvent {
	e := event.CallEvent{
		ID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i), TS: time.Now().UTC().Add(-time.Duration(i) * time.Minute),
		KeyID: "k", Provider: provider, Surface: "chat", Model: model, Outcome: event.OutcomeOK, TotalMs: int64(100 * i),
	}
	if f != nil {
		f(&e)
	}
	return e
}

func TestCollectAgainstSeededCalls(t *testing.T) {
	pool, _ := testdb.FreshPool(t)
	ctx := context.Background()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	one, tr := int16(1), true
	var evs []event.CallEvent
	// routerai/m1: 8 headline rows, 2 failures -> 250.0 per 1000.
	for i := 1; i <= 6; i++ {
		evs = append(evs, ev(i, "routerai", "m1", nil))
	}
	for i := 7; i <= 8; i++ {
		evs = append(evs, ev(i, "routerai", "m1", func(e *event.CallEvent) { e.Outcome = event.OutcomeUpstreamError }))
	}
	// Not in the headline population: unparsed, peek-truncated, other surface.
	evs = append(evs, ev(9, "routerai", "m1", func(e *event.CallEvent) { e.Unparsed = true; e.Outcome = event.OutcomeUpstreamError }))
	evs = append(evs, ev(10, "routerai", "m1", func(e *event.CallEvent) { e.PeekTruncated = true }))
	evs = append(evs, ev(11, "routerai", "m1", func(e *event.CallEvent) { e.Surface = "other"; e.Outcome = event.OutcomeTimeout }))
	// polzaai/m2: 3 rows, 0 failures; a bad_request is not a failure.
	for i := 12; i <= 13; i++ {
		evs = append(evs, ev(i, "polzaai", "m2", nil))
	}
	evs = append(evs, ev(14, "polzaai", "m2", func(e *event.CallEvent) {
		e.Outcome = event.OutcomeUpstreamError
		e.ErrorClass = event.ErrorClass("bad_request")
	}))
	// Strict pin with a completed enrichment.
	evs = append(evs, ev(15, "openrouter", "pinned", func(e *event.CallEvent) {
		e.RequestMetadataVersion = &one
		e.RequestMetadataComplete = &tr
		base := "pinned"
		e.RequestedModelBase = &base
		e.RequestedProviderOnly = []string{"deepinfra"}
	}))
	if err := store.NewPostgres(pool).WriteBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	pin := evs[len(evs)-1]
	if _, err := pool.Exec(ctx, `INSERT INTO call_route_enrichments (call_id, call_ts, router, lookup_generation_id, lookup_id_source,
		lookup_source, lookup_version, status, resolved_upstream_provider, completed_at)
		VALUES ($1,$2,'openrouter','g1','response_body','openrouter_generation',1,'complete','DeepInfra', now())`, pin.ID, pin.TS); err != nil {
		t.Fatal(err)
	}

	fb := filepath.Join(t.TempDir(), "fallback.jsonl")
	if err := os.WriteFile(fb, []byte("{}\n{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	d, err := Collect(ctx, pool, Options{Since: now.Add(-24 * time.Hour), Until: now.Add(time.Minute), Host: "h", FallbackPath: fb})
	if err != nil {
		t.Fatal(err)
	}
	if d.Host != "h" || d.FallbackLines != 2 {
		t.Errorf("host/fallback = %q/%d", d.Host, d.FallbackLines)
	}
	var total int64
	for _, p := range d.Volume {
		total += p.Calls
	}
	if total != int64(len(evs)) {
		t.Errorf("volume total = %d, want %d", total, len(evs))
	}
	fail := tableByTitle(t, d, "Failures per 1000")
	if r := rowFor(fail, "routerai", "m1"); r == nil || r[2] != "8" || r[3] != "2" || r[4] != "250.0" {
		t.Errorf("routerai/m1 row = %v, want n=8, 2 failures, 250.0", r)
	}
	if r := rowFor(fail, "polzaai", "m2"); r == nil || r[2] != "3" || r[3] != "0" || r[4] != "0.0" {
		t.Errorf("polzaai/m2 row = %v, want n=3 (bad_request counts in n, not failures), 0.0", r)
	}
	if tbl := tableByTitle(t, d, "Latency (ms)"); rowFor(tbl, "routerai", "m1") == nil {
		t.Error("no latency row for routerai/m1")
	}
	comp := tableByTitle(t, d, "Strict provider pin compliance")
	if len(comp.Rows) == 0 || !strings.Contains(comp.Rows[0][0], "pinned") {
		t.Errorf("compliance rows = %v", comp.Rows)
	}
	q := tableByTitle(t, d, "Data quality")
	if q.Rows[0][1] != "1" || q.Rows[1][1] != "1" {
		t.Errorf("quality rows = %v, want unparsed 1, peek_truncated 1", q.Rows)
	}
	var buf bytes.Buffer
	if err := Render(&buf, d); err != nil {
		t.Fatal(err)
	}
}

func TestCollectEmptyWindowOmitsCompliance(t *testing.T) {
	pool, _ := testdb.FreshPool(t)
	ctx := context.Background()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	d, err := Collect(ctx, pool, Options{Since: now.Add(-time.Hour), Until: now})
	if err != nil {
		t.Fatal(err)
	}
	for _, tb := range d.Tables {
		if tb.Title == "Strict provider pin compliance" {
			t.Error("compliance table shown without rows")
		}
	}
}

func tableByTitle(t *testing.T, d Data, title string) Table {
	t.Helper()
	for _, tb := range d.Tables {
		if tb.Title == title {
			return tb
		}
	}
	t.Fatalf("no table %q in %d tables", title, len(d.Tables))
	return Table{}
}

func rowFor(tb Table, provider, model string) []string {
	for _, r := range tb.Rows {
		if r[0] == provider && r[1] == model {
			return r
		}
	}
	return nil
}

// TestCollectOperationalFailures: the operational rate counts every call in
// the window (any surface, empty model included) whose HTTP status is 4xx/5xx
// or whose outcome is not ok, except the expected router/model/status
// combinations, which leave both the numerator and n.
func TestCollectOperationalFailures(t *testing.T) {
	pool, _ := testdb.FreshPool(t)
	ctx := context.Background()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	ttft := int64(50)
	var evs []event.CallEvent
	i := 0
	add := func(provider, model, surface string, status int, outcome event.Outcome, f func(*event.CallEvent)) {
		i++
		evs = append(evs, ev(i, provider, model, func(e *event.CallEvent) {
			e.Surface, e.HTTPStatus, e.Outcome = surface, status, outcome
			if f != nil {
				f(e)
			}
		}))
	}
	// Expected 404s: excluded from n and from failures.
	for k := 0; k < 3; k++ {
		add("deepseek", "GigaChat-2-Max", "chat", 404, event.OutcomeUpstreamError, func(e *event.CallEvent) { e.ErrorClass = event.ErrBadRequest })
	}
	// Same router and model with another status stays in.
	add("deepseek", "GigaChat-2-Max", "chat", 200, event.OutcomeOK, nil)
	// 404 on surface=other with an empty model: counted (the lost case).
	for k := 0; k < 2; k++ {
		add("routerai", "", "other", 404, event.OutcomeUpstreamError, func(e *event.CallEvent) { e.ErrorClass = event.ErrBadRequest })
	}
	add("routerai", " ", "other", 404, event.OutcomeUpstreamError, nil)
	add("routerai", "m", "chat", 502, event.OutcomeOK, nil) // A status-only failure.
	add("routerai", "m", "chat", 429, event.OutcomeUpstreamError, func(e *event.CallEvent) { e.ErrorClass = event.ErrRateLimit })
	// Non-ok below 400: a client abort after the first token, an in-band error.
	add("routerai", "m", "chat", 200, event.OutcomeClientAbort, func(e *event.CallEvent) { e.TTFTMs = &ttft })
	add("routerai", "m", "chat", 200, event.OutcomeUpstreamError, func(e *event.CallEvent) { e.ErrorClass = event.ErrServerError })
	for k := 0; k < 3; k++ {
		add("routerai", "m", "chat", 200, event.OutcomeOK, nil)
	}
	if err := store.NewPostgres(pool).WriteBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	model404 := Expected{Router: "deepseek", Model: "GigaChat-2-Max", Status: 404}
	space404 := Expected{Router: "routerai", Model: " ", Status: 404}
	d, err := Collect(ctx, pool, Options{
		Since: now.Add(-24 * time.Hour), Until: now.Add(time.Minute),
		Expected: []Expected{model404, space404, model404},
	})
	if err != nil {
		t.Fatal(err)
	}
	tb := tableByTitle(t, d, "Operational errors and aborts")
	want := map[string][]string{
		// provider: n, errors+aborts, HTTP 4xx, HTTP 5xx, non-ok below 400, per 1000
		"deepseek": {"1", "0", "0", "0", "0", "0.0"},
		"routerai": {"9", "6", "3", "1", "2", "666.7"},
		"all":      {"10", "6", "3", "1", "2", "600.0"},
	}
	if len(tb.Rows) != len(want) {
		t.Fatalf("rows = %v, want %d rows", tb.Rows, len(want))
	}
	for _, r := range tb.Rows {
		w, ok := want[r[0]]
		if !ok || strings.Join(r[1:], " ") != strings.Join(w, " ") {
			t.Errorf("row %v, want %v", r, w)
		}
	}
	if tb.Rows[len(tb.Rows)-1][0] != "all" {
		t.Errorf("total row must be last: %v", tb.Rows)
	}
	for _, exclusion := range []string{`"deepseek" / "GigaChat-2-Max" / HTTP 404: 3`, `"routerai" / "\u0020" / HTTP 404: 1`} {
		if strings.Count(tb.Note, exclusion) != 1 {
			t.Errorf("note %q must list %q exactly once", tb.Note, exclusion)
		}
	}
}

func TestExpectedStringPreservesExactModel(t *testing.T) {
	for model, quoted := range map[string]string{
		"": `""`, "  ": `"\u0020\u0020"`, "(unknown)": `"(unknown)"`,
		"tab\tand\nnewline": `"tab\tand\nnewline"`,
	} {
		selector := Expected{Router: " router ", Model: model, Status: 404}
		want := `"\u0020router\u0020" / ` + quoted + ` / HTTP 404`
		if got := selector.String(); got != want {
			t.Errorf("format %q: got %q, want %q", model, got, want)
		}
	}
}
