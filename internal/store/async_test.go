package store

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"local-proxy/internal/event"
)

// failingSink always fails, forcing every event through the fallback path.
type failingSink struct{}

func (failingSink) WriteBatch(context.Context, []event.CallEvent) error {
	return errors.New("postgres is down")
}

// recordingSink succeeds and remembers everything it was handed, so tests
// can assert on what actually reached the "database".
type recordingSink struct {
	mu  sync.Mutex
	got []event.CallEvent
}

func (r *recordingSink) WriteBatch(_ context.Context, evs []event.CallEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, evs...)
	return nil
}

func (r *recordingSink) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got)
}

// hangingSink ignores its context entirely and never returns, simulating a
// worker that is stuck mid-flush when shutdown begins.
type hangingSink struct{}

func (hangingSink) WriteBatch(context.Context, []event.CallEvent) error {
	select {}
}

func TestFallsBackToJSONLWhenSinkFails(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fallback.jsonl")
	a := NewAsync(failingSink{}, path, 10)

	a.Write(event.CallEvent{ID: "e1", TS: time.Now(), Provider: "openrouter", Outcome: event.OutcomeOK})
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("fallback file missing: %v", err)
	}
	var rec map[string]any
	if err := json.Unmarshal(raw[:len(raw)-1], &rec); err != nil {
		t.Fatalf("fallback line is not JSON: %v", err)
	}
	if rec["provider"] != "openrouter" {
		t.Errorf("provider = %v", rec["provider"])
	}
	// The fallback line must not carry any of the restricted fields (bodies,
	// headers, credentials) — it should only ever contain the fields listed
	// in toJSONL.
	allowed := map[string]bool{
		"id": true, "ts": true, "keyid": true, "provider": true, "surface": true,
		"stream": true, "model": true, "http_status": true, "outcome": true,
		"error_class": true, "total_ms": true, "cost_currency": true,
		"ttft_ms": true, "prompt_tokens": true, "completion_tokens": true,
		"route_enrichment_pending": true,
		"upstream_key_label":       true,
	}
	for k := range rec {
		if !allowed[k] {
			t.Errorf("fallback line has unexpected field %q (possible sensitive data leak)", k)
		}
	}
}

func TestFallbackJSONLIncludesOnlyAllowlistedRequestedActualTelemetry(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "fallback.jsonl")
	a := NewAsync(failingSink{}, path, 10)
	a.Write(event.CallEvent{
		ID: "e-requested-actual", TS: time.Now(), Provider: "openrouter", Outcome: event.OutcomeOK,
		RequestMetadataVersion: i16p(1), RequestMetadataComplete: boolp(true),
		RequestedModelBase: stringp("deepseek/deepseek-v4-flash"), RequestedReasoningEffort: stringp("max"),
		RequestedMaxTokens: i64p(64), RequestedProviderOnly: []string{"deepinfra", "parasail"},
		RequestedProviderAllowFallbacks: boolp(false), RequestedModelProvider: stringp("deepinfra"),
		RequestedModelAllowFallbacks: boolp(false), ResponseModel: stringp("deepseek/deepseek-v4-flash"),
		ResponseHeaderGenerationID: stringp("gen-header-123"), RouteEnrichmentPending: true,
		UpstreamKeyLabel: "evolution",
	})
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fallback: %v", err)
	}
	var rec map[string]any
	if err := json.Unmarshal(raw[:len(raw)-1], &rec); err != nil {
		t.Fatalf("decode fallback: %v", err)
	}
	for key, want := range map[string]any{
		"request_metadata_version": float64(1), "request_metadata_complete": true,
		"requested_model_base": "deepseek/deepseek-v4-flash", "requested_reasoning_effort": "max",
		"requested_max_tokens": float64(64), "requested_provider_allow_fallbacks": false,
		"requested_model_provider": "deepinfra", "requested_model_allow_fallbacks": false,
		"response_model":                "deepseek/deepseek-v4-flash",
		"response_header_generation_id": "gen-header-123", "route_enrichment_pending": true,
		"upstream_key_label": "evolution",
	} {
		if got := rec[key]; got != want {
			t.Errorf("%s = %#v, want %#v", key, got, want)
		}
	}
	providers, ok := rec["requested_provider_only"].([]any)
	if !ok || len(providers) != 2 || providers[0] != "deepinfra" || providers[1] != "parasail" {
		t.Errorf("requested_provider_only = %#v", rec["requested_provider_only"])
	}
	if strings.Contains(string(raw), "unique-prompt-marker") || strings.Contains(string(raw), "unique-tool-marker") {
		t.Fatal("fallback retained request content outside the allowlist")
	}
}

func TestWriteNeverBlocksAndCountsDrops(t *testing.T) {
	// Ёмкость 1, приёмник не работает, файл недоступен: запись обязана
	// вернуться немедленно и увеличить счётчик потерь.
	a := NewAsync(failingSink{}, "/nonexistent-dir/fallback.jsonl", 1)
	done := make(chan struct{})
	go func() {
		for i := 0; i < 100; i++ {
			a.Write(event.CallEvent{ID: "x", TS: time.Now(), Outcome: event.OutcomeOK})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Write blocked; the contract says it never may")
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Every one of the 100 writes must be accounted for as a drop: none may
	// vanish silently. A weaker "> 0" assertion would still pass even if the
	// accounting under-counted losses.
	if got := a.Dropped(); got != 100 {
		t.Errorf("Dropped() = %d, want 100 (every write should be counted, none silently lost)", got)
	}
}

// TestCloseDrainsPendingEvents pins the shutdown contract: events already
// accepted onto the channel but not yet flushed by the ticker must still
// reach the sink when Close is called, not be lost or left uncounted.
func TestCloseDrainsPendingEvents(t *testing.T) {
	sink := &recordingSink{}
	dir := t.TempDir()
	a := NewAsync(sink, filepath.Join(dir, "fallback.jsonl"), 100)

	const n = 50
	for i := 0; i < n; i++ {
		a.Write(event.CallEvent{ID: "e", TS: time.Now(), Outcome: event.OutcomeOK})
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := sink.count(); got != n {
		t.Errorf("sink received %d events, want %d (Close must drain pending events)", got, n)
	}
	if got := a.Dropped(); got != 0 {
		t.Errorf("Dropped() = %d, want 0 when the sink succeeds", got)
	}
}

// TestCloseIsBoundedWhenWorkerStuck pins the "bounded wait (5 seconds)"
// shutdown requirement: Close must return on its own timeout even if the
// background worker is stuck forever inside the sink.
func TestCloseIsBoundedWhenWorkerStuck(t *testing.T) {
	dir := t.TempDir()
	a := NewAsync(hangingSink{}, filepath.Join(dir, "fallback.jsonl"), 10)
	a.Write(event.CallEvent{ID: "e", TS: time.Now(), Outcome: event.OutcomeOK})

	type result struct {
		err     error
		elapsed time.Duration
	}
	resCh := make(chan result, 1)
	go func() {
		start := time.Now()
		err := a.Close(context.Background())
		resCh <- result{err: err, elapsed: time.Since(start)}
	}()

	select {
	case res := <-resCh:
		if res.err == nil {
			t.Error("Close returned nil error while the worker was still stuck; want a bounded-wait error")
		}
		if res.elapsed > 6*time.Second {
			t.Errorf("Close took %v, want it bounded to ~5s", res.elapsed)
		}
		if res.elapsed < 4*time.Second {
			t.Errorf("Close returned after only %v; expected it to actually wait out the bound, not return immediately", res.elapsed)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Close did not return within 8s; shutdown must be bounded to 5s")
	}
}
