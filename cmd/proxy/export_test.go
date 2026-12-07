package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

func exportI16(v int16) *int16      { return &v }
func exportI64(v int64) *int64      { return &v }
func exportBool(v bool) *bool       { return &v }
func exportString(v string) *string { return &v }

func populatedRequestedActualEvent() event.CallEvent {
	return event.CallEvent{
		ID: "00000000-0000-4000-8000-000000000001", TS: time.Date(2026, 9, 11, 12, 0, 0, 0, time.UTC),
		Provider: "routerai", Surface: "chat", Model: "raw-model", Outcome: event.OutcomeOK,
		RequestMetadataVersion: exportI16(1), RequestMetadataComplete: exportBool(true),
		RequestedModelBase:       exportString("deepseek/deepseek-v4-flash"),
		RequestedReasoningEffort: exportString("high"), RequestedMaxTokens: exportI64(64),
		RequestedProviderOnly:           []string{"deepinfra", "parasail"},
		RequestedProviderAllowFallbacks: exportBool(false),
		RequestedModelProvider:          exportString("deepinfra"), RequestedModelAllowFallbacks: exportBool(false),
		ResponseModel:              exportString("deepseek/deepseek-v4-flash"),
		ResponseHeaderGenerationID: exportString("gen-header-123"),
		RouteEnrichmentPending:     true,
		UpstreamKeyLabel:           "evolution",
	}
}

func TestWriteJSONLExportsRequestedActualTelemetryAndHistoricalNulls(t *testing.T) {
	var out bytes.Buffer
	if err := writeJSONL(&out, []event.CallEvent{populatedRequestedActualEvent(), {ID: "historical"}}); err != nil {
		t.Fatalf("writeJSONL: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("got %d JSONL lines, want 2", len(lines))
	}
	var populated, historical map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &populated); err != nil {
		t.Fatalf("decode populated row: %v", err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &historical); err != nil {
		t.Fatalf("decode historical row: %v", err)
	}
	for key, want := range map[string]any{
		"request_metadata_version": float64(1), "request_metadata_complete": true,
		"requested_model_base": "deepseek/deepseek-v4-flash", "requested_reasoning_effort": "high",
		"requested_max_tokens": float64(64), "requested_provider_allow_fallbacks": false,
		"requested_model_provider": "deepinfra", "requested_model_allow_fallbacks": false,
		"response_model":                "deepseek/deepseek-v4-flash",
		"response_header_generation_id": "gen-header-123",
	} {
		if got := populated[key]; got != want {
			t.Errorf("populated %s = %#v, want %#v", key, got, want)
		}
		if got := historical[key]; got != nil {
			t.Errorf("historical %s = %#v, want null", key, got)
		}
	}
	if got := populated["route_enrichment_pending"]; got != true {
		t.Errorf("populated route_enrichment_pending = %#v, want true", got)
	}
	if got := historical["route_enrichment_pending"]; got != false {
		t.Errorf("historical route_enrichment_pending = %#v, want false", got)
	}
	if got := populated["upstream_key_label"]; got != "evolution" {
		t.Errorf("populated upstream_key_label = %#v, want evolution", got)
	}
	// A NULL calls.upstream_key_label (pre-pool row) exports as "".
	if got, ok := historical["upstream_key_label"]; !ok || got != "" {
		t.Errorf("historical upstream_key_label = %#v (present %v), want \"\"", got, ok)
	}
	providers, ok := populated["requested_provider_only"].([]any)
	if !ok || len(providers) != 2 || providers[0] != "deepinfra" || providers[1] != "parasail" {
		t.Errorf("requested_provider_only = %#v", populated["requested_provider_only"])
	}
	if got := historical["requested_provider_only"]; got != nil {
		t.Errorf("historical requested_provider_only = %#v, want null", got)
	}
}

func TestWriteCSVExportsRequestedActualTelemetryAndHistoricalEmptyCells(t *testing.T) {
	var out bytes.Buffer
	if err := writeCSV(&out, []event.CallEvent{populatedRequestedActualEvent(), {ID: "historical"}}); err != nil {
		t.Fatalf("writeCSV: %v", err)
	}
	records, err := csv.NewReader(strings.NewReader(out.String())).ReadAll()
	if err != nil {
		t.Fatalf("parse CSV: %v", err)
	}
	if len(records) != 3 {
		t.Fatalf("got %d CSV records, want header + 2 rows", len(records))
	}
	index := map[string]int{}
	for i, name := range records[0] {
		index[name] = i
	}
	want := map[string]string{
		"request_metadata_version": "1", "request_metadata_complete": "true",
		"requested_model_base": "deepseek/deepseek-v4-flash", "requested_reasoning_effort": "high",
		"requested_max_tokens": "64", "requested_provider_only": `["deepinfra","parasail"]`,
		"requested_provider_allow_fallbacks": "false", "requested_model_provider": "deepinfra",
		"requested_model_allow_fallbacks": "false", "response_model": "deepseek/deepseek-v4-flash",
		"response_header_generation_id": "gen-header-123",
		"upstream_key_label":            "evolution",
	}
	for key, value := range want {
		col, ok := index[key]
		if !ok {
			t.Errorf("CSV header missing %s", key)
			continue
		}
		if got := records[1][col]; got != value {
			t.Errorf("populated %s = %q, want %q", key, got, value)
		}
		if got := records[2][col]; got != "" {
			t.Errorf("historical %s = %q, want empty", key, got)
		}
	}
	if col, ok := index["route_enrichment_pending"]; !ok {
		t.Error("CSV header missing route_enrichment_pending")
	} else {
		if got := records[1][col]; got != "true" {
			t.Errorf("populated route_enrichment_pending = %q, want true", got)
		}
		if got := records[2][col]; got != "false" {
			t.Errorf("historical route_enrichment_pending = %q, want false", got)
		}
	}
}

// TestWriteSummaryEmptyWindowStaysParseable pins the contract that an
// empty --summary window must never put a plain-text sentinel on stdout:
// the data stream stays valid (and empty) for whichever format was asked
// for, so a downstream jq/pandas.read_json(lines=True) consumer sees a
// clean empty result instead of a parse error. The human-facing note goes
// to a separate writer (stderr in production) so an interactive user still
// sees it.
func TestWriteSummaryEmptyWindowStaysParseable(t *testing.T) {
	t.Run("jsonl", func(t *testing.T) {
		var data, note bytes.Buffer
		if err := writeSummary(&data, &note, nil, "jsonl"); err != nil {
			t.Fatalf("writeSummary: %v", err)
		}
		if data.Len() != 0 {
			t.Errorf("jsonl data stream not empty: %q", data.String())
		}
		if !strings.Contains(note.String(), "no calls in window") {
			t.Errorf("note stream missing the human-facing message: %q", note.String())
		}
	})

	t.Run("csv", func(t *testing.T) {
		var data, note bytes.Buffer
		if err := writeSummary(&data, &note, nil, "csv"); err != nil {
			t.Fatalf("writeSummary: %v", err)
		}
		wantHeader := strings.Join(summaryCSVHeader, ",") + "\n"
		if data.String() != wantHeader {
			t.Errorf("csv data stream = %q, want header-only %q", data.String(), wantHeader)
		}
		if !strings.Contains(note.String(), "no calls in window") {
			t.Errorf("note stream missing the human-facing message: %q", note.String())
		}
	})
}

// TestWriteSummaryHonoursCSVFormat pins that --format csv --summary is
// actually honoured (it used to be silently ignored, emitting jsonl
// regardless) and that no note is written when the window is non-empty.
func TestWriteSummaryHonoursCSVFormat(t *testing.T) {
	sums := []store.Summary{
		{Currency: "usd", Total: 10, Failures: 2, FailuresPer1000: 200,
			StreamBroken: 1, UpstreamAuthFailures: 0, TTFTp95Ms: nil,
			CostTotal: nil, SuccessCount: 0, PricedSuccessCount: 0,
			CostCoverage: nil, CostPerSuccess: nil},
	}
	var data, note bytes.Buffer
	if err := writeSummary(&data, &note, sums, "csv"); err != nil {
		t.Fatalf("writeSummary: %v", err)
	}
	if note.Len() != 0 {
		t.Errorf("note stream should be silent for a non-empty window, got %q", note.String())
	}
	lines := strings.Split(strings.TrimRight(data.String(), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("csv output = %q, want header + 1 data row", data.String())
	}
	if lines[0] != strings.Join(summaryCSVHeader, ",") {
		t.Errorf("csv header = %q, want %q", lines[0], strings.Join(summaryCSVHeader, ","))
	}
	const wantRow = "usd,10,2,200,1,0,,,0,0,,"
	if lines[1] != wantRow {
		t.Errorf("csv data row = %q, want %q (empty p95/cost/coverage/cost-per-success, zero success counts)", lines[1], wantRow)
	}
	// Confirm this is not accidentally still jsonl: a csv row must not
	// contain '{' the way a JSON object would.
	if strings.Contains(data.String(), "{") {
		t.Errorf("csv output looks like JSON: %q", data.String())
	}
}

// TestWriteSummaryJSONLNonEmptyIsSilentOnNote guards the flip side: a
// non-empty window must not print the "no calls" note.
func TestWriteSummaryJSONLNonEmptyIsSilentOnNote(t *testing.T) {
	sums := []store.Summary{{Currency: "usd", Total: 1}}
	var data, note bytes.Buffer
	if err := writeSummary(&data, &note, sums, "jsonl"); err != nil {
		t.Fatalf("writeSummary: %v", err)
	}
	if note.Len() != 0 {
		t.Errorf("note stream should be silent for a non-empty window, got %q", note.String())
	}
	if !strings.Contains(data.String(), `"currency":"usd"`) {
		t.Errorf("jsonl data stream missing the summary row: %q", data.String())
	}
}
