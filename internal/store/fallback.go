package store

import (
	"encoding/json"
	"os"
	"sync"

	"local-proxy/internal/event"
)

// fallbackFile appends events as JSON Lines when the primary sink is
// unavailable. Field shape matches the spirit of the existing
// llm_telemetry.py JSONL output so the same tooling can read either.
type fallbackFile struct {
	mu   sync.Mutex
	path string
}

// append opens the file, writes one JSON line per event, and closes it
// again. It is synchronous by design (see task brief, degradation order):
// this is the second-to-last rung of the ladder, only reached when the
// channel is already full, and it must fail fast rather than hang so the
// caller can fall through to counting a drop.
func (f *fallbackFile) append(evs []event.CallEvent) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	fh, err := os.OpenFile(f.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer fh.Close()
	enc := json.NewEncoder(fh)
	for _, e := range evs {
		if err := enc.Encode(toJSONL(e)); err != nil {
			return err
		}
	}
	return nil
}

// toJSONL renders the same restricted field set as the calls table — no
// request/response bodies, headers, or credentials. Keep field names exact:
// existing tooling (llm_telemetry.py) reads this shape.
func toJSONL(e event.CallEvent) map[string]any {
	m := map[string]any{
		"id": e.ID, "ts": e.TS.Unix(), "keyid": e.KeyID,
		"provider": e.Provider, "surface": e.Surface, "stream": e.Stream,
		"model": e.Model, "http_status": e.HTTPStatus,
		"outcome": string(e.Outcome), "error_class": string(e.ErrorClass),
		"total_ms": e.TotalMs, "cost_currency": e.CostCurrency,
		"route_enrichment_pending": e.RouteEnrichmentPending,
	}
	if e.TTFTMs != nil {
		m["ttft_ms"] = *e.TTFTMs
	}
	if e.PromptTokens != nil {
		m["prompt_tokens"] = *e.PromptTokens
	}
	if e.CompletionTokens != nil {
		m["completion_tokens"] = *e.CompletionTokens
	}
	if e.RequestMetadataVersion != nil {
		m["request_metadata_version"] = *e.RequestMetadataVersion
	}
	if e.RequestMetadataComplete != nil {
		m["request_metadata_complete"] = *e.RequestMetadataComplete
	}
	if e.RequestedModelBase != nil {
		m["requested_model_base"] = *e.RequestedModelBase
	}
	if e.RequestedReasoningEffort != nil {
		m["requested_reasoning_effort"] = *e.RequestedReasoningEffort
	}
	if e.RequestedMaxTokens != nil {
		m["requested_max_tokens"] = *e.RequestedMaxTokens
	}
	if e.RequestedProviderOnly != nil {
		m["requested_provider_only"] = e.RequestedProviderOnly
	}
	if e.RequestedProviderAllowFallbacks != nil {
		m["requested_provider_allow_fallbacks"] = *e.RequestedProviderAllowFallbacks
	}
	if e.RequestedModelProvider != nil {
		m["requested_model_provider"] = *e.RequestedModelProvider
	}
	if e.RequestedModelAllowFallbacks != nil {
		m["requested_model_allow_fallbacks"] = *e.RequestedModelAllowFallbacks
	}
	if e.ResponseModel != nil {
		m["response_model"] = *e.ResponseModel
	}
	if e.ResponseHeaderGenerationID != nil {
		m["response_header_generation_id"] = *e.ResponseHeaderGenerationID
	}
	if e.UpstreamKeyLabel != "" {
		m["upstream_key_label"] = e.UpstreamKeyLabel
	}
	return m
}
