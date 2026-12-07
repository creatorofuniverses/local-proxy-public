package enrich

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strconv"
)

type polzaAdapter struct{ adapterBase }

type polzaGeneration struct {
	FinalEndpointSlug string          `json:"finalEndpointSlug"`
	Model             string          `json:"model"`
	FinishReason      string          `json:"finishReason"`
	ClientCost        nullableDecimal `json:"clientCost"`
	AttemptsCount     *int            `json:"attemptsCount"`
	Usage             struct {
		PromptTokens     *int64 `json:"prompt_tokens"`
		CompletionTokens *int64 `json:"completion_tokens"`
		ReasoningTokens  *int64 `json:"reasoning_tokens"`
		CachedTokens     *int64 `json:"cached_tokens"`
	} `json:"usage"`
}

// nullableDecimal accepts the documented Polza string amount while remaining
// permissive toward a numeric amount from a compatible deployment.
type nullableDecimal struct{ Value *float64 }

func (d *nullableDecimal) UnmarshalJSON(raw []byte) error {
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) {
		d.Value = nil
		return nil
	}
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return err
		}
		raw = []byte(text)
	}
	value, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
		return errors.New("invalid decimal")
	}
	d.Value = &value
	return nil
}

func (a *polzaAdapter) Lookup(ctx context.Context, lookupID string) (Result, *Failure) {
	lookupID, ok := validLookupID(lookupID)
	if !ok {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	body, failure := a.get(ctx, a.lookupPathURL("/api/v1/history/generations", lookupID))
	if failure != nil {
		return Result{}, failure
	}
	var payload struct {
		polzaGeneration
		Data *polzaGeneration `json:"data"`
	}
	if json.Unmarshal(body, &payload) != nil {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	generation := payload.polzaGeneration
	if generation.FinalEndpointSlug == "" && payload.Data != nil {
		generation = *payload.Data
	}
	provider, ok := typedString(generation.FinalEndpointSlug)
	if !ok {
		if generation.FinalEndpointSlug == "" {
			return Result{}, &Failure{Class: ErrorNotReady}
		}
		return Result{}, &Failure{Class: ErrorSchema}
	}
	if !validCount(generation.Usage.PromptTokens) || !validCount(generation.Usage.CompletionTokens) ||
		!validCount(generation.Usage.ReasoningTokens) || !validCount(generation.Usage.CachedTokens) ||
		!validCost(generation.ClientCost.Value) || (generation.AttemptsCount != nil && *generation.AttemptsCount < 0) {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	result := Result{
		Provider: provider, PromptTokens: generation.Usage.PromptTokens,
		CompletionTokens: generation.Usage.CompletionTokens,
		ReasoningTokens:  generation.Usage.ReasoningTokens, CachedTokens: generation.Usage.CachedTokens,
		Cost: generation.ClientCost.Value, CostCurrency: "rub", ReportedAttemptCount: generation.AttemptsCount,
	}
	if result.Cost == nil {
		result.CostCurrency = ""
	}
	if model, ok := typedString(generation.Model); ok {
		result.Model = model
	}
	if finish, ok := typedString(generation.FinishReason); ok {
		result.NativeFinishReason = finish
	}
	return result, nil
}
