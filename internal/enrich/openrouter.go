package enrich

import (
	"context"
	"encoding/json"
	"net/url"
)

type openRouterAdapter struct{ adapterBase }

type openRouterGeneration struct {
	Data struct {
		ProviderName           string   `json:"provider_name"`
		Model                  string   `json:"model"`
		NativeFinishReason     string   `json:"native_finish_reason"`
		NativeTokensPrompt     *int64   `json:"native_tokens_prompt"`
		NativeTokensCompletion *int64   `json:"native_tokens_completion"`
		NativeTokensReasoning  *int64   `json:"native_tokens_reasoning"`
		NativeTokensCached     *int64   `json:"native_tokens_cached"`
		TotalCost              *float64 `json:"total_cost"`
		ProviderResponses      []struct {
			ProviderName string `json:"provider_name"`
			Model        string `json:"model_permaslug"`
			HTTPStatus   *int   `json:"status"`
		} `json:"provider_responses"`
	} `json:"data"`
}

func (a *openRouterAdapter) Lookup(ctx context.Context, lookupID string) (Result, *Failure) {
	lookupID, ok := validLookupID(lookupID)
	if !ok {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	body, failure := a.get(ctx, a.lookupURL("/api/v1/generation", url.Values{"id": {lookupID}}))
	if failure != nil {
		return Result{}, failure
	}
	var payload openRouterGeneration
	if json.Unmarshal(body, &payload) != nil {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	provider, ok := typedString(payload.Data.ProviderName)
	if !ok {
		if payload.Data.ProviderName == "" {
			return Result{}, &Failure{Class: ErrorNotReady}
		}
		return Result{}, &Failure{Class: ErrorSchema}
	}
	if !validCount(payload.Data.NativeTokensPrompt) || !validCount(payload.Data.NativeTokensCompletion) ||
		!validCount(payload.Data.NativeTokensReasoning) || !validCount(payload.Data.NativeTokensCached) ||
		!validCost(payload.Data.TotalCost) {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	result := Result{
		Provider: provider, PromptTokens: payload.Data.NativeTokensPrompt,
		CompletionTokens: payload.Data.NativeTokensCompletion,
		ReasoningTokens:  payload.Data.NativeTokensReasoning, CachedTokens: payload.Data.NativeTokensCached,
		Cost: payload.Data.TotalCost, CostCurrency: "credits",
	}
	if result.Cost == nil {
		result.CostCurrency = ""
	}
	if model, ok := typedString(payload.Data.Model); ok {
		result.Model = model
	}
	if finish, ok := typedString(payload.Data.NativeFinishReason); ok {
		result.NativeFinishReason = finish
	}
	for _, raw := range payload.Data.ProviderResponses {
		attemptProvider, ok := typedString(raw.ProviderName)
		if !ok {
			continue
		}
		attempt := ProviderAttempt{Provider: attemptProvider}
		if model, ok := typedString(raw.Model); ok {
			attempt.Model = model
		}
		if raw.HTTPStatus != nil && (*raw.HTTPStatus < 100 || *raw.HTTPStatus > 599) {
			continue
		}
		attempt.HTTPStatus = raw.HTTPStatus
		result.Attempts = append(result.Attempts, attempt)
	}
	return result, nil
}
