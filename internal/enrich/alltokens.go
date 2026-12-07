package enrich

import (
	"context"
	"encoding/json"
	"net/url"
)

type allTokensAdapter struct{ adapterBase }

type allTokensExplanation struct {
	ProviderName string `json:"provider_name"`
	Model        string `json:"model"`
}

func (a *allTokensAdapter) Lookup(ctx context.Context, lookupID string) (Result, *Failure) {
	lookupID, ok := validLookupID(lookupID)
	if !ok {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	body, failure := a.get(ctx, a.lookupURL("/api/v1/route/explain", url.Values{"generation_id": {lookupID}}))
	if failure != nil {
		return Result{}, failure
	}
	var payload struct {
		allTokensExplanation
		Data *allTokensExplanation `json:"data"`
	}
	if json.Unmarshal(body, &payload) != nil {
		return Result{}, &Failure{Class: ErrorSchema}
	}
	explanation := payload.allTokensExplanation
	if explanation.ProviderName == "" && payload.Data != nil {
		explanation = *payload.Data
	}
	provider, ok := typedString(explanation.ProviderName)
	if !ok {
		if explanation.ProviderName == "" {
			return Result{}, &Failure{Class: ErrorNotReady}
		}
		return Result{}, &Failure{Class: ErrorSchema}
	}
	result := Result{Provider: provider}
	if model, ok := typedString(explanation.Model); ok {
		result.Model = model
	}
	return result, nil
}
