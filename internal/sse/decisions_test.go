package sse

import "testing"

func TestParseDecisionsResponseExtractsIDProviderAndUsage(t *testing.T) {
	raw := []byte(`{
		"model": "typesafe/jev-1.13-20260917",
		"answers": {"artifact": {"type": "noul", "noul": 0.02}},
		"usage": {"input_tokens": 296, "output_tokens": 20},
		"id": "rai-dec-1792699007-EKRtcY4TCeymTu7wCBCJ",
		"provider": "TypeSafe"
	}`)
	m := ParseDecisionsResponse(raw)

	if m.GenerationID != "rai-dec-1792699007-EKRtcY4TCeymTu7wCBCJ" || m.UpstreamProvider != "TypeSafe" {
		t.Errorf("id/provider = %q/%q", m.GenerationID, m.UpstreamProvider)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "typesafe/jev-1.13-20260917" {
		t.Errorf("ResponseModel = %#v", m.ResponseModel)
	}
	if m.PromptTokens == nil || *m.PromptTokens != 296 {
		t.Errorf("PromptTokens = %+v", m.PromptTokens)
	}
	if m.CompletionTokens == nil || *m.CompletionTokens != 20 {
		t.Errorf("CompletionTokens = %+v", m.CompletionTokens)
	}
	if !m.Terminated || m.HasFirstOutput || m.StreamError {
		t.Errorf("terminated/firstOutput/streamError = %v/%v/%v", m.Terminated, m.HasFirstOutput, m.StreamError)
	}
}

func TestParseDecisionsResponseWithoutUsageLeavesTokensNil(t *testing.T) {
	m := ParseDecisionsResponse([]byte(`{"id":"rai-dec-1","model":"typesafe/jev-1.13"}`))
	if m.PromptTokens != nil || m.CompletionTokens != nil {
		t.Errorf("tokens = %+v/%+v, want nil when usage is absent", m.PromptTokens, m.CompletionTokens)
	}
}

func TestParseDecisionsResponseDetectsErrorObject(t *testing.T) {
	m := ParseDecisionsResponse([]byte(`{"error":"state is missing"}`))
	if !m.StreamError {
		t.Error("an error body must be flagged as an in-band error")
	}
}

func TestParseDecisionsResponseMalformedJSONDoesNotPanic(t *testing.T) {
	m := ParseDecisionsResponse([]byte(`{"id":`))
	if !m.Terminated || m.GenerationID != "" {
		t.Errorf("malformed body: %+v", m)
	}
}
