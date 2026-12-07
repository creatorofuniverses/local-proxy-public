package sse

import (
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)

func TestOpenAIFirstOutputCountsToolCallsAndReasoning(t *testing.T) {
	// Спека, раздел 7: ttft считается по ЛЮБОМУ полезному выходу,
	// иначе tool-only ответ выглядит как молчание провайдера.
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"role":"assistant"}}]}`)}, t0)
	if p.Result().HasFirstOutput {
		t.Fatal("role-only delta must not count as first output")
	}
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`)}, t0.Add(time.Second))
	m := p.Result()
	if !m.HasFirstOutput || !m.FirstOutputAt.Equal(t0.Add(time.Second)) {
		t.Fatalf("tool_calls delta must set first output; got %+v", m)
	}
}

func TestOpenAIFirstOutputCountsReasoningContent(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"reasoning_content":"checking"}}]}`)}, t0)

	m := p.Result()
	if !m.HasFirstOutput {
		t.Fatal("reasoning_content delta must set HasFirstOutput")
	}
	if !m.FirstOutputAt.Equal(t0) {
		t.Errorf("FirstOutputAt = %v, want %v", m.FirstOutputAt, t0)
	}
}

func TestOpenAICollectsProviderUsageAndTermination(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"id":"gen-1","model":"deepseek/deepseek-v4-flash","provider":"Fireworks","choices":[{"delta":{"content":"hi"}}]}`)}, t0)
	p.Feed(Frame{Data: []byte(`{"model":"must-not-replace-first","choices":[{"delta":{},"finish_reason":"stop","native_finish_reason":"eos"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"cost":0.5,"completion_tokens_details":{"reasoning_tokens":3},"prompt_tokens_details":{"cached_tokens":2}}}`)}, t0)
	p.Feed(Frame{Data: []byte(`[DONE]`)}, t0)

	m := p.Result()
	if m.GenerationID != "gen-1" || m.UpstreamProvider != "Fireworks" {
		t.Errorf("id/provider = %q/%q", m.GenerationID, m.UpstreamProvider)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "deepseek/deepseek-v4-flash" {
		t.Errorf("ResponseModel = %#v, want first reported model", m.ResponseModel)
	}
	if m.FinishReason != "stop" || m.NativeFinishReason != "eos" {
		t.Errorf("finish = %q/%q", m.FinishReason, m.NativeFinishReason)
	}
	if *m.PromptTokens != 10 || *m.CompletionTokens != 5 || *m.ReasoningTokens != 3 || *m.CachedTokens != 2 {
		t.Errorf("tokens = %+v", m)
	}
	if *m.Cost != 0.5 {
		t.Errorf("cost = %v", *m.Cost)
	}
	if !m.Terminated {
		t.Error("Terminated must be true after [DONE]")
	}
}

func TestOpenAITerminatedByFinishReasonWithoutDone(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"x"},"finish_reason":"stop"}]}`)}, t0)
	if !p.Result().Terminated {
		t.Error("finish_reason alone must terminate an OpenAI stream")
	}
}

func TestOpenAIDetectsErrorEventDespiteHTTP200(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"error":{"code":500,"message":"upstream exploded"}}`)}, t0)
	if !p.Result().StreamError {
		t.Error("an error object inside the stream must set StreamError")
	}
}

// --- ParseOpenAIResponse: single non-streaming JSON body ---

func TestParseOpenAIResponseExtractsProviderIDAndUsage(t *testing.T) {
	raw := []byte(`{
		"id": "gen-2",
		"model": "deepseek/deepseek-v4-flash",
		"provider": "Together",
		"choices": [{"message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop", "native_finish_reason": "stop"}],
		"usage": {
			"prompt_tokens": 7,
			"completion_tokens": 3,
			"cost": 0.02,
			"completion_tokens_details": {"reasoning_tokens": 1},
			"prompt_tokens_details": {"cached_tokens": 4}
		}
	}`)
	m := ParseOpenAIResponse(raw)

	if m.GenerationID != "gen-2" || m.UpstreamProvider != "Together" {
		t.Errorf("id/provider = %q/%q", m.GenerationID, m.UpstreamProvider)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "deepseek/deepseek-v4-flash" {
		t.Errorf("ResponseModel = %#v", m.ResponseModel)
	}
	if m.FinishReason != "stop" || m.NativeFinishReason != "stop" {
		t.Errorf("finish = %q/%q", m.FinishReason, m.NativeFinishReason)
	}
	if m.PromptTokens == nil || *m.PromptTokens != 7 {
		t.Errorf("PromptTokens = %+v", m.PromptTokens)
	}
	if m.CompletionTokens == nil || *m.CompletionTokens != 3 {
		t.Errorf("CompletionTokens = %+v", m.CompletionTokens)
	}
	if m.ReasoningTokens == nil || *m.ReasoningTokens != 1 {
		t.Errorf("ReasoningTokens = %+v", m.ReasoningTokens)
	}
	if m.CachedTokens == nil || *m.CachedTokens != 4 {
		t.Errorf("CachedTokens = %+v", m.CachedTokens)
	}
	if m.Cost == nil || *m.Cost != 0.02 {
		t.Errorf("Cost = %+v", m.Cost)
	}
}

func TestParseOpenAIResponseDoesNotStoreOverlongModel(t *testing.T) {
	raw := []byte(`{"model":"` + strings.Repeat("m", 257) + `"}`)

	m := ParseOpenAIResponse(raw)
	if m.ResponseModel != nil {
		t.Errorf("ResponseModel = %q, want nil for overlong model", *m.ResponseModel)
	}
}

func TestParseOpenAIResponseAlwaysTerminatedAndNoTTFT(t *testing.T) {
	raw := []byte(`{"id":"gen-3","provider":"OpenAI","choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	m := ParseOpenAIResponse(raw)

	if !m.Terminated {
		t.Error("a non-streaming response must always be Terminated")
	}
	if m.HasFirstOutput {
		t.Error("TTFT is meaningless for a non-streamed response; HasFirstOutput must stay false")
	}
	if !m.FirstOutputAt.IsZero() {
		t.Errorf("FirstOutputAt must stay zero, got %v", m.FirstOutputAt)
	}
}

func TestParseOpenAIResponseDetectsErrorObject(t *testing.T) {
	raw := []byte(`{"error":{"code":500,"message":"upstream exploded"}}`)
	m := ParseOpenAIResponse(raw)

	if !m.StreamError {
		t.Error("an error object in a non-streaming response must set StreamError")
	}
	if !m.Terminated {
		t.Error("Terminated must still be true even when the response is an error object")
	}
}

func TestParseOpenAIResponseDetectsStringEncodedErrorWithStatus(t *testing.T) {
	// RouterAI returns provider failures with HTTP 200 and an error field that
	// is a JSON string wrapping the real error object.
	raw := []byte(`{"error":"{\"error\":{\"message\":\"Provider returned error\",\"code\":429,\"metadata\":{\"provider_name\":\"DeepInfra\",\"provider_error_code\":\"engine_overloaded\"}}}"}`)
	m := ParseOpenAIResponse(raw)

	if !m.StreamError {
		t.Fatal("a string-encoded error in a non-streaming response must set StreamError")
	}
	if m.StreamErrorStatus != 429 {
		t.Errorf("StreamErrorStatus = %d, want 429", m.StreamErrorStatus)
	}
	if !m.Terminated {
		t.Error("Terminated must still be true for an error response")
	}
}

func TestParseOpenAIResponseErrorObjectCarriesNumericStatus(t *testing.T) {
	m := ParseOpenAIResponse([]byte(`{"error":{"code":502,"message":"upstream exploded"}}`))
	if m.StreamErrorStatus != 502 {
		t.Errorf("StreamErrorStatus = %d, want 502", m.StreamErrorStatus)
	}
}

func TestParseOpenAIResponseErrorWithoutHTTPStatusCodeLeavesStatusZero(t *testing.T) {
	for _, raw := range []string{
		`{"error":{"code":"rate_limit_exceeded","message":"slow down"}}`,
		`{"error":{"code":200,"message":"not an HTTP failure status"}}`,
		`{"error":"plain text failure"}`,
	} {
		m := ParseOpenAIResponse([]byte(raw))
		if !m.StreamError {
			t.Errorf("%s: StreamError = false, want true", raw)
		}
		if m.StreamErrorStatus != 0 {
			t.Errorf("%s: StreamErrorStatus = %d, want 0", raw, m.StreamErrorStatus)
		}
	}
}

func TestParseOpenAIResponseNullErrorIsNotAnError(t *testing.T) {
	m := ParseOpenAIResponse([]byte(`{"id":"gen-1","error":null,"choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`))
	if m.StreamError {
		t.Error("error:null must not set StreamError")
	}
}

func TestOpenAIStreamDetectsStringEncodedErrorWithStatus(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"error":"{\"error\":{\"message\":\"Provider returned error\",\"code\":429}}"}`)}, t0)

	m := p.Result()
	if !m.StreamError {
		t.Fatal("a string-encoded error chunk must set StreamError")
	}
	if m.StreamErrorStatus != 429 {
		t.Errorf("StreamErrorStatus = %d, want 429", m.StreamErrorStatus)
	}
}

func TestParseOpenAIResponseMalformedJSONDoesNotPanic(t *testing.T) {
	m := ParseOpenAIResponse([]byte(`{not json`))
	if !m.Terminated {
		t.Error("even an unparseable body must report Terminated: true")
	}
}

// --- Feed: first-output latch and malformed-chunk resilience ---

func TestOpenAIFirstOutputIsNotOverwrittenByLaterChunks(t *testing.T) {
	// FirstOutputAt must stay pinned to the FIRST useful chunk. If a later
	// chunk were allowed to overwrite it, ttft_ms would silently become the
	// total stream duration instead of time-to-first-output.
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"a"}}]}`)}, t0)
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"b"}}]}`)}, t0.Add(time.Second))
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"c"}}]}`)}, t0.Add(2*time.Second))

	m := p.Result()
	if !m.HasFirstOutput {
		t.Fatal("HasFirstOutput must be true after a content delta")
	}
	if !m.FirstOutputAt.Equal(t0) {
		t.Errorf("FirstOutputAt must stay pinned to the first chunk's time; got %v, want %v", m.FirstOutputAt, t0)
	}
}

func TestOpenAIContentOnlyDeltaSetsFirstOutput(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"hello"}}]}`)}, t0)

	m := p.Result()
	if !m.HasFirstOutput {
		t.Fatal("a content-only delta must set HasFirstOutput")
	}
	if !m.FirstOutputAt.Equal(t0) {
		t.Errorf("FirstOutputAt = %v, want %v", m.FirstOutputAt, t0)
	}
}

func TestOpenAIFeedSkipsMalformedChunk(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{not valid json`)}, t0)

	m := p.Result()
	if m.HasFirstOutput || m.GenerationID != "" || m.UpstreamProvider != "" || m.Terminated || m.StreamError {
		t.Fatalf("malformed chunk must not set anything; got %+v", m)
	}

	p.Feed(Frame{Data: []byte(`{"id":"gen-9","choices":[{"delta":{"content":"hi"}}]}`)}, t0.Add(time.Second))
	m = p.Result()
	if !m.HasFirstOutput || !m.FirstOutputAt.Equal(t0.Add(time.Second)) || m.GenerationID != "gen-9" {
		t.Fatalf("a well-formed chunk after a malformed one must still be processed; got %+v", m)
	}
}

func TestOpenAIFinishReasonErrorIsStreamError(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{},"finish_reason":"error"}]}`)}, t0)
	m := p.Result()
	if !m.StreamError || m.StreamErrorStatus != 0 || !m.Terminated || m.FinishReason != "error" {
		t.Errorf("got StreamError=%v status=%d Terminated=%v FinishReason=%q", m.StreamError, m.StreamErrorStatus, m.Terminated, m.FinishReason)
	}
}

func TestParseOpenAIResponseFinishReasonErrorIsStreamError(t *testing.T) {
	m := ParseOpenAIResponse([]byte(`{"choices":[{"message":{"role":"assistant","content":""},"finish_reason":"error"}]}`))
	if !m.StreamError || m.StreamErrorStatus != 0 || !m.Terminated || m.FinishReason != "error" {
		t.Errorf("got StreamError=%v status=%d Terminated=%v FinishReason=%q", m.StreamError, m.StreamErrorStatus, m.Terminated, m.FinishReason)
	}
}

func TestGigaChatStreamWithoutDoneTerminates(t *testing.T) {
	p := NewOpenAIParser()
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{"content":"Hi","role":"assistant"},"index":0}],"created":1,"model":"GigaChat:2.0.28.2","object":"chat.completion"}`)}, t0)
	p.Feed(Frame{Data: []byte(`{"choices":[{"delta":{},"index":0,"finish_reason":"stop"}],"created":1,"model":"GigaChat:2.0.28.2","object":"chat.completion","usage":{"prompt_tokens":18,"completion_tokens":5,"total_tokens":23,"precached_prompt_tokens":0}}`)}, t0)
	m := p.Result()
	if !m.Terminated || m.StreamError {
		t.Errorf("Terminated=%v StreamError=%v", m.Terminated, m.StreamError)
	}
	if m.PromptTokens == nil || *m.PromptTokens != 18 || m.CompletionTokens == nil || *m.CompletionTokens != 5 {
		t.Errorf("tokens = %v/%v, want 18/5", m.PromptTokens, m.CompletionTokens)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "GigaChat:2.0.28.2" {
		t.Errorf("ResponseModel = %v", m.ResponseModel)
	}
}
