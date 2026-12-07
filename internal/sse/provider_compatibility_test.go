package sse

import (
	"testing"
	"time"
)

func TestDocumentedProviderChatResponsesMatchOpenAIParser(t *testing.T) {
	tests := []struct {
		name             string
		raw              string
		generationID     string
		model            string
		upstreamProvider string
		finishReason     string
		promptTokens     int64
		completionTokens int64
		reasoningTokens  *int64
		cachedTokens     *int64
		cost             *float64
	}{
		{
			name:             "Polza exposes the selected backend and detailed usage",
			raw:              `{"id":"gen_581761234567890123","object":"chat.completion","created":1703001234,"model":"openai/gpt-4o","provider":"OpenAI","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":50,"total_tokens":60,"completion_tokens_details":{"reasoning_tokens":100},"prompt_tokens_details":{"cached_tokens":0},"cost_rub":0.04131306,"cost":0.04131306}}`,
			generationID:     "gen_581761234567890123",
			model:            "openai/gpt-4o",
			upstreamProvider: "OpenAI",
			finishReason:     "stop",
			promptTokens:     10,
			completionTokens: 50,
			reasoningTokens:  compatibilityI64(100),
			cachedTokens:     compatibilityI64(0),
			cost:             compatibilityF64(0.04131306),
		},
		{
			name:             "provod exposes standard completion fields without a backend",
			raw:              `{"id":"chatcmpl_example","object":"chat.completion","created":1786651200,"model":"openai/gpt-5.4","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":8,"completion_tokens":1,"total_tokens":9}}`,
			generationID:     "chatcmpl_example",
			model:            "openai/gpt-5.4",
			finishReason:     "stop",
			promptTokens:     8,
			completionTokens: 1,
		},
		{
			name:             "AllTokens exposes model usage and cost without a backend",
			raw:              `{"id":"gen-alltokens","object":"chat.completion","model":"openai/gpt-4.1-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":24,"completion_tokens":13,"total_tokens":37,"cost":0.72}}`,
			generationID:     "gen-alltokens",
			model:            "openai/gpt-4.1-mini",
			finishReason:     "stop",
			promptTokens:     24,
			completionTokens: 13,
			cost:             compatibilityF64(0.72),
		},
		{
			name:             "DeepSeek reports cache hits and reasoning tokens without cost or backend",
			raw:              `{"id":"930c60df-bf64-41c9-a88e-3ec75f81e00e","choices":[{"finish_reason":"stop","index":0,"message":{"content":"ok","reasoning_content":"checking","role":"assistant"},"logprobs":null}],"created":1705651092,"model":"deepseek-flash","object":"chat.completion","system_fingerprint":"fp_7a09fdf9c2","usage":{"completion_tokens":10,"prompt_tokens":16,"total_tokens":26,"prompt_tokens_details":{"cached_tokens":4},"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":12,"completion_tokens_details":{"reasoning_tokens":7}}}`,
			generationID:     "930c60df-bf64-41c9-a88e-3ec75f81e00e",
			model:            "deepseek-flash",
			finishReason:     "stop",
			promptTokens:     16,
			completionTokens: 10,
			reasoningTokens:  compatibilityI64(7),
			cachedTokens:     compatibilityI64(4),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := ParseOpenAIResponse([]byte(tt.raw))
			if m.GenerationID != tt.generationID || m.UpstreamProvider != tt.upstreamProvider {
				t.Errorf("id/provider = %q/%q, want %q/%q", m.GenerationID, m.UpstreamProvider, tt.generationID, tt.upstreamProvider)
			}
			if m.ResponseModel == nil || *m.ResponseModel != tt.model {
				t.Errorf("ResponseModel = %#v, want %q", m.ResponseModel, tt.model)
			}
			if m.FinishReason != tt.finishReason {
				t.Errorf("FinishReason = %q, want %q", m.FinishReason, tt.finishReason)
			}
			assertCompatibilityI64(t, "PromptTokens", m.PromptTokens, &tt.promptTokens)
			assertCompatibilityI64(t, "CompletionTokens", m.CompletionTokens, &tt.completionTokens)
			assertCompatibilityI64(t, "ReasoningTokens", m.ReasoningTokens, tt.reasoningTokens)
			assertCompatibilityI64(t, "CachedTokens", m.CachedTokens, tt.cachedTokens)
			assertCompatibilityF64(t, "Cost", m.Cost, tt.cost)
		})
	}
}

func TestDocumentedProviderChatStreamsMatchOpenAIParser(t *testing.T) {
	tests := []struct {
		name             string
		chunks           []string
		generationID     string
		model            string
		finishReason     string
		promptTokens     *int64
		completionTokens *int64
		cost             *float64
	}{
		{
			name: "Polza stream carries usage before done",
			chunks: []string{
				`{"id":"gen-polza","object":"chat.completion.chunk","model":"openai/gpt-4o","choices":[{"index":0,"delta":{"content":"ok"}}]}`,
				`{"id":"gen-polza","object":"chat.completion.chunk","model":"openai/gpt-4o","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":20,"total_tokens":30,"cost_rub":0.015,"cost":0.015}}`,
			},
			generationID:     "gen-polza",
			model:            "openai/gpt-4o",
			promptTokens:     compatibilityI64(10),
			completionTokens: compatibilityI64(20),
			cost:             compatibilityF64(0.015),
		},
		{
			name: "provod stream terminates with finish reason and done",
			chunks: []string{
				`{"id":"chatcmpl_provod","object":"chat.completion.chunk","model":"openai/gpt-5.4","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]}`,
				`{"id":"chatcmpl_provod","object":"chat.completion.chunk","model":"openai/gpt-5.4","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`,
			},
			generationID: "chatcmpl_provod",
			model:        "openai/gpt-5.4",
			finishReason: "stop",
		},
		{
			name: "AllTokens OpenAI-compatible stream terminates at done",
			chunks: []string{
				`{"id":"gen-alltokens-stream","object":"chat.completion.chunk","model":"openai/gpt-4.1-mini","choices":[{"index":0,"delta":{"content":"ok"}}]}`,
			},
			generationID: "gen-alltokens-stream",
			model:        "openai/gpt-4.1-mini",
		},
		{
			name: "DeepSeek stream carries usage in the finishing chunk",
			chunks: []string{
				`{"id":"1f633d8bfc032625086f14113c411638","choices":[{"index":0,"delta":{"content":"","role":"assistant"},"finish_reason":null,"logprobs":null}],"created":1718345013,"model":"deepseek-flash","system_fingerprint":"fp_a49d71b8a1","object":"chat.completion.chunk"}`,
				`{"id":"1f633d8bfc032625086f14113c411638","choices":[{"index":0,"delta":{"reasoning_content":"checking"},"finish_reason":null,"logprobs":null}],"created":1718345013,"model":"deepseek-flash","system_fingerprint":"fp_a49d71b8a1","object":"chat.completion.chunk"}`,
				`{"id":"1f633d8bfc032625086f14113c411638","choices":[{"index":0,"delta":{"content":""},"finish_reason":"stop","logprobs":null}],"created":1718345013,"model":"deepseek-flash","object":"chat.completion.chunk","system_fingerprint":"fp_a49d71b8a1","usage":{"completion_tokens":9,"prompt_tokens":17,"total_tokens":26,"prompt_tokens_details":{"cached_tokens":0},"prompt_cache_hit_tokens":0,"prompt_cache_miss_tokens":17}}`,
			},
			generationID:     "1f633d8bfc032625086f14113c411638",
			model:            "deepseek-flash",
			finishReason:     "stop",
			promptTokens:     compatibilityI64(17),
			completionTokens: compatibilityI64(9),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewOpenAIParser()
			for i, chunk := range tt.chunks {
				p.Feed(Frame{Data: []byte(chunk)}, t0.Add(time.Duration(i)*time.Millisecond))
			}
			p.Feed(Frame{Data: []byte(`[DONE]`)}, t0.Add(time.Second))
			m := p.Result()
			if m.GenerationID != tt.generationID {
				t.Errorf("GenerationID = %q, want %q", m.GenerationID, tt.generationID)
			}
			if m.ResponseModel == nil || *m.ResponseModel != tt.model {
				t.Errorf("ResponseModel = %#v, want %q", m.ResponseModel, tt.model)
			}
			if m.FinishReason != tt.finishReason {
				t.Errorf("FinishReason = %q, want %q", m.FinishReason, tt.finishReason)
			}
			assertCompatibilityI64(t, "PromptTokens", m.PromptTokens, tt.promptTokens)
			assertCompatibilityI64(t, "CompletionTokens", m.CompletionTokens, tt.completionTokens)
			assertCompatibilityF64(t, "Cost", m.Cost, tt.cost)
			if !m.Terminated {
				t.Error("documented [DONE] marker did not terminate stream")
			}
		})
	}
}

func compatibilityI64(v int64) *int64     { return &v }
func compatibilityF64(v float64) *float64 { return &v }

func assertCompatibilityI64(t *testing.T, name string, got, want *int64) {
	t.Helper()
	if got == nil || want == nil {
		if got != nil || want != nil {
			t.Errorf("%s = %#v, want %#v", name, got, want)
		}
		return
	}
	if *got != *want {
		t.Errorf("%s = %d, want %d", name, *got, *want)
	}
}

func assertCompatibilityF64(t *testing.T, name string, got, want *float64) {
	t.Helper()
	if got == nil || want == nil {
		if got != nil || want != nil {
			t.Errorf("%s = %#v, want %#v", name, got, want)
		}
		return
	}
	if *got != *want {
		t.Errorf("%s = %v, want %v", name, *got, *want)
	}
}
