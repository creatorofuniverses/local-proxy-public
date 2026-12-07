package sse

import (
	"encoding/json"
	"time"
)

type anthropicParser struct{ m Metrics }

// NewAnthropicParser returns a Parser for Anthropic-shaped SSE streams.
//
// Anthropic streams carry neither finish_reason nor [DONE]; the stream
// terminates on the message_stop event and on nothing else. A stream cut
// before message_stop is genuinely broken and must not be reported as
// terminated — treating any other predicate as terminal would mark every
// valid Anthropic stream as broken.
func NewAnthropicParser() Parser { return &anthropicParser{} }

func (p *anthropicParser) Result() Metrics { return p.m }

type anthropicMessageUsage struct {
	InputTokens          int64 `json:"input_tokens"`
	CacheReadInputTokens int64 `json:"cache_read_input_tokens"`
}

type anthropicDeltaUsage struct {
	OutputTokens int64 `json:"output_tokens"`
}

// anthropicEvent covers the union of fields used across message_start,
// content_block_delta and message_delta payloads. Only numbers, ids and
// enum-ish strings are captured — never message content.
type anthropicEvent struct {
	Message *struct {
		ID    string                 `json:"id"`
		Model string                 `json:"model"`
		Usage *anthropicMessageUsage `json:"usage"`
	} `json:"message"`
	Delta *struct {
		Text        string `json:"text"`
		Thinking    string `json:"thinking"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
	} `json:"delta"`
	Usage *anthropicDeltaUsage `json:"usage"`
}

func (p *anthropicParser) Feed(fr Frame, now time.Time) {
	switch fr.Event {
	case "error":
		// An error event means upstream failure despite HTTP 200. It is
		// NOT a termination signal: only message_stop terminates a valid
		// Anthropic stream, so a stream that errors without ever reaching
		// message_stop must stay Terminated: false — it really was cut
		// short.
		p.m.StreamError = true
		return
	case "message_stop":
		p.m.Terminated = true
		return
	}

	var e anthropicEvent
	if err := json.Unmarshal(fr.Data, &e); err != nil {
		return // malformed event must not break metric collection
	}

	switch fr.Event {
	case "message_start":
		if e.Message != nil {
			if e.Message.ID != "" && p.m.GenerationID == "" {
				p.m.GenerationID = e.Message.ID
			}
			captureResponseModel(&p.m.ResponseModel, e.Message.Model)
			if u := e.Message.Usage; u != nil {
				if p.m.PromptTokens == nil {
					p.m.PromptTokens = i64(u.InputTokens)
				}
				if u.CacheReadInputTokens > 0 && p.m.CachedTokens == nil {
					p.m.CachedTokens = i64(u.CacheReadInputTokens)
				}
			}
		}
	case "content_block_delta":
		// TTFT counts ANY useful output: text, thinking, or tool-input
		// (partial_json) deltas. A tool-only or reasoning-first answer must
		// not look like provider silence. Latched: the first useful delta
		// wins and later deltas never move FirstOutputAt.
		if e.Delta != nil && !p.m.HasFirstOutput {
			if e.Delta.Text != "" || e.Delta.Thinking != "" || e.Delta.PartialJSON != "" {
				p.m.HasFirstOutput = true
				p.m.FirstOutputAt = now
			}
		}
	case "message_delta":
		if e.Delta != nil && e.Delta.StopReason != "" {
			p.m.FinishReason = e.Delta.StopReason
		}
		if e.Usage != nil {
			p.m.CompletionTokens = i64(e.Usage.OutputTokens)
		}
	}
}

// anthropicResponseUsage is the top-level usage object of a non-streaming
// response: unlike the streaming shape, input and output tokens sit
// together on the one object.
type anthropicResponseUsage struct {
	InputTokens          int64 `json:"input_tokens"`
	OutputTokens         int64 `json:"output_tokens"`
	CacheReadInputTokens int64 `json:"cache_read_input_tokens"`
}

// anthropicResponse is the shape of a single non-streaming Anthropic
// message response: usage and stop_reason sit at the top level, unlike the
// streaming shape where they're split across message_start/message_delta.
type anthropicResponse struct {
	ID    string `json:"id"`
	Model string `json:"model"`
	Error *struct {
		Type string `json:"type"`
	} `json:"error"`
	StopReason string                  `json:"stop_reason"`
	Usage      *anthropicResponseUsage `json:"usage"`
}

// ParseAnthropicResponse parses a single non-streaming Anthropic response
// body into Metrics.
//
// It always returns Terminated: true, because a non-streaming response has
// no notion of being cut short. It never sets HasFirstOutput/FirstOutputAt:
// time-to-first-output is meaningless for a response that was never
// streamed, and downstream reliability logic (Task 12) relies on a nil TTFT
// meaning "the provider never started responding".
func ParseAnthropicResponse(raw []byte) Metrics {
	var m Metrics
	m.Terminated = true

	var r anthropicResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		return m // malformed/unparseable body must not break metric collection
	}
	if r.Error != nil {
		m.StreamError = true
	}
	if r.ID != "" {
		m.GenerationID = r.ID
	}
	captureResponseModel(&m.ResponseModel, r.Model)
	if r.StopReason != "" {
		m.FinishReason = r.StopReason
	}
	if r.Usage != nil {
		m.PromptTokens = i64(r.Usage.InputTokens)
		m.CompletionTokens = i64(r.Usage.OutputTokens)
		if r.Usage.CacheReadInputTokens > 0 {
			m.CachedTokens = i64(r.Usage.CacheReadInputTokens)
		}
	}
	return m
}
