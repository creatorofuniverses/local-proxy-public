package sse

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

type openaiParser struct{ m Metrics }

// NewOpenAIParser returns a Parser for OpenAI-shaped SSE streams.
func NewOpenAIParser() Parser { return &openaiParser{} }

func (p *openaiParser) Result() Metrics { return p.m }

// openaiContent is the shape of a stream chunk's choices[].delta. A
// non-stream response carries the analogous field as choices[].message, but
// Metrics has no field for body text, so ParseOpenAIResponse never parses it.
type openaiContent struct {
	Content          string          `json:"content"`
	Reasoning        string          `json:"reasoning"`
	ReasoningContent string          `json:"reasoning_content"`
	ToolCalls        json.RawMessage `json:"tool_calls"`
}

type openaiUsage struct {
	PromptTokens      int64    `json:"prompt_tokens"`
	CompletionTokens  int64    `json:"completion_tokens"`
	Cost              *float64 `json:"cost"`
	CompletionDetails *struct {
		ReasoningTokens int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	PromptDetails *struct {
		CachedTokens int64 `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

type openaiChunk struct {
	ID       string `json:"id"`
	Model    string `json:"model"`
	Provider string `json:"provider"`
	// Error is raw because its shape varies: an object for OpenRouter, but a
	// JSON string wrapping {"error":{...}} for RouterAI in-band failures.
	Error   json.RawMessage `json:"error"`
	Choices []struct {
		Delta              openaiContent `json:"delta"`
		FinishReason       string        `json:"finish_reason"`
		NativeFinishReason string        `json:"native_finish_reason"`
	} `json:"choices"`
	Usage *openaiUsage `json:"usage"`
}

func (p *openaiParser) Feed(fr Frame, now time.Time) {
	if bytes.Equal(bytes.TrimSpace(fr.Data), []byte("[DONE]")) {
		p.m.Terminated = true
		return
	}
	var c openaiChunk
	if !decodeOpenAIChunk(fr.Data, &c) {
		return // повреждённый чанк не должен ронять сбор метрик
	}
	applyInbandError(&p.m, c.Error)
	if c.ID != "" && p.m.GenerationID == "" {
		p.m.GenerationID = c.ID
	}
	captureResponseModel(&p.m.ResponseModel, c.Model)
	if c.Provider != "" && p.m.UpstreamProvider == "" {
		p.m.UpstreamProvider = c.Provider
	}
	for _, ch := range c.Choices {
		if !p.m.HasFirstOutput && isUsefulOutput(ch.Delta.Content, ch.Delta.Reasoning, ch.Delta.ReasoningContent, ch.Delta.ToolCalls) {
			p.m.HasFirstOutput = true
			p.m.FirstOutputAt = now
		}
		if ch.FinishReason != "" {
			p.m.FinishReason = ch.FinishReason
			p.m.Terminated = true
			if ch.FinishReason == "error" {
				p.m.StreamError = true // in-band failure on HTTP 200 (GigaChat and others)
			}
		}
		if ch.NativeFinishReason != "" {
			p.m.NativeFinishReason = ch.NativeFinishReason
		}
	}
	applyUsage(&p.m, c.Usage)
}

// ParseOpenAIResponse parses a single non-streaming OpenAI-shaped JSON
// response body (the same shape as a stream chunk, but with "message"
// instead of "delta", and "usage" always present) into Metrics.
//
// It always returns Terminated: true, because a non-streaming response has
// no notion of being cut short. It never sets HasFirstOutput/FirstOutputAt:
// time-to-first-output is meaningless for a response that was never
// streamed, and downstream reliability logic relies on a nil/zero TTFT
// meaning "the provider never started responding".
func ParseOpenAIResponse(raw []byte) Metrics {
	var m Metrics
	m.Terminated = true

	var c openaiChunk
	if !decodeOpenAIChunk(raw, &c) {
		return m // повреждённый ответ не должен ронять сбор метрик
	}
	applyInbandError(&m, c.Error)
	if c.ID != "" {
		m.GenerationID = c.ID
	}
	captureResponseModel(&m.ResponseModel, c.Model)
	if c.Provider != "" {
		m.UpstreamProvider = c.Provider
	}
	for _, ch := range c.Choices {
		if ch.FinishReason != "" {
			m.FinishReason = ch.FinishReason
			if ch.FinishReason == "error" {
				m.StreamError = true
			}
		}
		if ch.NativeFinishReason != "" {
			m.NativeFinishReason = ch.NativeFinishReason
		}
	}
	applyUsage(&m, c.Usage)
	return m
}

func applyUsage(m *Metrics, u *openaiUsage) {
	if u == nil {
		return
	}
	m.PromptTokens = i64(u.PromptTokens)
	m.CompletionTokens = i64(u.CompletionTokens)
	if u.Cost != nil {
		m.Cost = f64(*u.Cost)
	}
	if u.CompletionDetails != nil {
		m.ReasoningTokens = i64(u.CompletionDetails.ReasoningTokens)
	}
	if u.PromptDetails != nil {
		m.CachedTokens = i64(u.PromptDetails.CachedTokens)
	}
}

// decodeOpenAIChunk reports whether raw was valid JSON. A field of an
// unexpected type does not discard the rest: encoding/json still fills every
// other field before returning *json.UnmarshalTypeError.
func decodeOpenAIChunk(raw []byte, c *openaiChunk) bool {
	err := json.Unmarshal(raw, c)
	var typeErr *json.UnmarshalTypeError
	return err == nil || errors.As(err, &typeErr)
}

// applyInbandError marks any non-null top-level error and extracts its HTTP
// status code when one is reported.
func applyInbandError(m *Metrics, raw json.RawMessage) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return
	}
	m.StreamError = true
	if m.StreamErrorStatus == 0 {
		m.StreamErrorStatus = inbandErrorStatus(raw, 0)
	}
}

// inbandErrorStatus reads code from an error object, unwrapping a JSON string
// payload and a nested {"error":{...}} envelope a bounded number of times.
func inbandErrorStatus(raw json.RawMessage, depth int) int {
	if depth > 3 {
		return 0
	}
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return inbandErrorStatus(json.RawMessage(text), depth+1)
	}
	var obj struct {
		Code  json.RawMessage `json:"code"`
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(raw, &obj) != nil {
		return 0
	}
	if code, err := strconv.Atoi(string(bytes.TrimSpace(obj.Code))); err == nil && code >= 400 && code <= 599 {
		return code
	}
	if len(obj.Error) > 0 {
		return inbandErrorStatus(obj.Error, depth+1)
	}
	return 0
}

func isUsefulOutput(content, reasoning, reasoningContent string, tools json.RawMessage) bool {
	if content != "" || reasoning != "" || reasoningContent != "" {
		return true
	}
	t := bytes.TrimSpace(tools)
	return len(t) > 0 && !bytes.Equal(t, []byte("null")) && !bytes.Equal(t, []byte("[]"))
}
