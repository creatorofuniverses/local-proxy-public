package sse

import "encoding/json"

// decisionsResponse — RouterAI decisions API (Jev): голый JSON, usage в
// форме input_tokens/output_tokens. answers не читаются вовсе — это
// содержимое, а не метрика.
type decisionsResponse struct {
	ID       string          `json:"id"`
	Model    string          `json:"model"`
	Provider string          `json:"provider"`
	Error    json.RawMessage `json:"error"`
	Usage    *struct {
		InputTokens  int64 `json:"input_tokens"`
		OutputTokens int64 `json:"output_tokens"`
	} `json:"usage"`
}

// ParseDecisionsResponse parses a single RouterAI decisions response body
// into Metrics. Like the other non-streaming parsers it always reports
// Terminated: true and never sets HasFirstOutput/FirstOutputAt.
func ParseDecisionsResponse(raw []byte) Metrics {
	var m Metrics
	m.Terminated = true

	var r decisionsResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		return m // повреждённый ответ не должен ронять сбор метрик
	}
	applyInbandError(&m, r.Error)
	m.GenerationID = r.ID
	captureResponseModel(&m.ResponseModel, r.Model)
	m.UpstreamProvider = r.Provider
	if r.Usage != nil {
		m.PromptTokens = i64(r.Usage.InputTokens)
		m.CompletionTokens = i64(r.Usage.OutputTokens)
	}
	return m
}
