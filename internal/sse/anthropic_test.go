package sse

import (
	"strings"
	"testing"
	"time"
)

// t0 is defined in openai_test.go (same package).

func TestAnthropicNormalStreamTerminatesOnMessageStop(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "message_start", Data: []byte(`{"message":{"id":"msg_1","model":"claude-sonnet-4-5","usage":{"input_tokens":11,"cache_read_input_tokens":4}}}`)}, t0)
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"text_delta","text":"hi"}}`)}, t0.Add(2*time.Second))
	p.Feed(Frame{Event: "message_delta", Data: []byte(`{"delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":7}}`)}, t0)
	p.Feed(Frame{Event: "message_stop", Data: []byte(`{}`)}, t0)

	m := p.Result()
	if !m.Terminated {
		t.Fatal("message_stop must terminate the stream — otherwise every valid Anthropic stream is stream_broken")
	}
	if m.GenerationID != "msg_1" {
		t.Errorf("GenerationID = %q, want msg_1", m.GenerationID)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "claude-sonnet-4-5" {
		t.Errorf("ResponseModel = %#v", m.ResponseModel)
	}
	if *m.PromptTokens != 11 || *m.CompletionTokens != 7 || *m.CachedTokens != 4 {
		t.Errorf("tokens = %+v", m)
	}
	if m.FinishReason != "end_turn" {
		t.Errorf("FinishReason = %q", m.FinishReason)
	}
	if !m.HasFirstOutput || !m.FirstOutputAt.Equal(t0.Add(2*time.Second)) {
		t.Errorf("first output = %v/%v", m.HasFirstOutput, m.FirstOutputAt)
	}
}

func TestAnthropicToolUseDeltaCountsAsFirstOutput(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"input_json_delta","partial_json":"{\"a\":"}}`)}, t0)
	if !p.Result().HasFirstOutput {
		t.Error("input_json_delta must count as first output")
	}
}

func TestAnthropicStreamWithoutMessageStopIsNotTerminated(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "message_start", Data: []byte(`{"message":{"id":"msg_2"}}`)}, t0)
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"text_delta","text":"partial"}}`)}, t0)
	if p.Result().Terminated {
		t.Error("a stream cut before message_stop must not be marked terminated")
	}
}

func TestAnthropicErrorEvent(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "error", Data: []byte(`{"error":{"type":"overloaded_error"}}`)}, t0)
	if !p.Result().StreamError {
		t.Error("error event must set StreamError")
	}
}

// --- Additional coverage beyond the brief's four tests ---

func TestAnthropicErrorEventDoesNotImplyTermination(t *testing.T) {
	// A guard the brief's own test doesn't pin down: an "error" event must
	// not be mistaken for a termination signal. Only message_stop
	// terminates an Anthropic stream; an error without a following
	// message_stop is a genuinely broken stream.
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "error", Data: []byte(`{"error":{"type":"overloaded_error"}}`)}, t0)
	m := p.Result()
	if !m.StreamError {
		t.Error("StreamError must be true")
	}
	if m.Terminated {
		t.Error("an error event alone must not set Terminated — that would hide a broken stream as a success")
	}
}

func TestAnthropicThinkingDeltaCountsAsFirstOutput(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"thinking_delta","thinking":"pondering..."}}`)}, t0)
	if !p.Result().HasFirstOutput {
		t.Error("thinking_delta must count as first output")
	}
}

func TestAnthropicFirstOutputIsNotOverwrittenByLaterChunks(t *testing.T) {
	// FirstOutputAt must stay pinned to the FIRST useful delta. If a later
	// delta were allowed to overwrite it, ttft_ms would silently become the
	// total stream duration instead of time-to-first-output. This is the
	// exact class of latching bug Task 4's review found.
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"text_delta","text":"a"}}`)}, t0)
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"text_delta","text":"b"}}`)}, t0.Add(time.Second))
	p.Feed(Frame{Event: "content_block_delta", Data: []byte(`{"delta":{"type":"text_delta","text":"c"}}`)}, t0.Add(2*time.Second))

	m := p.Result()
	if !m.HasFirstOutput {
		t.Fatal("HasFirstOutput must be true after a text delta")
	}
	if !m.FirstOutputAt.Equal(t0) {
		t.Errorf("FirstOutputAt must stay pinned to the first chunk's time; got %v, want %v", m.FirstOutputAt, t0)
	}
}

func TestAnthropicFeedSkipsMalformedFrame(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "message_start", Data: []byte(`{not valid json`)}, t0)

	m := p.Result()
	if m.HasFirstOutput || m.GenerationID != "" || m.Terminated || m.StreamError {
		t.Fatalf("malformed frame must not set anything; got %+v", m)
	}

	p.Feed(Frame{Event: "message_start", Data: []byte(`{"message":{"id":"msg_9"}}`)}, t0.Add(time.Second))
	m = p.Result()
	if m.GenerationID != "msg_9" {
		t.Fatalf("a well-formed frame after a malformed one must still be processed; got %+v", m)
	}
}

func TestAnthropicGenerationIDLatchedAcrossFrames(t *testing.T) {
	p := NewAnthropicParser()
	p.Feed(Frame{Event: "message_start", Data: []byte(`{"message":{"id":"msg_first"}}`)}, t0)
	p.Feed(Frame{Event: "message_start", Data: []byte(`{"message":{"id":"msg_second"}}`)}, t0.Add(time.Second))

	if got := p.Result().GenerationID; got != "msg_first" {
		t.Errorf("GenerationID = %q, want the first-seen id msg_first", got)
	}
}

// --- ParseAnthropicResponse: single non-streaming JSON body ---

func TestParseAnthropicResponseExtractsIDUsageAndStopReason(t *testing.T) {
	raw := []byte(`{
		"id": "msg_01XyZ",
		"type": "message",
		"role": "assistant",
		"content": [{"type": "text", "text": "hello"}],
		"model": "claude-opus-4",
		"stop_reason": "end_turn",
		"stop_sequence": null,
		"usage": {
			"input_tokens": 10,
			"output_tokens": 25,
			"cache_read_input_tokens": 3
		}
	}`)
	m := ParseAnthropicResponse(raw)

	if m.GenerationID != "msg_01XyZ" {
		t.Errorf("GenerationID = %q, want msg_01XyZ", m.GenerationID)
	}
	if m.ResponseModel == nil || *m.ResponseModel != "claude-opus-4" {
		t.Errorf("ResponseModel = %#v", m.ResponseModel)
	}
	if m.FinishReason != "end_turn" {
		t.Errorf("FinishReason = %q, want end_turn", m.FinishReason)
	}
	if m.PromptTokens == nil || *m.PromptTokens != 10 {
		t.Errorf("PromptTokens = %+v", m.PromptTokens)
	}
	if m.CompletionTokens == nil || *m.CompletionTokens != 25 {
		t.Errorf("CompletionTokens = %+v", m.CompletionTokens)
	}
	if m.CachedTokens == nil || *m.CachedTokens != 3 {
		t.Errorf("CachedTokens = %+v", m.CachedTokens)
	}
}

func TestParseAnthropicResponseDoesNotStoreOverlongModel(t *testing.T) {
	raw := []byte(`{"model":"` + strings.Repeat("m", 257) + `"}`)

	m := ParseAnthropicResponse(raw)
	if m.ResponseModel != nil {
		t.Errorf("ResponseModel = %q, want nil for overlong model", *m.ResponseModel)
	}
}

func TestParseAnthropicResponseWithoutCacheTokensLeavesCachedTokensNil(t *testing.T) {
	raw := []byte(`{"id":"msg_2","stop_reason":"end_turn","usage":{"input_tokens":5,"output_tokens":2}}`)
	m := ParseAnthropicResponse(raw)

	if m.CachedTokens != nil {
		t.Errorf("CachedTokens = %+v, want nil when the field is absent", m.CachedTokens)
	}
}

func TestParseAnthropicResponseAlwaysTerminatedAndNoTTFT(t *testing.T) {
	raw := []byte(`{"id":"msg_3","stop_reason":"end_turn","usage":{"input_tokens":1,"output_tokens":1}}`)
	m := ParseAnthropicResponse(raw)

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

func TestParseAnthropicResponseDetectsErrorObject(t *testing.T) {
	raw := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"upstream exploded"}}`)
	m := ParseAnthropicResponse(raw)

	if !m.StreamError {
		t.Error("an error object in a non-streaming response must set StreamError")
	}
	if !m.Terminated {
		t.Error("Terminated must still be true even when the response is an error object")
	}
}

func TestParseAnthropicResponseMalformedJSONDoesNotPanic(t *testing.T) {
	m := ParseAnthropicResponse([]byte(`{not json`))
	if !m.Terminated {
		t.Error("even an unparseable body must report Terminated: true")
	}
	if m.HasFirstOutput {
		t.Error("a malformed body must not set HasFirstOutput")
	}
}
