package sse

import (
	"testing"
	"time"
)

// TestNoopParserAlwaysTerminatedAndDiscardsEverything pins NewNoopParser's
// exact contract directly at the unit level (see also
// internal/proxy/streaming_test.go's TestUnknownSurfaceStreamNeverMisreportedAsBroken
// for the end-to-end wiring): Feed must be a true no-op regardless of what
// it's fed — including an error event, which for the other two parsers
// sets Metrics.StreamError — and Result must always report Terminated:
// true so an unparsed ("other") surface is never misreported as
// stream_broken.
func TestNoopParserAlwaysTerminatedAndDiscardsEverything(t *testing.T) {
	p := NewNoopParser()

	if m := p.Result(); m != (Metrics{Terminated: true}) {
		t.Fatalf("Result() before any Feed = %+v, want only Terminated: true", m)
	}

	p.Feed(Frame{Event: "message_stop"}, time.Now())
	p.Feed(Frame{Event: "error", Data: []byte(`{"message":"boom"}`)}, time.Now())
	p.Feed(Frame{Data: []byte(`{"error":{"message":"boom"}}`)}, time.Now())
	p.Feed(Frame{Data: []byte(`[DONE]`)}, time.Now())

	if m := p.Result(); m != (Metrics{Terminated: true}) {
		t.Errorf("Result() after Feed = %+v, want unchanged (only Terminated: true) — Feed must be a no-op", m)
	}
}

// TestIsNoopDistinguishesNoopFromRealParsers pins IsNoop's contract: the
// tap (internal/proxy/tap.go) relies on it to decide whether feeding its
// Framer is pointless, so it must say yes only for NewNoopParser and no
// for every real parser.
func TestIsNoopDistinguishesNoopFromRealParsers(t *testing.T) {
	if !IsNoop(NewNoopParser()) {
		t.Error("IsNoop(NewNoopParser()) = false, want true")
	}
	if IsNoop(NewOpenAIParser()) {
		t.Error("IsNoop(NewOpenAIParser()) = true, want false")
	}
	if IsNoop(NewAnthropicParser()) {
		t.Error("IsNoop(NewAnthropicParser()) = true, want false")
	}
}
