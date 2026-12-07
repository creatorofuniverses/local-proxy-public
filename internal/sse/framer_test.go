package sse

import "testing"

func TestFramerReassemblesEventSplitMidJSON(t *testing.T) {
	f := NewFramer()
	if got := f.Feed([]byte("event: message_start\ndata: {\"ty")); len(got) != 0 {
		t.Fatalf("premature frames: %v", got)
	}
	got := f.Feed([]byte("pe\":\"message_start\"}\n\n"))
	if len(got) != 1 {
		t.Fatalf("len(frames) = %d, want 1", len(got))
	}
	if got[0].Event != "message_start" {
		t.Errorf("Event = %q, want message_start", got[0].Event)
	}
	if string(got[0].Data) != `{"type":"message_start"}` {
		t.Errorf("Data = %q", got[0].Data)
	}
}

func TestFramerHandlesMultipleEventsInOneWrite(t *testing.T) {
	f := NewFramer()
	got := f.Feed([]byte("data: {\"a\":1}\n\ndata: {\"b\":2}\n\n"))
	if len(got) != 2 {
		t.Fatalf("len(frames) = %d, want 2", len(got))
	}
	if string(got[1].Data) != `{"b":2}` {
		t.Errorf("second Data = %q", got[1].Data)
	}
}

func TestFramerConcatenatesMultipleDataLines(t *testing.T) {
	f := NewFramer()
	got := f.Feed([]byte("data: line1\ndata: line2\n\n"))
	if len(got) != 1 || string(got[0].Data) != "line1\nline2" {
		t.Fatalf("frames = %v", got)
	}
}

func TestFramerAcceptsCRLF(t *testing.T) {
	f := NewFramer()
	got := f.Feed([]byte("data: {\"a\":1}\r\n\r\n"))
	if len(got) != 1 || string(got[0].Data) != `{"a":1}` {
		t.Fatalf("frames = %v", got)
	}
}

func TestFramerIgnoresComments(t *testing.T) {
	f := NewFramer()
	got := f.Feed([]byte(": keep-alive\n\ndata: {\"a\":1}\n\n"))
	if len(got) != 1 {
		t.Fatalf("len(frames) = %d, want 1 (comment must not produce a frame)", len(got))
	}
}

func TestFramerHandlesTerminatorSplitAcrossFeeds(t *testing.T) {
	f := NewFramer()
	if got := f.Feed([]byte("data: {\"a\":1}\n")); len(got) != 0 {
		t.Fatalf("premature frames: %v", got)
	}
	got := f.Feed([]byte("\n"))
	if len(got) != 1 || string(got[0].Data) != `{"a":1}` {
		t.Fatalf("frames = %v", got)
	}
}

func TestFramerHandlesCRLFTerminatorSplitAcrossFeeds(t *testing.T) {
	f := NewFramer()
	if got := f.Feed([]byte("data: {\"a\":1}\r\n\r")); len(got) != 0 {
		t.Fatalf("premature frames: %v", got)
	}
	got := f.Feed([]byte("\n"))
	if len(got) != 1 || string(got[0].Data) != `{"a":1}` {
		t.Fatalf("frames = %v", got)
	}
}

func TestFramerHandlesByteAtATimeFeed(t *testing.T) {
	f := NewFramer()
	stream := []byte("event: message_start\ndata: {\"a\":1}\n\nevent: message_stop\ndata: {}\n\n")
	var got []Frame
	for i := 0; i < len(stream); i++ {
		got = append(got, f.Feed(stream[i:i+1])...)
	}
	if len(got) != 2 {
		t.Fatalf("len(frames) = %d, want 2: %v", len(got), got)
	}
	if got[0].Event != "message_start" || string(got[0].Data) != `{"a":1}` {
		t.Errorf("frame 0 = %+v", got[0])
	}
	if got[1].Event != "message_stop" || string(got[1].Data) != `{}` {
		t.Errorf("frame 1 = %+v", got[1])
	}
}

// TestFramerPendingReportsBufferedTailAndResetReleasesIt pins the two
// smallest additions a caller needs to bound a Framer that is being fed a
// stream which may never terminate a frame (see internal/proxy/tap.go's
// cap on TapReader): a way to observe how much is buffered, and a way to
// discard it.
func TestFramerPendingReportsBufferedTailAndResetReleasesIt(t *testing.T) {
	f := NewFramer()
	if got := f.Pending(); got != 0 {
		t.Fatalf("Pending() on a fresh Framer = %d, want 0", got)
	}

	const partial = `data: {"incomplete`
	if got := f.Feed([]byte(partial)); len(got) != 0 {
		t.Fatalf("premature frames: %v", got)
	}
	if got := f.Pending(); got != len(partial) {
		t.Fatalf("Pending() after an incomplete event = %d, want %d", got, len(partial))
	}

	f.Reset()
	if got := f.Pending(); got != 0 {
		t.Fatalf("Pending() after Reset = %d, want 0", got)
	}

	// Reset must not corrupt subsequent parsing: a fresh, complete event
	// fed afterwards still comes out correctly.
	got := f.Feed([]byte("data: {\"a\":1}\n\n"))
	if len(got) != 1 || string(got[0].Data) != `{"a":1}` {
		t.Fatalf("frame after Reset = %v, want one frame {\"a\":1}", got)
	}
	if p := f.Pending(); p != 0 {
		t.Fatalf("Pending() after a fully consumed event = %d, want 0", p)
	}
}
