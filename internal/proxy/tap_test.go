package proxy

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/sse"
)

func TestTapReaderPassesBytesThroughUnchanged(t *testing.T) {
	body := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	tr := NewTapReader(io.NopCloser(strings.NewReader(body)), sse.NewOpenAIParser(), time.Now)

	got, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Fatalf("tap altered the stream:\n got %q\nwant %q", got, body)
	}
	if tr.Bytes() != int64(len(body)) {
		t.Errorf("Bytes() = %d, want %d", tr.Bytes(), len(body))
	}
	m := tr.Result()
	if !m.HasFirstOutput || !m.Terminated {
		t.Errorf("metrics not collected: %+v", m)
	}
}

func TestTapReaderSurvivesParserPanic(t *testing.T) {
	// Сбой парсера не имеет права ломать передачу данных клиенту.
	tr := NewTapReader(io.NopCloser(strings.NewReader("data: {}\n\n")), panicParser{}, time.Now)
	if _, err := io.ReadAll(tr); err != nil {
		t.Fatalf("a panicking parser must not break the stream: %v", err)
	}
}

type panicParser struct{}

func (panicParser) Feed(sse.Frame, time.Time) { panic("boom") }
func (panicParser) Result() sse.Metrics       { return sse.Metrics{} }

// oneByteReader forces Read to be called once per byte, so a test that reads
// through a tap actually exercises many small Feed calls rather than one big
// one.
type oneByteReader struct{ b []byte }

func (r *oneByteReader) Read(p []byte) (int, error) {
	if len(r.b) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.b[:1])
	r.b = r.b[1:]
	return n, nil
}

func TestTapReaderPassesBytesThroughUnchangedAcrossTinyReads(t *testing.T) {
	body := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	tr := NewTapReader(io.NopCloser(&oneByteReader{b: []byte(body)}), sse.NewOpenAIParser(), time.Now)

	got, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Fatalf("tap altered the stream when fed one byte at a time:\n got %q\nwant %q", got, body)
	}
}

// TestTapReaderDoesNotBufferBehindPartialFrames proves TapReader forwards
// whatever bytes the upstream Read call handed it, immediately — even a
// partial, not-yet-complete SSE frame. A content-equality test over
// io.ReadAll cannot catch a "read everything into a buffer, then dole it
// out" implementation, because the final concatenated bytes would still
// match; only a test with a source that blocks until explicitly fed can
// show that Read doesn't wait for more data than the underlying reader
// already produced. This is the property the whole task exists to protect
// (time-to-first-token dies silently if it regresses).
func TestTapReaderDoesNotBufferBehindPartialFrames(t *testing.T) {
	pr, pw := io.Pipe()
	tr := NewTapReader(io.NopCloser(pr), sse.NewOpenAIParser(), time.Now)

	const partial = `data: {"choices":[{"delta":{"content":"incomple`
	go func() { _, _ = pw.Write([]byte(partial)) }() // never completes the frame, never closes

	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		buf := make([]byte, 4096)
		n, err := tr.Read(buf)
		done <- result{n, err}
	}()

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Read: %v", r.err)
		}
		if r.n != len(partial) {
			t.Fatalf("Read returned %d bytes, want exactly the %d bytes written so far (no buffering wait)", r.n, len(partial))
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Read did not return a partial, incomplete SSE frame promptly — looks like it's buffering")
	}

	_ = pw.CloseWithError(io.EOF)
}

// TestTapReaderBypassesFramerForNoopParser pins the fix for the framer
// buffering/rescanning an entire encoded response body. A Content-Encoding
// response never contains a plaintext "\n\n" separator, so before this fix
// TapReader.feed called framer.Feed(b) unconditionally — the framer's buf
// grew across the whole body (megabytes) and bytes.Index rescanned that
// growing buffer on every Read, regardless of which parser was selected.
// Feeding a noop-parser TapReader several MiB with no separator at all and
// asserting the framer's own Pending() stays exactly 0 the whole time is
// non-vacuous: reverting the skipFramer guard in feed() makes Pending()
// grow into the megabytes and this test fails immediately.
func TestTapReaderBypassesFramerForNoopParser(t *testing.T) {
	const size = 3 << 20 // 3 MiB, comfortably more than one read
	body := bytes.Repeat([]byte{'z'}, size)

	tr := NewTapReader(io.NopCloser(&chunkReader{b: body, size: 64 << 10}), sse.NewNoopParser(), time.Now)

	got, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("client did not receive every byte of the (simulated) encoded body")
	}
	if tr.Bytes() != int64(size) {
		t.Errorf("Bytes() = %d, want %d", tr.Bytes(), size)
	}
	if p := tr.framer.Pending(); p != 0 {
		t.Fatalf("framer.Pending() = %d, want 0 — the framer must never be fed at all under a noop parser", p)
	}
	if !tr.skipFramer {
		t.Error("skipFramer = false for a TapReader constructed with sse.NewNoopParser()")
	}
}

// TestTapReaderCapsFramerBufferAndMarksUnparsed pins the second half of the
// same fix: a REAL parser (not noop) whose stream nonetheless never
// terminates a frame must not let the framer buffer grow without bound
// either. Feeding well over maxResponsePeek bytes of a single, never-
// terminated event must: stop feeding the framer partway through (Pending
// drops back to 0, i.e. the buffer is released, not merely capped-but-
// retained), mark the tap Unparsed(), and still deliver every byte to the
// client. This is non-vacuous: without the cap in feed(), Pending() would
// sit at (size - overhead) bytes and Unparsed() would be false.
func TestTapReaderCapsFramerBufferAndMarksUnparsed(t *testing.T) {
	const size = maxResponsePeek + (1 << 20) // >1MiB over the cap
	body := append([]byte("data: "), bytes.Repeat([]byte{'x'}, size)...)
	// Deliberately no trailing "\n\n": this event is never terminated.

	tr := NewTapReader(io.NopCloser(&chunkReader{b: body, size: 64 << 10}), sse.NewOpenAIParser(), time.Now)

	got, err := io.ReadAll(tr)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("client did not receive every byte of the over-cap, never-terminated stream")
	}
	if tr.Bytes() != int64(len(body)) {
		t.Errorf("Bytes() = %d, want %d", tr.Bytes(), len(body))
	}
	if !tr.Unparsed() {
		t.Fatal("Unparsed() = false, want true once the framer buffer exceeded the cap")
	}
	if p := tr.framer.Pending(); p != 0 {
		t.Fatalf("framer.Pending() = %d, want 0 — the buffer must be released once capped, not merely stopped-but-retained", p)
	}

	// Capped must stick for the rest of the response: feeding more bytes
	// afterwards must not resume buffering.
	if _, err := tr.Read(make([]byte, 1)); err != nil && err != io.EOF {
		t.Fatalf("Read after EOF: %v", err)
	}
	if p := tr.framer.Pending(); p != 0 {
		t.Fatalf("framer.Pending() after capping = %d, want 0 (feeding must stay stopped)", p)
	}
}

// --- BufferedTap ---

func TestBufferedTapPassesBytesThroughUnchanged(t *testing.T) {
	body := `{"id":"x","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2}}`
	bt := NewBufferedTap(io.NopCloser(strings.NewReader(body)), 1<<20, sse.ParseOpenAIResponse)

	got, err := io.ReadAll(bt)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Fatalf("BufferedTap altered the body:\n got %q\nwant %q", got, body)
	}
	if bt.Bytes() != int64(len(body)) {
		t.Errorf("Bytes() = %d, want %d", bt.Bytes(), len(body))
	}
}

func TestBufferedTapAppliesParseOnClose(t *testing.T) {
	body := `{"id":"gen-1","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":4}}`
	bt := NewBufferedTap(io.NopCloser(strings.NewReader(body)), 1<<20, sse.ParseOpenAIResponse)

	if _, err := io.ReadAll(bt); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}

	// Before Close, parsing has not happened yet.
	if m := bt.Result(); m.GenerationID != "" {
		t.Errorf("Result() before Close already populated: %+v", m)
	}

	if err := bt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m := bt.Result()
	if m.GenerationID != "gen-1" {
		t.Errorf("GenerationID = %q, want gen-1", m.GenerationID)
	}
	if m.CompletionTokens == nil || *m.CompletionTokens != 4 {
		t.Errorf("CompletionTokens = %v, want 4", m.CompletionTokens)
	}
	if !m.Terminated {
		t.Errorf("Terminated = false, want true for a non-stream response")
	}
}

func TestBufferedTapOverCapBehaviour(t *testing.T) {
	const limit = 16
	// Build a body long enough to overflow the cap; its prefix up to `limit`
	// bytes is not itself valid JSON, so the parse function seeing a
	// truncated prefix should just fail closed (empty Metrics), not panic
	// or corrupt anything.
	body := `{"id":"gen-should-not-fit-in-the-cap","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`
	if len(body) <= limit {
		t.Fatalf("test body too short to exercise the cap")
	}

	var sawBytes []byte
	captureParse := func(b []byte) sse.Metrics {
		sawBytes = append([]byte(nil), b...)
		return sse.Metrics{}
	}

	bt := NewBufferedTap(io.NopCloser(strings.NewReader(body)), limit, captureParse)
	got, err := io.ReadAll(bt)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != body {
		t.Fatalf("over-cap body was altered on the way to the client:\n got %q\nwant %q", got, body)
	}
	if bt.Bytes() != int64(len(body)) {
		t.Errorf("Bytes() = %d, want %d (full size, not capped)", bt.Bytes(), len(body))
	}

	if err := bt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(sawBytes) != limit {
		t.Fatalf("parse saw %d bytes, want exactly the %d-byte cap", len(sawBytes), limit)
	}
	if string(sawBytes) != body[:limit] {
		t.Errorf("parse saw %q, want prefix %q", sawBytes, body[:limit])
	}
}

func TestBufferedTapDiscardsBufferAfterClose(t *testing.T) {
	body := `{"id":"gen-1","usage":{"prompt_tokens":1,"completion_tokens":1}}`
	bt := NewBufferedTap(io.NopCloser(strings.NewReader(body)), 1<<20, sse.ParseOpenAIResponse)
	if _, err := io.ReadAll(bt); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := bt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if bt.buf.Len() != 0 {
		t.Errorf("internal buffer not discarded after Close: %d bytes remain", bt.buf.Len())
	}
}

// TestBufferedTapDoesNotBufferBehindPartialBody mirrors
// TestTapReaderDoesNotBufferBehindPartialFrames for BufferedTap: bytes must
// reach the caller as soon as the upstream produces them, not only once a
// full JSON document (or the cap) has accumulated.
func TestBufferedTapDoesNotBufferBehindPartialBody(t *testing.T) {
	pr, pw := io.Pipe()
	bt := NewBufferedTap(io.NopCloser(pr), 1<<20, sse.ParseOpenAIResponse)

	const partial = `{"id":"gen-1","choices":[{"finish_r`
	go func() { _, _ = pw.Write([]byte(partial)) }() // incomplete JSON, never closed

	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		buf := make([]byte, 4096)
		n, err := bt.Read(buf)
		done <- result{n, err}
	}()

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("Read: %v", r.err)
		}
		if r.n != len(partial) {
			t.Fatalf("Read returned %d bytes, want exactly the %d bytes written so far (no buffering wait)", r.n, len(partial))
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("Read did not return a partial, incomplete body promptly — looks like it's buffering")
	}

	_ = pw.CloseWithError(io.EOF)
}

// TestBufferedTapConcurrentReadAndClose exercises a real two-goroutine race
// between an in-flight Read and a concurrent Close, under -race. This is
// exactly the composition NewIdleReader creates once BufferedTap sits under
// it: the idle timer's own goroutine calls Close (which touches buf/res)
// while a Read (which also touches buf) may still be in flight. Without the
// mutex guarding buf/res, `go test -race` catches this reliably (verified
// by hand: temporarily stripping the locking around buf/res in tap.go and
// re-running this test under -race reports a DATA RACE on the buf writes
// from Read and Close).
func TestBufferedTapConcurrentReadAndClose(t *testing.T) {
	pr, pw := io.Pipe()
	parse := func(b []byte) sse.Metrics { return sse.Metrics{GenerationID: string(b)} }
	bt := NewBufferedTap(io.NopCloser(pr), 1<<20, parse)

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer pw.Close()
		for i := 0; i < 500; i++ {
			if _, err := pw.Write([]byte("x")); err != nil {
				return
			}
		}
	}()

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		buf := make([]byte, 1)
		for {
			if _, err := bt.Read(buf); err != nil {
				return
			}
		}
	}()

	// Give the reader goroutine a moment to be mid-Read, then Close from
	// this (third) goroutine while both of the above are still running —
	// the same shape as an idle timer firing mid-stream.
	time.Sleep(2 * time.Millisecond)
	if err := bt.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	<-readerDone
	<-writerDone

	// Result must also be safe to read after this concurrent history.
	_ = bt.Result()
}

func TestBufferedTapSurvivesParsePanic(t *testing.T) {
	body := `{"id":"gen-1"}`
	panicking := func([]byte) sse.Metrics { panic("boom") }
	bt := NewBufferedTap(io.NopCloser(strings.NewReader(body)), 1<<20, panicking)
	if _, err := io.ReadAll(bt); err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := bt.Close(); err != nil {
		t.Fatalf("a panicking parse function must not break Close: %v", err)
	}
}

// --- framer hot-path timing (Task 3's known O(n^2) re-scan concern) ---

// chunkReader slices a fixed byte slice into reads of at most size bytes,
// simulating a stream delivered as many small network reads.
type chunkReader struct {
	b    []byte
	size int
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.b) == 0 {
		return 0, io.EOF
	}
	n := c.size
	if n > len(c.b) {
		n = len(c.b)
	}
	if n > len(p) {
		n = len(p)
	}
	n = copy(p, c.b[:n])
	c.b = c.b[n:]
	return n, nil
}

// TestTapReaderLongStreamTiming feeds ~2MB through TapReader in 1KB reads and
// asserts it completes well within a generous bound. It is a coarse smoke
// check, not a precise benchmark (see BenchmarkTapReaderLongStream for that);
// its job is to fail loudly if the framer's known per-Feed full rescan (see
// internal/sse/framer.go) turns out pathological on a hot path built on top
// of it.
func TestTapReaderLongStreamTiming(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping timing smoke test in -short mode")
	}
	body := buildLongSSEBody(2 << 20) // ~2MB
	tr := NewTapReader(io.NopCloser(&chunkReader{b: body, size: 1024}), sse.NewOpenAIParser(), time.Now)

	start := time.Now()
	n, err := io.Copy(io.Discard, tr)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("io.Copy: %v", err)
	}
	if n != int64(len(body)) {
		t.Fatalf("copied %d bytes, want %d", n, len(body))
	}
	t.Logf("TapReader: %d bytes in %d x 1KB reads took %v", len(body), len(body)/1024, elapsed)
	if elapsed > 5*time.Second {
		t.Errorf("TapReader took %v for a %d-byte stream in 1KB reads — looks pathological", elapsed, len(body))
	}
}

func buildLongSSEBody(minSize int) []byte {
	frame := `data: {"choices":[{"delta":{"content":"hi"}}]}` + "\n\n"
	var buf bytes.Buffer
	for buf.Len() < minSize {
		buf.WriteString(frame)
	}
	return buf.Bytes()
}

func BenchmarkTapReaderLongStream(b *testing.B) {
	body := buildLongSSEBody(2 << 20)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for i := 0; i < b.N; i++ {
		tr := NewTapReader(io.NopCloser(&chunkReader{b: append([]byte(nil), body...), size: 1024}), sse.NewOpenAIParser(), time.Now)
		if _, err := io.Copy(io.Discard, tr); err != nil {
			b.Fatalf("io.Copy: %v", err)
		}
	}
}

func init() {
	// guard against accidental drift of the fixture size assumption used in
	// the timing test's log message.
	if got := len(buildLongSSEBody(2 << 20)); got < 2<<20 {
		panic(fmt.Sprintf("buildLongSSEBody produced %d bytes, want >= 2MiB", got))
	}
}
