package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/upstream"
)

// flushRecorder is a minimal http.ResponseWriter + http.Flusher that writes
// straight into an io.Writer (in these tests, the write end of an io.Pipe).
// Unlike httptest.NewRecorder, which buffers the whole response in memory
// and is only inspectable after ServeHTTP returns, this lets a test observe
// bytes as they cross the handler boundary — the only way to prove the
// first chunk reaches the client before the upstream response finishes.
type flushRecorder struct {
	w      io.Writer
	header http.Header
}

func (f *flushRecorder) Header() http.Header {
	if f.header == nil {
		f.header = make(http.Header)
	}
	return f.header
}

func (f *flushRecorder) Write(p []byte) (int, error) { return f.w.Write(p) }
func (f *flushRecorder) WriteHeader(int)             {}

// Flush is a no-op: writes already go straight to the pipe's write end,
// which blocks until the other side reads — there is nothing to flush.
func (f *flushRecorder) Flush() {}

// newTestHandlerWithTimeouts is like newTestHandler but lets a test set its
// own config.Timeouts (in particular a short Idle window), which
// newTestHandler hard-codes to 5s — far too long for a test that wants an
// idle timeout to actually fire.
func newTestHandlerWithTimeouts(t *testing.T, upstreamURL string, timeouts config.Timeouts) (http.Handler, *testSink) {
	t.Helper()
	u, err := url.Parse(upstreamURL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}
	reg := upstream.Registry{
		"openrouter": &upstream.Provider{
			Name:         "openrouter",
			BaseURL:      u,
			Auth:         upstream.BearerAuth{Token: "real-upstream-key"},
			CostCurrency: "credits",
		},
	}
	resolver := keys.NewResolver(testKeySource{}, time.Minute, time.Hour)
	sink := &testSink{}
	h := New(Deps{
		Registry: reg,
		Resolver: resolver,
		Writer:   sink,
		Timeouts: timeouts,
		Clock:    time.Now,
	})
	return h, sink
}

// TestFirstChunkReachesClientBeforeUpstreamFinishes pins the global
// no-buffering constraint at the full handler level (ServeHTTP through
// httputil.ReverseProxy), not just at the tap layer (see tap_test.go's
// TestTapReaderDoesNotBufferBehindPartialFrames). Any buffering anywhere in
// the chain — FlushInterval, the tap, the idle reader — fails this test.
func TestFirstChunkReachesClientBeforeUpstreamFinishes(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fl := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		fl.Flush()
		time.Sleep(2 * time.Second)
		io.WriteString(w, "data: [DONE]\n\n")
		fl.Flush()
	}))
	defer up.Close()

	h, _ := newTestHandler(t, up.URL)
	pr, pw := io.Pipe()
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)

	start := time.Now()
	go func() { h.ServeHTTP(&flushRecorder{w: pw}, req); pw.Close() }()

	buf := make([]byte, 64)
	n, _ := pr.Read(buf)
	elapsed := time.Since(start)

	if n == 0 || elapsed > 500*time.Millisecond {
		t.Fatalf("first chunk took %v (want < 500ms) — the stream is being buffered", elapsed)
	}
	io.Copy(io.Discard, pr) // drain so the handler goroutine's writes never block forever
}

// TestAnthropicStreamEndingWithMessageStopIsSuccess pins the global
// constraint's positive direction: a clean Anthropic stream (terminated by
// message_stop, carrying neither finish_reason nor [DONE]) must be ok, not
// stream_broken. It exercises the full realistic event sequence — including
// message_delta, which is where stop_reason and the output token count
// actually live — and asserts CompletionTokens was picked up from it, which
// is what proves message_delta was processed rather than ignored (an
// abbreviated fixture that skips straight from content_block_delta to
// message_stop cannot tell these apart).
func TestAnthropicStreamEndingWithMessageStopIsSuccess(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: message_start\ndata: {\"message\":{\"id\":\"msg_1\"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n")
		io.WriteString(w, "event: message_delta\ndata: {\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n")
		io.WriteString(w, "event: message_stop\ndata: {}\n\n")
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/messages", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeOK {
		t.Fatalf("outcome = %q, want ok — message_stop terminates an Anthropic stream", ev.Outcome)
	}
	if ev.CompletionTokens == nil || *ev.CompletionTokens != 7 {
		t.Errorf("completion_tokens = %v, want 7 — must be picked up from message_delta's usage", ev.CompletionTokens)
	}
}

// TestAnthropicStreamCutBeforeMessageStopIsBroken pins the global
// constraint's negative direction: a stream that ends (a clean HTTP
// response, no message_stop) before even reaching message_delta must be
// reported as stream_broken, not ok. The upstream here returns normally
// rather than dropping the raw connection, so this exercises the "graceful
// EOF, marker never arrived" path through finish's `stream && !m.Terminated`
// case, distinct from the panic/connection-drop path already covered by
// TestUpstreamDropConnectionMidStreamIsStreamBroken in handler_test.go.
//
// This does NOT by itself close Task 5's deferred review item — see
// TestAnthropicStreamCutAfterMessageDeltaIsBroken below for the cut at the
// actual boundary the item names (between message_delta and message_stop).
func TestAnthropicStreamCutBeforeMessageStopIsBroken(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: content_block_delta\ndata: {\"delta\":{\"type\":\"text_delta\",\"text\":\"partial\"}}\n\n")
		// connection ends without message_stop
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/messages", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeStreamBroken {
		t.Errorf("outcome = %q, want stream_broken", ev.Outcome)
	}
	if ev.HTTPStatus != 200 {
		t.Errorf("http_status = %d — a broken stream still carried 200", ev.HTTPStatus)
	}
}

// TestAnthropicStreamCutAfterMessageDeltaIsBroken closes Task 5's deferred
// review item at the boundary it actually named: a cut between
// message_delta and message_stop, not one step earlier between
// content_block_delta and message_delta (which
// TestAnthropicStreamCutBeforeMessageStopIsBroken exercises instead).
//
// This boundary matters specifically because message_delta carries
// stop_reason and the output token count — it *looks* like the stream is
// wrapping up. If any termination heuristic keyed off a stop_reason-bearing
// event instead of strictly message_stop, this exact cut would be silently
// recorded as a success. It is also the likeliest point for a real stream
// to die, since it's the last moment before completion.
func TestAnthropicStreamCutAfterMessageDeltaIsBroken(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: message_start\ndata: {\"message\":{\"id\":\"msg_1\"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n")
		io.WriteString(w, "event: message_delta\ndata: {\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n")
		// connection ends without message_stop
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/messages", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeStreamBroken {
		t.Fatalf("outcome = %q, want stream_broken — message_delta (which carries stop_reason) is not a terminator; only message_stop is", ev.Outcome)
	}
	if ev.HTTPStatus != 200 {
		t.Errorf("http_status = %d — a broken stream still carried 200", ev.HTTPStatus)
	}
}

// TestOpenAIStreamWithErrorObjectIsUpstreamErrorDespite200 pins that an
// in-stream error object is reported as upstream_error even though the
// HTTP status was 200 the whole time.
func TestOpenAIStreamWithErrorObjectIsUpstreamErrorDespite200(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
		io.WriteString(w, "data: {\"error\":{\"message\":\"upstream exploded\"}}\n\n")
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200 — the failure was inside the stream", rec.Code)
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError {
		t.Errorf("outcome = %q, want upstream_error despite HTTP 200", ev.Outcome)
	}
	if ev.HTTPStatus != 200 {
		t.Errorf("http_status = %d, want 200 recorded verbatim", ev.HTTPStatus)
	}
	if ev.ErrorClass != event.ErrServerError {
		t.Errorf("error_class = %q, want server_error when the error carries no HTTP status code", ev.ErrorClass)
	}
}

// TestOpenAIResponseWithStringEncodedErrorIsUpstreamErrorDespite200 pins the
// RouterAI shape: a non-streaming HTTP 200 whose top-level error is a JSON
// string wrapping {"error":{"code":429,...}}. It was once recorded as ok.
func TestOpenAIResponseWithStringEncodedErrorIsUpstreamErrorDespite200(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"error":"{\"error\":{\"message\":\"Provider returned error\",\"code\":429,\"metadata\":{\"provider_name\":\"DeepInfra\"}}}"}`)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, want 200 relayed verbatim", rec.Code)
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError {
		t.Errorf("outcome = %q, want upstream_error despite HTTP 200", ev.Outcome)
	}
	if ev.ErrorClass != event.ErrRateLimit {
		t.Errorf("error_class = %q, want rate_limit from the in-band code 429", ev.ErrorClass)
	}
	if ev.HTTPStatus != 200 {
		t.Errorf("http_status = %d, want 200 recorded verbatim", ev.HTTPStatus)
	}
}

// TestClientAbortBeforeFirstTokenLeavesTTFTNull pins the distinction
// between a client abort before vs. after the first token: before the
// first token, section 9.1 treats the abort as a provider failure, and the
// two are told apart downstream purely by ttft_ms being NULL.
func TestClientAbortBeforeFirstTokenLeavesTTFTNull(t *testing.T) {
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush() // headers only, no chunk ever sent
		<-release
	}))
	defer func() { close(release); up.Close() }()

	h, sink := newTestHandler(t, up.URL)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true}`)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testFullKey)

	done := make(chan struct{})
	go func() { h.ServeHTTP(httptest.NewRecorder(), req); close(done) }()
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeClientAbort {
		t.Fatalf("outcome = %q, want client_abort", ev.Outcome)
	}
	if ev.TTFTMs != nil {
		t.Errorf("ttft_ms = %v, want nil — nothing was ever delivered", *ev.TTFTMs)
	}
}

// TestClientAbortAfterFirstTokenRecordsTTFT is the positive counterpart:
// once a token has been delivered, a subsequent client abort is the
// client's own choice, and reliability accounting excludes it — again told
// apart purely by ttft_ms being non-nil.
func TestClientAbortAfterFirstTokenRecordsTTFT(t *testing.T) {
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-release
	}))
	defer func() { close(release); up.Close() }()

	h, sink := newTestHandler(t, up.URL)
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions",
		strings.NewReader(`{"model":"m","stream":true}`)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testFullKey)

	done := make(chan struct{})
	go func() { h.ServeHTTP(httptest.NewRecorder(), req); close(done) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeClientAbort {
		t.Fatalf("outcome = %q, want client_abort", ev.Outcome)
	}
	if ev.TTFTMs == nil {
		t.Error("ttft_ms is nil, but a token had already been delivered")
	}
}

// TestIdleTimeoutMidStreamIsOutcomeTimeout closes a Task 12 gap: idle
// timeout is implemented (see timeouts_test.go at the idleReader unit
// level) but was never pinned end-to-end through the handler, where it has
// to interact with panic recovery / ErrorHandler routing to actually
// produce a calls row.
func TestIdleTimeoutMidStreamIsOutcomeTimeout(t *testing.T) {
	release := make(chan struct{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"first\"}}]}\n\n")
		w.(http.Flusher).Flush()
		<-release // fall silent well past the test's short idle window
	}))
	defer func() { close(release); up.Close() }()

	h, sink := newTestHandlerWithTimeouts(t, up.URL, config.Timeouts{
		Connect:        time.Second,
		ResponseHeader: 5 * time.Second,
		Idle:           100 * time.Millisecond,
	})
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeTimeout {
		t.Fatalf("outcome = %q, want timeout", ev.Outcome)
	}
	if ev.ErrorClass != event.ErrTimeout {
		t.Errorf("error_class = %q, want timeout", ev.ErrorClass)
	}
	if ev.TTFTMs == nil {
		t.Error("ttft_ms is nil, but a token arrived before the idle timeout fired")
	}
}

// TestStreamTimingFieldsAreConsistent closes another Task 12 gap: TTFB/TTFT/
// StreamMs semantics were implemented but never checked by any test. It
// pins that ttfb_ms <= ttft_ms (headers cannot arrive after the first
// token) and that stream_ms is exactly total_ms - ttfb_ms.
func TestStreamTimingFieldsAreConsistent(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		w.(http.Flusher).Flush() // headers land now
		time.Sleep(60 * time.Millisecond)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		w.(http.Flusher).Flush()
		time.Sleep(40 * time.Millisecond)
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeOK {
		t.Fatalf("outcome = %q, want ok", ev.Outcome)
	}
	if ev.TTFBMs == nil {
		t.Fatal("ttfb_ms is nil")
	}
	if ev.TTFTMs == nil {
		t.Fatal("ttft_ms is nil")
	}
	if *ev.TTFTMs < *ev.TTFBMs {
		t.Errorf("ttft_ms (%d) < ttfb_ms (%d) — the first token cannot arrive before headers", *ev.TTFTMs, *ev.TTFBMs)
	}
	if ev.StreamMs == nil {
		t.Fatal("stream_ms is nil")
	}
	if want := ev.TotalMs - *ev.TTFBMs; *ev.StreamMs != want {
		t.Errorf("stream_ms = %d, want total_ms - ttfb_ms = %d", *ev.StreamMs, want)
	}
	if *ev.StreamMs < 90 {
		t.Errorf("stream_ms = %dms, want at least ~100ms given the fixture's sleeps", *ev.StreamMs)
	}
}

// TestUnknownSurfaceStreamNeverMisreportedAsBroken pins parserFor's "other"
// branch: a surface this proxy does not model gets sse.NewNoopParser, whose
// Result is always Terminated: true — so a streamed response on such a
// surface is never misclassified as stream_broken just because its body
// doesn't look like OpenAI or Anthropic SSE.
func TestUnknownSurfaceStreamNeverMisreportedAsBroken(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: some-shape-this-proxy-does-not-model\n\n")
		// connection just ends — no [DONE], no finish_reason, no message_stop
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/embeddings", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	if ev.Surface != "other" {
		t.Fatalf("surface = %q, want other (test setup bug)", ev.Surface)
	}
	if ev.Outcome != event.OutcomeOK {
		t.Errorf("outcome = %q, want ok — an unparsed surface must never be reported as stream_broken", ev.Outcome)
	}
}

// TestGzipCompressedStreamIsRecordedOK pins the fix for a gzipped upstream
// response being misrecorded as stream_broken. Nothing in the codebase
// looks at Content-Encoding: net/http's Transport only decompresses
// transparently when IT added the Accept-Encoding header itself, and every
// mainstream SDK sends its own Accept-Encoding — which is reproduced here
// by setting it explicitly on the inbound request, exactly as
// httputil.ReverseProxy forwards it upstream unchanged. Feeding compressed
// bytes to sse.Framer never produces a frame, so before the fix
// Metrics.Terminated stays false and this is recorded as stream_broken
// despite the upstream response being perfectly healthy — a router that
// happens to gzip its SSE would look permanently unreliable. This test is
// non-vacuous: it fails on the pre-fix code (outcome comes back
// stream_broken) and passes once modifyResponse routes a non-identity
// Content-Encoding through sse.NewNoopParser instead of the surface
// parser.
//
// It also pins that declining to parse is not declining to relay: the
// client must receive the exact compressed bytes the upstream sent, byte
// for byte, same as any other response.
func TestGzipCompressedStreamIsRecordedOK(t *testing.T) {
	var raw bytes.Buffer
	gz := gzip.NewWriter(&raw)
	io.WriteString(gz, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
	io.WriteString(gz, "data: [DONE]\n\n")
	gz.Close()
	compressed := raw.Bytes()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept-Encoding") == "" {
			t.Errorf("upstream never saw an Accept-Encoding header — test setup bug, would not reproduce the real failure mode")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("X-Generation-Id", "gen-compressed-header")
		w.Write(compressed)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	// Mimics every mainstream SDK setting its own Accept-Encoding, which is
	// exactly what suppresses http.Transport's transparent decompression.
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if !bytes.Equal(rec.Body.Bytes(), compressed) {
		t.Errorf("client body does not match upstream's compressed bytes exactly — declining to parse must never mean declining to relay")
	}

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeOK {
		t.Errorf("outcome = %q, want ok — a gzip-compressed stream must never be misrecorded as stream_broken", ev.Outcome)
	}
	if ev.ResponseModel != nil {
		t.Errorf("ResponseModel = %q, want nil when encoded response is intentionally unparsed", *ev.ResponseModel)
	}
	if ev.ResponseHeaderGenerationID == nil || *ev.ResponseHeaderGenerationID != "gen-compressed-header" || !ev.RouteEnrichmentPending {
		t.Errorf("compressed OpenRouter lookup intent not captured: %+v", ev)
	}
}

// TestUnterminatedStreamOverCapMarksRowUnparsedAndStillRelays pins the
// end-to-end wiring of TapReader's framer buffer cap (internal/proxy/tap.go)
// through the real handler: a modelled surface (chat/completions, so a real
// parser is selected, unlike the compressed case above) whose response
// never emits a single "\n\n"/"\r\n\r\n" separator for well over
// maxResponsePeek bytes must not let the framer buffer and rescan that
// growing tail forever. The row must come back with Unparsed=true (so it
// is excluded from the purchasing headline — see
// migrations/004_observability_flags.sql), and — declining to parse is
// never declining to relay — the client must still receive every byte the
// upstream sent, unaltered.
func TestUnterminatedStreamOverCapMarksRowUnparsedAndStillRelays(t *testing.T) {
	const size = maxResponsePeek + (1 << 20) // >1MiB over the cap
	body := append([]byte("data: "), bytes.Repeat([]byte{'x'}, size)...)
	// Deliberately no trailing separator: this single event is never
	// terminated, so a naive framer would buffer the whole thing.

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Write(body)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if !bytes.Equal(rec.Body.Bytes(), body) {
		t.Fatal("client did not receive every byte of the over-cap, never-terminated stream")
	}

	ev := sink.only(t)
	if !ev.Unparsed {
		t.Error("Unparsed = false, want true once the framer buffer exceeded the cap")
	}
}
