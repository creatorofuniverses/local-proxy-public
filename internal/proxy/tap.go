// Package proxy holds the primitives that sit directly on the response
// path: passing bytes through to the client unchanged while feeding a
// parser on the side, and bounding silence without bounding total duration.
package proxy

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"local-proxy/internal/sse"
)

// TapReader wraps an SSE response body. It hands bytes to the caller
// unaltered and, in parallel, feeds them through an sse.Framer into a
// Parser. The parser can never delay, alter or break the client-facing
// stream: a parser panic disables further collection but the Read loop
// keeps working.
//
// Concurrency contract: Read is expected to be called from a single
// goroutine at a time (the usual io.Reader contract), but Close and Result
// may legitimately be called from a *different* goroutine while a Read is
// in flight — in particular, once this is composed under NewIdleReader, the
// idle timer's own goroutine calls Close concurrently with an in-progress
// Read on timeout. Close itself only touches rc, so it needs no
// synchronization with feed. Result, however, reads parser state that feed
// mutates, so framer/parser/broken/capped are guarded by mu. The lock is
// held only across feed's (fast, in-memory) framer/parser work — never
// across the blocking rc.Read call in Read — so a slow upstream read never
// stalls a concurrent Result() call, and vice versa.
//
// Two independent safety valves exist against a stream whose bytes never
// contain the "\n\n"/"\r\n\r\n" separator Framer looks for (most notably an
// encoded, e.g. gzip, response body — see modifyResponse in handler.go):
//
//   - skipFramer: set at construction whenever the selected parser is
//     sse.NewNoopParser() (sse.IsNoop). Such a parser discards every frame
//     regardless, so feed never even calls framer.Feed — the framer never
//     buffers a single byte of this response, however large.
//   - capped: a defence for a REAL parser whose stream nonetheless never
//     terminates a frame (a surface this proxy does understand, served
//     unencoded, that simply never sends a separator). If framer.Pending()
//     ever exceeds maxResponsePeek, feed stops feeding the framer for the
//     rest of this response and releases its buffer (framer.Reset()) —
//     see Unparsed().
//
// Either way, Read itself is untouched: bytes reach the caller exactly as
// read, whether or not feed does anything with them.
type TapReader struct {
	rc         io.ReadCloser
	mu         sync.Mutex // guards framer, parser, broken, capped
	framer     *sse.Framer
	skipFramer bool
	capped     bool
	parser     sse.Parser
	clock      func() time.Time
	n          atomic.Int64
	broken     bool
}

// NewTapReader returns a TapReader that tees rc through p via clock for
// timestamps. When p is the no-op parser (sse.IsNoop), the framer is never
// fed at all — see the TapReader doc comment.
func NewTapReader(rc io.ReadCloser, p sse.Parser, clock func() time.Time) *TapReader {
	return &TapReader{
		rc:         rc,
		framer:     sse.NewFramer(),
		skipFramer: sse.IsNoop(p),
		parser:     p,
		clock:      clock,
	}
}

func (t *TapReader) Read(p []byte) (int, error) {
	n, err := t.rc.Read(p)
	if n > 0 {
		t.n.Add(int64(n))
		t.feed(p[:n])
	}
	return n, err
}

func (t *TapReader) feed(b []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.broken || t.skipFramer || t.capped {
		return
	}
	defer func() {
		if recover() != nil {
			t.broken = true // a parser failure disables collection, not the stream
		}
	}()
	now := t.clock()
	for _, fr := range t.framer.Feed(b) {
		t.parser.Feed(fr, now)
	}
	if t.framer.Pending() > maxResponsePeek {
		// An unterminated event bigger than our own non-stream buffer cap
		// is not something we can usefully parse anyway (see
		// maxResponsePeek in handler.go); continuing to buffer and rescan
		// it on every subsequent Read is exactly the quadratic-CPU,
		// unbounded-memory failure this cap exists to prevent. Stop
		// feeding the framer for the rest of this response and release
		// what it was holding — Unparsed() reports this so the row gets
		// marked unparsed rather than silently trusted.
		t.capped = true
		t.framer.Reset()
	}
}

// Unparsed reports whether this response's framer buffer exceeded the
// unterminated-event cap and feeding was stopped partway through — meaning
// any metrics already collected are incomplete and the row must not be
// trusted as a full observation (see migrations/004_observability_flags.sql's
// `unparsed` column). It never reports true for a stream whose parser was
// sse.NewNoopParser() to begin with: that path bypasses the framer
// entirely rather than hitting this cap (see skipFramer). Safe to call at
// any time, including concurrently with an in-flight Read.
func (t *TapReader) Unparsed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.capped
}

// Close closes the underlying body. It never returns metrics-related
// errors: a parser problem is invisible to the caller. Close touches only
// rc — never framer/parser/broken — so it needs no lock and may run
// concurrently with an in-flight Read/feed (e.g. an idle timeout firing
// mid-read).
func (t *TapReader) Close() error { return t.rc.Close() }

// Bytes reports how many bytes have been read through the tap so far.
func (t *TapReader) Bytes() int64 { return t.n.Load() }

// Result returns the metrics accumulated so far. It is safe to call at any
// time, including mid-stream and concurrently with an in-flight Read from
// another goroutine.
func (t *TapReader) Result() sse.Metrics {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.parser.Result()
}

// BufferedTap wraps a non-streaming (bare JSON) response body. Unlike
// TapReader it does not feed an sse.Framer — a non-stream response is a
// single JSON document, not SSE frames — so it accumulates up to limit
// bytes of the body and parses them once, on Close, with the given parse
// function (sse.ParseOpenAIResponse or sse.ParseAnthropicResponse).
//
// Bytes reach the caller immediately and unmodified regardless of the cap;
// the cap bounds only the transient copy kept for parsing. That copy is
// discarded (buf.Reset) once Close has used it, so no body content survives
// past Close.
//
// Concurrency contract: as with TapReader, Close may be called from a
// different goroutine than Read while a Read is in flight — this is exactly
// what happens once a BufferedTap sits under NewIdleReader and the idle
// timer fires mid-read. buf and res are therefore guarded by mu. The lock
// is held only across the in-memory buffer write in Read and the
// parse-and-store in Close — never across the blocking rc.Read call — so a
// slow upstream read is never serialized against, and never stalls, a
// concurrent Close.
type BufferedTap struct {
	rc    io.ReadCloser
	mu    sync.Mutex // guards buf and res
	buf   bytes.Buffer
	limit int
	n     atomic.Int64
	parse func([]byte) sse.Metrics
	res   sse.Metrics
}

// NewBufferedTap returns a BufferedTap that buffers at most limit bytes of
// rc for a single parse call on Close.
func NewBufferedTap(rc io.ReadCloser, limit int, parse func([]byte) sse.Metrics) *BufferedTap {
	return &BufferedTap{rc: rc, limit: limit, parse: parse}
}

func (b *BufferedTap) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.n.Add(int64(n))
		b.mu.Lock()
		if b.buf.Len() < b.limit {
			room := b.limit - b.buf.Len()
			b.buf.Write(p[:min(n, room)])
		}
		b.mu.Unlock()
	}
	return n, err
}

// Close parses whatever was buffered (up to limit bytes), discards the
// buffer, and closes the underlying body. A panic inside parse is
// recovered: it must not prevent the body from being closed or leave the
// buffer retained. The buf/res work happens under mu; rc.Close() itself is
// called outside the lock, after it's released, so it can never be delayed
// by — or delay — a concurrent Read's buffer write.
func (b *BufferedTap) Close() error {
	b.mu.Lock()
	if b.buf.Len() > 0 {
		func() {
			defer func() { recover() }()
			b.res = b.parse(b.buf.Bytes())
		}()
		b.buf.Reset() // тело не переживает разбор
	}
	b.mu.Unlock()
	return b.rc.Close()
}

// Bytes reports the full number of bytes read through the tap, including
// any beyond the buffering cap.
func (b *BufferedTap) Bytes() int64 { return b.n.Load() }

// Result returns the metrics parsed on Close. Before Close it is the zero
// value. Safe to call concurrently with Read/Close.
func (b *BufferedTap) Result() sse.Metrics {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.res
}

// Unparsed always reports false. BufferedTap's own limit only bounds how
// much of the body is kept for a single parse call on Close; a body
// truncated by that cap yields empty Metrics via an ordinary parse
// failure (see Close), not a mid-stream abandonment — it carries no
// separate "stopped partway" signal the way TapReader's framer cap does
// (see TapReader.Unparsed), so there is nothing extra to report here.
func (b *BufferedTap) Unparsed() bool { return false }
