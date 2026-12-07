// Package sse reassembles Server-Sent Events from a byte stream that may be
// split at any position, including the middle of a JSON payload.
package sse

import "bytes"

// Frame is one SSE event: an optional event name and the concatenated data
// lines.
type Frame struct {
	Event string
	Data  []byte
}

// Framer accumulates events from a stream that can be torn at any point,
// including mid-JSON. It holds only the incomplete-event tail; it never
// alters or delays the bytes fed to it.
type Framer struct {
	buf []byte
}

// NewFramer returns a Framer ready to accept bytes via Feed.
func NewFramer() *Framer { return &Framer{} }

// Pending reports how many bytes are currently buffered as an incomplete
// trailing event. A caller feeding a stream that never terminates a frame
// (no "\n\n"/"\r\n\r\n" ever appears — e.g. an encoded body fed to Framer by
// mistake) sees this grow without bound, since Feed has nothing to trim it
// against; Pending lets such a caller notice and stop before that happens.
func (f *Framer) Pending() int { return len(f.buf) }

// Reset discards any buffered incomplete trailing event, releasing its
// memory. It does not change parsing behaviour going forward beyond that:
// a caller that stops feeding new bytes after Reset simply never completes
// whatever event was buffered.
func (f *Framer) Reset() { f.buf = nil }

// Feed appends the next chunk of bytes and returns every event that was
// completed by it. Any incomplete trailing event stays buffered for the
// next call.
func (f *Framer) Feed(p []byte) []Frame {
	f.buf = append(f.buf, p...)
	var out []Frame
	for {
		idx, sepLen := findSeparator(f.buf)
		if idx < 0 {
			return out
		}
		block := f.buf[:idx]
		f.buf = f.buf[idx+sepLen:]
		if fr, ok := parseBlock(block); ok {
			out = append(out, fr)
		}
	}
}

// findSeparator locates the end of an event: "\n\n" or "\r\n\r\n".
func findSeparator(b []byte) (int, int) {
	i := bytes.Index(b, []byte("\r\n\r\n"))
	j := bytes.Index(b, []byte("\n\n"))
	switch {
	case i >= 0 && (j < 0 || i < j):
		return i, 4
	case j >= 0:
		return j, 2
	}
	return -1, 0
}

// parseBlock parses one event block (without its trailing separator) into a
// Frame. It reports false for blocks that carry no event (e.g. only
// comments).
func parseBlock(block []byte) (Frame, bool) {
	var fr Frame
	var data [][]byte
	for _, line := range bytes.Split(block, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		switch {
		case len(line) == 0:
			continue
		case line[0] == ':': // comment / keep-alive
			continue
		case bytes.HasPrefix(line, []byte("event:")):
			fr.Event = string(bytes.TrimSpace(line[len("event:"):]))
		case bytes.HasPrefix(line, []byte("data:")):
			data = append(data, bytes.TrimPrefix(line[len("data:"):], []byte(" ")))
		}
	}
	if len(data) == 0 && fr.Event == "" {
		return Frame{}, false
	}
	fr.Data = bytes.Join(data, []byte("\n"))
	return fr, true
}
