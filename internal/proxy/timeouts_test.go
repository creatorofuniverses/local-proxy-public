package proxy

import (
	"io"
	"testing"
	"time"
)

func TestIdleReaderTimesOutOnSilenceButNotOnSlowSteadyStream(t *testing.T) {
	fired := make(chan struct{}, 1)
	slow := &steadyReader{chunks: 5, gap: 20 * time.Millisecond}
	ir := NewIdleReader(io.NopCloser(slow), 100*time.Millisecond, func() { fired <- struct{}{} })
	if _, err := io.ReadAll(ir); err != nil {
		t.Fatalf("steady stream must not time out: %v", err)
	}
	select {
	case <-fired:
		t.Fatal("idle timeout fired on a steady stream — total duration must not be limited")
	default:
	}

	silent := &steadyReader{chunks: 2, gap: 300 * time.Millisecond}
	ir2 := NewIdleReader(io.NopCloser(silent), 100*time.Millisecond, func() { fired <- struct{}{} })
	_, _ = io.ReadAll(ir2)
	select {
	case <-fired:
	case <-time.After(time.Second):
		t.Fatal("idle timeout did not fire on a silent stream")
	}
}

// TestIdleReaderNoTotalDurationCap strengthens the brief's steady-stream
// case: it drives a stream whose TOTAL wall-clock duration clearly exceeds
// the idle window many times over, using only gaps that individually stay
// well under it. In the brief's own steady case (5 chunks, 20ms gaps, 100ms
// idle) the whole read finishes in ~80ms — under the idle window — so a
// hypothetical total-duration cap set anywhere above that would slip past
// undetected. Here the total (~290ms with a 50ms idle window) is chosen to
// be unambiguously larger than idle, so any total-duration limiter would
// have to fire and fail this test.
func TestIdleReaderNoTotalDurationCap(t *testing.T) {
	fired := make(chan struct{}, 1)
	long := &steadyReader{chunks: 30, gap: 10 * time.Millisecond}
	ir := NewIdleReader(io.NopCloser(long), 50*time.Millisecond, func() { fired <- struct{}{} })

	start := time.Now()
	if _, err := io.ReadAll(ir); err != nil {
		t.Fatalf("long steady stream must not time out: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed <= 50*time.Millisecond {
		t.Fatalf("test is too fast (%v) to prove anything about a total-duration cap above the idle window", elapsed)
	}
	select {
	case <-fired:
		t.Fatalf("idle timeout fired after %v on a stream whose every gap (10ms) was well under the 50ms idle window — total duration must not be limited", elapsed)
	default:
	}
}

func TestIdleReaderClosingStopsTimer(t *testing.T) {
	// Close before the idle window elapses must not fire onTimeout — a
	// normal, prompt end to the response (client done reading) is not a
	// timeout and must not be reported as one, nor race with a later Read.
	fired := make(chan struct{}, 1)
	r := io.NopCloser(&steadyReader{chunks: 1})
	ir := NewIdleReader(r, 50*time.Millisecond, func() { fired <- struct{}{} })
	buf := make([]byte, 1)
	if _, err := ir.Read(buf); err != nil && err != io.EOF {
		t.Fatalf("Read: %v", err)
	}
	if err := ir.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-fired:
		t.Fatal("onTimeout fired after an explicit Close")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestIdleReaderPassesBytesThroughUnchanged(t *testing.T) {
	body := []byte("hello world, this stream is not altered")
	src := &recordingReader{data: body}
	ir := NewIdleReader(io.NopCloser(src), time.Second, func() {})
	got, err := io.ReadAll(ir)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if string(got) != string(body) {
		t.Fatalf("IdleReader altered the stream:\n got %q\nwant %q", got, body)
	}
}

// recordingReader is a plain io.Reader (not a strings.Reader) so this test
// exercises IdleReader.Read's pass-through independent of any other type.
type recordingReader struct {
	data []byte
	pos  int
}

func (r *recordingReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

// steadyReader is an io.Reader that yields `chunks` payloads with `gap`
// between successive reads (no gap before the first), then EOF. It is used
// to simulate both a slow-but-alive upstream (many small gaps, all under the
// idle threshold) and a genuinely silent one (a single gap over it).
type steadyReader struct {
	chunks int
	gap    time.Duration
	sent   int
}

func (s *steadyReader) Read(p []byte) (int, error) {
	if s.sent > 0 {
		time.Sleep(s.gap)
	}
	if s.sent >= s.chunks {
		return 0, io.EOF
	}
	s.sent++
	n := copy(p, []byte("x"))
	return n, nil
}
