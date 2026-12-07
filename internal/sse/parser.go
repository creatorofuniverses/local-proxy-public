package sse

import "time"

// Metrics — всё, что разрешено извлечь из потока. Ни тел, ни заголовков.
type Metrics struct {
	HasFirstOutput bool
	FirstOutputAt  time.Time

	GenerationID       string
	UpstreamProvider   string
	ResponseModel      *string
	FinishReason       string
	NativeFinishReason string

	PromptTokens     *int64
	CompletionTokens *int64
	ReasoningTokens  *int64
	CachedTokens     *int64
	Cost             *float64

	Terminated  bool // виден терминальный маркер своей поверхности
	StreamError bool // в потоке пришёл объект error
	// StreamErrorStatus — HTTP-код из in-band ошибки (400–599), если
	// провайдер его сообщил; 0 — кода нет.
	StreamErrorStatus int
}

// Parser incrementally consumes SSE frames from one provider's stream shape
// and accumulates Metrics. It never retains message content, headers or
// credentials — only numbers, ids and enum-ish strings.
type Parser interface {
	Feed(fr Frame, now time.Time)
	Result() Metrics
}

func i64(v int64) *int64     { return &v }
func f64(v float64) *float64 { return &v }

func captureResponseModel(dst **string, value string) {
	if *dst != nil || value == "" || len(value) > 256 {
		return
	}
	model := value
	*dst = &model
}

// noopParser is the Parser for a surface whose response shape this proxy
// does not understand ("other"). Feed discards every frame, and Result
// always reports Terminated: true — never StreamError, never any other
// field. This is deliberate: without it, an unparsed surface would be run
// through the OpenAI parser (the pass-through default), which would never
// see a finish_reason/[DONE] it can recognise and so would report
// Terminated: false for every such stream, however cleanly the upstream
// actually ended it — turning normal traffic on an unmodeled endpoint into
// spurious stream_broken rows. Concurrency contract: same as the other
// parsers (see anthropicParser/openaiParser) — Feed is called from the
// tap's single reader goroutine, Result may be called concurrently from
// another goroutine at any time. Since noopParser holds no mutable state at
// all, both are trivially safe with no locking needed.
type noopParser struct{}

// NewNoopParser returns a Parser that discards everything it's fed and
// always reports the stream as terminated, for surfaces this proxy does
// not parse.
func NewNoopParser() Parser { return noopParser{} }

func (noopParser) Feed(Frame, time.Time) {}
func (noopParser) Result() Metrics       { return Metrics{Terminated: true} }

// noopReporter is satisfied only by noopParser. IsNoop uses it so a caller
// outside this package can detect the no-op parser without depending on
// its concrete (unexported) type.
type noopReporter interface{ isNoop() bool }

func (noopParser) isNoop() bool { return true }

// IsNoop reports whether p is the Parser returned by NewNoopParser. The tap
// (internal/proxy/tap.go) uses this to skip feeding its sse.Framer entirely
// when the parser will discard every frame anyway — which matters
// specifically for an encoded (Content-Encoding: gzip/br/...) response
// body: it contains no plaintext "\n\n" separator, so a real Framer fed
// those bytes would buffer the entire body and rescan the growing buffer
// on every Read (quadratic CPU, unbounded memory) for a parser that was
// never going to look at any of it.
func IsNoop(p Parser) bool {
	nr, ok := p.(noopReporter)
	return ok && nr.isNoop()
}
