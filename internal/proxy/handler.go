package proxy

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"local-proxy/internal/budget"
	"local-proxy/internal/config"
	"local-proxy/internal/enrich"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/sse"
	"local-proxy/internal/store"
	"local-proxy/internal/upstream"
	"local-proxy/internal/upstream/token"
)

// maxRequestPeek bounds how much of the request body is buffered in memory
// to extract the explicit request-metadata allowlist. It does NOT bound what
// gets forwarded: a larger body is still sent upstream in full (see
// readAndPeekBody), while metadata beyond the cap remains unobserved.
const maxRequestPeek = 8 << 20 // 8 MiB

// maxResponsePeek bounds how much of a non-streaming response body
// BufferedTap keeps around to parse usage/finish_reason/etc from. As with
// the request side, the cap never truncates what reaches the client — only
// the transient copy kept for parsing (see internal/proxy/tap.go).
const maxResponsePeek = 1 << 20 // 1 MiB

var (
	errConflictingCredentials = errors.New("proxy: conflicting credentials")
	errMissingCredentials     = errors.New("proxy: missing credentials")
)

// Deps are the collaborators New wires into the handler.
type Deps struct {
	Registry upstream.Registry
	Resolver *keys.Resolver
	Writer   store.Writer
	Budget   BudgetGate // nil disables caps
	Timeouts config.Timeouts
	// Clock is injectable for tests; production callers pass time.Now.
	Clock func() time.Time
	// Proxy picks the outbound HTTP proxy for upstream calls. Nil means
	// http.ProxyFromEnvironment (HTTPS_PROXY/HTTP_PROXY/NO_PROXY), for hosts
	// that reach providers only through one.
	Proxy func(*http.Request) (*url.URL, error)
}

// handlerImpl is the http.Handler New returns: the single integration point
// where routing, key resolution, byte-exact forwarding and event assembly
// all meet.
type handlerImpl struct {
	deps      Deps
	transport *http.Transport
	// byProvider holds a transport of its own for every provider with a
	// private trust pool (Provider.RootCAs, from ca_file), keyed by provider
	// name; every other provider shares transport.
	byProvider map[string]*http.Transport
}

// New builds the proxy's HTTP handler. The returned handler forwards every
// request body to its resolved upstream byte for byte, and writes exactly
// one event.CallEvent to deps.Writer per request that reaches a router —
// requests rejected before that point (bad credentials, unknown provider, budget refusal)
// write nothing.
func New(deps Deps) http.Handler {
	if deps.Clock == nil {
		deps.Clock = time.Now
	}
	// Two of the three timeouts live on the transport; the third (idle
	// silence between chunks) lives in NewIdleReader, applied per response
	// below. Deliberately no http.Client and no Client.Timeout: that would
	// bound total request duration and cut off a legitimate long-running
	// generation.
	proxyFunc := deps.Proxy
	if proxyFunc == nil {
		proxyFunc = http.ProxyFromEnvironment
	}
	transport := &http.Transport{
		Proxy:                 proxyFunc,
		DialContext:           (&net.Dialer{Timeout: deps.Timeouts.Connect}).DialContext,
		ResponseHeaderTimeout: deps.Timeouts.ResponseHeader,
		ForceAttemptHTTP2:     true,
		MaxIdleConnsPerHost:   32,
	}
	// A provider with its own trust pool gets a clone of that transport
	// (same proxy, timeouts and pooling) that trusts only its RootCAs, so a
	// private CA never widens trust for any other provider.
	byProvider := map[string]*http.Transport{}
	for _, p := range deps.Registry {
		if p.RootCAs == nil {
			continue
		}
		t := transport.Clone()
		t.TLSClientConfig = &tls.Config{RootCAs: p.RootCAs}
		byProvider[p.Name] = t
	}
	return &handlerImpl{deps: deps, transport: transport, byProvider: byProvider}
}

// transportFor picks the provider's own transport if it has one, otherwise
// the shared default.
func (h *handlerImpl) transportFor(provider string) *http.Transport {
	if t, ok := h.byProvider[provider]; ok {
		return t
	}
	return h.transport
}

func (h *handlerImpl) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	started := h.deps.Clock()

	cred, err := credentialFrom(r)
	if err != nil {
		writeError(w, credentialStatus(err))
		return
	}

	provider, remainder, ok := h.deps.Registry.Resolve(r.URL.Path)
	if !ok {
		// Reached no router at all: not a data point about any provider,
		// so no event is written (see the error-to-status table in the
		// task brief).
		writeUnknownProviderError(w, firstPathSegment(r.URL.Path))
		return
	}

	key, err := h.deps.Resolver.Resolve(r.Context(), cred, provider.Name)
	if err != nil {
		writeError(w, resolverStatus(err))
		return
	}
	writer := h.deps.Writer
	if gate := h.deps.Budget; gate != nil {
		if r.Method == http.MethodPost {
			v := gate.Check(key.Project, provider.Name)
			if v.Decision == budget.Exceeded || v.Decision == budget.Unavailable {
				slog.Debug("budget: refused", "project", key.Project, "provider", provider.Name, "decision", v.Decision)
				writeBudgetError(w, v)
				return
			}
		}
		writer = recordingWriter{next: writer, gate: gate, project: key.Project}
	}
	upstreamCred := provider.CredentialFor(key.Project)

	var reqBytes atomic.Int64
	requestMeta, peekErr := readAndPeekBody(r, &reqBytes, provider.Name)
	surface := upstream.SurfaceOf(remainder)
	metadataVersion, metadataComplete := requestMeta.Version, requestMeta.Complete

	ev := event.CallEvent{
		ID:               newEventID(),
		TS:               started,
		KeyID:            key.KeyID,
		Provider:         provider.Name,
		UpstreamKeyLabel: upstreamCred.Label,
		Surface:          surface,
		Stream:           requestMeta.Stream,
		Model:            requestMeta.Model,
		CostCurrency:     provider.CostCurrency,

		RequestMetadataVersion:          &metadataVersion,
		RequestMetadataComplete:         &metadataComplete,
		RequestedModelBase:              requestMeta.ModelBase,
		RequestedReasoningEffort:        requestMeta.ReasoningEffort,
		RequestedMaxTokens:              requestMeta.MaxTokens,
		RequestedProviderOnly:           requestMeta.ProviderOnly,
		RequestedProviderAllowFallbacks: requestMeta.ProviderAllowFallbacks,
		RequestedModelProvider:          requestMeta.ModelProvider,
		RequestedModelAllowFallbacks:    requestMeta.ModelProviderAllowFallbacks,
		// "other" is proxied but never parsed (see modifyResponse below) —
		// its outcome/metrics are not an observation of anything, so it
		// must never enter the purchasing headline population (see
		// store.HeadlinePopulationSQL). peekTruncated is item 4's own
		// fallback flag: it's true only when the peek window ran out
		// before both model and stream had been found with certainty.
		Unparsed:      surface == "other",
		PeekTruncated: requestMeta.CoreTruncated,
	}

	if peekErr != nil {
		// The client went away (or the connection otherwise failed) while
		// we were reading the request body to peek model/stream — before
		// any bytes reached the upstream. Forwarding r.Body now would ship
		// upstream a body shorter than the Content-Length already promised
		// on the outbound request, which the transport then fails on; left
		// unhandled, that surfaces as upstream_error/connection, blaming
		// whatever provider happens to be configured for a problem that
		// was entirely on the client's side of the wire, and it is also
		// the one place byte-exact forwarding was actually being breached
		// (a truncated body under an untruncated Content-Length is not
		// "byte-exact", it's corrupt). Record the true cause and stop:
		// nothing is forwarded.
		ev.RequestBytes = reqBytes.Load()
		ev.Outcome = event.OutcomeClientAbort
		ev.TotalMs = h.deps.Clock().Sub(started).Milliseconds()
		writer.Write(ev)
		return
	}

	// A rotating credential (ADR-0006) is obtained here, before the reverse
	// proxy starts, so a token that cannot be had becomes a clean 502 and a
	// token-class event instead of an unauthenticated upstream call. Nothing
	// is forwarded on that path. The error itself (which may carry a bounded
	// token-endpoint excerpt) goes nowhere: neither the event nor the body.
	auth := upstreamCred.Auth
	if p, ok := auth.(upstream.Preparer); ok {
		prepared, err := p.Prepare(r.Context())
		if err != nil {
			switch {
			case r.Context().Err() != nil:
				// The client left while we waited for the token: its
				// abort, not the provider's failure.
				ev.Outcome = event.OutcomeClientAbort
			case token.IsRejected(err):
				ev.Outcome, ev.ErrorClass = event.OutcomeUpstreamError, event.ErrTokenAuth
			default:
				ev.Outcome, ev.ErrorClass = event.OutcomeUpstreamError, event.ErrToken
			}
			ev.RequestBytes = reqBytes.Load()
			ev.TotalMs = h.deps.Clock().Sub(started).Milliseconds()
			writer.Write(ev)
			writeTokenUnavailableError(w)
			return
		}
		auth = prepared
	}

	// Per-request state filled in by director/modifyResponse/errorHandler,
	// read back once rp.ServeHTTP has returned (i.e. after the response —
	// or the failure to get one — has been fully resolved). idleTimedOut is
	// the only one of these written from a different goroutine (the idle
	// timer, see NewIdleReader), so it alone needs atomic access.
	var (
		httpStatus   int
		ttfbMs       *int64
		tp           tapper
		transportErr error
		idleTimedOut atomic.Bool
	)

	director := func(outreq *http.Request) {
		outreq.URL.Scheme = provider.BaseURL.Scheme
		outreq.URL.Host = provider.BaseURL.Host
		outreq.URL.Path = joinPath(provider.BaseURL.Path, remainder)
		outreq.URL.RawPath = ""
		outreq.Host = provider.BaseURL.Host
		// Apply swaps the caller's virtual key for the real credential bound to
		// the caller's project and strips every inbound credential header.
		// Anything that can fail to obtain its credential is a Preparer and
		// has already done so above, so auth here only sets headers from a
		// credential in hand: BearerAuth, NoAuth and a prepared token never
		// return an error. Inbound credentials are stripped on every path,
		// including a failed Apply (TokenAuth.Apply strips before Prepare),
		// so the caller's key is never forwarded; a future Authenticator
		// that failed here anyway would send the request without any
		// credential and get an auth error back, still a classified event.
		_ = auth.Apply(outreq.Context(), outreq)
	}

	modifyResponse := func(res *http.Response) error {
		now := h.deps.Clock()
		ms := now.Sub(started).Milliseconds()
		ttfbMs = &ms
		httpStatus = res.StatusCode
		// The upstream refused the credential we sent: let a rotating token
		// drop it so the next request fetches a fresh one. 403 is a
		// permission answer about a valid token, so it does not count.
		if res.StatusCode == http.StatusUnauthorized {
			if rj, ok := auth.(upstream.Rejecter); ok {
				rj.Rejected()
			}
		}
		if lookupID, ok := enrich.SelectLookupID(provider.Name, surface, res.Header.Get("X-Generation-Id"), ""); ok && lookupID.Source == enrich.SourceResponseHeader {
			ev.ResponseHeaderGenerationID = &lookupID.Value
		}

		// parseFn (used only for a non-streaming response) treats "chat" and
		// "other" the same, because ParseOpenAIResponse/ParseAnthropicResponse
		// both unconditionally report Terminated: true — a buffered response
		// has no notion of being cut short, so an unrecognised body shape
		// just yields empty metrics, never a false stream_broken. The
		// streaming case has no such safety net (see parserFor), which is
		// why it gets its own dedicated no-op parser.
		var parseFn func([]byte) sse.Metrics
		switch surface {
		case "messages":
			parseFn = sse.ParseAnthropicResponse
		case "decisions":
			parseFn = sse.ParseDecisionsResponse
		default:
			parseFn = sse.ParseOpenAIResponse
		}

		// Nothing else in this codebase looks at Content-Encoding. Every
		// mainstream SDK sends its own Accept-Encoding, which suppresses
		// http.Transport's transparent decompression (Transport only
		// decompresses when it added that header itself) — so a router
		// that serves gzipped (or otherwise encoded) SSE hands us the
		// compressed bytes as-is. Feeding those to sse.Framer never
		// produces a frame — Metrics.Terminated stays false forever — so a
		// perfectly healthy streamed response would be recorded as
		// stream_broken, the headline failure metric, for every call on
		// that router. The buffered (non-stream) parsers merely fail
		// json.Unmarshal on compressed bytes and silently return empty
		// metrics, quietly losing tokens/cost the same way. Route both
		// cases through the same no-op treatment parserFor already applies
		// to a surface this proxy does not understand ("other") — the
		// reasoning is identical, just not previously applied to this
		// input. This is a decision to stop PARSING, never to stop
		// RELAYING: res.Body itself is untouched below and reaches the
		// client exactly as the upstream sent it, compressed bytes and
		// all — byte-exact forwarding does not bend for this.
		compressed := false
		if ce := res.Header.Get("Content-Encoding"); ce != "" && !strings.EqualFold(ce, "identity") {
			compressed = true
			parseFn = func([]byte) sse.Metrics { return sse.Metrics{Terminated: true} }
			// The no-op treatment above stops a healthy encoded stream from
			// being misrecorded as stream_broken, but it is just as blind to
			// a genuinely broken one — it would report that "ok" too. Mark
			// the row unobserved rather than silently fine (see
			// store.HeadlinePopulationSQL and migrations/004_*.sql).
			ev.Unparsed = true
		}

		var t tapper
		if requestMeta.Stream {
			p := parserFor(surface)
			if compressed {
				p = sse.NewNoopParser()
			}
			t = NewTapReader(res.Body, p, h.deps.Clock)
		} else {
			t = NewBufferedTap(res.Body, maxResponsePeek, parseFn)
		}
		tp = t
		res.Body = NewIdleReader(t, h.deps.Timeouts.Idle, func() { idleTimedOut.Store(true) })
		return nil
	}

	errorHandler := func(rw http.ResponseWriter, _ *http.Request, err error) {
		transportErr = err
		oc, _ := event.ClassifyTransport(err)
		status := http.StatusBadGateway
		if oc == event.OutcomeTimeout {
			status = http.StatusGatewayTimeout
		}
		rw.WriteHeader(status)
	}

	rp := &httputil.ReverseProxy{
		Director: director,
		// FlushInterval = -1 flushes every write to the client immediately.
		// Without it the response is buffered and time-to-first-token dies
		// silently while every functional test still passes.
		FlushInterval:  -1,
		Transport:      h.transportFor(provider.Name),
		ModifyResponse: modifyResponse,
		ErrorHandler:   errorHandler,
	}

	// finish assembles and writes the event from whatever per-request state
	// got captured above. It must run exactly once per request that reached
	// this point, on EVERY exit path — including the panic path below.
	// panicked reports whether finish is running from that panic path
	// (a mid-copy failure recovered below), as opposed to rp.ServeHTTP
	// having returned normally.
	finish := func(panicked bool) {
		ev.RequestBytes = reqBytes.Load()
		ev.HTTPStatus = httpStatus
		ev.TotalMs = h.deps.Clock().Sub(started).Milliseconds()
		ev.TTFBMs = ttfbMs

		var m sse.Metrics
		if tp != nil {
			m = tp.Result()
			if tp.Unparsed() {
				ev.Unparsed = true
			}
		}

		// idleTimedOut is tested before the generic transportErr:
		// transportErr can only be set by a RoundTrip failure, which
		// happens before response headers ever arrive — before
		// ModifyResponse (and so idleTimedOut) can even become possible —
		// so today the two can never both be true for the same request.
		// Ordering the specific cause first keeps this switch correct
		// regardless, and makes that invariant an implementation detail
		// rather than something this code silently depends on.
		switch {
		case idleTimedOut.Load():
			ev.Outcome, ev.ErrorClass = event.OutcomeTimeout, event.ErrTimeout
		case transportErr != nil:
			ev.Outcome, ev.ErrorClass = event.ClassifyTransport(transportErr)
		case httpStatus >= 400:
			ev.Outcome, ev.ErrorClass = event.OutcomeUpstreamError, event.ClassifyStatus(httpStatus)
		case m.StreamError:
			// The stream carried an in-band error object: this is an
			// upstream failure despite HTTP 200, not a truncated stream —
			// see TestOpenAIStreamWithErrorObjectIsUpstreamErrorDespite200.
			// The code inside the error (RouterAI reports 429 this way) is
			// more precise than a generic server_error when present.
			ev.Outcome, ev.ErrorClass = event.OutcomeUpstreamError, event.ErrServerError
			if m.StreamErrorStatus != 0 {
				ev.ErrorClass = event.ClassifyStatus(m.StreamErrorStatus)
			}
		case panicked || (requestMeta.Stream && !m.Terminated):
			// The transfer was genuinely INTERRUPTED: either the response
			// copy itself failed (recovered as a panic above — e.g. the
			// upstream dropped the connection, or the client did), or this
			// was a streamed response whose surface never emitted its
			// terminal marker ([DONE]/finish_reason for OpenAI,
			// message_stop for Anthropic) despite the copy otherwise
			// finishing cleanly (e.g. a graceful chunked-encoding EOF mid-
			// answer). Either way the client did not receive a complete
			// response.
			//
			// ONLY here — where we already know the transfer was cut short
			// — do we consult r.Context().Err() to tell a genuine client
			// disconnect apart from the upstream being at fault. Context
			// state on its own, checked unconditionally at the end of a
			// request, is NOT evidence of an abort: Go's http.Server
			// cancels a request's context whenever the client's connection
			// closes, including the perfectly ordinary case of a client
			// that received its whole response and hung up immediately
			// after — ReverseProxy has already finished relaying by then.
			// On loopback that race is won often enough to matter: a plain
			// curl request that completed normally was once recorded as
			// client_abort (Task 17's end-to-end run), which silently
			// inflates failures-per-1000 — the number a purchasing
			// decision rests on — in a way that looks plausible rather
			// than broken. A completed transfer must always be "ok"
			// (below) regardless of what r.Context().Err() says; do not
			// "simplify" this back to a bare context check.
			switch {
			case errors.Is(r.Context().Err(), context.Canceled):
				ev.Outcome, ev.ErrorClass = event.OutcomeClientAbort, ""
			case requestMeta.Stream:
				ev.Outcome, ev.ErrorClass = event.OutcomeStreamBroken, event.ErrConnection
			default:
				// Not event.OutcomeProxyError: the upstream dropping the
				// connection (or, for a non-stream body, the copy panicking
				// for any other reason) is not our bug, and labelling it as
				// one would distort which router looks unreliable.
				ev.Outcome, ev.ErrorClass = event.OutcomeUpstreamError, event.ErrConnection
			}
		default:
			ev.Outcome = event.OutcomeOK
		}

		ev.FinishReason = m.FinishReason
		ev.UpstreamProvider = m.UpstreamProvider
		ev.ResponseModel = m.ResponseModel
		ev.GenerationID = m.GenerationID
		headerGenerationID := ""
		if ev.ResponseHeaderGenerationID != nil {
			headerGenerationID = *ev.ResponseHeaderGenerationID
		}
		_, ev.RouteEnrichmentPending = enrich.SelectLookupID(
			ev.Provider,
			ev.Surface,
			headerGenerationID,
			ev.GenerationID,
		)
		if provider.NoAuth {
			// auth: none has no key to look the route up with.
			ev.RouteEnrichmentPending = false
		}
		ev.NativeFinishReason = m.NativeFinishReason
		ev.PromptTokens = m.PromptTokens
		ev.CompletionTokens = m.CompletionTokens
		ev.ReasoningTokens = m.ReasoningTokens
		ev.CachedTokens = m.CachedTokens
		ev.CostReported = m.Cost

		if m.HasFirstOutput {
			ttft := m.FirstOutputAt.Sub(started).Milliseconds()
			ev.TTFTMs = &ttft
		}
		if ttfbMs != nil {
			sm := ev.TotalMs - *ttfbMs
			ev.StreamMs = &sm
		}

		writer.Write(ev)
	}

	// httputil.ReverseProxy does NOT route a body-copy error (as opposed to
	// a RoundTrip error) through ErrorHandler at all: once headers are
	// already written, a read error from our tap/idle-reader chain — which
	// is exactly what an idle timeout or a client disconnect mid-stream
	// produces — makes ReverseProxy panic with http.ErrAbortHandler (under
	// a real net/http.Server; net/http/httputil's own shouldPanicOnCopyError
	// gates this on http.ServerContextKey being set, which httptest's
	// direct ServeHTTP calls never do, so this path is invisible to a naive
	// test). net/http's server recovers that specific panic to abort the
	// connection cleanly — but the recover happens far above this method,
	// so without catching it here first, every idle-timeout or late
	// client-abort would skip finish() entirely and no calls row would ever
	// be written for that request. Catch it, write the event, then
	// re-panic with the same value so the server still aborts the
	// connection exactly as it would have.
	defer func() {
		if rec := recover(); rec != nil {
			finish(true)
			panic(rec)
		}
	}()
	rp.ServeHTTP(w, r)
	finish(false)
}

// tapper is the common surface TapReader and BufferedTap both satisfy that
// this handler needs: pass bytes through unaltered (io.ReadCloser) and,
// once done, report what was collected.
type tapper interface {
	io.ReadCloser
	Result() sse.Metrics
	// Unparsed reports whether this tap gave up parsing partway through
	// the response (TapReader's framer buffer cap — see tap.go); such a
	// row's metrics are incomplete and must be flagged the same way a
	// compressed or unmodelled-surface response already is.
	Unparsed() bool
}

// parserFor picks the sse.Parser for a streamed response by surface.
// "other" (any surface this proxy does not model, e.g. /v1/embeddings) gets
// sse.NewNoopParser: running an unrecognised shape through the OpenAI
// parser would make it report Terminated: false forever — it would never
// see a finish_reason/[DONE] it understands — and so misreport perfectly
// healthy traffic on that surface as stream_broken.
func parserFor(surface string) sse.Parser {
	switch surface {
	case "messages":
		return sse.NewAnthropicParser()
	case "chat":
		return sse.NewOpenAIParser()
	}
	return sse.NewNoopParser()
}

// readAndPeekBody reads at most maxRequestPeek bytes of r.Body for bounded
// request-metadata extraction, then restores r.Body so the upstream request
// carries the original bytes in full — including whatever lies beyond the cap.
// counted accumulates the total number of body bytes actually forwarded.
//
// A non-nil err means the read itself failed — most commonly the client
// disconnecting mid-upload — before maxRequestPeek or EOF was reached.
// The caller must not forward the body in that case: r.Body is left
// unmodified (still partially drained), and forwarding it as-is would
// send upstream fewer bytes than the request's original Content-Length
// already promised, which the transport then fails on — a failure that
// belongs to the client, not to whatever provider happens to be on the
// other end.
func readAndPeekBody(r *http.Request, counted *atomic.Int64, providerName string) (requestMetadata, error) {
	peeked, err := io.ReadAll(io.LimitReader(r.Body, maxRequestPeek))
	counted.Add(int64(len(peeked)))
	meta := extractRequestMetadataForProvider(peeked, providerName)
	if err != nil {
		return meta, err
	}

	if int64(len(peeked)) < maxRequestPeek {
		// io.ReadAll stopped short of the cap only because it hit EOF: the
		// body is exactly what we peeked, nothing more to forward.
		r.Body = io.NopCloser(bytes.NewReader(peeked))
		return meta, nil
	}

	// The body may extend past the cap. Forward the peeked prefix followed
	// by whatever remains of the original body, counting those bytes as
	// they're read so RequestBytes still reflects what actually went out —
	// this is the "still forwarded whole, just without model extraction"
	// case.
	r.Body = io.NopCloser(io.MultiReader(bytes.NewReader(peeked), &countingReader{r: r.Body, n: counted}))
	return meta, nil
}

// countingReader tees the number of bytes read into n, without altering
// what's read.
type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		c.n.Add(int64(n))
	}
	return n, err
}

// skipJSONValue discards exactly one JSON value at dec's current position —
// whatever its nesting — using only dec.Token(), so a large "messages"
// array costs only the memory of whichever single token is in flight at
// any moment (e.g. one message's content string), never the whole array:
// nothing skipped here is retained past the call that read it.
func skipJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok || d == '}' || d == ']' {
		return nil // scalar value (string/number/bool/null) already consumed
	}
	for depth := 1; depth > 0; {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		if d, ok := tok.(json.Delim); ok {
			switch d {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	return nil
}

// joinPath appends remainder (which always starts with "/", per
// upstream.Registry.Resolve) to a provider's configured base path without
// producing a double slash.
func joinPath(base, remainder string) string {
	return strings.TrimSuffix(base, "/") + remainder
}

// credentialFrom extracts the caller's presented virtual key from either
// Authorization: Bearer or x-api-key (the Anthropic SDK uses the latter).
// Both may be set only if they agree; otherwise the request is ambiguous
// and rejected outright.
func credentialFrom(r *http.Request) (string, error) {
	bearer := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.Header.Get("Authorization") == "" {
		bearer = ""
	}
	xkey := r.Header.Get("x-api-key")
	switch {
	case bearer != "" && xkey != "" && bearer != xkey:
		return "", errConflictingCredentials
	case bearer != "":
		return bearer, nil
	case xkey != "":
		return xkey, nil
	}
	return "", errMissingCredentials
}

func credentialStatus(err error) int {
	if errors.Is(err, errConflictingCredentials) {
		return http.StatusBadRequest
	}
	return http.StatusUnauthorized // errMissingCredentials
}

// resolverStatus maps keys.Resolver's sentinel errors to the exact statuses
// from the task brief's error table. All of these are returned before any
// upstream call, so no event is written for them.
func resolverStatus(err error) int {
	switch {
	case errors.Is(err, keys.ErrProviderNotAllowed):
		return http.StatusForbidden
	case errors.Is(err, keys.ErrUnavailable):
		return http.StatusServiceUnavailable
	default: // ErrMalformed, ErrUnknown, ErrRevoked, ErrExpired
		return http.StatusUnauthorized
	}
}

func writeError(w http.ResponseWriter, status int) {
	http.Error(w, http.StatusText(status), status)
}

// firstPathSegment extracts the first "/"-separated segment of path — the
// same substring upstream.Registry.Resolve uses to look up a provider — so
// an unknown-provider error can name exactly what was looked up and
// nothing else (no request body, no headers).
func firstPathSegment(path string) string {
	trimmed := strings.TrimPrefix(path, "/")
	name, _, _ := strings.Cut(trimmed, "/")
	return name
}

// writeUnknownProviderError writes the 404 for a first path segment that
// matches no configured provider, in the OpenAI error-object shape clients
// already know how to decode, instead of a plain-text body. name is only
// ever the path segment itself (see firstPathSegment) — never anything
// echoed from the request body or headers.
func writeUnknownProviderError(w http.ResponseWriter, name string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	body, _ := json.Marshal(map[string]any{
		"error": map[string]string{
			"message": "unknown provider: " + name,
			"type":    "invalid_request_error",
			"code":    "unknown_provider",
		},
	})
	w.Write(body)
}

// writeTokenUnavailableError writes the 502 for a rotating upstream token that
// could not be obtained, in the same OpenAI error-object shape as
// writeUnknownProviderError. The body is fixed text: it never carries the
// fetch error, the token or the authorization key.
func writeTokenUnavailableError(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadGateway)
	body, _ := json.Marshal(map[string]any{
		"error": map[string]string{
			"message": "upstream token unavailable",
			"type":    "upstream_error",
			"code":    "upstream_token_unavailable",
		},
	})
	w.Write(body)
}

// newEventID generates a random UUIDv4 for CallEvent.ID (the calls table's
// id column is uuid). No dependency is pulled in for this: 16 random bytes
// with the version/variant bits set per RFC 4122 is all a v4 UUID is.
func newEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
