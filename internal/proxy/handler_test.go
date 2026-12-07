package proxy

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/upstream"
	"local-proxy/internal/upstream/token"
)

func TestForwardsBodyByteForByteAndSwapsCredential(t *testing.T) {
	var gotBody []byte
	var gotAuth, gotXAPIKey string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotAuth = r.Header.Get("Authorization")
		gotXAPIKey = r.Header.Get("x-api-key")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Generation-Id", " gen-header-1 ")
		io.WriteString(w, `{"id":"gen-1","model":"m-response","provider":"Fireworks","usage":{"prompt_tokens":3,"completion_tokens":4,"cost":0.01}}`)
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)

	// Вендорские поля OpenRouter обязаны дойти нетронутыми.
	body := `{"model":"m","max_tokens":16384,"messages":[],"provider":{"only":["deepinfra"],"allow_fallbacks":false},"reasoning":{"effort":"max"},"transforms":["middle-out"]}`
	req := httptest.NewRequest("POST", "/openrouter/api/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if string(gotBody) != body {
		t.Errorf("body was modified:\n got %s\nwant %s", gotBody, body)
	}
	if gotAuth != "Bearer real-upstream-key" {
		t.Errorf("upstream Authorization = %q", gotAuth)
	}
	if gotXAPIKey != "" {
		t.Error("virtual key leaked upstream via x-api-key")
	}

	ev := sink.only(t)
	if ev.Provider != "openrouter" || ev.Surface != "chat" || ev.Model != "m" {
		t.Errorf("event = %+v", ev)
	}
	if ev.UpstreamKeyLabel != config.DefaultKeyLabel {
		t.Errorf("UpstreamKeyLabel = %q, want %q", ev.UpstreamKeyLabel, config.DefaultKeyLabel)
	}
	if ev.UpstreamProvider != "Fireworks" || ev.GenerationID != "gen-1" {
		t.Errorf("upstream fields not captured: %+v", ev)
	}
	if ev.ResponseHeaderGenerationID == nil || *ev.ResponseHeaderGenerationID != "gen-header-1" || !ev.RouteEnrichmentPending {
		t.Errorf("OpenRouter lookup intent not captured: %+v", ev)
	}
	assertStringPointer(t, "ResponseModel", ev.ResponseModel, "m-response")
	if ev.RequestMetadataVersion == nil || *ev.RequestMetadataVersion != 1 || ev.RequestMetadataComplete == nil || !*ev.RequestMetadataComplete {
		t.Errorf("request metadata state not captured: %+v", ev)
	}
	assertStringPointer(t, "RequestedModelBase", ev.RequestedModelBase, "m")
	assertStringPointer(t, "RequestedReasoningEffort", ev.RequestedReasoningEffort, "max")
	assertInt64Pointer(t, "RequestedMaxTokens", ev.RequestedMaxTokens, 16384)
	if !reflect.DeepEqual(ev.RequestedProviderOnly, []string{"deepinfra"}) {
		t.Errorf("RequestedProviderOnly = %#v", ev.RequestedProviderOnly)
	}
	assertBoolPointer(t, "RequestedProviderAllowFallbacks", ev.RequestedProviderAllowFallbacks, false)
	if *ev.CostReported != 0.01 || ev.CostCurrency != "credits" {
		t.Errorf("cost = %v %q", ev.CostReported, ev.CostCurrency)
	}
}

func TestAllTokensProviderPolicyPinIsCapturedWithoutChangingRequest(t *testing.T) {
	var gotBody []byte
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Generation-Id", "foreign-header-must-not-be-stored")
		io.WriteString(w, `{"id":"gen-alltokens","model":"openai/gpt-4.1-mini","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":24,"completion_tokens":13,"cost":0.72}}`)
	}))
	defer up.Close()

	u, err := url.Parse(up.URL)
	if err != nil {
		t.Fatal(err)
	}
	reg := upstream.Registry{
		"alltokens": &upstream.Provider{
			Name:         "alltokens",
			BaseURL:      u,
			Auth:         upstream.BearerAuth{Token: "real-alltokens-key"},
			CostCurrency: "rub",
		},
	}
	h, sink := newTestHandlerWithSource(t, reg, testKeySource{})

	const body = `{"model":"alltokens/auto","messages":[{"content":"PRIVATE-PROMPT"}],"metadata":{"objective":"balanced","provider_policy":{"only":["Anthropic","OpenAI"],"allow_fallbacks":false},"private_note":"DO-NOT-STORE"},"stream":false}`
	req := httptest.NewRequest("POST", "/alltokens/api/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if string(gotBody) != body {
		t.Errorf("body was modified:\n got %s\nwant %s", gotBody, body)
	}

	ev := sink.only(t)
	if !reflect.DeepEqual(ev.RequestedProviderOnly, []string{"Anthropic", "OpenAI"}) {
		t.Errorf("RequestedProviderOnly = %#v", ev.RequestedProviderOnly)
	}
	assertBoolPointer(t, "RequestedProviderAllowFallbacks", ev.RequestedProviderAllowFallbacks, false)
	if ev.ResponseHeaderGenerationID != nil {
		t.Errorf("non-OpenRouter response header was retained: %q", *ev.ResponseHeaderGenerationID)
	}
	if !ev.RouteEnrichmentPending {
		t.Error("eligible AllTokens chat response did not set enrichment intent")
	}
	blob, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(blob, []byte("PRIVATE-PROMPT")) || bytes.Contains(blob, []byte("DO-NOT-STORE")) {
		t.Fatalf("unallowlisted AllTokens request content leaked into event: %s", blob)
	}
}

func TestRequestMetadataDoesNotRetainMessagesOrTools(t *testing.T) {
	const promptMarker = "PROMPT-MARKER-HANDLER-DO-NOT-STORE"
	const toolMarker = "TOOL-MARKER-HANDLER-DO-NOT-STORE"
	body := `{"model":"m","messages":[{"content":"` + promptMarker + `"}],"tools":[{"description":"` + toolMarker + `"}],"reasoning":{"effort":"high"}}`

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{}`)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	blob, err := json.Marshal(sink.only(t))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(blob, []byte(promptMarker)) || bytes.Contains(blob, []byte(toolMarker)) {
		t.Fatalf("request content leaked into event: %s", blob)
	}
}

func TestAnthropicSDKKeyHeaderIsAccepted(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{}`)
	}))
	defer up.Close()
	h, _ := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/messages", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("x-api-key", testFullKey) // Anthropic SDK
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("x-api-key form rejected: %d %s", rec.Code, rec.Body.String())
	}
}

func TestConflictingCredentialHeadersAreRejected(t *testing.T) {
	h, _ := newTestHandler(t, "http://127.0.0.1:1")
	req := httptest.NewRequest("POST", "/openrouter/v1/messages", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	req.Header.Set("x-api-key", "lp_deadbeef_"+strings.Repeat("z", 32))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 400 {
		t.Errorf("status = %d, want 400 on conflicting credentials", rec.Code)
	}
}

func TestUnknownProviderIs404AndWritesNoEvent(t *testing.T) {
	h, sink := newTestHandler(t, "http://127.0.0.1:1")
	req := httptest.NewRequest("POST", "/nope/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 404 {
		t.Errorf("status = %d, want 404", rec.Code)
	}
	if sink.count() != 0 {
		t.Error("a request that reached no router must not produce a calls row")
	}

	// The body must be an OpenAI-shaped JSON error object, not the plain
	// text http.Error produces — a client that decodes errors as JSON
	// (every mainstream SDK) cannot read text/plain.
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var decoded struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("body did not parse as JSON: %v (body=%s)", err, rec.Body.String())
	}
	if decoded.Error.Type != "invalid_request_error" {
		t.Errorf("error.type = %q, want invalid_request_error", decoded.Error.Type)
	}
	if decoded.Error.Code != "unknown_provider" {
		t.Errorf("error.code = %q, want unknown_provider", decoded.Error.Code)
	}
	if !strings.Contains(decoded.Error.Message, "nope") {
		t.Errorf("error.message = %q, want it to name the unknown provider segment %q", decoded.Error.Message, "nope")
	}
}

func TestUpstream429IsClassifiedRateLimit(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(429)
		io.WriteString(w, `{"error":{"code":429,"metadata":{"provider_name":"Together"}}}`)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 429 {
		t.Errorf("status must pass through unchanged, got %d", rec.Code)
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrRateLimit {
		t.Errorf("classification = %q/%q", ev.Outcome, ev.ErrorClass)
	}
}

// RouterAI's decisions API (Jev) answers with bare JSON whose usage is
// input_tokens/output_tokens, not the chat shape. It must be parsed as its
// own surface, not recorded as an unparsed "other" row with 0/0 tokens.
func TestDecisionsResponseRecordsUsageAndIsParsed(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"model":"typesafe/jev-1.13-20260917","answers":{"artifact":{"type":"noul","noul":0.02}},"usage":{"input_tokens":296,"output_tokens":20},"id":"rai-dec-1","provider":"TypeSafe"}`)
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/api/v1/decisions", strings.NewReader(`{"model":"typesafe/jev-1.13","state":{},"questions":{}}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d", rec.Code)
	}
	ev := sink.only(t)
	if ev.Surface != "decisions" || ev.Unparsed {
		t.Errorf("surface/unparsed = %q/%v, want decisions/false", ev.Surface, ev.Unparsed)
	}
	if ev.Outcome != event.OutcomeOK || ev.GenerationID != "rai-dec-1" || ev.UpstreamProvider != "TypeSafe" {
		t.Errorf("outcome/id/provider = %q/%q/%q", ev.Outcome, ev.GenerationID, ev.UpstreamProvider)
	}
	if ev.PromptTokens == nil || *ev.PromptTokens != 296 || ev.CompletionTokens == nil || *ev.CompletionTokens != 20 {
		t.Errorf("tokens = %+v/%+v, want 296/20", ev.PromptTokens, ev.CompletionTokens)
	}
	if ev.RouteEnrichmentPending {
		t.Error("decisions rows have no generation route to enrich")
	}
}

// --- helpers shared by the tests above ---

// testFullKey/testKeyRecord are shared across tests: a single virtual key,
// unrestricted by provider, that newTestHandler's in-memory resolver always
// recognises.
var (
	testFullKey   string
	testKeyRecord keys.Key
)

func init() {
	full, k, err := keys.Generate("test-project", nil)
	if err != nil {
		panic(err)
	}
	testFullKey = full
	testKeyRecord = k
}

// testKeySource is a keys.Source backed by the single testKeyRecord above.
type testKeySource struct{}

func (testKeySource) Get(_ context.Context, keyid string) (*keys.Key, error) {
	if keyid == testKeyRecord.KeyID {
		k := testKeyRecord
		return &k, nil
	}
	return nil, nil
}

// testSink is an in-memory store.Writer that collects every CallEvent
// written to it, safe for concurrent use.
type testSink struct {
	mu  sync.Mutex
	evs []event.CallEvent
}

func (s *testSink) Write(ev event.CallEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evs = append(s.evs, ev)
}

func (s *testSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.evs)
}

// only fails the test unless exactly one event was written, and returns it.
func (s *testSink) only(t *testing.T) event.CallEvent {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.evs) != 1 {
		t.Fatalf("sink has %d events, want exactly 1: %+v", len(s.evs), s.evs)
	}
	return s.evs[0]
}

// all returns a copy of every event written so far.
func (s *testSink) all(t *testing.T) []event.CallEvent {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]event.CallEvent, len(s.evs))
	copy(out, s.evs)
	return out
}

// newTestHandler builds a handler wired to a single "openrouter" provider
// pointed at upstreamURL, an in-memory key resolver that accepts
// testFullKey, and a testSink collecting whatever events get written.
func newTestHandler(t *testing.T, upstreamURL string) (http.Handler, *testSink) {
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
	return newTestHandlerWithSource(t, reg, testKeySource{})
}

// newTestHandlerWithSource is like newTestHandler but lets a test control
// key resolution directly (e.g. a key restricted to another provider, or a
// source that reports the store as unreachable), to exercise the rest of
// the error-to-status table the five required tests don't reach.
func newTestHandlerWithSource(t *testing.T, reg upstream.Registry, src keys.Source) (http.Handler, *testSink) {
	t.Helper()
	resolver := keys.NewResolver(src, time.Minute, time.Hour)
	sink := &testSink{}
	h := New(Deps{
		Registry: reg,
		Resolver: resolver,
		Writer:   sink,
		Timeouts: config.Timeouts{
			Connect:        time.Second,
			ResponseHeader: 5 * time.Second,
			Idle:           5 * time.Second,
		},
		Clock: time.Now,
	})
	return h, sink
}

// --- coverage for the rest of the error-to-status table (the five required
// tests above reach only conflicting-credentials/400 and unknown-provider/404) ---

func TestMissingCredentialIs401(t *testing.T) {
	h, sink := newTestHandler(t, "http://127.0.0.1:1")
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 401 {
		t.Errorf("status = %d, want 401 for a request with no credential at all", rec.Code)
	}
	if sink.count() != 0 {
		t.Error("a request rejected before reaching a router must not produce a calls row")
	}
}

func TestProviderNotAllowedIs403(t *testing.T) {
	full, k, err := keys.Generate("proj", []string{"some-other-provider"})
	if err != nil {
		t.Fatal(err)
	}
	src := singleKeySource{k: k}
	reg := upstream.Registry{
		"openrouter": &upstream.Provider{
			Name:         "openrouter",
			BaseURL:      mustParseURL(t, "http://127.0.0.1:1"),
			Auth:         upstream.BearerAuth{Token: "real-upstream-key"},
			CostCurrency: "credits",
		},
	}
	h, sink := newTestHandlerWithSource(t, reg, src)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+full)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Errorf("status = %d, want 403 for a key not allowed to use this provider", rec.Code)
	}
	if sink.count() != 0 {
		t.Error("a request rejected before reaching a router must not produce a calls row")
	}
}

func TestKeyStoreUnavailableIs503(t *testing.T) {
	full, _, err := keys.Generate("proj", nil)
	if err != nil {
		t.Fatal(err)
	}
	reg := upstream.Registry{
		"openrouter": &upstream.Provider{
			Name:         "openrouter",
			BaseURL:      mustParseURL(t, "http://127.0.0.1:1"),
			Auth:         upstream.BearerAuth{Token: "real-upstream-key"},
			CostCurrency: "credits",
		},
	}
	h, sink := newTestHandlerWithSource(t, reg, downSource{})
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{}`))
	req.Header.Set("Authorization", "Bearer "+full)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 503 {
		t.Errorf("status = %d, want 503 when the key store is unreachable (must not look like a bad key)", rec.Code)
	}
	if sink.count() != 0 {
		t.Error("a request rejected before reaching a router must not produce a calls row")
	}
}

// singleKeySource always answers with the one key it was built with,
// regardless of the keyid asked for — good enough for a test that controls
// exactly which key gets presented.
type singleKeySource struct{ k keys.Key }

func (s singleKeySource) Get(context.Context, string) (*keys.Key, error) {
	k := s.k
	return &k, nil
}

// downSource simulates an unreachable key store: every lookup fails.
type downSource struct{}

func (downSource) Get(context.Context, string) (*keys.Key, error) {
	return nil, errors.New("store down")
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse URL: %v", err)
	}
	return u
}

// TestOversizedRequestBodyIsForwardedWhole pins the global "forwarded byte
// for byte" constraint past maxRequestPeek: a naive implementation that
// simply caps io.ReadAll at the peek limit (as the brief's illustrative
// snippet does) would silently truncate any body larger than 8 MiB instead
// of forwarding it whole. It also pins the fix for a whole-document
// json.Unmarshal's real failure mode: "model" appears well before the
// 8 MiB cutoff here (a "padding" field pushes the body's total size past
// it, not "model" itself), so a token-by-token scan recovers it even
// though the body as a whole is truncated — a single json.Unmarshal over
// the same truncated bytes fails outright and would have silently
// discarded "model" too, despite it being fully present. "stream" never
// appears in this body at all and truncation happens before the object
// closes, so PeekTruncated must be true: its true absence-or-presence past
// "padding" was never actually observed.
func TestOversizedRequestBodyIsForwardedWhole(t *testing.T) {
	padding := strings.Repeat("x", maxRequestPeek+1024)
	body := `{"model":"should-not-be-seen","padding":"` + padding + `"}`

	var gotLen int
	var gotModel string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		gotLen = len(got)
		if string(got) == body {
			gotModel = "exact-match"
		}
		io.WriteString(w, `{}`)
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotLen != len(body) {
		t.Fatalf("upstream received %d bytes, want the full %d — oversized body must not be truncated", gotLen, len(body))
	}
	if gotModel != "exact-match" {
		t.Fatalf("upstream did not receive the body byte-for-byte")
	}

	ev := sink.only(t)
	if ev.Model != "should-not-be-seen" {
		t.Errorf(`Model = %q, want "should-not-be-seen": it appears before the field that pushes the body past the peek cap and must survive the cap regardless of what comes after it`, ev.Model)
	}
	if !ev.PeekTruncated {
		t.Error("PeekTruncated = false, want true: \"stream\" was never reached before the peek window ran out, so its absence is not certain")
	}
	if ev.RequestMetadataComplete == nil || *ev.RequestMetadataComplete {
		t.Errorf("RequestMetadataComplete = %#v, want false after peek cutoff", ev.RequestMetadataComplete)
	}
	if ev.RequestBytes != int64(len(body)) {
		t.Errorf("RequestBytes = %d, want %d", ev.RequestBytes, len(body))
	}
}

// TestModelAndStreamPastPeekCapAreFlaggedNotGuessed pins the fallback for
// the case position-independent scanning genuinely cannot fix: "messages"
// comes first and is itself already larger than maxRequestPeek, so
// "model"/"stream" — which follow it — never enter the peeked window at
// all; no amount of clever scanning recovers bytes that were never read.
// Before this fix the row would have silently recorded stream=false, which
// picks the buffered (non-stream) response tap for what may actually be a
// streamed call — the exact damaging case the review flagged, since it
// makes the row's metrics wrong in a way nothing downstream can detect.
// The fix does not (and cannot) recover the true values; it must instead
// record PeekTruncated=true so the row is excluded from analysis rather
// than trusted.
func TestModelAndStreamPastPeekCapAreFlaggedNotGuessed(t *testing.T) {
	hugeMessages := strings.Repeat("x", maxRequestPeek+1024)
	body := `{"messages":"` + hugeMessages + `","model":"m","stream":true}`

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{}`)
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}

	ev := sink.only(t)
	if ev.Model != "" || ev.Stream != false {
		t.Errorf("Model = %q, Stream = %v: both lie past the peek cap, extracting anything here would be a guess", ev.Model, ev.Stream)
	}
	if !ev.PeekTruncated {
		t.Error("PeekTruncated = false, want true: model/stream truly could not be determined, and that must be recorded rather than silently guessed as empty/false")
	}
	if ev.RequestMetadataComplete == nil || *ev.RequestMetadataComplete {
		t.Errorf("RequestMetadataComplete = %#v, want false after peek cutoff", ev.RequestMetadataComplete)
	}
}

// erroringBody is an io.ReadCloser that yields some bytes and then fails,
// simulating a client disconnecting mid-upload.
type erroringBody struct {
	r   io.Reader
	err error
}

func (e *erroringBody) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		return n, e.err
	}
	return n, err
}

func (e *erroringBody) Close() error { return nil }

// TestClientDisconnectDuringBodyPeekIsClientAbort pins the fix for a body
// read that fails (not just hits EOF) while readAndPeekBody is draining
// r.Body: before the fix, io.ReadAll's error was discarded, r.Body was
// left holding only the partial bytes already read, and the handler
// forwarded that truncated body to the upstream anyway — under the
// request's original (untruncated) Content-Length. The transport then
// failed that mismatch and it was recorded as upstream_error/connection,
// blaming the provider for a client-side disconnect. This must instead be
// recorded as client_abort, and the upstream must never see the request
// at all.
func TestClientDisconnectDuringBodyPeekIsClientAbort(t *testing.T) {
	upstreamCalled := false
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamCalled = true
		io.WriteString(w, `{}`)
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)
	partial := `{"model":"m"`
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions",
		&erroringBody{r: strings.NewReader(partial), err: errors.New("client hung up mid-upload")})
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if upstreamCalled {
		t.Error("upstream received a request — a truncated body must never be forwarded")
	}

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeClientAbort {
		t.Errorf("outcome = %q, want client_abort", ev.Outcome)
	}
	if ev.RequestBytes != int64(len(partial)) {
		t.Errorf("RequestBytes = %d, want %d (bytes actually read before the error)", ev.RequestBytes, len(partial))
	}
}

// TestEventStillWrittenWhenResponseCopyAborts pins a correctness property
// the handler does not get for free from httputil.ReverseProxy: once
// response headers are already sent, a body-copy error (an idle timeout
// firing, or — as reproduced here — the client disconnecting mid-stream)
// does NOT go through ErrorHandler at all. Instead ReverseProxy panics with
// http.ErrAbortHandler, which net/http's real server recovers far above
// this handler — silently skipping this handler's own event-assembly code
// unless ServeHTTP catches that panic itself first (see the recover() in
// ServeHTTP). httptest.NewRecorder alone never reproduces this: Go's
// shouldPanicOnCopyError only panics when the request context carries
// http.ServerContextKey (set by a real server for every request), so this
// test sets it explicitly to reproduce production behaviour rather than
// the quieter, log-only behaviour a bare httptest call would otherwise
// exercise.
func TestEventStillWrittenWhenResponseCopyAborts(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		time.Sleep(300 * time.Millisecond) // hold the connection open past the client's cancel below
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	req = req.WithContext(context.WithValue(ctx, http.ServerContextKey, &http.Server{}))

	rec := httptest.NewRecorder()
	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel() // simulate the client going away mid-stream, after headers arrived
	}()

	func() {
		// A real net/http.Server recovers exactly this panic to abort the
		// connection; reproduce that recovery here so the test observes
		// what ServeHTTP left behind rather than crashing itself.
		defer func() {
			if rec := recover(); rec != nil && rec != http.ErrAbortHandler {
				t.Fatalf("unexpected panic: %v", rec)
			}
		}()
		h.ServeHTTP(rec, req)
	}()

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeClientAbort {
		t.Errorf("Outcome = %q, want %q — a calls row must still be written when the response copy aborts", ev.Outcome, event.OutcomeClientAbort)
	}
}

// TestUpstreamDropConnectionMidStreamIsStreamBroken pins the fix-round-2
// finding: a mid-copy panic recovered in ServeHTTP is not always an idle
// timeout or a client abort. Here the UPSTREAM itself severs the raw TCP
// connection after flushing one chunk — no idle timeout fires (Idle is 5s
// in newTestHandler, far longer than this test runs) and the client never
// cancels anything. httpStatus stays 200 and Metrics.StreamError stays
// false (there was no in-band error object, just a truncated body), so
// without a dedicated fallback this used to fall through to the switch's
// default and get recorded as event.OutcomeOK — an upstream failure
// counted as a success, which is worse than the row going missing: it
// silently inflates the exact reliability number this system exists to
// report. It must instead come out as event.OutcomeStreamBroken (the
// request had Stream: true; the terminal marker for the surface never
// arrived).
func TestUpstreamDropConnectionMidStreamIsStreamBroken(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		hj, ok := w.(http.Hijacker)
		if !ok {
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			return
		}
		// Sever the raw connection with no chunked-encoding terminator and
		// no clean FIN sequence: the client sees a genuine read error, not
		// io.EOF — an upstream connection drop, not a graceful end of
		// stream.
		_ = conn.Close()
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)

	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	// Reproduce what a real net/http.Server sets on every request context,
	// so the mid-copy read error takes the panic path this handler's
	// recover() (and now finish's panicked case) actually has to handle,
	// rather than httptest's quieter log-only behaviour.
	req = req.WithContext(context.WithValue(req.Context(), http.ServerContextKey, &http.Server{}))

	rec := httptest.NewRecorder()
	func() {
		defer func() {
			if rec := recover(); rec != nil && rec != http.ErrAbortHandler {
				t.Fatalf("unexpected panic: %v", rec)
			}
		}()
		h.ServeHTTP(rec, req)
	}()

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeStreamBroken {
		t.Errorf("Outcome = %q, want %q — an upstream connection drop mid-stream must not be recorded as ok", ev.Outcome, event.OutcomeStreamBroken)
	}
	if ev.Outcome == event.OutcomeOK {
		t.Fatal("recorded a false success for a connection the upstream dropped")
	}
}

// TestCompletedResponseIsNeverRecordedAsClientAbort pins fix-round-3's
// finding: a request whose response was fully relayed must be recorded as
// "ok" no matter what the client's socket does afterwards.
//
// This bug is specifically invisible to httptest.NewRecorder: that recorder
// never involves a real connection, so r.Context() is never cancelled by
// anything other than a test explicitly cancelling it. The actual bug is a
// race inside Go's real net/http.Server — it cancels a request's context
// whenever the client's connection closes, including the ordinary case of
// a client that already received its whole response and hung up right
// after. On loopback that race resolves against a "successful" outcome
// often enough to matter (an empirical run of this exact scenario against
// the pre-fix code, with DisableKeepAlives forcing an immediate close after
// each response, showed roughly 1 in 4 clean transfers misclassified as
// client_abort). So this test runs the handler behind a REAL net.Listener
// (via httptest.NewServer, not NewRecorder) with a real client that reads
// the full response and then closes its connection, repeated enough times
// to make the race's absence a meaningful assertion rather than luck.
func TestCompletedResponseIsNeverRecordedAsClientAbort(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"id":"gen-1","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer up.Close()

	h, sink := newTestHandler(t, up.URL)

	// A real listener + real server: the whole point of this test is a real
	// socket, which httptest.NewRecorder cannot provide.
	srv := httptest.NewServer(h)
	defer srv.Close()

	// DisableKeepAlives so the transport tears the connection down promptly
	// once each response is drained, instead of pooling it — this is what
	// makes the client's close race the server's context-cancellation
	// machinery closely enough to reproduce the bug reliably.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	const n = 100
	for i := 0; i < n; i++ {
		req, err := http.NewRequest("POST", srv.URL+"/openrouter/v1/chat/completions", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		req.Header.Set("Authorization", "Bearer "+testFullKey)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		if resp.StatusCode != 200 {
			t.Fatalf("request %d: status = %d", i, resp.StatusCode)
		}
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatalf("request %d: reading full body: %v", i, err)
		}
		resp.Body.Close() // client closes immediately after reading the full response
	}

	// The client fully reading and closing a response only means the bytes
	// were flushed to the socket — the server's own handler goroutine (and
	// so its call to sink.Write) can still be finishing microseconds later.
	// Wait for it rather than racing the test against that ordinary
	// asynchrony.
	deadline := time.Now().Add(2 * time.Second)
	for sink.count() < n && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	evs := sink.all(t)
	if len(evs) != n {
		t.Fatalf("sink has %d events, want %d", len(evs), n)
	}
	badCount := 0
	for i, ev := range evs {
		if ev.Outcome != event.OutcomeOK {
			badCount++
			if badCount <= 5 {
				t.Errorf("event %d: outcome = %q, want ok — the response was fully relayed", i, ev.Outcome)
			}
		}
	}
	if badCount > 0 {
		t.Fatalf("%d/%d completed responses were misrecorded as something other than ok", badCount, n)
	}
}

// upstreamAuthRecorder is an upstream that records the Authorization header
// it received and answers with a minimal successful chat completion.
func upstreamAuthRecorder(t *testing.T, got *string) *url.URL {
	t.Helper()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		*got = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(up.Close)
	u, err := url.Parse(up.URL)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func servePoolRequest(t *testing.T, reg upstream.Registry) event.CallEvent {
	t.Helper()
	h, sink := newTestHandlerWithSource(t, reg, testKeySource{})
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":false}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)
	return sink.only(t)
}

func TestProjectBoundUpstreamKeySignsRequestAndIsRecorded(t *testing.T) {
	var gotAuth string
	u := upstreamAuthRecorder(t, &gotAuth)
	reg := upstream.Registry{"openrouter": &upstream.Provider{
		Name: "openrouter", BaseURL: u, CostCurrency: "credits",
		Auth: upstream.BearerAuth{Token: "real-upstream-key"},
		ByProject: map[string]upstream.Credential{
			testKeyRecord.Project: {Label: "evolution", Auth: upstream.BearerAuth{Token: "evolution-upstream-key"}},
		},
	}}
	ev := servePoolRequest(t, reg)
	if gotAuth != "Bearer evolution-upstream-key" {
		t.Errorf("upstream Authorization = %q, want the project's bound key", gotAuth)
	}
	if ev.UpstreamKeyLabel != "evolution" {
		t.Errorf("UpstreamKeyLabel = %q, want evolution", ev.UpstreamKeyLabel)
	}
}

func TestUnboundProjectUsesFallbackUpstreamKey(t *testing.T) {
	var gotAuth string
	u := upstreamAuthRecorder(t, &gotAuth)
	reg := upstream.Registry{"openrouter": &upstream.Provider{
		Name: "openrouter", BaseURL: u, CostCurrency: "credits",
		Auth: upstream.BearerAuth{Token: "real-upstream-key"}, DefaultLabel: "main",
		ByProject: map[string]upstream.Credential{
			"some-other-project": {Label: "evolution", Auth: upstream.BearerAuth{Token: "evolution-upstream-key"}},
		},
	}}
	ev := servePoolRequest(t, reg)
	if gotAuth != "Bearer real-upstream-key" {
		t.Errorf("upstream Authorization = %q, want the fallback key", gotAuth)
	}
	if ev.UpstreamKeyLabel != "main" {
		t.Errorf("UpstreamKeyLabel = %q, want main", ev.UpstreamKeyLabel)
	}
}

// An outbound HTTP proxy (HTTPS_PROXY on a host that reaches providers only
// through one) must carry the upstream call: the proxy sees the request for
// the provider's host, and the body still arrives byte for byte.
func TestUpstreamCallGoesThroughConfiguredProxy(t *testing.T) {
	var gotHost, gotBody string
	fwd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.URL.Host
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-p","usage":{"prompt_tokens":1,"completion_tokens":1,"cost":0.001}}`)
	}))
	defer fwd.Close()
	proxyURL, _ := url.Parse(fwd.URL)
	upURL, _ := url.Parse("http://provider.invalid")
	reg := upstream.Registry{"openrouter": &upstream.Provider{
		Name: "openrouter", BaseURL: upURL, Auth: upstream.BearerAuth{Token: "real-upstream-key"}, CostCurrency: "credits",
	}}
	h := New(Deps{
		Registry: reg,
		Resolver: keys.NewResolver(testKeySource{}, time.Minute, time.Hour),
		Writer:   &testSink{},
		Timeouts: config.Timeouts{Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second},
		Clock:    time.Now,
		Proxy:    http.ProxyURL(proxyURL),
	})
	body := `{"model":"m","messages":[]}`
	req := httptest.NewRequest("POST", "/openrouter/api/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotHost != "provider.invalid" || gotBody != body {
		t.Errorf("proxy saw host %q body %q", gotHost, gotBody)
	}
}

// Without an explicit Proxy the transport follows HTTP(S)_PROXY/NO_PROXY.
func TestDefaultProxyComesFromEnvironment(t *testing.T) {
	h, _ := newTestHandler(t, "http://127.0.0.1:1")
	if h.(*handlerImpl).transport.Proxy == nil {
		t.Fatal("transport ignores HTTP(S)_PROXY: Proxy is nil")
	}
}

func TestNoAuthProviderForwardsWithoutAnyCredentialAndSkipsEnrichment(t *testing.T) {
	var gotAuth, gotXAPIKey, gotProxyAuth string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotXAPIKey = r.Header.Get("x-api-key")
		gotProxyAuth = r.Header.Get("Proxy-Authorization")
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Generation-Id", "gen-header-1")
		io.WriteString(w, `{"id":"gen-1","model":"m","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	defer up.Close()
	u, _ := url.Parse(up.URL)
	// A canonical enrichment router name on purpose: auth: none must still
	// suppress the lookup intent, since a lookup would need a key.
	reg := upstream.Registry{"openrouter": &upstream.Provider{
		Name: "openrouter", BaseURL: u, Auth: upstream.NoAuth{}, NoAuth: true, CostCurrency: "credits",
	}}
	h, sink := newTestHandlerWithSource(t, reg, testKeySource{})

	req := httptest.NewRequest("POST", "/openrouter/api/v1/chat/completions", strings.NewReader(`{"model":"m","messages":[]}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	req.Header.Set("x-api-key", testFullKey)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if gotAuth != "" || gotXAPIKey != "" || gotProxyAuth != "" {
		t.Fatalf("credential reached a no-auth upstream: Authorization=%q x-api-key=%q Proxy-Authorization=%q", gotAuth, gotXAPIKey, gotProxyAuth)
	}
	ev := sink.only(t)
	if ev.RouteEnrichmentPending {
		t.Error("RouteEnrichmentPending = true for an auth: none provider; no lookup key exists")
	}
	if ev.UpstreamKeyLabel != config.DefaultKeyLabel {
		t.Errorf("UpstreamKeyLabel = %q, want %q", ev.UpstreamKeyLabel, config.DefaultKeyLabel)
	}
}

// --- rotating upstream tokens (ADR-0006): Prepare before forwarding ---

// fakeTokenSource is an upstream.TokenSource that hands out a fixed token or
// error and records every Invalidate call.
type fakeTokenSource struct {
	tok   string
	err   error
	block bool // wait for ctx to be done, then return ctx.Err()
	// started is closed (if non-nil) once Token has been entered.
	started chan struct{}

	mu          sync.Mutex
	invalidated []string
}

func (f *fakeTokenSource) Token(ctx context.Context) (token.Token, error) {
	if f.started != nil {
		close(f.started)
	}
	if f.block {
		<-ctx.Done()
		return token.Token{}, ctx.Err()
	}
	if f.err != nil {
		return token.Token{}, f.err
	}
	return token.Token{Value: f.tok, ExpiresAt: time.Now().Add(30 * time.Minute)}, nil
}

func (f *fakeTokenSource) Invalidate(tok string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.invalidated = append(f.invalidated, tok)
}

func (f *fakeTokenSource) invalidations() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.invalidated...)
}

// tokenRegistry is a one-provider registry ("gigachat") whose fallback
// credential is a TokenAuth over src, labelled "main".
func tokenRegistry(t *testing.T, upstreamURL string, src upstream.TokenSource) upstream.Registry {
	t.Helper()
	return upstream.Registry{"gigachat": &upstream.Provider{
		Name: "gigachat", BaseURL: mustParseURL(t, upstreamURL), CostCurrency: "rub",
		Auth: upstream.TokenAuth{Source: src}, DefaultLabel: "main",
	}}
}

// countingUpstream answers with status and a minimal chat completion,
// recording how many requests and which Authorization/x-api-key it saw.
type countingUpstream struct {
	mu      sync.Mutex
	n       int
	auth    string
	xAPIKey string
}

func (c *countingUpstream) server(t *testing.T, status int) *httptest.Server {
	t.Helper()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		c.n++
		c.auth = r.Header.Get("Authorization")
		c.xAPIKey = r.Header.Get("x-api-key")
		c.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	t.Cleanup(up.Close)
	return up
}

func (c *countingUpstream) calls() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

func gigachatRequest(ctx context.Context) *http.Request {
	req := httptest.NewRequest("POST", "/gigachat/api/v1/chat/completions", strings.NewReader(`{"model":"GigaChat","messages":[]}`))
	req = req.WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	req.Header.Set("x-api-key", testFullKey)
	return req
}

func TestTokenAuthForwardsWithFetchedToken(t *testing.T) {
	var cu countingUpstream
	up := cu.server(t, http.StatusOK)
	src := &fakeTokenSource{tok: "tok-1"}
	h, sink := newTestHandlerWithSource(t, tokenRegistry(t, up.URL, src), testKeySource{})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, gigachatRequest(context.Background()))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if cu.auth != "Bearer tok-1" {
		t.Errorf("upstream Authorization = %q, want the fetched token", cu.auth)
	}
	if strings.Contains(cu.auth, testFullKey) || cu.xAPIKey != "" {
		t.Errorf("virtual key leaked upstream: Authorization=%q x-api-key=%q", cu.auth, cu.xAPIKey)
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeOK {
		t.Errorf("outcome = %q, want ok (error class %q)", ev.Outcome, ev.ErrorClass)
	}
	if ev.UpstreamKeyLabel != "main" {
		t.Errorf("UpstreamKeyLabel = %q, want main", ev.UpstreamKeyLabel)
	}
}

func TestTokenFailureIs502WithTokenClass(t *testing.T) {
	var cu countingUpstream
	up := cu.server(t, http.StatusOK)
	const detail = "SECRET-DETAIL-from-token-endpoint"
	src := &fakeTokenSource{tok: "tok-1", err: &token.FetchError{Status: 0, Err: errors.New("dial tcp: " + detail)}}
	h, sink := newTestHandlerWithSource(t, tokenRegistry(t, up.URL, src), testKeySource{})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, gigachatRequest(context.Background()))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502; body = %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not JSON: %v: %s", err, rec.Body.String())
	}
	if body.Error.Code != "upstream_token_unavailable" || body.Error.Type != "upstream_error" || body.Error.Message != "upstream token unavailable" {
		t.Errorf("error body = %+v", body.Error)
	}
	if s := rec.Body.String(); strings.Contains(s, "tok-1") || strings.Contains(s, detail) || strings.Contains(s, testFullKey) {
		t.Errorf("error body leaks a secret or the fetch detail: %s", s)
	}
	if n := cu.calls(); n != 0 {
		t.Errorf("upstream saw %d requests, want 0", n)
	}

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrToken {
		t.Errorf("outcome/class = %q/%q, want upstream_error/token", ev.Outcome, ev.ErrorClass)
	}
	if ev.ErrorClass != "token" {
		t.Errorf("ErrToken = %q, want the literal \"token\"", ev.ErrorClass)
	}
	if ev.HTTPStatus != 0 {
		t.Errorf("HTTPStatus = %d, want 0", ev.HTTPStatus)
	}
	if ev.UpstreamKeyLabel != "main" {
		t.Errorf("UpstreamKeyLabel = %q, want main", ev.UpstreamKeyLabel)
	}
	if ev.TotalMs < 0 {
		t.Errorf("TotalMs = %d, want >= 0", ev.TotalMs)
	}
	if ev.RequestBytes != int64(len(`{"model":"GigaChat","messages":[]}`)) {
		t.Errorf("RequestBytes = %d", ev.RequestBytes)
	}
	blob, _ := json.Marshal(ev)
	if bytes.Contains(blob, []byte(detail)) {
		t.Errorf("event carries the fetch detail: %s", blob)
	}
}

func TestTokenRejectedIsTokenAuthClass(t *testing.T) {
	var cu countingUpstream
	up := cu.server(t, http.StatusOK)
	src := &fakeTokenSource{err: &token.FetchError{Status: 401}}
	h, sink := newTestHandlerWithSource(t, tokenRegistry(t, up.URL, src), testKeySource{})

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, gigachatRequest(context.Background()))

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrTokenAuth {
		t.Errorf("outcome/class = %q/%q, want upstream_error/token_auth", ev.Outcome, ev.ErrorClass)
	}
	if ev.ErrorClass != "token_auth" {
		t.Errorf("ErrTokenAuth = %q, want the literal \"token_auth\"", ev.ErrorClass)
	}
	if ev.HTTPStatus != 0 || cu.calls() != 0 {
		t.Errorf("HTTPStatus = %d, upstream calls = %d; want 0, 0", ev.HTTPStatus, cu.calls())
	}
}

func TestClientAbortDuringTokenWaitIsClientAbort(t *testing.T) {
	var cu countingUpstream
	up := cu.server(t, http.StatusOK)
	src := &fakeTokenSource{block: true, started: make(chan struct{})}
	h, sink := newTestHandlerWithSource(t, tokenRegistry(t, up.URL, src), testKeySource{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-src.started
		cancel()
	}()
	h.ServeHTTP(httptest.NewRecorder(), gigachatRequest(ctx))

	ev := sink.only(t)
	if ev.Outcome != event.OutcomeClientAbort || ev.ErrorClass != "" {
		t.Errorf("outcome/class = %q/%q, want client_abort with no class", ev.Outcome, ev.ErrorClass)
	}
	if cu.calls() != 0 {
		t.Errorf("upstream saw %d requests, want 0", cu.calls())
	}
}

func TestUpstream401CallsRejected(t *testing.T) {
	for _, tc := range []struct {
		status         int
		wantInvalidate bool
	}{
		{http.StatusUnauthorized, true},
		{http.StatusForbidden, false},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			var cu countingUpstream
			up := cu.server(t, tc.status)
			src := &fakeTokenSource{tok: "tok-1"}
			h, sink := newTestHandlerWithSource(t, tokenRegistry(t, up.URL, src), testKeySource{})

			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, gigachatRequest(context.Background()))

			if rec.Code != tc.status {
				t.Errorf("status = %d, want the upstream's %d relayed", rec.Code, tc.status)
			}
			got := src.invalidations()
			if tc.wantInvalidate && !reflect.DeepEqual(got, []string{"tok-1"}) {
				t.Errorf("invalidations = %q, want [tok-1]", got)
			}
			if !tc.wantInvalidate && len(got) != 0 {
				t.Errorf("invalidations = %q, want none for %d", got, tc.status)
			}
			ev := sink.only(t)
			if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrAuth {
				t.Errorf("outcome/class = %q/%q, want upstream_error/auth", ev.Outcome, ev.ErrorClass)
			}
		})
	}
}

func TestProviderWithRootCAsUsesOwnTransport(t *testing.T) {
	up := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`)
	}))
	defer up.Close()
	pool := x509.NewCertPool()
	pool.AddCert(up.Certificate())

	u := mustParseURL(t, up.URL)
	reg := upstream.Registry{
		"private": &upstream.Provider{
			Name: "private", BaseURL: u, CostCurrency: "rub",
			Auth: upstream.BearerAuth{Token: "real-upstream-key"}, RootCAs: pool,
		},
		"public": &upstream.Provider{
			Name: "public", BaseURL: u, CostCurrency: "rub",
			Auth: upstream.BearerAuth{Token: "real-upstream-key"},
		},
	}
	h, sink := newTestHandlerWithSource(t, reg, testKeySource{})

	serve := func(name string) int {
		req := httptest.NewRequest("POST", "/"+name+"/v1/chat/completions", strings.NewReader(`{"model":"m"}`))
		req.Header.Set("Authorization", "Bearer "+testFullKey)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}

	if code := serve("private"); code != http.StatusOK {
		t.Fatalf("private-CA provider: status = %d, want 200", code)
	}
	if code := serve("public"); code != http.StatusBadGateway {
		t.Errorf("provider without RootCAs: status = %d, want 502 (untrusted cert)", code)
	}
	evs := sink.all(t)
	if len(evs) != 2 {
		t.Fatalf("events = %d, want 2", len(evs))
	}
	if evs[0].Outcome != event.OutcomeOK {
		t.Errorf("private outcome = %q/%q, want ok", evs[0].Outcome, evs[0].ErrorClass)
	}
	if evs[1].Outcome != event.OutcomeUpstreamError || evs[1].ErrorClass != event.ErrConnection {
		t.Errorf("public outcome/class = %q/%q, want upstream_error/connection", evs[1].Outcome, evs[1].ErrorClass)
	}
}

func TestFinishReasonErrorRecordedAsServerError(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"error\"}]}\n\n")
	}))
	defer up.Close()
	h, sink := newTestHandler(t, up.URL)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true}`))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrServerError {
		t.Errorf("Outcome=%q ErrorClass=%q, want upstream_error/server_error", ev.Outcome, ev.ErrorClass)
	}
}
