package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"local-proxy/internal/budget"
	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/keys"
	"local-proxy/internal/upstream"
)

const budgetResponseWithCost = `{"id":"gen-1","usage":{"prompt_tokens":1,"completion_tokens":1,"cost":0.25}}`
const budgetResponseWithoutCost = `{"id":"gen-1","usage":{"prompt_tokens":1,"completion_tokens":1}}`

type budgetRecord struct {
	project, provider, callID string
	ts                        time.Time
	cost                      *float64
}

type budgetTestLog struct {
	mu      sync.Mutex
	entries []string
}

func (l *budgetTestLog) add(entry string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, entry)
}

type testBudgetGate struct {
	verdict budget.Verdict
	checks  [][2]string
	records []budgetRecord
	log     *budgetTestLog
}

func (g *testBudgetGate) Check(project, provider string) budget.Verdict {
	g.checks = append(g.checks, [2]string{project, provider})
	v := g.verdict
	v.Project, v.Provider = project, provider
	return v
}

func (g *testBudgetGate) Record(project, provider, callID string, ts time.Time, cost *float64) {
	g.records = append(g.records, budgetRecord{project, provider, callID, ts, cost})
	g.log.add("Record")
}

type budgetTestSink struct {
	testSink
	log *budgetTestLog
}

func (s *budgetTestSink) Write(ev event.CallEvent) {
	s.log.add("Write")
	s.testSink.Write(ev)
}

func newBudgetTestHandler(t *testing.T, gate BudgetGate, reg upstream.Registry, log *budgetTestLog) (http.Handler, *budgetTestSink) {
	t.Helper()
	key := testKeyRecord
	key.Project = "p1"
	sink := &budgetTestSink{log: log}
	h := New(Deps{
		Registry: reg,
		Resolver: keys.NewResolver(singleKeySource{k: key}, time.Minute, time.Hour),
		Writer:   sink,
		Budget:   gate,
		Timeouts: config.Timeouts{Connect: time.Second, ResponseHeader: 5 * time.Second, Idle: 5 * time.Second},
	})
	return h, sink
}

func budgetTestUpstream(t *testing.T, response string) (upstream.Registry, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			w.WriteHeader(http.StatusAccepted)
		}
		io.WriteString(w, response)
	}))
	t.Cleanup(up.Close)
	return upstream.Registry{"openrouter": &upstream.Provider{
		Name: "openrouter", BaseURL: mustParseURL(t, up.URL), CostCurrency: "credits",
		Auth: upstream.BearerAuth{Token: "real-upstream-key"},
	}}, &requests
}

func budgetTestRequest(method, path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(method, path, body)
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	return req
}

func budgetTestPOST(h http.Handler) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, budgetTestRequest(http.MethodPost, "/openrouter/v1/chat/completions",
		strings.NewReader(`{"model":"test","messages":[]}`)))
	return w
}

func assertBudgetError(t *testing.T, w *httptest.ResponseRecorder, status int, typ, code, message string) {
	t.Helper()
	if w.Code != status || w.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("status = %d, Content-Type = %q, body = %s", w.Code, w.Header().Get("Content-Type"), w.Body)
	}
	var got map[string]map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid error body: %v", err)
	}
	want := map[string]map[string]string{
		"error": {"type": typ, "code": code, "message": message},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("error = %v, want %v", got, want)
	}
}

type unreadBudgetBody struct{ reads int }

func (b *unreadBudgetBody) Read([]byte) (int, error) {
	b.reads++
	return 0, io.EOF
}

func TestBudgetGateRefusesExceededPOST(t *testing.T) {
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log, verdict: budget.Verdict{
		Decision: budget.Exceeded, Limit: 50, Spent: 50.31, Currency: "credits", Period: config.PeriodTotal,
	}}
	reg, requests := budgetTestUpstream(t, budgetResponseWithCost)
	tokenStarted := make(chan struct{})
	reg["openrouter"].Auth = upstream.TokenAuth{Source: &fakeTokenSource{started: tokenStarted}}
	h, sink := newBudgetTestHandler(t, gate, reg, log)
	body := &unreadBudgetBody{}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, budgetTestRequest(http.MethodPost, "/openrouter/v1/chat/completions", body))

	assertBudgetError(t, w, http.StatusPaymentRequired, "budget_exceeded", "project_budget_exceeded",
		"project p1 budget on openrouter exhausted: 50.31 of 50 credits (period: total)")
	if got := gate.checks; !reflect.DeepEqual(got, [][2]string{{"p1", "openrouter"}}) {
		t.Errorf("budget checks = %v, want one check of p1/openrouter", got)
	}
	if requests.Load() != 0 || sink.count() != 0 || len(gate.records) != 0 || body.reads != 0 {
		t.Errorf("refused request produced %d upstream calls, %d events, %d budget records, %d body reads",
			requests.Load(), sink.count(), len(gate.records), body.reads)
	}
	select {
	case <-tokenStarted:
		t.Error("refused request attempted upstream authentication")
	default:
	}
}

func TestBudgetErrorMessageNamesReset(t *testing.T) {
	reset := time.Date(2027, time.January, 1, 3, 0, 0, 0, time.FixedZone("UTC+3", 3*60*60))
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log, verdict: budget.Verdict{
		Decision: budget.Exceeded, Limit: 50, Spent: 50.31, Currency: "credits", Period: config.PeriodMonth, ResetAt: &reset,
	}}
	reg, _ := budgetTestUpstream(t, budgetResponseWithCost)
	h, _ := newBudgetTestHandler(t, gate, reg, log)

	assertBudgetError(t, budgetTestPOST(h), http.StatusPaymentRequired, "budget_exceeded", "project_budget_exceeded",
		"project p1 budget on openrouter exhausted: 50.31 of 50 credits (period: month, resets 2027-01-01T00:00:00Z)")
}

func TestBudgetGateUnavailableIs503(t *testing.T) {
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log, verdict: budget.Verdict{Decision: budget.Unavailable}}
	reg, requests := budgetTestUpstream(t, budgetResponseWithCost)
	h, sink := newBudgetTestHandler(t, gate, reg, log)

	assertBudgetError(t, budgetTestPOST(h), http.StatusServiceUnavailable, "budget_unavailable", "project_budget_unavailable",
		"project p1 budget on openrouter is not loaded yet; retry shortly")
	if requests.Load() != 0 || sink.count() != 0 || len(gate.records) != 0 {
		t.Errorf("refused request produced %d upstream calls, %d events, %d budget records",
			requests.Load(), sink.count(), len(gate.records))
	}
}

func TestBudgetGateLetsGETThrough(t *testing.T) {
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log, verdict: budget.Verdict{Decision: budget.Exceeded}}
	reg, requests := budgetTestUpstream(t, `{"data":[]}`)
	h, sink := newBudgetTestHandler(t, gate, reg, log)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, budgetTestRequest(http.MethodGet, "/openrouter/v1/models", nil))

	if w.Code != http.StatusAccepted || requests.Load() != 1 || len(gate.checks) != 0 {
		t.Errorf("GET returned %d with %d upstream calls and %d budget checks", w.Code, requests.Load(), len(gate.checks))
	}
	sink.only(t)
}

func TestBudgetRecordsLiteralCost(t *testing.T) {
	record, ev := serveBudgetCost(t, budgetResponseWithCost)
	if record.project != "p1" || record.provider != "openrouter" || record.callID != ev.ID || record.ts != ev.TS {
		t.Errorf("record = %+v, want p1/openrouter with event ID %q and timestamp %v", record, ev.ID, ev.TS)
	}
	if record.cost == nil || *record.cost != 0.25 {
		t.Errorf("record cost = %v, want 0.25", record.cost)
	}
}

func TestBudgetRecordsNilCost(t *testing.T) {
	record, _ := serveBudgetCost(t, budgetResponseWithoutCost)
	if record.cost != nil {
		t.Errorf("record cost = %v, want nil", *record.cost)
	}
}

func serveBudgetCost(t *testing.T, response string) (budgetRecord, event.CallEvent) {
	t.Helper()
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log}
	reg, _ := budgetTestUpstream(t, response)
	h, sink := newBudgetTestHandler(t, gate, reg, log)

	if w := budgetTestPOST(h); w.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body)
	}
	if len(gate.records) != 1 {
		t.Fatalf("recorded %d charges, want 1", len(gate.records))
	}
	return gate.records[0], sink.only(t)
}

func TestBudgetRecordsBeforeWrite(t *testing.T) {
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log}
	reg, _ := budgetTestUpstream(t, budgetResponseWithCost)
	h, _ := newBudgetTestHandler(t, gate, reg, log)

	budgetTestPOST(h)
	assertBudgetWriteOrder(t, log)
}

func TestBudgetRecordsTokenFailureBeforeWrite(t *testing.T) {
	log := &budgetTestLog{}
	gate := &testBudgetGate{log: log}
	var upstreamCalls countingUpstream
	up := upstreamCalls.server(t, http.StatusOK)
	src := &fakeTokenSource{err: errors.New("private upstream token endpoint detail")}
	h, sink := newBudgetTestHandler(t, gate, tokenRegistry(t, up.URL, src), log)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, gigachatRequest(context.Background()))

	assertBudgetError(t, w, http.StatusBadGateway, "upstream_error", "upstream_token_unavailable", "upstream token unavailable")
	if upstreamCalls.calls() != 0 {
		t.Errorf("upstream saw %d requests, want 0", upstreamCalls.calls())
	}
	ev := sink.only(t)
	if ev.Outcome != event.OutcomeUpstreamError || ev.ErrorClass != event.ErrToken {
		t.Errorf("outcome/class = %q/%q, want upstream_error/token", ev.Outcome, ev.ErrorClass)
	}
	assertBudgetWriteOrder(t, log)
	if len(gate.records) != 1 || gate.records[0].cost != nil {
		t.Errorf("token failure recorded %+v, want one nil-cost record", gate.records)
	}
}

func assertBudgetWriteOrder(t *testing.T, log *budgetTestLog) {
	t.Helper()
	log.mu.Lock()
	defer log.mu.Unlock()
	if want := []string{"Record", "Write"}; !reflect.DeepEqual(log.entries, want) {
		t.Errorf("operations = %v, want %v", log.entries, want)
	}
}

func TestNilBudgetChangesNothing(t *testing.T) {
	reg, requests := budgetTestUpstream(t, budgetResponseWithCost)
	h, sink := newBudgetTestHandler(t, nil, reg, &budgetTestLog{})

	if w := budgetTestPOST(h); w.Code != http.StatusOK || w.Body.String() != budgetResponseWithCost || requests.Load() != 1 {
		t.Errorf("status = %d, body = %s, upstream calls = %d", w.Code, w.Body, requests.Load())
	}
	ev := sink.only(t)
	if ev.CostReported == nil || *ev.CostReported != 0.25 {
		t.Errorf("wrong cost on event: %+v", ev)
	}
}
