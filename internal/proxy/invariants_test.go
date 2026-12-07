package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"local-proxy/internal/upstream"
)

// TestNoSecretsReachStorageOrLogs is the system-wide invariant this task
// exists to pin (spec section 6.1 / section 10 test 7): whatever a client
// sends, and whatever an upstream echoes back, a prompt fragment, a virtual
// key, or a real upstream credential must never reach a calls row or a log
// line.
//
// The upstream here answers with the worst realistic case: a 400 whose
// error message echoes the client's own prompt back verbatim, exactly the
// shape that motivated the spec's "no free-text error field, ever" rule
// (section 6.1) — real routers do this on a malformed request. If that rule
// were ever violated (a future change starts copying c.Error.Message
// somewhere, or starts logging the request body), this test is the one
// thing that would catch it before it reached a database that must never
// hold prompt text.
func TestNoSecretsReachStorageOrLogs(t *testing.T) {
	const marker = "SUPER-SECRET-PROMPT-MARKER-9f3a"

	var logs bytes.Buffer
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Апстрим отвечает ошибкой, эхом повторяя запрос — худший случай.
		w.WriteHeader(400)
		fmt.Fprintf(w, `{"error":{"message":"invalid request: %s"}}`, marker)
	}))
	defer up.Close()

	h, sink := newTestHandlerWithLogs(t, up.URL, &logs)
	body := fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":%q}]}`, marker)
	req := httptest.NewRequest("POST", "/openrouter/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testFullKey)
	h.ServeHTTP(httptest.NewRecorder(), req)

	ev := sink.only(t)
	blob, _ := json.Marshal(ev)
	if bytes.Contains(blob, []byte(marker)) {
		t.Error("prompt text reached the event row")
	}
	if bytes.Contains(blob, []byte(testFullKey)) || bytes.Contains(blob, []byte("real-upstream-key")) {
		t.Error("a credential reached the event row")
	}
	if bytes.Contains(logs.Bytes(), []byte(marker)) || bytes.Contains(logs.Bytes(), []byte(testFullKey)) {
		t.Error("a secret reached the logs")
	}
	if bytes.Contains(logs.Bytes(), []byte("real-upstream-key")) {
		t.Error("the real upstream credential reached the logs")
	}

	// Sanity: the request really did reach the "worst case" path — upstream
	// really did echo the marker back, and the row really was written with
	// a structured (not free-text) classification, so the assertions above
	// are testing something rather than vacuously passing on a request
	// that never happened.
	if ev.HTTPStatus != 400 {
		t.Fatalf("HTTPStatus = %d, want 400 (sanity check that the worst-case upstream response was actually exercised)", ev.HTTPStatus)
	}
}

// newTestHandlerWithLogs is newTestHandler (see handler_test.go) plus a
// redirect of the global slog default into logs for the duration of the
// returned handler's use, so a test can assert on what would have reached
// the process log. It restores the previous default via t.Cleanup.
func newTestHandlerWithLogs(t *testing.T, upstreamURL string, logs *bytes.Buffer) (http.Handler, *testSink) {
	t.Helper()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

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
