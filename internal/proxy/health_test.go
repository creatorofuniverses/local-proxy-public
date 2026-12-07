package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestReadyzReportsDBButHealthzDoesNot is pinned by the task-17 brief:
// /healthz must report the process alive even while the database is down
// (the proxy is required to keep proxying — from cache — during a database
// outage, and a probe that fails then would kill a working service);
// /readyz is the one that reports database reachability.
func TestReadyzReportsDBButHealthzDoesNot(t *testing.T) {
	ready := false
	h := HealthHandler(func() bool { return ready })

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/healthz", nil))
	if rec.Code != 200 {
		t.Errorf("/healthz = %d, want 200 even when the DB is down — the process is alive", rec.Code)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 503 {
		t.Errorf("/readyz = %d, want 503 while the DB is unreachable", rec.Code)
	}

	ready = true
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != 200 {
		t.Errorf("/readyz = %d, want 200 once the DB is reachable", rec.Code)
	}
}

// TestMetricsHandlerReportsDroppedEventsTotal pins that /metrics exposes
// store.Async's in-process drop counter as plain text — the counter's only
// visibility outside process memory and logs (task-17 brief, step 5b).
func TestMetricsHandlerReportsDroppedEventsTotal(t *testing.T) {
	h := MetricsHandler(func() int64 { return 42 }, func() int64 { return 0 })

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "dropped_events_total 42") {
		t.Errorf("body = %q, want it to contain %q", rec.Body.String(), "dropped_events_total 42")
	}
}

// TestMetricsHandlerReportsFallbackEventsTotal pins that /metrics also
// exposes store.Async.FallbackWritten — the counter that makes a
// Postgres-outage window's JSONL-fallback writes visible next to
// dropped_events_total, since a successful fallback append does not
// increment that counter but the event is just as absent from calls until
// someone replays the file by hand.
func TestMetricsHandlerReportsFallbackEventsTotal(t *testing.T) {
	h := MetricsHandler(func() int64 { return 0 }, func() int64 { return 17 })

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "fallback_events_total 17") {
		t.Errorf("body = %q, want it to contain %q", rec.Body.String(), "fallback_events_total 17")
	}
}

func TestMetricsHandlerWritesExtra(t *testing.T) {
	dropped := func() int64 { return 42 }
	fallbackWritten := func() int64 { return 17 }
	const telemetry = "dropped_events_total 42\nfallback_events_total 17\n"
	tests := []struct {
		name  string
		extra []func(io.Writer)
		want  string
	}{
		{name: "no extra writers", want: telemetry},
		{
			name: "extra writers in order",
			extra: []func(io.Writer){
				func(w io.Writer) { _, _ = io.WriteString(w, "budget_spent 12.5\n") },
				func(w io.Writer) { _, _ = io.WriteString(w, "budget_limit 50\n") },
			},
			want: telemetry + "budget_spent 12.5\nbudget_limit 50\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			MetricsHandler(dropped, fallbackWritten, tt.extra...).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
			if got := rec.Body.String(); got != tt.want {
				t.Errorf("metrics = %q, want %q", got, tt.want)
			}
		})
	}
}
