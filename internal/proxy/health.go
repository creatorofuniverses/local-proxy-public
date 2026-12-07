package proxy

import (
	"fmt"
	"io"
	"net/http"
)

// HealthHandler returns the process's two liveness/readiness endpoints.
//
// /healthz reports only that the process is alive and always answers 200 —
// even while the database is unreachable. The proxy is required to keep
// proxying (serving whatever it can, recording events to the JSONL
// fallback) through a database outage, so a liveness probe that failed
// during that outage would have an orchestrator kill an otherwise-working
// service.
//
// /readyz reports database reachability via ready, as an indicator only:
// nothing in this service treats it as a reason to stop serving.
func HealthHandler(ready func() bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("database unreachable"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ready"))
	})
	return mux
}

// MetricsHandler exposes dropped and fallbackWritten — store.Async's two
// telemetry-loss counters (Async.Dropped and Async.FallbackWritten) — as
// plain text for ad-hoc checks. It is the only place these in-process
// counters are visible outside logs: without dropped_events_total,
// "failures per 1000" (the reliability dashboard's headline number) looks
// more trustworthy than it is, because it says nothing about telemetry
// that never made it into calls at all. fallback_events_total exposes the
// other half of that same blind spot: an event appended to the JSONL
// fallback file during a database outage does NOT count as dropped (the
// append succeeded), but nothing in this codebase ever reads that file
// back in, so it is just as absent from calls as a dropped event — only
// silently, since dropped_events_total alone stays flat while it happens.
// See also store.StartHealthRecorder, which persists both values into
// proxy_health for the Grafana dashboard.
// Extra writers append metrics in argument order.
func MetricsHandler(dropped, fallbackWritten func() int64, extra ...func(io.Writer)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "dropped_events_total %d\n", dropped())
		fmt.Fprintf(w, "fallback_events_total %d\n", fallbackWritten())
		for _, write := range extra {
			write(w)
		}
	})
}
