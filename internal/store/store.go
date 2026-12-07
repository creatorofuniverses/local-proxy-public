package store

import (
	"context"

	"local-proxy/internal/event"
)

// Writer is the interface the request path uses to record telemetry. It
// intentionally has no error return: proxying is primary, telemetry is
// secondary, and the caller must never be made to handle a telemetry
// failure.
type Writer interface{ Write(ev event.CallEvent) }

// BatchSink is the durable destination for events (normally *Postgres).
// WriteBatch may fail; the caller (Async) is responsible for falling back
// when it does.
type BatchSink interface {
	WriteBatch(ctx context.Context, evs []event.CallEvent) error
}

// Compile-time checks that the concrete types this package ships satisfy
// the interfaces the rest of the codebase depends on: *Async is the Writer
// the request path uses, and *Postgres (from Task 6) is a BatchSink Async
// can drive, without either type needing to say so itself.
var (
	_ Writer    = (*Async)(nil)
	_ BatchSink = (*Postgres)(nil)
)
