package store

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"local-proxy/internal/event"
)

// flushInterval is how often the background worker flushes a partial batch
// to the sink even if it hasn't filled up.
const flushInterval = time.Second

// maxBatch is the batch size at which the worker flushes early rather than
// waiting for the next tick.
const maxBatch = 128

// closeTimeout bounds how long Close waits for the worker to drain and
// flush on shutdown.
const closeTimeout = 5 * time.Second

// sinkWriteTimeout bounds a single WriteBatch call to the sink. It happens
// to match closeTimeout today but is a distinct concern (per-flush budget
// vs. overall shutdown budget), so it gets its own name.
const sinkWriteTimeout = 5 * time.Second

// Async implements Writer with an at-most-once delivery contract: Write
// never blocks the caller. Events are queued on a channel for a background
// worker to batch-write to sink; if the channel is full they are appended
// synchronously to a JSONL fallback file; if that also fails, the event is
// counted as dropped rather than silently discarded. Proxying is primary,
// telemetry is secondary — this type exists to keep it that way.
type Async struct {
	ch              chan event.CallEvent
	sink            BatchSink
	fallback        *fallbackFile
	dropped         atomic.Int64
	fallbackWritten atomic.Int64
	wg              sync.WaitGroup
	stop            chan struct{}
	stopOnce        sync.Once
}

// NewAsync starts the background worker and returns an Async ready to
// accept writes. capacity is the channel buffer size; the caller (config
// layer) is responsible for choosing it — this constructor has no opinion
// on defaults.
func NewAsync(sink BatchSink, fallbackPath string, capacity int) *Async {
	a := &Async{
		ch:       make(chan event.CallEvent, capacity),
		sink:     sink,
		fallback: &fallbackFile{path: fallbackPath},
		stop:     make(chan struct{}),
	}
	a.wg.Add(1)
	go a.loop()
	return a
}

// Write never blocks. The happy path is a non-blocking channel send; on
// overflow it falls through to a synchronous fallback-file append; if that
// also fails, the event is counted as dropped. Nothing here waits on the
// database or on any unbounded I/O.
func (a *Async) Write(ev event.CallEvent) {
	select {
	case a.ch <- ev:
	default:
		if err := a.fallback.append([]event.CallEvent{ev}); err != nil {
			a.dropped.Add(1)
		} else {
			a.fallbackWritten.Add(1)
		}
	}
}

// Dropped reports how many events have been lost — never silently, always
// counted.
func (a *Async) Dropped() int64 { return a.dropped.Load() }

// FallbackWritten reports how many events have been appended to the JSONL
// fallback file rather than written to the sink. Nothing in this codebase
// ever reads that file back in — see README's "Известные ограничения" —
// so every event counted here is a row that is currently absent from
// calls and from every metric computed on it, until someone loads the
// file by hand. Dropped() alone cannot expose this: a fallback append
// that succeeds is not a drop, but it is still telemetry loss from the
// database's point of view.
func (a *Async) FallbackWritten() int64 { return a.fallbackWritten.Load() }

func (a *Async) loop() {
	defer a.wg.Done()
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	batch := make([]event.CallEvent, 0, maxBatch)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), sinkWriteTimeout)
		err := a.sink.WriteBatch(ctx, batch)
		cancel()
		if err != nil {
			if ferr := a.fallback.append(batch); ferr != nil {
				a.dropped.Add(int64(len(batch)))
			} else {
				a.fallbackWritten.Add(int64(len(batch)))
			}
		}
		batch = batch[:0]
	}

	for {
		select {
		case ev := <-a.ch:
			batch = append(batch, ev)
			if len(batch) >= maxBatch {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-a.stop:
			// Drain whatever is already queued before the final flush —
			// graceful shutdown must not strand accepted events.
			for {
				select {
				case ev := <-a.ch:
					batch = append(batch, ev)
					continue
				default:
				}
				break
			}
			flush()
			return
		}
	}
}

// Close signals the worker to drain and flush, then waits up to 5 seconds
// for it to finish. If the worker is still stuck (e.g. the sink itself
// ignores context cancellation) Close returns anyway once the bound is
// reached — shutdown must be bounded, not held hostage by a stuck sink.
func (a *Async) Close(ctx context.Context) error {
	a.stopOnce.Do(func() { close(a.stop) })
	done := make(chan struct{})
	go func() { a.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-time.After(closeTimeout):
		return context.DeadlineExceeded
	case <-ctx.Done():
		return ctx.Err()
	}
}
