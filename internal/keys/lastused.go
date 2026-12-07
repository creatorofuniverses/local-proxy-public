package keys

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// flushTimeout bounds a single flush's database round trip, so a stuck
// connection cannot hold the flush goroutine (and, via Close's wg.Wait,
// shutdown) hostage indefinitely.
const flushTimeout = 5 * time.Second

// LastUsedRecorder accumulates last_used_at touches for api_keys in memory
// and flushes them as a single batched UPDATE every flushEvery. Touch is
// called on the hot path of every proxied request (see cmd/proxy/serve.go's
// touchingWriter), so it only ever takes an in-process mutex — never the
// database — and repeated touches of the same key collapse into one
// pending entry rather than growing without bound.
type LastUsedRecorder struct {
	pool       *pgxpool.Pool
	flushEvery time.Duration

	mu      sync.Mutex
	pending map[string]time.Time

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewLastUsedRecorder starts the periodic flush goroutine and returns a
// recorder ready to accept touches. pool may be nil (e.g. in a test that
// only exercises the in-memory batching): flush then becomes a no-op
// instead of panicking.
func NewLastUsedRecorder(pool *pgxpool.Pool, flushEvery time.Duration) *LastUsedRecorder {
	l := &LastUsedRecorder{
		pool:       pool,
		flushEvery: flushEvery,
		pending:    make(map[string]time.Time),
		stop:       make(chan struct{}),
	}
	l.wg.Add(1)
	go l.loop()
	return l
}

// Touch records that keyid was just used. Never blocks: it only takes an
// in-process mutex, so it is safe to call on every request.
func (l *LastUsedRecorder) Touch(keyid string) {
	l.mu.Lock()
	l.pending[keyid] = time.Now().UTC()
	l.mu.Unlock()
}

// PendingCount reports how many distinct keys are waiting for their next
// flush.
func (l *LastUsedRecorder) PendingCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.pending)
}

func (l *LastUsedRecorder) loop() {
	defer l.wg.Done()
	ticker := time.NewTicker(l.flushEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			l.flush(context.Background())
		case <-l.stop:
			// Flush whatever accumulated since the last tick before
			// exiting, so a shutdown does not silently drop the most
			// recent touches.
			l.flush(context.Background())
			return
		}
	}
}

// flush swaps out the pending map and writes it in one UPDATE ... FROM
// statement. last_used_at is a best-effort diagnostic, not part of the
// correctness contract the rest of the system depends on (unlike calls
// events, there is no fallback file for it), so a failed write is logged
// and the batch is dropped rather than retried indefinitely — retrying
// would let pending grow without bound during a prolonged outage.
func (l *LastUsedRecorder) flush(ctx context.Context) {
	l.mu.Lock()
	if len(l.pending) == 0 {
		l.mu.Unlock()
		return
	}
	batch := l.pending
	l.pending = make(map[string]time.Time)
	l.mu.Unlock()

	if l.pool == nil {
		return
	}

	keyids := make([]string, 0, len(batch))
	timestamps := make([]time.Time, 0, len(batch))
	for keyid, ts := range batch {
		keyids = append(keyids, keyid)
		timestamps = append(timestamps, ts)
	}

	fctx, cancel := context.WithTimeout(ctx, flushTimeout)
	defer cancel()
	_, err := l.pool.Exec(fctx, `
		UPDATE api_keys AS k
		SET last_used_at = v.last_used_at
		FROM (
			SELECT unnest($1::text[]) AS keyid, unnest($2::timestamptz[]) AS last_used_at
		) AS v
		WHERE k.keyid = v.keyid`, keyids, timestamps)
	if err != nil {
		slog.Warn("keys: last_used_at flush failed", "batch_size", len(batch), "error", err)
	}
}

// Close stops the flush loop after one final flush and waits for it to
// finish, bounded by ctx.
func (l *LastUsedRecorder) Close(ctx context.Context) error {
	l.stopOnce.Do(func() { close(l.stop) })
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
