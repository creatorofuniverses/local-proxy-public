package keys

import (
	"context"
	"testing"
	"time"
)

// TestLastUsedRecorderBatchesAndDoesNotBlock is pinned by the task-17
// brief: Touch sits on the hot path of every proxied request and must
// never block, and repeated touches of the same key must collapse into one
// pending entry rather than growing unboundedly.
func TestLastUsedRecorderBatchesAndDoesNotBlock(t *testing.T) {
	rec := NewLastUsedRecorder(nil, time.Hour) // nil pool: flush не наступит
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10000; i++ {
			rec.Touch("k1")
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Touch blocked; it sits on the hot path and never may")
	}
	if got := rec.PendingCount(); got != 1 {
		t.Errorf("PendingCount() = %d, want 1 — repeats of one key must collapse", got)
	}
	_ = rec.Close(context.Background())
}

// TestLastUsedRecorderCollapsesDistinctKeys pins that distinct keys stay
// distinct pending entries (only repeats of the SAME key collapse).
func TestLastUsedRecorderCollapsesDistinctKeys(t *testing.T) {
	rec := NewLastUsedRecorder(nil, time.Hour)
	rec.Touch("k1")
	rec.Touch("k2")
	rec.Touch("k1")
	if got := rec.PendingCount(); got != 2 {
		t.Errorf("PendingCount() = %d, want 2", got)
	}
	_ = rec.Close(context.Background())
}

// TestLastUsedRecorderFlushesToDatabase is an integration test against the
// live database: it pins that the periodic flush actually lands
// last_used_at in api_keys via one batched statement, and that a flushed
// key is cleared from the pending set.
func TestLastUsedRecorderFlushesToDatabase(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	repo := NewRepo(pool)

	k := Key{KeyID: uniqueKeyID(t), SecretSHA256: HashSecret("s3cr3t"), Project: "flush-test"}
	if err := repo.Insert(ctx, k); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(ctx, `DELETE FROM api_keys WHERE keyid = $1`, k.KeyID) })

	rec := NewLastUsedRecorder(pool, time.Hour) // long interval: we flush manually below
	rec.Touch(k.KeyID)
	if got := rec.PendingCount(); got != 1 {
		t.Fatalf("PendingCount() = %d, want 1 before flush", got)
	}

	rec.flush(ctx)

	if got := rec.PendingCount(); got != 0 {
		t.Errorf("PendingCount() after flush = %d, want 0", got)
	}

	got, err := repo.Get(ctx, k.KeyID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.LastUsedAt == nil {
		t.Fatal("last_used_at is still nil after flush")
	}
	if time.Since(*got.LastUsedAt) > time.Minute {
		t.Errorf("last_used_at = %v, want recent", got.LastUsedAt)
	}

	if err := rec.Close(ctx); err != nil {
		t.Errorf("Close: %v", err)
	}
}
