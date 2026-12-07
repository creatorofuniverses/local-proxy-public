package store

import (
	"context"
	"testing"
	"time"
)

// TestRecordHealthInsertsRow pins that RecordHealth (the function
// StartHealthRecorder's ticker calls once a minute in production) lands
// dropped_events_total in proxy_health as a real row a Grafana query can
// read — closing the gap the dashboard's former placeholder text panel
// described: the counter otherwise never leaves process memory.
func TestRecordHealthInsertsRow(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	before := time.Now().UTC().Add(-time.Second)
	const want int64 = 7
	const wantFallback int64 = 3
	if err := RecordHealth(ctx, pool, want, wantFallback); err != nil {
		t.Fatalf("RecordHealth: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(ctx, `DELETE FROM proxy_health WHERE ts >= $1 AND dropped_events_total = $2`, before, want)
	})

	var got, gotFallback int64
	var ts time.Time
	err := pool.QueryRow(ctx,
		`SELECT ts, dropped_events_total, fallback_events_total FROM proxy_health WHERE ts >= $1 AND dropped_events_total = $2 ORDER BY ts DESC LIMIT 1`,
		before, want).Scan(&ts, &got, &gotFallback)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if got != want {
		t.Errorf("dropped_events_total = %d, want %d", got, want)
	}
	if gotFallback != wantFallback {
		t.Errorf("fallback_events_total = %d, want %d", gotFallback, wantFallback)
	}
	if time.Since(ts) > time.Minute {
		t.Errorf("ts = %v, want recent", ts)
	}
}

// TestStartHealthRecorderWritesPeriodically is an integration test that
// runs the actual background loop (not just RecordHealth directly) with a
// short interval and confirms at least one row lands within that window.
func TestStartHealthRecorderWritesPeriodically(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	before := time.Now().UTC().Add(-time.Second)
	const want int64 = 99
	loopCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	StartHealthRecorder(loopCtx, pool, func() int64 { return want }, func() int64 { return 0 }, 50*time.Millisecond)
	t.Cleanup(func() {
		pool.Exec(ctx, `DELETE FROM proxy_health WHERE ts >= $1 AND dropped_events_total = $2`, before, want)
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		if err := pool.QueryRow(ctx,
			`SELECT count(*) FROM proxy_health WHERE ts >= $1 AND dropped_events_total = $2`,
			before, want).Scan(&count); err != nil {
			t.Fatalf("count: %v", err)
		}
		if count > 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("StartHealthRecorder did not write any row within 2s")
}
