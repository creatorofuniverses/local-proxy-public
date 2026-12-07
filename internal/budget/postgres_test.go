package budget

import (
	"context"
	"crypto/rand"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

func snapshotTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping budget snapshot integration test")
	}
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("pgxpool.ParseConfig: %v", err)
	}
	// The pending callback test writes while the snapshot holds a connection.
	cfg.MaxConns = max(cfg.MaxConns, 2)
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatalf("pgxpool.NewWithConfig: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(t.Context(), pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return pool
}

func snapshotTestKey(t *testing.T, pool *pgxpool.Pool, project string) string {
	t.Helper()
	key := rand.Text()
	_, err := pool.Exec(t.Context(), `
		INSERT INTO api_keys (keyid, secret_sha256, project) VALUES ($1, $2, $3)
	`, key, make([]byte, 32), project)
	if err != nil {
		t.Fatalf("insert api key: %v", err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM api_keys WHERE keyid = $1`, key); err != nil {
			t.Errorf("delete api key: %v", err)
		}
	})
	return key
}

func snapshotTestID() string {
	id := pgtype.UUID{Valid: true}
	rand.Read(id.Bytes[:])
	return id.String()
}

func snapshotTestCall(key, provider string, ts time.Time, cost float64, currency string) event.CallEvent {
	return event.CallEvent{
		ID: snapshotTestID(), TS: ts, KeyID: key, Provider: provider,
		CostReported: &cost, CostCurrency: currency,
	}
}

func snapshotTestWrite(t *testing.T, pool *pgxpool.Pool, calls ...event.CallEvent) {
	t.Helper()
	if err := store.NewPostgres(pool).WriteBatch(t.Context(), calls); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	for _, call := range calls {
		snapshotTestCleanCall(t, pool, call)
	}
}

func snapshotTestCleanCall(t *testing.T, pool *pgxpool.Pool, call event.CallEvent) {
	t.Helper()
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM calls WHERE id = $1 AND ts = $2`, call.ID, call.TS); err != nil {
			t.Errorf("delete call: %v", err)
		}
	})
}

func snapshotTestEnrich(t *testing.T, pool *pgxpool.Pool, call event.CallEvent, cost float64, currency string) {
	t.Helper()
	_, err := pool.Exec(t.Context(), `
		INSERT INTO call_route_enrichments (
			call_id, call_ts, router, lookup_generation_id, lookup_id_source, lookup_source,
			lookup_version, resolved_cost, resolved_cost_currency
		) VALUES ($1, $2, 'openrouter', 'test-generation', 'response_body',
			'openrouter_generation', 1, $3, $4)
	`, call.ID, call.TS, cost, currency)
	if err != nil {
		t.Fatalf("insert enrichment: %v", err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DELETE FROM call_route_enrichments WHERE call_id = $1 AND call_ts = $2`, call.ID, call.TS); err != nil {
			t.Errorf("delete enrichment: %v", err)
		}
	})
}

func snapshotTestQuery() SnapshotQuery {
	return SnapshotQuery{Project: "budget-test-" + rand.Text(), Provider: "openrouter", Currency: "credits"}
}

func noSnapshotPending() []PendingRef { return nil }

func TestSnapshotSumsLiteralAndEnrichedCost(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	ts := time.Now().UTC()
	enriched := snapshotTestCall(key, q.Provider, ts, 5, "credits")
	snapshotTestWrite(t, pool, enriched,
		snapshotTestCall(key, q.Provider, ts, 10, "credits"),
		snapshotTestCall(key, q.Provider, ts, 3, "rub"),
	)
	snapshotTestEnrich(t, pool, enriched, 7, "credits")

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, noSnapshotPending)
	if err != nil || got.Sum != 17 {
		t.Fatalf("Snapshot sum = %v, err = %v; want 17 and nil", got.Sum, err)
	}
}

func TestSnapshotMatchesCurrencyIgnoringCase(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	q.Currency = "RUB"
	key := snapshotTestKey(t, pool, q.Project)
	ts := time.Now().UTC()
	enriched := snapshotTestCall(key, q.Provider, ts, 5, "RUB")
	snapshotTestWrite(t, pool, enriched,
		snapshotTestCall(key, q.Provider, ts, 10, "rub"),
		snapshotTestCall(key, q.Provider, ts, 3, "credits"),
	)
	snapshotTestEnrich(t, pool, enriched, 7, "rub")

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, noSnapshotPending)
	if err != nil || got.Sum != 17 {
		t.Fatalf("Snapshot sum = %v, err = %v; want 17 and nil", got.Sum, err)
	}
}

func TestSnapshotIgnoresEnrichedCostInOtherCurrency(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	call := snapshotTestCall(key, q.Provider, time.Now().UTC(), 4, "credits")
	snapshotTestWrite(t, pool, call)
	snapshotTestEnrich(t, pool, call, 9, "rub")

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, noSnapshotPending)
	if err != nil || got.Sum != 4 {
		t.Fatalf("Snapshot sum = %v, err = %v; want 4 and nil", got.Sum, err)
	}
}

func TestSnapshotFiltersProjectProviderAndWindow(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	otherKey := snapshotTestKey(t, pool, q.Project+"-other")
	start := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	q.Window = Window{Start: &start, End: &end}
	snapshotTestWrite(t, pool,
		snapshotTestCall(key, q.Provider, start, 8, "credits"),
		snapshotTestCall(otherKey, q.Provider, start, 11, "credits"),
		snapshotTestCall(key, "routerai", start, 12, "credits"),
		snapshotTestCall(key, q.Provider, start.Add(-time.Microsecond), 13, "credits"),
		snapshotTestCall(key, q.Provider, end, 14, "credits"),
		snapshotTestCall(key, q.Provider, end.Add(time.Microsecond), 15, "credits"),
	)

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, noSnapshotPending)
	if err != nil || got.Sum != 8 {
		t.Fatalf("Snapshot sum = %v, err = %v; want 8 and nil", got.Sum, err)
	}

	q.Window.End = nil
	got, err = NewPGSnapshotter(pool).Snapshot(t.Context(), q, noSnapshotPending)
	if err != nil || got.Sum != 37 {
		t.Fatalf("Snapshot with only start bound: sum = %v, err = %v; want 37 and nil", got.Sum, err)
	}
}

func TestSnapshotFindsPendingIDs(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	ts := time.Date(2026, 12, 4, 12, 0, 0, 123456789, time.UTC)
	stored := snapshotTestCall(key, q.Provider, ts, 4, "credits")
	other := snapshotTestCall(key, q.Provider, ts, 6, "credits")
	snapshotTestWrite(t, pool, stored, other)

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, func() []PendingRef {
		return []PendingRef{
			{CallID: stored.ID, TS: stored.TS},
			{CallID: snapshotTestID(), TS: ts},
			{CallID: other.ID, TS: other.TS.Add(time.Microsecond)},
		}
	})
	if err != nil || !slices.Equal(got.Found, []string{stored.ID}) {
		t.Fatalf("Snapshot found = %v, err = %v; want [%s] and nil", got.Found, err, stored.ID)
	}
}

func TestSnapshotCallsPendingAfterSum(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	ts := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	// Set up the partition through the normal writer before starting the snapshot.
	snapshotTestWrite(t, pool, snapshotTestCall(key, q.Provider, ts, 2, "credits"))
	late := snapshotTestCall(key, q.Provider, ts, 5, "credits")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	got, err := NewPGSnapshotter(pool).Snapshot(ctx, q, func() []PendingRef {
		// Skip the writer's partition DDL, which can wait for the snapshot's read lock.
		_, err := pool.Exec(ctx, `
			INSERT INTO calls (id, ts, keyid, provider, surface, stream, outcome, cost_reported, cost_currency)
			VALUES ($1, $2, $3, $4, 'test', false, 'ok', $5, $6)
		`, late.ID, late.TS, late.KeyID, late.Provider, late.CostReported, late.CostCurrency)
		if err != nil {
			t.Fatalf("insert call during snapshot: %v", err)
		}
		snapshotTestCleanCall(t, pool, late)
		return []PendingRef{{CallID: late.ID, TS: late.TS}}
	})
	if err != nil || got.Sum != 2 || len(got.Found) != 0 {
		t.Fatalf("Snapshot = %+v, err = %v; want sum 2, no IDs and nil", got, err)
	}
}

func TestSnapshotCountsRowWrittenBeforeViewInBoth(t *testing.T) {
	pool := snapshotTestPool(t)
	q := snapshotTestQuery()
	key := snapshotTestKey(t, pool, q.Project)
	call := snapshotTestCall(key, q.Provider, time.Now().UTC(), 4, "credits")
	snapshotTestWrite(t, pool, call)

	got, err := NewPGSnapshotter(pool).Snapshot(t.Context(), q, func() []PendingRef {
		return []PendingRef{{CallID: call.ID, TS: call.TS}}
	})
	if err != nil || got.Sum != 4 || !slices.Equal(got.Found, []string{call.ID}) {
		t.Fatalf("Snapshot = %+v, err = %v; want sum 4, [%s] and nil", got, err, call.ID)
	}
}
