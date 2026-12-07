package store

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/event"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping Postgres integration test")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func TestWriteBatchCreatesPartitionAndPersists(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	ts := time.Now().UTC()
	ev := event.CallEvent{
		ID: "6f1a1d5e-0000-4000-8000-000000000001", TS: ts,
		KeyID: "k1", Provider: "openrouter", Surface: "chat", Stream: true,
		Model: "anthropic/claude-sonnet-4.5", HTTPStatus: 200,
		Outcome: event.OutcomeOK, TotalMs: 1234, CostCurrency: "credits",
	}
	if err := pg.WriteBatch(ctx, []event.CallEvent{ev}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	var provider string
	var total int64
	err := pool.QueryRow(ctx,
		`SELECT provider, total_ms FROM calls WHERE id = $1`, ev.ID).Scan(&provider, &total)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if provider != "openrouter" || total != 1234 {
		t.Errorf("got %q/%d", provider, total)
	}
}
