package store

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"local-proxy/internal/testdb"
)

// TestMigrateIsIdempotent runs Migrate twice against a live database and
// asserts both calls succeed and schema_migrations ends up with exactly one
// row per migration file — not a duplicate per rerun.
func TestMigrateIsIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)

	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		t.Fatalf("ReadDir migrations: %v", err)
	}
	wantVersions := len(entries)

	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate (1st run): %v", err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate (2nd run): %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&count); err != nil {
		t.Fatalf("count schema_migrations: %v", err)
	}
	if count != wantVersions {
		t.Errorf("schema_migrations has %d rows, want exactly %d (one per migration file, no duplicates)", count, wantVersions)
	}
}

func TestRequestedActualTelemetryMigrationIsAdditiveAndNullable(t *testing.T) {
	raw, err := migrationFS.ReadFile("migrations/005_requested_actual_telemetry.sql")
	if err != nil {
		t.Fatalf("read migration 005: %v", err)
	}
	lower := strings.ToLower(string(raw))
	if strings.Contains(lower, "update calls") || strings.Contains(lower, "create index") {
		t.Fatalf("migration 005 must not rewrite history or create an index:\n%s", raw)
	}

	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	want := []string{
		"request_metadata_version", "request_metadata_complete", "requested_model_base",
		"requested_reasoning_effort", "requested_max_tokens", "requested_provider_only",
		"requested_provider_allow_fallbacks", "requested_model_provider",
		"requested_model_allow_fallbacks", "response_model",
	}
	for _, column := range want {
		var nullable string
		if err := pool.QueryRow(ctx, `
			SELECT is_nullable FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = 'calls' AND column_name = $1`, column).Scan(&nullable); err != nil {
			t.Errorf("column %s missing: %v", column, err)
			continue
		}
		if nullable != "YES" {
			t.Errorf("column %s is_nullable=%s, want YES", column, nullable)
		}
	}
}

func TestRouteEnrichmentIntentMigrationIsAdditive(t *testing.T) {
	raw, err := migrationFS.ReadFile("migrations/006_route_enrichment_intent.sql")
	if err != nil {
		t.Fatalf("read migration 006: %v", err)
	}
	lower := strings.ToLower(string(raw))
	if strings.Contains(lower, "update calls") || strings.Contains(lower, "create index") || strings.Contains(lower, "trigger") {
		t.Fatalf("migration 006 must only add fail-independent call columns:\n%s", raw)
	}

	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	var headerNullable, pendingNullable, pendingDefault string
	if err := pool.QueryRow(ctx, `
		SELECT is_nullable FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'calls'
		  AND column_name = 'response_header_generation_id'`).Scan(&headerNullable); err != nil {
		t.Fatalf("response_header_generation_id missing: %v", err)
	}
	if headerNullable != "YES" {
		t.Errorf("response_header_generation_id nullable=%s, want YES", headerNullable)
	}
	if err := pool.QueryRow(ctx, `
		SELECT is_nullable, column_default FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'calls'
		  AND column_name = 'route_enrichment_pending'`).Scan(&pendingNullable, &pendingDefault); err != nil {
		t.Fatalf("route_enrichment_pending missing: %v", err)
	}
	if pendingNullable != "NO" || pendingDefault != "false" {
		t.Errorf("route_enrichment_pending nullable/default=%s/%q, want NO/false", pendingNullable, pendingDefault)
	}
}

func TestRouteEnrichmentSchemaConstraintsAndOwnership(t *testing.T) {
	raw, err := migrationFS.ReadFile("migrations/007_route_enrichment.sql")
	if err != nil {
		t.Fatalf("read migration 007: %v", err)
	}
	lower := strings.ToLower(string(raw))
	if strings.Contains(lower, "references calls") {
		t.Fatalf("enrichment must not reference partitioned calls:\n%s", raw)
	}
	if !strings.Contains(lower, "on delete cascade") {
		t.Fatalf("attempt rows must cascade with their enrichment parent:\n%s", raw)
	}

	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	id := newTestUUID(t)
	var epochStarted *string
	if err := pool.QueryRow(ctx, `
		INSERT INTO call_route_enrichments (
			call_id, call_ts, router, lookup_generation_id, lookup_id_source,
			lookup_source, lookup_version
		) VALUES ($1, now(), 'openrouter', 'gen-test', 'response_header',
			'openrouter_generation', 1)
		RETURNING epoch_started_at::text`, id).Scan(&epochStarted); err != nil {
		t.Fatalf("insert valid enrichment: %v", err)
	}
	if epochStarted != nil {
		t.Errorf("epoch_started_at = %v, want NULL before first claim", *epochStarted)
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO call_route_enrichments (
			call_id, call_ts, router, lookup_generation_id, lookup_id_source,
			lookup_source, lookup_version, resolved_cost
		) VALUES ($1, now(), 'openrouter', 'gen-cost', 'response_header',
			'openrouter_generation', 1, 1.25)`, newTestUUID(t)); err == nil {
		t.Fatal("cost without currency unexpectedly accepted")
	}

	var callTS string
	if err := pool.QueryRow(ctx, `SELECT call_ts::text FROM call_route_enrichments WHERE call_id=$1`, id).Scan(&callTS); err != nil {
		t.Fatalf("read parent timestamp: %v", err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO call_route_attempts
		(call_id, call_ts, attempt_no, provider_name) VALUES ($1, $2::timestamptz, 1, 'provider-a')`, id, callTS); err != nil {
		t.Fatalf("insert child attempt: %v", err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM call_route_enrichments WHERE call_id=$1`, id); err != nil {
		t.Fatalf("delete parent: %v", err)
	}
	var children int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_attempts WHERE call_id=$1`, id).Scan(&children); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if children != 0 {
		t.Errorf("attempt rows after parent delete = %d, want 0", children)
	}
}

func TestCostCurrencyMigrationRepairsLegacyUnknownCurrency(t *testing.T) {
	raw, err := migrationFS.ReadFile("migrations/008_route_enrichment_cost_pair.sql")
	if err != nil {
		t.Fatalf("read migration 008: %v", err)
	}

	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `ALTER TABLE call_route_enrichments
		DROP CONSTRAINT call_route_enrichments_cost_currency_pair`); err != nil {
		t.Fatalf("drop strict constraint: %v", err)
	}
	if _, err := tx.Exec(ctx, `ALTER TABLE call_route_enrichments
		DROP CONSTRAINT call_route_enrichments_check4,
		ADD CONSTRAINT call_route_enrichments_check4 CHECK (
			(resolved_cost IS NULL AND resolved_cost_currency IS NULL) OR
			(resolved_cost IS NOT NULL AND resolved_cost >= 0
			 AND resolved_cost_currency IN ('credits', 'rub'))
		)`); err != nil {
		t.Fatalf("restore legacy nullable-currency constraint: %v", err)
	}
	id := newTestUUID(t)
	if _, err := tx.Exec(ctx, `
		INSERT INTO call_route_enrichments (
			call_id, call_ts, router, lookup_generation_id, lookup_id_source,
			lookup_source, lookup_version, resolved_cost
		) VALUES ($1, now(), 'openrouter', 'legacy-cost', 'response_header',
			'openrouter_generation', 1, 1.25)`, id); err != nil {
		t.Fatalf("insert legacy mismatched pair: %v", err)
	}

	if _, err := tx.Exec(ctx, string(raw)); err != nil {
		t.Fatalf("apply migration 008 to legacy row: %v", err)
	}
	var cost *float64
	var currency *string
	if err := tx.QueryRow(ctx, `SELECT resolved_cost, resolved_cost_currency
		FROM call_route_enrichments WHERE call_id=$1`, id).Scan(&cost, &currency); err != nil {
		t.Fatalf("read repaired pair: %v", err)
	}
	if cost != nil || currency != nil {
		t.Fatalf("repaired cost/currency = %v/%v, want NULL/NULL", cost, currency)
	}
}

func TestUpstreamKeyLabelColumnIsNullableAndBounded(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	var nullable string
	if err := pool.QueryRow(ctx, `
		SELECT is_nullable FROM information_schema.columns
		WHERE table_schema = 'public' AND table_name = 'calls'
		  AND column_name = 'upstream_key_label'`).Scan(&nullable); err != nil {
		t.Fatalf("upstream_key_label missing: %v", err)
	}
	if nullable != "YES" {
		t.Errorf("upstream_key_label nullable=%s, want YES", nullable)
	}
	raw, err := migrationFS.ReadFile("migrations/010_upstream_key_label.sql")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `^[a-z0-9_-]{1,32}$`) {
		t.Error("migration 010 must bound upstream_key_label to the config label format")
	}
}

// TestMigration010IsSafeToRerun simulates a crash between a migration body
// and its schema_migrations insert: the body re-runs and must not fail.
func TestMigration010IsSafeToRerun(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM schema_migrations WHERE version = '010_upstream_key_label.sql'`); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate after losing the 010 row: %v", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_constraint
		WHERE conname = 'calls_upstream_key_label_format' AND conrelid = 'calls'::regclass`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("constraint count = %d, want 1", n)
	}
}

// migrationNames is every embedded migration file name, in order.
func migrationNames(t *testing.T) []string {
	t.Helper()
	entries, err := migrationFS.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// TestMigrateTxAppliesUpToInsideTransaction checks MigrateTx's upTo bound,
// that a rollback leaves the database without any of it, and that a
// second call with "" applies only the rest.
func TestMigrateTxAppliesUpToInsideTransaction(t *testing.T) {
	ctx := context.Background()
	pool, _ := testdb.FreshPool(t)
	all := migrationNames(t)
	upTo := "005_requested_actual_telemetry.sql"

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateTx(ctx, tx, upTo); err != nil {
		t.Fatalf("MigrateTx(%s): %v", upTo, err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var reg *string
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.schema_migrations')::text`).Scan(&reg); err != nil {
		t.Fatal(err)
	}
	if reg != nil {
		t.Fatalf("schema_migrations exists after rollback")
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateTx(ctx, tx, upTo); err != nil {
		t.Fatalf("MigrateTx(%s): %v", upTo, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := versions(t, ctx, pool), all[:5]; !slices.Equal(got, want) {
		t.Fatalf("after upTo %s: %v, want %v", upTo, got, want)
	}

	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateTx(ctx, tx, ""); err != nil {
		t.Fatalf("MigrateTx(\"\"): %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := versions(t, ctx, pool); !slices.Equal(got, all) {
		t.Fatalf("after all: %v, want %v", got, all)
	}
	// Migrate on top is a no-op.
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate after MigrateTx: %v", err)
	}
}

func TestMigrateTxEnsurePartitionTxCreatesMonth(t *testing.T) {
	ctx := context.Background()
	pool, _ := testdb.FreshPool(t)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := MigrateTx(ctx, tx, ""); err != nil {
		t.Fatal(err)
	}
	// The bounds are UTC whatever the session's TimeZone: the last second
	// of March UTC is already April in Moscow.
	if _, err := tx.Exec(ctx, `SET LOCAL TimeZone = 'Europe/Moscow'`); err != nil {
		t.Fatal(err)
	}
	month := time.Date(2026, 3, 17, 13, 0, 0, 0, time.UTC)
	for range 2 { // idempotent
		if err := EnsurePartitionTx(ctx, tx, month); err != nil {
			t.Fatalf("EnsurePartitionTx: %v", err)
		}
	}
	if _, err := tx.Exec(ctx, `INSERT INTO calls (id, ts, keyid, provider, surface, stream, outcome)
		VALUES (gen_random_uuid(), '2026-03-31T23:59:59Z', 'k', 'p', 'chat', false, 'ok')`); err != nil {
		t.Fatalf("insert into the new month: %v", err)
	}
	var part string
	if err := tx.QueryRow(ctx, `SELECT tableoid::regclass::text FROM calls`).Scan(&part); err != nil {
		t.Fatal(err)
	}
	if part != "calls_2026_03" {
		t.Errorf("row landed in %s, want calls_2026_03", part)
	}
}

func versions(t *testing.T, ctx context.Context, pool interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}) []string {
	t.Helper()
	rows, err := pool.Query(ctx, `SELECT version FROM schema_migrations ORDER BY version`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return got
}
