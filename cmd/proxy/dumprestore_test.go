package main

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/event"
	"local-proxy/internal/store"
	"local-proxy/internal/testdb"
)

var dumpedTables = []string{"api_keys", "calls", "call_route_enrichments", "call_route_attempts", "proxy_health"}

func tableCounts(t *testing.T, pool *pgxpool.Pool) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, tbl := range dumpedTables {
		var n int64
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+tbl).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", tbl, err)
		}
		out[tbl] = n
	}
	return out
}

// seedDumpSource migrates pool and writes two calls in two months, a key and
// a health row.
func seedDumpSource(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	evs := []event.CallEvent{
		{ID: "00000000-0000-4000-8000-0000000000a1", TS: time.Date(2026, 9, 1, 10, 0, 0, 0, time.UTC),
			KeyID: "k", Provider: "openrouter", Surface: "chat", Outcome: event.OutcomeOK, CostCurrency: "credits"},
		{ID: "00000000-0000-4000-8000-0000000000a2", TS: time.Date(2026, 10, 1, 10, 0, 0, 0, time.UTC),
			KeyID: "k", Provider: "openrouter", Surface: "chat", Outcome: event.OutcomeTimeout, CostCurrency: "credits"},
	}
	if err := store.NewPostgres(pool).WriteBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO api_keys (keyid, secret_sha256, project) VALUES ('k', '\x01'::bytea, 'p')`); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordHealth(ctx, pool, 1, 2); err != nil {
		t.Fatal(err)
	}
}

func TestDumpRestoreCommandsRoundTrip(t *testing.T) {
	ctx := context.Background()
	src, srcDSN := testdb.FreshPool(t)
	seedDumpSource(t, src)
	out := filepath.Join(t.TempDir(), "host.tar.gz")

	t.Setenv("DATABASE_URL", "")
	if err := run(ctx, []string{"dump", "--database-url", srcDSN, "--out", out, "--host", "h1"}); err != nil {
		t.Fatalf("proxy dump: %v", err)
	}
	if _, err := os.Stat(out + ".partial"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("temporary %s.partial left behind (stat err %v)", out, err)
	}

	dst, dstDSN := testdb.FreshPool(t)
	t.Setenv("DATABASE_URL", dstDSN) // restore takes $DATABASE_URL without --database-url
	if err := run(ctx, []string{"restore", "--in", out}); err != nil {
		t.Fatalf("proxy restore: %v", err)
	}
	want := tableCounts(t, src)
	if got := tableCounts(t, dst); !maps.Equal(got, want) {
		t.Errorf("restored counts = %v, want %v", got, want)
	}
	if err := run(ctx, []string{"restore", "--in", out}); err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("second restore into the same database = %v, want a not-empty refusal", err)
	}
}

func TestDumpCommandFailureLeavesNoFile(t *testing.T) {
	_, dsn := testdb.FreshPool(t) // never migrated: no schema_migrations
	out := filepath.Join(t.TempDir(), "host.tar.gz")
	err := run(context.Background(), []string{"dump", "--database-url", dsn, "--out", out})
	if err == nil {
		t.Fatal("dump of an unmigrated database succeeded")
	}
	for _, p := range []string{out, out + ".partial"} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s exists after a failed dump (stat err %v)", p, err)
		}
	}
}

func TestDumpRestoreCommandsArgErrors(t *testing.T) {
	ctx := context.Background()
	t.Setenv("DATABASE_URL", "")
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"dump"}, "--out is required"},
		{[]string{"dump", "--out", "x.tar.gz"}, "no database URL"},
		{[]string{"dump", "--out", "x.tar.gz", "extra"}, "unexpected arguments"},
		{[]string{"restore"}, "--in is required"},
		{[]string{"restore", "--in", "x.tar.gz"}, "no database URL"},
	}
	for _, c := range cases {
		err := run(ctx, c.args)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("proxy %v = %v, want an error containing %q", c.args, err, c.want)
		}
	}
	for _, cmd := range []string{"dump", "restore"} {
		if err := run(ctx, []string{cmd, "-h"}); err != nil {
			t.Errorf("proxy %s -h = %v, want nil", cmd, err)
		}
	}
}
