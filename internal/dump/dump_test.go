package dump_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/dump"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
	"local-proxy/internal/testdb"
)

var allTables = []string{"api_keys", "calls", "call_route_enrichments", "call_route_attempts", "proxy_health"}

func i64(v int64) *int64     { return &v }
func f64(v float64) *float64 { return &v }
func str(v string) *string   { return &v }
func at(s string) time.Time  { t, _ := time.Parse(time.RFC3339, s); return t }
func mustExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// seed fills a migrated database with calls in two months (one in the last
// hour of August UTC), two keys, one enrichment with two attempts and two
// health rows.
func seed(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	evs := []event.CallEvent{
		{ID: "00000000-0000-4000-8000-000000000001", TS: at("2026-08-10T12:00:00Z"), KeyID: "k1",
			Provider: "openrouter", Surface: "chat", Model: "m1", Outcome: event.OutcomeOK, HTTPStatus: 200,
			TTFTMs: i64(120), TotalMs: 900, CostReported: f64(0.5), CostCurrency: "credits",
			RequestedProviderOnly: []string{"a", "b"}, UpstreamKeyLabel: "evolution"},
		{ID: "00000000-0000-4000-8000-000000000002", TS: at("2026-08-31T23:30:00Z"), KeyID: "k1",
			Provider: "openrouter", Surface: "chat", Model: "m1", Outcome: event.OutcomeUpstreamError,
			HTTPStatus: 502, TotalMs: 30, CostCurrency: "credits", ResponseModel: str("m1-real")},
		{ID: "00000000-0000-4000-8000-000000000003", TS: at("2026-09-02T08:00:00Z"), KeyID: "k2",
			Provider: "polzaai", Surface: "messages", Stream: true, Model: "m2", Outcome: event.OutcomeOK,
			HTTPStatus: 200, TTFTMs: i64(80), TotalMs: 400, CostReported: f64(12.25), CostCurrency: "rub"},
	}
	if err := store.NewPostgres(pool).WriteBatch(ctx, evs); err != nil {
		t.Fatal(err)
	}
	mustExec(t, pool, `INSERT INTO api_keys (keyid, secret_sha256, project, providers, note)
		VALUES ('k1', '\x0102'::bytea, 'p1', '{openrouter}', 'tab	and
newline'), ('k2', '\x03'::bytea, 'p2', '{}', '')`)
	mustExec(t, pool, `INSERT INTO call_route_enrichments (call_id, call_ts, router, lookup_generation_id,
		lookup_id_source, lookup_source, lookup_version)
		VALUES ('00000000-0000-4000-8000-000000000001', '2026-08-10T12:00:00Z', 'openrouter', 'gen-1',
		'response_header', 'openrouter_generation', 1)`)
	mustExec(t, pool, `INSERT INTO call_route_attempts (call_id, call_ts, attempt_no, provider_name, http_status)
		VALUES ('00000000-0000-4000-8000-000000000001', '2026-08-10T12:00:00Z', 1, 'prov-a', 500),
		       ('00000000-0000-4000-8000-000000000001', '2026-08-10T12:00:00Z', 2, 'prov-b', 200)`)
	mustExec(t, pool, `INSERT INTO proxy_health (ts, dropped_events_total, fallback_events_total)
		VALUES ('2026-08-10T12:00:00Z', 0, 1), ('2026-08-10T12:01:00Z', 2, 3)`)
}

func counts(t *testing.T, pool *pgxpool.Pool) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	for _, tbl := range allTables {
		var n int64
		if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+tbl).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", tbl, err)
		}
		out[tbl] = n
	}
	return out
}

// contents is every row of every table as text, in a stable order, written
// under the same DateStyle whatever the database's own setting.
func contents(t *testing.T, pool *pgxpool.Pool) map[string][]string {
	t.Helper()
	ctx := context.Background()
	out := map[string][]string{}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL DateStyle = 'ISO, YMD'`); err != nil {
			return err
		}
		for _, tbl := range allTables {
			rows, err := tx.Query(ctx, "SELECT x::text FROM "+tbl+" x ORDER BY 1")
			if err != nil {
				return err
			}
			if out[tbl], err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func versions(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT version FROM schema_migrations ORDER BY version`)
	if err != nil {
		t.Fatal(err)
	}
	v, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func hasMigrations(t *testing.T, pool *pgxpool.Pool) bool {
	t.Helper()
	var exists bool
	if err := pool.QueryRow(context.Background(),
		`SELECT to_regclass('public.schema_migrations') IS NOT NULL`).Scan(&exists); err != nil {
		t.Fatal(err)
	}
	return exists
}

func entryNames(t *testing.T, archive []byte) []string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var names []string
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return names
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, h.Name)
	}
}

func TestDumpRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)

	var buf bytes.Buffer
	m, err := dump.Dump(ctx, src, &buf, "src-host")
	if err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if m.Format != 1 || m.Host != "src-host" || m.CreatedAt.IsZero() {
		t.Errorf("manifest header = %d/%q/%v", m.Format, m.Host, m.CreatedAt)
	}
	if want := []string{"2026_08", "2026_09"}; !slices.Equal(m.Partitions, want) {
		t.Errorf("partitions = %v, want %v", m.Partitions, want)
	}
	if !slices.Equal(m.Migrations, versions(t, src)) {
		t.Errorf("manifest migrations = %v, want %v", m.Migrations, versions(t, src))
	}
	var names []string
	wantRows := map[string]int64{"api_keys": 2, "calls": 3, "call_route_enrichments": 1, "call_route_attempts": 2, "proxy_health": 2}
	for _, tb := range m.Tables {
		names = append(names, tb.Name)
		if tb.File != tb.Name+".copy" || tb.Rows != wantRows[tb.Name] || len(tb.Columns) == 0 {
			t.Errorf("table %+v, want file %s.copy, %d rows", tb, tb.Name, wantRows[tb.Name])
		}
	}
	if !slices.Equal(names, allTables) {
		t.Errorf("tables = %v, want %v", names, allTables)
	}
	entries := entryNames(t, buf.Bytes())
	if len(entries) != len(allTables)+1 || entries[len(entries)-1] != "manifest.json" {
		t.Errorf("archive entries = %v, want one .copy per table then manifest.json", entries)
	}

	dst, _ := testdb.FreshPool(t)
	rm, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if !reflect.DeepEqual(rm, m) {
		t.Errorf("Restore manifest = %+v, want %+v", rm, m)
	}
	if got, want := counts(t, dst), counts(t, src); !reflect.DeepEqual(got, want) {
		t.Errorf("row counts = %v, want %v", got, want)
	}
	if got, want := contents(t, dst), contents(t, src); !reflect.DeepEqual(got, want) {
		t.Errorf("contents differ:\n got %v\nwant %v", got, want)
	}
	if got, want := versions(t, dst), versions(t, src); !slices.Equal(got, want) {
		t.Errorf("restored schema_migrations = %v, want %v", got, want)
	}
	f := store.Filter{From: at("2026-01-01T00:00:00Z"), To: at("2027-01-01T00:00:00Z")}
	srcSum, err := store.NewPostgres(src).Summary(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	dstSum, err := store.NewPostgres(dst).Summary(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if len(srcSum) == 0 || !reflect.DeepEqual(srcSum, dstSum) {
		t.Errorf("Summary differs:\n got %+v\nwant %+v", dstSum, srcSum)
	}
	srcRows, _ := store.NewPostgres(src).Query(ctx, f)
	dstRows, _ := store.NewPostgres(dst).Query(ctx, f)
	if len(srcRows) != 3 || !reflect.DeepEqual(srcRows, dstRows) {
		t.Errorf("Query rows differ:\n got %+v\nwant %+v", dstRows, srcRows)
	}
}

// TestDumpIsOneSnapshotUnderConcurrentWrites keeps inserting enrichment +
// attempt pairs (each pair in one transaction) while Dump runs. Were the
// tables read at different moments, attempts whose parent was written after
// call_route_enrichments was copied would fail the restore's foreign key.
func TestDumpIsOneSnapshotUnderConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	if err := store.Migrate(ctx, src); err != nil {
		t.Fatal(err)
	}
	// Enough parents that copying them takes a while.
	mustExec(t, src, `INSERT INTO call_route_enrichments (call_id, call_ts, router, lookup_generation_id,
		lookup_id_source, lookup_source, lookup_version)
		SELECT gen_random_uuid(), now(), 'openrouter', 'gen-' || g, 'response_header', 'openrouter_generation', 1
		FROM generate_series(1, 20000) g`)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var pairs atomic.Int64
	var writeErr atomic.Pointer[error]
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			err := pgx.BeginFunc(ctx, src, func(tx pgx.Tx) error {
				var id string
				var ts time.Time
				if err := tx.QueryRow(ctx, `INSERT INTO call_route_enrichments (call_id, call_ts, router,
					lookup_generation_id, lookup_id_source, lookup_source, lookup_version)
					VALUES (gen_random_uuid(), now(), 'openrouter', 'gen-w', 'response_header', 'openrouter_generation', 1)
					RETURNING call_id::text, call_ts`).Scan(&id, &ts); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `INSERT INTO call_route_attempts (call_id, call_ts, attempt_no, provider_name)
					VALUES ($1, $2, 1, 'a'), ($1, $2, 2, 'b')`, id, ts)
				return err
			})
			if err != nil {
				writeErr.Store(&err)
				return
			}
			pairs.Add(1)
		}
	}()
	for pairs.Load() < 5 && writeErr.Load() == nil {
		time.Sleep(time.Millisecond)
	}
	before := pairs.Load()
	var buf bytes.Buffer
	_, err := dump.Dump(ctx, src, &buf, "h")
	during := pairs.Load() - before
	close(stop)
	wg.Wait()
	if werr := writeErr.Load(); werr != nil {
		t.Fatalf("writer: %v", *werr)
	}
	if err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if during == 0 {
		t.Fatal("no pair was written while Dump ran; the test proves nothing")
	}
	t.Logf("%d pairs written while Dump ran", during)

	dst, _ := testdb.FreshPool(t)
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	rows, err := dst.Query(ctx, `SELECT call_id::text FROM call_route_enrichments`)
	if err != nil {
		t.Fatal(err)
	}
	parents, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	var want, got int64
	if err := src.QueryRow(ctx, `SELECT count(*) FROM call_route_attempts WHERE call_id::text = ANY($1)`,
		parents).Scan(&want); err != nil {
		t.Fatal(err)
	}
	if err := dst.QueryRow(ctx, `SELECT count(*) FROM call_route_attempts`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Errorf("restored attempts = %d, want %d (all attempts of the dumped parents)", got, want)
	}
}

func TestRestoreRefusesMigratedTarget(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)
	var buf bytes.Buffer
	if _, err := dump.Dump(ctx, src, &buf, "h"); err != nil {
		t.Fatal(err)
	}
	dst, _ := testdb.FreshPool(t)
	if err := store.Migrate(ctx, dst); err != nil {
		t.Fatal(err)
	}
	mustExec(t, dst, `INSERT INTO api_keys (keyid, secret_sha256, project) VALUES ('live', '\x00'::bytea, 'p')`)
	before := counts(t, dst)
	_, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes()))
	if !errors.Is(err, dump.ErrTargetNotEmpty) {
		t.Fatalf("Restore into a migrated target = %v, want ErrTargetNotEmpty", err)
	}
	if after := counts(t, dst); !reflect.DeepEqual(after, before) {
		t.Errorf("row counts changed: %v -> %v", before, after)
	}
}

// truncateEntry rewrites archive with entry's content cut to half its size.
func truncateEntry(t *testing.T, archive []byte, entry string) []byte {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	var out bytes.Buffer
	gw := gzip.NewWriter(&out)
	tw := tar.NewWriter(gw)
	cut := false
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == entry {
			body = body[:len(body)/2]
			h.Size = int64(len(body))
			cut = true
		}
		if err := tw.WriteHeader(h); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if !cut {
		t.Fatalf("no entry %s", entry)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestRestoreFailureLeavesTargetEmpty(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)
	var buf bytes.Buffer
	if _, err := dump.Dump(ctx, src, &buf, "h"); err != nil {
		t.Fatal(err)
	}
	bad := truncateEntry(t, buf.Bytes(), "calls.copy")

	dst, _ := testdb.FreshPool(t)
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(bad)); err == nil {
		t.Fatal("Restore of a truncated calls.copy succeeded")
	} else {
		t.Logf("truncated restore: %v", err)
	}
	if hasMigrations(t, dst) {
		t.Fatal("schema_migrations exists after a failed restore")
	}
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("retry with a good archive: %v", err)
	}
	if got, want := counts(t, dst), counts(t, src); !reflect.DeepEqual(got, want) {
		t.Errorf("row counts after retry = %v, want %v", got, want)
	}
}

func TestRestoreOlderDumpThenNewerMigrations(t *testing.T) {
	ctx := context.Background()
	const level = "009_route_enrichment_pending_index.sql"
	src, _ := testdb.FreshPool(t)
	err := pgx.BeginFunc(ctx, src, func(tx pgx.Tx) error {
		if err := store.MigrateTx(ctx, tx, level); err != nil {
			return err
		}
		if err := store.EnsurePartitionTx(ctx, tx, at("2026-08-01T00:00:00Z")); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO calls (id, ts, keyid, provider, surface, stream, outcome)
			VALUES (gen_random_uuid(), '2026-08-03T00:00:00Z', 'k', 'openrouter', 'chat', false, 'ok'),
			       (gen_random_uuid(), '2026-08-04T00:00:00Z', 'k', 'openrouter', 'chat', true, 'timeout')`)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	m, err := dump.Dump(ctx, src, &buf, "old")
	if err != nil {
		t.Fatal(err)
	}
	if last := m.Migrations[len(m.Migrations)-1]; last != level {
		t.Fatalf("dump's last migration = %s, want %s", last, level)
	}
	for _, tb := range m.Tables {
		if tb.Name == "calls" && slices.Contains(tb.Columns, "upstream_key_label") {
			t.Fatal("a 009-level dump has upstream_key_label")
		}
	}

	dst, _ := testdb.FreshPool(t)
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	all := allMigrations(t)
	if got := versions(t, dst); !slices.Equal(got, all) {
		t.Errorf("schema_migrations after restore = %v, want every migration %v", got, all)
	}
	var nulls int
	if err := dst.QueryRow(ctx, `SELECT count(*) FROM calls WHERE upstream_key_label IS NULL`).Scan(&nulls); err != nil {
		t.Fatal(err)
	}
	if nulls != 2 {
		t.Errorf("calls with NULL upstream_key_label = %d, want 2", nulls)
	}
}

// allMigrations is every migration this binary has, read from a fresh
// database store.Migrate just migrated.
func allMigrations(t *testing.T) []string {
	t.Helper()
	pool, _ := testdb.FreshPool(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return versions(t, pool)
}

func TestDumpIncludesUnknownTablesParentsFirst(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	if err := store.Migrate(ctx, src); err != nil {
		t.Fatal(err)
	}
	// A child whose name sorts before its parent, both unknown to Tables.
	mustExec(t, src, `CREATE TABLE zz_parent (id int PRIMARY KEY)`)
	mustExec(t, src, `CREATE TABLE aa_child (id int PRIMARY KEY, p int REFERENCES zz_parent (id))`)
	mustExec(t, src, `INSERT INTO zz_parent VALUES (1); INSERT INTO aa_child VALUES (1, 1)`)
	m, err := dump.Dump(ctx, src, io.Discard, "h")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, tb := range m.Tables {
		names = append(names, tb.Name)
	}
	if want := append(slices.Clone(allTables), "zz_parent", "aa_child"); !slices.Equal(names, want) {
		t.Errorf("tables = %v, want %v", names, want)
	}
}

// TestDumpRestoreRoundTripUnderNonISODateStyle dumps from a database whose
// DateStyle is "SQL, DMY": unpinned, COPY would write 10/08/2026 and the
// restore (MDY) would read it as 8 October.
func TestDumpRestoreRoundTripUnderNonISODateStyle(t *testing.T) {
	ctx := context.Background()
	dsn := testdb.Fresh(t)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	var name string
	if err := conn.QueryRow(ctx, `SELECT current_database()`).Scan(&name); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "ALTER DATABASE "+pgx.Identifier{name}.Sanitize()+" SET DateStyle = 'SQL, DMY'"); err != nil {
		t.Fatal(err)
	}
	conn.Close(ctx)
	src, err := pgxpool.New(ctx, dsn) // new sessions pick up the setting
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(src.Close)
	var style string
	if err := src.QueryRow(ctx, `SHOW DateStyle`).Scan(&style); err != nil || style != "SQL, DMY" {
		t.Fatalf("source DateStyle = %q (%v), want SQL, DMY", style, err)
	}
	seed(t, src)

	var buf bytes.Buffer
	if _, err := dump.Dump(ctx, src, &buf, "h"); err != nil {
		t.Fatalf("Dump: %v", err)
	}
	dst, _ := testdb.FreshPool(t)
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if got, want := contents(t, dst), contents(t, src); !reflect.DeepEqual(got, want) {
		t.Errorf("contents differ:\n got %v\nwant %v", got, want)
	}
}

// TestRestoreWaitsForMigrationLock holds Migrate's advisory lock on the
// target: Restore must wait for it rather than race a migration.
func TestRestoreWaitsForMigrationLock(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)
	var buf bytes.Buffer
	if _, err := dump.Dump(ctx, src, &buf, "h"); err != nil {
		t.Fatal(err)
	}
	dst, _ := testdb.FreshPool(t)
	holder, err := dst.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Runs before the pool closes, which would wait for this connection.
	t.Cleanup(func() { holder.Rollback(ctx) })
	if err := store.LockMigrationsTx(ctx, holder); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = dump.Restore(short, dst, bytes.NewReader(buf.Bytes()))
	cancel()
	if err == nil {
		t.Fatal("Restore ran while the migration lock was held")
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if hasMigrations(t, dst) {
		t.Fatal("schema_migrations exists after the blocked restore")
	}
	if _, err := dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("Restore after the lock was released: %v", err)
	}
}

// TestRestoreRefusesOutOfBandTable: a dumped table no migration up to the
// dump's level creates fails the restore before any COPY, naming it.
func TestRestoreRefusesOutOfBandTable(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)
	mustExec(t, src, `CREATE TABLE zz_extra (id int PRIMARY KEY)`)
	var buf bytes.Buffer
	m, err := dump.Dump(ctx, src, &buf, "h")
	if err != nil {
		t.Fatal(err)
	}
	dst, _ := testdb.FreshPool(t)
	_, err = dump.Restore(ctx, dst, bytes.NewReader(buf.Bytes()))
	want := "restore: table zz_extra is not created by migrations up to " + m.Migrations[len(m.Migrations)-1]
	if err == nil || err.Error() != want {
		t.Fatalf("Restore = %v, want %q", err, want)
	}
	if hasMigrations(t, dst) {
		t.Fatal("schema_migrations exists after the refused restore")
	}
}

// TestRestoreVerifiesGzipChecksum: the tar ends before the gzip stream does,
// so Restore must read gzip to its end, where it checks the CRC-32 and the
// length, and refuse a bad archive before it touches any database.
func TestRestoreVerifiesGzipChecksum(t *testing.T) {
	ctx := context.Background()
	src, _ := testdb.FreshPool(t)
	seed(t, src)
	var buf bytes.Buffer
	if _, err := dump.Dump(ctx, src, &buf, "h"); err != nil {
		t.Fatal(err)
	}
	good := buf.Bytes()
	badCRC := slices.Clone(good)
	badCRC[len(badCRC)-8] ^= 0xff // first byte of the gzip trailer's CRC-32
	trailing := append(slices.Clone(good), bytes.Repeat([]byte("garbage!"), 8)...)
	// A second gzip member is read as more of the same stream: its data
	// lands after the tar's end-of-archive blocks.
	var member bytes.Buffer
	gw := gzip.NewWriter(&member)
	if _, err := gw.Write([]byte("smuggled rows")); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	afterTar := append(slices.Clone(good), member.Bytes()...)

	// A pool that cannot connect: a restore that gets as far as the
	// database fails with a connection error instead of the archive's.
	unreachable, err := pgxpool.New(ctx, "postgres://nobody@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	defer unreachable.Close()
	dst, _ := testdb.FreshPool(t)

	errAfterTar := errors.New("data after the end of the tar archive")
	for _, tc := range []struct {
		name    string
		archive []byte
		want    error
	}{
		{"corrupt CRC", badCRC, gzip.ErrChecksum},
		{"trailing garbage", trailing, gzip.ErrHeader},
		{"data after the tar", afterTar, errAfterTar},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matches := func(err error) bool {
				if tc.want == errAfterTar {
					return err != nil && strings.Contains(err.Error(), errAfterTar.Error())
				}
				return errors.Is(err, tc.want)
			}
			if _, err := dump.Restore(ctx, unreachable, bytes.NewReader(tc.archive)); !matches(err) {
				t.Fatalf("Restore before connecting = %v, want %v", err, tc.want)
			}
			if _, err := dump.Restore(ctx, dst, bytes.NewReader(tc.archive)); !matches(err) {
				t.Fatalf("Restore = %v, want %v", err, tc.want)
			}
			if hasMigrations(t, dst) {
				t.Fatal("target migrated by a restore of a bad archive")
			}
		})
	}
}
