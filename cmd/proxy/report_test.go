package main

import (
	"context"
	"html"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/report"
	"local-proxy/internal/store"
	"local-proxy/internal/testdb"
)

func TestReportCLIWritesFile(t *testing.T) {
	pool, dsn := testdb.FreshPool(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "r.html")
	if err := runReportCmd(context.Background(), []string{"--database-url", dsn, "--since", "7d", "--out", out}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(b), "<!doctype html>") {
		t.Errorf("report starts with %.40q", b)
	}
	if _, err := os.Stat(out + ".partial"); !os.IsNotExist(err) {
		t.Errorf("temporary %s.partial left behind (stat err %v)", out, err)
	}
}

// TestReportCLIRemovesPartialOnFailure: when the finished report cannot be
// put in place (here --out names a directory), the .partial file goes too.
func TestReportCLIRemovesPartialOnFailure(t *testing.T) {
	pool, dsn := testdb.FreshPool(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "r.html")
	if err := os.MkdirAll(filepath.Join(out, "keep"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := runReportCmd(context.Background(), []string{"--database-url", dsn, "--out", out}); err == nil {
		t.Fatal("report into a directory succeeded")
	}
	if _, err := os.Stat(out + ".partial"); !os.IsNotExist(err) {
		t.Errorf("temporary %s.partial left behind (stat err %v)", out, err)
	}
	if _, err := os.Stat(filepath.Join(out, "keep")); err != nil {
		t.Errorf("--out directory disturbed: %v", err)
	}
}

func TestReportCLIRequiresDatabaseURL(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	if err := runReportCmd(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "no database URL") {
		t.Errorf("err = %v", err)
	}
	if err := runReportCmd(context.Background(), []string{"--database-url", "x", "--since", "bogus"}); err == nil {
		t.Error("want error for bad --since")
	}
}

func TestReportCLIRefusesBehindSchemaWithoutDDL(t *testing.T) {
	dsn := testdb.Fresh(t)
	out := filepath.Join(t.TempDir(), "r.html")
	err := runReportCmd(context.Background(), []string{"--database-url", dsn, "--out", out})
	if err == nil || !strings.Contains(err.Error(), "database schema is behind this binary (missing ") ||
		!strings.Contains(err.Error(), "start proxy serve once") {
		t.Fatalf("err = %v", err)
	}
	if _, statErr := os.Stat(out); statErr == nil {
		t.Error("output file created despite the refusal")
	}
	pool, perr := pgxpool.New(context.Background(), dsn)
	if perr != nil {
		t.Fatal(perr)
	}
	defer pool.Close()
	var exists bool
	if err := pool.QueryRow(context.Background(), `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Errorf("schema_migrations created by report (exists=%v, err=%v)", exists, err)
	}
}

func TestParseReportArgsExpected(t *testing.T) {
	o, err := parseReportArgs([]string{
		"--expected", "deepseek,GigaChat-2-Max,404", "--expected", "routerai,,404",
		"--expected", "routerai, ,404", "--expected", " routerai ,model, 404 ",
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []report.Expected{
		{Router: "deepseek", Model: "GigaChat-2-Max", Status: 404}, {Router: "routerai", Model: "", Status: 404},
		{Router: "routerai", Model: " ", Status: 404}, {Router: " routerai ", Model: "model", Status: 404},
	}
	if len(o.expected) != len(want) {
		t.Fatalf("expected = %+v, want %+v", o.expected, want)
	}
	for i, rule := range want {
		if o.expected[i] != rule {
			t.Errorf("expected[%d] = %+v, want %+v", i, o.expected[i], rule)
		}
	}
	for _, bad := range []string{"deepseek,404", ",m,404", "deepseek,m,abc", "deepseek,m,99", "deepseek,m,600", "a,b,c,404"} {
		if _, err := parseReportArgs([]string{"--expected", bad}); err == nil {
			t.Errorf("--expected %q accepted", bad)
		}
	}
}

func TestReportCLIPassesExpected(t *testing.T) {
	pool, dsn := testdb.FreshPool(t)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(t.TempDir(), "r.html")
	if err := runReportCmd(context.Background(), []string{"--database-url", dsn, "--expected", "deepseek,GigaChat-2-Max,404", "--out", out}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(html.UnescapeString(string(b)), `"deepseek" / "GigaChat-2-Max" / HTTP 404: 0`) {
		t.Error("report does not show the --expected exclusion")
	}
}
