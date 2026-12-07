//go:build portable

package main

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"local-proxy/internal/dump"
	"local-proxy/internal/portable"
)

// homeCounts reads the dumped tables' row counts from home's database.
func homeCounts(t *testing.T, home portable.Home) map[string]int64 {
	t.Helper()
	var got map[string]int64
	err := withDatabase(context.Background(), home, func(ctx context.Context, dsn string) error {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		got = tableCounts(t, pool)
		return nil
	})
	if err != nil {
		t.Fatalf("withDatabase: %v", err)
	}
	return got
}

func archiveManifest(t *testing.T, path string) dump.Manifest {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			t.Fatal("no manifest.json in the archive")
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Name == "manifest.json" {
			var m dump.Manifest
			if err := json.NewDecoder(tr).Decode(&m); err != nil {
				t.Fatal(err)
			}
			return m
		}
	}
}

func TestPortableDumpRestoreIntoFreshHome(t *testing.T) {
	up := newUpstream(t)
	src := newPortableHome(t, up.URL, "")
	err := withDatabase(context.Background(), src, func(ctx context.Context, dsn string) error {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		seedDumpSource(t, pool)
		return nil
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	want := homeCounts(t, src)

	out := filepath.Join(t.TempDir(), "host.tar.gz")
	if err := runPortableCmd(context.Background(), []string{"--home", src.Dir, "dump", "--out", out}); err != nil {
		t.Fatalf("portable dump: %v", err)
	}
	host, _ := os.Hostname()
	if m := archiveManifest(t, out); m.Host != host {
		t.Errorf("manifest host = %q, want os.Hostname() %q", m.Host, host)
	}

	dst := newPortableHome(t, up.URL, "")
	if err := runPortableCmd(context.Background(), []string{"--home", dst.Dir, "restore", "--in", out}); err != nil {
		t.Fatalf("portable restore: %v", err)
	}
	if pids := postmasters(t, dst.DataDir()); len(pids) != 0 {
		t.Errorf("postmaster still running after restore: %v", pids)
	}
	if got := homeCounts(t, dst); !maps.Equal(got, want) {
		t.Errorf("restored counts = %v, want %v", got, want)
	}
	// The home is now migrated: a second restore is refused.
	err = runPortableCmd(context.Background(), []string{"--home", dst.Dir, "restore", "--in", out})
	if err == nil || !strings.Contains(err.Error(), "not empty") {
		t.Errorf("restore into a restored home = %v, want a not-empty refusal", err)
	}
}

func TestPortableDumpWhileRunningRestoreRefused(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	startServe(t, home)

	out := filepath.Join(t.TempDir(), "host.tar.gz")
	if err := runPortableCmd(context.Background(), []string{"--home", home.Dir, "dump", "--out", out}); err != nil {
		t.Fatalf("portable dump of a running instance: %v", err)
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 1 {
		t.Errorf("postmasters = %v, want only the serving one", pids)
	}
	err := runPortableCmd(context.Background(), []string{"--home", home.Dir, "restore", "--in", out})
	if err == nil || !strings.Contains(err.Error(), "stop the instance before restoring into this home") {
		t.Fatalf("restore into a running home = %v, want a refusal", err)
	}
	if err := runPortableCmd(context.Background(), []string{"--home", home.Dir, "dump", "--database-url", "x", "--out", out}); err == nil ||
		!strings.Contains(err.Error(), "--database-url is not allowed") {
		t.Errorf("portable dump --database-url = %v, want a refusal", err)
	}
}
