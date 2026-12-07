//go:build portable

package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPortableReportOnFreshHome(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	// The report reads config.yaml's fallback_path, as status does, not the
	// home's default file.
	if err := os.WriteFile(home.FallbackPath(), []byte("{}\n{}\n{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	custom := filepath.Join(t.TempDir(), "fallback.jsonl")
	if err := os.WriteFile(custom, []byte("{}\n{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(home.ConfigPath(), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("fallback_path: " + custom + "\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	out := filepath.Join(t.TempDir(), "r.html")
	if err := runPortableCmd(context.Background(), []string{"--home", home.Dir, "report", "--out", out}); err != nil {
		t.Fatalf("portable report: %v", err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	host, _ := os.Hostname()
	s := string(b)
	if !strings.HasPrefix(s, "<!doctype html>") || !strings.Contains(s, host) || !strings.Contains(s, "2 event line(s)") {
		t.Errorf("unexpected report (host %q): %.300s", host, s)
	}
	if err := runPortableCmd(context.Background(), []string{"--home", home.Dir, "report", "--database-url", "x"}); err == nil {
		t.Error("--database-url must be refused")
	}
}
