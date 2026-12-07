package portable

import (
	"os"
	"path/filepath"
	"testing"
)

func TestOpenHome(t *testing.T) {
	dir := t.TempDir()
	h, err := OpenHome(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(h.Dir) {
		t.Fatalf("not absolute: %s", h.Dir)
	}
	for _, d := range []string{"run", "log"} {
		st, err := os.Stat(filepath.Join(dir, d))
		if err != nil || !st.IsDir() {
			t.Fatalf("%s missing: %v", d, err)
		}
		if st.Mode().Perm() != 0o700 {
			t.Fatalf("%s mode %v", d, st.Mode().Perm())
		}
	}
	want := map[string]string{
		h.ConfigPath(): "config.yaml", h.EnvPath(): ".env", h.PGBinDir(): "pg",
		h.DataDir():      "data",
		h.InstancePath(): "run/instance.json", h.LockPath(): "run/instance.lock",
		h.PasswordPath(): "run/pg-password", h.ProxyLog(): "log/proxy.log",
		h.PostgresLog(): "log/postgres.log", h.FallbackPath(): "events-fallback.jsonl",
	}
	for got, rel := range want {
		if got != filepath.Join(h.Dir, rel) {
			t.Errorf("got %s want %s", got, rel)
		}
	}
}
