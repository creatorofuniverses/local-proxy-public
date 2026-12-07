// Package portable holds the host-independent pieces of the portable
// single-host bundle: the home directory layout, the .env file, the instance
// record and the instance lock.
package portable

import (
	"fmt"
	"os"
	"path/filepath"
)

// Home is the portable bundle's home directory (absolute).
type Home struct{ Dir string }

// OpenHome makes dir absolute and creates run/ and log/ (0700).
func OpenHome(dir string) (Home, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return Home{}, fmt.Errorf("resolve home %q: %w", dir, err)
	}
	h := Home{Dir: abs}
	for _, sub := range []string{"run", "log"} {
		p := filepath.Join(abs, sub)
		if err := os.MkdirAll(p, 0o700); err != nil {
			return Home{}, fmt.Errorf("create %s: %w", p, err)
		}
	}
	return h, nil
}

func (h Home) join(rel string) string { return filepath.Join(h.Dir, rel) }

func (h Home) ConfigPath() string   { return h.join("config.yaml") }
func (h Home) EnvPath() string      { return h.join(".env") }
func (h Home) PGBinDir() string     { return h.join("pg") }
func (h Home) DataDir() string      { return h.join("data") }
func (h Home) InstancePath() string { return h.join("run/instance.json") }
func (h Home) LockPath() string     { return h.join("run/instance.lock") }
func (h Home) PasswordPath() string { return h.join("run/pg-password") }
func (h Home) ProxyLog() string     { return h.join("log/proxy.log") }
func (h Home) PostgresLog() string  { return h.join("log/postgres.log") }
func (h Home) FallbackPath() string { return h.join("events-fallback.jsonl") }
