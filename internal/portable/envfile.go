package portable

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"strings"
)

// LoadEnvFile parses a KEY=value file, as Compose reads a .env: blank lines
// and # comments are skipped, a leading "export " is dropped, and a value in
// matching quotes loses them. Any other line without "=" is an error naming
// its line number (never its content: it may hold a secret). A missing file
// gives an empty map. A file readable by group or others is refused.
func LoadEnvFile(path string) (map[string]string, error) {
	st, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s has mode %04o: it holds secrets, run chmod 600", path, st.Mode().Perm())
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	out := map[string]string{}
	sc := bufio.NewScanner(f)
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if rest, ok := strings.CutPrefix(line, "export"); ok && rest != "" && (rest[0] == ' ' || rest[0] == '\t') {
			line = strings.TrimSpace(rest)
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			return nil, fmt.Errorf("%s: line %d: not KEY=value", path, n)
		}
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
			v = v[1 : len(v)-1]
		}
		out[k] = v
	}
	return out, sc.Err()
}

// ApplyEnv sets each variable that is not already set in the environment.
func ApplyEnv(vars map[string]string) error {
	for k, v := range vars {
		if _, set := os.LookupEnv(k); set {
			continue
		}
		if err := os.Setenv(k, v); err != nil {
			return err
		}
	}
	return nil
}

// RefuseDatabaseURL fails if DATABASE_URL comes from the file or the
// environment: the portable build owns its database.
func RefuseDatabaseURL(fileVars map[string]string) error {
	if _, ok := fileVars["DATABASE_URL"]; ok {
		return errors.New("DATABASE_URL in .env is not allowed: the portable build uses its embedded Postgres")
	}
	if _, ok := os.LookupEnv("DATABASE_URL"); ok {
		return errors.New("DATABASE_URL in the environment is not allowed: the portable build uses its embedded Postgres")
	}
	return nil
}
