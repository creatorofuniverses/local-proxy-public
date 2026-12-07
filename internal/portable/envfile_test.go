package portable

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeEnv(t *testing.T, mode os.FileMode, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), ".env")
	if err := os.WriteFile(p, []byte(body), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadEnvFileMissing(t *testing.T) {
	m, err := LoadEnvFile(filepath.Join(t.TempDir(), "nope"))
	if err != nil || len(m) != 0 {
		t.Fatalf("got %v %v", m, err)
	}
}

func TestLoadEnvFileRejectsGroupReadable(t *testing.T) {
	p := writeEnv(t, 0o640, "A=1\n")
	_, err := LoadEnvFile(p)
	if err == nil || !strings.Contains(err.Error(), "640") {
		t.Fatalf("want error naming mode, got %v", err)
	}
}

func TestLoadEnvFileParses(t *testing.T) {
	p := writeEnv(t, 0o600, "# comment\n\nA=1\nB=\"two words\"\nC='x'\nD=a=b\n  # indented\nE=\"\n")
	m, err := LoadEnvFile(p)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"A": "1", "B": "two words", "C": "x", "D": "a=b", "E": "\""}
	if len(m) != len(want) {
		t.Fatalf("got %v", m)
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s=%q want %q", k, m[k], v)
		}
	}
}

func TestLoadEnvFileExportPrefix(t *testing.T) {
	p := writeEnv(t, 0o600, "export A=1\n  export B=\"two\"\nexport\tC=3\nexported=4\n")
	m, err := LoadEnvFile(p)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"A": "1", "B": "two", "C": "3", "exported": "4"}
	if len(m) != len(want) {
		t.Fatalf("got %v", m)
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s=%q want %q", k, m[k], v)
		}
	}
}

func TestLoadEnvFileRejectsLineWithoutEquals(t *testing.T) {
	p := writeEnv(t, 0o600, "A=1\n# ok\n\nOPENAI_API_KEY sk-123\n")
	_, err := LoadEnvFile(p)
	if err == nil || !strings.Contains(err.Error(), "line 4") {
		t.Fatalf("want error naming line 4, got %v", err)
	}
	if strings.Contains(err.Error(), "sk-123") {
		t.Fatalf("error leaks the line's content: %v", err)
	}
}

func TestApplyEnvKeepsExisting(t *testing.T) {
	t.Setenv("PORTABLE_T_KEEP", "orig")
	os.Unsetenv("PORTABLE_T_NEW")
	t.Cleanup(func() { os.Unsetenv("PORTABLE_T_NEW") })
	if err := ApplyEnv(map[string]string{"PORTABLE_T_KEEP": "file", "PORTABLE_T_NEW": "n"}); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("PORTABLE_T_KEEP") != "orig" || os.Getenv("PORTABLE_T_NEW") != "n" {
		t.Fatal("env not applied correctly")
	}
}

func TestRefuseDatabaseURL(t *testing.T) {
	os.Unsetenv("DATABASE_URL")
	if err := RefuseDatabaseURL(map[string]string{"X": "1"}); err != nil {
		t.Fatal(err)
	}
	if err := RefuseDatabaseURL(map[string]string{"DATABASE_URL": "postgres://x"}); err == nil {
		t.Fatal("file var must be refused")
	}
	t.Setenv("DATABASE_URL", "postgres://x")
	if err := RefuseDatabaseURL(nil); err == nil {
		t.Fatal("env var must be refused")
	}
}
