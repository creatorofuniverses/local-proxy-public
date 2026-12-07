package portable

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestCheckDataDirFresh(t *testing.T) {
	fresh, err := CheckDataDir(filepath.Join(t.TempDir(), "missing"), 16)
	if err != nil || !fresh {
		t.Fatalf("missing: fresh=%v err=%v", fresh, err)
	}
	fresh, err = CheckDataDir(t.TempDir(), 16)
	if err != nil || !fresh {
		t.Fatalf("empty: fresh=%v err=%v", fresh, err)
	}
}

func TestCheckDataDirMatch(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fresh, err := CheckDataDir(dir, 16)
	if err != nil || fresh {
		t.Fatalf("fresh=%v err=%v", fresh, err)
	}
}

func snapshot(t *testing.T, dir string) map[string]time.Time {
	t.Helper()
	m := map[string]time.Time{}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		m[e.Name()] = info.ModTime()
	}
	return m
}

func TestCheckDataDirRefusesMismatchWithoutTouching(t *testing.T) {
	for name, version := range map[string]string{"other-major": "16\n", "no-version": ""} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "sentinel"), []byte("data"), 0o600); err != nil {
				t.Fatal(err)
			}
			if version != "" {
				if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(version), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			before := snapshot(t, dir)
			_, err := CheckDataDir(dir, 17)
			if !errors.Is(err, ErrDataVersionMismatch) {
				t.Fatalf("err=%v", err)
			}
			if after := snapshot(t, dir); !reflect.DeepEqual(before, after) {
				t.Fatalf("dir changed: %v -> %v", before, after)
			}
		})
	}
}

// TestCheckDataDirExactVersion: PG_VERSION must read exactly "<major>" plus
// at most one trailing newline, as the library's own check does; anything
// else is refused, never accepted.
func TestCheckDataDirExactVersion(t *testing.T) {
	for _, body := range []string{"17", "17\n"} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if fresh, err := CheckDataDir(dir, 17); err != nil || fresh {
			t.Errorf("%q: fresh=%v err=%v", body, fresh, err)
		}
	}
	for _, body := range []string{"17\r\n", " 17\n", "17\n\n", "17 \n", "1\n", "\n"} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "PG_VERSION"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := CheckDataDir(dir, 17); !errors.Is(err, ErrDataVersionMismatch) {
			t.Errorf("%q: err=%v, want ErrDataVersionMismatch", body, err)
		}
	}
}

func writePid(t *testing.T, dir string, pid int, pgdata string) {
	t.Helper()
	body := strconv.Itoa(pid) + "\n" + pgdata + "\n1700000000\n5432\n"
	if err := os.WriteFile(filepath.Join(dir, "postmaster.pid"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestInspectPostmasterStaleAndAbsent(t *testing.T) {
	dir := t.TempDir()
	st, _, err := InspectPostmaster(dir)
	if err != nil || st != PostmasterAbsent {
		t.Fatalf("absent: %v %v", st, err)
	}
	writePid(t, dir, 2147483000, dir)
	st, _, err = InspectPostmaster(dir)
	if err != nil || st != PostmasterStale {
		t.Fatalf("dead pid: %v %v", st, err)
	}
	writePid(t, dir, os.Getpid(), dir)
	st, pid, err := InspectPostmaster(dir)
	if err != nil || st != PostmasterStale || pid != os.Getpid() {
		t.Fatalf("non-postgres pid: %v %d %v", st, pid, err)
	}
}

// startFakePostgres runs a copy of sleep named "postgres" in cwd and returns
// its pid.
func startFakePostgres(t *testing.T, cwd string) int {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "postgres")
	src, err := os.Open("/bin/sleep")
	if err != nil {
		t.Skip("no /bin/sleep")
	}
	defer src.Close()
	dst, err := os.OpenFile(bin, os.O_CREATE|os.O_WRONLY, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(dst, src); err != nil {
		t.Fatal(err)
	}
	dst.Close()
	cmd := exec.Command(bin, "60")
	cmd.Dir = cwd
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	return cmd.Process.Pid
}

func TestInspectPostmasterLive(t *testing.T) {
	dir := t.TempDir()
	pid := startFakePostgres(t, dir)
	writePid(t, dir, pid, dir)
	st, got, err := InspectPostmaster(dir)
	if err != nil || st != PostmasterLive || got != pid {
		t.Fatalf("%v %d %v", st, got, err)
	}
}

func TestInspectPostmasterLiveThroughSymlink(t *testing.T) {
	dir := t.TempDir()
	pid := startFakePostgres(t, dir)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	writePid(t, dir, pid, dir)
	for _, d := range []string{dir, link} {
		st, _, err := InspectPostmaster(d)
		if err != nil || st != PostmasterLive {
			t.Fatalf("%s: %v %v", d, st, err)
		}
	}
	writePid(t, dir, pid, link)
	st, _, err := InspectPostmaster(dir)
	if err != nil || st != PostmasterLive {
		t.Fatalf("link in line 2: %v %v", st, err)
	}
}

// A postgres whose cwd is not the data dir is provably not the postmaster
// of this data dir, whatever line 2 of postmaster.pid says.
func TestInspectPostmasterOtherCwdIsStale(t *testing.T) {
	dir := t.TempDir()
	pid := startFakePostgres(t, t.TempDir())
	for _, line2 := range []string{dir, t.TempDir()} {
		writePid(t, dir, pid, line2)
		st, got, err := InspectPostmaster(dir)
		if err != nil || st != PostmasterStale || got != pid {
			t.Fatalf("line 2 %s: %v %d %v", line2, st, got, err)
		}
	}
}

// A postgres owned by another user is provably not ours.
func TestInspectPostmasterOtherUIDIsStale(t *testing.T) {
	dir := t.TempDir()
	pid := startFakePostgres(t, dir)
	writePid(t, dir, pid, dir)
	saved := ownUID
	ownUID = func() int { return os.Getuid() + 1 }
	t.Cleanup(func() { ownUID = saved })
	st, _, err := InspectPostmaster(dir)
	if err != nil || st != PostmasterStale {
		t.Fatalf("%v %v", st, err)
	}
}
