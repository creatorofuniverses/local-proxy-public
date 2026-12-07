//go:build portable

package pgembed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"

	"local-proxy/internal/portable"
)

// newHome opens a home in t.TempDir() and makes sure no postmaster started on
// it outlives the test, whatever the test did.
func newHome(t *testing.T) portable.Home {
	t.Helper()
	// The library writes a temp log file per Start and never removes it.
	t.Setenv("TMPDIR", t.TempDir())
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, pid := range postmasters(t, home.DataDir()) {
			_ = syscall.Kill(pid, syscall.SIGQUIT) // immediate shutdown
		}
		deadline := time.Now().Add(30 * time.Second)
		for len(postmasters(t, home.DataDir())) > 0 && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
	})
	return home
}

// postmasters lists the pids of postgres processes started with -D dataDir.
func postmasters(t *testing.T, dataDir string) []int {
	t.Helper()
	want, err := filepath.EvalSymlinks(dataDir)
	if err != nil {
		want = dataDir
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if err != nil {
			continue
		}
		args := strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")
		if filepath.Base(args[0]) != "postgres" {
			continue
		}
		for i := 1; i+1 < len(args); i++ {
			if args[i] != "-D" {
				continue
			}
			got, err := filepath.EvalSymlinks(args[i+1])
			if err != nil {
				got = args[i+1]
			}
			if got == want {
				pids = append(pids, pid)
			}
		}
	}
	return pids
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// start starts Postgres on home and stops it at cleanup unless the test
// already did.
func start(t *testing.T, home portable.Home, port int) *Server {
	t.Helper()
	var log bytes.Buffer
	s, err := Start(context.Background(), home, port, &log)
	if err != nil {
		t.Fatalf("Start: %v\npostgres log:\n%s", err, log.String())
	}
	t.Cleanup(func() {
		if up, err := s.Alive(); up || err != nil {
			_ = s.Stop()
		}
	})
	return s
}

// alive is s.Alive(), failing the test when liveness is unknown.
func alive(t *testing.T, s *Server) bool {
	t.Helper()
	up, err := s.Alive()
	if err != nil {
		t.Fatalf("Alive: %v", err)
	}
	return up
}

// countLibraryStarts counts the calls to the library's Start for the rest of
// the test.
func countLibraryStarts(t *testing.T) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	saved := libraryStart
	libraryStart = func(db *embeddedpostgres.EmbeddedPostgres) error {
		n.Add(1)
		return saved(db)
	}
	t.Cleanup(func() { libraryStart = saved })
	return &n
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect %s: %v", dsn, err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func selectOne(t *testing.T, dsn string) {
	t.Helper()
	conn := connect(t, dsn)
	var n int
	if err := conn.QueryRow(context.Background(), "SELECT 1").Scan(&n); err != nil || n != 1 {
		t.Fatalf("SELECT 1 = %d, %v", n, err)
	}
	_ = conn.Close(context.Background())
}

var dsnRE = regexp.MustCompile(`^postgres://proxy:([0-9a-f]{64})@127\.0\.0\.1:(\d+)/proxy\?sslmode=disable$`)

func TestStartStopRoundTrip(t *testing.T) {
	home := newHome(t)
	s := start(t, home, freePort(t))

	m := dsnRE.FindStringSubmatch(s.DSN())
	if m == nil {
		t.Fatalf("DSN %q does not match %s", s.DSN(), dsnRE)
	}
	if m[2] != strconv.Itoa(s.Port()) {
		t.Fatalf("DSN port %s, Port() %d", m[2], s.Port())
	}
	pw, err := os.ReadFile(home.PasswordPath())
	if err != nil || strings.TrimSpace(string(pw)) != m[1] {
		t.Fatalf("password file %q (%v), DSN password %s", pw, err, m[1])
	}
	if fi, err := os.Stat(home.PasswordPath()); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("password file mode: %v %v", fi, err)
	}
	if v, err := os.ReadFile(filepath.Join(home.PGBinDir(), ".version")); err != nil || string(v) != Version {
		t.Fatalf("pg/.version = %q, %v", v, err)
	}
	if !alive(t, s) {
		t.Fatal("Alive() = false after Start")
	}
	selectOne(t, s.DSN())
	var enc, collate string
	if err := connect(t, s.DSN()).QueryRow(context.Background(),
		"SELECT pg_encoding_to_char(encoding), datcollate FROM pg_database WHERE datname = 'proxy'").Scan(&enc, &collate); err != nil {
		t.Fatal(err)
	}
	if enc != "UTF8" || collate != "C" {
		t.Fatalf("proxy database encoding %s collate %s, want UTF8 C", enc, collate)
	}
	logs, _ := filepath.Glob(filepath.Join(home.Dir, "log", "postgres-*.log"))
	days := 0
	for _, l := range logs {
		if filepath.Base(l) != "postgres-start.log" {
			days++
		}
	}
	if days != 1 || len(logs) != 2 {
		t.Fatalf("server logs in <home>/log: %v, want postgres-start.log and one postgres-<weekday>.log", logs)
	}

	if err := s.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if alive(t, s) {
		t.Fatal("Alive() = true after Stop")
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
		t.Fatalf("postgres still running on the data dir after Stop: %v", pids)
	}
}

func TestRestartReusesDataAndPassword(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	s := start(t, home, port)
	dsn := s.DSN()
	conn := connect(t, dsn)
	if _, err := conn.Exec(context.Background(), "CREATE TABLE kept (id int)"); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close(context.Background())
	if err := s.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	s2 := start(t, home, port)
	if s2.DSN() != dsn {
		t.Fatalf("DSN changed: %q -> %q", dsn, s2.DSN())
	}
	if got, err := ConnectInfo(home, port); err != nil || got != dsn {
		t.Fatalf("ConnectInfo = %q, %v; want %q", got, err, dsn)
	}
	var n int
	if err := connect(t, s2.DSN()).QueryRow(context.Background(), "SELECT count(*) FROM kept").Scan(&n); err != nil {
		t.Fatalf("table lost after restart: %v", err)
	}
}

func TestStartRefusesForeignDataDir(t *testing.T) {
	home := newHome(t)
	if err := os.MkdirAll(home.DataDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home.DataDir(), "PG_VERSION"), []byte("16\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(home.DataDir(), "sentinel")
	if err := os.WriteFile(sentinel, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}

	s, err := Start(context.Background(), home, freePort(t), nil)
	if s != nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	if !errors.Is(err, portable.ErrDataVersionMismatch) {
		t.Fatalf("Start err = %v, want ErrDataVersionMismatch", err)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "keep me" {
		t.Fatalf("sentinel = %q, %v", b, err)
	}
	if _, err := os.Stat(home.PGBinDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pg/ touched before the data dir check: %v", err)
	}
}

func TestStartRefusesDataWithoutPassword(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	s := start(t, home, port)
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(home.PasswordPath()); err != nil {
		t.Fatal(err)
	}

	s2, err := Start(context.Background(), home, port, nil)
	if s2 != nil {
		t.Cleanup(func() { _ = s2.Stop() })
	}
	if err == nil {
		t.Fatal("Start succeeded on existing data without a password file")
	}
	if _, err := os.Stat(home.PasswordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("password file recreated: %v", err)
	}
}

// orphan starts Postgres on home and drops the Server without Stop, as a
// killed parent would.
func orphan(t *testing.T, home portable.Home, port int) int {
	t.Helper()
	start(t, home, port)
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 {
		t.Fatalf("want one postmaster after Start, got %v", pids)
	}
	return pids[0]
}

func TestStartStopsOrphanedPostmaster(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	old := orphan(t, home, port)

	s := start(t, home, port)
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 || pids[0] == old {
		t.Fatalf("postmasters after second Start = %v (orphan was %d), want exactly one new one", pids, old)
	}
	selectOne(t, s.DSN())
}

func TestStartStopsOrphanedPostmasterAfterBinaryReset(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	old := orphan(t, home, port)
	// Another bundle version whose pg/ lost its pg_ctl while the orphan
	// still runs: the orphan is stopped by SIGINT, then pg/ is replaced.
	if err := os.WriteFile(filepath.Join(home.PGBinDir(), ".version"), []byte("17.4.0"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(pgCtl(home)); err != nil {
		t.Fatal(err)
	}

	s := start(t, home, port)
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 || pids[0] == old {
		t.Fatalf("postmasters after second Start = %v (orphan was %d), want exactly one new one", pids, old)
	}
	selectOne(t, s.DSN())
}

func TestRestartAfterPostmasterKilled(t *testing.T) {
	home := newHome(t)
	s := start(t, home, freePort(t))
	dsn := s.DSN()

	b, err := os.ReadFile(filepath.Join(home.DataDir(), "postmaster.pid"))
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(strings.SplitN(string(b), "\n", 2)[0]))
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for alive(t, s) {
		if time.Now().After(deadline) {
			t.Fatal("Alive() still true 10s after SIGKILL")
		}
		time.Sleep(50 * time.Millisecond)
	}

	if err := s.Restart(context.Background()); err != nil {
		t.Fatalf("Restart: %v", err)
	}
	if s.DSN() != dsn {
		t.Fatalf("DSN changed: %q -> %q", dsn, s.DSN())
	}
	if !alive(t, s) {
		t.Fatal("Alive() = false after Restart")
	}
	selectOne(t, s.DSN())
}

func TestRestartWhileRunning(t *testing.T) {
	home := newHome(t)
	s := start(t, home, freePort(t))
	dsn, port := s.DSN(), s.Port()
	old := postmasters(t, home.DataDir())

	// A watcher reads the server while Restart runs (go test -race).
	done := make(chan struct{})
	watcher := make(chan struct{})
	go func() {
		defer close(watcher)
		for {
			select {
			case <-done:
				return
			default:
				_, _ = s.DSN(), s.Port()
				_, _ = s.Alive()
			}
		}
	}()
	err := s.Restart(context.Background())
	close(done)
	<-watcher
	if err != nil {
		t.Fatalf("Restart: %v", err)
	}

	if s.DSN() != dsn || s.Port() != port {
		t.Fatalf("after Restart DSN %q port %d, want %q %d", s.DSN(), s.Port(), dsn, port)
	}
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 || len(old) != 1 || pids[0] == old[0] {
		t.Fatalf("postmasters before %v, after %v: want exactly one new one", old, pids)
	}
	selectOne(t, s.DSN())
}

func TestStartRecoversMissingProxyDatabase(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	s := start(t, home, port)
	admin := connect(t, strings.Replace(s.DSN(), "/proxy?", "/postgres?", 1))
	if _, err := admin.Exec(context.Background(), "DROP DATABASE proxy WITH (FORCE)"); err != nil {
		t.Fatal(err)
	}
	_ = admin.Close(context.Background())
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}

	s2 := start(t, home, port)
	selectOne(t, s2.DSN())
}

func TestStartFallsBackFromTakenDefaultPort(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:55432")
	if err != nil {
		t.Skipf("55432 is already taken by something else: %v", err)
	}
	defer l.Close()

	home := newHome(t)
	s := start(t, home, 0)
	if s.Port() == 0 || s.Port() == 55432 {
		t.Fatalf("Port() = %d, want an ephemeral port", s.Port())
	}
	selectOne(t, s.DSN())
}

func TestStartRefusesAlpine(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "alpine-release")
	if err := os.WriteFile(marker, []byte("3.20.0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	saved := alpineRelease
	alpineRelease = marker
	t.Cleanup(func() { alpineRelease = saved })

	home := newHome(t)
	_, err := Start(context.Background(), home, freePort(t), nil)
	if !errors.Is(err, ErrUnsupportedHost) || err.Error() != "portable: Alpine/musl hosts are not supported" {
		t.Fatalf("Start err = %v, want ErrUnsupportedHost", err)
	}
	for _, p := range []string{home.PGBinDir(), home.DataDir(), home.PasswordPath()} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s touched on an Alpine host: %v", p, err)
		}
	}
}

// TestStartClearsUncleanlyDeadOrphan covers the SIGINT fallback when the
// orphan dies without removing postmaster.pid: a stand-in process whose comm
// is "postgres" holds the pid file, pg/ has no pg_ctl, and SIGINT kills it
// outright.
func TestStartClearsUncleanlyDeadOrphan(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	s := start(t, home, port)
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(t.TempDir(), "postgres")
	if err := os.Symlink("/usr/bin/sleep", link); err != nil {
		t.Fatal(err)
	}
	// A postmaster runs in its data dir; InspectPostmaster checks the cwd.
	fake := &exec.Cmd{Path: link, Args: []string{"sleep", "60"}, Dir: home.DataDir()}
	if err := fake.Start(); err != nil {
		t.Fatal(err)
	}
	reaped := make(chan struct{})
	go func() { _ = fake.Wait(); close(reaped) }()
	t.Cleanup(func() { _ = fake.Process.Kill(); <-reaped })
	pidFile := filepath.Join(home.DataDir(), "postmaster.pid")
	if err := os.WriteFile(pidFile, []byte(fmt.Sprintf("%d\n%s\n", fake.Process.Pid, home.DataDir())), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(pgCtl(home)); err != nil {
		t.Fatal(err)
	}

	s2 := start(t, home, port)
	select {
	case <-reaped:
	default:
		t.Fatal("stand-in orphan still running after Start")
	}
	selectOne(t, s2.DSN())
}

// TestNonFreshStartNeverUsesLibrary: the library's Start (whose wipe path
// removes a data dir it cannot validate) runs once, for initdb on a fresh
// data dir, and never again: not on a later Start, not on any Restart.
func TestNonFreshStartNeverUsesLibrary(t *testing.T) {
	n := countLibraryStarts(t)
	home := newHome(t)
	port := freePort(t)
	s := start(t, home, port)
	if got := n.Load(); got != 1 {
		t.Fatalf("library Start calls after the first Start = %d, want 1", got)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	s = start(t, home, port)
	if err := s.Restart(context.Background()); err != nil {
		t.Fatalf("Restart while running: %v", err)
	}
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 {
		t.Fatalf("postmasters = %v", pids)
	}
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for alive(t, s) {
		if time.Now().After(deadline) {
			t.Fatal("Alive() still true 10s after SIGKILL")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := s.Restart(context.Background()); err != nil {
		t.Fatalf("Restart after kill: %v", err)
	}
	selectOne(t, s.DSN())
	if got := n.Load(); got != 1 {
		t.Fatalf("library Start calls = %d, want 1 (fresh data only)", got)
	}
}

// TestRestartRefusesEmptiedDataDir: Restart never initialises a new database
// (with a new password) in place of one that vanished.
func TestRestartRefusesEmptiedDataDir(t *testing.T) {
	home := newHome(t)
	s := start(t, home, freePort(t))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	pw, err := os.ReadFile(home.PasswordPath())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(home.DataDir()); err != nil {
		t.Fatal(err)
	}
	n := countLibraryStarts(t)
	if err := s.Restart(context.Background()); err == nil || !strings.Contains(err.Error(), "refusing to initialise") {
		t.Fatalf("Restart on an emptied data dir: %v", err)
	}
	if n.Load() != 0 {
		t.Fatal("Restart called the library's Start")
	}
	if got, err := os.ReadFile(home.PasswordPath()); err != nil || string(got) != string(pw) {
		t.Fatalf("password file changed: %q, %v", got, err)
	}
}

// TestAliveUnknownWhenPgCtlCannotRun: a pg_ctl that cannot be executed (as
// when fork or exec fails) gives unknown liveness, never "dead".
func TestAliveUnknownWhenPgCtlCannotRun(t *testing.T) {
	home := newHome(t)
	stub := filepath.Join(t.TempDir(), "pg_ctl")
	if err := os.WriteFile(stub, []byte("#!/bin/sh\nexit 0\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	saved := pgCtl
	pgCtl = func(portable.Home) string { return stub }
	t.Cleanup(func() { pgCtl = saved })

	up, err := (&Server{home: home}).Alive()
	if err == nil || up {
		t.Fatalf("Alive() = %v, %v; want unknown (an error)", up, err)
	}
}

// TestStartRefusesForeignPGDir: a pg/ in the home that proxy did not create
// is never removed.
func TestStartRefusesForeignPGDir(t *testing.T) {
	home := newHome(t)
	if err := os.MkdirAll(home.PGBinDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(home.PGBinDir(), "notes.txt")
	if err := os.WriteFile(sentinel, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Start(context.Background(), home, freePort(t), nil)
	if s != nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	want := "portable: " + home.PGBinDir() + " exists and was not created by proxy; move it away"
	if err == nil || err.Error() != want {
		t.Fatalf("Start err = %v, want %q", err, want)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "keep me" {
		t.Fatalf("sentinel = %q, %v", b, err)
	}
	if _, err := os.Stat(home.DataDir()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("data/ created despite the refusal: %v", err)
	}
}

// TestStartReplacesOwnPGDir: an empty pg/, or one of ours from another
// version, is replaced; nothing else in the home is touched or left behind.
func TestStartReplacesOwnPGDir(t *testing.T) {
	home := newHome(t)
	if err := os.MkdirAll(home.PGBinDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	// A directory the old layout used: never the library's runtime dir now.
	foreign := filepath.Join(home.Dir, "pg-runtime")
	if err := os.MkdirAll(foreign, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(foreign, "notes.txt")
	if err := os.WriteFile(sentinel, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := start(t, home, freePort(t))
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(home.PGBinDir(), "stale-from-17.4")
	if err := os.WriteFile(stale, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home.PGBinDir(), ".version"), []byte("17.4.0"), 0o600); err != nil {
		t.Fatal(err)
	}
	s = start(t, home, freePort(t))
	selectOne(t, s.DSN())
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old pg/ not replaced: %v", err)
	}
	if v, err := os.ReadFile(filepath.Join(home.PGBinDir(), ".version")); err != nil || string(v) != Version {
		t.Fatalf("pg/.version = %q, %v", v, err)
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "keep me" {
		t.Fatalf("sentinel = %q, %v", b, err)
	}
	if left, _ := filepath.Glob(filepath.Join(home.Dir, ".pg-*")); len(left) != 0 {
		t.Fatalf("temporary dirs left in the home: %v", left)
	}
}

// noPostmasters fails the test when a postgres process still runs on home's
// data dir, waiting briefly for one that is shutting down.
func noPostmasters(t *testing.T, home portable.Home) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		pids := postmasters(t, home.DataDir())
		if len(pids) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres left running on the data dir: %v", pids)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestStartStopsPostmasterWhenLibraryFailsAfterLaunch: the library's Start
// can fail after its pg_ctl start succeeded (its log flush); the failed Start
// returns no Server, so it must stop that postmaster itself.
func TestStartStopsPostmasterWhenLibraryFailsAfterLaunch(t *testing.T) {
	home := newHome(t)
	saved := libraryStart
	libraryStart = func(db *embeddedpostgres.EmbeddedPostgres) error {
		if err := saved(db); err != nil {
			return err
		}
		return errors.New("forced failure after launch")
	}
	t.Cleanup(func() { libraryStart = saved })

	s, err := Start(context.Background(), home, freePort(t), nil)
	if s != nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	if err == nil || !strings.Contains(err.Error(), "forced failure after launch") {
		t.Fatalf("Start err = %v, want the forced failure", err)
	}
	noPostmasters(t, home)
}

// TestStartCancelledDuringSlowStartLeavesNoPostmaster: pg_ctl start -w can
// wait for minutes (crash recovery, PGCTLTIMEOUT). A cancelled ctx must end
// Start promptly and stop the postmaster pg_ctl already launched.
func TestStartCancelledDuringSlowStartLeavesNoPostmaster(t *testing.T) {
	home := newHome(t)
	port := freePort(t)
	if err := start(t, home, port).Stop(); err != nil {
		t.Fatal(err)
	}
	// pg_ctl start launches the server, then "waits" a long time, as on a
	// slow recovery; every other pg_ctl command runs as is.
	real := pgCtl(home)
	wrapper := filepath.Join(t.TempDir(), "pg_ctl")
	script := "#!/bin/sh\nif [ \"$1\" = start ]; then " + shellQuote(real) + " \"$@\" || exit $?; exec sleep 60; fi\nexec " + shellQuote(real) + " \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	saved := pgCtl
	pgCtl = func(portable.Home) string { return wrapper }
	t.Cleanup(func() { pgCtl = saved })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		s   *Server
		err error
	}
	done := make(chan result, 1)
	go func() {
		s, err := Start(ctx, home, port, nil)
		done <- result{s, err}
	}()
	deadline := time.Now().Add(30 * time.Second)
	for len(postmasters(t, home.DataDir())) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("postmaster never launched")
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	select {
	case r := <-done:
		if r.s != nil {
			t.Cleanup(func() { _ = r.s.Stop() })
		}
		if r.err == nil {
			t.Fatal("Start succeeded after its ctx was cancelled")
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Start still running 15s after its ctx was cancelled")
	}
	noPostmasters(t, home)
}

// TestFreshStartKeepsExistingPassword: data/ empty (an unmounted volume)
// while run/pg-password exists must never overwrite the password of the
// cluster that will come back.
func TestFreshStartKeepsExistingPassword(t *testing.T) {
	home := newHome(t)
	const old = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if err := os.WriteFile(home.PasswordPath(), []byte(old), 0o600); err != nil {
		t.Fatal(err)
	}
	n := countLibraryStarts(t)

	s, err := Start(context.Background(), home, freePort(t), nil)
	if s != nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	want := "portable: data/ is empty but run/pg-password exists — is the data volume mounted? Move run/pg-password away to initialise a new cluster"
	if err == nil || err.Error() != want {
		t.Fatalf("Start err = %v\nwant %s", err, want)
	}
	if got, err := os.ReadFile(home.PasswordPath()); err != nil || string(got) != old {
		t.Fatalf("password file changed: %q, %v", got, err)
	}
	if n.Load() != 0 {
		t.Fatal("library Start called although the password file exists")
	}
	noPostmasters(t, home)
}

// TestFailedInitdbDropsItsPassword: a first start that fails before any
// cluster exists removes the password it created, so the next start can
// initialise instead of refusing it as a sign of an unmounted volume.
func TestFailedInitdbDropsItsPassword(t *testing.T) {
	home := newHome(t)
	saved := libraryStart
	libraryStart = func(*embeddedpostgres.EmbeddedPostgres) error { return errors.New("forced initdb failure") }
	s, err := Start(context.Background(), home, freePort(t), nil)
	libraryStart = saved
	if s != nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	if err == nil {
		t.Fatal("Start succeeded with a failing initdb")
	}
	if _, err := os.Stat(home.PasswordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("password file kept after a failed initdb: %v", err)
	}
	start(t, home, freePort(t))
}
