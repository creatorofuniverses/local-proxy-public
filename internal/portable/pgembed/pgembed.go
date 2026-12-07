//go:build portable

// Package pgembed runs the portable bundle's Postgres 17 from binaries
// embedded in the executable (fergusstrange/embedded-postgres, zonky builds).
// It is compiled only with -tags portable.
package pgembed

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
	"github.com/xi2/xz"

	"local-proxy/internal/portable"
)

const (
	// Major is the Postgres major version of the embedded binaries.
	Major = 17
	// Version is the exact version of the embedded binaries.
	Version = "17.5.0"

	defaultPort = 55432
	// readyTimeout bounds the wait for a connection once pg_ctl start -w
	// has returned.
	readyTimeout = 30 * time.Second
	// stopTimeout bounds the wait for an orphaned postmaster to exit when
	// it has to be signalled directly (pg_ctl's own default wait is 60s).
	stopTimeout = 60 * time.Second
	// pgCtlCancelGrace is how long a cancelled pg_ctl start has after its
	// SIGINT before it is killed and its output pipes are closed.
	pgCtlCancelGrace = 5 * time.Second
	// pidFileSettle bounds the wait for a postmaster that a killed pg_ctl
	// had just forked to write postmaster.pid, so that it can be stopped.
	pidFileSettle = 2 * time.Second
)

// ErrUnsupportedHost is returned on Alpine/musl hosts: the embedded zonky
// binaries need glibc (and the library would look for its -alpine artifact
// there).
var ErrUnsupportedHost = errors.New("portable: Alpine/musl hosts are not supported")

// alpineRelease is the file whose presence marks an Alpine host (a var so
// tests can point it elsewhere).
var alpineRelease = "/etc/alpine-release"

// Server is a running embedded Postgres. It is safe for concurrent use:
// Alive, DSN, Port and Stop wait for a Restart in progress.
type Server struct {
	home portable.Home
	log  io.Writer

	mu       sync.Mutex
	port     int
	password string
}

// Test hooks: libraryStart runs the library's Start (a test counts the calls
// to prove existing data never reaches it), pgCtl names the pg_ctl binary.
var (
	libraryStart = func(db *embeddedpostgres.EmbeddedPostgres) error { return db.Start() }
	pgCtl        = func(home portable.Home) string { return filepath.Join(home.PGBinDir(), "bin", "pg_ctl") }
)

// Start brings Postgres up on home. wantPort 0 means 55432, or a free port if
// that one is taken. log receives the output of initdb and pg_ctl; the server
// writes to <home>/log/postgres-start.log until its logging collector takes
// over, then to <home>/log/postgres-<weekday>.log, seven files at most.
//
// The embedded-postgres library runs only on a fresh (missing or empty) data
// directory, for initdb. Its Start wipes any data directory whose PG_VERSION
// it cannot read, so existing data is always started with our own pg_ctl.
func Start(ctx context.Context, home portable.Home, wantPort int, log io.Writer) (*Server, error) {
	return startServer(ctx, home, wantPort, log, true)
}

func startServer(ctx context.Context, home portable.Home, wantPort int, log io.Writer, allowFresh bool) (*Server, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := os.Stat(alpineRelease); err == nil {
		return nil, ErrUnsupportedHost
	}
	// 1. Existing data must be ours and of this major; only an empty or
	// missing data dir ever reaches the library.
	fresh, err := portable.CheckDataDir(home.DataDir(), Major)
	if err != nil {
		return nil, err
	}
	if fresh && !allowFresh {
		return nil, fmt.Errorf("pgembed: %s is empty or missing; refusing to initialise a new database on restart", home.DataDir())
	}
	// 2. A postmaster left behind by an earlier run, stopped with the
	// pg_ctl that is in pg/ now (most likely the one that started it).
	if err := clearPostmaster(ctx, home, log); err != nil {
		return nil, err
	}
	// 3. Binaries.
	if err := prepareBinaries(home); err != nil {
		return nil, err
	}
	// 4. Password.
	password, err := preparePassword(home, fresh)
	if err != nil {
		return nil, err
	}
	// 5. Port.
	port, err := choosePort(wantPort)
	if err != nil {
		return nil, err
	}
	// From here on a postmaster may be running that only this call knows
	// of: every failure stops it before returning, as no Server is handed
	// back for the caller to stop.
	if err := launch(ctx, home, port, password, fresh, log); err != nil {
		stopLaunched(home, log, ctx.Err() != nil)
		// A password this call created for a cluster that never got
		// initialised protects nothing; removing it lets the next start
		// initialise again instead of refusing (preparePassword).
		if fresh {
			if still, cerr := portable.CheckDataDir(home.DataDir(), Major); cerr == nil && still {
				_ = os.Remove(home.PasswordPath())
			}
		}
		return nil, err
	}
	return &Server{home: home, port: port, password: password, log: log}, nil
}

// launch runs initdb on fresh data (step 6), then starts the server with our
// own pg_ctl and waits until the proxy database exists (step 7). On error a
// postmaster may be left running; the caller stops it.
func launch(ctx context.Context, home portable.Home, port int, password string, fresh bool, log io.Writer) error {
	// 6. initdb, through the library, on fresh data only.
	if fresh {
		if err := initFresh(home, port, password, log); err != nil {
			return err
		}
	}
	// 7. Start with our own pg_ctl. "proxy" is created afterwards by
	// ensureDatabase, so a first start interrupted between initdb and
	// CREATE DATABASE recovers.
	if err := pgCtlStart(ctx, home, port, log); err != nil {
		return err
	}
	if err := waitReady(ctx, password, port); err != nil {
		return err
	}
	return ensureDatabase(ctx, password, port)
}

// stopLaunched stops a postmaster that a failed or cancelled start may have
// launched: pg_ctl stop -m fast -w, and if that fails, SIGINT to the pid in
// postmaster.pid when that process is ours. It does not take the start's
// ctx, which may be the very reason the start failed. settle (pg_ctl was
// killed) first gives a just-forked postmaster time to write its pid file.
// Failures are only logged: the start's own error is the one returned.
func stopLaunched(home portable.Home, log io.Writer, settle bool) {
	ctx, cancel := context.WithTimeout(context.Background(), stopTimeout)
	defer cancel()
	pidFile := filepath.Join(home.DataDir(), "postmaster.pid")
	if settle {
		deadline := time.Now().Add(pidFileSettle)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(pidFile); err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if _, err := os.Stat(pidFile); errors.Is(err, os.ErrNotExist) {
		return
	}
	err := pgCtlStop(ctx, home, log)
	if err != nil {
		var state portable.PostmasterState
		var pid int
		state, pid, err = portable.InspectPostmaster(home.DataDir())
		if err == nil && state == portable.PostmasterLive {
			err = sigintPostmaster(ctx, home, pid)
		}
	}
	if err != nil && log != nil {
		fmt.Fprintf(log, "pgembed: stop postgres after a failed start: %v\n", err)
	}
}

// serverParams are the server settings of every start.
func serverParams(home portable.Home) map[string]string {
	return map[string]string{
		"listen_addresses":           "127.0.0.1",
		"dynamic_shared_memory_type": "mmap",
		"shared_buffers":             "64MB",
		"logging_collector":          "on",
		"log_directory":              filepath.Join(home.Dir, "log"),
		"log_filename":               "postgres-%a.log",
		"log_truncate_on_rotation":   "on",
		"log_rotation_age":           "1d",
		"log_rotation_size":          "0",
	}
}

// initFresh runs initdb through the library's Start and stops the server it
// started. Its runtime dir (which the library wipes) is a directory created
// here for this call only, and removed afterwards.
func initFresh(home portable.Home, port int, password string, log io.Writer) error {
	// prepareBinaries put pg_ctl in place; without it the library would
	// download the binaries.
	if _, err := os.Stat(pgCtl(home)); err != nil {
		return fmt.Errorf("pgembed: binaries missing before initdb: %w", err)
	}
	rtDir, err := os.MkdirTemp(home.Dir, ".pg-runtime-")
	if err != nil {
		return fmt.Errorf("pgembed: create runtime dir: %w", err)
	}
	defer os.RemoveAll(rtDir)
	if log == nil {
		log = io.Discard
	}
	cfg := embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V17).
		Port(uint32(port)).
		Username("proxy").
		Password(password).
		Database("postgres").
		Encoding("UTF8").
		Locale("C").
		BinariesPath(home.PGBinDir()).
		RuntimePath(rtDir).
		DataPath(home.DataDir()).
		CachePath(rtDir).
		Logger(log).
		StartParameters(serverParams(home))
	if err := libraryStart(embeddedpostgres.NewDatabase(cfg)); err != nil {
		return fmt.Errorf("pgembed: initialise postgres: %w", err)
	}
	if err := pgCtlStop(context.Background(), home, log); err != nil {
		return fmt.Errorf("pgembed: stop postgres after initdb: %w", err)
	}
	return nil
}

// pgCtlStart runs pg_ctl start -w on the data dir with serverParams. pg_ctl
// waits up to PGCTLTIMEOUT (60 s by default), crash recovery included. When
// ctx ends first, pg_ctl gets SIGINT (SIGKILL after pgCtlCancelGrace); the
// postmaster it launched keeps running, and the caller stops it.
func pgCtlStart(ctx context.Context, home portable.Home, port int, log io.Writer) error {
	params := serverParams(home)
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// pg_ctl hands -o to /bin/sh: quote every value for it.
	opts := []string{"-p " + strconv.Itoa(port)}
	for _, k := range keys {
		opts = append(opts, "-c "+k+"="+shellQuote(params[k]))
	}
	cmd := exec.CommandContext(ctx, pgCtl(home), "start", "-w", "-D", home.DataDir(),
		"-l", filepath.Join(home.Dir, "log", "postgres-start.log"),
		"-o", strings.Join(opts, " "))
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGINT) }
	cmd.WaitDelay = pgCtlCancelGrace
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("pgembed: pg_ctl start: %w", ctx.Err())
		}
		return fmt.Errorf("pgembed: pg_ctl start: %w (see %s)", err, filepath.Join(home.Dir, "log"))
	}
	return nil
}

func shellQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// pgCtlStop runs pg_ctl stop -m fast -w on the data dir.
func pgCtlStop(ctx context.Context, home portable.Home, log io.Writer) error {
	cmd := exec.CommandContext(ctx, pgCtl(home), "stop", "-D", home.DataDir(), "-m", "fast", "-w")
	cmd.Stdout, cmd.Stderr = log, log
	return cmd.Run()
}

// waitReady waits until the "postgres" database accepts a connection.
func waitReady(ctx context.Context, password string, port int) error {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	for {
		conn, err := pgx.Connect(ctx, dsn(password, port, "postgres"))
		if err == nil {
			_ = conn.Close(context.Background())
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("pgembed: postgres not accepting connections: %w", err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// DSN is the connection string for the proxy database.
func (s *Server) DSN() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return dsn(s.password, s.port, "proxy")
}

// Port is the TCP port Postgres listens on (127.0.0.1 only).
func (s *Server) Port() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.port
}

// Alive reports whether pg_ctl status sees a running server on the data dir.
// Only pg_ctl's "no server running" (exit status 3) means dead; any other
// failure, such as pg_ctl failing to run at all, is returned as an error:
// liveness is then unknown and must not trigger a restart.
func (s *Server) Alive() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := exec.Command(pgCtl(s.home), "status", "-D", s.home.DataDir()).Run()
	if err == nil {
		return true, nil
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() == 3 {
		return false, nil
	}
	return false, fmt.Errorf("pgembed: pg_ctl status: %w", err)
}

// Restart brings the server back on the same port with the same password,
// whether it is still running or its postmaster died. It never initialises
// a data dir: one that has become empty is an error.
func (s *Server) Restart(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ns, err := startServer(ctx, s.home, s.port, s.log, false)
	if err != nil {
		return err
	}
	s.port, s.password = ns.port, ns.password
	return nil
}

// Stop shuts the server down (pg_ctl stop -m fast) and waits for it to exit.
func (s *Server) Stop() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := pgCtlStop(context.Background(), s.home, s.log); err != nil {
		return fmt.Errorf("pgembed: stop postgres: %w", err)
	}
	return nil
}

// ConnectInfo builds the DSN of an already running instance on port from the
// password in run/pg-password.
func ConnectInfo(home portable.Home, port int) (string, error) {
	password, err := readPassword(home)
	if err != nil {
		return "", err
	}
	return dsn(password, port, "proxy"), nil
}

func dsn(password string, port int, database string) string {
	return fmt.Sprintf("postgres://proxy:%s@127.0.0.1:%d/%s?sslmode=disable", password, port, database)
}

// ensureDatabase creates the proxy database if it is missing, connecting to
// the always-present "postgres" database with the stored password.
func ensureDatabase(ctx context.Context, password string, port int) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn(password, port, "postgres"))
	if err != nil {
		return fmt.Errorf("pgembed: connect to create database proxy: %w", err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var exists bool
	if err := conn.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'proxy')").Scan(&exists); err != nil {
		return fmt.Errorf("pgembed: look up database proxy: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE proxy"); err != nil {
		return fmt.Errorf("pgembed: create database proxy: %w", err)
	}
	return nil
}

func versionPath(home portable.Home) string { return filepath.Join(home.PGBinDir(), ".version") }

// prepareBinaries replaces pg/ with the embedded archive unless it already
// holds this Version. Only a pg/ that proxy created (it has .version or
// bin/pg_ctl) or an empty one is ever removed; anything else is refused. The
// archive is unpacked into a new directory beside pg/ and renamed into place,
// so pg/ is never half-written.
func prepareBinaries(home portable.Home) error {
	v, _ := os.ReadFile(versionPath(home))
	if _, err := os.Stat(pgCtl(home)); err == nil && strings.TrimSpace(string(v)) == Version {
		return nil
	}
	dir := home.PGBinDir()
	if err := checkOwnPGDir(dir); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(home.Dir, ".pg-extract-")
	if err != nil {
		return fmt.Errorf("pgembed: create extract dir: %w", err)
	}
	defer os.RemoveAll(tmp)
	if err := extract(archive, tmp); err != nil {
		return fmt.Errorf("pgembed: unpack postgres: %w", err)
	}
	if err := os.WriteFile(filepath.Join(tmp, ".version"), []byte(Version), 0o600); err != nil {
		return fmt.Errorf("pgembed: write .version: %w", err)
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		return fmt.Errorf("pgembed: chmod %s: %w", tmp, err)
	}
	if err := os.RemoveAll(dir); err != nil {
		return fmt.Errorf("pgembed: reset %s: %w", dir, err)
	}
	if err := os.Rename(tmp, dir); err != nil {
		return fmt.Errorf("pgembed: move binaries to %s: %w", dir, err)
	}
	return nil
}

// checkOwnPGDir refuses a pg/ that proxy did not create: one that is not a
// directory, or a non-empty directory with neither .version nor bin/pg_ctl.
func checkOwnPGDir(dir string) error {
	fi, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("pgembed: %w", err)
	}
	foreign := fmt.Errorf("portable: %s exists and was not created by proxy; move it away", dir)
	if !fi.IsDir() {
		return foreign
	}
	for _, mark := range []string{".version", filepath.Join("bin", "pg_ctl")} {
		if _, err := os.Lstat(filepath.Join(dir, mark)); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("pgembed: %w", err)
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("pgembed: %w", err)
	}
	if len(entries) > 0 {
		return foreign
	}
	return nil
}

// extract unpacks a .txz holding regular files, directories and symlinks
// into dst.
func extract(txz []byte, dst string) error {
	xr, err := xz.NewReader(bytes.NewReader(txz), 0)
	if err != nil {
		return err
	}
	tr := tar.NewReader(xr)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if !filepath.IsLocal(h.Name) {
			return fmt.Errorf("archive entry %q escapes the target", h.Name)
		}
		target := filepath.Join(dst, h.Name)
		if h.Typeflag != tar.TypeDir {
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			f, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, h.FileInfo().Mode().Perm())
			if err != nil {
				return err
			}
			_, err = io.Copy(f, tr)
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := os.Symlink(h.Linkname, target); err != nil {
				return err
			}
		default:
			return fmt.Errorf("archive entry %q has unsupported type %c", h.Name, h.Typeflag)
		}
	}
}

// clearPostmaster stops a live postmaster of ours and removes a stale
// postmaster.pid. Any inspection error is returned and the file is kept.
func clearPostmaster(ctx context.Context, home portable.Home, log io.Writer) error {
	state, pid, err := portable.InspectPostmaster(home.DataDir())
	if err != nil {
		return err
	}
	switch state {
	case portable.PostmasterStale:
		err := os.Remove(filepath.Join(home.DataDir(), "postmaster.pid"))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("pgembed: remove stale postmaster.pid: %w", err)
		}
	case portable.PostmasterLive:
		if err := stopPostmaster(ctx, home, pid, log); err != nil {
			return fmt.Errorf("pgembed: stop orphaned postmaster %d: %w", pid, err)
		}
	}
	return nil
}

func stopPostmaster(ctx context.Context, home portable.Home, pid int, log io.Writer) error {
	if _, err := os.Stat(pgCtl(home)); err == nil {
		cmd := exec.CommandContext(ctx, pgCtl(home), "stop", "-D", home.DataDir(), "-m", "fast", "-w")
		cmd.Stdout, cmd.Stderr = log, log
		return cmd.Run()
	}
	// pg/ has no pg_ctl (it is missing or was half removed).
	return sigintPostmaster(ctx, home, pid)
}

// sigintPostmaster does what pg_ctl stop -m fast -w does: SIGINT to pid and
// wait up to stopTimeout for postmaster.pid to go.
func sigintPostmaster(ctx context.Context, home portable.Home, pid int) error {
	if err := syscall.Kill(pid, syscall.SIGINT); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	pidFile := filepath.Join(home.DataDir(), "postmaster.pid")
	deadline := time.Now().Add(stopTimeout)
	for {
		if _, err := os.Stat(pidFile); errors.Is(err, os.ErrNotExist) {
			return nil
		}
		// Gone without removing its pid file (it died uncleanly): the file
		// is stale now, and only now may it be removed.
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			if err := os.Remove(pidFile); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove stale postmaster.pid: %w", err)
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("still running %s after SIGINT", stopTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// errPasswordWithoutData: fresh data/ next to an existing password file most
// likely means the data volume is not mounted. Initialising there would
// overwrite the only credential of the cluster that comes back on remount.
var errPasswordWithoutData = errors.New("portable: data/ is empty but run/pg-password exists — is the data volume mounted? Move run/pg-password away to initialise a new cluster")

// preparePassword creates the password for fresh data and reads it otherwise.
// It never overwrites an existing password file: fresh data with one is
// refused.
func preparePassword(home portable.Home, fresh bool) (string, error) {
	if !fresh {
		password, err := readPassword(home)
		if errors.Is(err, os.ErrNotExist) {
			return "", fmt.Errorf("pgembed: %s holds a database but %s is missing", home.DataDir(), home.PasswordPath())
		}
		return password, err
	}
	if _, err := os.Lstat(home.PasswordPath()); err == nil {
		return "", errPasswordWithoutData
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("pgembed: %w", err)
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("pgembed: generate password: %w", err)
	}
	password := hex.EncodeToString(b)
	path := home.PasswordPath()
	// Create-only: a password file never gets overwritten, even if it
	// appears after the check above.
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return "", errPasswordWithoutData
	}
	if err != nil {
		return "", fmt.Errorf("pgembed: create %s: %w", path, err)
	}
	_, err = f.Write([]byte(password))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("pgembed: write %s: %w", path, err)
	}
	return password, nil
}

func readPassword(home portable.Home) (string, error) {
	b, err := os.ReadFile(home.PasswordPath())
	if err != nil {
		return "", fmt.Errorf("pgembed: read password: %w", err)
	}
	password := strings.TrimSpace(string(b))
	if password == "" {
		return "", fmt.Errorf("pgembed: password file %s is empty", home.PasswordPath())
	}
	return password, nil
}

// choosePort returns wantPort if set, else 55432 if free, else any free port.
func choosePort(wantPort int) (int, error) {
	if wantPort != 0 {
		return wantPort, nil
	}
	if l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", defaultPort)); err == nil {
		_ = l.Close()
		return defaultPort, nil
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("pgembed: find a free port: %w", err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}
