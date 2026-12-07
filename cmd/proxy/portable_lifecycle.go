//go:build portable

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"local-proxy/internal/config"
	"local-proxy/internal/portable"
)

const (
	// defaultStartTimeout bounds the wait for serve's readiness line; the
	// hidden LP_START_TIMEOUT overrides it.
	defaultStartTimeout = 60 * time.Second
	// lifecycleStopTimeout bounds stop's wait for serve to exit, and start's
	// wait for a serve it gave up on.
	lifecycleStopTimeout = 60 * time.Second
	stopPoll             = 100 * time.Millisecond
	// startLogTail is how many lines of log/proxy.log a failed start shows.
	startLogTail = 20
	// statusQueryTimeout bounds status's call figures query.
	statusQueryTimeout = 5 * time.Second
	followPoll         = 250 * time.Millisecond
)

// fmtTimeout prints whole seconds as "60s" rather than "1m0s".
func fmtTimeout(d time.Duration) string {
	if d >= time.Second && d%time.Second == 0 {
		return fmt.Sprintf("%ds", d/time.Second)
	}
	return d.String()
}

// startTimeout is LP_START_TIMEOUT (a Go duration) or the 60 s default.
func startTimeout() (time.Duration, error) {
	v := os.Getenv("LP_START_TIMEOUT")
	if v == "" {
		return defaultStartTimeout, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("portable: LP_START_TIMEOUT=%q is not a positive duration", v)
	}
	return d, nil
}

func portableStartCmd(ctx context.Context, home portable.Home, args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("start: unexpected arguments: %v", args)
	}
	timeout, err := startTimeout()
	if err != nil {
		return err
	}
	addr, err := portableStart(ctx, home, timeout)
	if err != nil {
		return err
	}
	fmt.Printf("listening on %s\n", addr)
	return nil
}

// portableStart runs serve on home in a new session and returns the address
// it listens on once serve reports ready on its readiness pipe (fd 3). If
// serve exits first, the error carries its exit status and the tail of
// log/proxy.log; on timeout or ctx cancellation serve gets SIGTERM and start
// waits for it to exit.
func portableStart(ctx context.Context, home portable.Home, timeout time.Duration) (string, error) {
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil {
		return "", fmt.Errorf("start: lock %s: %w", home.LockPath(), err)
	}
	if !ok {
		return "", errors.New("already running")
	}
	lock.Unlock()

	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("start: locate executable: %w", err)
	}
	logf, err := openAppend(home.ProxyLog())
	if err != nil {
		return "", err
	}
	defer logf.Close()
	devNull, err := os.Open(os.DevNull)
	if err != nil {
		return "", fmt.Errorf("start: %w", err)
	}
	defer devNull.Close()
	r, w, err := os.Pipe()
	if err != nil {
		return "", fmt.Errorf("start: readiness pipe: %w", err)
	}
	defer r.Close()

	cmd := exec.Command(exe, "portable", "--home", home.Dir, "serve")
	cmd.Env = append(envWithout(os.Environ(), "LP_READY_FD"), "LP_READY_FD=3")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = devNull, logf, logf
	cmd.ExtraFiles = []*os.File{w}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	err = cmd.Start()
	w.Close() // serve holds the only write end now
	if err != nil {
		return "", fmt.Errorf("start: %w", err)
	}

	lineCh := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(r).ReadString('\n')
		lineCh <- line
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	var line string
	select {
	case line = <-lineCh:
	case <-timer.C:
		stopUnready(cmd, nil)
		return "", fmt.Errorf("not ready after %s%s", fmtTimeout(timeout), logTail(home))
	case <-ctx.Done():
		stopUnready(cmd, nil)
		return "", errors.New("start interrupted; serve stopped")
	}
	if addr, ok := strings.CutPrefix(line, "ready "); ok && strings.HasSuffix(addr, "\n") {
		if err := cmd.Process.Release(); err != nil {
			slog.Warn("start: release serve process", "error", err)
		}
		return strings.TrimSpace(addr), nil
	}
	if line != "" {
		stopUnready(cmd, nil)
		return "", fmt.Errorf("serve wrote an unexpected readiness line %q; serve stopped%s", line, logTail(home))
	}

	// The pipe closed without a ready line: serve is exiting.
	exited := waitExit(cmd)
	select {
	case err := <-exited:
		status := "exit status 0"
		if err != nil {
			status = err.Error()
		}
		return "", fmt.Errorf("serve exited before it was ready (%s)%s", status, logTail(home))
	case <-timer.C:
		stopUnready(cmd, exited)
		return "", fmt.Errorf("not ready after %s%s", fmtTimeout(timeout), logTail(home))
	case <-ctx.Done():
		stopUnready(cmd, exited)
		return "", errors.New("start interrupted; serve stopped")
	}
}

func waitExit(cmd *exec.Cmd) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- cmd.Wait() }()
	return ch
}

// stopUnready sends a serve that never became ready SIGTERM (serve stops
// what it started) and waits for it to exit. Should it outlast
// lifecycleStopTimeout, its process group is killed; a Postgres it left
// running is then cleared by the next start.
func stopUnready(cmd *exec.Cmd, exited <-chan error) {
	if exited == nil {
		exited = waitExit(cmd)
	}
	_ = cmd.Process.Signal(syscall.SIGTERM)
	t := time.NewTimer(lifecycleStopTimeout)
	defer t.Stop()
	select {
	case <-exited:
		return
	case <-t.C:
	}
	// serve leads its own session, so its pid is its process group.
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	<-exited
}

// logTail is the last startLogTail lines of log/proxy.log, as an error
// suffix.
func logTail(home portable.Home) string {
	f, err := os.Open(home.ProxyLog())
	if err != nil {
		return ""
	}
	defer f.Close()
	b, _, err := tailLines(f, startLogTail)
	if err != nil || len(b) == 0 {
		return ""
	}
	return fmt.Sprintf("\nlast lines of %s:\n%s", home.ProxyLog(), strings.TrimRight(string(b), "\n"))
}

func envWithout(env []string, name string) []string {
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if !strings.HasPrefix(kv, name+"=") {
			out = append(out, kv)
		}
	}
	return out
}

func portableStopCmd(home portable.Home, args []string) error {
	if len(args) != 0 {
		return fmt.Errorf("stop: unexpected arguments: %v", args)
	}
	if err := portableStop(home, lifecycleStopTimeout); err != nil {
		return err
	}
	fmt.Println("stopped")
	return nil
}

// portableStop sends SIGTERM to the instance's serve, only when the record
// is this home's and its pid still has the recorded start time, and waits
// for that process to exit.
func portableStop(home portable.Home, timeout time.Duration) error {
	in, err := portable.ReadInstance(home.InstancePath())
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("not running")
	}
	if err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if !in.Live(home.Dir) {
		return fmt.Errorf("stale instance record (pid %d no longer this instance); nothing signalled", in.ServePID)
	}
	if err := syscall.Kill(in.ServePID, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil // it exited between the check and the signal
		}
		return fmt.Errorf("stop: signal pid %d: %w", in.ServePID, err)
	}
	deadline := time.Now().Add(timeout)
	for sameProcess(in.ServePID, in.ServeStart) {
		if time.Now().After(deadline) {
			return fmt.Errorf("still running after %s", fmtTimeout(timeout))
		}
		time.Sleep(stopPoll)
	}
	return nil
}

// sameProcess reports whether pid still runs with the given start time. A
// zombie (exited, not yet reaped) does not count.
func sameProcess(pid int, start uint64) bool {
	st, err := portable.ProcStartTime(pid)
	if err != nil || st != start {
		return false
	}
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	i := bytes.LastIndexByte(b, ')')
	return i < 0 || !bytes.HasPrefix(b[i+1:], []byte(" Z"))
}

// Status is what 'portable status' reports. Uptime is written to JSON as a
// Go duration string ("1h2m3s"). LastCall and Calls24h are known only while
// the instance runs (null otherwise, and LastCall null with no calls yet).
type Status struct {
	Running        bool          `json:"running"`
	PID            int           `json:"pid"`
	Uptime         time.Duration `json:"uptime"`
	Listen         string        `json:"listen"`
	PGPort         int           `json:"pg_port"`
	DBUp           bool          `json:"db_up"`
	PGRestarts     int           `json:"pg_restarts"`
	EnrichRestarts int           `json:"enrich_restarts"`
	EnrichDisabled bool          `json:"enrich_disabled"`
	// EnrichDisabledReason is why serve runs no enrich child.
	EnrichDisabledReason string `json:"enrich_disabled_reason,omitempty"`
	Orphan               bool   `json:"orphan"`
	// PostmasterError is why data/postmaster.pid could not be inspected
	// (Orphan is then unknown).
	PostmasterError string     `json:"postmaster_error,omitempty"`
	DataBytes       int64      `json:"data_bytes"`
	FallbackBytes   int64      `json:"fallback_bytes"`
	LastCall        *time.Time `json:"last_call"`
	Calls24h        *int64     `json:"calls_24h"`

	// callsUnknown says why a running instance has no call figures (not
	// part of the JSON).
	callsUnknown string
}

// callFiguresQuery uses two scalar subqueries: the 24 h count prunes the
// calls partitions to the recent ones, which a FILTER over one scan of the
// whole table would not.
const callFiguresQuery = `SELECT (SELECT max(ts) FROM calls),
	(SELECT count(*) FROM calls WHERE ts > now() - interval '24 hours')`

// callFiguresFailure names why the call figures query failed: a timeout of
// qctx, or the database being unavailable.
func callFiguresFailure(qctx context.Context, err error) string {
	if errors.Is(qctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return fmt.Sprintf("query timed out after %s", fmtTimeout(statusQueryTimeout))
	}
	return "database unavailable"
}

type plainStatus Status

func (s Status) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		plainStatus
		Uptime string `json:"uptime"`
	}{plainStatus(s), s.Uptime.String()})
}

func (s *Status) UnmarshalJSON(b []byte) error {
	aux := struct {
		*plainStatus
		Uptime string `json:"uptime"`
	}{plainStatus: (*plainStatus)(s)}
	if err := json.Unmarshal(b, &aux); err != nil {
		return err
	}
	s.Uptime = 0
	if aux.Uptime != "" {
		d, err := time.ParseDuration(aux.Uptime)
		if err != nil {
			return fmt.Errorf("status uptime: %w", err)
		}
		s.Uptime = d
	}
	return nil
}

func portableStatusCmd(ctx context.Context, home portable.Home, args []string) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "print the status as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("status: unexpected arguments: %v", fs.Args())
	}
	st, err := portableStatus(ctx, home)
	if err != nil {
		return err
	}
	if *asJSON {
		b, err := json.Marshal(st)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
		return nil
	}
	printStatus(os.Stdout, st)
	return nil
}

// portableStatus reports on home without starting anything: the instance
// record and its call figures while serve runs; otherwise only what the
// files say, including a postmaster orphaned by a killed serve.
func portableStatus(ctx context.Context, home portable.Home) (Status, error) {
	var st Status
	in, err := portable.ReadInstance(home.InstancePath())
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return st, fmt.Errorf("status: %w", err)
	}
	if err == nil && in.Live(home.Dir) {
		st.Running = true
		st.PID = in.ServePID
		st.Uptime = time.Since(in.StartedAt).Round(time.Second)
		st.Listen = in.Listen
		st.PGPort = in.PGPort
		st.DBUp = in.DBUp
		st.PGRestarts = in.PGRestarts
		st.EnrichRestarts = in.EnrichRestarts
		st.EnrichDisabled = in.EnrichDisabled
		st.EnrichDisabledReason = in.EnrichDisabledReason
	} else {
		// Only a free lock makes a live postmaster an orphan: a lock holder
		// (a starting serve, or a CLI command) owns its Postgres.
		lock, ok, err := portable.TryLock(home.LockPath())
		if err != nil {
			return st, fmt.Errorf("status: lock %s: %w", home.LockPath(), err)
		}
		if ok {
			state, _, err := portable.InspectPostmaster(home.DataDir())
			lock.Unlock()
			if err != nil {
				st.PostmasterError = err.Error()
			}
			st.Orphan = err == nil && state == portable.PostmasterLive
		}
	}

	st.DataBytes, err = dirSize(home.DataDir())
	if err != nil {
		return st, fmt.Errorf("status: size of %s: %w", home.DataDir(), err)
	}
	if fi, err := os.Stat(fallbackPath(home)); err == nil {
		st.FallbackBytes = fi.Size()
	}

	switch {
	case st.Running && !st.DBUp:
		st.callsUnknown = "database down, restarting"
	case st.Running:
		qctx, cancel := context.WithTimeout(ctx, statusQueryTimeout)
		defer cancel()
		err := attachRunning(qctx, home, func(ctx context.Context, dsn string) error {
			conn, err := pgx.Connect(ctx, dsn)
			if err != nil {
				return err
			}
			defer conn.Close(ctx)
			var last *time.Time
			var n int64
			if err := conn.QueryRow(ctx, callFiguresQuery).Scan(&last, &n); err != nil {
				return err
			}
			st.LastCall, st.Calls24h = last, &n
			return nil
		})
		if err != nil {
			st.callsUnknown = callFiguresFailure(qctx, err)
			slog.Warn("status: call figures unavailable", "reason", st.callsUnknown, "error", err)
		}
	}
	return st, nil
}

// fallbackPath is config.yaml's fallback_path, or the home's default when
// it is unset or the config cannot be read. status and report share it.
func fallbackPath(home portable.Home) string {
	if p, err := config.PortableFallbackPath(home.ConfigPath(), home.FallbackPath()); err == nil {
		return p
	}
	return home.FallbackPath()
}

// dirSize sums the sizes of the regular files under dir (0 if it is
// missing). Files that vanish during the walk are skipped.
func dirSize(dir string) (int64, error) {
	var total int64
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		total += fi.Size()
		return nil
	})
	return total, err
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func printStatus(w io.Writer, st Status) {
	if st.Running {
		fmt.Fprintf(w, "running: pid %d, up %s\n", st.PID, st.Uptime)
		fmt.Fprintf(w, "listen: %s\n", st.Listen)
		db := "up"
		if !st.DBUp {
			db = "down (restarting)"
		}
		fmt.Fprintf(w, "postgres: port %d, %s, %d restarts\n", st.PGPort, db, st.PGRestarts)
		if st.EnrichDisabled && st.EnrichDisabledReason != "" {
			fmt.Fprintf(w, "enrich: disabled (%s)\n", st.EnrichDisabledReason)
		} else if st.EnrichDisabled {
			fmt.Fprintln(w, "enrich: disabled")
		} else {
			fmt.Fprintf(w, "enrich: %d restarts\n", st.EnrichRestarts)
		}
	} else {
		fmt.Fprintln(w, "stopped")
		if st.Orphan {
			fmt.Fprintln(w, "postgres: an orphaned server runs on data/ without an instance; the next start stops it cleanly")
		}
		if st.PostmasterError != "" {
			fmt.Fprintf(w, "postgres: cannot inspect data/postmaster.pid: %s\n", st.PostmasterError)
		}
	}
	fmt.Fprintf(w, "data: %s\n", humanBytes(st.DataBytes))
	if st.FallbackBytes > 0 {
		fmt.Fprintf(w, "fallback file: %s of events not in the database\n", humanBytes(st.FallbackBytes))
	}
	if st.Running {
		switch {
		case st.Calls24h == nil:
			reason := st.callsUnknown
			if reason == "" {
				reason = "database unavailable"
			}
			fmt.Fprintf(w, "last call: unknown (%s)\n", reason)
		case st.LastCall == nil:
			fmt.Fprintln(w, "last call: none")
		default:
			fmt.Fprintf(w, "last call: %s\n", st.LastCall.Local().Format(time.RFC3339))
		}
		if st.Calls24h != nil {
			fmt.Fprintf(w, "calls in 24h: %d\n", *st.Calls24h)
		}
	}
}

// portableLogs prints the last -n lines of log/proxy.log, or with
// --postgres of the most recently modified postgres-*.log, and with -f
// keeps printing what is appended until ctx ends.
func portableLogs(ctx context.Context, home portable.Home, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	follow := fs.Bool("f", false, "follow the file")
	pg := fs.Bool("postgres", false, "show the newest Postgres log instead of proxy.log")
	n := fs.Int("n", 100, "number of lines to print")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("logs: unexpected arguments: %v", fs.Args())
	}
	if *n < 0 {
		return fmt.Errorf("logs: -n %d is negative", *n)
	}
	resolve := func() (string, error) { return home.ProxyLog(), nil }
	if *pg {
		resolve = func() (string, error) { return newestPostgresLog(home) }
	}
	path, err := resolve()
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("logs: no log yet at %s", path)
	}
	if err != nil {
		return fmt.Errorf("logs: %w", err)
	}
	b, off, err := tailLines(f, *n)
	if err != nil {
		f.Close()
		return fmt.Errorf("logs: %w", err)
	}
	if _, err := out.Write(b); err != nil {
		f.Close()
		return err
	}
	if !*follow {
		return f.Close()
	}
	return followFile(ctx, resolve, path, f, off, out)
}

// postgresStartLog holds initdb/pg_ctl output from before the server's
// logging collector takes over; the collector writes postgres-<Day>.log.
const postgresStartLog = "postgres-start.log"

// newestPostgresLog is the most recently modified log/postgres-<Day>.log,
// or log/postgres-start.log while no day file exists.
func newestPostgresLog(home portable.Home) (string, error) {
	dir := filepath.Join(home.Dir, "log")
	paths, err := filepath.Glob(filepath.Join(dir, "postgres-*.log"))
	if err != nil {
		return "", err
	}
	var newest string
	var newestMod time.Time
	for _, p := range paths {
		if filepath.Base(p) == postgresStartLog {
			continue
		}
		fi, err := os.Stat(p)
		if err != nil {
			continue
		}
		if newest == "" || fi.ModTime().After(newestMod) {
			newest, newestMod = p, fi.ModTime()
		}
	}
	if newest != "" {
		return newest, nil
	}
	if start := filepath.Join(dir, postgresStartLog); fileExists(start) {
		return start, nil
	}
	return "", fmt.Errorf("logs: no Postgres log yet in %s", dir)
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// tailLines returns the last n lines of f and the file size they end at.
// A final line without a newline counts as a line.
func tailLines(f *os.File, n int) ([]byte, int64, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, 0, err
	}
	size := fi.Size()
	if n == 0 || size == 0 {
		return nil, size, nil
	}
	const block = 32 << 10
	var buf []byte
	pos := size
	for pos > 0 {
		step := min(int64(block), pos)
		pos -= step
		chunk := make([]byte, step)
		if _, err := f.ReadAt(chunk, pos); err != nil && !errors.Is(err, io.EOF) {
			return nil, 0, err
		}
		buf = append(chunk, buf...)
		// The newline ending the file closes the last line, so it is not
		// counted as a separator.
		body := buf
		if body[len(body)-1] == '\n' {
			body = body[:len(body)-1]
		}
		seen := 0
		for i := len(body) - 1; i >= 0; i-- {
			if body[i] == '\n' {
				seen++
				if seen == n {
					return buf[i+1:], size, nil
				}
			}
		}
	}
	return buf, size, nil
}

// followFile copies what is appended to f (opened at path) after off to
// out until ctx ends, and closes the files it reads. A file truncated below
// off is followed again from its start. On each poll the file is resolved
// anew; when another file is named (the next day's Postgres log), following
// moves to it, from its start.
func followFile(ctx context.Context, resolve func() (string, error), path string, f *os.File, off int64, out io.Writer) error {
	defer func() { f.Close() }()
	t := time.NewTicker(followPoll)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if p, err := resolve(); err == nil && p != path {
			if nf, err := os.Open(p); err == nil {
				// Drain what the old file got before it was left.
				if err := copyNew(f, &off, out); err != nil {
					nf.Close()
					return err
				}
				f.Close()
				f, path, off = nf, p, 0
			}
		}
		if err := copyNew(f, &off, out); err != nil {
			return err
		}
	}
}

// copyNew copies f's bytes after *off to out and advances *off; a file
// shorter than *off was truncated and is read from its start.
func copyNew(f *os.File, off *int64, out io.Writer) error {
	fi, err := f.Stat()
	if err != nil {
		return fmt.Errorf("logs: %w", err)
	}
	size := fi.Size()
	if size < *off {
		*off = 0
	}
	if size == *off {
		return nil
	}
	n, err := io.Copy(out, io.NewSectionReader(f, *off, size-*off))
	*off += n
	return err
}
