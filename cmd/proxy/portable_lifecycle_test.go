//go:build portable

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"local-proxy/internal/portable"
)

// binHome is a test home driven through the portable binary, with its own
// Postgres port (several homes may run at once in one test).
type binHome struct {
	bin    string
	home   portable.Home
	pgPort string
}

// newBinHome is newPortableHome for subprocess tests. Every process left on
// the home when the test ends is stopped, and killed as a last resort.
func newBinHome(t *testing.T, upstreamURL, provider string) *binHome {
	t.Helper()
	bin := portableBinary(t)
	home := newPortableHomeFor(t, provider, upstreamURL, "")
	h := &binHome{bin: bin, home: home, pgPort: os.Getenv("LP_PG_PORT")}
	t.Cleanup(func() {
		if len(homeProcesses(t, home.Dir)) > 0 {
			_, _ = h.run(t, nil, "stop")
		}
		killHomeProcesses(t, home.Dir)
		dumpLogs(t, home)
	})
	return h
}

// setListen rewrites the home's config.yaml with a fixed listen address.
func (h *binHome) setListen(t *testing.T, listen string) {
	t.Helper()
	path := h.home.ConfigPath()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg := strings.Replace(string(b), "listen: 127.0.0.1:0", "listen: "+listen, 1)
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
}

// run runs 'proxy portable --home <home> args...' and returns its combined
// output; err is non-nil when it exits non-zero.
func (h *binHome) run(t *testing.T, env []string, args ...string) (string, error) {
	t.Helper()
	cmd, cancel := h.command(env, args...)
	defer cancel()
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (h *binHome) command(env []string, args ...string) (*exec.Cmd, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	cmd := exec.CommandContext(ctx, h.bin, append([]string{"portable", "--home", h.home.Dir}, args...)...)
	cmd.Env = append(os.Environ(), "LP_PG_PORT="+h.pgPort)
	cmd.Env = append(cmd.Env, env...)
	return cmd, cancel
}

func (h *binHome) start(t *testing.T) string {
	t.Helper()
	out, err := h.run(t, nil, "start")
	if err != nil {
		t.Fatalf("start: %v\n%s", err, out)
	}
	return out
}

func (h *binHome) status(t *testing.T) Status {
	t.Helper()
	// stdout alone: a warning logged on stderr must not break the parse.
	cmd, cancel := h.command(nil, "status", "--json")
	defer cancel()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("status --json: %v\n%s%s", err, out, stderr.Bytes())
	}
	if stderr.Len() > 0 {
		t.Logf("status --json stderr: %s", stderr.Bytes())
	}
	var st Status
	if err := json.Unmarshal(out, &st); err != nil {
		t.Fatalf("status --json output %q: %v", out, err)
	}
	return st
}

// homeProcesses lists the pids whose command line names dir after --home
// (serve and its enrich child), plus the postmasters on dir/data.
func homeProcesses(t *testing.T, dir string) []int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	var pids []int
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid == os.Getpid() {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		if err != nil {
			continue
		}
		args := strings.Split(strings.TrimRight(string(b), "\x00"), "\x00")
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "--home" && args[i+1] == dir && !isZombie(pid) {
				pids = append(pids, pid)
				break
			}
		}
	}
	return append(pids, postmasters(t, filepath.Join(dir, "data"))...)
}

func isZombie(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	s := string(b)
	i := strings.LastIndexByte(s, ')')
	return i < 0 || strings.HasPrefix(s[i+1:], " Z")
}

// killHomeProcesses SIGKILLs every process of the home and its process
// group (never the test's own group).
func killHomeProcesses(t *testing.T, dir string) {
	t.Helper()
	own := syscall.Getpgrp()
	for _, pid := range homeProcesses(t, dir) {
		if pgid, err := syscall.Getpgid(pid); err == nil && pgid != own && pgid > 1 {
			_ = syscall.Kill(-pgid, syscall.SIGKILL)
		}
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// waitNoProcesses waits for the home to have no process left.
func waitNoProcesses(t *testing.T, dir string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		pids := homeProcesses(t, dir)
		if len(pids) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("processes still running for home %s: %v", dir, pids)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestStartStatusStopRoundTrip(t *testing.T) {
	up := newUpstream(t)
	h := newBinHome(t, up.URL, "openrouter")

	out := h.start(t)
	addr, ok := strings.CutPrefix(strings.TrimSpace(out), "listening on ")
	if !ok || addr == "" {
		t.Fatalf("start printed %q, want \"listening on <addr>\"", out)
	}
	if !readyzOK(addr) {
		t.Fatalf("/readyz on %s is not 200", addr)
	}
	in, err := portable.ReadInstance(h.home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	st := h.status(t)
	if !st.Running || st.PID != in.ServePID || st.Listen != addr || st.PGPort == 0 || !st.DBUp {
		t.Fatalf("status = %+v, want running with pid %d on %s", st, in.ServePID, addr)
	}
	if st.Orphan || st.DataBytes == 0 || st.Calls24h == nil || *st.Calls24h != 0 || st.LastCall != nil {
		t.Errorf("status = %+v, want no orphan, a data size, 0 calls and no last call", st)
	}

	human, err := h.run(t, nil, "status")
	if err != nil {
		t.Fatalf("status: %v\n%s", err, human)
	}
	for _, want := range []string{"running", strconv.Itoa(in.ServePID), addr} {
		if !strings.Contains(human, want) {
			t.Errorf("status output lacks %q:\n%s", want, human)
		}
	}

	// One proxied call shows in the call figures.
	out, err = h.run(t, nil, "keys", "issue", "--project", "p")
	if err != nil {
		t.Fatalf("keys issue: %v\n%s", err, out)
	}
	key := regexp.MustCompile(`(?m)^\s+(\S+)\s*$`).FindStringSubmatch(out)
	if key == nil {
		t.Fatalf("no key in output:\n%s", out)
	}
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/openrouter/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[],"stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+key[1])
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("proxied request = %d, want 200", resp.StatusCode)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		st = h.status(t)
		if st.Calls24h != nil && *st.Calls24h == 1 && st.LastCall != nil {
			if since := time.Since(*st.LastCall); since < 0 || since > time.Minute {
				t.Errorf("last call %s is not recent", st.LastCall)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %+v, want 1 call in 24h with a last call", st)
		}
		time.Sleep(200 * time.Millisecond)
	}

	if out, err := h.run(t, nil, "start"); err == nil || !strings.Contains(out, "already running") {
		t.Errorf("second start: err=%v, output %q, want \"already running\"", err, out)
	}

	if out, err := h.run(t, nil, "stop"); err != nil {
		t.Fatalf("stop: %v\n%s", err, out)
	}
	waitNoProcesses(t, h.home.Dir, 5*time.Second)
	if st := h.status(t); st.Running || st.Orphan {
		t.Errorf("status after stop = %+v, want stopped and no orphan", st)
	}
	if out, err := h.run(t, nil, "stop"); err == nil || !strings.Contains(out, "not running") {
		t.Errorf("stop when stopped: err=%v, output %q, want \"not running\"", err, out)
	}
}

func TestStartFailsWhenListenAddressTaken(t *testing.T) {
	up := newUpstream(t)
	listen := fmt.Sprintf("127.0.0.1:%d", freePort(t))
	a := newBinHome(t, up.URL, "openrouter")
	b := newBinHome(t, up.URL, "openrouter")
	a.setListen(t, listen)
	b.setListen(t, listen)

	if out := a.start(t); !strings.Contains(out, listen) {
		t.Fatalf("home A start printed %q, want %s", out, listen)
	}
	out, err := b.run(t, nil, "start")
	if err == nil {
		t.Fatalf("home B started on a taken address:\n%s", out)
	}
	if !strings.Contains(out, "address already in use") {
		t.Errorf("start output does not name the bind error:\n%s", out)
	}
	if !strings.Contains(out, "serve exited before it was ready (exit status 1)") {
		t.Errorf("start output does not give serve's exit status:\n%s", out)
	}
	waitNoProcesses(t, b.home.Dir, 5*time.Second)
	if st := a.status(t); !st.Running {
		t.Errorf("home A status = %+v, want running", st)
	}
}

func TestStartTimeoutLeavesNothingRunning(t *testing.T) {
	up := newUpstream(t)
	h := newBinHome(t, up.URL, "openrouter")
	out, err := h.run(t, []string{"LP_START_TIMEOUT=1ms"}, "start")
	if err == nil {
		t.Fatalf("start with a 1ms timeout succeeded:\n%s", out)
	}
	if !strings.Contains(out, "not ready after 1ms") {
		t.Errorf("start output %q, want \"not ready after 1ms\"", out)
	}
	waitNoProcesses(t, h.home.Dir, 5*time.Second)
	lock, ok, err := portable.TryLock(h.home.LockPath())
	if err != nil || !ok {
		t.Fatalf("instance lock not free: ok=%v err=%v", ok, err)
	}
	lock.Unlock()
}

// startTiming is what timedStart saw: start's output and error, how long
// it took, and when initdb began (data/ appeared) and when the postmaster
// wrote data/postmaster.pid (0 if never seen).
type startTiming struct {
	out                  string
	err                  error
	took, initdbAt, pmAt time.Duration
}

// timedStart runs start on h and samples the home's data dir meanwhile.
func timedStart(t *testing.T, h *binHome, env []string) startTiming {
	t.Helper()
	type result struct {
		out string
		err error
	}
	began := time.Now()
	done := make(chan result, 1)
	go func() {
		cmd, cancel := h.command(env, "start")
		defer cancel()
		b, err := cmd.CombinedOutput()
		done <- result{string(b), err}
	}()
	var st startTiming
	for {
		select {
		case r := <-done:
			st.out, st.err, st.took = r.out, r.err, time.Since(began)
			return st
		case <-time.After(2 * time.Millisecond):
		}
		if st.initdbAt == 0 && fileExists(h.home.DataDir()) {
			st.initdbAt = time.Since(began)
		}
		if st.pmAt == 0 && fileExists(filepath.Join(h.home.DataDir(), "postmaster.pid")) {
			st.pmAt = time.Since(began)
		}
	}
}

// TestStartTimeoutMidPostgresStartLeavesNothing times start out on a fresh
// home after initdb has begun but before serve is ready (Postgres being
// initialised, starting, or migrating). The timeout comes from a calibration
// start of another fresh home: halfway between initdb beginning and ready.
// Should an attempt miss that window (timing varies), it is retried on a
// fresh home with the timeout moved into the window.
func TestStartTimeoutMidPostgresStartLeavesNothing(t *testing.T) {
	up := newUpstream(t)
	cal := newBinHome(t, up.URL, "openrouter")
	c := timedStart(t, cal, nil)
	if c.err != nil || c.initdbAt == 0 {
		t.Fatalf("calibration start: err=%v, initdb seen at %s\n%s", c.err, c.initdbAt, c.out)
	}
	if out, err := cal.run(t, nil, "stop"); err != nil {
		t.Fatalf("calibration stop: %v\n%s", err, out)
	}
	lo, hi := c.initdbAt, c.took
	t.Logf("calibration: initdb after %s, postmaster after %s, ready after %s", c.initdbAt, c.pmAt, c.took)

	for attempt := 1; ; attempt++ {
		timeout := lo + (hi-lo)/2
		h := newBinHome(t, up.URL, "openrouter")
		r := timedStart(t, h, []string{"LP_START_TIMEOUT=" + timeout.String()})
		t.Logf("attempt %d: timeout %s; initdb after %s, postmaster after %s, start returned after %s",
			attempt, timeout, r.initdbAt, r.pmAt, r.took)
		switch {
		case r.err == nil: // ready before the timeout: aim earlier
			hi = timeout
		case r.initdbAt == 0 || r.initdbAt > timeout: // timed out before initdb: aim later
			lo = timeout
		default:
			if !strings.Contains(r.out, "not ready after "+fmtTimeout(timeout)) {
				t.Errorf("start output %q, want \"not ready after %s\"", r.out, fmtTimeout(timeout))
			}
			waitNoProcesses(t, h.home.Dir, 5*time.Second)
			lock, ok, err := portable.TryLock(h.home.LockPath())
			if err != nil || !ok {
				t.Fatalf("instance lock not free: ok=%v err=%v", ok, err)
			}
			lock.Unlock()
			if fileExists(h.home.InstancePath()) {
				t.Error("instance.json left behind")
			}
			return
		}
		if attempt == 3 {
			t.Fatalf("no attempt timed out between initdb and ready; last output:\n%s", r.out)
		}
		// A missed attempt may have left this home running: stop it.
		if r.err == nil {
			if out, err := h.run(t, nil, "stop"); err != nil {
				t.Fatalf("stop: %v\n%s", err, out)
			}
		}
	}
}

func TestStopIgnoresStaleRecordOfOtherHome(t *testing.T) {
	up := newUpstream(t)
	a := newBinHome(t, up.URL, "openrouter")
	b := newBinHome(t, up.URL, "openrouter")
	b.start(t)

	rec, err := os.ReadFile(b.home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(a.home.InstancePath(), rec, 0o600); err != nil {
		t.Fatal(err)
	}
	var in portable.Instance
	if err := json.Unmarshal(rec, &in); err != nil {
		t.Fatal(err)
	}
	out, err := a.run(t, nil, "stop")
	if err == nil {
		t.Fatalf("stop on home A with B's record succeeded:\n%s", out)
	}
	want := fmt.Sprintf("stale instance record (pid %d no longer this instance); nothing signalled", in.ServePID)
	if !strings.Contains(out, want) {
		t.Errorf("stop output %q, want %q", out, want)
	}
	time.Sleep(500 * time.Millisecond)
	if st := b.status(t); !st.Running || st.PID != in.ServePID {
		t.Errorf("home B status = %+v, want still running as pid %d", st, in.ServePID)
	}
}

func TestStopAfterServeSIGKILLThenStartRecovers(t *testing.T) {
	up := newUpstream(t)
	h := newBinHome(t, up.URL, "openrouter")
	h.start(t)
	enrichPID := waitEnrichPID(t, h.home, 0, 15*time.Second)
	in, err := portable.ReadInstance(h.home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}

	if err := syscall.Kill(in.ServePID, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for processAlive(enrichPID) && !isZombie(enrichPID) {
		if time.Now().After(deadline) {
			t.Fatalf("enrich child %d still running 2s after serve was killed", enrichPID)
		}
		time.Sleep(20 * time.Millisecond)
	}
	for processAlive(in.ServePID) && !isZombie(in.ServePID) {
		time.Sleep(20 * time.Millisecond)
	}

	st := h.status(t)
	if st.Running || !st.Orphan {
		t.Fatalf("status after SIGKILL = %+v, want not running with an orphaned postmaster", st)
	}
	if out, err := h.run(t, nil, "stop"); err == nil || !strings.Contains(out, "stale instance record") {
		t.Errorf("stop after SIGKILL: err=%v, output %q, want a stale record", err, out)
	}

	h.start(t)
	st = h.status(t)
	if !st.Running || st.Orphan || st.PID == in.ServePID {
		t.Fatalf("status after restart = %+v, want running as a new pid", st)
	}
	if pids := postmasters(t, h.home.DataDir()); len(pids) != 1 {
		t.Errorf("postmasters after restart = %v, want exactly one", pids)
	}
}

func TestStatusStoppedStartsNothing(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	if err := os.WriteFile(home.FallbackPath(), []byte("{}\n{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	st, err := portableStatus(context.Background(), home)
	if err != nil {
		t.Fatal(err)
	}
	if st.Running || st.Orphan || st.LastCall != nil || st.Calls24h != nil || st.FallbackBytes != 6 {
		t.Errorf("status = %+v, want stopped, no call figures, 6 fallback bytes", st)
	}
	if _, err := os.Stat(home.DataDir()); err == nil {
		t.Error("status created data/")
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
		t.Errorf("status started postgres: %v", pids)
	}
}

func TestStatusJSONFieldNames(t *testing.T) {
	last := time.Date(2026, 11, 17, 10, 0, 0, 0, time.UTC)
	n := int64(3)
	b, err := json.Marshal(Status{Running: true, PID: 7, Uptime: 90 * time.Second, LastCall: &last, Calls24h: &n})
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"running", "pid", "uptime", "listen", "pg_port", "db_up", "pg_restarts",
		"enrich_restarts", "enrich_disabled", "orphan", "data_bytes", "fallback_bytes", "last_call", "calls_24h"} {
		if _, ok := m[k]; !ok {
			t.Errorf("status JSON lacks %q: %s", k, b)
		}
	}
	if len(m) != 14 {
		t.Errorf("status JSON has %d fields, want 14: %s", len(m), b)
	}
	if m["uptime"] != "1m30s" {
		t.Errorf("uptime = %v, want \"1m30s\"", m["uptime"])
	}
	var back Status
	if err := json.Unmarshal(b, &back); err != nil || back.Uptime != 90*time.Second || *back.Calls24h != 3 {
		t.Errorf("round trip = %+v, %v", back, err)
	}
}

func TestStatusHumanShowsEnrichDisabled(t *testing.T) {
	var buf bytes.Buffer
	printStatus(&buf, Status{Running: true, PID: 7, Listen: "127.0.0.1:1", EnrichDisabled: true,
		EnrichDisabledReason: "enrich: config has no keyed openrouter, polzaai, or alltokens provider (auth: none providers are not enriched)"})
	if !strings.Contains(buf.String(), "enrich: disabled (enrich: config has no keyed openrouter, polzaai, or alltokens provider (auth: none providers are not enriched))\n") {
		t.Errorf("status output:\n%s", buf.String())
	}
	buf.Reset()
	printStatus(&buf, Status{Running: true, PID: 7, Listen: "127.0.0.1:1", EnrichDisabled: true})
	if !strings.Contains(buf.String(), "enrich: disabled\n") {
		t.Errorf("status output without a reason:\n%s", buf.String())
	}
}

// TestStatusShowsPostmasterInspectError: an unreadable postmaster.pid makes
// status report the error instead of failing outright.
func TestStatusShowsPostmasterInspectError(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a mode-000 file")
	}
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(home.DataDir(), 0o700); err != nil {
		t.Fatal(err)
	}
	pidFile := filepath.Join(home.DataDir(), "postmaster.pid")
	if err := os.WriteFile(pidFile, []byte("1\n"), 0o000); err != nil {
		t.Fatal(err)
	}
	st, err := portableStatus(context.Background(), home)
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if st.Running || st.Orphan || !strings.Contains(st.PostmasterError, "permission denied") {
		t.Fatalf("status = %+v, want postmaster_error naming the read failure", st)
	}
	b, err := json.Marshal(st)
	if err != nil || !strings.Contains(string(b), `"postmaster_error":`) {
		t.Fatalf("json = %s, %v", b, err)
	}
	var buf bytes.Buffer
	printStatus(&buf, st)
	if !strings.Contains(buf.String(), "postgres: cannot inspect data/postmaster.pid: ") {
		t.Errorf("status output:\n%s", buf.String())
	}
}

func writeLines(t *testing.T, path string, from, to int) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for i := from; i <= to; i++ {
		fmt.Fprintf(f, "line %d\n", i)
	}
}

func lineRange(from, to int) string {
	var b strings.Builder
	for i := from; i <= to; i++ {
		fmt.Fprintf(&b, "line %d\n", i)
	}
	return b.String()
}

func TestLogsTail(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := portableLogs(context.Background(), home, nil, &bytes.Buffer{}); err == nil {
		t.Error("logs with no proxy.log succeeded")
	}
	writeLines(t, home.ProxyLog(), 1, 5000)
	for _, tc := range []struct {
		args []string
		want string
	}{
		{nil, lineRange(4901, 5000)},
		{[]string{"-n", "3"}, lineRange(4998, 5000)},
		{[]string{"-n", "0"}, ""},
		{[]string{"-n", "9000"}, lineRange(1, 5000)},
	} {
		var out bytes.Buffer
		if err := portableLogs(context.Background(), home, tc.args, &out); err != nil {
			t.Fatalf("logs %v: %v", tc.args, err)
		}
		if out.String() != tc.want {
			t.Errorf("logs %v: got %d bytes, want %d", tc.args, out.Len(), len(tc.want))
		}
	}
}

func TestLogsPostgresShowsNewestFile(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(home.Dir, "log", "postgres-Mon.log")
	newer := filepath.Join(home.Dir, "log", "postgres-Tue.log")
	if err := os.WriteFile(old, []byte("old\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(newer, []byte("newer\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(old, past, past); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := portableLogs(context.Background(), home, []string{"--postgres"}, &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "newer\n" {
		t.Errorf("logs --postgres = %q, want the newest file", out.String())
	}
}

func TestLogsPostgresPrefersDayFileOverNewerStartLog(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := portableLogs(context.Background(), home, []string{"--postgres"}, &out); err == nil {
		t.Error("logs --postgres with no Postgres log succeeded")
	}
	start := filepath.Join(home.Dir, "log", "postgres-start.log")
	if err := os.WriteFile(start, []byte("pg_ctl output\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := portableLogs(context.Background(), home, []string{"--postgres"}, &out); err != nil || out.String() != "pg_ctl output\n" {
		t.Errorf("logs --postgres with only the start log = %q, %v", out.String(), err)
	}
	day := filepath.Join(home.Dir, "log", "postgres-Wed.log")
	if err := os.WriteFile(day, []byte("server log\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(day, past, past); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := portableLogs(context.Background(), home, []string{"--postgres"}, &out); err != nil || out.String() != "server log\n" {
		t.Errorf("logs --postgres = %q, %v; want the day file, not the newer start log", out.String(), err)
	}
}

func TestStatusCallFiguresTimeoutIsNamed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	reason := callFiguresFailure(ctx, ctx.Err())
	if !strings.Contains(reason, "timed out") {
		t.Errorf("reason for a timed-out query = %q", reason)
	}
	if r := callFiguresFailure(context.Background(), errors.New("connection refused")); r != "database unavailable" {
		t.Errorf("reason for a refused connection = %q", r)
	}
	var buf bytes.Buffer
	printStatus(&buf, Status{Running: true, DBUp: true, callsUnknown: reason})
	if !strings.Contains(buf.String(), "last call: unknown (query timed out after 5s)") {
		t.Errorf("status output:\n%s", buf.String())
	}
}

// syncBuffer is a bytes.Buffer safe for one writer and one reader.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestLogsFollow(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	writeLines(t, home.ProxyLog(), 1, 3)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out syncBuffer
	done := make(chan error, 1)
	go func() { done <- portableLogs(ctx, home, []string{"-f", "-n", "2"}, &out) }()

	waitFor := func(want string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for out.String() != want {
			if time.Now().After(deadline) {
				t.Fatalf("followed output %q, want %q", out.String(), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitFor(lineRange(2, 3))
	writeLines(t, home.ProxyLog(), 4, 6)
	waitFor(lineRange(2, 6))
	// Truncated in place: following starts over from the beginning.
	if err := os.Truncate(home.ProxyLog(), 0); err != nil {
		t.Fatal(err)
	}
	time.Sleep(600 * time.Millisecond)
	writeLines(t, home.ProxyLog(), 1, 1)
	waitFor(lineRange(2, 6) + lineRange(1, 1))

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("logs -f returned %v after cancel", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("logs -f did not return after cancel")
	}
}

func TestLogsPostgresFollowMovesToNextDayFile(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	mon := filepath.Join(home.Dir, "log", "postgres-Mon.log")
	if err := os.WriteFile(mon, []byte("mon 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(mon, past, past); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out syncBuffer
	done := make(chan error, 1)
	go func() { done <- portableLogs(ctx, home, []string{"--postgres", "-f"}, &out) }()
	waitOut := func(want string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for out.String() != want {
			if time.Now().After(deadline) {
				t.Fatalf("followed output %q, want %q", out.String(), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitOut("mon 1\n")
	if err := os.WriteFile(filepath.Join(home.Dir, "log", "postgres-Tue.log"), []byte("tue 1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitOut("mon 1\ntue 1\n")
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("logs -f returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("logs -f did not return after cancel")
	}
}

func TestPortableDispatcherLifecycleCommandsAvailable(t *testing.T) {
	for _, cmd := range []string{"start", "stop", "status", "logs"} {
		err := runPortableCmd(context.Background(), []string{"--home", t.TempDir(), cmd, "--bogus-flag"})
		if err != nil && strings.Contains(err.Error(), "not available yet") {
			t.Errorf("%s: still a stub: %v", cmd, err)
		}
	}
}
