//go:build portable

package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"local-proxy/internal/portable"
	"local-proxy/internal/portable/pgembed"
)

const testKeyEnv = "LP_TEST_OPENROUTER_KEY"

// TestMain lets the test binary stand in for the proxy binary: portable
// serve re-executes os.Executable() as its enrich child, and one test needs
// a helper process that holds the instance lock.
func TestMain(m *testing.M) {
	switch {
	case os.Getenv("LP_PORTABLE_CHILD") == "enrich":
		if err := run(context.Background(), os.Args[1:]); err != nil {
			fmt.Fprintf(os.Stderr, "proxy: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	case os.Getenv("LP_TEST_HELPER") == "holdlock":
		holdLockHelper()
		os.Exit(0)
	}
	code := m.Run()
	if binDir != "" {
		os.RemoveAll(binDir) // the binary portableBinary built once
	}
	os.Exit(code)
}

// holdLockHelper takes the instance lock of LP_TEST_HOME, says "locked",
// writes a Live instance.json pointing at LP_TEST_PGPORT one second later,
// says "written", and holds the lock until stdin closes.
func holdLockHelper() {
	home := portable.Home{Dir: os.Getenv("LP_TEST_HOME")}
	port, _ := strconv.Atoi(os.Getenv("LP_TEST_PGPORT"))
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil || !ok {
		fmt.Fprintf(os.Stderr, "helper: lock: ok=%v err=%v\n", ok, err)
		os.Exit(2)
	}
	defer lock.Unlock()
	fmt.Println("locked")
	time.Sleep(time.Second)
	start, err := portable.ProcStartTime(os.Getpid())
	if err != nil {
		os.Exit(3)
	}
	if err := portable.WriteInstance(home.InstancePath(), portable.Instance{
		Home: home.Dir, ServePID: os.Getpid(), ServeStart: start, PGPort: port, DBUp: true,
	}); err != nil {
		os.Exit(4)
	}
	fmt.Println("written")
	_, _ = io.Copy(io.Discard, os.Stdin)
}

// freePort returns a free loopback port that is neither the default embedded
// port nor the controller's test database.
func freePort(t *testing.T) int {
	t.Helper()
	for {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := l.Addr().(*net.TCPAddr).Port
		l.Close()
		if port != 55432 && port != 55439 {
			return port
		}
	}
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

func processAlive(pid int) bool {
	return pid > 0 && syscall.Kill(pid, 0) == nil
}

// upstreamStub answers every request with a chat completion and records the
// Authorization header it saw last.
type upstreamStub struct {
	*httptest.Server
	mu   sync.Mutex
	auth string
}

func (u *upstreamStub) lastAuth() string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.auth
}

func newUpstream(t *testing.T) *upstreamStub {
	t.Helper()
	u := &upstreamStub{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.auth = r.Header.Get("Authorization")
		u.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"gen-1","choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	}))
	t.Cleanup(u.Close)
	return u
}

// newPortableHome creates a home with a config.yaml naming one provider (an
// "openrouter" at upstreamURL, so the enrich child has an adapter and stays
// up) and a 0600 .env holding its key. Postgres gets a free port, and every
// postmaster on the home is killed when the test ends.
func newPortableHome(t *testing.T, upstreamURL string, envExtra string) portable.Home {
	t.Helper()
	return newPortableHomeFor(t, "openrouter", upstreamURL, envExtra)
}

// newPortableHomeFor is newPortableHome with the provider named provider.
func newPortableHomeFor(t *testing.T, provider, upstreamURL, envExtra string) portable.Home {
	t.Helper()
	t.Setenv("TMPDIR", t.TempDir())
	t.Setenv("LP_PG_PORT", strconv.Itoa(freePort(t)))
	if v, ok := os.LookupEnv("DATABASE_URL"); ok {
		os.Unsetenv("DATABASE_URL")
		t.Cleanup(func() { os.Setenv("DATABASE_URL", v) })
	}
	t.Cleanup(func() { os.Unsetenv(testKeyEnv) })
	dir := t.TempDir()
	cfg := fmt.Sprintf("listen: 127.0.0.1:0\nproviders:\n  - name: %s\n    base_url: %s\n    key_env: %s\n", provider, upstreamURL, testKeyEnv)
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	env := testKeyEnv + "=real-upstream-key\n" + envExtra
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte(env), 0o600); err != nil {
		t.Fatal(err)
	}
	home, err := portable.OpenHome(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, pid := range postmasters(t, home.DataDir()) {
			_ = syscall.Kill(pid, syscall.SIGQUIT)
		}
		deadline := time.Now().Add(30 * time.Second)
		for len(postmasters(t, home.DataDir())) > 0 && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
	})
	return home
}

// dumpLogs prints the home's logs when a test failed.
func dumpLogs(t *testing.T, home portable.Home) {
	t.Helper()
	if !t.Failed() {
		return
	}
	files, _ := filepath.Glob(filepath.Join(home.Dir, "log", "*"))
	for _, f := range files {
		b, _ := os.ReadFile(f)
		t.Logf("==== %s ====\n%s", f, b)
	}
}

type runningServe struct {
	home   portable.Home
	addr   string
	cancel context.CancelFunc
	errCh  chan error
}

// stop cancels serve and waits for it to return.
func (s *runningServe) stop(t *testing.T) error {
	t.Helper()
	s.cancel()
	select {
	case err := <-s.errCh:
		s.errCh <- err // keep it for a second stop call
		return err
	case <-time.After(45 * time.Second):
		t.Fatal("portableServe did not return within 45s of cancel")
		return nil
	}
}

// startServe runs portableServe in a goroutine with readiness reported
// through a real pipe, as start will do, and waits for the ready line.
func startServe(t *testing.T, home portable.Home) *runningServe {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	// portableServe takes ownership of a duplicate of the write end.
	fd, err := syscall.Dup(int(w.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	t.Setenv("LP_READY_FD", strconv.Itoa(fd))

	ctx, cancel := context.WithCancel(context.Background())
	s := &runningServe{home: home, cancel: cancel, errCh: make(chan error, 1)}
	go func() { s.errCh <- portableServe(ctx, home) }()
	t.Cleanup(func() {
		_ = s.stop(t)
		r.Close()
		dumpLogs(t, home)
	})

	lineCh := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(r).ReadString('\n')
		lineCh <- line
	}()
	select {
	case line := <-lineCh:
		addr, ok := strings.CutPrefix(strings.TrimSpace(line), "ready ")
		if !ok {
			t.Fatalf("readiness line = %q, want \"ready <addr>\"", line)
		}
		s.addr = addr
	case err := <-s.errCh:
		s.errCh <- err
		t.Fatalf("portableServe returned before ready: %v", err)
	case <-time.After(90 * time.Second):
		t.Fatal("no readiness line within 90s")
	}
	return s
}

func readyzOK(addr string) bool {
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get("http://" + addr + "/readyz")
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

// waitEnrichPID waits for instance.json to name a running enrich child other
// than not.
func waitEnrichPID(t *testing.T, home portable.Home, not int, within time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		in, err := portable.ReadInstance(home.InstancePath())
		if err == nil && in.EnrichPID != 0 && in.EnrichPID != not && processAlive(in.EnrichPID) {
			return in.EnrichPID
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("no new running enrich child in instance.json within %s", within)
	return 0
}

func TestPortableServeServesAndStopsCleanly(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	s := startServe(t, home)

	if !readyzOK(s.addr) {
		t.Fatalf("GET /readyz on %s is not 200", s.addr)
	}
	in, err := portable.ReadInstance(home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	if !in.Live(home.Dir) {
		t.Fatalf("instance.json is not Live: %+v", in)
	}
	if in.Listen != s.addr || in.PGPort == 0 || !in.DBUp {
		t.Errorf("instance = %+v, want listen %s, a Postgres port and db up", in, s.addr)
	}
	enrichPID := waitEnrichPID(t, home, 0, 15*time.Second)

	if err := s.stop(t); err != nil {
		t.Fatalf("portableServe returned %v after cancel", err)
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
		t.Errorf("postmasters still running for the data dir: %v", pids)
	}
	if processAlive(enrichPID) {
		t.Errorf("enrich child %d still running", enrichPID)
	}
	if _, err := os.Stat(home.InstancePath()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("instance.json still present (stat err %v)", err)
	}
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil || !ok {
		t.Fatalf("instance lock not released: ok=%v err=%v", ok, err)
	}
	lock.Unlock()
}

func TestPortableServeRefusesSecondInstance(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil || !ok {
		t.Fatalf("TryLock: ok=%v err=%v", ok, err)
	}
	defer lock.Unlock()
	err = portableServe(context.Background(), home)
	if err == nil || !strings.Contains(err.Error(), "another instance is running on this home") {
		t.Fatalf("portableServe with the lock held = %v", err)
	}
}

func TestPortableServeRefusesDatabaseURL(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "DATABASE_URL=postgres://elsewhere/db\n")
	err := portableServe(context.Background(), home)
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("portableServe = %v, want a DATABASE_URL refusal", err)
	}
	if _, err := os.Stat(home.DataDir()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("data/ was created before the refusal (stat err %v)", err)
	}
}

func TestWithDatabaseStartsTemporaryPostgres(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	calls := 0
	err := withDatabase(context.Background(), home, func(ctx context.Context, dsn string) error {
		calls++
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return err
		}
		defer conn.Close(ctx)
		// Migrations ran: the keys table exists.
		var n int
		return conn.QueryRow(ctx, "SELECT count(*) FROM api_keys").Scan(&n)
	})
	if err != nil {
		t.Fatalf("withDatabase: %v", err)
	}
	if calls != 1 {
		t.Fatalf("fn ran %d times, want 1", calls)
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
		t.Errorf("postmaster still running after withDatabase: %v", pids)
	}
	lock, ok, err := portable.TryLock(home.LockPath())
	if err != nil || !ok {
		t.Fatalf("lock not released: ok=%v err=%v", ok, err)
	}
	lock.Unlock()
}

func TestWithDatabaseWaitsForStartingInstance(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	srv, err := pgembed.Start(context.Background(), home, freePort(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()

	helper := exec.Command(os.Args[0])
	helper.Env = append(os.Environ(), "LP_TEST_HELPER=holdlock",
		"LP_TEST_HOME="+home.Dir, "LP_TEST_PGPORT="+strconv.Itoa(srv.Port()))
	stdin, err := helper.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := helper.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	helper.Stderr = os.Stderr
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stdin.Close()
		done := make(chan struct{})
		go func() { helper.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			helper.Process.Kill()
			<-done
		}
	})
	out := bufio.NewReader(stdout)
	if line, err := out.ReadString('\n'); err != nil || strings.TrimSpace(line) != "locked" {
		t.Fatalf("helper: %q, %v", line, err)
	}

	var maxPostmasters atomic.Int32
	sampleCtx, stopSampling := context.WithCancel(context.Background())
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for sampleCtx.Err() == nil {
			if n := int32(len(postmasters(t, home.DataDir()))); n > maxPostmasters.Load() {
				maxPostmasters.Store(n)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	began := time.Now()
	var calls int
	var gotDSN string
	err = withDatabase(context.Background(), home, func(ctx context.Context, dsn string) error {
		calls++
		gotDSN = dsn
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			return err
		}
		return conn.Close(ctx)
	})
	stopSampling()
	<-sampled
	if err != nil {
		t.Fatalf("withDatabase: %v", err)
	}
	if calls != 1 {
		t.Fatalf("fn ran %d times, want 1", calls)
	}
	if !strings.Contains(gotDSN, fmt.Sprintf("127.0.0.1:%d/", srv.Port())) {
		t.Errorf("dsn %q does not point at the running instance's port %d", gotDSN, srv.Port())
	}
	if waited := time.Since(began); waited < 500*time.Millisecond {
		t.Errorf("fn ran after %s, before the instance record was written", waited)
	}
	if n := maxPostmasters.Load(); n != 1 {
		t.Errorf("saw %d postmasters for the data dir at once, want exactly 1", n)
	}
}

// captureStdout runs fn with os.Stdout redirected and returns what it wrote.
func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	orig := os.Stdout
	os.Stdout = w
	outCh := make(chan string, 1)
	go func() {
		b, _ := io.ReadAll(r)
		outCh <- string(b)
	}()
	ferr := fn()
	os.Stdout = orig
	w.Close()
	out := <-outCh
	r.Close()
	return out, ferr
}

func TestPortableKeysIssueThroughRunningInstance(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	s := startServe(t, home)

	out, err := captureStdout(t, func() error {
		return runPortableCmd(context.Background(), []string{"--home", home.Dir, "keys", "issue", "--project", "p"})
	})
	if err != nil {
		t.Fatalf("portable keys issue: %v\n%s", err, out)
	}
	key := regexp.MustCompile(`(?m)^\s+(\S+)\s*$`).FindStringSubmatch(out)
	if key == nil {
		t.Fatalf("no key in output:\n%s", out)
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 1 {
		t.Errorf("postmasters for the data dir = %v, want only the serving one", pids)
	}

	req, err := http.NewRequest(http.MethodPost, "http://"+s.addr+"/openrouter/v1/chat/completions",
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
		t.Fatalf("proxied request with the issued key = %d, want 200", resp.StatusCode)
	}
	if got := up.lastAuth(); got != "Bearer real-upstream-key" {
		t.Errorf("upstream saw Authorization %q, want the provider key from .env", got)
	}
}

func TestEnrichChildRestartedProxyStaysUp(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	s := startServe(t, home)
	old := waitEnrichPID(t, home, 0, 15*time.Second)

	if err := syscall.Kill(old, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	probeCtx, stopProbe := context.WithCancel(context.Background())
	var failures atomic.Int32
	probed := make(chan struct{})
	go func() {
		defer close(probed)
		for probeCtx.Err() == nil {
			if !readyzOK(s.addr) {
				failures.Add(1)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	waitEnrichPID(t, home, old, 3*time.Second)
	stopProbe()
	<-probed
	if n := failures.Load(); n != 0 {
		t.Errorf("/readyz was not 200 %d times while the enrich child restarted", n)
	}
	in, err := portable.ReadInstance(home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	if in.EnrichRestarts < 1 {
		t.Errorf("EnrichRestarts = %d, want at least 1", in.EnrichRestarts)
	}
}

func TestPortableServeRestartsDeadPostgres(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	s := startServe(t, home)
	pids := postmasters(t, home.DataDir())
	if len(pids) != 1 {
		t.Fatalf("postmasters = %v, want 1", pids)
	}
	before, err := portable.ReadInstance(home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pids[0], syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		in, err := portable.ReadInstance(home.InstancePath())
		if err == nil && in.PGRestarts == 1 && in.DBUp && readyzOK(s.addr) {
			if in.PGPort != before.PGPort {
				t.Errorf("Postgres came back on port %d, want the same port %d", in.PGPort, before.PGPort)
			}
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatal("Postgres was not restarted within 30s")
}

func TestPortableRejectsUnsafeHome(t *testing.T) {
	for bad, name := range map[string]string{
		`a"b`: "double quote", "a$b": "dollar sign", "a`b": "backtick",
		`a\b`: "backslash", "a\nb": "newline", `a"$b`: "double quote and dollar sign",
	} {
		dir := filepath.Join(t.TempDir(), bad)
		err := runPortableCmd(context.Background(), []string{"--home", dir, "serve"})
		if err == nil {
			t.Errorf("home %q accepted", dir)
			continue
		}
		if !strings.Contains(err.Error(), "contains a "+name+",") {
			t.Errorf("home %q: error %q does not name the %s", dir, err, name)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("home %q was created before the refusal", dir)
		}
	}
}

func TestPortableDispatcherUnknownCommand(t *testing.T) {
	if err := runPortableCmd(context.Background(), []string{"--home", t.TempDir(), "bogus"}); err == nil {
		t.Error("unknown command accepted")
	}
}

// waitProcess waits for cmd in the background; done is closed once it has
// exited, after which *err holds Wait's result.
func waitProcess(cmd *exec.Cmd) (done <-chan struct{}, err *error) {
	ch := make(chan struct{})
	err = new(error)
	go func() {
		*err = cmd.Wait()
		close(ch)
	}()
	return ch, err
}

// TestPortableBinaryStopsEverythingOnSIGTERM drives the real binary as start
// will: readiness on fd 3, then SIGTERM.
func TestPortableBinaryStopsEverythingOnSIGTERM(t *testing.T) {
	bin := portableBinary(t)
	up := newUpstream(t)
	home := newPortableHome(t, up.URL, "")
	defer dumpLogs(t, home)

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	cmd := exec.Command(bin, "portable", "--home", home.Dir, "serve")
	cmd.Env = append(os.Environ(), "LP_READY_FD=3")
	cmd.ExtraFiles = []*os.File{w}
	logf, err := openAppend(home.ProxyLog())
	if err != nil {
		t.Fatal(err)
	}
	defer logf.Close()
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	w.Close()
	exited, waitErr := waitProcess(cmd)
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
		}
	})

	lineCh := make(chan string, 1)
	go func() {
		// The whole stream: the enrich child must not hold the pipe open.
		b, _ := io.ReadAll(r)
		lineCh <- string(b)
	}()
	var addr string
	select {
	case got := <-lineCh:
		var ok bool
		if addr, ok = strings.CutPrefix(strings.TrimSpace(got), "ready "); !ok {
			t.Fatalf("readiness pipe carried %q", got)
		}
	case <-exited:
		t.Fatalf("serve exited before ready: %v", *waitErr)
	case <-time.After(90 * time.Second):
		t.Fatal("no readiness (or the pipe stayed open) within 90s")
	}
	if !readyzOK(addr) {
		t.Fatalf("/readyz on %s is not 200", addr)
	}
	enrichPID := waitEnrichPID(t, home, 0, 15*time.Second)

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
		if *waitErr != nil {
			t.Fatalf("serve exited with %v after SIGTERM", *waitErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("serve did not exit within 30s of SIGTERM")
	}
	if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
		t.Errorf("postmasters still running: %v", pids)
	}
	if processAlive(enrichPID) {
		t.Errorf("enrich child %d still running", enrichPID)
	}
	if _, err := os.Stat(home.InstancePath()); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("instance.json still present (stat err %v)", err)
	}
}

var (
	binOnce sync.Once
	binDir  string
	binPath string
	binErr  error
)

// portableBinary builds the portable binary once per test run.
func portableBinary(t *testing.T) string {
	t.Helper()
	binOnce.Do(func() {
		binDir, binErr = os.MkdirTemp("", "portable-bin-")
		if binErr != nil {
			return
		}
		binPath = filepath.Join(binDir, "proxy")
		out, err := exec.Command("go", "build", "-tags", "portable", "-o", binPath, ".").CombinedOutput()
		if err != nil {
			binErr = fmt.Errorf("go build: %v\n%s", err, out)
		}
	})
	if binErr != nil {
		t.Fatal(binErr)
	}
	return binPath
}

// TestPortableBinarySIGTERMDuringStartupLeavesNothing sends SIGTERM while a
// fresh home is still coming up (initdb running, or the postmaster up but
// the proxy not yet ready): nothing may survive and the lock must be free.
func TestPortableBinarySIGTERMDuringStartupLeavesNothing(t *testing.T) {
	bin := portableBinary(t)
	for _, tc := range []struct {
		name string
		// reached reports whether startup got far enough to signal.
		reached func(t *testing.T, home portable.Home) bool
	}{
		{"initdb", func(t *testing.T, home portable.Home) bool {
			_, err := os.Stat(home.DataDir())
			return err == nil
		}},
		{"postmaster", func(t *testing.T, home portable.Home) bool {
			return len(postmasters(t, home.DataDir())) > 0
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newUpstream(t)
			home := newPortableHome(t, up.URL, "")
			defer dumpLogs(t, home)

			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			cmd := exec.Command(bin, "portable", "--home", home.Dir, "serve")
			cmd.Env = append(os.Environ(), "LP_READY_FD=3")
			cmd.ExtraFiles = []*os.File{w}
			logf, err := openAppend(home.ProxyLog())
			if err != nil {
				t.Fatal(err)
			}
			defer logf.Close()
			cmd.Stdout, cmd.Stderr = logf, logf
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			w.Close()
			exited, _ := waitProcess(cmd)
			t.Cleanup(func() {
				_ = cmd.Process.Kill()
				select {
				case <-exited:
				case <-time.After(10 * time.Second):
				}
			})
			readyCh := make(chan string, 1)
			go func() {
				b, _ := io.ReadAll(r)
				readyCh <- string(b)
			}()

			deadline := time.Now().Add(60 * time.Second)
			for !tc.reached(t, home) {
				if time.Now().After(deadline) {
					t.Fatal("startup never reached the point to signal")
				}
				time.Sleep(5 * time.Millisecond)
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			select {
			case <-exited:
			case <-time.After(60 * time.Second):
				t.Fatal("serve did not exit within 60s of SIGTERM during startup")
			}
			if got := <-readyCh; got != "" {
				t.Logf("serve became ready before the signal landed (%q); cleanup is checked anyway", got)
			}
			if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
				t.Errorf("postmasters left running: %v", pids)
			}
			lock, ok, err := portable.TryLock(home.LockPath())
			if err != nil || !ok {
				t.Fatalf("instance lock not free: ok=%v err=%v", ok, err)
			}
			lock.Unlock()
			if _, err := os.Stat(home.InstancePath()); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("instance.json left behind (stat err %v)", err)
			}
		})
	}
}

// TestPortableServeWithoutEnrichableProviderSkipsEnrich: with no provider
// the enrich worker can serve, serve runs no enrich child (it would only
// crash-loop) and records that enrichment is disabled.
func TestPortableServeWithoutEnrichableProviderSkipsEnrich(t *testing.T) {
	up := newUpstream(t)
	home := newPortableHomeFor(t, "stub", up.URL, "")
	s := startServe(t, home)
	if !readyzOK(s.addr) {
		t.Fatalf("/readyz on %s is not 200", s.addr)
	}
	time.Sleep(2 * time.Second) // a supervised child would have started and failed by now
	in, err := portable.ReadInstance(home.InstancePath())
	if err != nil {
		t.Fatal(err)
	}
	if !in.EnrichDisabled || in.EnrichPID != 0 || in.EnrichRestarts != 0 {
		t.Fatalf("instance = %+v, want enrich disabled with no pid and no restarts", in)
	}
	if want := "enrich: config has no keyed openrouter, polzaai, or alltokens provider (auth: none providers are not enriched)"; in.EnrichDisabledReason != want {
		t.Fatalf("enrich_disabled_reason = %q, want %q", in.EnrichDisabledReason, want)
	}
}

// fakeWatched is a Postgres for watchPostgres whose liveness check returns
// alive, err and which counts restarts.
type fakeWatched struct {
	alive    bool
	err      error
	checks   atomic.Int32
	restarts atomic.Int32
}

func (f *fakeWatched) Alive() (bool, error) { f.checks.Add(1); return f.alive, f.err }
func (f *fakeWatched) Restart(context.Context) error {
	f.restarts.Add(1)
	f.alive, f.err = true, nil
	return nil
}
func (f *fakeWatched) Port() int { return 1 }

// TestWatchPostgresSkipsUnknownLiveness: a liveness check that fails to run
// (fork EAGAIN, EMFILE, ENOMEM...) never restarts a Postgres that may be
// healthy; only a server known to be down is restarted.
func TestWatchPostgresSkipsUnknownLiveness(t *testing.T) {
	home, err := portable.OpenHome(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state, err := newInstanceState(home, 1, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	run := func(f *fakeWatched) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { watchPostgres(ctx, f, state, time.Millisecond); close(done) }()
		deadline := time.Now().Add(5 * time.Second)
		for f.checks.Load() < 20 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		cancel()
		<-done
	}

	unknown := &fakeWatched{err: errors.New("fork/exec pg_ctl: resource temporarily unavailable")}
	run(unknown)
	if unknown.checks.Load() < 20 || unknown.restarts.Load() != 0 {
		t.Fatalf("unknown liveness: %d checks, %d restarts; want restarts 0", unknown.checks.Load(), unknown.restarts.Load())
	}
	dead := &fakeWatched{}
	run(dead)
	if dead.restarts.Load() != 1 {
		t.Fatalf("dead postgres: %d restarts, want 1", dead.restarts.Load())
	}
}

// TestPortableAttachRefusesConfigDatabaseURL: a database_url in config.yaml
// makes keys and dump refuse before data/ is created or a postmaster starts.
func TestPortableAttachRefusesConfigDatabaseURL(t *testing.T) {
	cases := map[string]func(ctx context.Context, home portable.Home) error{
		"keys": func(ctx context.Context, home portable.Home) error {
			return portableKeys(ctx, home, []string{"issue", "--project", "x"})
		},
		"dump": func(ctx context.Context, home portable.Home) error {
			return portableDump(ctx, home, []string{"--out", filepath.Join(t.TempDir(), "d.tar.gz")})
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			up := newUpstream(t)
			home := newPortableHome(t, up.URL, "")
			cfg, err := os.ReadFile(home.ConfigPath())
			if err != nil {
				t.Fatal(err)
			}
			cfg = append(cfg, "database_url: postgres://elsewhere/db\n"...)
			if err := os.WriteFile(home.ConfigPath(), cfg, 0o600); err != nil {
				t.Fatal(err)
			}
			err = run(context.Background(), home)
			if err == nil || !strings.Contains(err.Error(), "database_url must not be set in portable mode") {
				t.Fatalf("%s = %v, want a database_url refusal", name, err)
			}
			if _, err := os.Stat(home.DataDir()); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("data/ was created before the refusal (stat err %v)", err)
			}
			if pids := postmasters(t, home.DataDir()); len(pids) != 0 {
				t.Errorf("postmaster started: %v", pids)
			}
		})
	}
}
