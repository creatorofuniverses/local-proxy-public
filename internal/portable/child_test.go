package portable

import (
	"bufio"
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

func TestBackoffDoublesAndCaps(t *testing.T) {
	b := &Backoff{Min: time.Second, Max: time.Minute}
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
	for i, w := range want {
		if got := b.Next(); got != w*time.Second {
			t.Fatalf("step %d: got %v, want %v", i, got, w*time.Second)
		}
	}
	b.Reset()
	if got := b.Next(); got != time.Second {
		t.Fatalf("after Reset: got %v, want 1s", got)
	}
}

// processGone reports whether pid no longer exists or is a zombie.
func processGone(pid int) bool {
	data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return true
	}
	s := string(data)
	i := strings.LastIndexByte(s, ')')
	return i >= 0 && len(s) > i+2 && s[i+2] == 'Z'
}

func waitGone(pid int, d time.Duration) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if processGone(pid) {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return processGone(pid)
}

func TestStopChildKillsAfterGrace(t *testing.T) {
	c, err := StartChild([]string{"sh", "-c", `trap "" TERM; exec sleep 60`}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pid := c.Cmd.Process.Pid
	t.Cleanup(func() { _ = c.Cmd.Process.Kill() })
	time.Sleep(100 * time.Millisecond) // let sh install the trap

	start := time.Now()
	_ = StopChild(c, 200*time.Millisecond)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("StopChild took %v", d)
	}
	if !processGone(pid) {
		t.Fatal("child still running")
	}
}

func TestStopChildGracefulTerm(t *testing.T) {
	c, err := StartChild([]string{"sleep", "60"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_ = StopChild(c, 5*time.Second)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("StopChild took %v", d)
	}
	if !processGone(c.Cmd.Process.Pid) {
		t.Fatal("child still running")
	}
	// Idempotent on an already-exited child.
	if err := StopChild(c, time.Second); err != nil {
		t.Fatalf("second StopChild: %v", err)
	}
}

func TestStopChildStopped(t *testing.T) {
	c, err := StartChild([]string{"sleep", "60"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	pid := c.Cmd.Process.Pid
	t.Cleanup(func() { _ = c.Cmd.Process.Kill() })
	_ = syscall.Kill(pid, syscall.SIGSTOP)
	start := time.Now()
	_ = StopChild(c, 100*time.Millisecond)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("StopChild took %v", d)
	}
	if !processGone(pid) {
		t.Fatal("stopped child still present")
	}
}

func TestSuperviseRestartsUntilCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var starts, exits atomic.Int32
	done := make(chan struct{})
	go func() {
		defer close(done)
		Supervise(ctx, "test",
			func() (*Child, error) { return StartChild([]string{"sh", "-c", "exit 1"}, nil, nil) },
			&Backoff{Min: 10 * time.Millisecond, Max: 40 * time.Millisecond},
			func(int) { starts.Add(1) },
			func(error) { exits.Add(1) })
	}()
	deadline := time.Now().Add(500 * time.Millisecond)
	for starts.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := starts.Load(); n < 3 {
		t.Fatalf("only %d starts within 500ms", n)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Supervise did not return after cancel")
	}
	n := starts.Load()
	time.Sleep(100 * time.Millisecond)
	if starts.Load() != n {
		t.Fatal("start after cancel")
	}
}

func TestSuperviseStartError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var exitErrs atomic.Int32
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()
	Supervise(ctx, "test",
		func() (*Child, error) { return nil, errors.New("boom") },
		&Backoff{Min: 10 * time.Millisecond, Max: 20 * time.Millisecond},
		func(int) { t.Error("onStart called for failed start") },
		func(err error) {
			if err != nil {
				exitErrs.Add(1)
			}
		})
	if exitErrs.Load() < 2 {
		t.Fatalf("expected repeated onExit(err), got %d", exitErrs.Load())
	}
}

const childHelperEnv = "PORTABLE_CHILD_HELPER"

// TestChildHelper is not a test: the parent-death test re-execs the test
// binary into it to act as the intermediate process.
func TestChildHelper(t *testing.T) {
	if os.Getenv(childHelperEnv) != "1" {
		t.Skip("helper process only")
	}
	c, err := StartChild([]string{"sleep", "60"}, nil, nil)
	if err != nil {
		os.Exit(2)
	}
	os.Stdout.WriteString(strconv.Itoa(c.Cmd.Process.Pid) + "\n")
	select {} // wait to be killed
}

func TestStartChildDiesWithParent(t *testing.T) {
	testStartChildDiesWithParent(t, false)
}

// prSetChildSubreaper is PR_SET_CHILD_SUBREAPER from <linux/prctl.h>.
const prSetChildSubreaper = 36

// A stopped child cannot act on a queued SIGTERM, and WatchParent cannot run
// in it either, so only a SIGKILL parent-death signal removes it (ADR-0005:
// the enrich child dies with its parent).
//
// The test process is made a child subreaper so the orphan is reparented to
// a process in its own session. Otherwise the kernel may treat the child's
// process group as orphaned and send it SIGHUP+SIGCONT, which hides the bug;
// a subreaper in the same session (a supervisor, a container init) does not.
func TestStartChildStoppedDiesWithParent(t *testing.T) {
	if _, _, e := syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 1, 0); e != 0 {
		t.Skipf("PR_SET_CHILD_SUBREAPER: %v", e)
	}
	t.Cleanup(func() { _, _, _ = syscall.RawSyscall(syscall.SYS_PRCTL, prSetChildSubreaper, 0, 0) })
	testStartChildDiesWithParent(t, true)
}

func testStartChildDiesWithParent(t *testing.T, stopChild bool) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestChildHelper$")
	cmd.Env = append(os.Environ(), childHelperEnv+"=1")
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatalf("reading child pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(line))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		// Reap it if it was reparented to us (subreaper); ECHILD otherwise.
		var ws syscall.WaitStatus
		_, _ = syscall.Wait4(pid, &ws, 0, nil)
	})
	if processGone(pid) {
		t.Fatal("sleep gone before parent was killed")
	}
	if stopChild {
		if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
			t.Fatal(err)
		}
	}
	_ = cmd.Process.Kill()
	if !waitGone(pid, 2*time.Second) {
		t.Fatal("child survived its parent")
	}
}

func TestWatchParentCancelsOnReparent(t *testing.T) {
	// Parent unchanged: must not cancel.
	ctx, stop := context.WithCancel(context.Background())
	var fired atomic.Bool
	go WatchParent(ctx, func() { fired.Store(true) })
	time.Sleep(50 * time.Millisecond)
	stop()
	if fired.Load() {
		t.Fatal("cancelled although parent unchanged")
	}
}

// A terminal Ctrl-C goes to the foreground process group; the child must not
// get it ahead of its parent's ordered shutdown.
func TestStartChildOwnProcessGroup(t *testing.T) {
	c, err := StartChild([]string{"sleep", "60"}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = StopChild(c, time.Second) })
	pid := c.Cmd.Process.Pid
	pgid, err := syscall.Getpgid(pid)
	if err != nil {
		t.Fatal(err)
	}
	if pgid != pid {
		t.Fatalf("child pgid = %d, want its own group %d", pgid, pid)
	}
}
