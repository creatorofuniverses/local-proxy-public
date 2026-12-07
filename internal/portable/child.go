package portable

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"time"
)

// killWait bounds how long StopChild waits for a SIGKILLed child to be
// reaped, so that StopChild can never hang.
const killWait = 5 * time.Second

// Backoff yields exponentially growing delays between Min and Max.
type Backoff struct {
	Min, Max time.Duration
	cur      time.Duration
}

// Next returns the next delay: Min first, then doubling, capped at Max.
func (b *Backoff) Next() time.Duration {
	switch {
	case b.cur < b.Min:
		b.cur = b.Min
	default:
		b.cur *= 2
	}
	if b.cur > b.Max {
		b.cur = b.Max
	}
	return b.cur
}

// Reset restarts the sequence at Min.
func (b *Backoff) Reset() { b.cur = 0 }

// Child is a started child process. Done receives the result of Wait once
// the child has exited and is then closed, so later receives yield nil.
type Child struct {
	Cmd  *exec.Cmd
	Done <-chan error
}

// StartChild starts argv with env (nil means the current environment) and
// both output streams sent to out (nil discards them). The child gets
// SIGKILL when its parent dies (ADR-0005: it dies with its parent): a
// SIGTERM would stay pending in a stopped (SIGSTOP) child forever, and the
// parent is no longer there to send SIGCONT. Ordered shutdown is StopChild's
// job, which sends SIGTERM first. The child runs in its own process group,
// so a terminal Ctrl-C reaches only the parent, which stops it in order.
//
// Pdeathsig fires when the thread that spawned the child exits, not the
// process, so one goroutine starts and waits for the child while pinned to
// its OS thread; the thread is released only after the child has exited.
func StartChild(argv []string, env []string, out io.Writer) (*Child, error) {
	if len(argv) == 0 {
		return nil, errors.New("portable: empty argv")
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Env = env
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL, Setpgid: true}

	started := make(chan error, 1)
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			return
		}
		started <- nil
		done <- cmd.Wait()
		close(done)
	}()
	if err := <-started; err != nil {
		return nil, fmt.Errorf("portable: start %s: %w", argv[0], err)
	}
	return &Child{Cmd: cmd, Done: done}, nil
}

// StopChild sends SIGTERM, waits up to grace, then SIGKILLs the child. It
// returns after at most grace plus a bounded wait for the kill, even if the
// child ignores SIGTERM or is stopped.
func StopChild(c *Child, grace time.Duration) error {
	if c == nil || c.Cmd == nil || c.Cmd.Process == nil {
		return nil
	}
	if err := c.Cmd.Process.Signal(syscall.SIGTERM); err != nil {
		if errors.Is(err, os.ErrProcessDone) {
			return nil
		}
		return err
	}
	// A stopped process queues SIGTERM without acting on it.
	_ = c.Cmd.Process.Signal(syscall.SIGCONT)
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-c.Done:
		return nil
	case <-t.C:
	}
	_ = c.Cmd.Process.Kill()
	k := time.NewTimer(killWait)
	defer k.Stop()
	select {
	case <-c.Done:
		return nil
	case <-k.C:
		return fmt.Errorf("portable: pid %d did not exit after SIGKILL", c.Cmd.Process.Pid)
	}
}

// Supervise runs start repeatedly: it waits for each child to exit, reports
// it through onExit (a failed start is reported the same way, with no
// onStart), then sleeps b.Next() before the next start. The backoff is reset
// after a child that stayed up longer than b.Max. When ctx is cancelled it
// returns without restarting; the caller stops a live child with StopChild.
func Supervise(ctx context.Context, name string, start func() (*Child, error), b *Backoff, onStart func(pid int), onExit func(err error)) {
	for ctx.Err() == nil {
		began := time.Now()
		c, err := start()
		if err != nil {
			onExit(fmt.Errorf("%s: %w", name, err))
		} else {
			if onStart != nil {
				onStart(c.Cmd.Process.Pid)
			}
			select {
			case err := <-c.Done:
				if err != nil {
					err = fmt.Errorf("%s: %w", name, err)
				}
				onExit(err)
			case <-ctx.Done():
				return
			}
			if time.Since(began) > b.Max {
				b.Reset()
			}
		}
		t := time.NewTimer(b.Next())
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return
		}
	}
}

// WatchParent calls cancel once the parent process changes (the original
// parent died and the child was reparented). It backs up Pdeathsig and
// returns when ctx is done.
func WatchParent(ctx context.Context, cancel func()) {
	ppid := os.Getppid()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if os.Getppid() != ppid {
				cancel()
				return
			}
		}
	}
}
