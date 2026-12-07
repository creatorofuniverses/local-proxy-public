package portable

import (
	"errors"
	"os"
	"syscall"
)

// Lock is an exclusive advisory lock on a file.
type Lock struct{ f *os.File }

// TryLock takes flock(LOCK_EX|LOCK_NB) on path (created if missing). It
// returns false, nil when another process holds the lock. os.OpenFile sets
// O_CLOEXEC, so children do not inherit the lock.
func TryLock(path string) (*Lock, bool, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, err
	}
	return &Lock{f: f}, true, nil
}

// Unlock releases the lock.
func (l *Lock) Unlock() error { return l.f.Close() }
