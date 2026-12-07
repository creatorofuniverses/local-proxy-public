package proxy

import (
	"io"
	"time"
)

// idleReader bounds silence, not total duration: a reasoning model is
// allowed to generate for ten minutes as long as bytes keep arriving.
type idleReader struct {
	rc        io.ReadCloser
	idle      time.Duration
	onTimeout func()
	timer     *time.Timer
}

// NewIdleReader wraps rc so that if no byte is read for idle, onTimeout is
// invoked and rc is closed. Every successful read resets the window,
// regardless of how long the overall read has been running.
func NewIdleReader(rc io.ReadCloser, idle time.Duration, onTimeout func()) io.ReadCloser {
	ir := &idleReader{rc: rc, idle: idle, onTimeout: onTimeout}
	ir.timer = time.AfterFunc(idle, func() {
		ir.onTimeout()
		_ = ir.rc.Close()
	})
	return ir
}

func (i *idleReader) Read(p []byte) (int, error) {
	n, err := i.rc.Read(p)
	if n > 0 {
		i.timer.Reset(i.idle) // every byte received extends the window
	}
	return n, err
}

// Close stops the idle timer before closing the underlying body, so a
// normal close (client done reading) never races with, or is reported as,
// a timeout.
func (i *idleReader) Close() error {
	i.timer.Stop()
	return i.rc.Close()
}
