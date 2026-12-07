package event

import (
	"context"
	"errors"
	"net"
	"testing"
)

func TestClassifyStatus(t *testing.T) {
	cases := map[int]ErrorClass{
		429: ErrRateLimit,
		401: ErrAuth,
		403: ErrAuth,
		400: ErrBadRequest,
		422: ErrBadRequest,
		500: ErrServerError,
		503: ErrServerError,
	}
	for status, want := range cases {
		if got := ClassifyStatus(status); got != want {
			t.Errorf("ClassifyStatus(%d) = %q, want %q", status, got, want)
		}
	}
}

func TestClassifyTransportSeparatesTimeoutFromConnection(t *testing.T) {
	o, c := ClassifyTransport(context.DeadlineExceeded)
	if o != OutcomeTimeout || c != ErrTimeout {
		t.Errorf("deadline: got (%q,%q), want (timeout,timeout)", o, c)
	}
	o, c = ClassifyTransport(&net.OpError{Op: "dial", Err: errors.New("refused")})
	if o != OutcomeUpstreamError || c != ErrConnection {
		t.Errorf("dial: got (%q,%q), want (upstream_error,connection)", o, c)
	}
	o, c = ClassifyTransport(context.Canceled)
	if o != OutcomeClientAbort || c != "" {
		t.Errorf("canceled: got (%q,%q), want (client_abort,\"\")", o, c)
	}
}
