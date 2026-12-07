package token

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
)

func realUnknownAuthority(t *testing.T) error {
	t.Helper()
	srv := httptest.NewTLSServer(http.NotFoundHandler())
	defer srv.Close()
	_, err := (&http.Client{}).Get(srv.URL)
	if err == nil {
		t.Fatal("expected a certificate error")
	}
	return err
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout AUTHKEY" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return false }

func TestFetchErrorErrorRendersFixedReason(t *testing.T) {
	unknown := realUnknownAuthority(t)
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"deadline", fmt.Errorf("x AUTHKEY: %w", context.DeadlineExceeded), "timeout"},
		{"os deadline", os.ErrDeadlineExceeded, "timeout"},
		{"net timeout", timeoutErr{}, "timeout"},
		{"canceled", context.Canceled, "canceled"},
		{"dns", &net.DNSError{Err: "no such host AUTHKEY", Name: "AUTHKEY"}, "dns"},
		{"refused", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, "connection refused"},
		{"op error", &net.OpError{Op: "read", Err: errors.New("reset AUTHKEY")}, "connection"},
		{"unknown authority (real)", unknown, "tls: unknown authority"},
		{"unknown authority", x509.UnknownAuthorityError{}, "tls: unknown authority"},
		{"verification wrapper", &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}, "tls: unknown authority"},
		{"hostname", x509.HostnameError{Host: "AUTHKEY"}, "tls: hostname mismatch"},
		{"other x509", x509.CertificateInvalidError{Reason: x509.Expired}, "tls"},
		{"verification other", &tls.CertificateVerificationError{Err: errors.New("AUTHKEY")}, "tls"},
		{"read failed", fmt.Errorf("%w: %w", errReadFailed, errors.New("AUTHKEY")), "read failed"},
		{"decode failed", errDecodeFailed, "decode failed"},
		{"unusable", errUnusable, "unusable token"},
		{"other", errors.New("bad chunk AUTHKEY"), "other"},
		{"nil", nil, "other"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			fe := &FetchError{Err: c.err}
			want := "token endpoint: " + c.want
			if got := fe.Error(); got != want {
				t.Fatalf("Error() = %q, want %q", got, want)
			}
			if strings.Contains(fe.Error(), "AUTHKEY") {
				t.Fatalf("leaked: %q", fe.Error())
			}
		})
	}
}

func TestFetchErrorStatusForms(t *testing.T) {
	rf := fmt.Errorf("%w: %w", errReadFailed, errors.New("AUTHKEY"))
	for _, c := range []struct {
		fe   *FetchError
		want string
	}{
		{&FetchError{Status: 401}, "token endpoint: status 401"},
		{&FetchError{Status: 400, Code: 6}, "token endpoint: status 400 (code 6)"},
		{&FetchError{Status: 401, Err: rf}, "token endpoint: status 401, read failed"},
		{&FetchError{Status: 503, Err: errors.New("AUTHKEY")}, "token endpoint: status 503"},
	} {
		if got := c.fe.Error(); got != c.want {
			t.Errorf("Error() = %q, want %q", got, c.want)
		}
	}
}

func TestFetchErrorKeepsErrForIsAs(t *testing.T) {
	fe := &FetchError{Err: fmt.Errorf("%w: %w", errReadFailed, context.DeadlineExceeded)}
	if !errors.Is(fe, context.DeadlineExceeded) {
		t.Fatal("errors.Is lost the underlying error")
	}
}
