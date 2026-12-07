// Package token fetches short-lived upstream access tokens.
package token

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"time"
)

// Token is an access token and the moment it stops being valid.
type Token struct {
	Value     string
	ExpiresAt time.Time
}

// Fetcher obtains a fresh Token from an upstream token endpoint.
type Fetcher interface {
	Fetch(ctx context.Context) (Token, error)
}

// Sentinels that mark a failure at a known site. Their text is never shown.
var (
	errReadFailed   = errors.New("read failed")
	errDecodeFailed = errors.New("decode failed")
	errUnusable     = errors.New("unusable token")
)

// FetchError is a failed token fetch. It never carries the request or any
// response body text: only the HTTP status (0 when no response arrived), the
// endpoint's numeric error code (0 when absent) and the underlying error.
// Err is kept for errors.Is/As only; Error() never prints it, because Go's
// HTTP errors can quote response bytes. It renders a fixed reason instead.
type FetchError struct {
	Status int
	Code   int
	Err    error
}

func (e *FetchError) Error() string {
	if e.Status != 0 {
		s := fmt.Sprintf("token endpoint: status %d", e.Status)
		if e.Code != 0 {
			s += fmt.Sprintf(" (code %d)", e.Code)
		}
		if errors.Is(e.Err, errReadFailed) {
			s += ", read failed"
		}
		return s
	}
	return "token endpoint: " + reason(e.Err)
}

// reason classifies err into one of a fixed set of strings.
func reason(err error) string {
	var (
		dnsErr  *net.DNSError
		opErr   *net.OpError
		netErr  net.Error
		unknown x509.UnknownAuthorityError
		host    x509.HostnameError
		cve     *tls.CertificateVerificationError
		certInv x509.CertificateInvalidError
	)
	switch {
	case errors.Is(err, errReadFailed):
		return "read failed"
	case errors.Is(err, errDecodeFailed):
		return "decode failed"
	case errors.Is(err, errUnusable):
		return "unusable token"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded),
		errors.As(err, &netErr) && netErr.Timeout():
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.As(err, &dnsErr):
		return "dns"
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &unknown):
		return "tls: unknown authority"
	case errors.As(err, &host):
		return "tls: hostname mismatch"
	case errors.As(err, &cve), errors.As(err, &certInv):
		return "tls"
	case errors.As(err, &opErr):
		return "connection"
	}
	var rhe tls.RecordHeaderError
	var aerr tls.AlertError
	if errors.As(err, &rhe) || errors.As(err, &aerr) {
		return "tls"
	}
	return "other"
}

func (e *FetchError) Unwrap() error { return e.Err }

// IsRejected reports whether the token endpoint refused the credentials
// (HTTP 400, 401 or 403).
func IsRejected(err error) bool {
	var fe *FetchError
	if !errors.As(err, &fe) {
		return false
	}
	return fe.Status == 400 || fe.Status == 401 || fe.Status == 403
}
