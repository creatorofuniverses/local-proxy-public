package token

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const maxBodyBytes = 64 << 10

// GigaChat exchanges an authorization key for an access token at the
// GigaChat OAuth endpoint. The caller's Client carries the timeout.
type GigaChat struct {
	URL, AuthKey, Scope string
	Client              *http.Client
}

func (g *GigaChat) Fetch(ctx context.Context) (Token, error) {
	form := url.Values{"scope": {g.Scope}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, g.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return Token{}, &FetchError{Err: fmt.Errorf("build request: %w", err)}
	}
	req.Header.Set("Authorization", "Basic "+g.AuthKey)
	req.Header.Set("RqUID", newRqUID())
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := g.Client.Do(req)
	if err != nil {
		return Token{}, &FetchError{Err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		// A non-2xx status that arrived before the read failed still says
		// what the endpoint decided (a 401 is a rejection); a 2xx is not.
		fe := &FetchError{Err: fmt.Errorf("%w: %w", errReadFailed, err)}
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			fe.Status = resp.StatusCode
		}
		return Token{}, fe
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		// Only typed facts leave this function: the status and GigaChat's
		// numeric error code. The body text is never kept.
		var e struct {
			Code *int `json:"code"`
		}
		fe := &FetchError{Status: resp.StatusCode}
		if json.Unmarshal(body, &e) == nil && e.Code != nil {
			fe.Code = *e.Code
		}
		return Token{}, fe
	}
	var out struct {
		AccessToken string `json:"access_token"`
		ExpiresAt   int64  `json:"expires_at"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		// json errors can quote a byte of the body; keep none of it.
		return Token{}, &FetchError{Err: errDecodeFailed}
	}
	tok := Token{Value: out.AccessToken}
	if out.ExpiresAt != 0 {
		tok.ExpiresAt = time.UnixMilli(out.ExpiresAt)
	}
	return tok, nil
}

// newRqUID is a random UUIDv4 (same construction as proxy.newEventID).
func newRqUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
