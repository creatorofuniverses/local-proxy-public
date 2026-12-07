package upstream

import (
	"context"
	"net/http"
	"strings"

	"local-proxy/internal/upstream/token"
)

// Authenticator turns a proxied request into an authenticated request for a
// specific upstream provider. It is the only seam between how a caller
// authenticates to the proxy (a virtual key) and how the proxy authenticates
// to the upstream (the provider's real credential). Implementations must
// never let the caller's virtual key reach the upstream.
type Authenticator interface {
	Apply(ctx context.Context, r *http.Request) error
}

// sensitiveInboundHeaders are the headers a caller might use to
// authenticate to the proxy. They must never be forwarded upstream: the
// virtual key they carry is meaningless (and secret) beyond this process.
//
// Keys are compared case-insensitively against whatever is actually present
// in r.Header. http.Header canonicalises keys set through its own Set/Add
// API (and net/http canonicalises headers parsed off the wire), but a
// header injected directly into the underlying map with a non-canonical
// key would survive a plain Header.Del call, since Del canonicalises only
// the name it is asked to delete, not the names already stored. Iterating
// and matching case-insensitively closes that gap regardless of how the
// header ended up on the request.
var sensitiveInboundHeaders = map[string]bool{
	"authorization":       true,
	"x-api-key":           true,
	"proxy-authorization": true,
}

// stripInboundCredentials deletes every header a caller could have used to
// authenticate to the proxy, so the virtual key can never leak upstream.
func stripInboundCredentials(r *http.Request) {
	for k := range r.Header {
		if sensitiveInboundHeaders[strings.ToLower(k)] {
			delete(r.Header, k)
		}
	}
}

// BearerAuth authenticates to providers that take a bearer token in the
// Authorization header (e.g. OpenRouter, OpenAI-compatible APIs).
type BearerAuth struct{ Token string }

func (b BearerAuth) Apply(_ context.Context, r *http.Request) error {
	stripInboundCredentials(r)
	r.Header.Set("Authorization", "Bearer "+b.Token)
	return nil
}

// NoAuth serves providers configured with `auth: none`: it strips every
// inbound credential header like BearerAuth does, so the caller's virtual
// key still never reaches the upstream, and sets no credential of its own.
type NoAuth struct{}

func (NoAuth) Apply(_ context.Context, r *http.Request) error {
	stripInboundCredentials(r)
	return nil
}

// Preparer is implemented by Authenticators whose credential must be obtained
// before the request is sent (a rotating token). Prepare runs once per
// request, before the reverse proxy starts, so a failure can still be turned
// into a clean error. The returned Authenticator is bound to the credential it
// obtained.
type Preparer interface {
	Prepare(ctx context.Context) (Authenticator, error)
}

// Rejecter is implemented by the Authenticator that Prepare returns. The
// handler calls Rejected when the upstream answered 401 for the credential.
type Rejecter interface {
	Rejected()
}

// TokenSource yields the current access token and drops one the upstream
// rejected. *token.Cached implements it.
type TokenSource interface {
	Token(ctx context.Context) (token.Token, error)
	Invalidate(tok string)
}

// TokenAuth authenticates with a rotating access token from Source.
type TokenAuth struct{ Source TokenSource }

// Prepare fetches the current token and binds it to the returned Authenticator.
func (a TokenAuth) Prepare(ctx context.Context) (Authenticator, error) {
	tok, err := a.Source.Token(ctx)
	if err != nil {
		return nil, err
	}
	return preparedToken{source: a.Source, value: tok.Value}, nil
}

// Apply is the fallback for callers that skip the Preparer seam.
func (a TokenAuth) Apply(ctx context.Context, r *http.Request) error {
	stripInboundCredentials(r) // never forward the caller's key, even on failure
	p, err := a.Prepare(ctx)
	if err != nil {
		return err
	}
	return p.Apply(ctx, r)
}

type preparedToken struct {
	source TokenSource
	value  string
}

func (p preparedToken) Apply(_ context.Context, r *http.Request) error {
	stripInboundCredentials(r)
	r.Header.Set("Authorization", "Bearer "+p.value)
	return nil
}

func (p preparedToken) Rejected() { p.source.Invalidate(p.value) }
