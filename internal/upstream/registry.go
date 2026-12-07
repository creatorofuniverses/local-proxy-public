// Package upstream resolves which provider a request targets from its path
// and authenticates the outgoing request to that provider. It never reads
// the request body: routing is decided by the first path segment alone, and
// the body is passed through unmodified.
package upstream

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"local-proxy/internal/config"
	"local-proxy/internal/upstream/token"
)

// Credential is one upstream key of a provider's pool: the label recorded on
// every call it serves, and the Authenticator carrying the key itself.
type Credential struct {
	Label string
	Auth  Authenticator
}

// Provider is one configured upstream: where to send the request and how to
// authenticate to it. Auth is the fallback credential, serving every project
// not listed in ByProject; DefaultLabel is its label (empty means
// config.DefaultKeyLabel).
type Provider struct {
	Name         string
	BaseURL      *url.URL
	Auth         Authenticator
	DefaultLabel string
	ByProject    map[string]Credential
	CostCurrency string
	// NoAuth marks an `auth: none` provider: no credential is sent and, since
	// a route lookup would need one, no enrichment intent is recorded.
	NoAuth bool
	// RootCAs is the trust pool for this provider's upstream and token
	// endpoint (system roots plus its ca_file); nil means the system default.
	RootCAs *x509.CertPool

	sources   []*token.Cached
	startOnce sync.Once
}

// CredentialFor picks the upstream key serving project (ADR-0004): its bound
// key if any, otherwise the fallback.
func (p *Provider) CredentialFor(project string) Credential {
	if c, ok := p.ByProject[project]; ok {
		return c
	}
	label := p.DefaultLabel
	if label == "" {
		label = config.DefaultKeyLabel
	}
	return Credential{Label: label, Auth: p.Auth}
}

// Registry maps a provider's path segment (its name) to its Provider.
type Registry map[string]*Provider

// NewRegistry builds a Registry from the loaded config. Each pooled key
// (already resolved from its key_env by config.Load) is wrapped in a
// BearerAuth so it is never exposed except at the moment it is set on the
// outgoing request. Lookup-only keys (no projects, not the fallback) get no
// Credential here: they serve no traffic.
func NewRegistry(cfg *config.Config) (Registry, error) {
	reg := Registry{}
	for _, pc := range cfg.Providers {
		u, err := url.Parse(pc.BaseURL)
		if err != nil {
			return nil, fmt.Errorf("provider %q: bad base_url: %w", pc.Name, err)
		}
		// ca_file is independent of the auth mode: a private-CA gateway may
		// be auth: none, bearer or gigachat.
		var roots *x509.CertPool
		if pc.CAFile != "" {
			if roots, err = rootPool(pc.CAFile); err != nil {
				return nil, fmt.Errorf("provider %q: %w", pc.Name, err)
			}
		}
		if pc.NoAuth() {
			reg[pc.Name] = &Provider{
				Name:         pc.Name,
				BaseURL:      u,
				Auth:         NoAuth{},
				DefaultLabel: config.DefaultKeyLabel,
				ByProject:    map[string]Credential{},
				CostCurrency: pc.CostCurrency,
				NoAuth:       true,
				RootCAs:      roots,
			}
			continue
		}
		prov := &Provider{
			Name:         pc.Name,
			BaseURL:      u,
			ByProject:    make(map[string]Credential),
			CostCurrency: pc.CostCurrency,
			RootCAs:      roots,
		}
		// authFor builds the credential of one key; for gigachat, one token
		// source per label, shared by every use of that label.
		built := map[string]Authenticator{}
		authFor := func(k config.KeyConfig) Authenticator {
			if !pc.GigaChatAuth() {
				return BearerAuth{Token: k.APIKey}
			}
			if a, ok := built[k.Label]; ok {
				return a
			}
			c := token.NewCached(&token.GigaChat{
				URL: pc.GigaChat.TokenURL, AuthKey: k.APIKey, Scope: k.Scope,
				Client: tokenClient(roots),
			}, token.Options{Name: pc.Name + "/" + k.Label})
			prov.sources = append(prov.sources, c)
			a := TokenAuth{Source: c}
			built[k.Label] = a
			return a
		}
		for _, k := range pc.Keys {
			for _, project := range k.Projects {
				prov.ByProject[project] = Credential{Label: k.Label, Auth: authFor(k)}
			}
		}
		fallback := pc.Fallback()
		prov.Auth = authFor(fallback)
		prov.DefaultLabel = fallback.Label
		reg[pc.Name] = prov
	}
	return reg, nil
}

// tokenClient is the HTTP client of the OAuth token fetch: 10 s timeout,
// proxy from the environment, the provider's roots.
func tokenClient(roots *x509.CertPool) *http.Client {
	return tokenClientFrom(http.DefaultTransport.(*http.Transport).Clone(), roots)
}

// tokenClientFrom configures tr, whose TLSClientConfig may be nil (a cloned
// default transport has none under GODEBUG=http2client=0).
func tokenClientFrom(tr *http.Transport, roots *x509.CertPool) *http.Client {
	tr.Proxy = http.ProxyFromEnvironment
	if roots != nil {
		cfg := tr.TLSClientConfig.Clone() // Clone of nil is nil
		if cfg == nil {
			cfg = &tls.Config{}
		}
		cfg.RootCAs = roots
		tr.TLSClientConfig = cfg
	}
	return &http.Client{Timeout: 10 * time.Second, Transport: tr}
}

// rootPool is the system roots (an empty pool if unavailable) plus the PEM
// bundle at path.
func rootPool(path string) (*x509.CertPool, error) {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	pemBytes, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("ca_file: %w", err)
	}
	if !pool.AppendCertsFromPEM(pemBytes) {
		return nil, fmt.Errorf("ca_file %q holds no PEM certificate", path)
	}
	return pool, nil
}

// Start runs the refresh loop of every token source the registry built, once
// each, until ctx is done. It is a no-op for providers without token sources.
func (r Registry) Start(ctx context.Context) {
	for _, p := range r {
		p.startOnce.Do(func() {
			for _, c := range p.sources {
				go c.Run(ctx)
			}
		})
	}
}

// Resolve splits path into its first segment (the provider name) and the
// remainder, and looks up the provider by that name. Routing is decided by
// this first segment alone; the request body is never consulted. An unknown
// segment does not resolve — ok is false and the caller must treat that as
// having reached no router at all (Task 12: a 404 with no event recorded).
func (r Registry) Resolve(path string) (*Provider, string, bool) {
	trimmed := strings.TrimPrefix(path, "/")
	name, rest, _ := strings.Cut(trimmed, "/")
	p, ok := r[name]
	if !ok {
		return nil, "", false
	}
	return p, "/" + rest, true
}

// SurfaceOf classifies the remainder of the path (post-provider) into the
// API surface it targets, so the caller knows whether to parse the response
// as SSE. "decisions" is RouterAI's decisions API (Jev): never streamed,
// but its JSON body carries usage. Anything else is "other":
// such requests are still proxied in full (this is a pass-through, it
// forwards any path by construction) but get no SSE parsing, so timings and
// status are recorded without tokens or cost.
func SurfaceOf(remainder string) string {
	switch {
	case strings.HasSuffix(remainder, "/chat/completions"):
		return "chat"
	case strings.HasSuffix(remainder, "/messages"):
		return "messages"
	case strings.HasSuffix(remainder, "/decisions"):
		return "decisions"
	}
	return "other"
}
