package upstream

import (
	"context"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"local-proxy/internal/config"
)

func TestResolveSplitsProviderAndRemainder(t *testing.T) {
	reg := Registry{"openrouter": &Provider{Name: "openrouter"}}
	p, rest, ok := reg.Resolve("/openrouter/api/v1/chat/completions")
	if !ok || p.Name != "openrouter" {
		t.Fatalf("Resolve ok=%v provider=%v", ok, p)
	}
	if rest != "/api/v1/chat/completions" {
		t.Errorf("remainder = %q", rest)
	}
}

func TestResolveUnknownProvider(t *testing.T) {
	reg := Registry{}
	if _, _, ok := reg.Resolve("/nope/v1/chat/completions"); ok {
		t.Error("unknown provider must not resolve")
	}
}

func TestSurfaceOf(t *testing.T) {
	cases := map[string]string{
		"/api/v1/chat/completions": "chat",
		"/v1/chat/completions":     "chat",
		"/v1/messages":             "messages",
		"/api/v1/decisions":        "decisions",
		"/v1/responses":            "other",
		"/v1/embeddings":           "other",
	}
	for path, want := range cases {
		if got := SurfaceOf(path); got != want {
			t.Errorf("SurfaceOf(%q) = %q, want %q", path, got, want)
		}
	}
}

func TestBearerAuthReplacesInboundCredentials(t *testing.T) {
	r, _ := http.NewRequest("POST", "https://example.com", nil)
	r.Header.Set("Authorization", "Bearer lp_secret_virtual")
	r.Header.Set("x-api-key", "lp_secret_virtual")
	if err := (BearerAuth{Token: "real-upstream"}).Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if got := r.Header.Get("Authorization"); got != "Bearer real-upstream" {
		t.Errorf("Authorization = %q", got)
	}
	if r.Header.Get("x-api-key") != "" {
		t.Error("x-api-key must be removed; the virtual secret may never leave the proxy")
	}
}

// TestResolveNoSecondSegment guards that a bare provider name with no
// trailing path (e.g. "/openrouter") still resolves and yields a "/"
// remainder rather than an empty string or an error.
func TestResolveNoSecondSegment(t *testing.T) {
	reg := Registry{"openrouter": &Provider{Name: "openrouter"}}
	p, rest, ok := reg.Resolve("/openrouter")
	if !ok || p.Name != "openrouter" {
		t.Fatalf("Resolve ok=%v provider=%v", ok, p)
	}
	if rest != "/" {
		t.Errorf("remainder = %q, want %q", rest, "/")
	}
}

// TestResolveTrailingSlash guards that a provider name followed by a
// trailing slash and nothing else resolves with a "/" remainder, not a
// remainder that swallows or duplicates the slash.
func TestResolveTrailingSlash(t *testing.T) {
	reg := Registry{"openrouter": &Provider{Name: "openrouter"}}
	p, rest, ok := reg.Resolve("/openrouter/")
	if !ok || p.Name != "openrouter" {
		t.Fatalf("Resolve ok=%v provider=%v", ok, p)
	}
	if rest != "/" {
		t.Errorf("remainder = %q, want %q", rest, "/")
	}
}

// TestBearerAuthRemovesLowercaseXAPIKey guards the global constraint that
// the virtual key must never reach the upstream: http.Header canonicalises
// keys set via Set/Get, but a header set with a non-canonical name can
// still survive naive deletion. Del must remove it regardless of the case
// the inbound request used.
//
// This exact scenario is unreachable through Go's own HTTP server — net/http
// canonicalises every header name it parses off the wire, so a real inbound
// request can never produce a lowercase "x-api-key" map entry in the first
// place. The test constructs it by writing directly into r.Header's
// underlying map, and exists as defence-in-depth against exactly that kind
// of direct header-map manipulation (whatever future code path might do
// it), not as a reproduction of a request net/http would ever hand us.
// Without this comment the manual case-insensitive iteration in
// stripInboundCredentials looks like unnecessary over-engineering next to
// a plain Header.Del — "simplifying" it back to Header.Del would silently
// reopen the virtual-key leak this test exists to catch.
func TestBearerAuthRemovesLowercaseXAPIKey(t *testing.T) {
	r, _ := http.NewRequest("POST", "https://example.com", nil)
	r.Header["x-api-key"] = []string{"lp_secret_virtual"}
	if err := (BearerAuth{Token: "real-upstream"}).Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	for k, v := range r.Header {
		if k == "Authorization" {
			continue
		}
		if len(v) > 0 && v[0] == "lp_secret_virtual" {
			t.Fatalf("virtual credential leaked through header %q = %v", k, v)
		}
	}
	if r.Header.Get("x-api-key") != "" {
		t.Error("x-api-key must be removed regardless of case used to set it")
	}
}

// TestNewRegistryBuildsProvidersFromConfig pins that NewRegistry actually
// wires each config.ProviderConfig into a resolvable Provider: keyed by
// name, base_url parsed, the resolved APIKey (not KeyEnv) carried into the
// Authenticator, and cost_currency copied through.
func TestNewRegistryBuildsProvidersFromConfig(t *testing.T) {
	cfg := &config.Config{
		Providers: []config.ProviderConfig{
			{Name: "openrouter", BaseURL: "https://openrouter.ai/api/v1", Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, KeyEnv: "OPENROUTER_KEY", APIKey: "real-secret"}}, CostCurrency: "USD"},
		},
	}
	reg, err := NewRegistry(cfg)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	p, rest, ok := reg.Resolve("/openrouter/v1/chat/completions")
	if !ok {
		t.Fatal("provider built by NewRegistry did not resolve by its name")
	}
	if rest != "/v1/chat/completions" {
		t.Errorf("remainder = %q", rest)
	}
	if p.BaseURL == nil || p.BaseURL.String() != "https://openrouter.ai/api/v1" {
		t.Errorf("BaseURL = %v", p.BaseURL)
	}
	if p.CostCurrency != "USD" {
		t.Errorf("CostCurrency = %q", p.CostCurrency)
	}

	r, _ := http.NewRequest("POST", "https://example.com", nil)
	if err := p.Auth.Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	if got := r.Header.Get("Authorization"); got != "Bearer real-secret" {
		t.Errorf("Authorization = %q, want the resolved APIKey, not KeyEnv or something else", got)
	}
}

// TestNewRegistryRejectsBadBaseURL pins that a malformed base_url fails
// registry construction rather than producing a Provider that silently
// can't be dialed.
func TestNewRegistryRejectsBadBaseURL(t *testing.T) {
	cfg := &config.Config{
		Providers: []config.ProviderConfig{
			{Name: "broken", BaseURL: "://not-a-url", Keys: []config.KeyConfig{{Label: config.DefaultKeyLabel, KeyEnv: "X", APIKey: "k"}}},
		},
	}
	if _, err := NewRegistry(cfg); err == nil {
		t.Error("expected an error for a malformed base_url")
	}
}

func TestNewRegistryResolvesCredentialPerProject(t *testing.T) {
	cfg := &config.Config{Providers: []config.ProviderConfig{{
		Name: "openrouter", BaseURL: "https://openrouter.ai", DefaultKey: "main",
		Keys: []config.KeyConfig{
			{Label: "main", APIKey: "main-secret"},
			{Label: "evolution", APIKey: "evo-secret", Projects: []string{"evolution"}},
			{Label: "old", APIKey: "old-secret"},
		},
	}}}
	reg, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p := reg["openrouter"]
	for project, want := range map[string]struct{ label, auth string }{
		"evolution": {"evolution", "Bearer evo-secret"},
		"other":     {"main", "Bearer main-secret"},
		"old":       {"main", "Bearer main-secret"}, // a lookup-only key never serves traffic
		"Evolution": {"main", "Bearer main-secret"}, // project match is exact
	} {
		cred := p.CredentialFor(project)
		r, _ := http.NewRequest("POST", "https://example.com", nil)
		if err := cred.Auth.Apply(context.Background(), r); err != nil {
			t.Fatal(err)
		}
		if cred.Label != want.label || r.Header.Get("Authorization") != want.auth {
			t.Errorf("CredentialFor(%q) = %q/%q, want %q/%q", project, cred.Label, r.Header.Get("Authorization"), want.label, want.auth)
		}
	}
}

func TestCredentialForDefaultsLabelForHandBuiltProvider(t *testing.T) {
	p := &Provider{Name: "x", Auth: BearerAuth{Token: "t"}}
	if got := p.CredentialFor("any").Label; got != config.DefaultKeyLabel {
		t.Errorf("label = %q, want %q", got, config.DefaultKeyLabel)
	}
}

func TestNoAuthStripsInboundCredentialsAndSetsNone(t *testing.T) {
	r := httptest.NewRequest("POST", "/local/v1/chat/completions", nil)
	r.Header.Set("Authorization", "Bearer lp_virtual")
	r.Header.Set("Proxy-Authorization", "Basic x")
	r.Header["x-api-key"] = []string{"lp_virtual"}
	if err := (NoAuth{}).Apply(context.Background(), r); err != nil {
		t.Fatal(err)
	}
	for k := range r.Header {
		switch strings.ToLower(k) {
		case "authorization", "x-api-key", "proxy-authorization":
			t.Fatalf("inbound credential header %q survived: %v", k, r.Header[k])
		}
	}
}

func TestNewRegistryNoAuthProvider(t *testing.T) {
	cfg := &config.Config{Providers: []config.ProviderConfig{{
		Name: "local", BaseURL: "http://127.0.0.1:11434", Auth: config.AuthNone,
		DefaultKey: config.DefaultKeyLabel,
		Keys:       []config.KeyConfig{{Label: config.DefaultKeyLabel}},
	}}}
	reg, err := NewRegistry(cfg)
	if err != nil {
		t.Fatal(err)
	}
	p := reg["local"]
	if !p.NoAuth {
		t.Fatal("Provider.NoAuth = false")
	}
	if _, ok := p.CredentialFor("any").Auth.(NoAuth); !ok {
		t.Fatalf("credential auth = %T, want NoAuth", p.CredentialFor("any").Auth)
	}
}

func TestTokenClientFromNilTLSConfig(t *testing.T) {
	roots := x509.NewCertPool()
	tr := &http.Transport{} // TLSClientConfig nil, as with GODEBUG=http2client=0
	c := tokenClientFrom(tr, roots)
	got := c.Transport.(*http.Transport).TLSClientConfig
	if got == nil || got.RootCAs != roots {
		t.Fatalf("TLSClientConfig = %+v, want RootCAs set", got)
	}
}
