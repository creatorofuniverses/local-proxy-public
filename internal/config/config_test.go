package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadResolvesKeyFromEnvAndAppliesDefaults(t *testing.T) {
	t.Setenv("OR_KEY", "secret-value")
	path := writeTemp(t, `
listen: "0.0.0.0:8080"
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: OR_KEY
    cost_currency: credits
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := cfg.Providers[0]
	if len(p.Keys) != 1 || p.Keys[0].Label != DefaultKeyLabel || p.Keys[0].APIKey != "secret-value" {
		t.Errorf("legacy key_env normalized to %+v, want one %q key with the resolved secret", p.Keys, DefaultKeyLabel)
	}
	if p.DefaultKey != DefaultKeyLabel || p.Fallback().APIKey != "secret-value" {
		t.Errorf("DefaultKey = %q, Fallback = %+v", p.DefaultKey, p.Fallback())
	}
	if cfg.Timeouts.Idle != 120*time.Second {
		t.Errorf("Idle = %v, want 120s", cfg.Timeouts.Idle)
	}
	if cfg.QueueCapacity != 10000 {
		t.Errorf("QueueCapacity = %d, want 10000", cfg.QueueCapacity)
	}
	if cfg.Listen != "0.0.0.0:8080" {
		t.Errorf("Listen = %q, want %q", cfg.Listen, "0.0.0.0:8080")
	}
	if cfg.FallbackPath != "/data/events-fallback.jsonl" {
		t.Errorf("FallbackPath = %q, want %q", cfg.FallbackPath, "/data/events-fallback.jsonl")
	}
	if cfg.Timeouts.Connect != 5*time.Second {
		t.Errorf("Connect = %v, want 5s", cfg.Timeouts.Connect)
	}
	if cfg.Timeouts.ResponseHeader != 60*time.Second {
		t.Errorf("ResponseHeader = %v, want 60s", cfg.Timeouts.ResponseHeader)
	}
}

func TestLoadRejectsMissingEnvKey(t *testing.T) {
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: ABSENT_KEY
`)
	if _, err := Load(path); err == nil {
		t.Fatal("Load succeeded with an unset key_env; want error")
	}
}

func writeTemp(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadKeyPool(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	t.Setenv("OR_EVO", "evo-secret")
	t.Setenv("OR_OLD", "old-secret")
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    default_key: main
    keys:
      - label: main
        key_env: OR_MAIN
        projects: []
      - label: evolution
        key_env: OR_EVO
        projects: [evolution]
      - label: old
        key_env: OR_OLD
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := cfg.Providers[0]
	if p.Fallback().Label != "main" || p.Fallback().APIKey != "main-secret" {
		t.Errorf("Fallback = %+v, want main/main-secret", p.Fallback())
	}
	if len(p.Keys) != 3 || p.Keys[1].APIKey != "evo-secret" || p.Keys[2].APIKey != "old-secret" {
		t.Errorf("Keys = %+v", p.Keys)
	}
}

func TestLoadRejectsInvalidKeyPools(t *testing.T) {
	t.Setenv("K1", "one")
	t.Setenv("K2", "two")
	cases := map[string]string{
		"key_env and keys": `
    key_env: K1
    keys:
      - label: default
        key_env: K2`,
		"neither key_env nor keys": ``,
		"duplicate label": `
    keys:
      - label: default
        key_env: K1
      - label: default
        key_env: K2`,
		"bad label format": `
    keys:
      - label: Default
        key_env: K1`,
		"missing default key": `
    keys:
      - label: main
        key_env: K1`,
		"default_key names no key": `
    default_key: other
    keys:
      - label: default
        key_env: K1`,
		"legacy key_env with foreign default_key": `
    key_env: K1
    default_key: main`,
		"default key lists projects": `
    keys:
      - label: default
        key_env: K1
        projects: [evolution]`,
		"project bound twice": `
    keys:
      - label: default
        key_env: K1
      - label: a
        key_env: K1
        projects: [evolution]
      - label: b
        key_env: K2
        projects: [evolution]`,
		"empty project name": `
    keys:
      - label: default
        key_env: K1
      - label: a
        key_env: K2
        projects: [""]`,
		"pool key without key_env": `
    keys:
      - label: default`,
		"pool key env unset": `
    keys:
      - label: default
        key_env: ABSENT_POOL_KEY`,
	}
	for name, keys := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"`+keys+"\n")
			if _, err := Load(path); err == nil {
				t.Fatal("Load succeeded; want error")
			}
		})
	}
}

// Two entries with one provider name would make the proxy (last entry wins
// in the registry) and the enricher (pools merged per router) disagree on
// which key serves a project, so Load rejects them outright.
func TestLoadRejectsDuplicateProviderName(t *testing.T) {
	t.Setenv("K1", "sk-dup-secret-one")
	t.Setenv("K2", "sk-dup-secret-two")
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: K1
  - name: openrouter
    base_url: "https://openrouter.ai"
    keys:
      - label: default
        key_env: K1
      - label: evolution
        key_env: K2
        projects: [evolution]
`)
	_, err := Load(path)
	if err == nil {
		t.Fatal("Load succeeded; want duplicate provider error")
	}
	if !strings.Contains(err.Error(), `duplicate provider "openrouter"`) {
		t.Errorf("error = %v; want it to name the duplicate provider", err)
	}
	if strings.Contains(err.Error(), "sk-dup-secret") {
		t.Errorf("error leaks key material: %v", err)
	}
}

func TestLoadPortableRejectsDatabaseURL(t *testing.T) {
	t.Setenv("OR_KEY", "k")
	path := writeTemp(t, `
database_url: "postgres://x"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: OR_KEY
`)
	_, err := LoadPortable(path, "/h/events-fallback.jsonl")
	if err == nil || !strings.Contains(err.Error(), "must not be set in portable mode") {
		t.Fatalf("LoadPortable err = %v, want database_url rejection", err)
	}
}

func TestLoadPortableDefaultsFallbackPath(t *testing.T) {
	t.Setenv("OR_KEY", "secret-value")
	path := writeTemp(t, `
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: OR_KEY
`)
	cfg, err := LoadPortable(path, "/h/events-fallback.jsonl")
	if err != nil {
		t.Fatalf("LoadPortable: %v", err)
	}
	if cfg.FallbackPath != "/h/events-fallback.jsonl" {
		t.Errorf("FallbackPath = %q", cfg.FallbackPath)
	}
	if cfg.DatabaseURL != "" {
		t.Errorf("DatabaseURL = %q, want empty", cfg.DatabaseURL)
	}
	p := cfg.Providers[0]
	if len(p.Keys) != 1 || p.Keys[0].APIKey != "secret-value" || p.CostCurrency != "unknown" {
		t.Errorf("provider not normalized: %+v", p)
	}
}

// TestPortableFallbackPathNeedsNoKeys: status and report read fallback_path
// without the provider keys (.env is not applied for them).
func TestPortableFallbackPathNeedsNoKeys(t *testing.T) {
	os.Unsetenv("PFP_UNSET_KEY")
	body := `
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    key_env: PFP_UNSET_KEY
`
	got, err := PortableFallbackPath(writeTemp(t, body+"fallback_path: /x/fb.jsonl\n"), "/h/events-fallback.jsonl")
	if err != nil || got != "/x/fb.jsonl" {
		t.Errorf("set: %q, %v", got, err)
	}
	got, err = PortableFallbackPath(writeTemp(t, body), "/h/events-fallback.jsonl")
	if err != nil || got != "/h/events-fallback.jsonl" {
		t.Errorf("unset: %q, %v", got, err)
	}
	if _, err := PortableFallbackPath(writeTemp(t, "fallback_path: [\n"), "/h"); err == nil {
		t.Error("invalid YAML accepted")
	}
}

func TestPortableDatabaseURLSet(t *testing.T) {
	for body, want := range map[string]bool{
		"database_url: postgres://x/db\n": true,
		"database_url: \"\"\n":            false,
		"listen: 127.0.0.1:1\n":           false,
	} {
		got, err := PortableDatabaseURLSet(writeTemp(t, body))
		if err != nil || got != want {
			t.Errorf("%q: got %v, %v; want %v", body, got, err, want)
		}
	}
	if _, err := PortableDatabaseURLSet(writeTemp(t, "database_url: [\n")); err == nil {
		t.Error("malformed yaml: want an error")
	}
}

func TestLoadProviderAuthNoneNeedsNoKey(t *testing.T) {
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: local
    base_url: "http://127.0.0.1:11434"
    auth: none
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := cfg.Providers[0]
	if !p.NoAuth() {
		t.Fatalf("provider %q: NoAuth() = false, want true", p.Name)
	}
	if len(p.Keys) != 1 || p.Keys[0].Label != DefaultKeyLabel || p.Keys[0].APIKey != "" || p.Keys[0].KeyEnv != "" {
		t.Fatalf("keys = %+v, want one keyless %q entry", p.Keys, DefaultKeyLabel)
	}
	if fb := p.Fallback(); fb.Label != DefaultKeyLabel {
		t.Fatalf("fallback label = %q", fb.Label)
	}
}

func TestLoadRejectsAuthNoneWithKeys(t *testing.T) {
	t.Setenv("K1", "one")
	cases := map[string]string{
		"key_env": `
    auth: none
    key_env: K1`,
		"keys": `
    auth: none
    keys:
      - label: default
        key_env: K1`,
		"default_key": `
    auth: none
    default_key: other`,
	}
	for name, extra := range cases {
		t.Run(name, func(t *testing.T) {
			path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: local
    base_url: "http://127.0.0.1:11434"`+extra+"\n")
			_, err := Load(path)
			if err == nil || !strings.Contains(err.Error(), "auth: none") {
				t.Fatalf("Load err = %v, want an auth: none conflict", err)
			}
		})
	}
}

func TestLoadRejectsUnknownAuth(t *testing.T) {
	t.Setenv("K1", "one")
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: local
    base_url: "http://127.0.0.1:11434"
    auth: basic
    key_env: K1
`)
	_, err := Load(path)
	if err == nil || !strings.Contains(err.Error(), `auth "basic"`) {
		t.Fatalf("Load err = %v, want unknown auth error", err)
	}
}

func TestLoadEmptyKeyEnvStillAnErrorWithoutAuthNone(t *testing.T) {
	t.Setenv("EMPTY_KEY", "")
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: local
    base_url: "http://127.0.0.1:11434"
    key_env: EMPTY_KEY
`)
	if _, err := Load(path); err == nil {
		t.Fatal("Load accepted an empty key_env value; a forgotten key must not silently become no auth")
	}
}

func TestLoadValidatesBaseURL(t *testing.T) {
	cases := []struct {
		baseURL string
		wantErr string // empty: must load
	}{
		{"http://10.0.0.5:8000", ""},
		{"https://api.example.com", ""},
		{"http://10.0.0.5:8000/v1", ""},
		{"http://[fd00::5]:8000", ""},
		// Bare host:port: an error that hands back the exact fix.
		{"10.0.0.5:8000", `base_url "10.0.0.5:8000" needs a scheme, e.g. "http://10.0.0.5:8000"`},
		{"[fd00::5]:8000", `base_url "[fd00::5]:8000" needs a scheme, e.g. "http://[fd00::5]:8000"`},
		// These used to load with scheme "localhost" and an empty host.
		{"localhost:8000", `base_url "localhost:8000" needs a scheme, e.g. "http://localhost:8000"`},
		{"myhost:8000", `base_url "myhost:8000" needs a scheme, e.g. "http://myhost:8000"`},
		{"ftp://10.0.0.5", `base_url "ftp://10.0.0.5" must use http or https`},
		{"http://", `base_url "http://" has no host`},
	}
	for _, c := range cases {
		t.Run(c.baseURL, func(t *testing.T) {
			path := writeTemp(t, "database_url: \"postgres://localhost/proxy\"\nproviders:\n  - name: box\n    base_url: \""+c.baseURL+"\"\n    auth: none\n")
			_, err := Load(path)
			switch {
			case c.wantErr == "" && err != nil:
				t.Fatalf("Load rejected a valid base_url: %v", err)
			case c.wantErr != "" && err == nil:
				t.Fatal("Load accepted an invalid base_url")
			case c.wantErr != "" && !strings.Contains(err.Error(), c.wantErr):
				t.Fatalf("error = %q, want it to contain %q", err, c.wantErr)
			}
		})
	}
}

// writeCAFile writes a PEM file holding one self-signed certificate.
func writeCAFile(t *testing.T) string {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	if err := os.WriteFile(path, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadGigaChatProvider(t *testing.T) {
	t.Setenv("GC_DEFAULT", "auth-key-1")
	t.Setenv("GC_CORP", "auth-key-2")
	ca := writeCAFile(t)
	path := writeTemp(t, `
database_url: "postgres://localhost/proxy"
providers:
  - name: gigachat
    base_url: "https://gigachat.devices.sberbank.ru/api/v1"
    auth: gigachat
    ca_file: "`+ca+`"
    gigachat:
      scope: GIGACHAT_API_PERS
    keys:
      - label: default
        key_env: GC_DEFAULT
      - label: corp
        key_env: GC_CORP
        scope: GIGACHAT_API_CORP
        projects: [billing]
`)
	c, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	p := c.Providers[0]
	if !p.GigaChatAuth() {
		t.Error("GigaChatAuth() = false, want true")
	}
	if p.GigaChat.TokenURL != DefaultGigaChatTokenURL {
		t.Errorf("TokenURL = %q, want default", p.GigaChat.TokenURL)
	}
	if p.Keys[0].Scope != "GIGACHAT_API_PERS" || p.Keys[1].Scope != "GIGACHAT_API_CORP" {
		t.Errorf("scopes = %q, %q", p.Keys[0].Scope, p.Keys[1].Scope)
	}
	if p.Keys[0].APIKey != "auth-key-1" || p.Keys[1].APIKey != "auth-key-2" {
		t.Errorf("api keys not resolved: %q, %q", p.Keys[0].APIKey, p.Keys[1].APIKey)
	}
	if p.CAFile != ca {
		t.Errorf("CAFile = %q, want %q", p.CAFile, ca)
	}
}

func TestLoadRejectsInvalidGigaChat(t *testing.T) {
	t.Setenv("GC_KEY", "auth-key")
	notPEM := filepath.Join(t.TempDir(), "junk.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	missing := filepath.Join(t.TempDir(), "absent.pem")
	const keys = "    keys:\n      - label: default\n        key_env: GC_KEY\n"
	cases := []struct{ name, body string }{
		{"no block", "    auth: gigachat\n" + keys},
		{"empty scope", "    auth: gigachat\n    gigachat:\n      scope: \"\"\n" + keys},
		{"no keys", "    auth: gigachat\n    gigachat:\n      scope: S\n"},
		{"block without auth", "    gigachat:\n      scope: S\n    key_env: GC_KEY\n"},
		{"block on auth none", "    auth: none\n    gigachat:\n      scope: S\n"},
		{"key scope on bearer", "    keys:\n      - label: default\n        key_env: GC_KEY\n        scope: S\n"},
		{"key scope on none", "    auth: none\n    keys:\n      - label: default\n        scope: S\n"},
		{"http token_url", "    auth: gigachat\n    gigachat:\n      scope: S\n      token_url: http://ngw.example/oauth\n" + keys},
		{"token_url no host", "    auth: gigachat\n    gigachat:\n      scope: S\n      token_url: https:///oauth\n" + keys},
		{"ca_file missing", "    key_env: GC_KEY\n    ca_file: " + missing + "\n"},
		{"ca_file not pem", "    key_env: GC_KEY\n    ca_file: " + notPEM + "\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTemp(t, "database_url: \"postgres://localhost/proxy\"\nproviders:\n  - name: gcprov\n    base_url: \"https://example.com/api\"\n"+tc.body)
			_, err := Load(path)
			if err == nil {
				t.Fatal("Load succeeded, want error")
			}
			if !strings.Contains(err.Error(), "gcprov") {
				t.Errorf("error %q does not name the provider", err)
			}
		})
	}
}

const budgetTestConfig = `
database_url: "postgres://localhost/proxy"
providers:
  - name: openrouter
    base_url: "https://openrouter.ai"
    default_key: main
    keys:
      - label: main
        key_env: OR_MAIN
    cost_currency: credits
  - name: polzaai
    base_url: "https://polza.ai"
    auth: none
    cost_currency: rub
  - name: unpriced
    base_url: "http://localhost:8000"
    auth: none
`

func TestLoadBudgetsAppliesDefaults(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	cfg, err := Load(writeTemp(t, budgetTestConfig+`
budgets:
  - {project: p1, provider: openrouter, limit: 50}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := BudgetConfig{Project: "p1", Provider: "openrouter", Limit: 50, Period: PeriodTotal, Mode: ModeEnforce, Currency: "credits"}
	if len(cfg.Budgets) != 1 || cfg.Budgets[0] != want {
		t.Errorf("Budgets = %+v, want [%+v]", cfg.Budgets, want)
	}
}

func TestLoadBudgetsParsesSince(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	cfg, err := Load(writeTemp(t, budgetTestConfig+`
budgets:
  - {project: p1, provider: openrouter, limit: 50, since: 2026-12-01}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	if got := cfg.Budgets[0].Since; got == nil || *got != want {
		t.Errorf("Since = %v, want %v", got, want)
	}
}

func TestLoadBudgetsAcceptsDistinctPairsAndExplicitOptions(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	cfg, err := Load(writeTemp(t, budgetTestConfig+`
budgets:
  - {project: p1, provider: openrouter, limit: 50, period: month, mode: warn}
  - {project: p1, provider: polzaai, limit: 3000, period: day, mode: enforce}
  - {project: p2, provider: openrouter, limit: 10, period: total, mode: enforce}
`))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	want := []BudgetConfig{
		{Project: "p1", Provider: "openrouter", Limit: 50, Period: PeriodMonth, Mode: ModeWarn, Currency: "credits"},
		{Project: "p1", Provider: "polzaai", Limit: 3000, Period: PeriodDay, Mode: ModeEnforce, Currency: "rub"},
		{Project: "p2", Provider: "openrouter", Limit: 10, Period: PeriodTotal, Mode: ModeEnforce, Currency: "credits"},
	}
	if len(cfg.Budgets) != len(want) {
		t.Fatalf("len(Budgets) = %d, want %d", len(cfg.Budgets), len(want))
	}
	for i, budget := range cfg.Budgets {
		if budget != want[i] {
			t.Errorf("Budgets[%d] = %+v, want %+v", i, budget, want[i])
		}
	}
}

func TestLoadRejectsInvalidBudgets(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	const valid = "{project: p1, provider: openrouter, limit: 50}"
	cases := []struct {
		name  string
		entry string
		want  string
	}{
		{"empty project", "{provider: openrouter, limit: 50}", "project is required"},
		{"unknown provider", "{project: p1, provider: nope, limit: 50}", "nope"},
		{"missing currency", "{project: p1, provider: unpriced, limit: 50}", "cost_currency"},
		{"zero limit", "{project: p1, provider: openrouter, limit: 0}", "limit"},
		{"negative limit", "{project: p1, provider: openrouter, limit: -1}", "limit"},
		{"NaN limit", "{project: p1, provider: openrouter, limit: .nan}", "limit"},
		{"infinite limit", "{project: p1, provider: openrouter, limit: .inf}", "limit"},
		{"invalid period", "{project: p1, provider: openrouter, limit: 50, period: week}", "period"},
		{"since on monthly period", "{project: p1, provider: openrouter, limit: 50, period: month, since: 2026-12-01}", "since"},
		{"invalid since", "{project: p1, provider: openrouter, limit: 50, since: 01.12.2026}", "since"},
		{"invalid mode", "{project: p1, provider: openrouter, limit: 50, mode: block}", "mode"},
		{"duplicate", valid + "\n  - " + valid, "duplicate"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Load(writeTemp(t, budgetTestConfig+"budgets:\n  - "+tc.entry+"\n"))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Load error = %v, want one containing %q", err, tc.want)
			}
		})
	}
}

func TestLoadWithoutBudgetsIsUnchanged(t *testing.T) {
	t.Setenv("OR_MAIN", "main-secret")
	cfg, err := Load(writeTemp(t, budgetTestConfig))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(cfg.Budgets) != 0 {
		t.Errorf("Budgets = %+v, want none", cfg.Budgets)
	}
	if p := cfg.Providers[2]; p.CostCurrency != "unknown" {
		t.Errorf("uncapped provider cost currency = %q, want unknown", p.CostCurrency)
	}
}
