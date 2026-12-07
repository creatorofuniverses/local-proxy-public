package config

import (
	"crypto/x509"
	"fmt"
	"math"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// DefaultKeyLabel is the label a legacy single key_env normalizes to, the
// default value of default_key, and the meaning of a NULL
// calls.upstream_key_label (ADR-0004).
const DefaultKeyLabel = "default"

var keyLabelPattern = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)

// KeyConfig is one real upstream key of a provider's pool. Label is the
// stable identity of one upstream account: stored calls refer to it, so it
// must never be repointed at a different account.
type KeyConfig struct {
	Label    string   `yaml:"label"`
	KeyEnv   string   `yaml:"key_env"`
	Projects []string `yaml:"projects"`
	// Scope is the OAuth scope of a gigachat key. After Load every key of a
	// gigachat provider has it set: its own override, else the provider's.
	Scope  string `yaml:"scope"`
	APIKey string `yaml:"-"`
}

// GigaChatConfig is the OAuth part of an auth: gigachat provider.
type GigaChatConfig struct {
	Scope    string `yaml:"scope"`
	TokenURL string `yaml:"token_url"`
}

type ProviderConfig struct {
	Name         string `yaml:"name"`
	BaseURL      string `yaml:"base_url"`
	KeyEnv       string `yaml:"key_env"` // legacy single key; normalized into Keys
	CostCurrency string `yaml:"cost_currency"`
	// DefaultKey names the key serving every project not bound elsewhere.
	DefaultKey string      `yaml:"default_key"`
	Keys       []KeyConfig `yaml:"keys"`
	// Auth is empty (bearer key from key_env/keys, the default) or AuthNone
	// for an upstream that takes no credential at all (a local Ollama, vLLM,
	// an internal gateway). AuthNone is explicit on purpose: an empty or
	// unset key_env stays a config error, so a forgotten secret never
	// silently turns a paid provider into an unauthenticated one.
	Auth string `yaml:"auth"`
	// GigaChat is required with auth: gigachat and rejected otherwise.
	GigaChat *GigaChatConfig `yaml:"gigachat"`
	// CAFile is an optional PEM bundle of extra trusted roots for this
	// provider's upstream and token endpoint. Only the path is kept here.
	CAFile string `yaml:"ca_file"`
}

// AuthGigaChat marks a provider whose keys are authorization keys exchanged
// for short-lived OAuth access tokens.
const AuthGigaChat = "gigachat"

// DefaultGigaChatTokenURL is the GigaChat OAuth endpoint.
const DefaultGigaChatTokenURL = "https://ngw.devices.sberbank.ru:9443/api/v2/oauth"

// GigaChatAuth reports whether the provider exchanges its keys for OAuth tokens.
func (p ProviderConfig) GigaChatAuth() bool { return p.Auth == AuthGigaChat }

// AuthNone marks a provider that is called without any credential.
const AuthNone = "none"

// NoAuth reports whether the provider is called without a credential.
func (p ProviderConfig) NoAuth() bool { return p.Auth == AuthNone }

// Fallback returns the key serving every project not bound to another key.
func (p ProviderConfig) Fallback() KeyConfig {
	want := p.DefaultKey
	if want == "" {
		want = DefaultKeyLabel
	}
	for _, k := range p.Keys {
		if k.Label == want {
			return k
		}
	}
	return KeyConfig{}
}

type Timeouts struct {
	Connect        time.Duration `yaml:"connect"`
	ResponseHeader time.Duration `yaml:"response_header"`
	Idle           time.Duration `yaml:"idle"`
}

// BudgetPeriod specifies the UTC spending window for a budget.
type BudgetPeriod string

const (
	PeriodTotal BudgetPeriod = "total"
	PeriodMonth BudgetPeriod = "month"
	PeriodDay   BudgetPeriod = "day"
)

// BudgetMode specifies the action taken when the budget is reached.
type BudgetMode string

const (
	ModeEnforce BudgetMode = "enforce"
	ModeWarn    BudgetMode = "warn"
)

// BudgetConfig caps one project's spend on one provider.
type BudgetConfig struct {
	Project  string       `yaml:"project"`
	Provider string       `yaml:"provider"`
	Limit    float64      `yaml:"limit"`
	Period   BudgetPeriod `yaml:"period"`
	SinceRaw string       `yaml:"since"`
	Mode     BudgetMode   `yaml:"mode"`
	Since    *time.Time   `yaml:"-"` // UTC midnight when since is set
	Currency string       `yaml:"-"` // inherited from the provider
}

type Config struct {
	Listen        string           `yaml:"listen"`
	DatabaseURL   string           `yaml:"database_url"`
	FallbackPath  string           `yaml:"fallback_path"`
	QueueCapacity int              `yaml:"queue_capacity"`
	Timeouts      Timeouts         `yaml:"timeouts"`
	Providers     []ProviderConfig `yaml:"providers"`
	Budgets       []BudgetConfig   `yaml:"budgets"`
}

func Load(path string) (*Config, error) {
	return load(path, false, "")
}

// LoadPortable is Load for the portable bundle: database_url must be unset
// (the caller injects the embedded Postgres DSN) and fallback_path defaults
// to fallbackPath instead of /data/events-fallback.jsonl.
func LoadPortable(path, fallbackPath string) (*Config, error) {
	return load(path, true, fallbackPath)
}

// PortableFallbackPath is the fallback_path the config file at path sets, or
// def when it leaves it unset. It validates nothing else, so unlike
// LoadPortable it needs no provider key in the environment.
func PortableFallbackPath(path, def string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var c struct {
		FallbackPath string `yaml:"fallback_path"`
	}
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return "", err
	}
	if c.FallbackPath == "" {
		return def, nil
	}
	return c.FallbackPath, nil
}

// PortableDatabaseURLSet reports whether the config file at path sets a
// non-empty database_url. It validates nothing else, so it needs no provider
// key in the environment.
func PortableDatabaseURLSet(path string) (bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	var c struct {
		DatabaseURL string `yaml:"database_url"`
	}
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return false, err
	}
	return c.DatabaseURL != "", nil
}

func load(path string, portable bool, fallbackPath string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c Config
	if err := yaml.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	if c.Listen == "" {
		c.Listen = "0.0.0.0:8080"
	}
	if c.FallbackPath == "" {
		if portable {
			c.FallbackPath = fallbackPath
		} else {
			c.FallbackPath = "/data/events-fallback.jsonl"
		}
	}
	if c.QueueCapacity == 0 {
		c.QueueCapacity = 10000
	}
	if c.Timeouts.Connect == 0 {
		c.Timeouts.Connect = 5 * time.Second
	}
	if c.Timeouts.ResponseHeader == 0 {
		c.Timeouts.ResponseHeader = 60 * time.Second
	}
	if c.Timeouts.Idle == 0 {
		c.Timeouts.Idle = 120 * time.Second
	}
	if portable {
		if c.DatabaseURL != "" {
			return nil, fmt.Errorf("config: database_url must not be set in portable mode")
		}
	} else if c.DatabaseURL == "" {
		return nil, fmt.Errorf("config: database_url is required")
	}
	if len(c.Providers) == 0 {
		return nil, fmt.Errorf("config: at least one provider is required")
	}
	// Provider names must be unique: the proxy registry keeps the last entry
	// per name while the enricher merges pools per router, so duplicates
	// would make them disagree on which key serves a project.
	seen := make(map[string]int, len(c.Providers))
	for i := range c.Providers {
		p := &c.Providers[i]
		if err := normalizeProvider(i, p); err != nil {
			return nil, err
		}
		if first, dup := seen[p.Name]; dup {
			return nil, fmt.Errorf("config: duplicate provider %q (entries %d and %d); merge its keys into one entry", p.Name, first, i)
		}
		seen[p.Name] = i
		if p.CostCurrency == "" {
			p.CostCurrency = "unknown"
		}
	}
	if err := normalizeBudgets(&c); err != nil {
		return nil, err
	}
	return &c, nil
}

func normalizeBudgets(c *Config) error {
	if len(c.Budgets) == 0 {
		return nil
	}

	currencies := make(map[string]string, len(c.Providers))
	for _, p := range c.Providers {
		currencies[p.Name] = p.CostCurrency
	}

	seen := make(map[[2]string]bool, len(c.Budgets))
	for i := range c.Budgets {
		b := &c.Budgets[i]
		entry := fmt.Sprintf("config: budget %d (project %q)", i, b.Project)
		if b.Project == "" {
			return fmt.Errorf("%s: project is required", entry)
		}
		currency, ok := currencies[b.Provider]
		if !ok {
			return fmt.Errorf("%s: unknown provider %q", entry, b.Provider)
		}
		if currency == "unknown" {
			return fmt.Errorf("%s: provider %q needs a known cost_currency", entry, b.Provider)
		}
		b.Currency = currency
		if b.Limit <= 0 || math.IsNaN(b.Limit) || math.IsInf(b.Limit, 0) {
			return fmt.Errorf("%s: limit must be finite and > 0", entry)
		}

		switch b.Period {
		case "":
			b.Period = PeriodTotal
		case PeriodTotal, PeriodMonth, PeriodDay:
		default:
			return fmt.Errorf("%s: period must be total, month or day", entry)
		}
		if b.SinceRaw != "" {
			if b.Period != PeriodTotal {
				return fmt.Errorf("%s: since requires period total", entry)
			}
			since, err := time.Parse(time.DateOnly, b.SinceRaw)
			if err != nil {
				return fmt.Errorf("%s: since must be a YYYY-MM-DD date", entry)
			}
			b.Since = &since
		}

		switch b.Mode {
		case "":
			b.Mode = ModeEnforce
		case ModeEnforce, ModeWarn:
		default:
			return fmt.Errorf("%s: mode must be enforce or warn", entry)
		}

		pair := [2]string{b.Project, b.Provider}
		if seen[pair] {
			return fmt.Errorf("%s: duplicate budget for provider %q", entry, b.Provider)
		}
		seen[pair] = true
	}

	return nil
}

// normalizeProvider folds legacy key_env into a one-key pool, resolves every
// pool key from its env var, and enforces the pool invariants of ADR-0004.
func normalizeProvider(i int, p *ProviderConfig) error {
	if p.Name == "" || p.BaseURL == "" {
		return fmt.Errorf("config: provider %d needs name and base_url", i)
	}
	if err := checkBaseURL(p.BaseURL); err != nil {
		return fmt.Errorf("config: provider %q: %w", p.Name, err)
	}
	if p.CAFile != "" {
		pemBytes, err := os.ReadFile(p.CAFile)
		if err != nil {
			return fmt.Errorf("config: provider %q ca_file: %w", p.Name, err)
		}
		if !x509.NewCertPool().AppendCertsFromPEM(pemBytes) {
			return fmt.Errorf("config: provider %q ca_file %q holds no PEM certificate", p.Name, p.CAFile)
		}
	}
	if p.GigaChat != nil && p.Auth != AuthGigaChat {
		return fmt.Errorf("config: provider %q sets a gigachat block without auth: gigachat", p.Name)
	}
	switch p.Auth {
	case "":
	case AuthGigaChat:
		g := p.GigaChat
		if g == nil || g.Scope == "" {
			return fmt.Errorf("config: provider %q sets auth: gigachat and needs gigachat.scope", p.Name)
		}
		if g.TokenURL == "" {
			g.TokenURL = DefaultGigaChatTokenURL
		}
		u, err := url.Parse(g.TokenURL)
		if err != nil || u.Scheme != "https" || u.Host == "" {
			return fmt.Errorf("config: provider %q gigachat.token_url must be an https URL with a host", p.Name)
		}
	case AuthNone:
		if p.KeyEnv != "" || len(p.Keys) > 0 || p.DefaultKey != "" {
			return fmt.Errorf("config: provider %q sets auth: none together with key_env, keys or default_key", p.Name)
		}
		// One keyless entry under the default label keeps the rest of the
		// system (fallback lookup, calls.upstream_key_label) unchanged.
		p.Keys = []KeyConfig{{Label: DefaultKeyLabel}}
		p.DefaultKey = DefaultKeyLabel
		return nil
	default:
		return fmt.Errorf("config: provider %q has unknown auth %q (want none or gigachat, or omit it for a key)", p.Name, p.Auth)
	}
	switch {
	case p.KeyEnv != "" && len(p.Keys) > 0:
		return fmt.Errorf("config: provider %q sets both key_env and keys", p.Name)
	case p.KeyEnv != "":
		p.Keys = []KeyConfig{{Label: DefaultKeyLabel, KeyEnv: p.KeyEnv}}
	case len(p.Keys) == 0:
		return fmt.Errorf("config: provider %q needs key_env or keys", p.Name)
	}
	if p.DefaultKey == "" {
		p.DefaultKey = DefaultKeyLabel
	}
	labels := make(map[string]bool, len(p.Keys))
	boundTo := make(map[string]string)
	for j := range p.Keys {
		k := &p.Keys[j]
		if !keyLabelPattern.MatchString(k.Label) {
			return fmt.Errorf("config: provider %q key %d: label %q must match %s", p.Name, j, k.Label, keyLabelPattern)
		}
		if labels[k.Label] {
			return fmt.Errorf("config: provider %q has duplicate key label %q", p.Name, k.Label)
		}
		labels[k.Label] = true
		if k.KeyEnv == "" {
			return fmt.Errorf("config: provider %q key %q needs key_env", p.Name, k.Label)
		}
		key, ok := os.LookupEnv(k.KeyEnv)
		if !ok || key == "" {
			return fmt.Errorf("config: env %s for provider %q key %q is unset", k.KeyEnv, p.Name, k.Label)
		}
		k.APIKey = key
		switch {
		case p.GigaChatAuth() && k.Scope == "":
			k.Scope = p.GigaChat.Scope
		case !p.GigaChatAuth() && k.Scope != "":
			return fmt.Errorf("config: provider %q key %q sets scope without auth: gigachat", p.Name, k.Label)
		}
		for _, project := range k.Projects {
			if project == "" {
				return fmt.Errorf("config: provider %q key %q lists an empty project", p.Name, k.Label)
			}
			if other, dup := boundTo[project]; dup {
				return fmt.Errorf("config: provider %q binds project %q to both %q and %q", p.Name, project, other, k.Label)
			}
			boundTo[project] = k.Label
		}
	}
	if !labels[p.DefaultKey] {
		return fmt.Errorf("config: provider %q default_key %q names no key", p.Name, p.DefaultKey)
	}
	if len(p.Fallback().Projects) > 0 {
		return fmt.Errorf("config: provider %q default_key %q must not list projects", p.Name, p.DefaultKey)
	}
	return nil
}

// checkBaseURL requires an absolute http(s) URL with a host. A bare
// "host:port" is rejected with the exact fix rather than given a scheme
// silently: whether the provider key travels over plain http or TLS must be
// the operator's explicit choice. Without this, "localhost:8000" parsed as
// scheme "localhost" with no host and failed only at request time.
func checkBaseURL(raw string) error {
	if !strings.Contains(raw, "://") {
		return fmt.Errorf("base_url %q needs a scheme, e.g. %q (or https:// if it serves TLS)", raw, "http://"+raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("base_url %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("base_url %q must use http or https", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("base_url %q has no host", raw)
	}
	return nil
}
