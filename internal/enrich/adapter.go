package enrich

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	maxLookupResponseBytes = 1 << 20
	maxRetryAfter          = time.Hour
	maxTypedStringBytes    = 255
)

type Adapter interface {
	Router() string
	Source() string
	Version() int16
	Lookup(context.Context, string) (Result, *Failure)
}

type adapterBase struct {
	router, source string
	version        int16
	origin         url.URL
	apiKey         string
	client         *http.Client
}

func NewAdapter(router, baseURL, apiKey string, client *http.Client) (Adapter, error) {
	source, version, ok := routerDefinition(router)
	if !ok {
		return nil, errors.New("unsupported enrichment adapter")
	}
	parsed, err := url.Parse(baseURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return nil, errors.New("invalid enrichment base URL")
	}
	if client == nil {
		client = http.DefaultClient
	}
	// Never let a vendor redirect carry the lookup credential away from the
	// configured origin. Copy the client so callers keep their own policy.
	safeClient := *client
	safeClient.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	base := adapterBase{
		router: router, source: source, version: version,
		origin: url.URL{Scheme: parsed.Scheme, Host: parsed.Host},
		apiKey: apiKey, client: &safeClient,
	}
	switch router {
	case "openrouter":
		return &openRouterAdapter{adapterBase: base}, nil
	case "polzaai":
		return &polzaAdapter{adapterBase: base}, nil
	case "alltokens":
		return &allTokensAdapter{adapterBase: base}, nil
	default:
		panic("validated adapter missing implementation")
	}
}

func (a *adapterBase) Router() string { return a.router }
func (a *adapterBase) Source() string { return a.source }
func (a *adapterBase) Version() int16 { return a.version }

func (a *adapterBase) lookupURL(path string, query url.Values) url.URL {
	u := a.origin
	u.Path = path
	u.RawQuery = query.Encode()
	return u
}

func (a *adapterBase) lookupPathURL(pathPrefix, id string) url.URL {
	u := a.origin
	u.Path = pathPrefix + "/" + id
	u.RawPath = pathPrefix + "/" + url.PathEscape(id)
	return u
}

func (a *adapterBase) get(ctx context.Context, target url.URL) ([]byte, *Failure) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, &Failure{Class: ErrorSchema}
	}
	req.Header.Set("Authorization", "Bearer "+a.apiKey)
	req.Header.Set("Accept", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
			return nil, &Failure{Class: ErrorTimeout}
		}
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return nil, &Failure{Class: ErrorTimeout}
		}
		return nil, &Failure{Class: ErrorConnection}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxLookupResponseBytes+1))
	if failure := classifyHTTPStatus(resp.StatusCode, resp.Header.Get("Retry-After"), time.Now()); failure != nil {
		return nil, failure
	}
	if readErr != nil {
		return nil, &Failure{Class: ErrorConnection}
	}
	if len(body) > maxLookupResponseBytes {
		return nil, &Failure{Class: ErrorSchema}
	}
	return body, nil
}

func classifyHTTPStatus(status int, retryAfter string, now time.Time) *Failure {
	switch {
	case status >= 200 && status < 300:
		return nil
	case status == http.StatusNotFound:
		return &Failure{Class: ErrorNotFound}
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return &Failure{Class: ErrorAuth}
	case status == http.StatusTooManyRequests:
		return &Failure{Class: ErrorRateLimit, RetryAfter: parseRetryAfter(retryAfter, now)}
	case status >= 500:
		return &Failure{Class: ErrorServer}
	default:
		return &Failure{Class: ErrorSchema}
	}
}

func parseRetryAfter(raw string, now time.Time) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if seconds, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if seconds <= 0 {
			return 0
		}
		return min(time.Duration(seconds)*time.Second, maxRetryAfter)
	}
	when, err := http.ParseTime(raw)
	if err != nil || !when.After(now) {
		return 0
	}
	return min(when.Sub(now), maxRetryAfter)
}

func validLookupID(id string) (string, bool) {
	id = strings.TrimSpace(id)
	return id, id != "" && len(id) <= maxLookupIDBytes
}

func typedString(value string) (string, bool) {
	value = strings.TrimSpace(value)
	return value, value != "" && len(value) <= maxTypedStringBytes
}

func validCount(value *int64) bool { return value == nil || *value >= 0 }

func validCost(value *float64) bool { return value == nil || *value >= 0 }
