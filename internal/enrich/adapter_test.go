package enrich

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProviderAdaptersDecodeTypedSuccess(t *testing.T) {
	tests := []struct {
		name, router, path, query, body, wantProvider, wantModel, wantCurrency string
		wantPrompt, wantCompletion, wantReasoning, wantCached                  int64
		wantCost                                                               float64
		wantAttempts, wantReportedAttempts                                     int
	}{
		{
			name: "openrouter", router: "openrouter", path: "/api/v1/generation", query: "id=gen-123",
			body:         `{"data":{"provider_name":"Z.AI","model":"z-ai/glm-4.5","native_finish_reason":"stop","native_tokens_prompt":11,"native_tokens_completion":12,"native_tokens_reasoning":13,"native_tokens_cached":14,"total_cost":0.125,"provider_responses":[{"provider_name":"First","model_permaslug":"m1","status":500},{"provider_name":"Z.AI","status":200}],"unknown":{"private":"PRIVATE-PROMPT"}}}`,
			wantProvider: "Z.AI", wantModel: "z-ai/glm-4.5", wantCurrency: "credits",
			wantPrompt: 11, wantCompletion: 12, wantReasoning: 13, wantCached: 14, wantCost: .125, wantAttempts: 2,
		},
		{
			name: "polza", router: "polzaai", path: "/api/v1/history/generations/polza-id",
			body:         `{"finalEndpointSlug":"z-ai","finishReason":"stop","usage":{"prompt_tokens":21,"completion_tokens":22,"reasoning_tokens":23,"cached_tokens":24},"clientCost":"1.5","attemptsCount":3,"extra":"PRIVATE-PROMPT"}`,
			wantProvider: "z-ai", wantCurrency: "rub",
			wantPrompt: 21, wantCompletion: 22, wantReasoning: 23, wantCached: 24, wantCost: 1.5, wantReportedAttempts: 3,
		},
		{
			name: "alltokens", router: "alltokens", path: "/api/v1/route/explain", query: "generation_id=all-id",
			body:         `{"provider_name":"Anthropic","model":"claude-sonnet","total_cost":999,"decision_reason":"PRIVATE-PROMPT","unknown":true}`,
			wantProvider: "Anthropic", wantModel: "claude-sonnet",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, suffix := range []string{"", "/api/v1"} {
				t.Run("base"+strings.ReplaceAll(suffix, "/", "_"), func(t *testing.T) {
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.Method != http.MethodGet || r.URL.Path != tt.path || r.URL.RawQuery != tt.query {
							t.Errorf("request = %s %s?%s, want GET %s?%s", r.Method, r.URL.Path, r.URL.RawQuery, tt.path, tt.query)
						}
						if got := r.Header.Get("Authorization"); got != "Bearer real-secret" {
							t.Errorf("Authorization = %q", got)
						}
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprint(w, tt.body)
					}))
					defer server.Close()
					adapter, err := NewAdapter(tt.router, server.URL+suffix, "real-secret", server.Client())
					if err != nil {
						t.Fatalf("NewAdapter: %v", err)
					}
					lookupID := map[string]string{"openrouter": "gen-123", "polzaai": "polza-id", "alltokens": "all-id"}[tt.router]
					got, failure := adapter.Lookup(context.Background(), lookupID)
					if failure != nil {
						t.Fatalf("Lookup failure: %+v", failure)
					}
					if got.Provider != tt.wantProvider || got.Model != tt.wantModel || got.CostCurrency != tt.wantCurrency {
						t.Errorf("result provider/model/currency = %q/%q/%q", got.Provider, got.Model, got.CostCurrency)
					}
					assertAdapterInt64(t, "prompt", got.PromptTokens, tt.wantPrompt)
					assertAdapterInt64(t, "completion", got.CompletionTokens, tt.wantCompletion)
					assertAdapterInt64(t, "reasoning", got.ReasoningTokens, tt.wantReasoning)
					assertAdapterInt64(t, "cached", got.CachedTokens, tt.wantCached)
					if tt.wantCurrency == "" {
						if got.Cost != nil {
							t.Errorf("undocumented cost stored: %v", *got.Cost)
						}
					} else if got.Cost == nil || *got.Cost != tt.wantCost {
						t.Errorf("cost = %v, want %v", got.Cost, tt.wantCost)
					}
					if len(got.Attempts) != tt.wantAttempts {
						t.Errorf("attempts = %+v, want %d", got.Attempts, tt.wantAttempts)
					}
					if tt.wantReportedAttempts == 0 {
						if got.ReportedAttemptCount != nil {
							t.Errorf("reported attempts = %v, want nil", *got.ReportedAttemptCount)
						}
					} else if got.ReportedAttemptCount == nil || *got.ReportedAttemptCount != tt.wantReportedAttempts {
						t.Errorf("reported attempts = %v, want %d", got.ReportedAttemptCount, tt.wantReportedAttempts)
					}
				})
			}
		})
	}
}

func TestAdapterHTTPFailureClassesAreBounded(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		retryAfter string
		want       ErrorClass
		wantDelay  time.Duration
	}{
		{"not found", 404, "", ErrorNotFound, 0},
		{"unauthorized", 401, "", ErrorAuth, 0},
		{"forbidden", 403, "", ErrorAuth, 0},
		{"rate limit seconds", 429, "12", ErrorRateLimit, 12 * time.Second},
		{"rate limit invalid", 429, "definitely-not-a-date", ErrorRateLimit, 0},
		{"server", 503, "", ErrorServer, 0},
		{"other client status", 418, "", ErrorSchema, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}
				w.WriteHeader(tt.status)
				fmt.Fprint(w, `{"error":"VENDOR-SECRET-ERROR"}`)
			}))
			defer server.Close()
			adapter, err := NewAdapter("openrouter", server.URL, "secret", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			_, failure := adapter.Lookup(context.Background(), "gen-test")
			if failure == nil || failure.Class != tt.want || failure.RetryAfter != tt.wantDelay {
				t.Fatalf("failure = %+v, want class=%q delay=%s", failure, tt.want, tt.wantDelay)
			}
			if strings.Contains(fmt.Sprintf("%+v", failure), "VENDOR-SECRET-ERROR") {
				t.Fatal("failure retained vendor error body")
			}
		})
	}
}

func TestAdapterRejectsMissingMalformedAndOversizedSuccess(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       ErrorClass
	}{
		{"missing provider", `{"data":{"model":"m","private":"PRIVATE-PROMPT"}}`, ErrorNotReady},
		{"malformed", `{"data":`, ErrorSchema},
		{"oversized", `{"data":{"provider_name":"x","padding":"` + strings.Repeat("z", maxLookupResponseBytes) + `"}}`, ErrorSchema},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			adapter, err := NewAdapter("openrouter", server.URL, "secret", server.Client())
			if err != nil {
				t.Fatal(err)
			}
			_, failure := adapter.Lookup(context.Background(), "gen-test")
			if failure == nil || failure.Class != tc.want {
				t.Fatalf("failure = %+v, want %q", failure, tc.want)
			}
			if strings.Contains(fmt.Sprintf("%+v", failure), "PRIVATE-PROMPT") {
				t.Fatal("failure retained decoded response fields")
			}
		})
	}
}

func TestAdapterRejectsUnsafeConfigurationAndLookupID(t *testing.T) {
	for _, base := range []string{"https://user:password@example.com/api/v1", "ftp://example.com", "://bad"} {
		if _, err := NewAdapter("openrouter", base, "secret", http.DefaultClient); err == nil {
			t.Errorf("base URL %q unexpectedly accepted", base)
		}
	}
	if _, err := NewAdapter("renamed-openrouter", "https://example.com", "secret", http.DefaultClient); err == nil {
		t.Fatal("unsupported adapter name unexpectedly accepted")
	}
	adapter, err := NewAdapter("polzaai", "https://example.com", "secret", http.DefaultClient)
	if err != nil {
		t.Fatal(err)
	}
	if _, failure := adapter.Lookup(context.Background(), strings.Repeat("x", 256)); failure == nil || failure.Class != ErrorSchema {
		t.Fatalf("oversized lookup id failure = %+v", failure)
	}
}

func TestAdapterDoesNotFollowRedirectWithCredential(t *testing.T) {
	credentialSeen := false
	target := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		credentialSeen = r.Header.Get("Authorization") != ""
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusFound)
	}))
	defer origin.Close()
	adapter, err := NewAdapter("openrouter", origin.URL, "must-not-leak", origin.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, failure := adapter.Lookup(context.Background(), "gen-redirect")
	if failure == nil || failure.Class != ErrorSchema {
		t.Fatalf("redirect failure = %+v, want schema", failure)
	}
	if credentialSeen {
		t.Fatal("lookup credential followed a redirect to another origin")
	}
}

func assertAdapterInt64(t *testing.T, name string, got *int64, want int64) {
	t.Helper()
	if want == 0 {
		if got != nil {
			t.Errorf("%s = %d, want nil", name, *got)
		}
		return
	}
	if got == nil || *got != want {
		t.Errorf("%s = %v, want %d", name, got, want)
	}
}
