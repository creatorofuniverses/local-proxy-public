package enrich

import (
	"strings"
	"testing"
)

func TestSelectLookupID(t *testing.T) {
	tests := []struct {
		name, provider, surface, headerID, bodyID string
		wantValue, wantSource                     string
		wantOK                                    bool
	}{
		{"openrouter chat prefers header", "openrouter", "chat", " gen-header ", "gen-body", "gen-header", SourceResponseHeader, true},
		{"openrouter messages accepts header", "openrouter", "messages", "gen-header", "msg_body", "gen-header", SourceResponseHeader, true},
		{"openrouter other rejects header", "openrouter", "other", "gen-header", "", "", "", false},
		{"openrouter chat accepts documented body id", "openrouter", "chat", "", " gen-body ", "gen-body", SourceResponseBody, true},
		{"openrouter messages rejects body id", "openrouter", "messages", "", "gen-body", "", "", false},
		{"openrouter rejects non generation body id", "openrouter", "chat", "", "msg_body", "", "", false},
		{"polza chat accepts body id", "polzaai", "chat", "foreign-header", " gen_polza ", "gen_polza", SourceResponseBody, true},
		{"polza messages rejects anthropic body id", "polzaai", "messages", "", "msg_polza", "", "", false},
		{"alltokens chat accepts body id", "alltokens", "chat", "foreign-header", "gen-alltokens", "gen-alltokens", SourceResponseBody, true},
		{"alltokens other rejects body id", "alltokens", "other", "", "gen-alltokens", "", "", false},
		{"routerai is unsupported", "routerai", "chat", "gen-header", "gen-body", "", "", false},
		{"renamed openrouter is unsupported", "my-openrouter", "chat", "gen-header", "gen-body", "", "", false},
		{"empty ids are rejected", "openrouter", "chat", "  ", "", "", "", false},
		{"255-byte id is accepted", "polzaai", "chat", "", strings.Repeat("a", 255), strings.Repeat("a", 255), SourceResponseBody, true},
		{"oversized id is rejected", "alltokens", "chat", "", strings.Repeat("a", 256), "", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := SelectLookupID(tt.provider, tt.surface, tt.headerID, tt.bodyID)
			if ok != tt.wantOK || got.Value != tt.wantValue || got.Source != tt.wantSource {
				t.Fatalf("SelectLookupID() = (%+v, %v), want value=%q source=%q ok=%v", got, ok, tt.wantValue, tt.wantSource, tt.wantOK)
			}
		})
	}
}
