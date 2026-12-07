// Package enrich owns provider-specific route lookup eligibility and the
// asynchronous enrichment worker. It never handles prompt or completion text.
package enrich

import "strings"

const (
	SourceResponseHeader = "response_header"
	SourceResponseBody   = "response_body"
	maxLookupIDBytes     = 255
)

// LookupID is the bounded generation identifier selected for a vendor metadata
// lookup and the literal response location it came from.
type LookupID struct {
	Value  string
	Source string
}

// SelectLookupID applies the closed, provider-specific eligibility rules. The
// canonical provider names are integration identifiers; renamed routes are
// intentionally treated as generic and do not receive enrichment.
func SelectLookupID(provider, surface, headerID, bodyID string) (LookupID, bool) {
	headerID = boundedID(headerID)
	bodyID = boundedID(bodyID)

	switch provider {
	case "openrouter":
		if (surface == "chat" || surface == "messages") && headerID != "" {
			return LookupID{Value: headerID, Source: SourceResponseHeader}, true
		}
		if surface == "chat" && strings.HasPrefix(bodyID, "gen-") {
			return LookupID{Value: bodyID, Source: SourceResponseBody}, true
		}
	case "polzaai", "alltokens":
		if surface == "chat" && bodyID != "" {
			return LookupID{Value: bodyID, Source: SourceResponseBody}, true
		}
	}

	return LookupID{}, false
}

func boundedID(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > maxLookupIDBytes {
		return ""
	}
	return value
}
