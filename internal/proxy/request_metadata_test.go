package proxy

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestExtractRequestMetadataCapturesBodyPinReasoningAndLimit(t *testing.T) {
	raw := []byte(`{"model":"deepseek/deepseek-v4-flash","stream":false,"max_tokens":16384,"messages":[{"content":"secret prompt"}],"provider":{"only":["deepinfra"],"allow_fallbacks":false},"reasoning":{"effort":"max"}}`)

	got := extractRequestMetadata(raw)

	if got.Version != 1 || !got.Complete || got.CoreTruncated {
		t.Fatalf("capture state = version:%d complete:%v core_truncated:%v", got.Version, got.Complete, got.CoreTruncated)
	}
	if got.Model != "deepseek/deepseek-v4-flash" || got.Stream {
		t.Errorf("core fields = model:%q stream:%v", got.Model, got.Stream)
	}
	assertStringPointer(t, "ModelBase", got.ModelBase, "deepseek/deepseek-v4-flash")
	assertStringPointer(t, "ReasoningEffort", got.ReasoningEffort, "max")
	assertInt64Pointer(t, "MaxTokens", got.MaxTokens, 16384)
	if !reflect.DeepEqual(got.ProviderOnly, []string{"deepinfra"}) {
		t.Errorf("ProviderOnly = %#v", got.ProviderOnly)
	}
	assertBoolPointer(t, "ProviderAllowFallbacks", got.ProviderAllowFallbacks, false)
	if got.ModelProvider != nil || got.ModelProviderAllowFallbacks != nil {
		t.Errorf("unexpected model-suffix controls: %#v/%#v", got.ModelProvider, got.ModelProviderAllowFallbacks)
	}
}

func TestExtractRequestMetadataCapturesTopLevelReasoningEffort(t *testing.T) {
	got := extractRequestMetadata([]byte(`{"model":"glm-5.3-flash","stream":true,"reasoning_effort":"high"}`))

	if !got.Complete {
		t.Fatal("complete DSLab-style request metadata was marked incomplete")
	}
	assertStringPointer(t, "ReasoningEffort", got.ReasoningEffort, "high")
}

func TestExtractRequestMetadataCapturesModelSuffixPin(t *testing.T) {
	raw := []byte(`{"model":"deepseek/deepseek-v4-flash@provider=deepinfra&allow_fallbacks=false","max_tokens":64}`)

	got := extractRequestMetadata(raw)

	if !got.Complete {
		t.Fatal("complete request metadata was marked incomplete")
	}
	if got.Model != "deepseek/deepseek-v4-flash@provider=deepinfra&allow_fallbacks=false" {
		t.Errorf("raw Model changed to %q", got.Model)
	}
	assertStringPointer(t, "ModelBase", got.ModelBase, "deepseek/deepseek-v4-flash")
	assertStringPointer(t, "ModelProvider", got.ModelProvider, "deepinfra")
	assertBoolPointer(t, "ModelProviderAllowFallbacks", got.ModelProviderAllowFallbacks, false)
	assertInt64Pointer(t, "MaxTokens", got.MaxTokens, 64)
}

func TestExtractRequestMetadataKeepsBothPinSources(t *testing.T) {
	raw := []byte(`{"model":"m@provider=parasail&allow_fallbacks=false","provider":{"only":["deepinfra"],"allow_fallbacks":false}}`)

	got := extractRequestMetadata(raw)

	if !got.Complete || !reflect.DeepEqual(got.ProviderOnly, []string{"deepinfra"}) {
		t.Fatalf("body metadata = complete:%v only:%#v", got.Complete, got.ProviderOnly)
	}
	assertStringPointer(t, "ModelProvider", got.ModelProvider, "parasail")
	assertBoolPointer(t, "ProviderAllowFallbacks", got.ProviderAllowFallbacks, false)
	assertBoolPointer(t, "ModelProviderAllowFallbacks", got.ModelProviderAllowFallbacks, false)
}

func TestSplitModelRouteRequiresRecognisedQueryAndDecodesValues(t *testing.T) {
	base, provider, fallbacks := splitModelRoute("vendor/model@provider=DeepInfra%20US&allow_fallbacks=true")
	if base != "vendor/model" {
		t.Errorf("base = %q", base)
	}
	assertStringPointer(t, "provider", provider, "DeepInfra US")
	assertBoolPointer(t, "fallbacks", fallbacks, true)

	base, provider, fallbacks = splitModelRoute("vendor/model@revision")
	if base != "vendor/model@revision" || provider != nil || fallbacks != nil {
		t.Errorf("ordinary revision misparsed: %q %#v %#v", base, provider, fallbacks)
	}
}

func TestExtractRequestMetadataDistinguishesAbsentEffortFromIncomplete(t *testing.T) {
	complete := extractRequestMetadata([]byte(`{"model":"m","messages":[]}`))
	if !complete.Complete || complete.ReasoningEffort != nil {
		t.Errorf("complete absent effort = complete:%v effort:%#v", complete.Complete, complete.ReasoningEffort)
	}

	incomplete := extractRequestMetadata([]byte(`{"model":"m","reasoning":{"effort":"high"}`))
	if incomplete.Complete {
		t.Error("unfinished top-level object marked complete")
	}
}

func TestExtractRequestMetadataRejectsUnsafeMetadataShapes(t *testing.T) {
	tooLong := strings.Repeat("x", 257)
	providers := make([]string, 33)
	for i := range providers {
		providers[i] = "p"
	}
	providerJSON, err := json.Marshal(providers)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name string
		raw  string
	}{
		{"reasoning wrong type", `{"model":"m","reasoning":{"effort":7}}`},
		{"max tokens fractional", `{"model":"m","max_tokens":1.5}`},
		{"too long effort", `{"model":"m","reasoning":{"effort":"` + tooLong + `"}}`},
		{"too many providers", `{"model":"m","provider":{"only":` + string(providerJSON) + `}}`},
		{"truncated provider", `{"model":"m","provider":{"only":["deepinfra"]`},
		{"trailing garbage", `{"model":"m"}not-json`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := extractRequestMetadata([]byte(tt.raw)); got.Complete {
				t.Errorf("unsafe/incomplete metadata marked complete: %#v", got)
			}
		})
	}
}

func TestExtractRequestMetadataPreservesRawModelWhenMetadataCapIsExceeded(t *testing.T) {
	longModel := strings.Repeat("m", 257)
	got := extractRequestMetadata([]byte(`{"model":"` + longModel + `","stream":false}`))

	if got.Model != longModel {
		t.Errorf("raw Model length = %d, want %d", len(got.Model), len(longModel))
	}
	if got.Complete {
		t.Error("over-cap model must make optional metadata incomplete")
	}
	if got.CoreTruncated {
		t.Error("fully observed model/stream must keep core metadata trustworthy")
	}
}

func TestExtractRequestMetadataNeverRetainsSkippedContent(t *testing.T) {
	const promptMarker = "PROMPT-MARKER-DO-NOT-STORE"
	const toolMarker = "TOOL-MARKER-DO-NOT-STORE"
	raw := []byte(`{"model":"m","messages":[{"content":"` + promptMarker + `"}],"tools":[{"description":"` + toolMarker + `"}]}`)

	got := extractRequestMetadata(raw)
	blob, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(blob), promptMarker) || strings.Contains(string(blob), toolMarker) {
		t.Fatalf("skipped content leaked into metadata: %s", blob)
	}
}

func assertStringPointer(t *testing.T, name string, got *string, want string) {
	t.Helper()
	if got == nil || *got != want {
		t.Errorf("%s = %#v, want %q", name, got, want)
	}
}

func assertBoolPointer(t *testing.T, name string, got *bool, want bool) {
	t.Helper()
	if got == nil || *got != want {
		t.Errorf("%s = %#v, want %v", name, got, want)
	}
}

func assertInt64Pointer(t *testing.T, name string, got *int64, want int64) {
	t.Helper()
	if got == nil || *got != want {
		t.Errorf("%s = %#v, want %d", name, got, want)
	}
}
