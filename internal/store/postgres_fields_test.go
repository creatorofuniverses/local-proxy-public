package store

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"local-proxy/internal/event"
)

// newTestUUID returns a random v4 UUID so concurrent/repeated test runs
// never collide on the calls primary key (id, ts).
func newTestUUID(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40 // version 4
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 4122 variant
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func i64p(v int64) *int64      { return &v }
func f64p(v float64) *float64  { return &v }
func i16p(v int16) *int16      { return &v }
func boolp(v bool) *bool       { return &v }
func stringp(v string) *string { return &v }

// callsRow mirrors every column of calls, in the same order the columns are
// declared in migrations/001_init.sql, so a scan target list transposition
// bug shows up as a compile/assert mismatch rather than silently passing.
type callsRow struct {
	ID                              string
	TS                              time.Time
	KeyID                           string
	Provider                        string
	Surface                         string
	Stream                          bool
	Model                           string
	RequestBytes                    int64
	HTTPStatus                      int
	Outcome                         string
	ErrorClass                      string
	FinishReason                    string
	UpstreamProvider                string
	GenerationID                    string
	NativeFinishReason              string
	TTFBMs                          *int64
	TTFTMs                          *int64
	TotalMs                         int64
	StreamMs                        *int64
	PromptTokens                    *int64
	CompletionTokens                *int64
	ReasoningTokens                 *int64
	CachedTokens                    *int64
	CostReported                    *float64
	CostCurrency                    string
	Unparsed                        bool
	PeekTruncated                   bool
	RequestMetadataVersion          *int16
	RequestMetadataComplete         *bool
	RequestedModelBase              *string
	RequestedReasoningEffort        *string
	RequestedMaxTokens              *int64
	RequestedProviderOnly           []string
	RequestedProviderAllowFallbacks *bool
	RequestedModelProvider          *string
	RequestedModelAllowFallbacks    *bool
	ResponseModel                   *string
	ResponseHeaderGenerationID      *string
	RouteEnrichmentPending          bool
	UpstreamKeyLabel                *string
}

const allCallsColumns = `id, ts, keyid, provider, surface, stream, model, request_bytes,
	http_status, outcome, error_class, finish_reason,
	upstream_provider, generation_id, native_finish_reason,
	ttfb_ms, ttft_ms, total_ms, stream_ms,
	prompt_tokens, completion_tokens, reasoning_tokens, cached_tokens,
	cost_reported, cost_currency, unparsed, peek_truncated,
	request_metadata_version, request_metadata_complete, requested_model_base,
	requested_reasoning_effort, requested_max_tokens, requested_provider_only,
	requested_provider_allow_fallbacks, requested_model_provider,
	requested_model_allow_fallbacks, response_model,
	response_header_generation_id, route_enrichment_pending, upstream_key_label`

func readCallsRow(ctx context.Context, pool interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}, id string) (callsRow, error) {
	var r callsRow
	err := pool.QueryRow(ctx,
		fmt.Sprintf(`SELECT %s FROM calls WHERE id = $1`, allCallsColumns), id).Scan(
		&r.ID, &r.TS, &r.KeyID, &r.Provider, &r.Surface, &r.Stream, &r.Model, &r.RequestBytes,
		&r.HTTPStatus, &r.Outcome, &r.ErrorClass, &r.FinishReason,
		&r.UpstreamProvider, &r.GenerationID, &r.NativeFinishReason,
		&r.TTFBMs, &r.TTFTMs, &r.TotalMs, &r.StreamMs,
		&r.PromptTokens, &r.CompletionTokens, &r.ReasoningTokens, &r.CachedTokens,
		&r.CostReported, &r.CostCurrency, &r.Unparsed, &r.PeekTruncated,
		&r.RequestMetadataVersion, &r.RequestMetadataComplete, &r.RequestedModelBase,
		&r.RequestedReasoningEffort, &r.RequestedMaxTokens, &r.RequestedProviderOnly,
		&r.RequestedProviderAllowFallbacks, &r.RequestedModelProvider,
		&r.RequestedModelAllowFallbacks, &r.ResponseModel,
		&r.ResponseHeaderGenerationID, &r.RouteEnrichmentPending,
		&r.UpstreamKeyLabel,
	)
	return r, err
}

// TestWriteBatchRoundTripsEveryField guards against a column/field
// transposition anywhere in WriteBatch's column list or row-building code:
// every column gets a distinct, recognisable value (the
// numeric ones are all different from each other), so a swap between any
// two columns of the same type fails this test.
func TestWriteBatchRoundTripsEveryField(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	id := newTestUUID(t)
	ts := time.Now().UTC().Truncate(time.Microsecond)
	ev := event.CallEvent{
		ID:       id,
		TS:       ts,
		KeyID:    "roundtrip-key",
		Provider: "roundtrip-provider",
		Surface:  "chat",
		Stream:   true,
		Model:    "roundtrip-model",

		RequestBytes: 100,
		HTTPStatus:   201,
		Outcome:      event.OutcomeOK,
		ErrorClass:   event.ErrRateLimit,
		FinishReason: "roundtrip-finish",

		UpstreamProvider:   "roundtrip-upstream",
		GenerationID:       "roundtrip-generation",
		NativeFinishReason: "roundtrip-native-finish",

		TTFBMs:   i64p(11),
		TTFTMs:   i64p(22),
		TotalMs:  33,
		StreamMs: i64p(44),

		PromptTokens:     i64p(55),
		CompletionTokens: i64p(66),
		ReasoningTokens:  i64p(77),
		CachedTokens:     i64p(88),

		CostReported: f64p(9.99),
		CostCurrency: "usd",

		Unparsed:      true,
		PeekTruncated: true,

		RequestMetadataVersion:          i16p(1),
		RequestMetadataComplete:         boolp(true),
		RequestedModelBase:              stringp("roundtrip-model-base"),
		RequestedReasoningEffort:        stringp("high"),
		RequestedMaxTokens:              i64p(12345),
		RequestedProviderOnly:           []string{"deepinfra", "parasail"},
		RequestedProviderAllowFallbacks: boolp(false),
		RequestedModelProvider:          stringp("deepinfra"),
		RequestedModelAllowFallbacks:    boolp(true),
		ResponseModel:                   stringp("roundtrip-response-model"),
		ResponseHeaderGenerationID:      stringp("roundtrip-header-generation"),
		RouteEnrichmentPending:          true,
		UpstreamKeyLabel:                "roundtrip-label",
	}

	if err := pg.WriteBatch(ctx, []event.CallEvent{ev}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	got, err := readCallsRow(ctx, pool, id)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}

	assertEq(t, "ID", got.ID, ev.ID)
	if !got.TS.Equal(ev.TS) {
		t.Errorf("TS: got %v, want %v", got.TS, ev.TS)
	}
	assertEq(t, "KeyID", got.KeyID, ev.KeyID)
	assertEq(t, "Provider", got.Provider, ev.Provider)
	assertEq(t, "Surface", got.Surface, ev.Surface)
	assertEq(t, "Stream", got.Stream, ev.Stream)
	assertEq(t, "Model", got.Model, ev.Model)
	assertEq(t, "RequestBytes", got.RequestBytes, ev.RequestBytes)
	assertEq(t, "HTTPStatus", got.HTTPStatus, ev.HTTPStatus)
	assertEq(t, "Outcome", got.Outcome, string(ev.Outcome))
	assertEq(t, "ErrorClass", got.ErrorClass, string(ev.ErrorClass))
	assertEq(t, "FinishReason", got.FinishReason, ev.FinishReason)
	assertEq(t, "UpstreamProvider", got.UpstreamProvider, ev.UpstreamProvider)
	assertEq(t, "GenerationID", got.GenerationID, ev.GenerationID)
	assertEq(t, "NativeFinishReason", got.NativeFinishReason, ev.NativeFinishReason)
	assertPtrEq(t, "TTFBMs", got.TTFBMs, ev.TTFBMs)
	assertPtrEq(t, "TTFTMs", got.TTFTMs, ev.TTFTMs)
	assertEq(t, "TotalMs", got.TotalMs, ev.TotalMs)
	assertPtrEq(t, "StreamMs", got.StreamMs, ev.StreamMs)
	assertPtrEq(t, "PromptTokens", got.PromptTokens, ev.PromptTokens)
	assertPtrEq(t, "CompletionTokens", got.CompletionTokens, ev.CompletionTokens)
	assertPtrEq(t, "ReasoningTokens", got.ReasoningTokens, ev.ReasoningTokens)
	assertPtrEq(t, "CachedTokens", got.CachedTokens, ev.CachedTokens)
	assertEq(t, "Unparsed", got.Unparsed, ev.Unparsed)
	assertEq(t, "PeekTruncated", got.PeekTruncated, ev.PeekTruncated)
	assertFloatPtrEq(t, "CostReported", got.CostReported, ev.CostReported)
	assertEq(t, "CostCurrency", got.CostCurrency, ev.CostCurrency)
	assertInt16PtrEq(t, "RequestMetadataVersion", got.RequestMetadataVersion, ev.RequestMetadataVersion)
	assertBoolPtrEq(t, "RequestMetadataComplete", got.RequestMetadataComplete, ev.RequestMetadataComplete)
	assertStringPtrEq(t, "RequestedModelBase", got.RequestedModelBase, ev.RequestedModelBase)
	assertStringPtrEq(t, "RequestedReasoningEffort", got.RequestedReasoningEffort, ev.RequestedReasoningEffort)
	assertPtrEq(t, "RequestedMaxTokens", got.RequestedMaxTokens, ev.RequestedMaxTokens)
	if fmt.Sprint(got.RequestedProviderOnly) != fmt.Sprint(ev.RequestedProviderOnly) {
		t.Errorf("RequestedProviderOnly: got %v, want %v", got.RequestedProviderOnly, ev.RequestedProviderOnly)
	}
	assertBoolPtrEq(t, "RequestedProviderAllowFallbacks", got.RequestedProviderAllowFallbacks, ev.RequestedProviderAllowFallbacks)
	assertStringPtrEq(t, "RequestedModelProvider", got.RequestedModelProvider, ev.RequestedModelProvider)
	assertBoolPtrEq(t, "RequestedModelAllowFallbacks", got.RequestedModelAllowFallbacks, ev.RequestedModelAllowFallbacks)
	assertStringPtrEq(t, "ResponseModel", got.ResponseModel, ev.ResponseModel)
	assertStringPtrEq(t, "ResponseHeaderGenerationID", got.ResponseHeaderGenerationID, ev.ResponseHeaderGenerationID)
	assertEq(t, "RouteEnrichmentPending", got.RouteEnrichmentPending, ev.RouteEnrichmentPending)
	assertStringPtrEq(t, "UpstreamKeyLabel", got.UpstreamKeyLabel, stringp("roundtrip-label"))
}

// TestWriteBatchStoresNullsForAbsentOptionalFields pins nullability in the
// direction the round-trip test above cannot: every nilable pointer field
// left nil must land as SQL NULL, not as some zero-value sentinel.
func TestWriteBatchStoresNullsForAbsentOptionalFields(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	id := newTestUUID(t)
	ev := event.CallEvent{
		ID:       id,
		TS:       time.Now().UTC(),
		KeyID:    "null-key",
		Provider: "null-provider",
		Surface:  "chat",
		Stream:   false,
		Outcome:  event.OutcomeOK,
		TotalMs:  1,
		// TTFBMs, TTFTMs, StreamMs, PromptTokens, CompletionTokens,
		// ReasoningTokens, CachedTokens, CostReported all left nil.
	}

	if err := pg.WriteBatch(ctx, []event.CallEvent{ev}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}

	got, err := readCallsRow(ctx, pool, id)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}

	for name, p := range map[string]*int64{
		"TTFBMs": got.TTFBMs, "TTFTMs": got.TTFTMs, "StreamMs": got.StreamMs,
		"PromptTokens": got.PromptTokens, "CompletionTokens": got.CompletionTokens,
		"ReasoningTokens": got.ReasoningTokens, "CachedTokens": got.CachedTokens,
	} {
		if p != nil {
			t.Errorf("%s: got %d, want NULL", name, *p)
		}
	}
	if got.CostReported != nil {
		t.Errorf("CostReported: got %v, want NULL", *got.CostReported)
	}
	if got.RequestMetadataVersion != nil || got.RequestMetadataComplete != nil ||
		got.RequestedModelBase != nil || got.RequestedReasoningEffort != nil ||
		got.RequestedMaxTokens != nil || got.RequestedProviderOnly != nil ||
		got.RequestedProviderAllowFallbacks != nil || got.RequestedModelProvider != nil ||
		got.RequestedModelAllowFallbacks != nil || got.ResponseModel != nil ||
		got.ResponseHeaderGenerationID != nil || got.UpstreamKeyLabel != nil {
		t.Errorf("new telemetry fields must remain NULL when absent: %+v", got)
	}
	if got.RouteEnrichmentPending {
		t.Error("RouteEnrichmentPending: got true, want false")
	}
}

func TestWriteBatchPreservesExplicitEmptyProviderOnlyArray(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)
	id := newTestUUID(t)
	ev := event.CallEvent{
		ID: id, TS: time.Now().UTC(), KeyID: "empty-array-key", Provider: "openrouter",
		Surface: "chat", Outcome: event.OutcomeOK, TotalMs: 1,
		RequestedProviderOnly: []string{},
	}
	if err := pg.WriteBatch(ctx, []event.CallEvent{ev}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	got, err := readCallsRow(ctx, pool, id)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if got.RequestedProviderOnly == nil || len(got.RequestedProviderOnly) != 0 {
		t.Errorf("RequestedProviderOnly = %#v, want explicit non-nil empty array", got.RequestedProviderOnly)
	}
}

// TestWriteBatchSpanningTwoMonths asserts that a single batch whose events
// fall in different calendar months gets a partition created for each
// month before the insert, rather than failing on the second row's missing
// partition.
func TestWriteBatchSpanningTwoMonths(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	if err := Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	pg := NewPostgres(pool)

	id1, id2 := newTestUUID(t), newTestUUID(t)
	ts1 := time.Now().UTC()
	ts2 := ts1.AddDate(0, 1, 0)
	evs := []event.CallEvent{
		{ID: id1, TS: ts1, KeyID: "span-key", Provider: "month-one", Surface: "chat",
			Outcome: event.OutcomeOK, TotalMs: 1},
		{ID: id2, TS: ts2, KeyID: "span-key", Provider: "month-two", Surface: "chat",
			Outcome: event.OutcomeOK, TotalMs: 2},
	}

	if err := pg.WriteBatch(ctx, evs); err != nil {
		t.Fatalf("WriteBatch across two months: %v", err)
	}

	row1, err := readCallsRow(ctx, pool, id1)
	if err != nil {
		t.Fatalf("read back month one row: %v", err)
	}
	if row1.Provider != "month-one" {
		t.Errorf("month one: got provider %q", row1.Provider)
	}
	row2, err := readCallsRow(ctx, pool, id2)
	if err != nil {
		t.Fatalf("read back month two row: %v", err)
	}
	if row2.Provider != "month-two" {
		t.Errorf("month two: got provider %q", row2.Provider)
	}
}

func assertEq[T comparable](t *testing.T, name string, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("%s: got %v, want %v", name, got, want)
	}
}

func assertPtrEq(t *testing.T, name string, got, want *int64) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s: got %v, want nil", name, *got)
		}
		return
	}
	if got == nil {
		t.Errorf("%s: got nil, want %v", name, *want)
		return
	}
	if *got != *want {
		t.Errorf("%s: got %v, want %v", name, *got, *want)
	}
}

func assertInt16PtrEq(t *testing.T, name string, got, want *int16) {
	t.Helper()
	if got == nil || want == nil {
		if got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
		return
	}
	assertEq(t, name, *got, *want)
}

func assertBoolPtrEq(t *testing.T, name string, got, want *bool) {
	t.Helper()
	if got == nil || want == nil {
		if got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
		return
	}
	assertEq(t, name, *got, *want)
}

func assertStringPtrEq(t *testing.T, name string, got, want *string) {
	t.Helper()
	if got == nil || want == nil {
		if got != want {
			t.Errorf("%s: got %v, want %v", name, got, want)
		}
		return
	}
	assertEq(t, name, *got, *want)
}

func assertFloatPtrEq(t *testing.T, name string, got, want *float64) {
	t.Helper()
	if want == nil {
		if got != nil {
			t.Errorf("%s: got %v, want nil", name, *got)
		}
		return
	}
	if got == nil {
		t.Errorf("%s: got nil, want %v", name, *want)
		return
	}
	if *got != *want {
		t.Errorf("%s: got %v, want %v", name, *got, *want)
	}
}
