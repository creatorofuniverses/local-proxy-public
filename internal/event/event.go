package event

import "time"

type Outcome string

const (
	OutcomeOK            Outcome = "ok"
	OutcomeUpstreamError Outcome = "upstream_error"
	OutcomeTimeout       Outcome = "timeout"
	OutcomeClientAbort   Outcome = "client_abort"
	// OutcomeProxyError is reserved for a failure this proxy's own code
	// causes (as opposed to the upstream, the client, or a timeout) — see
	// the outcome table in the spec. Nothing in this codebase currently
	// emits it: internal/proxy/handler.go's finish() deliberately maps
	// every drop-the-connection case it can attribute to the upstream to
	// OutcomeUpstreamError instead, precisely so a router is never blamed
	// for this proxy's own bug (see the comment on that switch). It stays
	// in the vocabulary for when a genuine proxy-side failure needs a home
	// that is not upstream_error.
	OutcomeProxyError   Outcome = "proxy_error"
	OutcomeStreamBroken Outcome = "stream_broken"
)

type ErrorClass string

const (
	ErrRateLimit   ErrorClass = "rate_limit"
	ErrAuth        ErrorClass = "auth"
	ErrBadRequest  ErrorClass = "bad_request"
	ErrServerError ErrorClass = "server_error"
	ErrTimeout     ErrorClass = "timeout"
	ErrConnection  ErrorClass = "connection"
	// ErrToken and ErrTokenAuth mark a rotating upstream token (ADR-0006)
	// that could not be obtained, so nothing was sent upstream: ErrTokenAuth
	// when the token endpoint refused the credentials (HTTP 400/401/403),
	// ErrToken for every other failure. Both go with OutcomeUpstreamError
	// and HTTPStatus 0.
	ErrToken     ErrorClass = "token"
	ErrTokenAuth ErrorClass = "token_auth"
)

// CallEvent — одна строка таблицы calls. Тел и произвольных заголовков здесь
// намеренно нет; единственное исключение — явно разрешённый bounded generation
// ID из ответа OpenRouter, нужный для асинхронного route lookup.
type CallEvent struct {
	ID       string
	TS       time.Time
	KeyID    string
	Provider string
	// UpstreamKeyLabel names which pooled upstream key served the call
	// (ADR-0004): an operator-chosen label, never key material.
	UpstreamKeyLabel string
	Surface          string // "chat" | "messages" | "decisions" | "other"
	Stream           bool
	Model            string
	RequestBytes     int64

	// Request metadata is an explicit allowlist extracted from the bounded
	// request peek. Version/Complete distinguish pre-feature history and an
	// absent optional field from a request whose JSON was not fully observed.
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

	// Unparsed is true when this row's response telemetry was never
	// actually parsed (surface="other", or a Content-Encoding this proxy
	// does not decompress — see internal/proxy/handler.go's
	// modifyResponse) — the row's outcome/metrics cannot be trusted as a
	// clean observation. PeekTruncated is true when readAndPeekBody could
	// not establish both Model and Stream with certainty (the request
	// body's peek window ended before its top-level object closed). Both
	// exclude the row from the purchasing headline population — see
	// internal/store/query.go's HeadlinePopulationSQL and
	// migrations/004_observability_flags.sql.
	Unparsed      bool
	PeekTruncated bool

	HTTPStatus   int
	Outcome      Outcome
	ErrorClass   ErrorClass
	FinishReason string

	UpstreamProvider string
	GenerationID     string
	// ResponseHeaderGenerationID is the bounded OpenRouter
	// X-Generation-Id value. It remains separate from the response-body ID.
	ResponseHeaderGenerationID *string
	NativeFinishReason         string

	// RouteEnrichmentPending is operational enqueue intent, not response
	// evidence. The worker clears it only after materializing a durable job.
	RouteEnrichmentPending bool

	TTFBMs   *int64
	TTFTMs   *int64
	TotalMs  int64
	StreamMs *int64

	PromptTokens     *int64
	CompletionTokens *int64
	ReasoningTokens  *int64
	CachedTokens     *int64

	CostReported *float64
	CostCurrency string
}
