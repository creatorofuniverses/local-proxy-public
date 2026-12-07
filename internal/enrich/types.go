package enrich

import (
	"context"
	"time"
)

const (
	StatusPending    = "pending"
	StatusInProgress = "in_progress"
	StatusRetry      = "retry"
	StatusComplete   = "complete"
	StatusTerminal   = "terminal"

	LookupSourceOpenRouter = "openrouter_generation"
	LookupSourcePolza      = "polza_generation_history"
	LookupSourceAllTokens  = "alltokens_route_explain"
)

type ErrorClass string

const (
	ErrorNotFound   ErrorClass = "not_found"
	ErrorNotReady   ErrorClass = "not_ready"
	ErrorRateLimit  ErrorClass = "rate_limit"
	ErrorAuth       ErrorClass = "auth"
	ErrorTimeout    ErrorClass = "timeout"
	ErrorConnection ErrorClass = "connection"
	ErrorServer     ErrorClass = "server"
	ErrorSchema     ErrorClass = "schema"
)

type ProviderAttempt struct {
	Provider   string
	Model      string
	HTTPStatus *int
}

type Result struct {
	Provider             string
	Model                string
	NativeFinishReason   string
	PromptTokens         *int64
	CompletionTokens     *int64
	ReasoningTokens      *int64
	CachedTokens         *int64
	Cost                 *float64
	CostCurrency         string
	ReportedAttemptCount *int
	Attempts             []ProviderAttempt
}

type Failure struct {
	Class      ErrorClass
	RetryAfter time.Duration
}

type Job struct {
	CallID             string
	CallTS             time.Time
	Router             string
	UpstreamKeyLabel   string
	LookupGenerationID string
	LookupIDSource     string
	LookupSource       string
	LookupVersion      int16
	AttemptEpoch       int
	EpochTryCount      int
	TotalTryCount      int64
	EpochStartedAt     time.Time
	ClaimToken         string
}

type RequeueFilter struct {
	Router     string
	ErrorClass ErrorClass
	Since      time.Time
}

type Repository interface {
	MaterializePending(context.Context, []string, int) (int, error)
	Backfill(context.Context, []string, time.Time, int) (int, error)
	Claim(context.Context, map[string]int16, []Credential, int, time.Duration) ([]Job, error)
	Complete(context.Context, Job, Result) (bool, error)
	Retry(context.Context, Job, Failure, time.Time, bool) (bool, error)
	RequeueTerminal(context.Context, RequeueFilter) (int64, error)
	DeleteOrphans(context.Context, int) (int64, error)
}

func routerDefinition(router string) (source string, version int16, ok bool) {
	switch router {
	case "openrouter":
		return LookupSourceOpenRouter, 1, true
	case "polzaai":
		return LookupSourcePolza, 1, true
	case "alltokens":
		return LookupSourceAllTokens, 1, true
	default:
		return "", 0, false
	}
}

func validErrorClass(class ErrorClass) bool {
	switch class {
	case ErrorNotFound, ErrorNotReady, ErrorRateLimit, ErrorAuth, ErrorTimeout, ErrorConnection, ErrorServer, ErrorSchema:
		return true
	default:
		return false
	}
}

// Credential identifies one pooled upstream key of an enrichment router
// (ADR-0004). It is the unit of adapter selection and auth suppression.
type Credential struct {
	Router string
	Label  string
}
