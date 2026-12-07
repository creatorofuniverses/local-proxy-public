package budget

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"local-proxy/internal/config"
)

// Decision is the outcome of checking a project's budget for a provider.
type Decision int

const (
	Allow Decision = iota
	Exceeded
	Unavailable
)

// Verdict holds the budget and spend used to make a decision.
type Verdict struct {
	Decision                    Decision
	Project, Provider, Currency string
	Period                      config.BudgetPeriod
	Spent, Limit                float64
	ResetAt                     *time.Time // nil for a total budget
}

// PendingRef identifies a pending call and its start time.
type PendingRef struct {
	CallID string
	TS     time.Time
}

// SnapshotQuery selects a single budget and spending window.
type SnapshotQuery struct {
	Project, Provider, Currency string
	Window                      Window
}

// SnapshotResult reports the database spend and the pending charges it covers.
type SnapshotResult struct {
	Sum   float64
	Found []string // CallIDs returned by pending() that exist in calls
}

// Snapshotter reads budget spend and checks which pending calls it includes.
type Snapshotter interface {
	// Snapshot reads the sum first to fix the database view, then calls
	// pending to get the IDs to look up in that same view.
	Snapshot(ctx context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error)
}

// Tracker accounts for provider spend per project.
type Tracker struct {
	mu             sync.Mutex
	budgets        map[string]*budgetState // immutable after construction
	orderedBudgets []*budgetState          // immutable, in configuration order
	reconciling    chan struct{}           // capacity one, independent of mu
	src            Snapshotter
	clock          func() time.Time
}

type budgetState struct {
	cfg    config.BudgetConfig // immutable after construction
	window Window
	dbSum  float64
	// Mutate pending and pendingSum together under Tracker.mu.
	pending         map[string]pendingCharge
	pendingSum      float64
	seeded          bool
	lastSnapshotAt  time.Time
	uncounted       int64
	refused         int64
	crossLogged     bool
	uncountedLogged bool
}

type pendingCharge struct {
	ts   time.Time
	cost float64
}

func budgetKey(project, provider string) string {
	return project + "\x00" + provider
}

// NewTracker creates a tracker for a set of validated budgets.
func NewTracker(budgets []config.BudgetConfig, src Snapshotter, clock func() time.Time) *Tracker {
	if clock == nil {
		clock = time.Now
	}
	t := &Tracker{
		budgets: make(map[string]*budgetState, len(budgets)),
		src:     src,
		clock:   clock,
	}
	if len(budgets) == 0 {
		return t
	}
	t.orderedBudgets = make([]*budgetState, 0, len(budgets))
	t.reconciling = make(chan struct{}, 1)
	now := clock()
	for _, cfg := range budgets {
		b := &budgetState{
			cfg:     cfg,
			window:  WindowFor(cfg.Period, cfg.Since, now),
			pending: make(map[string]pendingCharge),
		}
		t.budgets[budgetKey(cfg.Project, cfg.Provider)] = b
		t.orderedBudgets = append(t.orderedBudgets, b)
	}
	return t
}

// Check reports the admission decision using spend already seen by the tracker.
func (t *Tracker) Check(project, provider string) Verdict {
	b := t.budgets[budgetKey(project, provider)]
	if b == nil {
		return Verdict{Decision: Allow}
	}
	t.mu.Lock()
	advance(b, t.clock())
	spent := b.dbSum + b.pendingSum
	verdict := Verdict{
		Decision: Allow,
		Project:  project,
		Provider: provider,
		Currency: b.cfg.Currency,
		Period:   b.cfg.Period,
		Spent:    spent,
		Limit:    b.cfg.Limit,
	}
	if b.window.End != nil {
		resetAt := *b.window.End
		verdict.ResetAt = &resetAt
	}
	if b.cfg.Mode == config.ModeEnforce {
		switch {
		case !b.seeded:
			verdict.Decision = Unavailable
			b.refused++
		case spent >= b.cfg.Limit:
			verdict.Decision = Exceeded
			b.refused++
		}
	}
	logLimit := b.markLimitReached(spent)
	t.mu.Unlock()
	if logLimit {
		b.logLimitReached(spent)
	}
	return verdict
}

// Record tracks a call that started in the current window.
func (t *Tracker) Record(project, provider, callID string, ts time.Time, cost *float64) {
	b := t.budgets[budgetKey(project, provider)]
	if b == nil {
		return
	}
	t.mu.Lock()
	advance(b, t.clock())
	if !b.window.contains(ts) {
		t.mu.Unlock()
		return
	}
	if cost == nil {
		b.uncounted++
		logUncounted := !b.uncountedLogged
		b.uncountedLogged = true
		t.mu.Unlock()
		if logUncounted {
			slog.Warn("budget: call carried no cost; it counts only if enrichment supplies one",
				"project", project, "provider", provider)
		}
		return
	}
	if _, exists := b.pending[callID]; exists {
		t.mu.Unlock()
		return
	}
	b.pending[callID] = pendingCharge{ts: ts, cost: *cost}
	b.pendingSum += *cost
	spent := b.dbSum + b.pendingSum
	logLimit := b.markLimitReached(spent)
	t.mu.Unlock()
	if logLimit {
		b.logLimitReached(spent)
	}
}

// advance rolls periodic state forward while Tracker.mu is held.
func advance(b *budgetState, now time.Time) {
	if b.window.End == nil || now.Before(*b.window.End) {
		return
	}
	b.window = WindowFor(b.cfg.Period, b.cfg.Since, now)
	b.dbSum = 0
	b.pendingSum = 0
	for id, charge := range b.pending {
		if charge.ts.Before(*b.window.Start) {
			delete(b.pending, id)
		} else {
			b.pendingSum += charge.cost
		}
	}
	b.uncounted = 0
	b.crossLogged = false
	b.uncountedLogged = false
}

// markLimitReached claims the window's only limit warning under Tracker.mu.
func (b *budgetState) markLimitReached(spent float64) bool {
	if spent >= b.cfg.Limit && !b.crossLogged {
		b.crossLogged = true
		return true
	}
	return false
}

func (b *budgetState) logLimitReached(spent float64) {
	slog.Warn("budget: limit reached", "project", b.cfg.Project, "provider", b.cfg.Provider,
		"spent", spent, "limit", b.cfg.Limit, "currency", b.cfg.Currency, "mode", b.cfg.Mode)
}
