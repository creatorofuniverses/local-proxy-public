package budget

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

const (
	ReconcileEvery  = 60 * time.Second
	SnapshotTimeout = 10 * time.Second
	seedRetryEvery  = 2 * time.Second
)

// ReconcileOnce loads a snapshot for each configured budget.
func (t *Tracker) ReconcileOnce(ctx context.Context) {
	t.reconcile(ctx, false)
}

func (t *Tracker) reconcile(ctx context.Context, unseededOnly bool) {
	if len(t.orderedBudgets) == 0 || t.src == nil {
		return
	}
	// Keep concurrent passes from applying snapshots out of database view order.
	select {
	case t.reconciling <- struct{}{}:
	case <-ctx.Done():
		return
	}
	defer func() { <-t.reconciling }()

	for _, b := range t.orderedBudgets {
		if ctx.Err() != nil {
			return
		}
		t.reconcileBudget(ctx, b, unseededOnly)
	}
}

// Run reconciles regularly and retries budgets awaiting their first snapshot.
func (t *Tracker) Run(ctx context.Context, every time.Duration) {
	t.ReconcileOnce(ctx)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	seedTicker := time.NewTicker(seedRetryEvery)
	defer seedTicker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.ReconcileOnce(ctx)
		case <-seedTicker.C:
			t.reconcile(ctx, true)
		}
	}
}

func (t *Tracker) reconcileBudget(ctx context.Context, b *budgetState, unseededOnly bool) {
	t.mu.Lock()
	if unseededOnly && b.seeded {
		t.mu.Unlock()
		return
	}
	advance(b, t.clock())
	window := b.window
	t.mu.Unlock()

	query := SnapshotQuery{
		Project: b.cfg.Project, Provider: b.cfg.Provider, Currency: b.cfg.Currency,
		Window: copySnapshotWindow(window),
	}
	snapshotCtx, cancel := context.WithTimeout(ctx, SnapshotTimeout)
	result, err := t.src.Snapshot(snapshotCtx, query, func() []PendingRef {
		return t.pendingRefs(b, window)
	})
	if err != nil {
		if ctxErr := snapshotCtx.Err(); ctxErr != nil {
			err = ctxErr
		}
	}
	cancel()

	t.mu.Lock()
	now := t.clock()
	advance(b, now)
	seeded := b.seeded
	if err != nil {
		t.mu.Unlock()
		slog.Warn("budget: snapshot failed", "project", b.cfg.Project, "provider", b.cfg.Provider,
			"seeded", seeded, "error", snapshotErrorReason(err))
		return
	}
	if b.window != window {
		t.mu.Unlock()
		return
	}

	b.dbSum = result.Sum
	if len(result.Found) != 0 {
		for _, id := range result.Found {
			delete(b.pending, id)
		}
		b.pendingSum = 0
		for _, charge := range b.pending {
			b.pendingSum += charge.cost
		}
	}
	b.seeded = true
	b.lastSnapshotAt = now
	spent := b.dbSum + b.pendingSum
	logLimit := b.markLimitReached(spent)
	t.mu.Unlock()

	if !seeded {
		slog.Info("budget: loaded", "project", b.cfg.Project, "provider", b.cfg.Provider,
			"window_start", window.Start, "spent", spent, "limit", b.cfg.Limit,
			"currency", b.cfg.Currency, "mode", b.cfg.Mode)
	}
	if logLimit {
		b.logLimitReached(spent)
	}
}

// pendingRefs runs after Snapshot fixes its database view with the sum query.
func (t *Tracker) pendingRefs(b *budgetState, window Window) []PendingRef {
	t.mu.Lock()
	defer t.mu.Unlock()
	advance(b, t.clock())
	if b.window != window {
		return nil
	}
	refs := make([]PendingRef, 0, len(b.pending))
	for id, charge := range b.pending {
		refs = append(refs, PendingRef{CallID: id, TS: charge.ts})
	}
	return refs
}

// Each rollover replaces the internal window bounds. Copy them for the source
// so it cannot change the window that tags the snapshot.
func copySnapshotWindow(window Window) Window {
	if window.Start != nil {
		start := *window.Start
		window.Start = &start
	}
	if window.End != nil {
		end := *window.End
		window.End = &end
	}
	return window
}

func snapshotErrorReason(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "snapshot_error"
	}
}
