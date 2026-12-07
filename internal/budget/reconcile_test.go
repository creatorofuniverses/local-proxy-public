package budget

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"local-proxy/internal/config"
)

type snapshotFunc func(context.Context, SnapshotQuery, func() []PendingRef) (SnapshotResult, error)

func (f snapshotFunc) Snapshot(ctx context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
	return f(ctx, q, pending)
}

type snapshotStep struct {
	before, after func()
	result        SnapshotResult
	err           error
}

type snapshotScript struct {
	steps   []snapshotStep
	queries []SnapshotQuery
	refs    [][]PendingRef
}

func (s *snapshotScript) Snapshot(_ context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
	step := s.steps[len(s.queries)]
	s.queries = append(s.queries, q)
	if step.before != nil {
		step.before()
	}
	refs := pending()
	s.refs = append(s.refs, refs)
	if step.after != nil {
		step.after()
	}
	result := SnapshotResult{Sum: step.result.Sum}
	for _, ref := range refs {
		if slices.Contains(step.result.Found, ref.CallID) {
			result.Found = append(result.Found, ref.CallID)
		}
	}
	return result, step.err
}

func reconcileTestTracker(cfg config.BudgetConfig, src Snapshotter, now *time.Time) *Tracker {
	return NewTracker([]config.BudgetConfig{cfg}, src, func() time.Time { return *now })
}

func checkReconciledSpend(t *testing.T, tracker *Tracker, decision Decision, spend float64) {
	t.Helper()
	got := tracker.Check(testBudgetProject, testBudgetProvider)
	if got.Decision != decision || got.Spent != spend {
		t.Fatalf("Check = %+v, want decision %v and spend %v", got, decision, spend)
	}
}

func TestReconcileSeedsBudget(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	cfg.Period = config.PeriodDay
	src := &snapshotScript{steps: []snapshotStep{{result: SnapshotResult{Sum: 40}}}}
	tracker := reconcileTestTracker(cfg, src, &now)

	tracker.ReconcileOnce(t.Context())

	checkReconciledSpend(t, tracker, Allow, 40)
	got := src.queries[0]
	if got.Project != testBudgetProject || got.Provider != testBudgetProvider || got.Currency != "credits" {
		t.Fatalf("Snapshot query = %+v, want p1/openrouter in credits", got)
	}
	checkWindowTime(t, "query start", got.Window.Start, "2026-12-04T00:00:00Z")
	checkWindowTime(t, "query end", got.Window.End, "2026-12-05T00:00:00Z")
}

func TestReconcileRemovesFoundPending(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := &snapshotScript{steps: []snapshotStep{{result: SnapshotResult{Sum: 45, Found: []string{"a"}}}}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	aTS, bTS := now.Add(-time.Minute), now
	aCost, bCost := 5.0, 3.0
	tracker.Record(testBudgetProject, testBudgetProvider, "a", aTS, &aCost)
	tracker.Record(testBudgetProject, testBudgetProvider, "b", bTS, &bCost)

	tracker.ReconcileOnce(t.Context())

	checkReconciledSpend(t, tracker, Allow, 48)
	refs := src.refs[0]
	if len(refs) != 2 || !slices.Contains(refs, PendingRef{CallID: "a", TS: aTS}) ||
		!slices.Contains(refs, PendingRef{CallID: "b", TS: bTS}) {
		t.Fatalf("pending refs = %+v, want a and b with their start times", refs)
	}
}

func TestReconcileCountsChargeFlushedBeforeViewOnce(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := &snapshotScript{steps: []snapshotStep{
		{result: SnapshotResult{Sum: 44}},
		{result: SnapshotResult{Sum: 48, Found: []string{"d"}}},
	}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	src.steps[1].before = func() {
		cost := 4.0
		tracker.Record(testBudgetProject, testBudgetProvider, "d", now, &cost)
	}
	tracker.ReconcileOnce(t.Context())

	tracker.ReconcileOnce(t.Context())

	checkReconciledSpend(t, tracker, Allow, 48)
	if refs := src.refs[1]; !slices.Equal(refs, []PendingRef{{CallID: "d", TS: now}}) {
		t.Fatalf("pending refs = %+v, want d recorded before the database view was fixed", refs)
	}
}

func TestReconcileKeepsPendingRecordedAfterCopy(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := &snapshotScript{steps: []snapshotStep{{result: SnapshotResult{Sum: 40}}}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	src.steps[0].after = func() {
		cost := 3.0
		tracker.Record(testBudgetProject, testBudgetProvider, "c", now, &cost)
	}

	tracker.ReconcileOnce(t.Context())

	if refs := src.refs[0]; len(refs) != 0 {
		t.Fatalf("pending refs = %+v, want empty before c was recorded", refs)
	}
	checkReconciledSpend(t, tracker, Allow, 43)
}

func TestReconcileAppliesEnrichmentInBothDirections(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := &snapshotScript{steps: []snapshotStep{
		{result: SnapshotResult{Sum: 40}},
		{result: SnapshotResult{Sum: 35}},
	}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	for _, want := range []float64{40, 35} {
		tracker.ReconcileOnce(t.Context())
		checkReconciledSpend(t, tracker, Allow, want)
	}
}

func TestReconcileDiscardsSnapshotOfPastWindow(t *testing.T) {
	for _, stage := range []string{"before pending copy", "after pending copy"} {
		t.Run(stage, func(t *testing.T) {
			now := budgetTestTime(t, "2026-12-04T23:59:00Z")
			initial := now
			cfg := budgetTestConfig()
			cfg.Period = config.PeriodDay
			src := &snapshotScript{steps: []snapshotStep{
				{result: SnapshotResult{Sum: 40}},
				{result: SnapshotResult{Sum: 99}},
			}}
			tracker := reconcileTestTracker(cfg, src, &now)
			tracker.ReconcileOnce(t.Context())
			cost := 3.0
			tracker.Record(testBudgetProject, testBudgetProvider, "yesterday", now, &cost)
			rollover := func() { now = now.Add(time.Minute) }
			if stage == "before pending copy" {
				src.steps[1].before = rollover
			} else {
				src.steps[1].after = rollover
			}

			tracker.ReconcileOnce(t.Context())

			checkReconciledSpend(t, tracker, Allow, 0)
			b := tracker.budgets[budgetKey(testBudgetProject, testBudgetProvider)]
			if !b.lastSnapshotAt.Equal(initial) {
				t.Fatalf("lastSnapshotAt = %v, want %v", b.lastSnapshotAt, initial)
			}
			if stage == "before pending copy" && len(src.refs[1]) != 0 {
				t.Fatalf("pending refs = %+v, want empty for a stale snapshot", src.refs[1])
			}
		})
	}
}

func TestReconcileFailureKeepsStateAndAges(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	initial := now
	const privateError = "postgres://user:secret@db.example/test"
	src := &snapshotScript{steps: []snapshotStep{
		{result: SnapshotResult{Sum: 40}},
		{err: errors.New(privateError)},
	}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	tracker.ReconcileOnce(t.Context())
	cost := 3.0
	tracker.Record(testBudgetProject, testBudgetProvider, "private-call-id", now, &cost)
	now = now.Add(time.Minute)

	tracker.ReconcileOnce(t.Context())

	checkReconciledSpend(t, tracker, Allow, 43)
	b := tracker.budgets[budgetKey(testBudgetProject, testBudgetProvider)]
	if !b.lastSnapshotAt.Equal(initial) || !b.seeded {
		t.Fatalf("lastSnapshotAt = %v, seeded = %t, want %v and true", b.lastSnapshotAt, b.seeded, initial)
	}
	gotLogs := logs.String()
	if !strings.Contains(gotLogs, "budget: snapshot failed") || !strings.Contains(gotLogs, `"seeded":true`) {
		t.Fatalf("missing warning for failed snapshot of seeded budget: %s", gotLogs)
	}
	if strings.Contains(gotLogs, privateError) || strings.Contains(gotLogs, "private-call-id") {
		t.Fatal("snapshot logs expose source error details or a call ID")
	}
}

func TestReconcileFailureLeavesUnseeded(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := &snapshotScript{steps: []snapshotStep{{err: errors.New("offline")}}}
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)

	tracker.ReconcileOnce(t.Context())

	checkReconciledSpend(t, tracker, Unavailable, 0)
}

func TestReconcileUsesTimeout(t *testing.T) {
	for _, inherited := range []bool{false, true} {
		t.Run(fmt.Sprintf("inherited deadline %t", inherited), func(t *testing.T) {
			parent := t.Context()
			if inherited {
				var cancel context.CancelFunc
				parent, cancel = context.WithTimeout(parent, 2*time.Second)
				defer cancel()
			}
			parent, cancel := context.WithCancel(parent)
			defer cancel()
			var deadline, observedAt time.Time
			src := snapshotFunc(func(ctx context.Context, _ SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
				deadline, _ = ctx.Deadline()
				observedAt = time.Now()
				pending()
				cancel()
				<-ctx.Done()
				return SnapshotResult{}, ctx.Err()
			})
			tracker := NewTracker([]config.BudgetConfig{budgetTestConfig()}, src, nil)

			tracker.ReconcileOnce(parent)

			if inherited {
				want, _ := parent.Deadline()
				if !deadline.Equal(want) {
					t.Fatalf("snapshot deadline = %v, want parent deadline %v", deadline, want)
				}
			} else if remaining := deadline.Sub(observedAt); remaining <= 0 || remaining > 10*time.Second {
				t.Fatalf("snapshot deadline remaining = %v, want up to 10s", remaining)
			}
		})
	}
}

func TestReconcileKeepsSuccessfulResultWhenDeadlineExpires(t *testing.T) {
	src := snapshotFunc(func(ctx context.Context, _ SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
		pending()
		<-ctx.Done()
		return SnapshotResult{Sum: 99}, nil
	})
	tracker := NewTracker([]config.BudgetConfig{budgetTestConfig()}, src, nil)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	tracker.ReconcileOnce(ctx)

	checkReconciledSpend(t, tracker, Exceeded, 99)
}

func TestReconcileUsesConfigOrderAndContinuesAfterFailure(t *testing.T) {
	first := budgetTestConfig()
	first.Project = "z-first"
	second := budgetTestConfig()
	src := &snapshotScript{steps: []snapshotStep{
		{err: errors.New("offline")},
		{result: SnapshotResult{Sum: 40}},
	}}
	tracker := NewTracker([]config.BudgetConfig{first, second}, src, nil)

	tracker.ReconcileOnce(t.Context())

	if src.queries[0].Project != first.Project || src.queries[1].Project != second.Project {
		t.Fatalf("snapshot queries = %+v, want configured order", src.queries)
	}
	checkReconciledSpend(t, tracker, Allow, 40)
}

func TestReconcileSerializesSnapshotsWithoutBlockingCheckOrRecord(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	done := make(chan struct{})
	src := snapshotFunc(func(ctx context.Context, _ SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
		started <- struct{}{}
		select {
		case <-release:
			pending()
			return SnapshotResult{}, nil
		case <-ctx.Done():
			return SnapshotResult{}, ctx.Err()
		}
	})
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	firstCtx, firstCancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer firstCancel()
	go func() {
		defer close(done)
		tracker.ReconcileOnce(firstCtx)
	}()
	select {
	case <-started:
	case <-firstCtx.Done():
		t.Fatal("first snapshot did not start")
	}

	cost := 3.0
	tracker.Record(testBudgetProject, testBudgetProvider, "in-flight", now, &cost)
	checkReconciledSpend(t, tracker, Unavailable, 3)
	secondCtx, secondCancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer secondCancel()
	tracker.ReconcileOnce(secondCtx)

	select {
	case <-started:
		t.Fatal("second snapshot ran while the first was still active")
	case <-done:
		t.Fatal("canceled reconciliation did not stop waiting for the active snapshot")
	default:
	}
	close(release)
	<-done
	checkReconciledSpend(t, tracker, Allow, 3)
}

func TestTrackerConcurrentUse(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	src := snapshotFunc(func(_ context.Context, _ SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
		pending()
		return SnapshotResult{}, nil
	})
	tracker := reconcileTestTracker(budgetTestConfig(), src, &now)
	var calls sync.WaitGroup
	start := make(chan struct{})
	calls.Go(func() {
		<-start
		for range 50 {
			tracker.ReconcileOnce(t.Context())
		}
	})
	for i := range 50 {
		calls.Go(func() {
			<-start
			cost := 1.0
			tracker.Record(testBudgetProject, testBudgetProvider, fmt.Sprint(i), now, &cost)
			tracker.Check(testBudgetProject, testBudgetProvider)
		})
	}
	close(start)
	calls.Wait()
	checkReconciledSpend(t, tracker, Exceeded, 50)
}

func TestRunReconcilesImmediatelyAndOnTicks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		every time.Duration
		calls int
	}{
		{name: "immediate", every: time.Hour, calls: 1},
		{name: "tick", every: time.Millisecond, calls: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			calls := 0
			src := snapshotFunc(func(_ context.Context, _ SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
				pending()
				calls++
				if calls == tc.calls {
					cancel()
				}
				return SnapshotResult{}, nil
			})
			tracker := NewTracker([]config.BudgetConfig{budgetTestConfig()}, src, nil)

			tracker.Run(ctx, tc.every)

			if calls != tc.calls || ctx.Err() != context.Canceled {
				t.Fatalf("Run made %d snapshots and ended with %v, want %d snapshots followed by cancellation",
					calls, ctx.Err(), tc.calls)
			}
		})
	}
}

func TestRunRetriesOnlyUnseededBudgetsBeforeRegularTick(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	seeded := budgetTestConfig()
	seeded.Project = "seeded"
	unseeded := budgetTestConfig()
	calls := map[string]int{}
	src := snapshotFunc(func(_ context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
		calls[q.Project]++
		if q.Project == unseeded.Project && calls[q.Project] == 1 {
			return SnapshotResult{}, errors.New("database not ready")
		}
		pending()
		if q.Project == unseeded.Project {
			cancel()
		}
		return SnapshotResult{Sum: 1}, nil
	})
	tracker := NewTracker([]config.BudgetConfig{seeded, unseeded}, src, nil)

	tracker.Run(ctx, time.Hour)

	if calls[seeded.Project] != 1 || calls[unseeded.Project] != 2 {
		t.Fatalf("snapshot calls = %v, want once for seeded and twice for unseeded", calls)
	}
	checkReconciledSpend(t, tracker, Allow, 1)
}
