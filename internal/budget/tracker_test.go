package budget

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"local-proxy/internal/config"
)

const (
	testBudgetProject  = "p1"
	testBudgetProvider = "openrouter"
)

func budgetTestConfig() config.BudgetConfig {
	return config.BudgetConfig{
		Project: testBudgetProject, Provider: testBudgetProvider,
		Currency: "credits", Limit: 50, Period: config.PeriodTotal, Mode: config.ModeEnforce,
	}
}

func testBudgetTracker(cfg config.BudgetConfig, now *time.Time) *Tracker {
	return NewTracker([]config.BudgetConfig{cfg}, nil, func() time.Time { return *now })
}

func (t *Tracker) seedForTest(project, provider string, dbSum float64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.budgets[budgetKey(project, provider)]
	b.dbSum = dbSum
	b.seeded = true
}

func (t *Tracker) budgetCountsForTest(project, provider string) (uncounted, refused int64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b := t.budgets[budgetKey(project, provider)]
	return b.uncounted, b.refused
}

func TestCheckWithoutBudgetAllows(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	for _, pair := range [][2]string{{"other", testBudgetProvider}, {testBudgetProject, "other"}} {
		tracker.Record(pair[0], pair[1], "ignored", now, nil)
		if got := tracker.Check(pair[0], pair[1]); got.Decision != Allow {
			t.Fatalf("Check(%q, %q) = %+v, want Allow", pair[0], pair[1], got)
		}
	}
	tracker = NewTracker(nil, nil, nil)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow {
		t.Fatalf("Check without configuration = %+v, want Allow", got)
	}
}

func TestCheckUnseededEnforceIsUnavailable(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Unavailable {
		t.Fatalf("Check = %+v, want Unavailable", got)
	}
	_, refused := tracker.budgetCountsForTest(testBudgetProject, testBudgetProvider)
	if refused != 1 {
		t.Fatalf("refused = %d, want 1", refused)
	}
}

func TestCheckUnseededWarnAllows(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	cfg.Mode = config.ModeWarn
	tracker := testBudgetTracker(cfg, &now)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow {
		t.Fatalf("Check = %+v, want Allow", got)
	}
}

func TestCheckBelowLimitAllows(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 40)
	got := tracker.Check(testBudgetProject, testBudgetProvider)
	if got.Decision != Allow || got.Spent != 40 {
		t.Fatalf("Check = %+v, want Allow with 40 spent", got)
	}
}

func TestRecordChargesPendingUntilExceeded(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 40)
	cost := 6.0
	tracker.Record(testBudgetProject, testBudgetProvider, "first", now, &cost)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow || got.Spent != 46 {
		t.Fatalf("Check after one charge = %+v, want Allow with 46 spent", got)
	}
	tracker.Record(testBudgetProject, testBudgetProvider, "second", now, &cost)
	got := tracker.Check(testBudgetProject, testBudgetProvider)
	if got.Decision != Exceeded || got.Spent != 52 || got.Limit != 50 || got.Currency != "credits" {
		t.Fatalf("Check after two charges = %+v, want Exceeded with 52 spent out of 50 credits", got)
	}
	_, refused := tracker.budgetCountsForTest(testBudgetProject, testBudgetProvider)
	if refused != 1 {
		t.Fatalf("refused = %d, want 1", refused)
	}
}

func TestWarnModeNeverRefuses(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	cfg.Mode = config.ModeWarn
	tracker := testBudgetTracker(cfg, &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 40)
	cost := 6.0
	tracker.Record(testBudgetProject, testBudgetProvider, "first", now, &cost)
	tracker.Record(testBudgetProject, testBudgetProvider, "second", now, &cost)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow || got.Spent != 52 {
		t.Fatalf("Check = %+v, want Allow with 52 spent", got)
	}
	_, refused := tracker.budgetCountsForTest(testBudgetProject, testBudgetProvider)
	if refused != 0 {
		t.Fatalf("refused = %d, want 0", refused)
	}
}

func TestRecordIgnoresCallsBeforeWindow(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	since := budgetTestTime(t, "2026-12-05T00:00:00Z")
	cfg := budgetTestConfig()
	cfg.Since = &since
	tracker := testBudgetTracker(cfg, &now)
	cost := 12.0
	tracker.Record(testBudgetProject, testBudgetProvider, "before-since", now, &cost)

	now = since.Add(time.Hour)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 0)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow || got.Spent != 0 {
		t.Fatalf("Check = %+v, want Allow with zero spent", got)
	}
}

func TestRecordNilCostCountsUncounted(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 40)
	tracker.Record(testBudgetProject, testBudgetProvider, "no-cost", now, nil)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Spent != 40 {
		t.Fatalf("Check = %+v, want 40 spent", got)
	}
	uncounted, _ := tracker.budgetCountsForTest(testBudgetProject, testBudgetProvider)
	if uncounted != 1 {
		t.Fatalf("uncounted = %d, want 1", uncounted)
	}
}

func TestRolloverDropsOldPending(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T23:59:00Z")
	cfg := budgetTestConfig()
	cfg.Period = config.PeriodDay
	tracker := testBudgetTracker(cfg, &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 25)
	cost := 30.0
	tracker.Record(testBudgetProject, testBudgetProvider, "yesterday", now, &cost)
	tracker.Record(testBudgetProject, testBudgetProvider, "no-cost-yesterday", now, nil)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Exceeded || got.Spent != 55 {
		t.Fatalf("Check before rollover = %+v, want Exceeded with 55 spent", got)
	}

	now = now.Add(2 * time.Minute)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow || got.Spent != 0 {
		t.Fatalf("Check after rollover = %+v, want Allow with zero spent", got)
	}
	uncounted, refused := tracker.budgetCountsForTest(testBudgetProject, testBudgetProvider)
	if uncounted != 0 || refused != 1 {
		t.Fatalf("uncounted, refused = %d, %d, want 0, 1", uncounted, refused)
	}
}

func TestVerdictResetAt(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	tracker := testBudgetTracker(cfg, &now)
	checkWindowTime(t, "total reset", tracker.Check(testBudgetProject, testBudgetProvider).ResetAt, "")

	cfg.Period = config.PeriodMonth
	tracker = testBudgetTracker(cfg, &now)
	checkWindowTime(t, "month reset", tracker.Check(testBudgetProject, testBudgetProvider).ResetAt, "2027-01-01T00:00:00Z")
}

func TestVerdictResetAtDoesNotAliasWindow(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	cfg.Period = config.PeriodDay
	tracker := testBudgetTracker(cfg, &now)
	verdict := tracker.Check(testBudgetProject, testBudgetProvider)
	*verdict.ResetAt = verdict.ResetAt.AddDate(0, 0, 1)
	checkWindowTime(t, "day reset", tracker.Check(testBudgetProject, testBudgetProvider).ResetAt, "2026-12-05T00:00:00Z")
}

func TestRecordUsesInclusiveStartAndExclusiveEnd(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	cfg.Period = config.PeriodDay
	tracker := testBudgetTracker(cfg, &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 0)
	cost := 50.0
	start := budgetTestTime(t, "2026-12-04T00:00:00Z")
	end := budgetTestTime(t, "2026-12-05T00:00:00Z")
	tracker.Record(testBudgetProject, testBudgetProvider, "at-start", start, &cost)
	tracker.Record(testBudgetProject, testBudgetProvider, "at-end", end, &cost)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Exceeded || got.Spent != 50 {
		t.Fatalf("Check = %+v, want Exceeded with exactly 50 spent", got)
	}
	now = end
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Allow || got.Spent != 0 {
		t.Fatalf("Check at midnight = %+v, want Allow with zero spent", got)
	}
}

func TestRecordRepeatDoesNotDoubleCharge(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 0)
	cost := 10.0
	tracker.Record(testBudgetProject, testBudgetProvider, "same-call", now, &cost)
	tracker.Record(testBudgetProject, testBudgetProvider, "same-call", now, &cost)
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Spent != 10 {
		t.Fatalf("Check = %+v, want 10 spent", got)
	}
}

func TestConcurrentRecordAndCheck(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	tracker := testBudgetTracker(budgetTestConfig(), &now)
	tracker.seedForTest(testBudgetProject, testBudgetProvider, 0)
	var calls sync.WaitGroup
	for i := range 50 {
		calls.Go(func() {
			cost := 1.0
			tracker.Record(testBudgetProject, testBudgetProvider, fmt.Sprint(i), now, &cost)
			tracker.Check(testBudgetProject, testBudgetProvider)
		})
	}
	calls.Wait()
	if got := tracker.Check(testBudgetProject, testBudgetProvider); got.Decision != Exceeded || got.Spent != 50 {
		t.Fatalf("Check = %+v, want Exceeded with 50 spent", got)
	}
}
