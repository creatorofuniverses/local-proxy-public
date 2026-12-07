package budget

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"local-proxy/internal/config"
)

func TestWriteMetrics(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	first := budgetTestConfig()
	second := first
	second.Project = "a\\project"
	second.Provider = "provider\"two"
	second.Currency = "currency\nunit"
	src := snapshotFunc(func(_ context.Context, q SnapshotQuery, pending func() []PendingRef) (SnapshotResult, error) {
		if q.Project == first.Project {
			pending()
			return SnapshotResult{Sum: 10}, nil
		}
		return SnapshotResult{}, errors.New("unavailable")
	})
	tracker := NewTracker([]config.BudgetConfig{first, second}, src, func() time.Time { return now })

	tracker.Check(first.Project, first.Provider)
	tracker.Check(first.Project, first.Provider)
	tracker.ReconcileOnce(t.Context())
	cost := 2.5
	tracker.Record(first.Project, first.Provider, "pending-call", now, &cost)
	tracker.Record(first.Project, first.Provider, "uncounted-call", now, nil)
	now = now.Add(30*time.Second + 900*time.Millisecond)

	var output bytes.Buffer
	tracker.WriteMetrics(&output)
	const want = `budget_spent{project="p1",provider="openrouter",currency="credits"} 12.5
budget_limit{project="p1",provider="openrouter",currency="credits"} 50
budget_refused_total{project="p1",provider="openrouter",currency="credits"} 2
budget_uncounted_calls{project="p1",provider="openrouter",currency="credits"} 1
budget_seeded{project="p1",provider="openrouter",currency="credits"} 1
budget_snapshot_age_seconds{project="p1",provider="openrouter",currency="credits"} 30
budget_spent{project="a\\project",provider="provider\"two",currency="currency\nunit"} 0
budget_limit{project="a\\project",provider="provider\"two",currency="currency\nunit"} 50
budget_refused_total{project="a\\project",provider="provider\"two",currency="currency\nunit"} 0
budget_uncounted_calls{project="a\\project",provider="provider\"two",currency="currency\nunit"} 0
budget_seeded{project="a\\project",provider="provider\"two",currency="currency\nunit"} 0
budget_snapshot_age_seconds{project="a\\project",provider="provider\"two",currency="currency\nunit"} -1
`
	if got := output.String(); got != want {
		t.Errorf("metrics =\n%s\nwant:\n%s", got, want)
	}
}

func TestWriteMetricsAdvancesIdleWindow(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T23:59:30Z")
	cfg := budgetTestConfig()
	cfg.Period = config.PeriodDay
	src := &snapshotScript{steps: []snapshotStep{{result: SnapshotResult{Sum: 50}}}}
	tracker := reconcileTestTracker(cfg, src, &now)
	tracker.ReconcileOnce(t.Context())
	tracker.Check(cfg.Project, cfg.Provider)
	cost := 2.5
	tracker.Record(cfg.Project, cfg.Provider, "pending-call", now, &cost)
	tracker.Record(cfg.Project, cfg.Provider, "uncounted-call", now, nil)

	now = now.Add(30 * time.Second)
	var output bytes.Buffer
	tracker.WriteMetrics(&output)
	const labels = `{project="p1",provider="openrouter",currency="credits"}`
	for _, line := range []string{
		"budget_spent" + labels + " 0\n",
		"budget_refused_total" + labels + " 1\n",
		"budget_uncounted_calls" + labels + " 0\n",
		"budget_seeded" + labels + " 1\n",
		"budget_snapshot_age_seconds" + labels + " 30\n",
	} {
		if !strings.Contains(output.String(), line) {
			t.Errorf("metrics missing %q in\n%s", line, output.String())
		}
	}
}

type metricsWriterFunc func([]byte) (int, error)

func (f metricsWriterFunc) Write(p []byte) (int, error) { return f(p) }

func TestWriteMetricsReleasesTrackerBeforeWriting(t *testing.T) {
	now := budgetTestTime(t, "2026-12-04T15:00:00Z")
	cfg := budgetTestConfig()
	tracker := testBudgetTracker(cfg, &now)
	wrote := false
	writer := metricsWriterFunc(func(p []byte) (int, error) {
		wrote = true
		if tracker.mu.TryLock() {
			tracker.mu.Unlock()
		} else {
			t.Error("tracker mutex held while writing metrics")
		}
		return len(p), nil
	})
	tracker.WriteMetrics(writer)
	if !wrote {
		t.Error("metrics writer received no output")
	}
}
