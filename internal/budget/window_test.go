package budget

import (
	"testing"
	"time"

	"local-proxy/internal/config"
)

func TestWindowFor(t *testing.T) {
	since := budgetTestTime(t, "2026-12-01T00:00:00Z")
	tests := []struct {
		name       string
		period     config.BudgetPeriod
		now        string
		since      *time.Time
		start, end string
	}{
		{
			name: "day", period: config.PeriodDay, now: "2026-12-04T15:00:00Z",
			start: "2026-12-04T00:00:00Z", end: "2026-12-05T00:00:00Z",
		},
		{
			name: "December month", period: config.PeriodMonth, now: "2026-12-31T23:59:00Z",
			start: "2026-12-01T00:00:00Z", end: "2027-01-01T00:00:00Z",
		},
		{name: "total", period: config.PeriodTotal, now: "2026-12-04T15:00:00Z"},
		{
			name: "total since", period: config.PeriodTotal, now: "2026-12-04T15:00:00Z",
			since: &since, start: "2026-12-01T00:00:00Z",
		},
		{
			name: "day in non-UTC zone", period: config.PeriodDay, now: "2026-12-05T00:30:00+03:00",
			start: "2026-12-04T00:00:00Z", end: "2026-12-05T00:00:00Z",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := WindowFor(tt.period, tt.since, budgetTestTime(t, tt.now))
			checkWindowTime(t, "start", got.Start, tt.start)
			checkWindowTime(t, "end", got.End, tt.end)
		})
	}
}

func budgetTestTime(t *testing.T, value string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return ts
}

func checkWindowTime(t *testing.T, name string, got *time.Time, want string) {
	t.Helper()
	if want == "" {
		if got != nil {
			t.Errorf("%s = %v, want nil", name, got)
		}
		return
	}
	if got == nil || !got.Equal(budgetTestTime(t, want)) || got.Location() != time.UTC {
		t.Errorf("%s = %v, want %s in UTC", name, got, want)
	}
}
