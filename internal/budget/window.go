package budget

import (
	"time"

	"local-proxy/internal/config"
)

// Window is [Start, End). A nil Start is unbounded, and a nil End is open.
type Window struct{ Start, End *time.Time }

// WindowFor returns the UTC spending window containing now for a periodic cap,
// or the open-ended spending window for a total cap.
func WindowFor(period config.BudgetPeriod, since *time.Time, now time.Time) Window {
	year, month, day := now.UTC().Date()
	switch period {
	case config.PeriodDay:
		start := time.Date(year, month, day, 0, 0, 0, 0, time.UTC)
		end := start.AddDate(0, 0, 1)
		return Window{Start: &start, End: &end}
	case config.PeriodMonth:
		start := time.Date(year, month, 1, 0, 0, 0, 0, time.UTC)
		end := start.AddDate(0, 1, 0)
		return Window{Start: &start, End: &end}
	default:
		if since == nil {
			return Window{}
		}
		start := since.UTC()
		return Window{Start: &start}
	}
}

func (w Window) contains(ts time.Time) bool {
	return (w.Start == nil || !ts.Before(*w.Start)) && (w.End == nil || ts.Before(*w.End))
}
