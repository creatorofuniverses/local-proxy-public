package budget

import (
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"local-proxy/internal/config"
)

var metricsLabelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// WriteMetrics writes the current metrics for each budget in config order.
func (t *Tracker) WriteMetrics(w io.Writer) {
	if len(t.orderedBudgets) == 0 {
		return
	}
	type budgetMetrics struct {
		cfg                             config.BudgetConfig
		spent                           float64
		refused, uncounted, snapshotAge int64
		seeded                          int
	}
	stats := make([]budgetMetrics, 0, len(t.orderedBudgets))
	t.mu.Lock()
	now := t.clock()
	for _, b := range t.orderedBudgets {
		advance(b, now)
		s := budgetMetrics{
			cfg:         b.cfg,
			spent:       b.dbSum + b.pendingSum,
			refused:     b.refused,
			uncounted:   b.uncounted,
			snapshotAge: -1,
		}
		if b.seeded {
			s.seeded = 1
			s.snapshotAge = int64(now.Sub(b.lastSnapshotAt) / time.Second)
		}
		stats = append(stats, s)
	}
	t.mu.Unlock()

	for _, s := range stats {
		labels := fmt.Sprintf(`{project="%s",provider="%s",currency="%s"}`,
			metricsLabelEscaper.Replace(s.cfg.Project),
			metricsLabelEscaper.Replace(s.cfg.Provider),
			metricsLabelEscaper.Replace(s.cfg.Currency))
		fmt.Fprintf(w, "budget_spent%s %s\n", labels, strconv.FormatFloat(s.spent, 'g', -1, 64))
		fmt.Fprintf(w, "budget_limit%s %s\n", labels, strconv.FormatFloat(s.cfg.Limit, 'g', -1, 64))
		fmt.Fprintf(w, "budget_refused_total%s %d\n", labels, s.refused)
		fmt.Fprintf(w, "budget_uncounted_calls%s %d\n", labels, s.uncounted)
		fmt.Fprintf(w, "budget_seeded%s %d\n", labels, s.seeded)
		fmt.Fprintf(w, "budget_snapshot_age_seconds%s %d\n", labels, s.snapshotAge)
	}
}
