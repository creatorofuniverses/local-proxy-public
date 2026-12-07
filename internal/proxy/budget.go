package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"local-proxy/internal/budget"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

// BudgetGate checks admission and records the reported cost of completed calls.
type BudgetGate interface {
	Check(project, provider string) budget.Verdict
	Record(project, provider, callID string, ts time.Time, cost *float64)
}

type recordingWriter struct {
	next    store.Writer
	gate    BudgetGate
	project string
}

func (w recordingWriter) Write(ev event.CallEvent) {
	// ADR-0007 requires tracking the charge before the writer can make it
	// visible to a database snapshot.
	w.gate.Record(w.project, ev.Provider, ev.ID, ev.TS, ev.CostReported)
	w.next.Write(ev)
}

func writeBudgetError(w http.ResponseWriter, v budget.Verdict) {
	var status int
	var message, kind, code string
	switch v.Decision {
	case budget.Exceeded:
		status, kind, code = http.StatusPaymentRequired, "budget_exceeded", "project_budget_exceeded"
		limit := strconv.FormatFloat(v.Limit, 'g', -1, 64)
		period := string(v.Period)
		if v.ResetAt != nil {
			period += ", resets " + v.ResetAt.UTC().Format(time.RFC3339)
		}
		message = fmt.Sprintf("project %s budget on %s exhausted: %.2f of %s %s (period: %s)",
			v.Project, v.Provider, v.Spent, limit, v.Currency, period)
	case budget.Unavailable:
		status, kind, code = http.StatusServiceUnavailable, "budget_unavailable", "project_budget_unavailable"
		message = fmt.Sprintf("project %s budget on %s is not loaded yet; retry shortly", v.Project, v.Provider)
	default:
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	body, _ := json.Marshal(map[string]any{
		"error": map[string]string{"message": message, "type": kind, "code": code},
	})
	w.Write(body)
}
