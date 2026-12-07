package dashboards

import (
	"strings"
	"testing"
	"time"
)

func TestPanelSQLFindsCompliancePanel(t *testing.T) {
	sql, err := PanelSQL("model-provider-overview.json", "Соблюдение строгого provider pin")
	if err != nil {
		t.Fatal(err)
	}
	if sql == "" || !strings.Contains(sql, "$__timeFilter") {
		t.Errorf("unexpected SQL: %.80s", sql)
	}
}

func TestPanelSQLUnknownTitle(t *testing.T) {
	if _, err := PanelSQL("model-provider-overview.json", "no such panel"); err == nil {
		t.Error("want error for unknown title")
	}
	if _, err := PanelSQL("missing.json", "x"); err == nil {
		t.Error("want error for unknown file")
	}
}

func TestExpandForReportQuotes(t *testing.T) {
	since := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	until := since.Add(48 * time.Hour)
	got := ExpandForReport("WHERE $__timeFilter(e.call_ts) AND $__timeFilter(ts) AND p IN (${provider:sqlstring}) AND m IN (${model:sqlstring})",
		since, until, []string{"routerai", "o'rg"}, []string{"it's"})
	want := "WHERE e.call_ts >= '2026-11-01T00:00:00Z' AND e.call_ts < '2026-11-03T00:00:00Z' AND ts >= '2026-11-01T00:00:00Z' AND ts < '2026-11-03T00:00:00Z' AND p IN ('routerai','o''rg') AND m IN ('it''s')"
	if got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
