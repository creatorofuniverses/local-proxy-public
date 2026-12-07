// Package dashboards embeds the Grafana dashboard JSON so other programs
// (the static report) can run the very same SQL instead of re-implementing
// it: the dashboards are the source of truth for derived metrics such as
// provider-pin compliance (ADR-0003).
package dashboards

import (
	"embed"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// FS holds the dashboard JSON files.
//
//go:embed *.json
var FS embed.FS

type embeddedPanel struct {
	Title   string          `json:"title"`
	Panels  []embeddedPanel `json:"panels"`
	Targets []struct {
		RawSQL string `json:"rawSql"`
	} `json:"targets"`
}

// PanelSQL returns the first target's rawSql of the panel titled exactly
// title in the named dashboard file, searching nested (row) panels too.
func PanelSQL(file, title string) (string, error) {
	raw, err := FS.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("dashboard %s: %w", file, err)
	}
	var d struct {
		Panels []embeddedPanel `json:"panels"`
	}
	if err := json.Unmarshal(raw, &d); err != nil {
		return "", fmt.Errorf("dashboard %s: %w", file, err)
	}
	if p, ok := findPanel(d.Panels, title); ok {
		if len(p.Targets) == 0 || p.Targets[0].RawSQL == "" {
			return "", fmt.Errorf("dashboard %s: panel %q has no SQL", file, title)
		}
		return p.Targets[0].RawSQL, nil
	}
	return "", fmt.Errorf("dashboard %s: no panel titled %q", file, title)
}

func findPanel(panels []embeddedPanel, title string) (embeddedPanel, bool) {
	for _, p := range panels {
		if p.Title == title {
			return p, true
		}
		if got, ok := findPanel(p.Panels, title); ok {
			return got, true
		}
	}
	return embeddedPanel{}, false
}

var timeFilterRe = regexp.MustCompile(`\$__timeFilter\(([^)]+)\)`)

// ExpandForReport replaces the Grafana macros of a dashboard query with a
// fixed window and fixed provider/model lists. $__timeFilter(col) becomes
// "col >= 'since' AND col < 'until'" (RFC3339, UTC); ${provider:sqlstring}
// and ${model:sqlstring} become comma-joined quoted literals with ' doubled.
func ExpandForReport(sql string, since, until time.Time, providers, models []string) string {
	sql = timeFilterRe.ReplaceAllStringFunc(sql, func(m string) string {
		col := strings.TrimSpace(timeFilterRe.FindStringSubmatch(m)[1])
		return fmt.Sprintf("%s >= '%s' AND %s < '%s'", col,
			since.UTC().Format(time.RFC3339), col, until.UTC().Format(time.RFC3339))
	})
	sql = strings.ReplaceAll(sql, "${provider:sqlstring}", quoteList(providers))
	sql = strings.ReplaceAll(sql, "${model:sqlstring}", quoteList(models))
	return sql
}

func quoteList(vs []string) string {
	q := make([]string, len(vs))
	for i, v := range vs {
		q[i] = "'" + strings.ReplaceAll(v, "'", "''") + "'"
	}
	return strings.Join(q, ",")
}
