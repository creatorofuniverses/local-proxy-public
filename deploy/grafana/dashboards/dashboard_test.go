package dashboards

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

type dashboard struct {
	UID         string `json:"uid"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Templating  struct {
		List []struct {
			Name       string `json:"name"`
			Query      string `json:"query"`
			Multi      bool   `json:"multi"`
			IncludeAll bool   `json:"includeAll"`
		} `json:"list"`
	} `json:"templating"`
	Panels []panel `json:"panels"`
}

type panel struct {
	ID          int    `json:"id"`
	Type        string `json:"type"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Repeat      string `json:"repeat"`
	MaxPerRow   int    `json:"maxPerRow"`
	GridPos     struct {
		X int `json:"x"`
		Y int `json:"y"`
		W int `json:"w"`
		H int `json:"h"`
	} `json:"gridPos"`
	Targets []struct {
		RawSQL string `json:"rawSql"`
	} `json:"targets"`
	Transformations []struct {
		ID string `json:"id"`
	} `json:"transformations"`
	Options struct {
		Stacking string `json:"stacking"`
	} `json:"options"`
}

func loadDashboard(t *testing.T, path string) dashboard {
	t.Helper()

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read dashboard: %v", err)
	}
	var got dashboard
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("decode dashboard JSON: %v", err)
	}
	return got
}

func TestModelProviderDashboardPresentsOperationalOverview(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	if got.UID != "local-proxy-model-provider-overview" {
		t.Errorf("uid = %q", got.UID)
	}
	if got.Title == "" || got.Description == "" {
		t.Error("dashboard needs a human-readable title and description")
	}

	wantVariables := map[string]bool{
		"provider": false,
		"model":    false,
		"upstream": false,
	}
	for _, variable := range got.Templating.List {
		if _, ok := wantVariables[variable.Name]; ok && variable.Multi && variable.IncludeAll {
			wantVariables[variable.Name] = true
		}
	}
	for name, valid := range wantVariables {
		if !valid {
			t.Errorf("variable %q must support multi-select and All", name)
		}
	}

	wantSections := map[string]bool{
		"Качество данных": false,
		"Отказы — наблюдательная сводка по моделям":     false,
		"Задержки — наблюдательная сводка по моделям":   false,
		"Распределение полного времени ответа total_ms": false,
		"Reasoning и соблюдение маршрута":               false,
		"Другие сигналы": false,
	}
	visuals := 0
	tables := 0
	seenIDs := make(map[int]bool)
	for _, p := range got.Panels {
		if seenIDs[p.ID] {
			t.Errorf("duplicate panel id %d", p.ID)
		}
		seenIDs[p.ID] = true
		if p.GridPos.X < 0 || p.GridPos.W <= 0 || p.GridPos.X+p.GridPos.W > 24 {
			t.Errorf("panel %q is outside Grafana's 24-column grid", p.Title)
		}
		if p.Type == "row" {
			if _, ok := wantSections[p.Title]; ok {
				wantSections[p.Title] = true
			}
			continue
		}
		if p.Description == "" {
			t.Errorf("panel %q must explain how to read it", p.Title)
		}
		switch p.Type {
		case "timeseries", "bargauge", "barchart", "stat", "piechart", "heatmap":
			visuals++
		case "table":
			tables++
		}
	}
	for title, found := range wantSections {
		if !found {
			t.Errorf("missing section %q", title)
		}
	}
	if visuals < 8 {
		t.Errorf("visual panels = %d, want at least 8", visuals)
	}
	if tables < 2 {
		t.Errorf("tables = %d, want at least 2", tables)
	}
}

func TestModelProviderDashboardKeepsReliabilityPopulationExplicit(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	failureQueries := 0
	for _, p := range got.Panels {
		if !strings.Contains(strings.ToLower(p.Title), "отказ") {
			continue
		}
		for _, target := range p.Targets {
			if target.RawSQL == "" {
				continue
			}
			failureQueries++
			query := strings.Join(strings.Fields(target.RawSQL), " ")
			for _, fragment := range []string{
				"surface IN ('chat','messages')",
				"NOT unparsed",
				"NOT peek_truncated",
				"outcome IN ('upstream_error','timeout','stream_broken')",
				"coalesce(error_class,'') <> 'bad_request'",
				"(outcome = 'client_abort' AND ttft_ms IS NULL)",
			} {
				if !strings.Contains(query, fragment) {
					t.Errorf("failure panel %q query does not contain %q", p.Title, fragment)
				}
			}
		}
	}
	if failureQueries < 3 {
		t.Errorf("failure queries = %d, want at least 3 complementary views", failureQueries)
	}
}

func TestModelProviderDashboardShowsTokenFailures(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")
	for _, panel := range got.Panels {
		if panel.Title != "Наблюдательная таблица отказов по моделям и провайдерам" {
			continue
		}
		if len(panel.Targets) != 1 || !strings.Contains(panel.Targets[0].RawSQL, "count(*) FILTER (WHERE error_class = 'token') AS token") {
			t.Fatal("failure breakdown must expose token transport failures")
		}
		return
	}
	t.Fatal("missing failure breakdown table")
}

func TestModelProviderDashboardShowsSampleCoverageForLatency(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Type != "table" || !strings.Contains(strings.ToLower(p.Title), "задерж") {
			continue
		}
		if len(p.Targets) != 1 {
			t.Fatalf("latency table targets = %d, want 1", len(p.Targets))
		}
		query := p.Targets[0].RawSQL
		for _, fragment := range []string{"n_total", "n_ttft", "p50_ttft_ms", "p95_ttft_ms", "p99_ttft_ms", "p95_total_ms"} {
			if !strings.Contains(query, fragment) {
				t.Errorf("latency table query does not expose %q", fragment)
			}
		}
		return
	}
	t.Fatal("missing latency sample-coverage table")
}

func TestModelProviderDashboardDoesNotTurnMissingStreamsIntoZeroCoverage(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Покрытие TTFT у stream" {
			continue
		}
		if len(p.Targets) != 1 {
			t.Fatalf("TTFT coverage targets = %d, want 1", len(p.Targets))
		}
		if strings.Contains(strings.ToLower(p.Targets[0].RawSQL), "coalesce(") {
			t.Error("TTFT coverage must stay NULL when there are no streaming calls; zero would look like measured 0% coverage")
		}
		return
	}
	t.Fatal("missing TTFT coverage stat")
}

func TestModelProviderDashboardGenerationSpeedUsesOnlyStreamingCalls(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Медианная скорость генерации — provider × model" {
			continue
		}
		if len(p.Targets) != 1 {
			t.Fatalf("generation-speed targets = %d, want 1", len(p.Targets))
		}
		if !strings.Contains(p.Targets[0].RawSQL, "AND stream AND") {
			t.Error("generation-speed query must exclude non-streaming responses")
		}
		return
	}
	t.Fatal("missing generation-speed panel")
}

func TestModelProviderDashboardSummarySpeedUsesOnlyStreamingCalls(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Токены, cache, reasoning и покрытие стоимости" {
			continue
		}
		query := p.Targets[0].RawSQL
		if !strings.Contains(query, "avg(completion_tokens::numeric * 1000 / NULLIF(stream_ms, 0)) FILTER (WHERE stream") {
			t.Error("summary token speed must exclude non-streaming responses")
		}
		if !strings.Contains(query, "n_speed") {
			t.Error("summary token speed must expose its sample count")
		}
		return
	}
	t.Fatal("missing token summary table")
}

func TestModelProviderDashboardExcludesUnparsedFromEveryTTFTAggregate(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	panels := make(map[int]panel, len(got.Panels))
	for _, p := range got.Panels {
		panels[p.ID] = p
	}

	coverage := panels[6].Targets[0].RawSQL
	for _, fragment := range []string{
		"count(ttft_ms) FILTER (WHERE NOT unparsed AND NOT peek_truncated)",
		"count(*) FILTER (WHERE stream AND NOT unparsed AND NOT peek_truncated)",
	} {
		if !strings.Contains(coverage, fragment) {
			t.Errorf("TTFT coverage query does not contain %q", fragment)
		}
	}

	for _, id := range []int{15, 17} {
		query := panels[id].Targets[0].RawSQL
		if !strings.Contains(query, "AND NOT unparsed AND NOT peek_truncated AND ttft_ms IS NOT NULL") {
			t.Errorf("TTFT panel %d does not exclude unparsed rows", id)
		}
	}

	tableQuery := panels[19].Targets[0].RawSQL
	for _, fragment := range []string{
		"n_stream",
		"count(ttft_ms) FILTER (WHERE NOT unparsed) AS n_ttft",
		"WITHIN GROUP (ORDER BY ttft_ms) FILTER (WHERE NOT unparsed) AS p95_ttft_ms",
	} {
		if !strings.Contains(tableQuery, fragment) {
			t.Errorf("latency table does not contain %q", fragment)
		}
	}
}

func TestModelProviderDashboardMakesUpstreamAttributionCoverageExplicit(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	if !strings.Contains(strings.ToLower(got.Description), "именованного upstream") {
		t.Error("dashboard description must warn that a named upstream filter conditions the population")
	}

	panels := make(map[int]panel, len(got.Panels))
	for _, p := range got.Panels {
		panels[p.ID] = p
	}
	attributionQuery := panels[22].Targets[0].RawSQL
	if !strings.Contains(attributionQuery, "NOT unparsed AND NOT peek_truncated") {
		t.Error("upstream traffic share must exclude responses whose attribution could not be parsed")
	}

	coverage, ok := panels[25]
	if !ok || coverage.Type != "stat" {
		t.Fatal("missing upstream attribution coverage stat")
	}
	if !strings.Contains(coverage.Targets[0].RawSQL, "upstream_provider <> ''") {
		t.Error("upstream attribution coverage must count only reported backend names")
	}

	latencyTable := panels[19].Targets[0].RawSQL
	if strings.Contains(latencyTable, "AS upstream") || strings.Contains(latencyTable, "GROUP BY provider, model, upstream_provider") {
		t.Error("all-row latency totals must not be grouped under untrustworthy upstream attribution")
	}
}

func TestModelProviderDashboardDoesNotTreatMissingTokenDetailsAsZero(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.ID != 24 {
			continue
		}
		query := p.Targets[0].RawSQL
		for _, fragment := range []string{
			"cache_signal_pct",
			"reasoning_coverage_pct",
			"sum(prompt_tokens) FILTER (WHERE cached_tokens IS NOT NULL)",
			"sum(completion_tokens) FILTER (WHERE reasoning_tokens IS NOT NULL)",
		} {
			if !strings.Contains(query, fragment) {
				t.Errorf("token detail summary does not contain %q", fragment)
			}
		}
		description := strings.ToLower(p.Description)
		if !strings.Contains(description, "messages") || !strings.Contains(description, "cache hit") {
			t.Error("token detail summary must explain the conditional cache semantics for messages")
		}
		return
	}
	t.Fatal("missing token detail summary")
}

func TestModelProviderComparisonsAreLabelledObservational(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	panels := make(map[int]panel, len(got.Panels))
	for _, p := range got.Panels {
		panels[p.ID] = p
	}
	for _, id := range []int{10, 11, 13, 15, 16, 17, 18, 19, 29} {
		p := panels[id]
		if !strings.Contains(strings.ToLower(p.Title), "наблюдатель") {
			t.Errorf("comparison panel %d title %q is not labelled observational", id, p.Title)
		}
		if !strings.Contains(strings.ToLower(p.Description), "не контролируем") {
			t.Errorf("comparison panel %d does not explain that it is not a controlled comparison", id)
		}
	}
}

func TestModelProviderDashboardGivesWideFailureTableFullRow(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.ID != 13 {
			continue
		}
		if p.GridPos.X != 0 || p.GridPos.W != 24 {
			t.Errorf("wide failure table grid = x:%d w:%d, want x:0 w:24", p.GridPos.X, p.GridPos.W)
		}
		return
	}
	t.Fatal("missing failure detail table")
}

func TestModelProviderDashboardShowsFullLatencyQuantileProfile(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Наблюдательная: перцентили total_ms — provider × model" {
			continue
		}
		if p.Type != "barchart" {
			t.Errorf("quantile profile type = %q, want barchart", p.Type)
		}
		query := p.Targets[0].RawSQL
		for _, percentile := range []string{"p50_ms", "p75_ms", "p90_ms", "p95_ms", "p99_ms"} {
			if !strings.Contains(query, percentile) {
				t.Errorf("quantile profile does not expose %s", percentile)
			}
		}
		if !strings.Contains(query, "provider || ' / '") || !strings.Contains(query, "model") || !strings.Contains(query, "(n=") {
			t.Error("quantile profile must identify provider, model, and sample count")
		}
		return
	}
	t.Fatal("missing total_ms quantile profile")
}

func TestModelProviderDashboardShowsPercentLatencyBuckets(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Наблюдательная: доля запросов по диапазонам total_ms" {
			continue
		}
		if p.Type != "barchart" || p.Options.Stacking != "normal" {
			t.Errorf("latency buckets must be a stacked barchart, got type=%q stacking=%q", p.Type, p.Options.Stacking)
		}
		query := p.Targets[0].RawSQL
		for _, bucket := range []string{"lt_2s_pct", "2_5s_pct", "5_10s_pct", "10_30s_pct", "30_60s_pct", "ge_60s_pct"} {
			if !strings.Contains(query, bucket) {
				t.Errorf("latency bucket chart does not expose %s", bucket)
			}
		}
		if strings.Contains(query, "round(") {
			t.Error("stacked latency bucket values must remain unrounded so segments sum to 100%")
		}
		return
	}
	t.Fatal("missing percentage latency buckets")
}

func TestModelProviderDashboardRepeatsProviderHistogramPerModel(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, p := range got.Panels {
		if p.Title != "Наблюдательная: total_ms без верхнего 1% — модель: $model" {
			continue
		}
		if p.Type != "histogram" || p.Repeat != "model" || p.MaxPerRow != 2 {
			t.Errorf("histogram config = type:%q repeat:%q maxPerRow:%d", p.Type, p.Repeat, p.MaxPerRow)
		}
		query := p.Targets[0].RawSQL
		for _, fragment := range []string{
			"ceil(0.99 * original_n)",
			"sample_rank <= 10000",
			"total_ms",
			"provider || ' (n='",
			"model = CASE WHEN ${model:sqlstring} = 'не определена' THEN '' ELSE ${model:sqlstring} END",
			"NOT peek_truncated",
		} {
			if !strings.Contains(query, fragment) {
				t.Errorf("histogram query does not contain %q", fragment)
			}
		}
		if len(p.Transformations) != 1 || p.Transformations[0].ID != "partitionByValues" {
			t.Error("histogram must split the selected model into provider series")
		}
		return
	}
	t.Fatal("missing repeated per-model latency histogram")
}

func TestModelProviderDashboardModelVariableExcludesUnsupportedSurfaces(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")

	for _, variable := range got.Templating.List {
		if variable.Name != "model" {
			continue
		}
		if !strings.Contains(variable.Query, "surface IN ('chat','messages')") {
			t.Error("model variable must not create empty repeated panels for models seen only on unsupported surfaces")
		}
		return
	}
	t.Fatal("missing model variable")
}

func TestModelProviderDashboardReasoningLatencyIsCompleteAndObservational(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")
	panels := make(map[int]panel, len(got.Panels))
	for _, p := range got.Panels {
		panels[p.ID] = p
	}
	row := panels[30]
	if row.Type != "row" || row.Title != "Reasoning и соблюдение маршрута" {
		t.Fatalf("missing reasoning/compliance row 30: %+v", row)
	}
	for _, id := range []int{31, 32} {
		p := panels[id]
		if len(p.Targets) != 1 {
			t.Fatalf("panel %d targets = %d, want 1", id, len(p.Targets))
		}
		query := p.Targets[0].RawSQL
		for _, fragment := range []string{
			"request_metadata_version = 1", "request_metadata_complete IS TRUE",
			"requested_reasoning_effort", "total_ms",
			"p50", "p75", "p95", "p99",
		} {
			if !strings.Contains(query, fragment) {
				t.Errorf("reasoning panel %d query missing %q", id, fragment)
			}
		}
		if !strings.Contains(strings.ToLower(p.Title), "наблюдатель") ||
			!strings.Contains(strings.ToLower(p.Description), "не контролируем") {
			t.Errorf("reasoning latency panel %d must be labelled observational", id)
		}
	}
	if strings.Contains(panels[31].Targets[0].RawSQL, "NOT unparsed") {
		t.Error("total_ms reasoning profile must retain unparsed responses")
	}
	if !strings.Contains(panels[31].Targets[0].RawSQL, "(n=") {
		t.Error("reasoning latency barchart must show sample size in its series label")
	}
	if strings.Contains(panels[31].Targets[0].RawSQL, "count(*) AS n") {
		t.Error("barchart must keep n in its label, not plot it on the millisecond axis")
	}
	for _, fragment := range []string{
		"count(*) AS n",
		"n_max_tokens", "p50_max_tokens", "p95_max_tokens",
		"n_reasoning_tokens", "reasoning_token_coverage_pct", "reasoning_share_pct",
		"reasoning_tokens IS NOT NULL AND completion_tokens IS NOT NULL",
	} {
		if !strings.Contains(panels[32].Targets[0].RawSQL, fragment) {
			t.Errorf("reasoning detail query missing %q", fragment)
		}
	}
}

func TestModelProviderDashboardProviderPinClassificationAndEvidence(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")
	panels := make(map[int]panel, len(got.Panels))
	for _, p := range got.Panels {
		panels[p.ID] = p
	}
	for _, id := range []int{33, 34} {
		p := panels[id]
		if len(p.Targets) != 1 {
			t.Fatalf("pin panel %d targets = %d, want 1", id, len(p.Targets))
		}
		query := p.Targets[0].RawSQL
		for _, fragment := range []string{
			"'not_requested'", "'preference_only'", "'exact_match'", "'provider_family_match'", "'mismatch'",
			"'request_failed'", "'unverifiable'", "cardinality(c.requested_provider_only) > 0",
			"requested_model_allow_fallbacks IS FALSE", "resolved_upstream_provider",
			"requested_model_provider", "request_metadata_complete IS TRUE",
			"provider_evidence_source", "c.id=e.call_id", "c.ts=e.call_ts",
		} {
			if !strings.Contains(query, fragment) {
				t.Errorf("pin panel %d query missing %q", id, fragment)
			}
		}
		if strings.Contains(query, "${upstream:sqlstring}") {
			t.Errorf("pin panel %d must not condition compliance on actual-upstream filter", id)
		}
	}
	if strings.Contains(strings.ToLower(panels[33].Targets[0].RawSQL), "round(") {
		t.Error("pin status percentages must remain unrounded")
	}
	if strings.Contains(panels[33].Targets[0].RawSQL, "count(*) AS n") {
		t.Error("pin barchart must keep n in its label, not plot it as a percentage series")
	}
	detail := panels[34].Targets[0].RawSQL
	for _, fragment := range []string{
		"pin_status IN ('mismatch','provider_family_match')", "requested_provider_only", "requested_model_provider",
		"response_provider", "lookup_provider", "provider_evidence_source", "LIMIT 200",
	} {
		if !strings.Contains(detail, fragment) {
			t.Errorf("pin mismatch evidence query missing %q", fragment)
		}
	}
}

func TestModelProviderDashboardResponseModelMismatchIsLiteralAndVerifiable(t *testing.T) {
	got := loadDashboard(t, "model-provider-overview.json")
	var p panel
	for _, candidate := range got.Panels {
		if candidate.ID == 35 {
			p = candidate
			break
		}
	}
	if p.Type != "table" {
		t.Fatalf("response-model panel 35 type = %q, want table", p.Type)
	}
	query := p.Targets[0].RawSQL
	for _, fragment := range []string{
		"NULLIF(btrim(requested_model_base), '') IS NOT NULL",
		"NULLIF(btrim(response_model), '') IS NOT NULL",
		"btrim(requested_model_base) <> btrim(response_model)",
		"LIMIT 200",
	} {
		if !strings.Contains(query, fragment) {
			t.Errorf("response-model mismatch query missing %q", fragment)
		}
	}
	if strings.Contains(query, "${upstream:sqlstring}") {
		t.Error("response-model mismatch panel must not use actual-upstream filter")
	}
	text := strings.ToLower(p.Title + " " + p.Description)
	if !strings.Contains(text, "буквальн") || !strings.Contains(text, "не семантическ") {
		t.Error("response-model mismatch panel must explain literal, non-semantic comparison")
	}
}

func TestModelProviderDashboardRequestedActualQueriesExecute(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}

	got := loadDashboard(t, "model-provider-overview.json")
	for _, p := range got.Panels {
		if p.ID < 31 || p.ID > 35 {
			continue
		}
		query := p.Targets[0].RawSQL
		query = expandDashboardSQL(query, "'openrouter','routerai'", "'deepseek/deepseek-v4-flash','raw-model','model-a'")
		if _, err := pool.Exec(ctx, "EXPLAIN "+query); err != nil {
			t.Errorf("panel %d (%s) SQL does not execute: %v", p.ID, p.Title, err)
		}
	}
}

func expandDashboardSQL(query, providers, models string) string {
	query = strings.ReplaceAll(query, "$__timeFilter(c.ts)", "c.ts >= now() - interval '1 hour' AND c.ts < now() + interval '1 hour'")
	query = strings.ReplaceAll(query, "$__timeFilter(ts)", "ts >= now() - interval '1 hour' AND ts < now() + interval '1 hour'")
	query = strings.ReplaceAll(query, "${provider:sqlstring}", providers)
	query = strings.ReplaceAll(query, "${model:sqlstring}", models)
	return query
}

func dashboardI16(v int16) *int16      { return &v }
func dashboardBool(v bool) *bool       { return &v }
func dashboardString(v string) *string { return &v }

func TestModelProviderDashboardComplianceCTEClassifiesSyntheticCases(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}

	now := time.Now().UTC()
	unique := strconv.FormatInt(now.UnixNano(), 10)
	provider := "dashboard-pin-" + unique
	model := "dashboard-model-" + unique
	base := func(i int) event.CallEvent {
		return event.CallEvent{
			ID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i), TS: now.Add(time.Duration(i) * time.Microsecond),
			KeyID: "dashboard-test", Provider: provider, Surface: "chat", Model: model,
			Outcome: event.OutcomeOK, TotalMs: int64(i), RequestMetadataVersion: dashboardI16(1),
			RequestMetadataComplete: dashboardBool(true), RequestedModelBase: dashboardString(model),
		}
	}
	events := make([]event.CallEvent, 18)
	for i := range events {
		events[i] = base(i + 1)
		events[i].KeyID = "dashboard-test-" + unique
	}
	events[0].RequestedProviderOnly = []string{"deepinfra"}
	events[0].UpstreamProvider = "DeepInfra"
	events[1].RequestedProviderOnly = []string{"deepinfra"}
	events[1].UpstreamProvider = "Wafer"
	events[2].RequestedModelProvider = dashboardString("deepinfra")
	events[2].RequestedModelAllowFallbacks = dashboardBool(false)
	events[2].UpstreamProvider = "DeepInfra"
	events[3].RequestedModelProvider = dashboardString("deepinfra")
	events[3].RequestedModelAllowFallbacks = dashboardBool(false)
	events[3].UpstreamProvider = "Wafer"
	events[4].RequestedProviderOnly = []string{"deepinfra"}
	events[4].Outcome = event.OutcomeUpstreamError
	events[4].HTTPStatus = 404
	events[5].RequestedProviderOnly = []string{"deepinfra"}
	events[5].Unparsed = true
	events[6].UpstreamProvider = "GMICloud"
	events[7].RequestedModelProvider = dashboardString("deepinfra")
	events[7].RequestedModelAllowFallbacks = dashboardBool(true)
	events[7].UpstreamProvider = "Wafer"
	events[8].RequestedProviderOnly = []string{"deepinfra"}
	events[8].UpstreamProvider = "  DeepInfra  "
	events[9].RequestedProviderOnly = []string{"deepinfra"}
	events[9].RequestedModelProvider = dashboardString("wafer")
	events[9].RequestedModelAllowFallbacks = dashboardBool(false)
	events[9].UpstreamProvider = "deepinfra"
	events[10].Provider = "polzaai"
	events[10].RequestedProviderOnly = []string{"novita/fp8"}
	events[10].UpstreamProvider = "openrouter"
	events[11].Provider = "alltokens"
	events[11].RequestedProviderOnly = []string{"z-ai/fp8"}
	events[11].UpstreamProvider = "Z.AI"
	events[12].Provider = "alltokens"
	events[12].RequestedProviderOnly = []string{"deepinfra"}
	events[12].UpstreamProvider = "Wafer"
	events[13].Provider = "alltokens"
	events[13].RequestedProviderOnly = []string{"deepinfra"}
	events[13].UpstreamProvider = "DeepInfra"
	events[14].Provider = "alltokens"
	events[14].RequestedProviderOnly = []string{"deepinfra"}
	events[14].UpstreamProvider = "DeepInfra"
	events[15].Provider = "alltokens"
	events[15].RequestedProviderOnly = []string{"deepinfra"}
	events[15].UpstreamProvider = "DeepInfra"
	events[16].Provider = "polzaai"
	events[16].RequestedProviderOnly = []string{"novita/fp8"}
	events[16].RequestedModelProvider = dashboardString("Novita")
	events[16].RequestedModelAllowFallbacks = dashboardBool(false)
	events[16].UpstreamProvider = "openrouter"
	events[17].Provider = "alltokens"
	events[17].RequestedProviderOnly = []string{"Wafer", "deepinfra"}
	events[17].UpstreamProvider = "Wafer"

	if err := store.NewPostgres(pool).WriteBatch(ctx, events); err != nil {
		t.Fatalf("seed compliance cases: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM call_route_enrichments e
			USING calls c WHERE e.call_id=c.id AND e.call_ts=c.ts AND c.keyid=$1`, "dashboard-test-"+unique)
		_, _ = pool.Exec(context.Background(), `DELETE FROM calls WHERE keyid=$1`, "dashboard-test-"+unique)
	})
	lookupRows := []struct {
		index    int
		provider string
		status   string
	}{
		{10, "Novita", "complete"},
		{11, "Z.AI", "complete"},
		{12, "DeepInfra", "complete"},
		{14, "Wafer", "complete"},
		{15, "", "terminal"},
		{16, "Novita", "complete"},
		{17, "DeepInfra", "complete"},
	}
	for _, lookup := range lookupRows {
		ev := events[lookup.index]
		lookupSource := map[string]string{
			"openrouter": "openrouter_generation",
			"polzaai":    "polza_generation_history",
			"alltokens":  "alltokens_route_explain",
		}[ev.Provider]
		_, err := pool.Exec(ctx, `INSERT INTO call_route_enrichments (
			call_id, call_ts, router, lookup_generation_id, lookup_id_source,
			lookup_source, lookup_version, status, resolved_upstream_provider,
			completed_at, last_error_class
		) VALUES ($1,$2,$3,$4,'response_body',$5,1,$6,NULLIF($7,''),
			CASE WHEN $6='complete' THEN now() END,
			CASE WHEN $6='terminal' THEN 'schema' END)`,
			ev.ID, ev.TS, ev.Provider, "dashboard-"+unique+"-"+strconv.Itoa(lookup.index),
			lookupSource, lookup.status, lookup.provider)
		if err != nil {
			t.Fatalf("seed lookup case %d: %v", lookup.index, err)
		}
	}
	dashboard := loadDashboard(t, "model-provider-overview.json")
	var rawSQL string
	for _, p := range dashboard.Panels {
		if p.ID == 34 {
			rawSQL = p.Targets[0].RawSQL
			break
		}
	}
	finalSelect := strings.LastIndex(rawSQL, "SELECT ts AS time")
	if finalSelect < 0 {
		t.Fatal("panel 34 query no longer exposes its classification CTE")
	}
	query := rawSQL[:finalSelect] + "SELECT pin_status, provider_evidence_source FROM classified ORDER BY ts"
	query = expandDashboardSQL(query, "'"+provider+"','polzaai','alltokens'", "'"+model+"'")
	rows, err := pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("execute compliance CTE: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var status, source string
		if err := rows.Scan(&status, &source); err != nil {
			t.Fatalf("scan status: %v", err)
		}
		got = append(got, status+"|"+source)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("status rows: %v", err)
	}
	want := []string{
		"exact_match|response", "mismatch|response", "exact_match|response", "mismatch|response",
		"request_failed|none", "unverifiable|none", "not_requested|response", "preference_only|response",
		"exact_match|response", "mismatch|response", "provider_family_match|lookup",
		"provider_family_match|lookup", "exact_match|lookup", "exact_match|response",
		"mismatch|lookup", "exact_match|response", "provider_family_match|lookup", "exact_match|lookup",
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("statuses = %v, want %v", got, want)
	}
}

func TestAllDashboardQueriesExecuteOnMigratedSchema(t *testing.T) {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatalf("begin read-only verification: %v", err)
	}
	defer tx.Rollback(ctx)

	for _, path := range []string{"reliability.json", "exploration.json", "model-provider-overview.json", "route-enrichment.json"} {
		dashboard := loadDashboard(t, path)
		for _, p := range dashboard.Panels {
			for targetIndex, target := range p.Targets {
				if target.RawSQL == "" {
					continue
				}
				query := target.RawSQL
				query = strings.ReplaceAll(query, "$__timeFilter(c.ts)", "c.ts >= now() - interval '7 days' AND c.ts < now()")
				query = strings.ReplaceAll(query, "$__timeFilter(e.call_ts)", "e.call_ts >= now() - interval '7 days' AND e.call_ts < now()")
				query = strings.ReplaceAll(query, "$__timeFilter(ts)", "ts >= now() - interval '7 days' AND ts < now()")
				query = strings.ReplaceAll(query, "$__timeGroup(ts, $__interval)", "date_trunc('hour', ts)")
				query = strings.ReplaceAll(query, "$__timeGroup(ts, '1h')", "date_trunc('hour', ts)")
				query = strings.ReplaceAll(query, "$__timeGroup(ts,'1h')", "date_trunc('hour', ts)")
				query = strings.ReplaceAll(query, "${provider:sqlstring}", "'openrouter'")
				query = strings.ReplaceAll(query, "${model:sqlstring}", "'model-a'")
				query = strings.ReplaceAll(query, "${upstream:sqlstring}", "'не сообщён'")
				query = strings.ReplaceAll(query, "${router:sqlstring}", "'openrouter'")
				if strings.Contains(query, "$__") || strings.Contains(query, "${") {
					t.Errorf("%s panel %d target %d still has an unsubstituted macro: %s", path, p.ID, targetIndex, query)
					continue
				}
				if _, err := tx.Exec(ctx, "SELECT count(*) FROM ("+query+") AS checked"); err != nil {
					t.Errorf("%s panel %d (%s) target %d SQL failed: %v", path, p.ID, p.Title, targetIndex, err)
				}
			}
		}
	}
}

func TestRouteEnrichmentDashboardHasOperationalAndProvenanceViews(t *testing.T) {
	got := loadDashboard(t, "route-enrichment.json")
	if got.UID != "local-proxy-route-enrichment" || got.Title == "" || got.Description == "" {
		t.Fatalf("dashboard identity is incomplete: uid=%q title=%q", got.UID, got.Title)
	}
	var routerVariable bool
	for _, variable := range got.Templating.List {
		if variable.Name == "router" && variable.Multi && variable.IncludeAll {
			routerVariable = true
		}
	}
	if !routerVariable {
		t.Fatal("router variable must support multi-select and All")
	}
	joined := ""
	for _, panel := range got.Panels {
		if panel.Type != "row" && panel.Description == "" {
			t.Errorf("panel %q has no description", panel.Title)
		}
		for _, target := range panel.Targets {
			joined += "\n" + target.RawSQL
		}
	}
	for _, fragment := range []string{
		"route_enrichment_pending", "epoch_started_at", "next_attempt_at",
		"last_error_class", "resolved_upstream_provider", "resolved_response_model",
		"resolved_prompt_tokens", "resolved_cost_currency", "call_route_attempts",
		"upstream_provider AS response_provider", "resolved_upstream_provider AS lookup_provider",
		"status = 'terminal'", "status = 'complete'",
	} {
		if !strings.Contains(joined, fragment) {
			t.Errorf("dashboard queries missing %q", fragment)
		}
	}
	if strings.Contains(joined, "pin_status") || strings.Contains(joined, "requested_provider_only") {
		t.Error("technical enrichment dashboard must not redefine provider-pin compliance")
	}
}

func TestRouteEnrichmentDashboardNeverSumsAcrossCurrencies(t *testing.T) {
	got := loadDashboard(t, "route-enrichment.json")
	for _, panel := range got.Panels {
		for _, target := range panel.Targets {
			query := strings.ToLower(target.RawSQL)
			if strings.Contains(query, "sum(resolved_cost)") && !strings.Contains(query, "group by") {
				t.Errorf("panel %q sums cost without a currency grouping", panel.Title)
			}
			if strings.Contains(query, "sum(resolved_cost)") && !strings.Contains(query, "resolved_cost_currency") {
				t.Errorf("panel %q sums cost without naming its currency", panel.Title)
			}
		}
	}
}

// TestReliabilityAuthDetailNamesThePooledKey pins that the AUTH breakdown
// separates pooled upstream keys: with ADR-0004 a revoked key is one label
// under a provider, and a NULL label is the default key.
func TestReliabilityAuthDetailNamesThePooledKey(t *testing.T) {
	const title = "AUTH-отказы по провайдерам (детализация индикатора)"
	var query string
	for _, p := range loadDashboard(t, "reliability.json").Panels {
		if p.Title == title && len(p.Targets) > 0 {
			query = p.Targets[0].RawSQL
		}
	}
	if query == "" {
		t.Fatalf("reliability panel %q not found", title)
	}

	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	provider := "dashboard-auth-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	var statQuery string
	for _, p := range loadDashboard(t, "reliability.json").Panels {
		if p.Title == "AUTH: отказ реального ключа провайдера" && len(p.Targets) > 0 {
			statQuery = p.Targets[0].RawSQL
		}
	}
	if statQuery == "" {
		t.Fatal("AUTH stat panel not found")
	}
	var statBefore int64
	if err := tx.QueryRow(ctx, "SELECT value FROM ("+expandDashboardSQL(statQuery, "", "")+") AS panel").Scan(&statBefore); err != nil {
		t.Fatalf("stat panel SQL: %v", err)
	}
	for _, row := range []struct {
		class string
		label *string
	}{{"auth", nil}, {"auth", nil}, {"auth", dashboardString("evolution")}, {"token_auth", dashboardString("evolution")}} {
		if _, err := tx.Exec(ctx, `INSERT INTO calls
			(id, ts, keyid, provider, surface, stream, outcome, error_class, upstream_key_label)
			VALUES (gen_random_uuid(), now(), 'dashboard-test', $1, 'chat', false, 'upstream_error', $3, $2)`,
			provider, row.label, row.class); err != nil {
			t.Fatalf("insert auth call: %v", err)
		}
	}
	rows, err := tx.Query(ctx, "SELECT provider, upstream_key_label, auth_failures FROM ("+
		expandDashboardSQL(query, "", "")+") AS panel WHERE provider = $1 ORDER BY upstream_key_label", provider)
	if err != nil {
		t.Fatalf("panel SQL: %v", err)
	}
	got := map[string]int64{}
	for rows.Next() {
		var p, label string
		var n int64
		if err := rows.Scan(&p, &label, &n); err != nil {
			t.Fatalf("scan: %v", err)
		}
		got[label] = n
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["default"] != 2 || got["evolution"] != 2 {
		t.Errorf("AUTH failures by key = %v, want map[default:2 evolution:2]", got)
	}
	var statAfter int64
	if err := tx.QueryRow(ctx, "SELECT value FROM ("+expandDashboardSQL(statQuery, "", "")+") AS panel").Scan(&statAfter); err != nil {
		t.Fatalf("stat panel SQL: %v", err)
	}
	if statAfter-statBefore != 4 {
		t.Errorf("AUTH stat grew by %d, want 4 (auth + token_auth rows)", statAfter-statBefore)
	}
}
