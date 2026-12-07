package enrich

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"local-proxy/internal/config"
	"local-proxy/internal/event"
	"local-proxy/internal/store"
)

func repositoryPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping Postgres integration test")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := store.Migrate(context.Background(), pool); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	return pool
}

func repositoryUUID(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func insertEnrichmentCall(t *testing.T, pool *pgxpool.Pool, provider, surface, headerID, bodyID string, pending bool, ts time.Time) event.CallEvent {
	t.Helper()
	ts = ts.UTC().Truncate(time.Microsecond)
	e := event.CallEvent{
		ID: repositoryUUID(t), TS: ts, KeyID: "enrich-test", Provider: provider,
		Surface: surface, Outcome: event.OutcomeOK, TotalMs: 1,
		GenerationID: bodyID, RouteEnrichmentPending: pending,
	}
	if headerID != "" {
		e.ResponseHeaderGenerationID = &headerID
	}
	if err := store.NewPostgres(pool).WriteBatch(context.Background(), []event.CallEvent{e}); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM call_route_enrichments WHERE call_id=$1`, e.ID)
		_, _ = pool.Exec(context.Background(), `DELETE FROM calls WHERE id=$1 AND ts=$2`, e.ID, e.TS)
	})
	return e
}

func TestMaterializePendingIsDurableAndIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	call := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-header", "gen-body", true, time.Now())

	n, err := repo.MaterializePending(ctx, []string{"openrouter"}, 10)
	if err != nil || n != 1 {
		t.Fatalf("MaterializePending = %d, %v; want 1, nil", n, err)
	}
	var id, source, lookupSource, status string
	var version int16
	var pending bool
	var epochStarted *time.Time
	if err := pool.QueryRow(ctx, `SELECT lookup_generation_id, lookup_id_source,
		lookup_source, status, lookup_version, epoch_started_at
		FROM call_route_enrichments WHERE call_id=$1 AND call_ts=$2`, call.ID, call.TS).
		Scan(&id, &source, &lookupSource, &status, &version, &epochStarted); err != nil {
		t.Fatalf("read materialized job: %v", err)
	}
	if id != "gen-header" || source != SourceResponseHeader || lookupSource != LookupSourceOpenRouter || status != StatusPending || version != 1 || epochStarted != nil {
		t.Errorf("materialized row = id=%q source=%q lookup=%q status=%q version=%d epoch=%v", id, source, lookupSource, status, version, epochStarted)
	}
	if err := pool.QueryRow(ctx, `SELECT route_enrichment_pending FROM calls WHERE id=$1 AND ts=$2`, call.ID, call.TS).Scan(&pending); err != nil {
		t.Fatalf("read pending: %v", err)
	}
	if pending {
		t.Fatal("pending intent was not cleared after job materialization")
	}

	if _, err := pool.Exec(ctx, `UPDATE calls SET route_enrichment_pending=true WHERE id=$1 AND ts=$2`, call.ID, call.TS); err != nil {
		t.Fatalf("restore pending: %v", err)
	}
	if n, err := repo.MaterializePending(ctx, []string{"openrouter"}, 10); err != nil || n != 1 {
		t.Fatalf("idempotent MaterializePending = %d, %v; want 1, nil", n, err)
	}
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_enrichments WHERE call_id=$1`, call.ID).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("job row count = %d, %v; want 1", rows, err)
	}
}

func TestMaterializeValidationLeavesIntentPending(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	valid := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-header", "", true, time.Now().Add(-time.Second))
	invalid := insertEnrichmentCall(t, pool, "openrouter", "messages", "", "msg-not-a-generation", true, time.Now())
	if _, err := repo.MaterializePending(ctx, []string{"openrouter"}, 10); err == nil {
		t.Fatal("ineligible pending call unexpectedly accepted")
	}
	for _, call := range []event.CallEvent{valid, invalid} {
		var pending bool
		if err := pool.QueryRow(ctx, `SELECT route_enrichment_pending FROM calls WHERE id=$1 AND ts=$2`, call.ID, call.TS).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if !pending {
			t.Errorf("validation error cleared durable pending intent for %s", call.ID)
		}
		var jobs int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_enrichments WHERE call_id=$1`, call.ID).Scan(&jobs); err != nil || jobs != 0 {
			t.Errorf("transaction leaked %d job(s) for %s: %v", jobs, call.ID, err)
		}
	}
}

func TestBackfillIsBoundedAndUsesEligibilityRules(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	since := time.Now().Add(-time.Hour).UTC().Truncate(time.Microsecond)
	old := insertEnrichmentCall(t, pool, "polzaai", "chat", "", "old-id", false, since.Add(-time.Minute))
	first := insertEnrichmentCall(t, pool, "openrouter", "messages", "header-id", "msg-body", false, since.Add(time.Minute))
	second := insertEnrichmentCall(t, pool, "alltokens", "chat", "", "alltokens-id", false, since.Add(2*time.Minute))
	invalid := insertEnrichmentCall(t, pool, "openrouter", "messages", "", "msg-anthropic", false, since.Add(3*time.Minute))

	if n, err := repo.Backfill(ctx, []string{"openrouter", "alltokens", "polzaai"}, since, 1); err != nil || n != 1 {
		t.Fatalf("first Backfill = %d, %v", n, err)
	}
	if n, err := repo.Backfill(ctx, []string{"openrouter", "alltokens", "polzaai"}, since, 1); err != nil || n != 1 {
		t.Fatalf("second Backfill = %d, %v", n, err)
	}
	if n, err := repo.Backfill(ctx, []string{"openrouter", "alltokens", "polzaai"}, since, 1); err != nil || n != 0 {
		t.Fatalf("final Backfill = %d, %v; want no eligible rows", n, err)
	}
	for _, tc := range []struct {
		id   string
		want int
	}{{old.ID, 0}, {first.ID, 1}, {second.ID, 1}, {invalid.ID, 0}} {
		var got int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_enrichments WHERE call_id=$1`, tc.id).Scan(&got); err != nil || got != tc.want {
			t.Errorf("job count for %s = %d, %v; want %d", tc.id, got, err, tc.want)
		}
	}
}

func TestClaimLeaseCountersVersionAndStaleToken(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	call := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-claim", "", true, time.Now())
	if _, err := repo.MaterializePending(ctx, []string{"openrouter"}, 10); err != nil {
		t.Fatal(err)
	}
	jobs, err := repo.Claim(ctx, map[string]int16{"openrouter": 1}, nil, 1, 30*time.Second)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Claim = %d jobs, %v", len(jobs), err)
	}
	job := jobs[0]
	if job.EpochTryCount != 1 || job.TotalTryCount != 1 || job.EpochStartedAt.IsZero() || job.ClaimToken == "" {
		t.Errorf("claimed counters/token/epoch = %+v", job)
	}
	stale := job
	stale.ClaimToken = repositoryUUID(t)
	ok, err := repo.Complete(ctx, stale, Result{Provider: "must-not-win"})
	if err != nil || ok {
		t.Fatalf("stale Complete = %v, %v; want false, nil", ok, err)
	}

	if _, err := pool.Exec(ctx, `UPDATE call_route_enrichments SET lease_until=now()-interval '1 second' WHERE call_id=$1`, call.ID); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := repo.Claim(ctx, map[string]int16{"openrouter": 1}, nil, 1, 30*time.Second)
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim = %d jobs, %v", len(reclaimed), err)
	}
	if reclaimed[0].ClaimToken == job.ClaimToken || reclaimed[0].EpochTryCount != 2 || reclaimed[0].TotalTryCount != 2 {
		t.Errorf("reclaimed job = %+v", reclaimed[0])
	}

	if _, err := pool.Exec(ctx, `UPDATE call_route_enrichments SET status='retry', claim_token=NULL, lease_until=NULL,
		next_attempt_at=now(), lookup_version=2 WHERE call_id=$1`, call.ID); err != nil {
		t.Fatal(err)
	}
	if jobs, err := repo.Claim(ctx, map[string]int16{"openrouter": 1}, nil, 1, 30*time.Second); err != nil || len(jobs) != 0 {
		t.Fatalf("older worker claimed newer job: %d, %v", len(jobs), err)
	}
	if jobs, err := repo.Claim(ctx, map[string]int16{"openrouter": 2}, nil, 1, 30*time.Second); err != nil || len(jobs) != 1 || jobs[0].LookupVersion != 2 {
		t.Fatalf("current worker claim = %+v, %v; want one version-2 job", jobs, err)
	}
}

func TestConcurrentClaimersGetDistinctJobs(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	first := insertEnrichmentCall(t, pool, "alltokens", "chat", "", "claim-a", true, time.Now().Add(-time.Second))
	second := insertEnrichmentCall(t, pool, "alltokens", "chat", "", "claim-b", true, time.Now())
	if n, err := repo.MaterializePending(ctx, []string{"alltokens"}, 10); err != nil || n != 2 {
		t.Fatalf("MaterializePending = %d, %v", n, err)
	}

	start := make(chan struct{})
	results := make(chan []Job, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			jobs, err := repo.Claim(ctx, map[string]int16{"alltokens": 1}, nil, 1, 30*time.Second)
			results <- jobs
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Claim: %v", err)
		}
	}
	got := map[string]bool{}
	for jobs := range results {
		if len(jobs) != 1 {
			t.Fatalf("concurrent Claim returned %d jobs, want 1", len(jobs))
		}
		got[jobs[0].CallID] = true
	}
	if len(got) != 2 || !got[first.ID] || !got[second.ID] {
		t.Fatalf("concurrent claims = %v, want distinct test calls", got)
	}
}

func TestCompleteRetryRequeueAndOrphanCleanup(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	call := insertEnrichmentCall(t, pool, "polzaai", "chat", "", "polza-id", true, time.Now())
	if _, err := repo.MaterializePending(ctx, []string{"polzaai"}, 10); err != nil {
		t.Fatal(err)
	}
	jobs, err := repo.Claim(ctx, map[string]int16{"polzaai": 1}, nil, 1, 30*time.Second)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Claim = %d, %v", len(jobs), err)
	}
	job := jobs[0]
	if ok, err := repo.Retry(ctx, job, Failure{Class: ErrorNotFound}, time.Now().Add(-time.Minute), false); err != nil || !ok {
		t.Fatalf("Retry = %v, %v", ok, err)
	}
	jobs, err = repo.Claim(ctx, map[string]int16{"polzaai": 1}, nil, 1, 30*time.Second)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Claim retry = %d, %v", len(jobs), err)
	}
	job = jobs[0]
	if ok, err := repo.Retry(ctx, job, Failure{Class: ErrorSchema}, time.Now(), true); err != nil || !ok {
		t.Fatalf("terminal Retry = %v, %v", ok, err)
	}
	if n, err := repo.RequeueTerminal(ctx, RequeueFilter{Router: "polzaai", ErrorClass: ErrorSchema, Since: time.Now().Add(-time.Hour)}); err != nil || n != 1 {
		t.Fatalf("RequeueTerminal = %d, %v", n, err)
	}
	var status string
	var epoch, epochTries int
	var total int64
	var started *time.Time
	if err := pool.QueryRow(ctx, `SELECT status, attempt_epoch, epoch_try_count, total_try_count, epoch_started_at
		FROM call_route_enrichments WHERE call_id=$1`, call.ID).Scan(&status, &epoch, &epochTries, &total, &started); err != nil {
		t.Fatal(err)
	}
	if status != StatusPending || epoch != 1 || epochTries != 0 || total != 2 || started != nil {
		t.Errorf("requeued state = %s epoch=%d tries=%d total=%d started=%v", status, epoch, epochTries, total, started)
	}

	jobs, err = repo.Claim(ctx, map[string]int16{"polzaai": 1}, nil, 1, 30*time.Second)
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Claim after requeue = %d, %v", len(jobs), err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO call_route_attempts
		(call_id, call_ts, attempt_no, provider_name) VALUES ($1, $2, 1, 'stale-attempt')`, call.ID, call.TS); err != nil {
		t.Fatalf("seed stale attempt: %v", err)
	}
	cost := 1.25
	ok, err := repo.Complete(ctx, jobs[0], Result{
		Provider: "final-provider", Cost: &cost, CostCurrency: "rub",
		Attempts: []ProviderAttempt{{Provider: "first", Model: "m1", HTTPStatus: intPointer(500)}, {Provider: "final-provider"}},
	})
	if err != nil || !ok {
		t.Fatalf("Complete = %v, %v", ok, err)
	}
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_attempts WHERE call_id=$1`, call.ID).Scan(&attempts); err != nil || attempts != 2 {
		t.Fatalf("attempt count = %d, %v; want 2", attempts, err)
	}
	var staleAttempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM call_route_attempts WHERE call_id=$1 AND provider_name='stale-attempt'`, call.ID).Scan(&staleAttempts); err != nil || staleAttempts != 0 {
		t.Fatalf("stale attempts after complete = %d, %v; want 0", staleAttempts, err)
	}

	orphanID := repositoryUUID(t)
	if _, err := pool.Exec(ctx, `INSERT INTO call_route_enrichments
		(call_id, call_ts, router, lookup_generation_id, lookup_id_source, lookup_source, lookup_version)
		VALUES ($1, now(), 'alltokens', 'orphan-id', 'response_body', 'alltokens_route_explain', 1)`, orphanID); err != nil {
		t.Fatal(err)
	}
	if n, err := repo.DeleteOrphans(ctx, 10); err != nil || n < 1 {
		t.Fatalf("DeleteOrphans = %d, %v; want at least 1", n, err)
	}
}

func intPointer(v int) *int { return &v }

func TestClaimCarriesCallLabelAndHonoursSuppression(t *testing.T) {
	ctx := context.Background()
	pool := repositoryPool(t)
	repo := NewPostgresRepository(pool)
	now := time.Now()
	evo := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-label-evo", "", true, now)
	if _, err := pool.Exec(ctx, `UPDATE calls SET upstream_key_label='evolution' WHERE id=$1 AND ts=$2`, evo.ID, evo.TS); err != nil {
		t.Fatal(err)
	}
	legacy := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-label-null", "", true, now)
	orphan := insertEnrichmentCall(t, pool, "openrouter", "chat", "gen-label-orphan", "", true, now)
	if _, err := repo.MaterializePending(ctx, []string{"openrouter"}, 100); err != nil {
		t.Fatal(err)
	}
	// A job whose call row was pruned must still be claimable, as label default.
	if _, err := pool.Exec(ctx, `DELETE FROM calls WHERE id=$1 AND ts=$2`, orphan.ID, orphan.TS); err != nil {
		t.Fatal(err)
	}
	mine := map[string]bool{evo.ID: true, legacy.ID: true, orphan.ID: true}
	claimMine := func(suppressed []Credential) map[string]Job {
		t.Helper()
		jobs, err := repo.Claim(ctx, map[string]int16{"openrouter": 1}, suppressed, 1000, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]Job{}
		for _, j := range jobs {
			if mine[j.CallID] {
				got[j.CallID] = j
			}
		}
		return got
	}

	first := claimMine([]Credential{{Router: "openrouter", Label: "evolution"}})
	if _, claimed := first[evo.ID]; claimed {
		t.Error("suppressed openrouter/evolution job was claimed")
	}
	if j, ok := first[legacy.ID]; !ok || j.UpstreamKeyLabel != config.DefaultKeyLabel {
		t.Errorf("NULL-label job = %+v, %v; want claimed with label %q", j, ok, config.DefaultKeyLabel)
	}
	if j, ok := first[orphan.ID]; !ok || j.UpstreamKeyLabel != config.DefaultKeyLabel {
		t.Errorf("orphan job = %+v, %v; want claimed with label %q", j, ok, config.DefaultKeyLabel)
	}

	second := claimMine(nil)
	if j, ok := second[evo.ID]; !ok || j.UpstreamKeyLabel != "evolution" {
		t.Errorf("evolution job = %+v, %v; want claimed with label evolution", j, ok)
	}
}
