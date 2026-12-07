package enrich

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"local-proxy/internal/config"
)

type scriptedRepository struct {
	mu             sync.Mutex
	jobs           []Job
	claimMaps      []map[string]int16
	suppressedSets [][]Credential
	completed      []Job
	retried        []retryRecord
	materialize    int
	cleanup        int64
}

type retryRecord struct {
	job      Job
	failure  Failure
	now      time.Time
	terminal bool
}

func (r *scriptedRepository) MaterializePending(context.Context, []string, int) (int, error) {
	return r.materialize, nil
}
func (r *scriptedRepository) Backfill(context.Context, []string, time.Time, int) (int, error) {
	return 0, nil
}
func (r *scriptedRepository) Claim(_ context.Context, versions map[string]int16, suppressed []Credential, limit int, _ time.Duration) ([]Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copyVersions := make(map[string]int16, len(versions))
	for k, v := range versions {
		copyVersions[k] = v
	}
	r.claimMaps = append(r.claimMaps, copyVersions)
	r.suppressedSets = append(r.suppressedSets, append([]Credential(nil), suppressed...))
	var out []Job
	kept := r.jobs[:0]
	for _, job := range r.jobs {
		skip := false
		for _, c := range suppressed {
			if c == (Credential{Router: job.Router, Label: labelOr(job.UpstreamKeyLabel)}) {
				skip = true
			}
		}
		if !skip && len(out) < limit && versions[job.Router] >= job.LookupVersion {
			out = append(out, job)
		} else {
			kept = append(kept, job)
		}
	}
	r.jobs = kept
	return out, nil
}
func (r *scriptedRepository) Complete(_ context.Context, job Job, _ Result) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completed = append(r.completed, job)
	return true, nil
}
func (r *scriptedRepository) Retry(_ context.Context, job Job, failure Failure, now time.Time, terminal bool) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.retried = append(r.retried, retryRecord{job, failure, now, terminal})
	return true, nil
}
func (r *scriptedRepository) RequeueTerminal(context.Context, RequeueFilter) (int64, error) {
	return 0, nil
}
func (r *scriptedRepository) DeleteOrphans(context.Context, int) (int64, error) {
	return r.cleanup, nil
}

func labelOr(label string) string {
	if label == "" {
		return config.DefaultKeyLabel
	}
	return label
}

type functionAdapter struct {
	router            string
	label             string
	active, maxActive atomic.Int32
	lookup            func(string) (Result, *Failure)
}

func (a *functionAdapter) Router() string { return a.router }
func (a *functionAdapter) Source() string { return "test" }
func (a *functionAdapter) Version() int16 { return 1 }
func (a *functionAdapter) Lookup(_ context.Context, id string) (Result, *Failure) {
	active := a.active.Add(1)
	defer a.active.Add(-1)
	for {
		max := a.maxActive.Load()
		if active <= max || a.maxActive.CompareAndSwap(max, active) {
			break
		}
	}
	return a.lookup(id)
}

type blockingClock struct {
	now     time.Time
	waiting chan time.Duration
}

func (c *blockingClock) Now() time.Time { return c.now }
func (c *blockingClock) Wait(ctx context.Context, d time.Duration) error {
	c.waiting <- d
	<-ctx.Done()
	return ctx.Err()
}

func testWorker(t *testing.T, repo Repository, adapters ...Adapter) *Worker {
	t.Helper()
	byCred := make(map[Credential]Adapter, len(adapters))
	for _, adapter := range adapters {
		label := config.DefaultKeyLabel
		if fa, ok := adapter.(*functionAdapter); ok && fa.label != "" {
			label = fa.label
		}
		byCred[Credential{Router: adapter.Router(), Label: label}] = adapter
	}
	w, err := NewWorker(repo, byCred, WorkerConfig{
		PollInterval: time.Minute, BatchSize: 2, Concurrency: 2,
		LookupTimeout: time.Second, MaxAttempts: 12, MaxAge: 24 * time.Hour,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewWorker: %v", err)
	}
	w.jitter = func(d time.Duration) time.Duration { return d }
	return w
}

func TestOnceContinuesImmediatelyAfterFullBatchAndBoundsConcurrency(t *testing.T) {
	now := time.Now()
	repo := &scriptedRepository{jobs: []Job{
		{CallID: "1", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "one", EpochStartedAt: now, ClaimToken: "a"},
		{CallID: "2", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "two", EpochStartedAt: now, ClaimToken: "b"},
		{CallID: "3", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "three", EpochStartedAt: now, ClaimToken: "c"},
	}}
	release := make(chan struct{})
	adapter := &functionAdapter{router: "openrouter", lookup: func(string) (Result, *Failure) {
		<-release
		return Result{Provider: "provider"}, nil
	}}
	w := testWorker(t, repo, adapter)
	done := make(chan error, 1)
	go func() { done <- w.Run(context.Background(), true) }()
	deadline := time.After(time.Second)
	for adapter.maxActive.Load() < 2 {
		select {
		case <-deadline:
			t.Fatal("worker did not start two concurrent lookups")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := len(repo.completed); got != 3 {
		t.Fatalf("completed = %d, want 3 across an immediate second cycle", got)
	}
	if got := adapter.maxActive.Load(); got != 2 {
		t.Errorf("max concurrency = %d, want 2", got)
	}
}

func TestAuthFailurePausesOnlyThatCredentialForRestOfCycle(t *testing.T) {
	now := time.Now()
	repo := &scriptedRepository{jobs: []Job{
		{CallID: "1", Router: "openrouter", UpstreamKeyLabel: "evolution", LookupVersion: 1, LookupGenerationID: "one", EpochStartedAt: now, ClaimToken: "a"},
		{CallID: "2", Router: "openrouter", UpstreamKeyLabel: "default", LookupVersion: 1, LookupGenerationID: "two", EpochStartedAt: now, ClaimToken: "b"},
		{CallID: "3", Router: "openrouter", UpstreamKeyLabel: "evolution", LookupVersion: 1, LookupGenerationID: "three", EpochStartedAt: now, ClaimToken: "c"},
	}}
	revoked := &functionAdapter{router: "openrouter", label: "evolution", lookup: func(string) (Result, *Failure) {
		return Result{}, &Failure{Class: ErrorAuth}
	}}
	healthy := &functionAdapter{router: "openrouter", label: "default", lookup: func(string) (Result, *Failure) {
		return Result{Provider: "ok"}, nil
	}}
	w := testWorker(t, repo, revoked, healthy)
	w.cfg.Concurrency = 1
	w.cfg.BatchSize = 3
	if _, _, err := w.RunCycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(repo.completed) != 1 || repo.completed[0].CallID != "2" {
		t.Errorf("completed = %+v, want only the openrouter/default job", repo.completed)
	}
	if len(repo.jobs) != 1 || repo.jobs[0].CallID != "3" {
		t.Errorf("unclaimed = %+v, want the second evolution job left for a later cycle", repo.jobs)
	}
	last := repo.suppressedSets[len(repo.suppressedSets)-1]
	if len(last) != 1 || last[0] != (Credential{Router: "openrouter", Label: "evolution"}) {
		t.Errorf("suppressed = %+v, want only openrouter/evolution", last)
	}
}

func TestJobWithUnconfiguredLabelIsTerminalAuthWithoutLookup(t *testing.T) {
	now := time.Now()
	repo := &scriptedRepository{jobs: []Job{
		{CallID: "1", Router: "openrouter", UpstreamKeyLabel: "removed", LookupVersion: 1, LookupGenerationID: "one", EpochStartedAt: now, ClaimToken: "a"},
		{CallID: "2", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "two", EpochStartedAt: now, ClaimToken: "b"},
	}}
	var lookups atomic.Int32
	adapter := &functionAdapter{router: "openrouter", lookup: func(string) (Result, *Failure) {
		lookups.Add(1)
		return Result{Provider: "ok"}, nil
	}}
	w := testWorker(t, repo, adapter)
	w.cfg.Concurrency = 1
	if _, _, err := w.RunCycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(repo.retried) != 1 || repo.retried[0].job.CallID != "1" ||
		repo.retried[0].failure.Class != ErrorAuth || !repo.retried[0].terminal {
		t.Fatalf("retried = %+v, want job 1 terminal auth", repo.retried)
	}
	if lookups.Load() != 1 || len(repo.completed) != 1 || repo.completed[0].CallID != "2" {
		t.Errorf("lookups=%d completed=%+v; want only job 2 looked up", lookups.Load(), repo.completed)
	}
	for _, set := range repo.suppressedSets {
		if len(set) != 0 {
			t.Errorf("an unconfigured label suppressed %+v", set)
		}
	}
}

func TestCycleDrainsUnconfiguredLabelJobsAfterEveryCredentialIsSuppressed(t *testing.T) {
	now := time.Now()
	repo := &scriptedRepository{jobs: []Job{
		{CallID: "1", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "one", EpochStartedAt: now, ClaimToken: "a"},
		{CallID: "2", Router: "openrouter", UpstreamKeyLabel: "removed", LookupVersion: 1, LookupGenerationID: "two", EpochStartedAt: now, ClaimToken: "b"},
		{CallID: "3", Router: "openrouter", LookupVersion: 1, LookupGenerationID: "three", EpochStartedAt: now, ClaimToken: "c"},
	}}
	var lookups int
	adapter := &functionAdapter{router: "openrouter", lookup: func(string) (Result, *Failure) {
		lookups++
		return Result{}, &Failure{Class: ErrorAuth}
	}}
	w := testWorker(t, repo, adapter)
	w.cfg.Concurrency = 1
	if _, _, err := w.RunCycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if lookups != 1 {
		t.Errorf("lookups = %d, want 1: the removed-label job must not be looked up", lookups)
	}
	var removed *retryRecord
	for i := range repo.retried {
		if repo.retried[i].job.CallID == "2" {
			removed = &repo.retried[i]
		}
	}
	if removed == nil || !removed.terminal || removed.failure.Class != ErrorAuth {
		t.Errorf("removed-label job retry = %+v, want terminal auth", removed)
	}
	for _, r := range repo.retried {
		if r.job.CallID == "3" {
			t.Error("suppressed default credential's second job was re-claimed")
		}
	}
	if n := len(repo.suppressedSets); n > 3 {
		t.Errorf("claim calls = %d, want <= 3 (no spin)", n)
	}
	if len(repo.jobs) != 1 || repo.jobs[0].CallID != "3" {
		t.Errorf("remaining jobs = %+v, want only the suppressed default job", repo.jobs)
	}
}

func TestRetryBudgetsAndNotReadyTerminalClass(t *testing.T) {
	now := time.Now()
	repo := &scriptedRepository{}
	adapter := &functionAdapter{router: "openrouter", lookup: func(string) (Result, *Failure) {
		return Result{}, &Failure{Class: ErrorNotReady}
	}}
	w := testWorker(t, repo, adapter)
	w.clock = fixedClock{now: now}
	job := Job{CallID: "1", Router: "openrouter", LookupGenerationID: "gen", ClaimToken: "x", EpochTryCount: 2, EpochStartedAt: now.Add(-10 * time.Minute)}
	if _, err := w.processOne(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if got := repo.retried[0]; got.terminal || got.failure.Class != ErrorNotReady || got.failure.RetryAfter != 2*time.Minute {
		t.Errorf("early not_ready retry = %+v", got)
	}
	job.EpochStartedAt = now.Add(-time.Hour)
	if _, err := w.processOne(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if got := repo.retried[1]; !got.terminal || got.failure.Class != ErrorSchema {
		t.Errorf("aged not_ready retry = %+v, want terminal schema", got)
	}
	job.EpochStartedAt = now
	job.EpochTryCount = 12
	if _, err := w.processOne(context.Background(), job); err != nil {
		t.Fatal(err)
	}
	if !repo.retried[2].terminal {
		t.Error("max-attempt job was not made terminal")
	}
}

func TestDaemonIdleWaitCancelsCleanly(t *testing.T) {
	repo := &scriptedRepository{}
	adapter := &functionAdapter{router: "openrouter", lookup: func(string) (Result, *Failure) {
		return Result{Provider: "unused"}, nil
	}}
	w := testWorker(t, repo, adapter)
	clock := &blockingClock{now: time.Now(), waiting: make(chan time.Duration, 1)}
	w.clock = clock
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, false) }()
	if got := <-clock.waiting; got != time.Minute {
		t.Errorf("idle wait = %s, want 1m", got)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after cancellation = %v", err)
	}
}

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time                          { return c.now }
func (fixedClock) Wait(context.Context, time.Duration) error { return nil }
