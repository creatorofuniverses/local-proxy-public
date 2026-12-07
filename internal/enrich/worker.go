package enrich

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"time"

	"local-proxy/internal/config"
)

type WorkerConfig struct {
	PollInterval  time.Duration
	BatchSize     int
	Concurrency   int
	LookupTimeout time.Duration
	MaxAttempts   int
	MaxAge        time.Duration
}

type workerClock interface {
	Now() time.Time
	Wait(context.Context, time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }
func (realClock) Wait(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type Worker struct {
	repo     Repository
	adapters map[Credential]Adapter
	cfg      WorkerConfig
	logger   *slog.Logger
	clock    workerClock
	jitter   func(time.Duration) time.Duration
}

func NewWorker(repo Repository, adapters map[Credential]Adapter, cfg WorkerConfig, logger *slog.Logger) (*Worker, error) {
	if repo == nil || len(adapters) == 0 {
		return nil, errors.New("worker requires a repository and at least one adapter")
	}
	if cfg.PollInterval <= 0 || cfg.BatchSize <= 0 || cfg.Concurrency <= 0 ||
		cfg.LookupTimeout <= 0 || cfg.MaxAttempts <= 0 || cfg.MaxAge <= 0 {
		return nil, errors.New("worker durations, batch, concurrency and retry budgets must be positive")
	}
	if logger == nil {
		logger = slog.Default()
	}
	versions := make(map[string]int16)
	for cred, adapter := range adapters {
		if adapter == nil || cred.Label == "" || cred.Router != adapter.Router() || adapter.Version() <= 0 {
			return nil, errors.New("worker adapter map is inconsistent")
		}
		if v, seen := versions[cred.Router]; seen && v != adapter.Version() {
			return nil, errors.New("worker adapters of one router disagree on version")
		}
		versions[cred.Router] = adapter.Version()
	}
	return &Worker{
		repo: repo, adapters: adapters, cfg: cfg, logger: logger, clock: realClock{},
		jitter: func(duration time.Duration) time.Duration {
			factor := .8 + rand.Float64()*.4
			return time.Duration(float64(duration) * factor)
		},
	}, nil
}

// credentialOf names the pooled key that served job's call. An empty label
// only comes from hand-built jobs; the repository always fills it.
func credentialOf(job Job) Credential {
	label := job.UpstreamKeyLabel
	if label == "" {
		label = config.DefaultKeyLabel
	}
	return Credential{Router: job.Router, Label: label}
}

func suppressedList(set map[Credential]bool) []Credential {
	out := make([]Credential, 0, len(set))
	for c := range set {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Router != out[j].Router {
			return out[i].Router < out[j].Router
		}
		return out[i].Label < out[j].Label
	})
	return out
}

// Run drains full work quanta immediately. A one-shot exits only after a
// cycle is underfilled, so batch size limits memory/concurrency rather than
// silently becoming a per-invocation throughput ceiling.
func (w *Worker) Run(ctx context.Context, once bool) error {
	lastCleanup := time.Time{}
	if !once {
		if err := w.cleanupOrphans(ctx); err != nil {
			return err
		}
		lastCleanup = w.clock.Now()
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		if !once && w.clock.Now().Sub(lastCleanup) >= 24*time.Hour {
			if err := w.cleanupOrphans(ctx); err != nil {
				return err
			}
			lastCleanup = w.clock.Now()
		}
		_, full, err := w.RunCycle(ctx)
		if err != nil {
			return err
		}
		if full {
			continue
		}
		if once {
			return nil
		}
		if err := w.clock.Wait(ctx, w.cfg.PollInterval); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

func (w *Worker) RunCycle(ctx context.Context) (processed int, full bool, err error) {
	routers := w.routers()
	if _, err := w.repo.MaterializePending(ctx, routers, w.cfg.BatchSize); err != nil {
		return 0, false, err
	}
	versions := make(map[string]int16)
	for cred, adapter := range w.adapters {
		versions[cred.Router] = adapter.Version()
	}
	lease := max(30*time.Second, 2*w.cfg.LookupTimeout+10*time.Second)

	suppressed := make(map[Credential]bool)
	for processed < w.cfg.BatchSize {
		claimLimit := min(w.cfg.Concurrency, w.cfg.BatchSize-processed)
		jobs, err := w.repo.Claim(ctx, versions, suppressedList(suppressed), claimLimit, lease)
		if err != nil {
			return processed, false, err
		}
		if len(jobs) == 0 {
			break
		}
		type outcome struct {
			auth *Credential
			err  error
		}
		outcomes := make(chan outcome, len(jobs))
		var wg sync.WaitGroup
		for _, job := range jobs {
			job := job
			wg.Add(1)
			go func() {
				defer wg.Done()
				auth, err := w.processOne(ctx, job)
				var authCred *Credential
				if auth {
					c := credentialOf(job)
					authCred = &c
				}
				outcomes <- outcome{auth: authCred, err: err}
			}()
		}
		wg.Wait()
		close(outcomes)
		processed += len(jobs)
		for outcome := range outcomes {
			if outcome.auth != nil {
				suppressed[*outcome.auth] = true
			}
			if outcome.err != nil && err == nil {
				err = outcome.err
			}
		}
		if err != nil {
			return processed, false, err
		}
		if len(jobs) < claimLimit {
			break
		}
	}
	return processed, processed == w.cfg.BatchSize, nil
}

func (w *Worker) processOne(parent context.Context, job Job) (bool, error) {
	adapter := w.adapters[credentialOf(job)]
	if adapter == nil {
		// The key that served this call is no longer configured: no lookup
		// can succeed until it is restored, and other credentials keep going.
		updated, err := w.repo.Retry(parent, job, Failure{Class: ErrorAuth}, w.clock.Now(), true)
		if err != nil {
			return false, err
		}
		w.logger.Warn("route enrichment credential not configured", "router", job.Router,
			"label", credentialOf(job).Label, "generation_id", job.LookupGenerationID, "updated", updated)
		return false, nil
	}
	ctx, cancel := context.WithTimeout(parent, w.cfg.LookupTimeout)
	result, failure := adapter.Lookup(ctx, job.LookupGenerationID)
	cancel()
	if parent.Err() != nil {
		return false, nil
	}
	if failure == nil {
		updated, err := w.repo.Complete(parent, job, result)
		if err != nil {
			return false, err
		}
		w.logger.Info("route enrichment completed", "router", job.Router, "label", credentialOf(job).Label,
			"generation_id", job.LookupGenerationID, "updated", updated,
			"epoch_try_count", job.EpochTryCount, "total_try_count", job.TotalTryCount)
		return false, nil
	}

	now := w.clock.Now()
	terminal := failure.Class == ErrorSchema
	age := now.Sub(job.EpochStartedAt)
	if job.EpochTryCount >= w.cfg.MaxAttempts || age >= w.cfg.MaxAge {
		terminal = true
	}
	if failure.Class == ErrorNotFound && age >= time.Hour {
		terminal = true
	}
	if failure.Class == ErrorNotReady && (age >= time.Hour || terminal) {
		failure.Class = ErrorSchema
		terminal = true
	}
	if !terminal {
		if failure.RetryAfter <= 0 {
			failure.RetryAfter = w.jitter(retryBackoff(failure.Class, job.EpochTryCount))
		}
	} else {
		failure.RetryAfter = 0
	}
	updated, err := w.repo.Retry(parent, job, *failure, now, terminal)
	if err != nil {
		return false, err
	}
	w.logger.Info("route enrichment failed", "router", job.Router, "label", credentialOf(job).Label,
		"generation_id", job.LookupGenerationID, "error_class", failure.Class,
		"terminal", terminal, "updated", updated,
		"epoch_try_count", job.EpochTryCount, "total_try_count", job.TotalTryCount)
	if failure.Class == ErrorAuth {
		return true, nil
	}
	return false, nil
}

func retryBackoff(class ErrorClass, epochTryCount int) time.Duration {
	if class == ErrorAuth {
		return 15 * time.Minute
	}
	if epochTryCount < 1 {
		epochTryCount = 1
	}
	delay := time.Minute << min(epochTryCount-1, 4)
	return min(delay, 15*time.Minute)
}

func (w *Worker) routers() []string {
	seen := make(map[string]bool)
	routers := make([]string, 0, len(w.adapters))
	for cred := range w.adapters {
		if !seen[cred.Router] {
			seen[cred.Router] = true
			routers = append(routers, cred.Router)
		}
	}
	sort.Strings(routers)
	return routers
}

func (w *Worker) cleanupOrphans(ctx context.Context) error {
	for {
		deleted, err := w.repo.DeleteOrphans(ctx, w.cfg.BatchSize)
		if err != nil {
			return err
		}
		if deleted < int64(w.cfg.BatchSize) {
			return nil
		}
	}
}
